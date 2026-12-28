"""Encryption of what the runtime stores.

With an ``Encryption`` on the runtime, every payload is encrypted before it
reaches the database and decrypted when it is read back: inputs, results,
errors, journal entries, signals, state, promises, stream events and schedule
inputs. Names, keys, statuses and times stay readable, because the database
searches by them: do not put anything private in a key or a step name.

    from vsruntime import Runtime
    from vsruntime.crypto import Encryption, StaticKeys, EnvelopeKeys, aws_kms

    rt = Runtime(url, encryption=Encryption(StaticKeys.from_env()))        # keys you hold
    rt = Runtime(url, encryption=Encryption(aws_kms("alias/vsrt")))        # keys your KMS holds

Values written before encryption was turned on stay readable. Needs the
``cryptography`` package: ``pip install 'vs-agent-runtime[crypto]'``.
"""
from __future__ import annotations

import base64
import os
import threading
import time
from typing import Callable

PREFIX = "enc:"


def _aes():
    try:
        from cryptography.hazmat.primitives.ciphers.aead import AESGCM
    except ImportError as exc:  # pragma: no cover
        raise ImportError("encryption needs the cryptography package: pip install 'vs-agent-runtime[crypto]'") from exc
    return AESGCM


def _b64(data: bytes) -> str:
    return base64.urlsafe_b64encode(data).decode().rstrip("=")


def _unb64(text: str) -> bytes:
    return base64.urlsafe_b64decode(text + "=" * (-len(text) % 4))


class StaticKeys:
    """Keys you hold yourself, each with a short name.

    New values are written with ``current``. Keep an old key in the set for as
    long as anything written with it is still stored; then remove it.
    """

    def __init__(self, keys: dict[str, bytes], current: str | None = None):
        if not keys:
            raise ValueError("give at least one key")
        for name, key in keys.items():
            if not name or ":" in name or "," in name:
                raise ValueError(f"bad key name {name!r}")
            if len(key) != 32:
                raise ValueError(f"key '{name}' must be 32 bytes (AES-256); it is {len(key)}")
        self._keys = dict(keys)
        self._current = current or next(iter(keys))
        if self._current not in self._keys:
            raise ValueError(f"the current key '{self._current}' is not in the set")

    @classmethod
    def from_string(cls, text: str) -> "StaticKeys":
        """``name:base64key,name2:base64key2``; the first is used for new values."""
        keys = {}
        for part in text.split(","):
            name, _, value = part.strip().partition(":")
            keys[name] = base64.b64decode(value)
        return cls(keys)

    @classmethod
    def from_env(cls, name: str = "VSRT_ENCRYPTION_KEYS") -> "StaticKeys":
        if not os.environ.get(name):
            raise ValueError(f"{name} is not set")
        return cls.from_string(os.environ[name])

    @staticmethod
    def generate() -> str:
        """A new random key, as text ready for ``from_string`` after a name and a colon."""
        return base64.b64encode(os.urandom(32)).decode()

    def seal_key(self) -> tuple[str, bytes]:
        return "1:" + self._current, self._keys[self._current]

    def open_key(self, header: str) -> bytes:
        version, _, name = header.partition(":")
        if version != "1" or name not in self._keys:
            raise KeyError(f"no key named '{name}' is configured; add it back to read values written with it")
        return self._keys[name]


class EnvelopeKeys:
    """Keys held by a key management service.

    The process makes a random data key, asks the service to wrap it
    (``wrap(plain) -> wrapped``), and stores the wrapped copy beside every
    value it encrypts. To read a value, the service unwraps that copy
    (``unwrap(wrapped) -> plain``). The plain data key never leaves memory,
    and the service is asked once for each data key, not once for each value.
    A new data key is made every ``rotate_seconds`` (a day by default).
    """

    def __init__(self, wrap: Callable[[bytes], bytes], unwrap: Callable[[bytes], bytes], *,
                 rotate_seconds: float = 86400.0, cache: int = 2000):
        self._wrap, self._unwrap = wrap, unwrap
        self._rotate = rotate_seconds
        self._lock = threading.Lock()
        self._current: tuple[str, bytes, float] | None = None
        self._cache: dict[str, bytes] = {}
        self._cache_size = cache

    def seal_key(self) -> tuple[str, bytes]:
        with self._lock:
            now = time.monotonic()
            if self._current is None or now - self._current[2] > self._rotate:
                key = os.urandom(32)
                header = "2:" + _b64(self._wrap(key))
                self._current = (header, key, now)
                self._cache[header] = key
            return self._current[0], self._current[1]

    def open_key(self, header: str) -> bytes:
        with self._lock:
            key = self._cache.get(header)
            if key is None:
                if not header.startswith("2:"):
                    raise KeyError("this value was not written with a key management service")
                key = self._unwrap(_unb64(header[2:]))
                if len(self._cache) >= self._cache_size:
                    self._cache.pop(next(iter(self._cache)))
                self._cache[header] = key
            return key


def aws_kms(key_id: str, *, client=None, context: dict | None = None, **options) -> EnvelopeKeys:
    """Keys wrapped by AWS KMS. ``key_id`` is a key id, ARN or alias; ``client``
    is a ``boto3.client("kms")`` (made for you if left out). The role needs
    ``kms:Encrypt`` and ``kms:Decrypt`` on the key."""
    if client is None:
        import boto3
        client = boto3.client("kms")
    extra = {"EncryptionContext": context} if context else {}

    def wrap(plain: bytes) -> bytes:
        return client.encrypt(KeyId=key_id, Plaintext=plain, **extra)["CiphertextBlob"]

    def unwrap(wrapped: bytes) -> bytes:
        return client.decrypt(KeyId=key_id, CiphertextBlob=wrapped, **extra)["Plaintext"]

    return EnvelopeKeys(wrap, unwrap, **options)


class Encryption:
    """AES-256-GCM over each stored value, with keys from ``keys``
    (``StaticKeys``, ``EnvelopeKeys``, or anything with the same two methods)."""

    def __init__(self, keys):
        self.keys = keys
        self._aes = _aes()

    def seal(self, text: str) -> str:
        header, key = self.keys.seal_key()
        nonce = os.urandom(12)
        body = self._aes(key).encrypt(nonce, text.encode(), header.encode())
        return f"{PREFIX}{header}:{_b64(nonce + body)}"

    def open(self, text: str) -> str:
        header, _, body = text[len(PREFIX):].rpartition(":")
        raw = _unb64(body)
        return self._aes(self.keys.open_key(header)).decrypt(raw[:12], raw[12:], header.encode()).decode()


def from_env() -> Encryption | None:
    """The encryption the environment asks for, if any: ``VSRT_ENCRYPTION_KEYS``
    (keys you hold) or ``VSRT_KMS_KEY_ID`` (an AWS KMS key)."""
    if os.environ.get("VSRT_ENCRYPTION_KEYS"):
        return Encryption(StaticKeys.from_env())
    if os.environ.get("VSRT_KMS_KEY_ID"):
        return Encryption(aws_kms(os.environ["VSRT_KMS_KEY_ID"]))
    return None
