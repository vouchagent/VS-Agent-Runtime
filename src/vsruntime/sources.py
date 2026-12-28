"""Starting invocations from events: webhooks, Amazon SQS and Kafka.

Each event starts its handler once. The invocation is created with an
idempotency key made from the event's own identity (a webhook's event id, an
SQS message id, a Kafka topic, partition and offset), and the event is
acknowledged to its source only after the invocation is stored. An event
that is delivered again, because the acknowledgement was lost or the
consumer died in between, finds its invocation already there and starts
nothing. This holds for as long as that invocation is kept: see retention.
"""
from __future__ import annotations

import asyncio
import hashlib
import hmac
import json
import logging
from dataclasses import dataclass
from typing import Any, Callable

log = logging.getLogger("vsruntime")


def _dig(doc: Any, path: str | None) -> Any:
    for part in (path or "").split("."):
        if not part:
            continue
        if not isinstance(doc, dict) or part not in doc:
            return None
        doc = doc[part]
    return doc


@dataclass
class Webhook:
    """How one outside system's calls are checked and turned into invocations.

    secret            the shared secret; the body's HMAC-SHA256 must be in ``signature_header``
                      as hex, with or without a ``sha256=`` in front
    verify            your own check, ``verify(headers, body) -> bool``, for systems that sign another way
    id_header/id_field  where the event's id is (a header, or a dotted path into the JSON body);
                      with one of them a repeated delivery starts nothing
    key_field         a dotted path into the body for the key, for entity and workflow handlers
    """

    name: str
    target: Any
    secret: str | None = None
    signature_header: str = "X-Signature"
    verify: Callable[[dict, bytes], bool] | None = None
    id_header: str | None = None
    id_field: str | None = None
    key_field: str | None = None
    namespace: str | None = None

    def accepts(self, headers: dict, body: bytes) -> bool:
        if self.verify is not None:
            return bool(self.verify(headers, body))
        given = headers.get(self.signature_header.lower(), "")
        given = given.split("=", 1)[1] if given.startswith("sha256=") else given
        want = hmac.new(self.secret.encode(), body, hashlib.sha256).hexdigest()
        return hmac.compare_digest(given.strip().lower().encode(), want.encode())

    async def receive(self, runtime, headers: dict, body: bytes) -> str:
        try:
            doc = json.loads(body) if body.strip() else None
        except ValueError:
            doc = {"raw": body.decode("utf-8", "replace")}
        event_id = headers.get(self.id_header.lower()) if self.id_header else _dig(doc, self.id_field) if self.id_field else None
        key = _dig(doc, self.key_field) if self.key_field else None
        return await runtime.submit(self.target, doc, key=None if key is None else str(key), namespace=self.namespace,
                                    idempotency_key=None if event_id is None else f"event:{self.name}:{event_id}",
                                    headers={"source": f"webhook:{self.name}"})


def webhook(runtime, name: str, target, *, secret: str | None = None, verify=None, **options) -> Webhook:
    """Accept calls at ``POST /v1/events/<name>`` and start ``target`` with each body.

    These calls carry no API token: the signature is what proves who sent
    them, so a ``secret`` or a ``verify`` function is required.
    """
    if not secret and verify is None:
        raise ValueError("a webhook needs a secret or a verify function: its address takes no API token")
    hook = Webhook(name=name, target=target, secret=secret, verify=verify, **options)
    if not hasattr(runtime, "_webhooks"):
        runtime._webhooks = {}
    runtime._webhooks[name] = hook
    return hook


async def consume_sqs(runtime, queue_url: str, target, *, client=None, key: Callable[[dict], Any] | None = None,
                      namespace: str | None = None, wait_seconds: int = 20, batch: int = 10,
                      stop: asyncio.Event | None = None) -> None:
    """Start ``target`` for every message on an SQS queue, until ``stop`` is set.

    ``client`` is a ``boto3.client("sqs")`` (made for you if left out). The
    message body is the input, read as JSON when it is JSON. A message is
    deleted from the queue only after its invocation is stored. A message
    that cannot be turned into an invocation (the handler refuses its input)
    is left for the queue's own redrive policy.
    """
    if client is None:
        import boto3
        client = boto3.client("sqs")
    while stop is None or not stop.is_set():
        try:
            got = await asyncio.to_thread(client.receive_message, QueueUrl=queue_url, MaxNumberOfMessages=batch,
                                          WaitTimeSeconds=wait_seconds)
        except Exception:
            log.exception("could not read from %s", queue_url)
            await asyncio.sleep(5)
            continue
        for m in got.get("Messages") or []:
            body = m.get("Body") or ""
            try:
                doc = json.loads(body)
            except ValueError:
                doc = body
            try:
                await runtime.submit(target, doc, key=None if key is None else str(key(doc)), namespace=namespace,
                                     idempotency_key=f"sqs:{m['MessageId']}", headers={"source": "sqs"})
            except (ValueError, TypeError) as exc:
                log.error("message %s was refused and stays on the queue: %s", m.get("MessageId"), exc)
                continue
            await asyncio.to_thread(client.delete_message, QueueUrl=queue_url, ReceiptHandle=m["ReceiptHandle"])


async def consume_kafka(runtime, consumer, target, *, key: Callable[[Any], Any] | None = None,
                        namespace: str | None = None, poll_seconds: float = 1.0,
                        stop: asyncio.Event | None = None) -> None:
    """Start ``target`` for every record a Kafka consumer reads, until ``stop`` is set.

    ``consumer`` is a ``confluent_kafka.Consumer`` you have made and
    subscribed, with ``enable.auto.commit`` set to false. The record's value
    is the input, read as JSON when it is JSON. Its offset is committed only
    after its invocation is stored, so a consumer that dies in between reads
    the record again, and the idempotency key (topic, partition, offset)
    stops it starting twice. A record whose input the handler refuses is
    logged and passed over, so one bad record cannot stop the partition.
    """
    while stop is None or not stop.is_set():
        msg = await asyncio.to_thread(consumer.poll, poll_seconds)
        if msg is None:
            continue
        if msg.error():
            log.error("kafka: %s", msg.error())
            continue
        raw = msg.value()
        text = raw.decode("utf-8", "replace") if isinstance(raw, (bytes, bytearray)) else raw
        try:
            doc = json.loads(text) if text else None
        except ValueError:
            doc = text
        try:
            await runtime.submit(target, doc, key=None if key is None else str(key(msg)), namespace=namespace,
                                 idempotency_key=f"kafka:{msg.topic()}:{msg.partition()}:{msg.offset()}",
                                 headers={"source": f"kafka:{msg.topic()}"})
        except (ValueError, TypeError) as exc:
            log.error("record %s[%s]@%s was refused and is passed over: %s", msg.topic(), msg.partition(),
                      msg.offset(), exc)
        await asyncio.to_thread(consumer.commit, message=msg, asynchronous=False)
