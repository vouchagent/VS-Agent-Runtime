"""Sagas: steps that each come with an undo, run in reverse when the block fails or is cancelled."""
from __future__ import annotations

from typing import Any, Callable

from .errors import CompensationFailed, LeaseLost, NonDeterminismError, TerminalError
from .retry import RetryPolicy


class Saga:
    """Use through ``ctx.saga()``::

        async with ctx.saga() as saga:
            payment = await saga.step("charge", charge_card, order, undo=refund)     # undo(result)
            await saga.step("reserve", reserve_stock, order, undo=release_stock)
            saga.add_undo("notify", send_apology, order)                             # undo(*args)
            await ctx.step("ship", ship, order)                                      # fails: both undos run

    Each undo is a durable step of its own (named ``undo:<name>``), so it runs once across replays,
    restarts and retries, and in the reverse order of the steps it undoes. An undo that fails is tried
    again under its retry policy; if it fails for good the others still run, and ``CompensationFailed``
    is raised with the original error and the undos that failed. A saga undoes on any ordinary failure and
    on cancellation; it does not on a pause, a park or a retry, because the handler goes on afterwards.

    The code that registers undos runs again on a replay, in the same order, so nothing needs journaling
    for the registration itself.
    """

    def __init__(self, ctx):
        self._ctx = ctx
        self._undo: list[tuple] = []

    async def step(self, name: str, fn: Callable[..., Any], *args, undo: Callable[..., Any] | None = None,
                   undo_args: tuple = (), undo_retry: RetryPolicy | None = None, undo_at_most_once: bool = False,
                   retry: RetryPolicy | None = None, at_most_once: bool = False, **kwargs) -> Any:
        """Run a step like ``ctx.step``; if it succeeds and has an ``undo``, remember to call
        ``undo(result, *undo_args)`` should the block fail later."""
        result = await self._ctx.step(name, fn, *args, retry=retry, at_most_once=at_most_once, **kwargs)
        if undo is not None:
            self._undo.append((name, undo, (result, *undo_args), undo_retry, undo_at_most_once))
        return result

    def add_undo(self, name: str, fn: Callable[..., Any], *args, retry: RetryPolicy | None = None,
                 at_most_once: bool = False) -> None:
        """Remember an undo for something done another way (a call, a send). Called as ``fn(*args)``."""
        self._undo.append((name, fn, args, retry, at_most_once))

    @property
    def pending(self) -> list[str]:
        """The names of the undos that would run now, last first."""
        return [u[0] for u in reversed(self._undo)]

    def commit(self) -> None:
        """Forget the undos: what was done is final."""
        self._undo.clear()

    async def compensate(self, cause: BaseException | None = None) -> list[dict]:
        """Run the undos now, last first. Returns the ones that failed."""
        failed = []
        self._ctx._cancel_seen = True          # undoing always runs, a cancellation or a spent budget notwithstanding
        while self._undo:
            name, fn, args, retry, once = self._undo.pop()
            try:
                await self._ctx.step(f"undo:{name}", fn, *args, retry=retry, at_most_once=once)
            except (LeaseLost, NonDeterminismError):
                raise
            except TerminalError as exc:
                failed.append({"step": name, "error": exc.to_json()})
        return failed

    async def __aenter__(self) -> "Saga":
        return self

    async def __aexit__(self, exc_type, exc, tb) -> bool:
        if exc is None:
            self.commit()
            return False
        if not isinstance(exc, Exception) or isinstance(exc, (LeaseLost, NonDeterminismError)):
            return False                       # a park, a retry or a pause: the handler carries on later
        failed = await self.compensate(exc)
        if failed:
            cause = exc.to_json() if isinstance(exc, TerminalError) else {"code": "error", "message": repr(exc), "data": None}
            names = ", ".join(f["step"] for f in failed)
            raise CompensationFailed(f"{exc}; and the undo of {names} failed", code="compensation_failed",
                                     data={"cause": cause, "failed": failed}) from exc
        return False
