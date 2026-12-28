"""OpenTelemetry tracing, used only when the ``opentelemetry-api`` package is installed.

One trace covers an invocation and everything it calls. Each time a worker
runs the handler there is a span ``invoke service.handler``; each step that
really runs (not one read back from the journal) is a span ``step <name>``
under it. The trace's context is stored with the invocation, so the spans of
a run that parks today and resumes next week, on another machine, land in
the same trace, as do the invocations it calls.

Set up exporting the usual way (``opentelemetry-sdk`` and an exporter, or
``opentelemetry-instrument``); the runtime only creates spans.
"""
from __future__ import annotations

import hashlib
from contextlib import contextmanager

try:
    from opentelemetry import context as _context
    from opentelemetry import trace as _trace
    from opentelemetry.trace import SpanKind, Status, StatusCode
    from opentelemetry.trace.propagation.tracecontext import TraceContextTextMapPropagator

    _propagator = TraceContextTextMapPropagator()
except ImportError:  # pragma: no cover - exercised where the package is absent
    _trace = None

HEADER = "traceparent"


def enabled() -> bool:
    return _trace is not None


def carry(headers: dict | None, invocation_id: str) -> dict | None:
    """Headers for a new invocation, with the trace it belongs to."""
    if _trace is None or (headers and HEADER in headers):
        return headers
    carrier: dict = {}
    _propagator.inject(carrier)
    if HEADER not in carrier:
        # Nothing is being traced here: give the invocation a trace of its own,
        # derived from its id so every process agrees on it.
        digest = hashlib.sha256(invocation_id.encode()).hexdigest()
        carrier[HEADER] = f"00-{digest[:32]}-{digest[32:48]}-01"
    return {**(headers or {}), **carrier}


@contextmanager
def run_span(row: dict):
    """The span for one run of a handler by a worker."""
    if _trace is None:
        yield None
        return
    parent = _propagator.extract(row.get("headers") or {})
    tracer = _trace.get_tracer("vsruntime")
    with tracer.start_as_current_span(
        f"invoke {row['service']}.{row['handler']}", context=parent, kind=SpanKind.CONSUMER,
        attributes={"vsrt.invocation.id": row["id"], "vsrt.service": row["service"], "vsrt.handler": row["handler"],
                    "vsrt.namespace": row.get("namespace") or "default", "vsrt.attempt": row.get("attempt") or 0,
                    "vsrt.handler.version": row.get("handler_version") or ""},
        record_exception=False, set_status_on_exception=False,
    ) as span:
        yield span


def end_run(span, outcome: str, error: str | None = None) -> None:
    if span is None:
        return
    span.set_attribute("vsrt.outcome", outcome)
    if outcome in ("failed", "retrying"):
        span.set_status(Status(StatusCode.ERROR, error or outcome))


@contextmanager
def step_span(name: str, idx: int, tries: int):
    if _trace is None:
        yield None
        return
    tracer = _trace.get_tracer("vsruntime")
    with tracer.start_as_current_span(f"step {name}", attributes={"vsrt.step": name, "vsrt.entry": idx,
                                                                 "vsrt.step.try": tries + 1}) as span:
        yield span


def usage(model: str | None, tokens_in: int, tokens_out: int, cost: float | None) -> None:
    """Put a model call's token counts on the span that is current (the step's)."""
    if _trace is None:
        return
    span = _trace.get_current_span()
    if model:
        span.set_attribute("gen_ai.response.model", model)
    span.set_attribute("gen_ai.usage.input_tokens", tokens_in)
    span.set_attribute("gen_ai.usage.output_tokens", tokens_out)
    if cost is not None:
        span.set_attribute("vsrt.cost", cost)
