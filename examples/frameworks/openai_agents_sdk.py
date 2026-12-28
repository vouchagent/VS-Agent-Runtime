"""OpenAI Agents SDK on VS Agent Runtime: each model call and each tool call is a durable step.

    pip install openai-agents
    python examples/frameworks/openai_agents_sdk.py

Runs offline: the model is the SDK's own ScriptedModel (agents.testing). With a
real model, wrap that instead:
DurableModel(OpenAIResponsesModel(model_name, AsyncOpenAI())).
"""
import asyncio
import tempfile

from agents import Agent, ModelResponse, Runner, UserError, function_tool, set_tracing_disabled
from agents.items import TResponseOutputItem
from agents.models.interface import Model
from agents.testing import ScriptedModel, assistant_message, function_call
from agents.usage import deserialize_usage, serialize_usage
from pydantic import TypeAdapter

from vsruntime import Runtime, RuntimeFault, durable_step

set_tracing_disabled(True)      # tracing would send data to OpenAI; this example stays offline
_OUTPUT = TypeAdapter(list[TResponseOutputItem])


# ---- the durable part ----------------------------------------------------
def _encode(r: ModelResponse) -> dict:
    return {"output": _OUTPUT.dump_python(r.output, mode="json", exclude_unset=True),
            "usage": serialize_usage(r.usage), "response_id": r.response_id}


def _decode(d: dict) -> ModelResponse:
    return ModelResponse(output=_OUTPUT.validate_python(d["output"]), usage=deserialize_usage(d["usage"]),
                         response_id=d["response_id"])


class DurableModel(Model):
    """Wraps any Model so that get_response is one journaled step."""

    def __init__(self, inner: Model):
        self.inner = inner
        self._step = durable_step(inner.get_response, name="model", encode=_encode, decode=_decode)

    async def get_response(self, *args, **kwargs) -> ModelResponse:
        return await self._step(*args, **kwargs)

    def stream_response(self, *args, **kwargs):
        return self.inner.stream_response(*args, **kwargs)      # streaming is passed through, not journaled


@function_tool(failure_error_function=None)     # a failed or cancelled step must end the run, not be told to the model
@durable_step
async def overdue_invoices(customer: str) -> int:
    """Count a customer's overdue invoices."""
    print("  tool called")
    return 3


async def run_durably(agent: Agent, question: str):
    try:
        return await Runner.run(agent, question)
    except UserError as exc:                    # the SDK wraps what a tool raised; hand the runtime its own error
        if isinstance(exc.__cause__, RuntimeFault):
            raise exc.__cause__ from None
        raise
# --------------------------------------------------------------------------


scripted = ScriptedModel([
    [function_call("overdue_invoices", {"customer": "acme"}, call_id="call_1")],
    [assistant_message("Acme has 3 overdue invoices.")],
])
agent = Agent(name="collections", instructions="Answer from the tools.", model=DurableModel(scripted),
              tools=[overdue_invoices])

rt = Runtime(f"sqlite:///{tempfile.mkdtemp()}/openai_agents.db")
agents_svc = rt.service("agents")


@agents_svc.handler()
async def ask(ctx, question):
    result = await run_durably(agent, question)
    await ctx.sleep(1)          # parks; afterwards the handler runs again from the top
    return result.final_output


async def main():
    async with rt.worker():
        inv = await rt.submit(ask, "What does Acme owe?")
        print("result:", await rt.result(inv, timeout=30))
        print("model calls that reached the model:", len(scripted.calls))
        for e in await rt.journal(inv):
            print(f"  {e['idx']} {e['kind']:<6} {e['name']:<18} {e['status']}")


if __name__ == "__main__":
    asyncio.run(main())
