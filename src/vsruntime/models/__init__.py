"""Ready-made model functions for ``vsruntime.agents.run_agent``.

Each takes a client you create with the provider's own SDK, so this package
needs none of them installed. For a provider not listed here, write an async
function ``model(messages, tools)`` that returns ``{"content", "tool_calls"}``.
"""
from .bedrock import bedrock_converse
from .claude import claude
from .gemini import gemini
from .openai_chat import openai_chat
from .openai_responses import openai_responses

__all__ = ["claude", "openai_chat", "openai_responses", "bedrock_converse", "gemini"]
