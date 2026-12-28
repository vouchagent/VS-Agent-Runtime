"""A minimal application for the container image.

The runtime finds this module as ``app:rt``:

    vsrt serve app:rt --host 0.0.0.0     # the HTTP API and console
    vsrt worker app:rt                   # runs the handlers
"""
import os

from vsruntime import Runtime

rt = Runtime(os.environ["VSRT_DATABASE_URL"])
greetings = rt.service("greetings")


def compose(name):
    return f"Hello, {name}"


@greetings.handler()
async def hello(ctx, name):
    text = await ctx.step("compose", compose, name)    # runs once, even across crashes
    return {"greeting": text}
