"""A workflow that runs once per user, an entity that keeps state per user,
and a promise settled from outside.

    python examples/signup_workflow.py
"""
import asyncio

from vsruntime import Rejected, Runtime, WaitTimeout

rt = Runtime("sqlite://")
signup = rt.workflow("signup")
account = rt.entity("account")


@account.handler()
async def credit(ctx, amount):
    balance = await ctx.state.get("balance", 0) + amount      # one writer per key: no lost updates
    await ctx.state.set("balance", balance)
    return balance


@account.handler(shared=True)
async def balance(ctx, _):
    return await ctx.state.get("balance", 0)


@signup.run()
async def run(ctx, email):
    await ctx.step("send link", lambda: print(f"  emailing a link to {email}"))
    await ctx.state.set("stage", "waiting for the click")
    clicked = await ctx.promise_future("email clicked")
    timer = await ctx.timer(3600)
    if await ctx.wait_any(clicked, timer) == 1:
        return "expired"
    try:
        await clicked
    except Rejected:
        return "address refused"
    await ctx.state.set("stage", "verified")
    return {"email": email, "welcome credit": await ctx.call(credit, 10, key=ctx.key)}


@signup.handler()
async def stage(ctx, _):
    return await ctx.state.get("stage")


async def main():
    async with rt.worker():
        first = await rt.submit(run, "sam@example.com", key="sam")
        again = await rt.submit(run, "sam@example.com", key="sam")
        print("started twice, ran once:", first == again)
        await asyncio.sleep(0.5)
        print("stage:", await rt.call(stage, key="sam"))
        await rt.resolve_promise("signup", "sam", "email clicked", True)
        print("result:", await rt.result(first, timeout=30))
        await asyncio.gather(*(rt.call(credit, 1, key="sam") for _ in range(20)))
        print("balance after 20 credits at once:", await rt.call(balance, key="sam"))


if __name__ == "__main__":
    asyncio.run(main())
