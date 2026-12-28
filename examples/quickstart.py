"""The smallest useful program: steps, a durable wait, and a signal.

    python examples/quickstart.py

Stop it with Ctrl-C at any point and start it again: it carries on where it
stopped, and no finished step runs twice. The state is in quickstart.db.
"""
import asyncio

from vsruntime import Runtime

rt = Runtime("sqlite:///quickstart.db")
orders = rt.service("orders")


def charge(order):
    print(f"  charging {order['amount']} for order {order['id']}")
    return {"receipt": f"r-{order['id']}"}


def ship(order):
    print(f"  shipping order {order['id']}")
    return "shipped"


@orders.handler()
async def place(ctx, order):
    receipt = await ctx.step("charge", charge, order)      # runs once, even across crashes
    await ctx.sleep(3)                                     # a durable wait: no worker is held
    address = await ctx.wait_signal("address", timeout=60)
    status = await ctx.step("ship", ship, order)
    return {"receipt": receipt["receipt"], "status": status, "address": address}


async def main():
    async with rt.worker():
        # The idempotency key makes a second start of this script find the same invocation.
        inv = await rt.submit(place, {"id": 42, "amount": 99}, idempotency_key="order-42")
        print("invocation", inv)
        await asyncio.sleep(5)
        await rt.signal(inv, "address", "1 Main Street")
        print("result:", await rt.result(inv, timeout=30))
        print("journal:")
        for e in await rt.journal(inv):
            print(f"  {e['idx']} {e['kind']:<7} {e['name']:<8} {e['status']}")


if __name__ == "__main__":
    asyncio.run(main())
