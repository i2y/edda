"""Shared actor-task claim concurrency checks for PostgreSQL and MySQL."""

import asyncio
from typing import Any

from sqlalchemy import text


async def check_six_concurrent_claimers_get_distinct_tasks(storage: Any) -> None:
    """Six transactions claiming at once each get a different task, and none gets None.

    Each claimant keeps its transaction open for a short time after claiming.
    The claims still commit one at a time: each publishes its notice under the
    insert lock of the notice channel. On MySQL, a pick without the claim order
    in its index locks every open task of the channel, and the other claims
    find none.
    """
    channel = "tasks:claim-concurrency"
    for n in range(10):
        await storage.post_task(f"claim-many-{n:02d}", channel, "{}")

    gate = asyncio.Event()
    all_waiting = asyncio.Event()
    waiting = 0

    async def claim_in_held_transaction(n: int) -> dict[str, Any] | None:
        nonlocal waiting
        waiting += 1
        if waiting == 6:
            all_waiting.set()
        await gate.wait()

        await storage.begin_transaction()
        try:
            task = await storage.claim_task(channel, f"claimer-{n}")
            await asyncio.sleep(0.3)
            await storage.commit_transaction()
            return task
        except BaseException:
            if storage.in_transaction():
                await storage.rollback_transaction()
            raise

    claimants = [asyncio.create_task(claim_in_held_transaction(n)) for n in range(6)]
    await all_waiting.wait()
    gate.set()
    claims = await asyncio.gather(*claimants)

    assert all(task is not None for task in claims)
    assert len({task["id"] for task in claims if task is not None}) == 6


async def check_claim_skips_a_task_held_by_a_claim_in_progress(storage: Any) -> None:
    """A claim skips an open task that a claim in progress holds, instead of waiting.

    The holder takes the oldest task with a plain conditional update in a
    transaction it leaves open, as a claim in progress does before it publishes
    its notice (with the notice, the claim below would wait for the holder at
    the insert lock of the notice channel). A pick that waited for the held row
    would still be waiting when the holder ends.
    """
    channel = "tasks:claim-skip-held"
    await storage.post_task("claim-held-a", channel, "{}")
    await storage.post_task("claim-held-b", channel, "{}")

    async with storage.engine.connect() as holder:
        await holder.execute(
            text(
                "UPDATE actor_tasks SET state = 'claimed', claimed_by = 'holder' "
                "WHERE id = :i AND state = 'open'"
            ),
            {"i": "claim-held-a"},
        )
        claim = asyncio.create_task(storage.claim_task(channel, "claimer"))
        try:
            done, _ = await asyncio.wait({claim}, timeout=5)
        finally:
            await holder.rollback()
        task = await claim

    assert done, "the claim waited for the task that a claim in progress holds"
    assert task is not None and task["id"] == "claim-held-b"
    held = await storage.get_task("claim-held-a")
    assert held is not None and held["state"] == "open"
