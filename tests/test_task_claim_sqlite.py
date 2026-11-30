"""SQLite actor-task claim ordering."""

import pytest
from sqlalchemy import text


@pytest.mark.asyncio
async def test_claims_come_in_created_at_id_order_and_none_when_empty(sqlite_storage):
    """The claim order is (created_at, id), including the id tie-break."""
    channel = "tasks:sqlite-order"
    for task_id in ("task-newer", "task-tie-z", "task-older", "task-tie-a"):
        await sqlite_storage.post_task(task_id, channel, "{}")

    async with sqlite_storage.engine.begin() as conn:
        await conn.execute(
            text(
                "UPDATE actor_tasks SET created_at = CASE id "
                "WHEN 'task-older' THEN '2026-01-01 00:00:00' "
                "WHEN 'task-tie-z' THEN '2026-01-02 00:00:00' "
                "WHEN 'task-tie-a' THEN '2026-01-02 00:00:00' "
                "WHEN 'task-newer' THEN '2026-01-03 00:00:00' "
                "END WHERE channel = :c"
            ),
            {"c": channel},
        )

    claimed = []
    for n in range(4):
        task = await sqlite_storage.claim_task(channel, f"claimer-{n}")
        assert task is not None
        claimed.append(task["id"])

    assert claimed == ["task-older", "task-tie-a", "task-tie-z", "task-newer"]
    assert await sqlite_storage.claim_task(channel, "claimer-empty") is None
