"""Tests for activity execution information and idempotency keys."""

import asyncio
import hashlib
import json
from typing import Any

import pytest

from edda.activity import activity
from edda.compensation import compensation, register_compensation
from edda.context import WorkflowContext
from edda.replay import ReplayEngine
from edda.retry import RetryPolicy


def _engine(storage: Any, worker_id: str = "worker-activity-info") -> ReplayEngine:
    return ReplayEngine(storage=storage, service_name="test-service", worker_id=worker_id)


async def _run_test_workflow(
    engine: ReplayEngine,
    instance_id: str,
    workflow_func: Any,
    input_data: dict[str, Any] | None = None,
) -> str:
    return await engine.run_new_workflow(
        instance_id,
        "test_workflow",
        workflow_func,
        input_data or {},
    )


def _snapshot(info: Any) -> dict[str, Any]:
    assert info is not None
    return {
        "instance_id": info.instance_id,
        "workflow_name": info.workflow_name,
        "activity_id": info.activity_id,
        "attempt": info.attempt,
        "compensation": info.compensation,
        "idempotency_key": info.idempotency_key,
    }


async def test_activity_info_retries_keep_one_key_and_count_attempts(
    sqlite_storage, create_test_instance
):
    from edda import get_activity_info

    instance_id = "activity-info-retry"
    await create_test_instance(
        instance_id=instance_id,
        workflow_name="test_workflow",
        input_data={},
    )
    seen: list[dict[str, Any]] = []

    @activity(retry_policy=RetryPolicy(initial_interval=0, max_attempts=3))
    async def flaky(ctx: WorkflowContext) -> dict:
        seen.append(_snapshot(get_activity_info(ctx)))
        if len(seen) < 3:
            raise ValueError(f"failure {len(seen)}")
        return {"ok": True}

    async def workflow_func(ctx: WorkflowContext) -> dict:
        return await flaky(ctx)

    await _run_test_workflow(_engine(sqlite_storage), instance_id, workflow_func)

    assert [item["attempt"] for item in seen] == [1, 2, 3]
    assert len({item["idempotency_key"] for item in seen}) == 1
    assert {item["activity_id"] for item in seen} == {"flaky:1"}
    assert all(item["compensation"] is False for item in seen)
    assert all(item["instance_id"] == instance_id for item in seen)
    assert all(item["workflow_name"] == "test_workflow" for item in seen)


async def test_activity_info_same_key_when_lost_run_executes_call_again(
    sqlite_storage, create_test_instance
):
    from edda import get_activity_info

    instance_id = "activity-info-lost-run"
    await create_test_instance(
        instance_id=instance_id,
        workflow_name="test_workflow",
        input_data={},
    )
    seen: list[dict[str, Any]] = []
    body_entries = 0
    first_body_started = asyncio.Event()

    @activity
    async def blocking(ctx: WorkflowContext) -> dict:
        nonlocal body_entries
        body_entries += 1
        seen.append(_snapshot(get_activity_info(ctx)))
        if body_entries == 1:
            first_body_started.set()
            await asyncio.Event().wait()
        return {"entries": body_entries}

    async def workflow_func(ctx: WorkflowContext) -> dict:
        return await blocking(ctx)

    first_engine = _engine(sqlite_storage, "worker-first")
    first_run = asyncio.create_task(_run_test_workflow(first_engine, instance_id, workflow_func))
    await asyncio.wait_for(first_body_started.wait(), timeout=1)
    first_run.cancel()
    with pytest.raises(asyncio.CancelledError):
        await first_run

    instance = await sqlite_storage.get_instance(instance_id)
    assert instance is not None
    assert instance["status"] == "running"
    assert instance["locked_by"] is None
    assert await sqlite_storage.get_history(instance_id) == []

    second_engine = _engine(sqlite_storage, "worker-second")
    await second_engine.resume_workflow(instance_id, workflow_func)

    assert len(seen) == 2
    assert [item["attempt"] for item in seen] == [1, 1]
    assert seen[0]["idempotency_key"] == seen[1]["idempotency_key"]
    assert seen[0]["activity_id"] == seen[1]["activity_id"] == "blocking:1"


async def test_activity_info_differs_for_two_calls_in_one_run(sqlite_storage, create_test_instance):
    from edda import get_activity_info

    instance_id = "activity-info-two-calls"
    await create_test_instance(
        instance_id=instance_id,
        workflow_name="test_workflow",
        input_data={},
    )

    @activity
    async def probe(ctx: WorkflowContext) -> dict:
        return _snapshot(get_activity_info(ctx))

    async def workflow_func(ctx: WorkflowContext) -> dict:
        first = await probe(ctx)
        second = await probe(ctx)
        return {"first": first, "second": second}

    await _run_test_workflow(_engine(sqlite_storage), instance_id, workflow_func)
    instance = await sqlite_storage.get_instance(instance_id)
    assert instance is not None
    result = instance["output_data"]["result"]

    assert result["first"]["activity_id"] == "probe:1"
    assert result["second"]["activity_id"] == "probe:2"
    assert result["first"]["idempotency_key"] != result["second"]["idempotency_key"]


async def test_activity_info_differs_for_two_instances(sqlite_storage, create_test_instance):
    from edda import get_activity_info

    instance_ids = ["activity-info-instance-a", "activity-info-instance-b"]
    for instance_id in instance_ids:
        await create_test_instance(
            instance_id=instance_id,
            workflow_name="test_workflow",
            input_data={},
        )
    seen: list[dict[str, Any]] = []

    @activity
    async def probe(ctx: WorkflowContext) -> dict:
        seen.append(_snapshot(get_activity_info(ctx)))
        return {"ok": True}

    async def workflow_func(ctx: WorkflowContext) -> dict:
        return await probe(ctx)

    engine = _engine(sqlite_storage)
    for instance_id in instance_ids:
        await _run_test_workflow(engine, instance_id, workflow_func)

    assert len(seen) == 2
    assert {item["instance_id"] for item in seen} == set(instance_ids)
    assert {item["activity_id"] for item in seen} == {"probe:1"}
    assert seen[0]["idempotency_key"] != seen[1]["idempotency_key"]


async def test_activity_info_changes_for_same_activity_id_in_next_recur_iteration(
    sqlite_storage, create_test_instance
):
    from edda import get_activity_info

    instance_id = "activity-info-recur"
    await create_test_instance(
        instance_id=instance_id,
        workflow_name="test_workflow",
        input_data={"n": 0},
    )
    seen: list[dict[str, Any]] = []

    @activity
    async def probe(ctx: WorkflowContext, n: int) -> dict:
        item = _snapshot(get_activity_info(ctx))
        item["iteration"] = ctx._iteration
        item["n"] = n
        seen.append(item)
        return {"n": n}

    async def workflow_func(ctx: WorkflowContext, n: int = 0) -> dict:
        await probe(ctx, n)
        if n == 0:
            await ctx.recur(n=1)
        return {"n": n}

    await _run_test_workflow(_engine(sqlite_storage), instance_id, workflow_func, {"n": 0})

    assert [item["n"] for item in seen] == [0, 1]
    assert [item["activity_id"] for item in seen] == ["probe:1", "probe:1"]
    assert seen[0]["iteration"] == 0
    assert seen[1]["iteration"] > 0
    assert seen[1]["iteration"] == await sqlite_storage.get_max_archived_history_id(instance_id)
    assert seen[0]["idempotency_key"] != seen[1]["idempotency_key"]


async def test_activity_info_iteration_and_key_are_stable_across_runs_of_one_iteration(
    sqlite_storage, create_test_instance
):
    from edda import get_activity_info

    instance_id = "activity-info-recur-lost-run"
    await create_test_instance(
        instance_id=instance_id,
        workflow_name="test_workflow",
        input_data={"n": 0},
    )
    seen: list[dict[str, Any]] = []
    second_iteration_entries = 0
    second_iteration_started = asyncio.Event()

    @activity
    async def probe(ctx: WorkflowContext, n: int) -> dict:
        nonlocal second_iteration_entries
        item = _snapshot(get_activity_info(ctx))
        item["iteration"] = ctx._iteration
        item["n"] = n
        seen.append(item)
        if n == 1:
            second_iteration_entries += 1
            if second_iteration_entries == 1:
                second_iteration_started.set()
                await asyncio.Event().wait()
        return {"n": n}

    async def workflow_func(ctx: WorkflowContext, n: int = 0) -> dict:
        await probe(ctx, n)
        if n == 0:
            await ctx.recur(n=1)
        return {"n": n}

    first_run = asyncio.create_task(
        _run_test_workflow(
            _engine(sqlite_storage, "worker-first"), instance_id, workflow_func, {"n": 0}
        )
    )
    await asyncio.wait_for(second_iteration_started.wait(), timeout=1)
    first_run.cancel()
    with pytest.raises(asyncio.CancelledError):
        await first_run

    await _engine(sqlite_storage, "worker-second").resume_workflow(instance_id, workflow_func)

    first_iteration = [item for item in seen if item["n"] == 0]
    second_iteration = [item for item in seen if item["n"] == 1]
    assert len(first_iteration) == 1
    assert len(second_iteration) == 2
    assert [item["attempt"] for item in second_iteration] == [1, 1]
    assert second_iteration[0]["iteration"] > 0
    assert second_iteration[0]["iteration"] == second_iteration[1]["iteration"]
    assert second_iteration[0]["idempotency_key"] == second_iteration[1]["idempotency_key"]
    assert first_iteration[0]["idempotency_key"] != second_iteration[0]["idempotency_key"]


async def test_activity_info_iteration_is_read_once_before_workflow_code(
    sqlite_storage, create_test_instance
):
    from edda import get_activity_info

    instance_id = "activity-info-stale-run"
    await create_test_instance(
        instance_id=instance_id,
        workflow_name="test_workflow",
        input_data={"n": 0},
    )
    seen: list[dict[str, Any]] = []
    workflow_started = asyncio.Event()
    allow_activity = asyncio.Event()
    pass_gate = False

    @activity
    async def probe(ctx: WorkflowContext, n: int) -> dict:
        item = _snapshot(get_activity_info(ctx))
        item["iteration"] = ctx._iteration
        item["worker_id"] = ctx.worker_id
        item["n"] = n
        seen.append(item)
        return {"n": n}

    async def workflow_func(ctx: WorkflowContext, n: int = 0) -> dict:
        if n == 0 and not pass_gate:
            workflow_started.set()
            await allow_activity.wait()
        await probe(ctx, n)
        if n == 0:
            await ctx.recur(n=1)
        return {"n": n}

    stale_run = asyncio.create_task(
        _run_test_workflow(
            _engine(sqlite_storage, "worker-stale"), instance_id, workflow_func, {"n": 0}
        )
    )
    await asyncio.wait_for(workflow_started.wait(), timeout=1)

    instance = await sqlite_storage.get_instance(instance_id)
    assert instance is not None
    assert instance["locked_by"] is not None
    await sqlite_storage.release_lock(instance_id, instance["locked_by"])

    pass_gate = True
    await _engine(sqlite_storage, "worker-new").resume_workflow(instance_id, workflow_func)
    assert any(item["worker_id"] == "worker-new" and item["n"] == 1 for item in seen)

    allow_activity.set()
    await asyncio.wait_for(stale_run, timeout=2)

    stale = [item for item in seen if item["worker_id"] == "worker-stale"]
    new_first = [item for item in seen if item["worker_id"] == "worker-new" and item["n"] == 0]
    new_second = [item for item in seen if item["worker_id"] == "worker-new" and item["n"] == 1]
    assert len(stale) == 1
    assert len(new_first) == 1
    assert len(new_second) == 1
    assert stale[0]["iteration"] == 0
    assert stale[0]["idempotency_key"] == new_first[0]["idempotency_key"]
    assert stale[0]["idempotency_key"] != new_second[0]["idempotency_key"]


async def test_activity_info_in_compensation_uses_compensation_key(
    sqlite_storage, create_test_instance
):
    from edda import get_activity_info

    instance_id = "activity-info-compensation"
    await create_test_instance(
        instance_id=instance_id,
        workflow_name="test_workflow",
        input_data={},
    )
    activity_seen: list[dict[str, Any]] = []
    compensation_seen: list[dict[str, Any]] = []

    @activity
    async def charge(ctx: WorkflowContext) -> dict:
        activity_seen.append(_snapshot(get_activity_info(ctx)))
        return {"charged": True}

    @compensation
    async def undo_charge(ctx: WorkflowContext) -> None:
        compensation_seen.append(_snapshot(get_activity_info(ctx)))

    async def workflow_func(ctx: WorkflowContext) -> dict:
        await charge(ctx, activity_id="charge:1")
        await register_compensation(ctx, undo_charge, activity_id="charge:1")
        raise ValueError("roll back")

    with pytest.raises(ValueError, match="roll back"):
        await _run_test_workflow(_engine(sqlite_storage), instance_id, workflow_func)

    compensations = await sqlite_storage.get_compensations(instance_id)
    assert len(compensations) == 1
    compensation_id = compensations[0]["id"]
    parts = ["edda.compensation.v1", instance_id, compensation_id]
    expected_key = hashlib.sha256(
        json.dumps(parts, separators=(",", ":"), ensure_ascii=False).encode("utf-8")
    ).hexdigest()

    assert len(activity_seen) == 1
    assert len(compensation_seen) == 1
    compensation_info = compensation_seen[0]
    assert compensation_info["compensation"] is True
    assert compensation_info["activity_id"] == "charge:1"
    assert compensation_info["attempt"] == 1
    assert compensation_info["idempotency_key"] == expected_key
    assert compensation_info["idempotency_key"] != activity_seen[0]["idempotency_key"]


async def test_activity_info_is_none_in_workflow_code_and_outside_edda(
    sqlite_storage, create_test_instance
):
    from edda import get_activity_info

    instance_id = "activity-info-none"
    await create_test_instance(
        instance_id=instance_id,
        workflow_name="test_workflow",
        input_data={},
    )
    contexts: list[WorkflowContext] = []

    @activity
    async def probe(ctx: WorkflowContext) -> dict:
        return {"inside_activity": get_activity_info(ctx) is not None}

    async def workflow_func(ctx: WorkflowContext) -> dict:
        contexts.append(ctx)
        before = get_activity_info(ctx)
        result = await probe(ctx)
        after = get_activity_info(ctx)
        return {
            "before_is_none": before is None,
            "after_is_none": after is None,
            "activity_result": result,
        }

    await _run_test_workflow(_engine(sqlite_storage), instance_id, workflow_func)
    instance = await sqlite_storage.get_instance(instance_id)
    assert instance is not None
    result = instance["output_data"]["result"]

    assert result["before_is_none"] is True
    assert result["after_is_none"] is True
    assert result["activity_result"] == {"inside_activity": True}
    assert len(contexts) == 1
    assert get_activity_info(contexts[0]) is None


async def test_nested_activity_sees_outer_activity_info(sqlite_storage, create_test_instance):
    from edda import get_activity_info

    instance_id = "activity-info-nested"
    await create_test_instance(
        instance_id=instance_id,
        workflow_name="test_workflow",
        input_data={},
    )

    @activity
    async def inner(ctx: WorkflowContext) -> dict:
        return _snapshot(get_activity_info(ctx))

    @activity
    async def outer(ctx: WorkflowContext) -> dict:
        outer_info = _snapshot(get_activity_info(ctx))
        inner_info = await inner(ctx)
        return {"outer": outer_info, "inner": inner_info}

    async def workflow_func(ctx: WorkflowContext) -> dict:
        return await outer(ctx)

    await _run_test_workflow(_engine(sqlite_storage), instance_id, workflow_func)
    instance = await sqlite_storage.get_instance(instance_id)
    assert instance is not None
    result = instance["output_data"]["result"]

    assert result["inner"] == result["outer"]
    assert result["outer"]["activity_id"] == "outer:1"


async def test_concurrent_activities_each_see_their_own_info(sqlite_storage, create_test_instance):
    from edda import get_activity_info

    instance_id = "activity-info-gather"
    await create_test_instance(
        instance_id=instance_id,
        workflow_name="test_workflow",
        input_data={},
    )
    both_started = asyncio.Event()
    started: set[str] = set()

    @activity
    async def probe(ctx: WorkflowContext, label: str, finish_delay: float) -> dict:
        started.add(label)
        if len(started) == 2:
            both_started.set()
        await both_started.wait()
        await asyncio.sleep(finish_delay)
        return _snapshot(get_activity_info(ctx))

    async def workflow_func(ctx: WorkflowContext) -> dict:
        first, second = await asyncio.gather(
            probe(ctx, "first", 0, activity_id="probe:first"),
            probe(ctx, "second", 0.02, activity_id="probe:second"),
        )
        return {"first": first, "second": second}

    await _run_test_workflow(_engine(sqlite_storage), instance_id, workflow_func)
    instance = await sqlite_storage.get_instance(instance_id)
    assert instance is not None
    result = instance["output_data"]["result"]

    assert result["first"]["activity_id"] == "probe:first"
    assert result["second"]["activity_id"] == "probe:second"
    assert result["first"]["idempotency_key"] != result["second"]["idempotency_key"]
    assert result["first"]["instance_id"] == result["second"]["instance_id"] == instance_id


async def test_activity_idempotency_key_matches_documented_derivation(
    sqlite_storage, create_test_instance
):
    from edda import get_activity_info

    instance_id = "activity-info-vector-instance"
    activity_id = "charge:1"
    await create_test_instance(
        instance_id=instance_id,
        workflow_name="test_workflow",
        input_data={},
    )
    seen: list[dict[str, Any]] = []

    @activity
    async def charge(ctx: WorkflowContext) -> dict:
        seen.append(_snapshot(get_activity_info(ctx)))
        return {"charged": True}

    async def workflow_func(ctx: WorkflowContext) -> dict:
        return await charge(ctx, activity_id=activity_id)

    await _run_test_workflow(_engine(sqlite_storage), instance_id, workflow_func)

    parts = ["edda.activity.v1", instance_id, 0, activity_id]
    expected = hashlib.sha256(
        json.dumps(parts, separators=(",", ":"), ensure_ascii=False).encode("utf-8")
    ).hexdigest()
    assert len(seen) == 1
    assert seen[0]["idempotency_key"] == expected


async def test_sync_activity_sees_its_info(sqlite_storage, create_test_instance):
    from edda import get_activity_info

    instance_id = "activity-info-sync"
    await create_test_instance(
        instance_id=instance_id,
        workflow_name="test_workflow",
        input_data={},
    )

    @activity
    def sync_probe(ctx: WorkflowContext) -> dict:
        return _snapshot(get_activity_info(ctx))

    @activity(transactional=False)
    def sync_probe_without_transaction(ctx: WorkflowContext) -> dict:
        return _snapshot(get_activity_info(ctx))

    async def workflow_func(ctx: WorkflowContext) -> dict:
        return {
            "transactional": await sync_probe(ctx),
            "plain": await sync_probe_without_transaction(ctx),
        }

    await _run_test_workflow(_engine(sqlite_storage), instance_id, workflow_func)
    instance = await sqlite_storage.get_instance(instance_id)
    assert instance is not None
    result = instance["output_data"]["result"]

    assert result["transactional"]["activity_id"] == "sync_probe:1"
    assert result["plain"]["activity_id"] == "sync_probe_without_transaction:1"
    assert result["transactional"]["attempt"] == result["plain"]["attempt"] == 1
    assert result["transactional"]["idempotency_key"] != result["plain"]["idempotency_key"]
