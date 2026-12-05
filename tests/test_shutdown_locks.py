"""Graceful shutdown hands instance and leader locks back (SEMANTICS §1)."""

import asyncio
import importlib
from typing import Any

import pytest
from sqlalchemy.ext.asyncio import create_async_engine

from edda import EddaApp, WorkflowContext, activity, workflow
from edda.exceptions import RunAbortedError
from edda.locking import workflow_lock
from edda.replay import ReplayEngine
from edda.storage.sqlalchemy_storage import SQLAlchemyStorage


def _unit_app(storage: Any, replay_engine: Any) -> EddaApp:
    """An EddaApp shell for _resume_running_workflows, without background tasks."""
    app = EddaApp(service_name="lock-test", db_url="sqlite+aiosqlite:///:memory:")
    app.storage = storage
    app.replay_engine = replay_engine
    return app


def _only_test_workflow(monkeypatch: pytest.MonkeyPatch) -> None:
    workflow_module = importlib.import_module("edda.workflow")
    monkeypatch.setattr(
        workflow_module,
        "get_all_workflows",
        lambda: {"test_workflow": object()},
    )


class BlockingReplayEngine:
    def __init__(self) -> None:
        self.started = asyncio.Event()
        self.instance_id: str | None = None

    async def resume_by_name(self, instance_id: str, *_args: Any, **_kwargs: Any) -> None:
        self.instance_id = instance_id
        self.started.set()
        await asyncio.Event().wait()

    async def perform_after_run(self, instance_id: str) -> None:
        pass


class CancelIntoErrorReplayEngine(BlockingReplayEngine):
    """A run whose cancellation comes out as another error.

    A database driver interrupted in the middle of a statement can raise its
    own error instead of CancelledError.
    """

    def __init__(self) -> None:
        super().__init__()
        self.converts = True

    async def resume_by_name(self, instance_id: str, *_args: Any, **_kwargs: Any) -> None:
        self.instance_id = instance_id
        self.started.set()
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            if self.converts:
                raise RuntimeError("connection invalidated mid-statement") from None
            raise


async def test_shutdown_releases_the_leader_lock_even_when_not_marked_leader(tmp_path):
    db_path = tmp_path / "leader.db"
    app = EddaApp(service_name="leader-test", db_url=f"sqlite:///{db_path}")
    await app.initialize()

    # The row is this worker's, whether or not the election loop has set its flag.
    assert await app.storage.try_acquire_system_lock(
        "edda_leader", app._leader_lock_id, timeout_seconds=300
    )
    app._is_leader = False
    await app.shutdown()

    engine = create_async_engine(f"sqlite+aiosqlite:///{db_path}")
    storage = SQLAlchemyStorage(engine)
    try:
        assert await storage.try_acquire_system_lock(
            "edda_leader", "another-worker", timeout_seconds=45
        )
    finally:
        await storage.close()


async def test_cancelled_resume_releases_the_started_claim_and_leaves_unclaimed_instances_unlocked(
    sqlite_storage, create_test_instance, monkeypatch
):
    _only_test_workflow(monkeypatch)
    first = await create_test_instance(
        instance_id="cancel-batch-a",
        workflow_name="test_workflow",
        input_data={},
    )
    second = await create_test_instance(
        instance_id="cancel-batch-b",
        workflow_name="test_workflow",
        input_data={},
    )
    replay = BlockingReplayEngine()
    app = _unit_app(sqlite_storage, replay)

    task = asyncio.create_task(app._resume_running_workflows())
    await asyncio.wait_for(replay.started.wait(), timeout=1)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task

    assert replay.instance_id in {first, second}
    not_started = second if replay.instance_id == first else first
    for instance_id in (replay.instance_id, not_started):
        instance = await sqlite_storage.get_instance(instance_id)
        assert instance is not None
        assert instance["locked_by"] is None


async def test_claim_cancelled_after_commit_releases_the_claimed_instance(
    sqlite_storage, create_test_instance, monkeypatch
):
    _only_test_workflow(monkeypatch)
    instance_ids = [
        await create_test_instance(
            instance_id=f"cancel-claim-{suffix}",
            workflow_name="test_workflow",
            input_data={},
        )
        for suffix in ("a", "b")
    ]
    replay = BlockingReplayEngine()
    app = _unit_app(sqlite_storage, replay)

    original_claim = sqlite_storage.claim_resumable_workflows
    claim_committed = asyncio.Event()
    finish_claim = asyncio.Event()
    claim_limits: list[int | None] = []
    claimed_instance_ids: list[str] = []

    async def claim_then_wait(**kwargs: Any) -> list[dict[str, Any]]:
        claim_limits.append(kwargs["limit"])
        claimed = await original_claim(**kwargs)
        claimed_instance_ids.extend(workflow["instance_id"] for workflow in claimed)
        claim_committed.set()
        await finish_claim.wait()
        return claimed

    monkeypatch.setattr(sqlite_storage, "claim_resumable_workflows", claim_then_wait)

    task = asyncio.create_task(app._resume_running_workflows())
    await asyncio.wait_for(claim_committed.wait(), timeout=1)
    task.cancel()
    finish_claim.set()
    with pytest.raises(asyncio.CancelledError):
        await task

    assert claim_limits == [1]
    assert len(claimed_instance_ids) == 1
    assert set(claimed_instance_ids) <= set(instance_ids)
    for instance_id in instance_ids:
        instance = await sqlite_storage.get_instance(instance_id)
        assert instance is not None
        assert instance["locked_by"] is None


async def test_resume_cycle_runs_an_aborted_instance_once(sqlite_storage):
    """A claim cycle runs each instance at most once. An aborted run leaves its
    instance ready to claim; claiming it again in the same cycle would replay
    it up to the batch size each cycle, where the same error may well end
    every run."""
    runs: list[str] = []

    @workflow
    async def aborts_every_run_workflow(ctx: WorkflowContext) -> dict[str, bool]:
        runs.append(ctx.instance_id)
        raise RunAbortedError(RuntimeError("storage went away"))

    app = EddaApp(
        service_name="aborted-once-per-cycle",
        db_url="sqlite+aiosqlite:///:memory:",
        max_workflows_per_batch=10,
    )
    replay = ReplayEngine(
        storage=sqlite_storage,
        service_name="aborted-once-per-cycle",
        worker_id=app.worker_id,
    )
    app.storage = sqlite_storage
    app.replay_engine = replay

    instance_id = await replay.create_workflow_instance(
        aborts_every_run_workflow.name,
        aborts_every_run_workflow.func,
        {},
    )

    await asyncio.wait_for(app._resume_running_workflows(), timeout=5)

    assert runs == [instance_id]
    instance = await sqlite_storage.get_instance(instance_id)
    assert instance is not None
    assert instance["status"] == "running"
    assert instance["locked_by"] is None


async def test_resume_claims_each_instance_just_before_it_runs(sqlite_storage, monkeypatch):
    entered_first_activity = asyncio.Event()
    release_first_activity = asyncio.Event()
    activity_entries: list[str] = []

    @activity(transactional=False)
    async def blocking_step(ctx: WorkflowContext) -> dict[str, bool]:
        activity_entries.append(ctx.instance_id)
        entered_first_activity.set()
        await release_first_activity.wait()
        return {"ok": True}

    @workflow
    async def claim_one_at_a_time_workflow(ctx: WorkflowContext) -> dict[str, bool]:
        return await blocking_step(ctx)

    original_claim = sqlite_storage.claim_resumable_workflows
    claim_limits: list[int | None] = []
    claim_identities: list[str] = []

    async def claim_and_record(**kwargs: Any) -> list[dict[str, Any]]:
        claim_limits.append(kwargs["limit"])
        claim_identities.append(kwargs["worker_id"])
        return await original_claim(**kwargs)

    monkeypatch.setattr(sqlite_storage, "claim_resumable_workflows", claim_and_record)

    app = EddaApp(
        service_name="claim-one-at-a-time",
        db_url="sqlite+aiosqlite:///:memory:",
        max_workflows_per_batch=10,
    )
    replay = ReplayEngine(
        storage=sqlite_storage,
        service_name="claim-one-at-a-time",
        worker_id=app.worker_id,
    )
    app.storage = sqlite_storage
    app.replay_engine = replay

    instance_ids = [
        await replay.create_workflow_instance(
            claim_one_at_a_time_workflow.name,
            claim_one_at_a_time_workflow.func,
            {},
        )
        for _ in range(3)
    ]

    task = asyncio.create_task(app._resume_running_workflows())
    try:
        await asyncio.wait_for(entered_first_activity.wait(), timeout=1)
        assert activity_entries
        running_instance = activity_entries[0]

        for instance_id in instance_ids:
            if instance_id == running_instance:
                continue
            instance = await sqlite_storage.get_instance(instance_id)
            assert instance is not None
            assert instance["locked_by"] is None

        release_first_activity.set()
        assert await asyncio.wait_for(task, timeout=5) == 3
        assert claim_limits == [1, 1, 1, 1]
        assert len(set(claim_identities)) == len(claim_identities)

        for instance_id in instance_ids:
            instance = await sqlite_storage.get_instance(instance_id)
            assert instance is not None
            assert instance["status"] == "completed"
    finally:
        release_first_activity.set()
        if not task.done():
            task.cancel()
        await asyncio.gather(task, return_exceptions=True)


async def test_workflow_lock_acquisition_interrupted_after_commit_releases_the_lock(
    sqlite_storage, create_test_instance
):
    instance_id = await create_test_instance(
        instance_id="cancel-acquire-instance",
        workflow_name="test_workflow",
        input_data={},
    )
    committed = asyncio.Event()
    finish_acquire = asyncio.Event()
    lock_id = "worker-1#test-epoch"
    storage = sqlite_storage

    class CommitThenWaitStorage:
        def __getattr__(self, name: str) -> Any:
            return getattr(storage, name)

        async def try_acquire_lock(self, *args: Any, **kwargs: Any) -> bool:
            acquired = await storage.try_acquire_lock(*args, **kwargs)
            committed.set()
            await finish_acquire.wait()
            return acquired

    wrapped = CommitThenWaitStorage()

    async def acquire() -> None:
        async with workflow_lock(wrapped, instance_id, lock_id):
            pass

    task = asyncio.create_task(acquire())
    await asyncio.wait_for(committed.wait(), timeout=1)
    task.cancel()
    finish_acquire.set()
    with pytest.raises(asyncio.CancelledError):
        await task

    instance = await sqlite_storage.get_instance(instance_id)
    assert instance is not None
    assert instance["locked_by"] is None


async def test_cancelled_batch_resume_stops_when_the_run_turns_the_cancel_into_an_error(
    sqlite_storage, create_test_instance, monkeypatch
):
    _only_test_workflow(monkeypatch)
    first = await create_test_instance(
        instance_id="cancel-error-a",
        workflow_name="test_workflow",
        input_data={},
    )
    second = await create_test_instance(
        instance_id="cancel-error-b",
        workflow_name="test_workflow",
        input_data={},
    )
    replay = CancelIntoErrorReplayEngine()
    app = _unit_app(sqlite_storage, replay)

    task = asyncio.create_task(app._resume_running_workflows())
    await asyncio.wait_for(replay.started.wait(), timeout=1)
    task.cancel()
    # Before, the error was logged as a failed resume and the batch went on
    # to the next claimed instance.
    with pytest.raises(asyncio.CancelledError):
        await asyncio.wait_for(task, timeout=2)

    not_started = second if replay.instance_id == first else first
    instance = await sqlite_storage.get_instance(not_started)
    assert instance is not None
    assert instance["locked_by"] is None


async def test_resume_loop_ends_when_a_run_turns_the_cancel_into_an_error(
    sqlite_storage, create_test_instance, monkeypatch
):
    _only_test_workflow(monkeypatch)
    await create_test_instance(
        instance_id="cancel-loop-a",
        workflow_name="test_workflow",
        input_data={},
    )
    await create_test_instance(
        instance_id="cancel-loop-b",
        workflow_name="test_workflow",
        input_data={},
    )
    replay = CancelIntoErrorReplayEngine()
    app = _unit_app(sqlite_storage, replay)
    app._resume_wake_event = None

    loop = asyncio.create_task(app._resume_running_workflows_periodically(interval=0.01))
    try:
        await asyncio.wait_for(replay.started.wait(), timeout=5)
        loop.cancel()
        # shutdown() waits for this task. Before, the loop logged the error
        # and kept polling, so shutdown never returned.
        done, _ = await asyncio.wait({loop}, timeout=3)
        assert loop in done
        assert loop.cancelled()
    finally:
        # Let a loop that is still running end, so a failure does not hang.
        replay.converts = False
        if not loop.done():
            loop.cancel()
            await asyncio.wait({loop}, timeout=3)
