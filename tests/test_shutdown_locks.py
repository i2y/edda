"""Graceful shutdown hands instance and leader locks back (SEMANTICS §1)."""

import asyncio
import importlib
from typing import Any

import pytest
from sqlalchemy.ext.asyncio import create_async_engine

from edda import EddaApp
from edda.locking import workflow_lock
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
        "edda_leader", app.worker_id, timeout_seconds=300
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


async def test_cancelled_batch_resume_releases_claimed_instances_not_yet_started(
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
    instance = await sqlite_storage.get_instance(not_started)
    assert instance is not None
    assert instance["locked_by"] is None


async def test_claim_cancelled_after_commit_releases_every_claimed_instance(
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

    async def claim_then_wait(**kwargs: Any) -> list[dict[str, Any]]:
        claimed = await original_claim(**kwargs)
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

    for instance_id in instance_ids:
        instance = await sqlite_storage.get_instance(instance_id)
        assert instance is not None
        assert instance["locked_by"] is None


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
