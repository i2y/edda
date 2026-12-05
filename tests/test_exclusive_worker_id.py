"""Exclusive worker IDs take back the locks of a crashed earlier process."""

import asyncio
import uuid
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, create_async_engine

from edda import EddaApp, WorkflowContext, activity, workflow
from edda.locking import new_lock_identity
from edda.storage.sqlalchemy_storage import SQLAlchemyStorage


def _hex16() -> str:
    return uuid.uuid4().hex[:16]


async def _create_locked_instance(
    storage: SQLAlchemyStorage,
    instance_id: str,
    holder: str,
    *,
    framework: str = "python",
) -> None:
    await storage.create_instance(
        instance_id=instance_id,
        workflow_name="test_workflow",
        source_hash="abc123def456",
        owner_service="test-service",
        input_data={},
        framework=framework,
    )
    assert await storage.try_acquire_lock(instance_id, holder)


async def _lock_row(storage: SQLAlchemyStorage, instance_id: str) -> dict[str, Any]:
    async with AsyncSession(storage.engine) as session:
        row = (
            await session.execute(
                text(
                    "SELECT locked_by, locked_at, lock_expires_at FROM workflow_instances "
                    "WHERE instance_id = :i"
                ),
                {"i": instance_id},
            )
        ).one()
    return {"locked_by": row[0], "locked_at": row[1], "lock_expires_at": row[2]}


async def _system_lock_row(storage: SQLAlchemyStorage, lock_name: str) -> dict[str, Any] | None:
    async with AsyncSession(storage.engine) as session:
        row = (
            await session.execute(
                text("SELECT locked_by FROM system_locks WHERE lock_name = :n"), {"n": lock_name}
            )
        ).one_or_none()
    return None if row is None else {"locked_by": row[0]}


async def test_release_locks_of_worker_matches_only_exact_python_identities(db_storage):
    w1_identity = new_lock_identity("w1")
    rows = {
        "release-me": (w1_identity, "python", False),
        "go-framework": (new_lock_identity("w1"), "go", True),
        "longer-worker-prefix": (f"w1x#{_hex16()}", "python", True),
        "extra-hash": (f"w1#b#{_hex16()}", "python", True),
        "plain-worker": ("w1", "python", True),
        "other-worker": (f"w2#{_hex16()}", "python", True),
        "case-differs": (f"W1#{_hex16()}", "python", True),
    }
    for instance_id, (holder, framework, _kept) in rows.items():
        await _create_locked_instance(db_storage, instance_id, holder, framework=framework)

    other_system_lock = "edda_test_other_system_lock"
    assert await db_storage.try_acquire_system_lock("edda_leader", w1_identity)
    assert await db_storage.try_acquire_system_lock(other_system_lock, w1_identity)

    released = await db_storage.release_locks_of_worker("w1", ["edda_leader"])

    assert released == 1
    for instance_id, (holder, _framework, kept) in rows.items():
        row = await _lock_row(db_storage, instance_id)
        if kept:
            assert row["locked_by"] == holder, instance_id
            assert row["locked_at"] is not None
            assert row["lock_expires_at"] is not None
        else:
            assert row == {"locked_by": None, "locked_at": None, "lock_expires_at": None}
    assert await _system_lock_row(db_storage, "edda_leader") is None
    assert (await _system_lock_row(db_storage, other_system_lock))["locked_by"] == w1_identity


async def test_release_locks_of_worker_does_not_treat_percent_or_underscore_as_wildcards(
    db_storage,
):
    worker_id = "w%_"
    identity = new_lock_identity(worker_id)
    await _create_locked_instance(db_storage, "wildcard-target", identity)
    # These rows share some characters but are not identities of the exact worker id.
    other_a = f"wxy#{_hex16()}"
    other_b = f"w%#{_hex16()}"
    await _create_locked_instance(db_storage, "wildcard-other-a", other_a)
    await _create_locked_instance(db_storage, "wildcard-other-b", other_b)

    released = await db_storage.release_locks_of_worker(worker_id, [])

    assert released == 1
    assert (await _lock_row(db_storage, "wildcard-target"))["locked_by"] is None
    assert (await _lock_row(db_storage, "wildcard-other-a"))["locked_by"] == other_a
    assert (await _lock_row(db_storage, "wildcard-other-b"))["locked_by"] == other_b


async def _seed_crashed_worker_database(db_path: Any, workflow_name: str) -> tuple[str, str]:
    engine = create_async_engine(f"sqlite+aiosqlite:///{db_path}")
    storage = SQLAlchemyStorage(engine)
    await storage.initialize()
    instance_id = "exclusive-crashed-instance"
    source_hash = "exclusive-test-hash"
    await storage.upsert_workflow_definition(workflow_name, source_hash, "async def wf(ctx): pass")
    await storage.create_instance(
        instance_id=instance_id,
        workflow_name=workflow_name,
        source_hash=source_hash,
        owner_service="exclusive-test",
        input_data={},
    )
    instance_holder = new_lock_identity("m1")
    leader_holder = new_lock_identity("m1")
    assert await storage.try_acquire_lock(instance_id, instance_holder, timeout_seconds=3600)
    assert await storage.try_acquire_system_lock("edda_leader", leader_holder, timeout_seconds=3600)
    async with AsyncSession(storage.engine) as session:
        await session.execute(
            text("UPDATE workflow_instances SET locked_at = :locked_at WHERE instance_id = :i"),
            {"locked_at": datetime.now(UTC) - timedelta(hours=1), "i": instance_id},
        )
        await session.commit()
    await storage.close()
    return instance_id, leader_holder


async def _wait_for(predicate, timeout: float = 5.0) -> None:
    deadline = asyncio.get_running_loop().time() + timeout
    while asyncio.get_running_loop().time() < deadline:
        if await predicate():
            return
        await asyncio.sleep(0.01)
    raise AssertionError("condition was not met before the timeout")


async def test_exclusive_worker_takes_back_instance_and_leader_locks(tmp_path):
    @activity(transactional=False)
    async def exclusive_step(ctx: WorkflowContext) -> dict[str, bool]:
        return {"ok": True}

    @workflow
    async def exclusive_recovered_workflow(ctx: WorkflowContext) -> dict[str, bool]:
        return await exclusive_step(ctx)

    db_path = tmp_path / "exclusive.db"
    instance_id, old_leader_holder = await _seed_crashed_worker_database(
        db_path, exclusive_recovered_workflow.name
    )

    app = EddaApp(
        service_name="exclusive-test",
        db_url=f"sqlite:///{db_path}",
        exclusive_worker_id="m1",
        leader_heartbeat_interval=1,
    )
    await app.initialize()
    try:
        assert app.worker_id == "m1"
        app.wake_resumption()

        async def completed() -> bool:
            instance = await app.storage.get_instance(instance_id)
            return instance is not None and instance["status"] == "completed"

        await _wait_for(completed, timeout=4)

        async def leader_acquired() -> bool:
            row = await _system_lock_row(app.storage, "edda_leader")
            return row is not None and row["locked_by"] == app._leader_lock_id

        await _wait_for(leader_acquired, timeout=3)
        row = await _system_lock_row(app.storage, "edda_leader")
        assert row is not None
        assert row["locked_by"] != "m1"
        assert row["locked_by"] != old_leader_holder
        assert row["locked_by"].startswith("m1#")
        assert len(row["locked_by"]) == len("m1") + 17
    finally:
        await app.shutdown()


async def test_an_app_without_exclusive_worker_id_does_not_take_those_locks(tmp_path):
    @workflow
    async def exclusive_unrecovered_workflow(ctx: WorkflowContext) -> dict[str, bool]:
        return {"ok": True}

    db_path = tmp_path / "not-exclusive.db"
    instance_id, old_leader_holder = await _seed_crashed_worker_database(
        db_path, exclusive_unrecovered_workflow.name
    )

    app = EddaApp(
        service_name="not-exclusive-test",
        db_url=f"sqlite:///{db_path}",
        leader_heartbeat_interval=1,
    )
    await app.initialize()
    try:
        assert app._leader_lock_id.startswith(app.worker_id + "#")
        app.wake_resumption()
        await asyncio.sleep(0.3)
        instance = await app.storage.get_instance(instance_id)
        assert instance is not None
        assert instance["status"] == "running"
        assert instance["locked_by"] is not None
        assert instance["locked_by"].startswith("m1#")
        leader = await _system_lock_row(app.storage, "edda_leader")
        assert leader is not None
        assert leader["locked_by"] == old_leader_holder
    finally:
        await app.shutdown()


@pytest.mark.parametrize("worker_id", ["", "bad#worker"])
def test_invalid_exclusive_worker_ids_raise_value_error(worker_id, tmp_path):
    with pytest.raises(ValueError):
        EddaApp(
            service_name="invalid-exclusive",
            db_url=f"sqlite:///{tmp_path / 'invalid.db'}",
            exclusive_worker_id=worker_id,
        )


async def test_the_leader_lock_is_held_under_a_lock_identity_not_the_plain_worker_id(tmp_path):
    app = EddaApp(
        service_name="leader-identity-test",
        db_url=f"sqlite:///{tmp_path / 'leader-identity.db'}",
        leader_heartbeat_interval=1,
    )
    await app.initialize()
    try:

        async def leader_acquired() -> bool:
            row = await _system_lock_row(app.storage, "edda_leader")
            return row is not None and row["locked_by"] == app._leader_lock_id

        await _wait_for(leader_acquired, timeout=3)
        row = await _system_lock_row(app.storage, "edda_leader")
        assert row is not None
        assert row["locked_by"] != app.worker_id
        assert row["locked_by"].startswith(app.worker_id + "#")
        assert len(row["locked_by"]) == len(app.worker_id) + 17
    finally:
        await app.shutdown()


async def test_initialize_fails_and_starts_nothing_when_the_release_fails(tmp_path, monkeypatch):
    app = EddaApp(
        service_name="exclusive-release-fails",
        db_url=f"sqlite:///{tmp_path / 'release-fails.db'}",
        exclusive_worker_id="m1",
    )

    async def failing_release(worker_id: str, system_locks: list[str]) -> int:
        raise RuntimeError("release failed")

    monkeypatch.setattr(app.storage, "release_locks_of_worker", failing_release)

    with pytest.raises(RuntimeError, match="release failed"):
        await app.initialize()

    assert app._background_tasks == []
    assert app._initialized is False
