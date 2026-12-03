"""Regression tests for timer rows overtaken after the timer scan."""

import asyncio
from datetime import UTC, datetime, timedelta

import pytest
from sqlalchemy import select, text
from sqlalchemy.ext.asyncio import AsyncSession

from edda.app import EddaApp
from edda.channels import sleep
from edda.context import WorkflowContext
from edda.replay import ReplayEngine
from edda.storage.sqlalchemy_storage import WorkflowTimerSubscription
from edda.workflow import set_replay_engine, workflow

pytestmark = pytest.mark.multidb


@pytest.fixture
def replay_engine(sqlite_storage):
    engine = ReplayEngine(
        storage=sqlite_storage,
        service_name="stale-timer-test",
        worker_id="stale-timer-worker",
    )
    set_replay_engine(engine)
    yield engine
    set_replay_engine(None)


def _handler_app(storage, engine):
    """An EddaApp whose timer handler runs against the test storage."""
    app = EddaApp(service_name="stale-timer-test", db_url="sqlite+aiosqlite:///:memory:")
    app.storage = storage
    app.replay_engine = engine
    return app


def _db_ts(storage, dt):
    """Bind a UTC datetime for a TIMESTAMP column in raw SQL."""
    if storage.engine.dialect.name == "sqlite":
        return dt.astimezone(UTC).strftime("%Y-%m-%d %H:%M:%S")
    return dt.astimezone(UTC).replace(tzinfo=None)


async def _timer_rows(storage, instance_id):
    async with AsyncSession(storage.engine) as session:
        result = await session.execute(
            select(WorkflowTimerSubscription)
            .where(WorkflowTimerSubscription.instance_id == instance_id)
            .order_by(WorkflowTimerSubscription.id)
        )
        return [(row.id, row.timer_id) for row in result.scalars()]


async def _capture_timer(storage, instance_id, timer_id):
    """Capture one timer row in the shape returned by find_expired_timers."""
    async with AsyncSession(storage.engine) as session:
        result = await session.execute(
            select(WorkflowTimerSubscription).where(
                WorkflowTimerSubscription.instance_id == instance_id,
                WorkflowTimerSubscription.timer_id == timer_id,
            )
        )
        row = result.scalar_one()

    instance = await storage.get_instance(instance_id)
    assert instance is not None
    return {
        "id": row.id,
        "instance_id": row.instance_id,
        "timer_id": row.timer_id,
        "expires_at": row.expires_at.isoformat(),
        "activity_id": row.activity_id,
        "workflow_name": instance["workflow_name"],
        "status": instance["status"],
    }


async def _make_timer_due(storage, timer_row_id):
    async with storage.engine.begin() as conn:
        await conn.execute(
            text("UPDATE workflow_timer_subscriptions SET expires_at = :t WHERE id = :id"),
            {
                "id": timer_row_id,
                "t": _db_ts(storage, datetime.now(UTC) - timedelta(seconds=5)),
            },
        )


async def _wait_for_timer_wait(storage, instance_id, timer_id, input_data=None):
    deadline = asyncio.get_running_loop().time() + 2
    while asyncio.get_running_loop().time() < deadline:
        instance = await storage.get_instance(instance_id)
        rows = await _timer_rows(storage, instance_id)
        if (
            instance is not None
            and instance["status"] == "waiting_for_timer"
            and instance["locked_by"] is None
            and (input_data is None or instance["input_data"] == input_data)
        ):
            matching = [row_id for row_id, row_timer_id in rows if row_timer_id == timer_id]
            if matching:
                return matching[0]
        await asyncio.sleep(0.01)
    instance = await storage.get_instance(instance_id)
    rows = await _timer_rows(storage, instance_id)
    raise AssertionError(f"not waiting for {timer_id}: instance={instance}, timers={rows}")


@pytest.mark.asyncio
async def test_stale_timer_read_does_not_fire_into_the_next_recur_iteration(
    sqlite_storage, replay_engine
):
    @workflow
    async def timer_recur_stale_read_wf(ctx: WorkflowContext, iteration: int = 0) -> dict:
        if iteration == 0:
            await sleep(ctx, 1)
            await ctx.recur(iteration=1)
        await sleep(ctx, 3600)
        return {"done": iteration}

    instance_id = await timer_recur_stale_read_wf.start(iteration=0)
    first_row_id = await _wait_for_timer_wait(
        sqlite_storage, instance_id, "sleep:1", input_data={"iteration": 0}
    )
    captured = await _capture_timer(sqlite_storage, instance_id, "sleep:1")
    assert captured["id"] == first_row_id

    await _make_timer_due(sqlite_storage, first_row_id)
    app = _handler_app(sqlite_storage, replay_engine)
    await app._check_expired_timers()

    second_row_id = await _wait_for_timer_wait(
        sqlite_storage, instance_id, "sleep:1", input_data={"iteration": 1}
    )
    assert second_row_id != first_row_id

    await app._handle_expired_timer(captured)

    instance = await sqlite_storage.get_instance(instance_id)
    assert instance is not None
    assert (instance["status"], instance["locked_by"]) == ("waiting_for_timer", None)
    assert await _timer_rows(sqlite_storage, instance_id) == [(second_row_id, "sleep:1")]
    history = await sqlite_storage.get_history(instance_id)
    assert not any(
        h["activity_id"] == "sleep:1" and h["event_type"] == "TimerExpired" for h in history
    )


@pytest.mark.asyncio
async def test_stale_read_of_an_already_fired_timer_leaves_the_next_timer_alone(
    sqlite_storage, replay_engine, monkeypatch
):
    @workflow
    async def timer_already_fired_stale_read_wf(ctx: WorkflowContext) -> dict:
        await sleep(ctx, 1)
        await sleep(ctx, 3600)
        return {"done": True}

    instance_id = await timer_already_fired_stale_read_wf.start()
    first_row_id = await _wait_for_timer_wait(sqlite_storage, instance_id, "sleep:1")
    captured = await _capture_timer(sqlite_storage, instance_id, "sleep:1")

    await _make_timer_due(sqlite_storage, first_row_id)
    app = _handler_app(sqlite_storage, replay_engine)
    await app._check_expired_timers()

    second_row_id = await _wait_for_timer_wait(sqlite_storage, instance_id, "sleep:2")
    assert second_row_id != first_row_id

    resumed = []

    async def resume_spy(*args, **kwargs):
        resumed.append((args, kwargs))

    monkeypatch.setattr(replay_engine, "resume_by_name", resume_spy)
    await app._handle_expired_timer(captured)

    instance = await sqlite_storage.get_instance(instance_id)
    assert instance is not None
    assert (instance["status"], instance["locked_by"]) == ("waiting_for_timer", None)
    assert await _timer_rows(sqlite_storage, instance_id) == [(second_row_id, "sleep:2")]
    assert resumed == []
    history = await sqlite_storage.get_history(instance_id)
    assert [(h["activity_id"], h["event_type"]) for h in history] == [("sleep:1", "TimerExpired")]


@pytest.mark.asyncio
async def test_remove_timer_subscription_by_id_deletes_only_that_row(
    sqlite_storage, create_test_instance
):
    instance_id = await create_test_instance(
        instance_id="timer-row-id-test",
        workflow_name="timer_row_id_workflow",
        input_data={},
    )
    await sqlite_storage.update_instance_status(instance_id, "running")
    worker_id = "timer-row-worker"
    expires_at = datetime.now(UTC) + timedelta(hours=1)

    assert await sqlite_storage.try_acquire_lock(instance_id, worker_id)
    await sqlite_storage.register_timer_subscription_and_release_lock(
        instance_id=instance_id,
        worker_id=worker_id,
        timer_id="sleep:1",
        expires_at=expires_at,
        activity_id="sleep:1",
    )
    first_row_id = (await _timer_rows(sqlite_storage, instance_id))[0][0]

    assert await sqlite_storage.remove_timer_subscription_by_id(first_row_id) is True
    assert await sqlite_storage.remove_timer_subscription_by_id(first_row_id) is False

    assert await sqlite_storage.try_acquire_lock(instance_id, worker_id)
    await sqlite_storage.register_timer_subscription_and_release_lock(
        instance_id=instance_id,
        worker_id=worker_id,
        timer_id="sleep:1",
        expires_at=expires_at,
        activity_id="sleep:1",
    )
    second_row_id = (await _timer_rows(sqlite_storage, instance_id))[0][0]
    assert second_row_id != first_row_id

    assert await sqlite_storage.remove_timer_subscription_by_id(first_row_id) is False
    assert await _timer_rows(sqlite_storage, instance_id) == [(second_row_id, "sleep:1")]
