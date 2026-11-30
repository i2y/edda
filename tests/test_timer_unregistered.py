"""Expired waits of workflows registered on another worker are still consumed."""

import uuid
from datetime import UTC, datetime, timedelta

import pytest
from sqlalchemy import text

from edda.app import EddaApp
from edda.locking import new_lock_identity
from edda.replay import ReplayEngine
from edda.workflow import get_all_workflows, set_replay_engine


@pytest.fixture
def replay_engine(sqlite_storage):
    engine = ReplayEngine(storage=sqlite_storage, service_name="timer-test", worker_id="timer-w")
    set_replay_engine(engine)
    yield engine
    set_replay_engine(None)


def _handler_app(storage, engine):
    """An EddaApp whose wake-up handlers run against the test storage."""
    app = EddaApp(service_name="timer-unregistered-test", db_url="sqlite+aiosqlite:///:memory:")
    app.storage = storage
    app.replay_engine = engine
    return app


async def _timer_ids(storage, instance_id):
    async with storage.engine.begin() as conn:
        rows = await conn.execute(
            text("SELECT timer_id FROM workflow_timer_subscriptions WHERE instance_id = :i"),
            {"i": instance_id},
        )
        return [row[0] for row in rows]


async def _make_expired_timer_waiter(sqlite_storage, create_test_instance):
    workflow_name = f"wf-not-registered-{uuid.uuid4().hex}"
    assert workflow_name not in get_all_workflows()
    instance_id = f"timer-unregistered-{uuid.uuid4().hex}"
    await create_test_instance(instance_id, workflow_name, {})

    holder = new_lock_identity("test-worker")
    assert await sqlite_storage.try_acquire_lock(instance_id, holder)
    await sqlite_storage.register_timer_subscription_and_release_lock(
        instance_id=instance_id,
        worker_id=holder,
        timer_id="sleep:1",
        expires_at=datetime.now(UTC) - timedelta(seconds=1),
        activity_id="sleep:1",
    )
    return instance_id, workflow_name


@pytest.mark.asyncio
async def test_expired_timer_of_unregistered_workflow_is_consumed_without_resuming(
    sqlite_storage, create_test_instance, replay_engine, monkeypatch
):
    instance_id, _workflow_name = await _make_expired_timer_waiter(
        sqlite_storage, create_test_instance
    )
    assert (await sqlite_storage.get_instance(instance_id))["status"] == "waiting_for_timer"

    resumed = []

    async def resume_spy(*args, **kwargs):
        resumed.append((args, kwargs))

    monkeypatch.setattr(replay_engine, "resume_by_name", resume_spy)
    await _handler_app(sqlite_storage, replay_engine)._check_expired_timers()

    instance = await sqlite_storage.get_instance(instance_id)
    assert (instance["status"], instance["locked_by"]) == ("running", None)
    history = await sqlite_storage.get_history(instance_id)
    assert [(h["activity_id"], h["event_type"]) for h in history] == [("sleep:1", "TimerExpired")]
    assert await _timer_ids(sqlite_storage, instance_id) == []
    assert resumed == []


async def _make_expired_receive_waiter(sqlite_storage, create_test_instance):
    workflow_name = f"wf-receive-not-registered-{uuid.uuid4().hex}"
    assert workflow_name not in get_all_workflows()
    instance_id = f"receive-unregistered-{uuid.uuid4().hex}"
    await create_test_instance(instance_id, workflow_name, {})
    await sqlite_storage.subscribe_to_channel(instance_id, "inbox-unregistered", mode="broadcast")

    holder = new_lock_identity("test-worker")
    assert await sqlite_storage.try_acquire_lock(instance_id, holder)
    registered = await sqlite_storage.register_channel_receive_and_release_lock(
        instance_id=instance_id,
        worker_id=holder,
        channel="inbox-unregistered",
        activity_id="receive:1",
        timeout_seconds=-1,
    )
    assert registered
    return instance_id, workflow_name


@pytest.mark.asyncio
async def test_receive_timeout_of_unregistered_workflow_is_consumed_without_resuming(
    sqlite_storage, create_test_instance, replay_engine, monkeypatch
):
    instance_id, _workflow_name = await _make_expired_receive_waiter(
        sqlite_storage, create_test_instance
    )
    assert (await sqlite_storage.get_instance(instance_id))["status"] == "waiting_for_message"

    resumed = []

    async def resume_spy(*args, **kwargs):
        resumed.append((args, kwargs))

    monkeypatch.setattr(replay_engine, "resume_by_name", resume_spy)
    await _handler_app(sqlite_storage, replay_engine)._check_expired_message_subscriptions()

    instance = await sqlite_storage.get_instance(instance_id)
    assert (instance["status"], instance["locked_by"]) == ("running", None)
    history = await sqlite_storage.get_history(instance_id)
    assert [(h["activity_id"], h["event_type"]) for h in history] == [
        ("receive:1", "MessageTimeout")
    ]
    subscription = await sqlite_storage.get_channel_subscription(instance_id, "inbox-unregistered")
    assert (subscription["activity_id"], subscription["timeout_at"]) == (None, None)
    assert resumed == []
