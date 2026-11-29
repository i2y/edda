"""
A delivery hands the waiting subscriber the oldest message it may receive
(SEMANTICS §3), whichever publish woke it.

Each publish wakes the waiting subscribers after its commit, and the wakes of
two publishes run in either order. Were the wake of the later message to
deliver that message, the cursor would pass the earlier one: skipped if its
own wake comes while the subscriber runs, and delivered with the cursor moved
back if it comes once the subscriber waits again (the later message then
comes twice). A competing subscriber would take its messages out of order,
and a wait_event would not take the older of its two channels first.
"""

from typing import Any

import pytest
from sqlalchemy import text

from edda.locking import new_lock_identity

pytestmark = pytest.mark.multidb


async def _publish(storage: Any, channel: str, n: int) -> dict[str, Any]:
    message_id = await storage.publish_to_channel(channel, {"n": n}, {})
    async with storage.engine.connect() as conn:
        row_id = (
            await conn.execute(
                text("SELECT id FROM channel_messages WHERE message_id = :m"), {"m": message_id}
            )
        ).scalar_one()
    return {"message_id": message_id, "id": row_id, "channel": channel, "data": {"n": n}}


async def _wait(
    storage: Any, instance_id: str, channel: str, activity_id: str, also: list[str] | None = None
) -> None:
    """The instance waits in a receive on channel (and also), as activity_id."""
    lock_id = new_lock_identity("run")
    assert await storage.try_acquire_lock(instance_id, lock_id)
    registered = await storage.register_channel_receive_and_release_lock(
        instance_id, lock_id, channel, activity_id, also_channels=also or []
    )
    assert registered is True


async def _wake(storage: Any, instance_id: str, trigger: dict[str, Any]) -> dict[str, Any] | None:
    """The delivery to instance_id that the publish of trigger makes."""
    delivered: dict[str, Any] | None = await storage.deliver_channel_message(
        instance_id,
        trigger["channel"],
        trigger["message_id"],
        trigger["data"],
        {},
        new_lock_identity("waker"),
    )
    instance = await storage.get_instance(instance_id)
    assert instance["locked_by"] is None, "the delivery left the instance locked"
    return delivered


async def _recorded(storage: Any, instance_id: str, activity_id: str) -> dict[str, Any] | None:
    """The receive record of the wait activity_id, or None."""
    for entry in await storage.get_history(instance_id):
        if entry["activity_id"] == activity_id and entry["event_type"] == "ChannelMessageReceived":
            record: dict[str, Any] = entry["event_data"]
            return record
    return None


async def _pending(storage: Any, instance_id: str, channel: str) -> list[int]:
    """The n of the messages pending for instance_id on channel."""
    return [
        m["data"]["n"] for m in await storage.get_pending_channel_messages(instance_id, channel)
    ]


async def _resume(storage: Any, instance_id: str, channel: str, activity_id: str) -> list[int]:
    """Run instance_id as the engine does after a delivery: take the messages
    pending on channel, the oldest first, as receive does, then wait on it
    again as activity_id. Returns the n of the messages it took."""
    lock_id = new_lock_identity("run")
    assert await storage.try_acquire_lock(instance_id, lock_id)
    took = []
    for message in await storage.get_pending_channel_messages(instance_id, channel):
        await storage.update_delivery_cursor(channel, instance_id, message["id"])
        took.append(message["data"]["n"])
    registered = await storage.register_channel_receive_and_release_lock(
        instance_id, lock_id, channel, activity_id
    )
    assert registered is True
    return took


@pytest.mark.parametrize("direct", [False, True], ids=["broadcast", "direct"])
async def test_a_late_wake_while_the_subscriber_runs_skips_nothing(
    sqlite_storage, create_test_instance, direct
):
    instance_id = await create_test_instance(f"late-running-{direct}", "wf", {})
    # A direct channel (the instance's mailbox) keeps a cursor like a broadcast one.
    channel = f"ticks:{instance_id}" if direct else "ticks"
    await sqlite_storage.subscribe_to_channel(instance_id, channel, "broadcast")
    await _wait(sqlite_storage, instance_id, channel, "receive_ticks:1")
    m1 = await _publish(sqlite_storage, channel, 1)
    m2 = await _publish(sqlite_storage, channel, 2)

    # The wake of the later message runs first, the earlier one's while the
    # subscriber runs (it is not waiting: nothing to deliver into).
    assert await _wake(sqlite_storage, instance_id, m2) is not None
    first = await _recorded(sqlite_storage, instance_id, "receive_ticks:1")
    assert await _wake(sqlite_storage, instance_id, m1) is None

    got = [first["data"]["n"]] if first else []
    got += await _pending(sqlite_storage, instance_id, channel)  # its next receive takes them
    assert got == [1, 2], "each message once, in order"
    assert first is not None and first["id"] == m1["message_id"]


@pytest.mark.parametrize("direct", [False, True], ids=["broadcast", "direct"])
async def test_a_late_wake_once_the_subscriber_waits_again_delivers_nothing_twice(
    sqlite_storage, create_test_instance, direct
):
    instance_id = await create_test_instance(f"late-waiting-{direct}", "wf", {})
    channel = f"ticks:{instance_id}" if direct else "ticks"
    await sqlite_storage.subscribe_to_channel(instance_id, channel, "broadcast")
    await _wait(sqlite_storage, instance_id, channel, "receive_ticks:1")
    m1 = await _publish(sqlite_storage, channel, 1)
    m2 = await _publish(sqlite_storage, channel, 2)

    await _wake(sqlite_storage, instance_id, m2)
    got = []
    first = await _recorded(sqlite_storage, instance_id, "receive_ticks:1")
    if first is not None:
        got.append(first["data"]["n"])
    got += await _resume(sqlite_storage, instance_id, channel, "receive_ticks:2")
    # The wake of the earlier message, already received, comes last.
    await _wake(sqlite_storage, instance_id, m1)
    second = await _recorded(sqlite_storage, instance_id, "receive_ticks:2")
    if second is not None:
        got.append(second["data"]["n"])
    got += await _pending(sqlite_storage, instance_id, channel)

    assert got == [1, 2], "each message once, in order"
    # Nothing to deliver: the wait is left as it was.
    subscription = await sqlite_storage.get_channel_subscription(instance_id, channel)
    assert subscription["activity_id"] == "receive_ticks:2"
    instance = await sqlite_storage.get_instance(instance_id)
    assert instance["status"] == "waiting_for_message"


async def test_a_wait_event_takes_the_older_of_its_two_channels(
    sqlite_storage, create_test_instance
):
    """wait_event waits on the event type and on the instance's direct
    channel: the wake of a message on either delivers the oldest of both."""
    instance_id = await create_test_instance("paired-wait", "wf", {})
    mailbox = f"payment.done:{instance_id}"
    for channel in ("payment.done", mailbox):
        await sqlite_storage.subscribe_to_channel(instance_id, channel, "broadcast")
    await _wait(sqlite_storage, instance_id, "payment.done", "receive_payment.done:1", [mailbox])
    typed = await _publish(sqlite_storage, "payment.done", 1)
    targeted = await _publish(sqlite_storage, mailbox, 2)

    delivered = await _wake(sqlite_storage, instance_id, targeted)

    assert delivered is not None
    record = await _recorded(sqlite_storage, instance_id, "receive_payment.done:1")
    assert record is not None
    assert (record["channel"], record["data"]) == ("payment.done", {"n": 1})
    assert record["id"] == typed["message_id"]
    assert await _pending(sqlite_storage, instance_id, "payment.done") == []
    assert await _pending(sqlite_storage, instance_id, mailbox) == [2]
    for channel in ("payment.done", mailbox):
        subscription = await sqlite_storage.get_channel_subscription(instance_id, channel)
        assert subscription["activity_id"] is None, f"the wait on {channel} was left"


async def test_a_competing_subscriber_takes_the_oldest_message_it_can_claim(
    sqlite_storage, create_test_instance
):
    """Here not the oldest message, which another live instance holds a
    fresh claim on, and not the one whose publish woke the subscriber."""
    worker = await create_test_instance("competing-worker", "wf", {})
    other = await create_test_instance("competing-other", "wf", {})
    for instance_id in (worker, other):
        await sqlite_storage.subscribe_to_channel(instance_id, "jobs", "competing")
    await _wait(sqlite_storage, worker, "jobs", "receive_jobs:1")
    q1 = await _publish(sqlite_storage, "jobs", 1)
    q2 = await _publish(sqlite_storage, "jobs", 2)
    q3 = await _publish(sqlite_storage, "jobs", 3)
    assert await sqlite_storage.claim_channel_message(q1["message_id"], other)

    assert await _wake(sqlite_storage, worker, q3) is not None

    record = await _recorded(sqlite_storage, worker, "receive_jobs:1")
    assert record is not None and record["data"] == {"n": 2}
    assert record["id"] == q2["message_id"]
    async with sqlite_storage.engine.connect() as conn:
        left = (await conn.execute(text("SELECT data FROM channel_messages ORDER BY id"))).scalars()
        # The delivered message is consumed, the others are kept.
        assert list(left) == ['{"n": 1}', '{"n": 3}']


async def test_a_wake_with_nothing_to_deliver_leaves_the_wait(sqlite_storage, create_test_instance):
    """The woken message was received already (or consumed by another
    competing subscriber): nothing is recorded, the subscriber keeps waiting."""
    instance_id = await create_test_instance("nothing-to-deliver", "wf", {})
    await sqlite_storage.subscribe_to_channel(instance_id, "ticks", "broadcast")
    m1 = await _publish(sqlite_storage, "ticks", 1)
    [pending] = await sqlite_storage.get_pending_channel_messages(instance_id, "ticks")
    await sqlite_storage.update_delivery_cursor("ticks", instance_id, pending["id"])
    await _wait(sqlite_storage, instance_id, "ticks", "receive_ticks:1")

    assert await _wake(sqlite_storage, instance_id, m1) is None

    assert await sqlite_storage.get_history(instance_id) == []
    subscription = await sqlite_storage.get_channel_subscription(instance_id, "ticks")
    assert subscription["activity_id"] == "receive_ticks:1"
    assert subscription["cursor_message_id"] == m1["id"]
    instance = await sqlite_storage.get_instance(instance_id)
    assert instance["status"] == "waiting_for_message"
