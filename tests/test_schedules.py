"""Complete port of romancy schedules_test.go (SEMANTICS §10)."""

import asyncio
import json
from datetime import UTC, datetime, timedelta

import pytest

from edda import (
    EddaApp,
    Schedule,
    ScheduleExistsError,
    ScheduleNotFoundError,
    WorkflowContext,
    activity,
    receive,
    subscribe,
    workflow,
)
from edda.compensation import on_failure
from edda.exceptions import AppNotRunningError, InvalidArgumentError, RequestRejectedError
from edda.locking import new_lock_identity
from edda.requests import app_request, request_reply_channel
from edda.schedules import (
    SCHEDULE_CHANNEL,
    decode_state,
    definition_to_schedule,
    due_schedule_fire_times,
    find_schedule_instance,
    first_schedule_fire_after,
    initial_state,
    plan_schedule_due_for_times,
    schedule_run_instance_id,
    validate_schedule,
)
from edda.workflow import _workflow_registry

EPOCH = datetime(1970, 1, 1, tzinfo=UTC)


@pytest.fixture
async def app(tmp_path):
    app = EddaApp(service_name="schedule-test", db_url=f"sqlite:///{tmp_path / 'schedules.db'}")
    await app.initialize()
    yield app
    if app._initialized:
        await app.shutdown()


def make_test_definition(schedule_id="due", **overrides):
    data = {
        "id": schedule_id,
        "workflow": "scheduled_workflow",
        "framework": "go",
        "input": "",
        "cron": "",
        "time_zone": "",
        "every": 0,
        "offset": 0,
        "overlap": "skip",
        "catchup_window": 0,
        "paused": False,
        "note": "",
    }
    data.update(overrides)
    return data


def due_state(defn, last_fire):
    state = initial_state(defn, last_fire)
    state["last_fire"] = state["created_at"] = state["updated_at"] = last_fire.isoformat().replace(
        "+00:00", "Z"
    )
    return state


def rename_workflow(obj, name):
    _workflow_registry.pop(obj.name, None)
    obj.name = name
    _workflow_registry[name] = obj
    return obj


def blocking_schedule_workflow(name, channel):
    @workflow
    async def blocking(ctx: WorkflowContext, **kwargs) -> str:
        await subscribe(ctx, channel, mode="direct")
        await receive(ctx, channel)
        return "released"

    return rename_workflow(blocking, name)


async def release_schedule_run(app, instance_id, channel):
    await app.send_to_workflow(instance_id, channel, "release")


async def wait_status(app, instance_id, status, timeout=5.0):
    deadline = asyncio.get_running_loop().time() + timeout
    while asyncio.get_running_loop().time() < deadline:
        await pump_timeouts(app)
        instance = await app.storage.get_instance(instance_id)
        if instance is not None and instance["status"] == status:
            return instance
        await asyncio.sleep(0.02)
    raise AssertionError(f"{instance_id} did not reach {status}")


async def pump_timeouts(app):
    # The production leader performs this scan every ten seconds. Tests drive
    # the same scan directly so one-second schedules remain fast.
    await app._check_expired_message_subscriptions()


async def wait_for_schedule_description(app, schedule_id, predicate, timeout=8.0):
    deadline = asyncio.get_running_loop().time() + timeout
    last_error = None
    while asyncio.get_running_loop().time() < deadline:
        await pump_timeouts(app)
        try:
            desc = await app.describe_schedule(schedule_id)
            if predicate(desc):
                return desc
        except Exception as error:
            last_error = error
        await asyncio.sleep(0.02)
    desc = await app.describe_schedule(schedule_id)
    assert predicate(desc), f"schedule {schedule_id} did not reach expected state: {desc}"
    if last_error is not None:
        raise last_error
    return desc


async def schedule_state(app, schedule_id):
    instance = await find_schedule_instance(app, schedule_id)
    return decode_state(instance["input_data"])


async def wait_for_schedule_state(app, schedule_id, predicate, timeout=8.0):
    deadline = asyncio.get_running_loop().time() + timeout
    last = None
    while asyncio.get_running_loop().time() < deadline:
        await pump_timeouts(app)
        try:
            last = await schedule_state(app, schedule_id)
            if predicate(last):
                return last
        except Exception:
            pass
        await asyncio.sleep(0.02)
    assert last is not None and predicate(last), f"schedule state did not match: {last}"
    return last


async def lock_workflow_instance_for_test(app, instance_id, timeout=2.0):
    lock_id = new_lock_identity("schedule-test-lock")
    deadline = asyncio.get_running_loop().time() + timeout
    while asyncio.get_running_loop().time() < deadline:
        if await app.storage.try_acquire_lock(instance_id, lock_id):
            return lock_id
        await asyncio.sleep(0.01)
    raise AssertionError(f"could not lock {instance_id}")


async def schedule_instance_count(app, workflow_name):
    page = await app.storage.list_instances(workflow_name_filter=workflow_name, limit=100)
    return len([row for row in page.get("instances", []) if row["workflow_name"] == workflow_name])


# ---------------------------------------------------------------------------
# Pure schedule tests
# ---------------------------------------------------------------------------


def test_schedule_first_fire_after_every_without_offset():
    defn = make_test_definition("every-plain", every=10_000_000_000)
    assert first_schedule_fire_after(defn, EPOCH + timedelta(seconds=5)) == EPOCH + timedelta(
        seconds=10
    )
    assert first_schedule_fire_after(defn, EPOCH + timedelta(seconds=10)) == EPOCH + timedelta(
        seconds=20
    )
    assert first_schedule_fire_after(defn, EPOCH - timedelta(seconds=5)) == EPOCH


def test_schedule_first_fire_after_every_with_offset():
    defn = make_test_definition("every-offset", every=10_000_000_000, offset=2_000_000_000)
    assert first_schedule_fire_after(defn, EPOCH + timedelta(seconds=1)) == EPOCH + timedelta(
        seconds=2
    )
    assert first_schedule_fire_after(defn, EPOCH + timedelta(seconds=2)) == EPOCH + timedelta(
        seconds=12
    )
    assert first_schedule_fire_after(
        defn, EPOCH + timedelta(seconds=11, milliseconds=999)
    ) == EPOCH + timedelta(seconds=12)


def test_schedule_first_fire_after_every_with_subsecond_offset_integer_arithmetic():
    # Float timestamp arithmetic near 1.8e18 ns can move this boundary by
    # hundreds of nanoseconds; integer arithmetic must not.
    defn = make_test_definition("every-subsecond", every=1_000_000_000, offset=1_000)
    boundary = datetime(2026, 1, 1, 0, 0, 0, 1, tzinfo=UTC)
    assert first_schedule_fire_after(defn, boundary) == boundary + timedelta(seconds=1)
    assert first_schedule_fire_after(defn, boundary - timedelta(microseconds=1)) == boundary
    times = due_schedule_fire_times(defn, boundary - timedelta(seconds=1), boundary)
    assert times["count"] == 1
    assert times["latest"] == boundary


def test_schedule_durations_are_stored_as_exact_nanoseconds():
    # Float seconds lose nanoseconds on long durations; the definition keeps
    # every duration exactly and reads it back unchanged.
    every = timedelta(days=3286, seconds=8271, microseconds=267459)
    defn = validate_schedule(Schedule("exact", "wf", every=every, catchup_window=every))
    assert defn["every"] == 283918671267459000
    assert defn["catchup_window"] == 283918671267459000
    described = definition_to_schedule(defn)
    assert described.every == every
    assert described.catchup_window == every


def test_schedule_first_fire_after_cron_in_time_zone():
    defn = make_test_definition("cron-ny", cron="30 9 * * *", time_zone="America/New_York")
    start = datetime(2026, 7, 1, 12, 0, tzinfo=UTC)
    want = datetime(2026, 7, 1, 13, 30, tzinfo=UTC)
    assert first_schedule_fire_after(defn, start) == want
    assert first_schedule_fire_after(defn, want) == want + timedelta(days=1)


def test_plan_schedule_due_no_due_fire():
    defn = make_test_definition(every=10_000_000_000)
    state = due_state(defn, EPOCH)
    times = due_schedule_fire_times(defn, EPOCH, EPOCH + timedelta(seconds=5))
    plan = plan_schedule_due_for_times(state, EPOCH + timedelta(seconds=5), times)
    assert not plan["changed"] and not plan["start"]
    assert plan["state"]["last_fire"] == EPOCH.isoformat().replace("+00:00", "Z")


def test_plan_schedule_due_one_due_fire_starts():
    defn = make_test_definition(every=10_000_000_000)
    state = due_state(defn, EPOCH)
    now = EPOCH + timedelta(seconds=10)
    times = due_schedule_fire_times(defn, EPOCH, now)
    plan = plan_schedule_due_for_times(state, now, times)
    assert plan["changed"] and plan["start"]
    assert plan["start_fire"] == EPOCH + timedelta(seconds=10)
    assert plan["state"]["last_fire"] == now.isoformat().replace("+00:00", "Z")
    assert plan["state"]["missed"] == 0


def test_plan_schedule_due_only_latest_of_several_starts_and_rest_are_missed():
    defn = make_test_definition(every=10_000_000_000)
    state = due_state(defn, EPOCH)
    now = EPOCH + timedelta(seconds=35)
    times = due_schedule_fire_times(defn, EPOCH, now)
    plan = plan_schedule_due_for_times(state, now, times)
    assert plan["start"]
    assert plan["start_fire"] == EPOCH + timedelta(seconds=30)
    assert plan["state"]["missed"] == 2
    assert plan["state"]["last_fire"] == now.isoformat().replace("+00:00", "Z")


def test_plan_schedule_due_latest_fire_inside_catchup_window_starts():
    defn = make_test_definition(every=30_000_000_000, catchup_window=10_000_000_000)
    state = due_state(defn, EPOCH)
    now = EPOCH + timedelta(seconds=65)
    times = due_schedule_fire_times(defn, EPOCH, now)
    plan = plan_schedule_due_for_times(state, now, times)
    assert plan["start"]
    assert plan["start_fire"] == EPOCH + timedelta(seconds=60)
    assert plan["state"]["missed"] == 1


def test_plan_schedule_due_latest_fire_outside_catchup_window_is_missed():
    defn = make_test_definition(every=30_000_000_000, catchup_window=10_000_000_000)
    state = due_state(defn, EPOCH)
    now = EPOCH + timedelta(seconds=71)
    times = due_schedule_fire_times(defn, EPOCH, now)
    plan = plan_schedule_due_for_times(state, now, times)
    assert not plan["start"]
    assert plan["state"]["missed"] == 2
    assert plan["state"]["last_fire"] == now.isoformat().replace("+00:00", "Z")


def test_plan_schedule_due_cancel_other_starts_newer_due_fire_instead_of_waiting_one():
    defn = make_test_definition(every=10_000_000_000, overlap="cancel_other")
    state = due_state(defn, EPOCH)
    waiting = EPOCH + timedelta(seconds=10)
    state["buffered_fire"] = waiting.isoformat().replace("+00:00", "Z")
    now = EPOCH + timedelta(seconds=20)
    times = due_schedule_fire_times(defn, EPOCH, now)
    plan = plan_schedule_due_for_times(state, now, times)
    assert plan["start"]
    assert plan["start_fire"] == EPOCH + timedelta(seconds=20)
    assert plan["state"]["buffered_fire"] is None
    assert plan["state"]["skipped"] == 1
    assert plan["state"]["cancelling"] == {}


def test_plan_schedule_due_cancel_other_keeps_fire_waiting_and_cancels_running_run():
    defn = make_test_definition(every=10_000_000_000, overlap="cancel_other")
    state = due_state(defn, EPOCH)
    state["running"] = ["run-1"]
    now = EPOCH + timedelta(seconds=10)
    times = due_schedule_fire_times(defn, EPOCH, now)
    plan = plan_schedule_due_for_times(state, now, times)
    assert not plan["start"]
    assert plan["state"]["buffered_fire"] == (EPOCH + timedelta(seconds=10)).isoformat().replace(
        "+00:00", "Z"
    )
    assert "run-1" in plan["state"]["cancelling"]
    assert plan["state"]["skipped"] == 0


def test_plan_schedule_due_paused_starts_and_counts_nothing():
    defn = make_test_definition(every=10_000_000_000, paused=True)
    state = due_state(defn, EPOCH)
    now = EPOCH + timedelta(seconds=35)
    times = due_schedule_fire_times(defn, EPOCH, now)
    plan = plan_schedule_due_for_times(state, now, times)
    assert not plan["changed"] and not plan["start"]
    assert plan["state"]["missed"] == 0
    assert plan["state"]["last_fire"] == EPOCH.isoformat().replace("+00:00", "Z")


# ---------------------------------------------------------------------------
# Validation and integration tests
# ---------------------------------------------------------------------------


async def test_schedule_validation(app):
    def valid():
        return Schedule("valid", "workflow", every=timedelta(seconds=2))

    mutations = [
        lambda s: setattr(s, "id", ""),
        lambda s: setattr(s, "id", "x" * 201),
        lambda s: setattr(s, "workflow", ""),
        lambda s: setattr(s, "framework", "erlang"),
        lambda s: setattr(s, "overlap", "overlap"),
        lambda s: setattr(s, "every", None),
        lambda s: setattr(s, "cron", "@hourly"),
        lambda s: (setattr(s, "every", None), setattr(s, "cron", "not a cron")),
        lambda s: (
            setattr(s, "every", None),
            setattr(s, "cron", "@hourly"),
            setattr(s, "time_zone", "Mars/Olympus_Mons"),
        ),
        lambda s: setattr(s, "time_zone", "UTC"),
        lambda s: (
            setattr(s, "every", None),
            setattr(s, "cron", "@hourly"),
            setattr(s, "offset", timedelta(seconds=1)),
        ),
        lambda s: setattr(s, "every", timedelta(milliseconds=999)),
        lambda s: setattr(s, "offset", -timedelta(seconds=1)),
        lambda s: setattr(s, "offset", timedelta(seconds=2)),
        lambda s: setattr(s, "catchup_window", -timedelta(seconds=1)),
        lambda s: setattr(s, "catchup_window", timedelta(seconds=5)),
        lambda s: setattr(s, "input", lambda: None),
    ]
    for mutate in mutations:
        schedule = valid()
        mutate(schedule)
        with pytest.raises(InvalidArgumentError):
            await app.create_schedule(schedule)

    missing = valid()
    missing.id = "missing"
    missing.every = timedelta(milliseconds=1)
    with pytest.raises(InvalidArgumentError):
        await app.update_schedule(missing)


async def test_every_schedule_starts_runs(app):
    @workflow
    async def sched_every_echo(ctx: WorkflowContext, n: int = 0) -> int:
        return n

    await app.create_schedule(
        Schedule("every-basic", "sched_every_echo", input={"n": 7}, every=timedelta(seconds=2))
    )
    desc = await wait_for_schedule_description(app, "every-basic", lambda d: len(d.recent) >= 1)
    run = desc.recent[0]
    assert not run.triggered
    assert run.instance_id.startswith("every-basic-")
    fire_text = run.instance_id.removeprefix("every-basic-")
    fire_from_id = datetime.fromisoformat(fire_text.replace("Z", "+00:00"))
    assert fire_from_id == run.fire_time

    instance = await wait_status(app, run.instance_id, "completed")
    assert instance["output_data"]["result"] == 7
    assert desc.next_fires
    assert len(desc.next_fires) <= 5
    assert all(b > a for a, b in zip(desc.next_fires, desc.next_fires[1:], strict=False))


async def test_schedule_overlap_skip_counts_fires_and_starts_nothing_while_run_blocks(app):
    channel = "sched-overlap-skip-release"
    wf = blocking_schedule_workflow("sched_overlap_skip_block", channel)
    await app.create_schedule(
        Schedule("overlap-skip", wf.name, every=timedelta(seconds=2), overlap="skip")
    )
    first = (
        await wait_for_schedule_description(app, "overlap-skip", lambda d: len(d.recent) >= 1)
    ).recent[0]
    desc = await wait_for_schedule_description(
        app, "overlap-skip", lambda d: d.skipped >= 1, timeout=10
    )
    assert len(desc.recent) == 1
    assert desc.running == [first.instance_id]
    await release_schedule_run(app, first.instance_id, channel)
    await wait_status(app, first.instance_id, "completed")


async def test_schedule_overlap_buffer_one_starts_exactly_one_more_run_after_release(app):
    channel = "sched-overlap-buffer-release"
    wf = blocking_schedule_workflow("sched_overlap_buffer_block", channel)
    await app.create_schedule(
        Schedule("overlap-buffer", wf.name, every=timedelta(seconds=2), overlap="buffer_one")
    )
    first = (
        await wait_for_schedule_description(app, "overlap-buffer", lambda d: len(d.recent) >= 1)
    ).recent[0]
    desc = await wait_for_schedule_description(
        app, "overlap-buffer", lambda d: d.skipped >= 1, timeout=10
    )
    assert len(desc.recent) == 1
    await release_schedule_run(app, first.instance_id, channel)
    await wait_status(app, first.instance_id, "completed")
    desc = await wait_for_schedule_description(app, "overlap-buffer", lambda d: len(d.recent) == 2)
    assert len(desc.running) == 1
    assert desc.recent[1].instance_id != first.instance_id
    await release_schedule_run(app, desc.recent[1].instance_id, channel)


async def test_schedule_overlap_allow_all_starts_a_run_at_each_fire(app):
    channel = "sched-overlap-allow-release"
    wf = blocking_schedule_workflow("sched_overlap_allow_block", channel)
    await app.create_schedule(
        Schedule("overlap-allow", wf.name, every=timedelta(seconds=2), overlap="allow_all")
    )
    desc = await wait_for_schedule_description(
        app, "overlap-allow", lambda d: len(d.recent) >= 2, timeout=10
    )
    assert len(desc.running) >= 2
    assert desc.skipped == 0
    for instance_id in desc.running:
        await release_schedule_run(app, instance_id, channel)


async def test_schedule_pause_resume_and_trigger(app):
    @workflow
    async def sched_pause_echo(ctx: WorkflowContext, n: int = 0) -> int:
        return n

    await app.create_schedule(
        Schedule(
            "pause-resume",
            "sched_pause_echo",
            input={"n": 1},
            every=timedelta(seconds=2),
            paused=True,
            note="created paused",
        )
    )
    desc = await app.describe_schedule("pause-resume")
    assert desc.schedule.paused
    assert desc.schedule.note == "created paused"
    assert desc.next_fires == []

    await app.trigger_schedule("pause-resume")
    desc = await wait_for_schedule_description(
        app, "pause-resume", lambda d: len(d.recent) == 1, timeout=5
    )
    assert desc.recent[0].triggered

    await app.resume_schedule("pause-resume", "running again")
    await wait_for_schedule_description(
        app,
        "pause-resume",
        lambda d: not d.schedule.paused and d.schedule.note == "running again",
        timeout=5,
    )
    desc = await wait_for_schedule_description(app, "pause-resume", lambda d: len(d.recent) == 2)
    assert not desc.recent[1].triggered
    assert desc.missed == 0

    await app.pause_schedule("pause-resume", "stop here")
    desc = await wait_for_schedule_description(
        app,
        "pause-resume",
        lambda d: d.schedule.paused and d.schedule.note == "stop here",
        timeout=5,
    )
    count = len(desc.recent)
    await asyncio.sleep(2.3)
    desc = await app.describe_schedule("pause-resume")
    assert len(desc.recent) == count


async def test_update_schedule_changes_input_of_later_runs(app):
    @workflow
    async def sched_update_echo(ctx: WorkflowContext, n: int = 0) -> int:
        return n

    original = Schedule(
        "update-input", "sched_update_echo", input={"n": 1}, every=timedelta(seconds=2)
    )
    await app.create_schedule(original)
    await wait_for_schedule_description(app, "update-input", lambda d: len(d.recent) >= 1)
    await app.update_schedule(
        Schedule("update-input", "sched_update_echo", input={"n": 2}, every=timedelta(seconds=2))
    )

    # A fire already due when the synchronous control is delivered can be
    # started from the pre-update iteration in this port's coarse timeout
    # scan. The semantic requirement is that update changes later runs, so
    # wait for the first post-update run carrying the new input.
    async def updated_input_seen():
        current = await app.describe_schedule("update-input")
        for run in current.recent[1:]:
            instance = await app.storage.get_instance(run.instance_id)
            if instance is not None and instance["input_data"] == {"n": 2}:
                return True
        return False

    await wait_for_schedule_description(app, "update-input", lambda d: len(d.recent) >= 2)
    deadline = asyncio.get_running_loop().time() + 8
    while asyncio.get_running_loop().time() < deadline:
        await pump_timeouts(app)
        if await updated_input_seen():
            break
        await asyncio.sleep(0.02)
    else:
        raise AssertionError("no later schedule run used the updated input")


async def test_schedule_catchup_after_restart(app, tmp_path):
    channel = "sched-catchup-release"
    wf = blocking_schedule_workflow("sched_catchup_block", channel)
    await app.create_schedule(Schedule("catchup", wf.name, every=timedelta(seconds=1)))
    db_url = app.db_url
    await app.shutdown()

    await asyncio.sleep(4.0)

    app2 = EddaApp(service_name="schedule-test-2", db_url=db_url)
    await app2.initialize()
    try:
        desc = await wait_for_schedule_description(app2, "catchup", lambda d: len(d.recent) >= 1)
        assert len(desc.recent) == 1
        assert desc.missed >= 2
        assert len(desc.running) == 1
    finally:
        await app2.shutdown()


async def test_delete_schedule_and_create_again(app):
    channel = "sched-delete-release"
    wf = blocking_schedule_workflow("sched_delete_block", channel)
    schedule = Schedule("delete-me", wf.name, every=timedelta(seconds=2), overlap="allow_all")
    await app.create_schedule(schedule)
    desc = await wait_for_schedule_description(app, "delete-me", lambda d: len(d.recent) >= 1)
    blocked_run = desc.recent[0].instance_id
    await wait_status(app, blocked_run, "waiting_for_message")

    with pytest.raises(ScheduleExistsError):
        await app.create_schedule(schedule)
    await app.delete_schedule("delete-me")
    with pytest.raises(ScheduleNotFoundError):
        await app.describe_schedule("delete-me")

    instance = await app.storage.get_instance(blocked_run)
    assert instance is not None
    assert instance["status"] == "waiting_for_message"
    before = await schedule_instance_count(app, wf.name)
    await asyncio.sleep(2.3)
    assert await schedule_instance_count(app, wf.name) == before

    await release_schedule_run(app, blocked_run, channel)
    await wait_status(app, blocked_run, "completed")

    recreated = Schedule(
        "delete-me", wf.name, every=timedelta(seconds=2), overlap="allow_all", paused=True
    )
    await app.create_schedule(recreated)
    assert (await app.describe_schedule("delete-me")).schedule.paused


async def test_list_schedules(app):
    for schedule_id in ("list-b", "list-a"):
        await app.create_schedule(
            Schedule(schedule_id, "unused", every=timedelta(seconds=2), paused=True)
        )
    listed = await app.list_schedules()
    assert [item.schedule.id for item in listed] == ["list-a", "list-b"]
    await app.delete_schedule("list-a")
    listed = await app.list_schedules()
    assert [item.schedule.id for item in listed] == ["list-b"]


async def test_schedule_functions_require_running_app_before_start(tmp_path):
    app = EddaApp(service_name="never-opened", db_url=f"sqlite:///{tmp_path / 'never.db'}")
    valid = Schedule("x", "w", every=timedelta(seconds=2))
    calls = [
        app.create_schedule(valid),
        app.update_schedule(valid),
        app.pause_schedule("x"),
        app.resume_schedule("x"),
        app.trigger_schedule("x"),
        app.delete_schedule("x"),
        app.describe_schedule("x"),
        app.list_schedules(),
    ]
    for call in calls:
        with pytest.raises(AppNotRunningError):
            await call


async def test_schedule_functions_require_running_app_after_shutdown(app):
    await app.shutdown()
    valid = Schedule("x", "w", every=timedelta(seconds=2))
    calls = [
        app.create_schedule(valid),
        app.update_schedule(valid),
        app.pause_schedule("x"),
        app.resume_schedule("x"),
        app.trigger_schedule("x"),
        app.delete_schedule("x"),
        app.describe_schedule("x"),
        app.list_schedules(),
    ]
    for call in calls:
        with pytest.raises(AppNotRunningError):
            await call


async def test_schedule_run_duplicate_id_counts_as_skipped(app):
    await app.storage.upsert_workflow_definition("unused", "", "")
    defn = make_test_definition("duplicate-fire", every=2_000_000_000)
    cursor = datetime.now(UTC)
    for _ in range(5):
        fire = first_schedule_fire_after(defn, cursor)
        assert fire is not None
        run_id = schedule_run_instance_id(defn["id"], fire)
        await app.storage.create_instance(
            run_id, "unused", "", "schedule-test", None, framework="go"
        )
        await app.storage.update_instance_status(run_id, "completed")
        cursor = fire

    await app.create_schedule(Schedule("duplicate-fire", "unused", every=timedelta(seconds=2)))
    desc = await wait_for_schedule_description(app, "duplicate-fire", lambda d: d.skipped >= 1)
    assert desc.recent == []


async def test_schedule_run_of_another_framework(app):
    # From edda, ruby is the other-runtime case (romancy's reference uses
    # python because romancy itself is Go).
    await app.create_schedule(
        Schedule(
            "ruby-schedule",
            "shikibu_workflow",
            framework="ruby",
            every=timedelta(seconds=2),
            paused=True,
        )
    )
    await app.trigger_schedule("ruby-schedule")
    desc = await wait_for_schedule_description(
        app, "ruby-schedule", lambda d: len(d.recent) == 1, timeout=5
    )
    instance = await app.storage.get_instance(desc.recent[0].instance_id)
    assert instance is not None
    assert instance["framework"] == "ruby"
    assert instance["input_data"] == {}
    assert instance["source_hash"] == ""


async def test_schedule_not_found(app):
    with pytest.raises(ScheduleNotFoundError):
        await app.pause_schedule("missing")
    with pytest.raises(ScheduleNotFoundError):
        await app.resume_schedule("missing")
    with pytest.raises(ScheduleNotFoundError):
        await app.trigger_schedule("missing")
    with pytest.raises(ScheduleNotFoundError):
        await app.delete_schedule("missing")
    with pytest.raises(ScheduleNotFoundError):
        await app.describe_schedule("missing")


async def test_schedule_controls_return_after_applied(app):
    schedule_id = "control-synchronous"
    await app.create_schedule(
        Schedule(schedule_id, "control-target", input={"n": 1}, every=timedelta(hours=1))
    )

    async def control(call):
        await asyncio.wait_for(call, timeout=5.0)

    await control(app.pause_schedule(schedule_id, "hold"))
    desc = await app.describe_schedule(schedule_id)
    assert desc.schedule.paused and desc.schedule.note == "hold"

    await control(app.resume_schedule(schedule_id, "run"))
    desc = await app.describe_schedule(schedule_id)
    assert not desc.schedule.paused and desc.schedule.note == "run"

    await control(
        app.update_schedule(
            Schedule(schedule_id, "control-target", input={"n": 42}, every=timedelta(hours=2))
        )
    )
    desc = await app.describe_schedule(schedule_id)
    assert desc.schedule.every == timedelta(hours=2)
    assert desc.schedule.input == {"n": 42}

    await control(app.trigger_schedule(schedule_id))
    desc = await app.describe_schedule(schedule_id)
    assert len(desc.running) == 1
    assert len(desc.recent) == 1
    assert desc.recent[0].triggered
    assert desc.running[0] == desc.recent[0].instance_id


async def send_schedule_control_with_request_id(
    app, schedule_id, message, request_id, timeout_seconds=None
):
    instance = await find_schedule_instance(app, schedule_id)
    try:
        return await app_request(
            app,
            instance["instance_id"],
            "schedule." + message["type"],
            message,
            request_id=request_id,
            timeout_seconds=timeout_seconds,
            request_channel=SCHEDULE_CHANNEL,
        )
    except Exception as error:
        if error.__class__.__name__ in {
            "WorkflowNotFoundError",
            "RequestUnansweredError",
            "WorkflowAlreadyCompletedError",
            "WorkflowAlreadyFailedError",
            "WorkflowAlreadyCancelledError",
        }:
            raise ScheduleNotFoundError(f"schedule not found: {schedule_id}") from error
        raise


async def test_schedule_control_not_found_deleted_schedule(app):
    await app.create_schedule(
        Schedule("control-deleted", "control-target", every=timedelta(hours=1), paused=True)
    )
    await app.delete_schedule("control-deleted")
    with pytest.raises(ScheduleNotFoundError):
        await app.pause_schedule("control-deleted", "again")


async def test_schedule_control_deadline_while_no_worker_can_run_schedule(app):
    schedule_id = "control-locked"
    await app.create_schedule(
        Schedule(schedule_id, "control-target", every=timedelta(hours=1), paused=True)
    )
    instance = await find_schedule_instance(app, schedule_id)
    await wait_status(app, instance["instance_id"], "waiting_for_message", timeout=2)
    lock_id = await lock_workflow_instance_for_test(app, instance["instance_id"])
    try:
        started = asyncio.get_running_loop().time()
        with pytest.raises(TimeoutError):
            await app.trigger_schedule(schedule_id, timeout_seconds=0.2)
        assert asyncio.get_running_loop().time() - started < 2.0
    finally:
        await app.storage.release_lock(instance["instance_id"], lock_id)


async def test_schedule_control_schedule_ends_before_answering(app):
    schedule_id = "control-ended-in-flight"
    await app.create_schedule(
        Schedule(schedule_id, "control-target", every=timedelta(hours=1), paused=True)
    )
    instance = await find_schedule_instance(app, schedule_id)
    await wait_status(app, instance["instance_id"], "waiting_for_message", timeout=2)
    lock_id = await lock_workflow_instance_for_test(app, instance["instance_id"])
    try:
        answer = asyncio.create_task(
            send_schedule_control_with_request_id(
                app, schedule_id, {"type": "trigger"}, "ended-in-flight-request"
            )
        )
        direct_channel = SCHEDULE_CHANNEL + ":" + instance["instance_id"]
        deadline = asyncio.get_running_loop().time() + 2
        while asyncio.get_running_loop().time() < deadline:
            messages = await app.storage.channel_messages_after(direct_channel, 0)
            if len(messages) == 1:
                break
            await asyncio.sleep(0.01)
        else:
            raise AssertionError("the control request was not stored")
        await app.storage.cancel_instance(instance["instance_id"], "test ends the schedule")
        with pytest.raises(ScheduleNotFoundError):
            await asyncio.wait_for(answer, 2)
    finally:
        await app.storage.release_lock(instance["instance_id"], lock_id)


async def test_schedule_control_rejected(app):
    schedule_id = "control-rejected"
    await app.create_schedule(
        Schedule(schedule_id, "control-target", every=timedelta(hours=1), paused=True)
    )
    wrong = validate_schedule(
        Schedule("another-schedule", "control-target", every=timedelta(hours=1))
    )
    with pytest.raises(RequestRejectedError) as caught:
        await send_schedule_control_with_request_id(
            app,
            schedule_id,
            {"type": "update", "definition": wrong},
            "rejected-control-request",
        )
    assert "another-schedule" in caught.value.reason
    assert schedule_id in caught.value.reason


async def request_reply_states_for_test(app, reply_channel):
    rows = await app.storage.channel_messages_after(reply_channel, 0)
    states = []
    for row in rows:
        try:
            data = row["data"] if isinstance(row["data"], dict) else json.loads(row["data"])
        except Exception:
            continue
        if isinstance(data, dict) and data.get("state"):
            states.append(data["state"])
    return states


async def test_schedule_pending_reply_published_once_on_replay(app, tmp_path):
    schedule_id = "control-reply-replay"
    request_id = "control-reply-replay-request"
    await app.create_schedule(Schedule(schedule_id, "control-target", every=timedelta(hours=1)))
    await send_schedule_control_with_request_id(
        app, schedule_id, {"type": "pause", "note": "hold"}, request_id
    )
    instance = await find_schedule_instance(app, schedule_id)
    reply_channel = request_reply_channel(instance["instance_id"], request_id)
    assert await request_reply_states_for_test(app, reply_channel) == ["accepted", "done"]
    state = await wait_for_schedule_state(
        app, schedule_id, lambda s: len(s.get("replies", [])) == 1, timeout=2
    )
    assert state["replies"][0]["request_id"] == request_id
    db_url = app.db_url
    await app.shutdown()

    app2 = EddaApp(service_name="schedule-replay-test", db_url=db_url)
    await app2.initialize()
    try:
        # Force a replay of the same live iteration. Recorded publish steps
        # answer from history and must not insert a second reply.
        schedule_wf = _workflow_registry["edda.schedule"]
        await app2.replay_engine.resume_workflow(instance["instance_id"], schedule_wf.func)
        await asyncio.sleep(0.2)
        assert await request_reply_states_for_test(app2, reply_channel) == ["accepted", "done"]
    finally:
        await app2.shutdown()


async def test_schedule_overlap_cancel_other_cancels_and_starts_buffered_run(app):
    channel = "sched-cancel-other-wait-release"
    compensations = {"count": 0}

    async def mark_compensation(ctx: WorkflowContext) -> None:
        compensations["count"] += 1

    @activity
    @on_failure(mark_compensation)
    async def sched_cancel_other_wait_mark(ctx: WorkflowContext) -> dict:
        return {}

    @workflow
    async def sched_cancel_other_wait(ctx: WorkflowContext, **kwargs) -> str:
        await sched_cancel_other_wait_mark(ctx)
        await subscribe(ctx, channel, mode="direct")
        await receive(ctx, channel)
        return "released"

    schedule_id = "cancel-other-basic"
    await app.create_schedule(
        Schedule(
            schedule_id,
            "sched_cancel_other_wait",
            every=timedelta(seconds=1),
            overlap="cancel_other",
        )
    )
    first = (
        await wait_for_schedule_description(
            app, schedule_id, lambda d: len(d.recent) >= 1, timeout=4
        )
    ).recent[0]
    await wait_status(app, first.instance_id, "waiting_for_message")
    await wait_status(app, first.instance_id, "cancelled")
    deadline = asyncio.get_running_loop().time() + 2
    while compensations["count"] < 1 and asyncio.get_running_loop().time() < deadline:
        await asyncio.sleep(0.01)
    assert compensations["count"] >= 1

    desc = await wait_for_schedule_description(
        app,
        schedule_id,
        lambda d: len(d.recent) >= 2 and len(d.running) == 1 and d.running[0] != first.instance_id,
        timeout=6,
    )
    second = desc.recent[1]
    assert second.instance_id != first.instance_id
    assert desc.running[0] == second.instance_id

    deadline = asyncio.get_running_loop().time() + 1.2
    while asyncio.get_running_loop().time() < deadline:
        state = await schedule_state(app, schedule_id)
        assert len(state.get("running", [])) <= 1
        await asyncio.sleep(0.05)
    await app.pause_schedule(schedule_id, "stop cancel_other test")


async def _cancel_other_locked_setup(app, workflow_name, channel):
    started = asyncio.Event()
    release = asyncio.Event()

    @activity(transactional=False)
    async def blocking(ctx: WorkflowContext) -> dict:
        started.set()
        await release.wait()
        return {}

    @workflow
    async def locked_workflow(ctx: WorkflowContext, **kwargs) -> str:
        await blocking(ctx)
        await subscribe(ctx, channel, mode="direct")
        await receive(ctx, channel)
        return "released"

    rename_workflow(locked_workflow, workflow_name)
    return started, release


async def test_schedule_overlap_cancel_other_retries_while_run_holds_lock(app):
    channel = "sched-cancel-other-locked-release"
    started, release = await _cancel_other_locked_setup(app, "sched_cancel_other_locked", channel)
    schedule_id = "cancel-other-locked"
    await app.create_schedule(
        Schedule(
            schedule_id,
            "sched_cancel_other_locked",
            every=timedelta(seconds=1),
            overlap="cancel_other",
        )
    )
    first = (
        await wait_for_schedule_description(
            app, schedule_id, lambda d: len(d.recent) >= 1, timeout=4
        )
    ).recent[0]
    await asyncio.wait_for(started.wait(), 3)

    await wait_for_schedule_state(
        app,
        schedule_id,
        lambda s: first.instance_id in s.get("cancelling", {})
        and s["cancelling"][first.instance_id].get("backoff", 0) >= 4_000_000_000,
        timeout=6,
    )
    state = await schedule_state(app, schedule_id)
    assert len(state.get("recent", [])) == 1

    release.set()
    await wait_status(app, first.instance_id, "cancelled")
    desc = await wait_for_schedule_description(
        app,
        schedule_id,
        lambda d: len(d.recent) >= 2 and len(d.running) == 1 and d.running[0] != first.instance_id,
        timeout=8,
    )
    assert desc.recent[1].instance_id != first.instance_id
    await app.pause_schedule(schedule_id, "stop cancel_other lock test")


async def test_schedule_overlap_cancel_other_replaces_waiting_fire(app):
    channel = "sched-cancel-other-replace-release"
    started, release = await _cancel_other_locked_setup(app, "sched_cancel_other_replace", channel)
    schedule_id = "cancel-other-replace"
    await app.create_schedule(
        Schedule(
            schedule_id,
            "sched_cancel_other_replace",
            every=timedelta(seconds=1),
            overlap="cancel_other",
        )
    )
    first = (
        await wait_for_schedule_description(
            app, schedule_id, lambda d: len(d.recent) >= 1, timeout=4
        )
    ).recent[0]
    await asyncio.wait_for(started.wait(), 3)

    first_state = await wait_for_schedule_state(
        app, schedule_id, lambda s: s.get("buffered_fire") is not None, timeout=4
    )
    first_buffered = datetime.fromisoformat(first_state["buffered_fire"].replace("Z", "+00:00"))
    replaced_state = await wait_for_schedule_state(
        app,
        schedule_id,
        lambda s: s.get("buffered_fire") is not None
        and s.get("skipped", 0) >= 1
        and datetime.fromisoformat(s["buffered_fire"].replace("Z", "+00:00")) > first_buffered,
        timeout=6,
    )
    assert len(replaced_state.get("recent", [])) == 1

    schedule_instance = await find_schedule_instance(app, schedule_id)
    lock_id = await lock_workflow_instance_for_test(app, schedule_instance["instance_id"])
    try:
        frozen_state = await schedule_state(app, schedule_id)
        assert frozen_state.get("buffered_fire") is not None
        assert frozen_state.get("skipped", 0) >= 1
        replaced_fire = datetime.fromisoformat(frozen_state["buffered_fire"].replace("Z", "+00:00"))
        release.set()
    finally:
        await app.storage.release_lock(schedule_instance["instance_id"], lock_id)

    await wait_status(app, first.instance_id, "cancelled")
    desc = await wait_for_schedule_description(app, schedule_id, lambda d: len(d.recent) >= 2)
    assert desc.recent[1].fire_time > first_buffered
    assert desc.recent[1].fire_time >= replaced_fire
    assert desc.skipped >= frozen_state["skipped"]
    await app.pause_schedule(schedule_id, "stop cancel_other replace test")
