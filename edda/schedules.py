"""Durable schedules (SEMANTICS §10)."""

from __future__ import annotations

import asyncio
import contextlib
import json
import time as time_module
import uuid
from dataclasses import KW_ONLY, dataclass, field
from datetime import UTC, datetime, timedelta
from typing import Any, cast
from zoneinfo import ZoneInfo

from edda.activity import activity
from edda.channels import receive, subscribe
from edda.children import _create_watched_instance, _python_source_hash
from edda.cron import parse_cron
from edda.exceptions import (
    InstanceExistsError,
    InvalidArgumentError,
    RequestUnansweredError,
    ScheduleExistsError,
    ScheduleNotFoundError,
    WorkflowAlreadyEndedError,
    WorkflowNotFoundError,
)
from edda.requests import _accept_request, _reject_request, _respond_request, request_reply_channel
from edda.workflow import _workflow_registry, workflow

SCHEDULE_WORKFLOW_NAME = "edda.schedule"
SCHEDULE_CHANNEL = "edda.schedule"
TERMINAL = {"completed", "failed", "cancelled"}
CANCELLABLE = {
    "running",
    "waiting_for_event",
    "waiting_for_timer",
    "waiting_for_message",
    "recurred",
}
EPOCH = datetime(1970, 1, 1, tzinfo=UTC)


@dataclass
class Schedule:
    id: str
    workflow: str
    _: KW_ONLY
    framework: str = "python"
    input: Any = None
    cron: str | None = None
    time_zone: str = ""
    every: timedelta | None = None
    offset: timedelta = timedelta(0)
    overlap: str = "skip"
    catchup_window: timedelta = timedelta(0)
    paused: bool = False
    note: str = ""


@dataclass
class ScheduleRun:
    instance_id: str
    fire_time: datetime
    started_at: datetime
    triggered: bool = False


@dataclass
class ScheduleDescription:
    schedule: Schedule
    instance_id: str
    created_at: datetime
    updated_at: datetime
    next_fires: list[datetime] = field(default_factory=list)
    running: list[str] = field(default_factory=list)
    recent: list[ScheduleRun] = field(default_factory=list)
    skipped: int = 0
    missed: int = 0


def _ns(delta: timedelta) -> int:
    return delta // timedelta(microseconds=1) * 1000


def _delta(ns: int | float) -> timedelta:
    return timedelta(microseconds=int(ns) // 1000)


def _dt(value: str | datetime) -> datetime:
    if isinstance(value, datetime):
        return value.astimezone(UTC) if value.tzinfo else value.replace(tzinfo=UTC)
    return datetime.fromisoformat(value.replace("Z", "+00:00")).astimezone(UTC)


def _iso(value: datetime) -> str:
    return value.astimezone(UTC).isoformat().replace("+00:00", "Z")


def _epoch_ns(value: datetime) -> int:
    """Nanoseconds since the epoch using integer datetime arithmetic only."""
    return (value.astimezone(UTC) - EPOCH) // timedelta(microseconds=1) * 1000


def _from_epoch_ns(value: int) -> datetime:
    """UTC datetime for epoch nanoseconds (microsecond resolution)."""
    return EPOCH + timedelta(microseconds=value // 1000)


def schedule_actor_name(schedule_id: str) -> str:
    return f"{SCHEDULE_WORKFLOW_NAME}:{schedule_id}"


def schedule_instance_id(schedule_id: str) -> str:
    return f"{SCHEDULE_WORKFLOW_NAME}:{schedule_id}:{uuid.uuid4()}"


def schedule_not_found(schedule_id: str) -> ScheduleNotFoundError:
    return ScheduleNotFoundError(f"schedule not found: {schedule_id}")


def validate_schedule(schedule: Schedule) -> dict[str, Any]:
    def invalid(message: str) -> InvalidArgumentError:
        return InvalidArgumentError(message)

    sid = schedule.id
    if not sid:
        raise invalid("empty schedule ID")
    if len(sid.encode("utf-8")) > 200:
        raise invalid("schedule ID is over 200 bytes")
    if not schedule.workflow:
        raise invalid("empty workflow")
    framework = schedule.framework or "python"
    if framework not in ("go", "python", "ruby"):
        raise invalid(f"unknown framework {framework!r}")
    overlap = schedule.overlap or "skip"
    if overlap not in ("skip", "buffer_one", "allow_all", "cancel_other"):
        raise invalid(f"unknown overlap policy {overlap!r}")
    has_cron = bool(schedule.cron)
    has_every = schedule.every is not None and schedule.every != timedelta(0)
    if has_cron == has_every:
        raise invalid("exactly one of cron and every is required")
    if has_cron:
        try:
            parse_cron(str(schedule.cron))
        except ValueError as error:
            raise invalid(f"invalid cron expression: {error}") from error
        if schedule.time_zone:
            try:
                ZoneInfo(schedule.time_zone)
            except Exception as error:
                raise invalid(f"invalid time zone: {error}") from error
        if schedule.offset != timedelta(0):
            raise invalid("offset requires every, not cron")
    else:
        if schedule.time_zone:
            raise invalid("time zone requires cron, not every")
        assert schedule.every is not None
        if schedule.every < timedelta(seconds=1):
            raise invalid("every is under 1s")
        if schedule.offset < timedelta(0) or schedule.offset >= schedule.every:
            raise invalid("offset is outside [0, every)")
    if schedule.catchup_window < timedelta(0) or (
        schedule.catchup_window != timedelta(0) and schedule.catchup_window < timedelta(seconds=10)
    ):
        raise invalid("catch-up window is zero or at least 10s")
    try:
        input_json = json.dumps(schedule.input) if schedule.input is not None else ""
    except (TypeError, ValueError) as error:
        raise invalid(f"input does not serialize: {error}") from error
    return {
        "id": sid,
        "workflow": schedule.workflow,
        "framework": framework,
        "input": input_json,
        "cron": schedule.cron or "",
        "time_zone": schedule.time_zone,
        "every": _ns(schedule.every or timedelta(0)),
        "offset": _ns(schedule.offset),
        "overlap": overlap,
        "catchup_window": _ns(schedule.catchup_window),
        "paused": bool(schedule.paused),
        "note": schedule.note,
    }


def definition_to_schedule(defn: dict[str, Any]) -> Schedule:
    raw = defn.get("input") or ""
    inp = json.loads(raw) if raw else None
    return Schedule(
        defn["id"],
        defn["workflow"],
        framework=defn.get("framework") or "python",
        input=inp,
        cron=defn.get("cron") or None,
        time_zone=defn.get("time_zone") or "",
        every=_delta(defn.get("every") or 0) or None,
        offset=_delta(defn.get("offset") or 0),
        overlap=defn.get("overlap") or "skip",
        catchup_window=_delta(defn.get("catchup_window") or 0),
        paused=bool(defn.get("paused")),
        note=defn.get("note") or "",
    )


def initial_state(defn: dict[str, Any], now: datetime) -> dict[str, Any]:
    return {
        "definition": defn,
        "created_at": _iso(now),
        "updated_at": _iso(now),
        "last_fire": _iso(now),
        "running": [],
        "buffered_fire": None,
        "recent": [],
        "skipped": 0,
        "missed": 0,
        "replies": [],
        "cancelling": {},
    }


def _floor_div(a: int, b: int) -> int:
    return a // b  # Python division already floors, including negative values.


def first_schedule_fire_after(defn: dict[str, Any], t: datetime) -> datetime | None:
    t = t.astimezone(UTC)
    if defn.get("cron"):
        expr = parse_cron(defn["cron"])
        loc = ZoneInfo(defn["time_zone"]) if defn.get("time_zone") else UTC
        out = expr.next(t, loc)
        return out.astimezone(UTC) if out is not None else None
    every = int(defn.get("every") or 0)
    if every <= 0:
        raise ValueError(f"invalid every duration {every}")
    base = int(defn.get("offset") or 0)
    now_ns = _epoch_ns(t)
    q = _floor_div(now_ns - base, every)
    fire = base + (q + 1) * every
    return _from_epoch_ns(fire)


def due_schedule_fire_times(
    defn: dict[str, Any], last_fire: datetime, now: datetime
) -> dict[str, Any]:
    if not defn.get("cron"):
        first = first_schedule_fire_after(defn, last_fire)
        assert first is not None
        if first > now:
            return {"latest": None, "count": 0}
        every = int(defn["every"])
        base = int(defn.get("offset") or 0)
        first_index = _floor_div(_epoch_ns(first) - base, every)
        last_index = _floor_div(_epoch_ns(now) - base, every)
        latest = _from_epoch_ns(base + last_index * every)
        return {"latest": latest, "count": last_index - first_index + 1}
    latest_cron: datetime | None = None
    count = 0
    cursor = last_fire
    while True:
        nxt = first_schedule_fire_after(defn, cursor)
        if nxt is None or nxt > now:
            return {"latest": latest_cron, "count": count}
        latest_cron = nxt
        count += 1
        cursor = nxt


def _request_cancellation(state: dict[str, Any], run_id: str, now: datetime) -> None:
    cancelling = state.setdefault("cancelling", {})
    if run_id not in cancelling:
        cancelling[run_id] = {"next_retry": _iso(now), "backoff": 1_000_000_000}


def plan_schedule_due_for_times(
    state: dict[str, Any], now: datetime, times: dict[str, Any]
) -> dict[str, Any]:
    """Pure overlap/catch-up decision, ported from romancy."""
    plan = {
        "state": json.loads(json.dumps(state)),
        "start": False,
        "start_fire": None,
        "changed": False,
    }
    st = plan["state"]
    defn = st["definition"]
    if defn.get("paused"):
        return plan
    running = len(st.get("running") or []) > 0
    latest = times.get("latest")
    count = int(times.get("count") or 0)
    catchup = int(defn.get("catchup_window") or 0)
    if (
        defn.get("overlap") == "cancel_other"
        and st.get("buffered_fire")
        and not running
        and count
        and latest is not None
        and (catchup == 0 or (now - latest) <= timedelta(microseconds=catchup // 1000))
    ):
        st["buffered_fire"] = None
        st["skipped"] = int(st.get("skipped") or 0) + 1
    if st.get("buffered_fire") and not running:
        plan["start_fire"] = _dt(st["buffered_fire"])
        plan["start"] = True
        st["buffered_fire"] = None
        plan["changed"] = True
        running = True
    if count == 0:
        return plan
    if latest is None:
        raise ValueError("a positive due-fire count has no latest fire")
    latest_dt = latest
    plan["changed"] = True
    st["last_fire"] = _iso(now)
    st["missed"] = int(st.get("missed") or 0) + count - 1
    if catchup and (now - latest_dt) > timedelta(microseconds=catchup // 1000):
        st["missed"] += 1
        return plan
    overlap = defn.get("overlap") or "skip"
    if not running or overlap == "allow_all":
        if not plan["start"]:
            plan["start_fire"] = latest_dt
            plan["start"] = True
    elif overlap == "buffer_one":
        if not st.get("buffered_fire"):
            st["buffered_fire"] = _iso(latest_dt)
        else:
            st["skipped"] = int(st.get("skipped") or 0) + 1
    elif overlap == "cancel_other":
        if st.get("buffered_fire"):
            st["skipped"] = int(st.get("skipped") or 0) + 1
        st["buffered_fire"] = _iso(latest_dt)
        for run_id in st.get("running") or []:
            cancelling = st.setdefault("cancelling", {})
            if run_id not in cancelling:
                cancelling[run_id] = {"next_retry": _iso(now), "backoff": 1_000_000_000}
    else:
        st["skipped"] = int(st.get("skipped") or 0) + 1
    return plan


def _run_to_dict(run: dict[str, Any]) -> dict[str, Any]:
    return dict(run)


def _rfc3339_nano(t: datetime) -> str:
    t = t.astimezone(UTC)
    base = t.strftime("%Y-%m-%dT%H:%M:%S")
    if t.microsecond:
        frac = f"{t.microsecond:06d}".rstrip("0")
        return f"{base}.{frac}Z"
    return base + "Z"


def schedule_run_instance_id(schedule_id: str, fire: datetime) -> str:
    return f"{schedule_id}-{_rfc3339_nano(fire)}"


async def schedule_now(ctx: Any) -> datetime:
    async def _now() -> str:
        return _iso(datetime.now(UTC))

    return _dt(await ctx._run_step("edda.schedule.now", _now))


async def start_schedule_run(
    ctx: Any, state: dict[str, Any], fire: datetime, triggered: bool
) -> None:
    async def _start() -> dict[str, Any]:
        defn = state["definition"]
        framework = defn.get("framework") or "python"
        raw_input = defn.get("input") or ""
        input_data: Any = (
            json.loads(raw_input) if raw_input else (None if framework == "go" else {})
        )
        workflow_obj = None
        if framework == "python":
            from edda.workflow import _workflow_registry

            workflow_obj = _workflow_registry.get(defn["workflow"])
        if framework == "python" and workflow_obj is not None:
            source_hash = await _python_source_hash(ctx, defn["workflow"], workflow_obj)
        else:
            # Other runtimes (and a not-currently-registered python name, which
            # a later worker may know) use the portable empty-hash definition.
            source_hash = ""
            if await ctx.storage.get_workflow_definition(defn["workflow"], "") is None:
                await ctx.storage.upsert_workflow_definition(defn["workflow"], "", "")
        started = datetime.now(UTC)
        run_id = schedule_run_instance_id(defn["id"], fire)
        down_channel = f"{SCHEDULE_CHANNEL}:{ctx.instance_id}"
        await _create_watched_instance(
            ctx,
            instance_id=run_id,
            workflow_name=defn["workflow"],
            source_hash=source_hash,
            input_data=input_data,
            down_channel=down_channel,
            framework=framework,
        )
        return {
            "instance_id": run_id,
            "fire_time": _iso(fire),
            "started_at": _iso(started),
            "triggered": triggered,
        }

    try:
        run = await ctx._run_step("edda.schedule.start_run", _start, effect=True)
    except InstanceExistsError:
        state["skipped"] = int(state.get("skipped") or 0) + 1
        return
    state.setdefault("running", []).append(run["instance_id"])
    state.setdefault("recent", []).append(run)
    state["recent"] = state["recent"][-10:]


@activity(transactional=False)  # type: ignore[arg-type]  # Activity decorator generics do not model kwargs-only construction
async def schedule_cancel_run(ctx: Any, instance_id: str) -> dict[str, str]:
    """Cancel one scheduled run; its outcome is data for schedule backoff."""
    instance = await ctx.storage.get_instance(instance_id)
    if instance is None or instance.get("status") in TERMINAL:
        return {"outcome": "ended"}
    if instance.get("status") == "compensating":
        return {"outcome": "not_cancellable"}
    if instance.get("locked_by"):
        return {"outcome": "retry"}
    engine = getattr(ctx, "_replay_engine", None)
    if engine is None:
        return {"outcome": "retry", "error": "replay engine unavailable"}
    ok = await engine.cancel_workflow(instance_id, "schedule overlap cancel_other")
    if ok:
        return {"outcome": "cancelled"}
    after = await ctx.storage.get_instance(instance_id)
    if after is None or after.get("status") in TERMINAL:
        return {"outcome": "ended"}
    if after.get("status") == "compensating":
        return {"outcome": "not_cancellable"}
    return {"outcome": "retry"}


async def apply_due_cancellations(ctx: Any, state: dict[str, Any], now: datetime) -> bool:
    cancelling = state.get("cancelling") or {}
    if not cancelling:
        return False
    changed = False
    running = set(state.get("running") or [])
    for run_id in sorted(cancelling):
        cancellation = cancelling[run_id]
        if run_id not in running:
            del cancelling[run_id]
            changed = True
            continue
        if _dt(cancellation["next_retry"]) > now:
            continue
        result = await schedule_cancel_run(ctx, run_id)
        outcome = result["outcome"]
        if outcome in ("cancelled", "ended", "not_cancellable"):
            del cancelling[run_id]
        elif outcome == "retry":
            delay = max(float(cancellation.get("backoff") or 1e9) / 1e9, 1.0)
            cancellation["next_retry"] = _iso(now + timedelta(seconds=delay))
            cancellation["backoff"] = int(min(delay * 2, 30.0) * 1e9)
        else:
            raise ValueError(f"unknown schedule cancel outcome {outcome!r}")
        changed = True
    return changed


async def apply_schedule_due(
    ctx: Any, state: dict[str, Any], now: datetime
) -> tuple[dict[str, Any], bool]:
    if state["definition"].get("paused"):
        return state, False
    times = due_schedule_fire_times(state["definition"], _dt(state["last_fire"]), now)
    running_changed = False
    if state.get("running") and (
        state.get("buffered_fire") or times["count"] or state.get("cancelling")
    ):
        before = len(state["running"])

        async def _running() -> list[str]:
            alive = []
            for run_id in state["running"]:
                inst = await ctx.storage.get_instance(run_id)
                if inst is not None and inst.get("status") not in TERMINAL:
                    alive.append(run_id)
            return alive

        state["running"] = await ctx._run_step("edda.schedule.running", _running)
        running_changed = len(state["running"]) != before
        if running_changed:
            alive = set(state["running"])
            for run_id in list((state.get("cancelling") or {}).keys()):
                if run_id not in alive:
                    del state["cancelling"][run_id]
    plan = plan_schedule_due_for_times(state, now, times)
    new_state = plan["state"]
    if plan["start"]:
        await start_schedule_run(ctx, new_state, plan["start_fire"], False)
    cancel_changed = await apply_due_cancellations(ctx, new_state, now)
    return new_state, bool(plan["changed"] or running_changed or cancel_changed)


async def publish_pending_replies(ctx: Any, replies: list[dict[str, Any]]) -> None:
    for reply in replies:
        if reply.get("outcome") == "done":
            await _respond_request(ctx, reply["reply_channel"], reply["request_id"], {})
        elif reply.get("outcome") == "rejected":
            await _reject_request(
                ctx, reply["reply_channel"], reply["request_id"], reply.get("reason") or "rejected"
            )
        else:
            raise ValueError(f"unknown pending schedule reply outcome {reply.get('outcome')!r}")


async def apply_control(
    ctx: Any, state: dict[str, Any], msg: dict[str, Any], now: datetime
) -> tuple[bool, str]:
    typ = msg.get("type")
    defn = state["definition"]
    if typ == "pause":
        note = msg.get("note") or ""
        if defn.get("paused") and defn.get("note") == note:
            return False, ""
        defn["paused"] = True
        defn["note"] = note
        state["updated_at"] = _iso(now)
        if state.get("buffered_fire"):
            state["buffered_fire"] = None
            state["skipped"] = int(state.get("skipped") or 0) + 1
            state["cancelling"] = {}
        return True, ""
    if typ == "resume":
        note = msg.get("note") or ""
        was = bool(defn.get("paused"))
        if not was and defn.get("note") == note:
            return False, ""
        defn["paused"] = False
        defn["note"] = note
        state["updated_at"] = _iso(now)
        if was:
            state["last_fire"] = _iso(now)
        return True, ""
    if typ == "update":
        new_def = msg.get("definition")
        if not new_def:
            return False, "update has no definition"
        if new_def.get("id") != defn.get("id"):
            return (
                False,
                f"update definition ID {new_def.get('id')!r} does not match schedule ID {defn.get('id')!r}",
            )
        if new_def == defn:
            return False, ""
        state["definition"] = new_def
        state["updated_at"] = _iso(now)
        state["last_fire"] = _iso(now)
        if new_def.get("overlap") not in ("buffer_one", "cancel_other") and state.get(
            "buffered_fire"
        ):
            state["buffered_fire"] = None
            state["skipped"] = int(state.get("skipped") or 0) + 1
        if new_def.get("overlap") != "cancel_other":
            state["cancelling"] = {}
        return True, ""
    if typ == "trigger":
        await start_schedule_run(ctx, state, now, True)
        return True, ""
    return False, f"unknown schedule control type {typ!r}"


async def apply_control_request(
    ctx: Any, state: dict[str, Any], wire: dict[str, Any], now: datetime
) -> bool:
    request_id = wire.get("id")
    if not isinstance(request_id, str) or not request_id:
        return False
    reply_channel = request_reply_channel(ctx.instance_id, request_id)
    accepted = await _accept_request(ctx, reply_channel)
    if not accepted:
        return False
    data = wire.get("data")
    if isinstance(data, str):
        try:
            data = json.loads(data)
        except ValueError:
            data = None
    if not isinstance(data, dict):
        await _reject_request(ctx, reply_channel, request_id, "failed to decode schedule control")
        return False
    changed, rejection = await apply_control(ctx, state, data, now)
    if rejection:
        await _reject_request(ctx, reply_channel, request_id, rejection)
        return False
    if not changed:
        await _respond_request(ctx, reply_channel, request_id, {})
        return False
    state.setdefault("replies", []).append(
        {"reply_channel": reply_channel, "request_id": request_id, "outcome": "done"}
    )
    return True


async def apply_schedule_message(ctx: Any, state: dict[str, Any], data: Any, now: datetime) -> bool:
    if isinstance(data, str):
        with contextlib.suppress(ValueError):
            data = json.loads(data)
    if isinstance(data, dict) and data.get("id") and "data" in data:
        return await apply_control_request(ctx, state, data, now)
    if isinstance(data, dict) and data.get("type") == "DOWN" and data.get("actor"):
        actor = data["actor"]
        if actor in (state.get("running") or []):
            state["running"] = [r for r in state["running"] if r != actor]
            (state.get("cancelling") or {}).pop(actor, None)
            return True
    return False


def schedule_receive_timeout(state: dict[str, Any], now: datetime) -> float | None:
    timeout = None
    if not state["definition"].get("paused"):
        nxt = first_schedule_fire_after(state["definition"], now)
        if nxt is not None:
            timeout = max(0.0, (nxt - now).total_seconds())
    for cancellation in (state.get("cancelling") or {}).values():
        wait = max(0.0, (_dt(cancellation["next_retry"]) - now).total_seconds())
        timeout = wait if timeout is None else min(timeout, wait)
    if state.get("buffered_fire") and (timeout is None or timeout > 30):
        timeout = 30.0
    return timeout


@workflow
async def _edda_schedule_workflow(ctx: Any, state: dict[str, Any]) -> None:
    await subscribe(ctx, SCHEDULE_CHANNEL, mode="direct")
    if state.get("replies"):
        await publish_pending_replies(ctx, state["replies"])
        state["replies"] = []
    early_wakes = 0
    while True:
        now = await schedule_now(ctx)
        state, changed = await apply_schedule_due(ctx, state, now)
        if changed:
            await ctx.recur(state=state)
        timeout = schedule_receive_timeout(state, now)
        try:
            msg = await receive(ctx, SCHEDULE_CHANNEL, timeout_seconds=timeout)
        except TimeoutError:
            early_wakes += 1
            if early_wakes >= 3:
                await ctx.recur(state=state)
            continue
        now = await schedule_now(ctx)
        changed = await apply_schedule_message(ctx, state, msg.data, now)
        if changed:
            await ctx.recur(state=state)
        early_wakes = 0


# Give the built-in workflow its reserved cross-runtime-independent name. The
# decorator's overloads lose the Workflow wrapper type for a bare async function.
_schedule_workflow_obj = cast(Any, _edda_schedule_workflow)
_workflow_registry.pop(_schedule_workflow_obj.name, None)
_schedule_workflow_obj.name = SCHEDULE_WORKFLOW_NAME
_workflow_registry[SCHEDULE_WORKFLOW_NAME] = _schedule_workflow_obj


async def find_schedule_instance(app: Any, schedule_id: str) -> dict[str, Any]:
    instance_id = await app.storage.whereis_actor(schedule_actor_name(schedule_id))
    if not instance_id:
        raise schedule_not_found(schedule_id)
    instance = await app.storage.get_instance(instance_id)
    if instance is None or instance.get("status") in TERMINAL:
        raise schedule_not_found(schedule_id)
    return cast(dict[str, Any], instance)


def decode_state(input_data: Any) -> dict[str, Any]:
    if isinstance(input_data, dict) and "state" in input_data:
        return cast(dict[str, Any], input_data["state"])
    if isinstance(input_data, dict):
        return cast(dict[str, Any], input_data)
    raise ValueError("schedule instance input is not a state object")


async def describe_state(
    instance_id: str, state: dict[str, Any], now: datetime
) -> ScheduleDescription:
    defn = state["definition"]
    desc = ScheduleDescription(
        schedule=definition_to_schedule(defn),
        instance_id=instance_id,
        created_at=_dt(state["created_at"]),
        updated_at=_dt(state["updated_at"]),
        running=list(state.get("running") or []),
        recent=[],
        skipped=int(state.get("skipped") or 0),
        missed=int(state.get("missed") or 0),
    )
    # Correct positional construction above is error-prone; rebuild explicitly.
    desc.recent = [
        ScheduleRun(
            instance_id=r["instance_id"],
            fire_time=_dt(r["fire_time"]),
            started_at=_dt(r["started_at"]),
            triggered=bool(r.get("triggered")),
        )
        for r in (state.get("recent") or [])
    ]
    if not defn.get("paused"):
        cursor = now
        for _ in range(5):
            nxt = first_schedule_fire_after(defn, cursor)
            if nxt is None:
                break
            desc.next_fires.append(nxt)
            cursor = nxt
    return desc


async def create_schedule(app: Any, schedule: Schedule) -> None:
    """Create a schedule instance and take its actor name atomically."""
    app._raise_if_not_running()
    defn = validate_schedule(schedule)
    now = datetime.now(UTC)
    state = initial_state(defn, now)
    instance_id = schedule_instance_id(defn["id"])
    await app.storage.upsert_workflow_definition(SCHEDULE_WORKFLOW_NAME, "", "")
    storage = app.storage
    await storage.begin_transaction()
    try:
        await storage.create_instance(
            instance_id=instance_id,
            workflow_name=SCHEDULE_WORKFLOW_NAME,
            source_hash="",
            owner_service=app.service_name,
            input_data={"state": state},
            framework="python",
        )
        name = schedule_actor_name(defn["id"])
        holder = await storage.whereis_actor(name)
        if holder:
            held = await storage.get_instance(holder)
            if held is not None and held.get("status") not in TERMINAL:
                raise ScheduleExistsError(f"schedule already exists: {defn['id']}")
            await storage.unregister_own_actor_name(name, holder)
        try:
            await storage.register_actor_name(name, instance_id, framework="python")
        except Exception as error:
            if error.__class__.__name__ == "ActorNameTakenError":
                raise ScheduleExistsError(f"schedule already exists: {defn['id']}") from error
            raise
        await storage.commit_transaction()
    except BaseException:
        await storage.rollback_transaction()
        raise
    app.wake_resumption()


async def _send_control(
    app: Any, schedule_id: str, msg: dict[str, Any], timeout_seconds: float | None
) -> None:
    instance = await find_schedule_instance(app, schedule_id)
    from edda.requests import app_request

    try:
        await app_request(
            app,
            instance["instance_id"],
            "schedule." + str(msg["type"]),
            msg,
            timeout_seconds=timeout_seconds,
            request_channel=SCHEDULE_CHANNEL,
        )
    except (WorkflowNotFoundError, WorkflowAlreadyEndedError, RequestUnansweredError) as error:
        raise schedule_not_found(schedule_id) from error


async def update_schedule(
    app: Any, schedule: Schedule, *, timeout_seconds: float | None = None
) -> None:
    app._raise_if_not_running()
    defn = validate_schedule(schedule)
    await _send_control(app, schedule.id, {"type": "update", "definition": defn}, timeout_seconds)


async def pause_schedule(
    app: Any, schedule_id: str, note: str = "", *, timeout_seconds: float | None = None
) -> None:
    app._raise_if_not_running()
    await _send_control(app, schedule_id, {"type": "pause", "note": note}, timeout_seconds)


async def resume_schedule(
    app: Any, schedule_id: str, note: str = "", *, timeout_seconds: float | None = None
) -> None:
    app._raise_if_not_running()
    await _send_control(app, schedule_id, {"type": "resume", "note": note}, timeout_seconds)


async def trigger_schedule(
    app: Any, schedule_id: str, *, timeout_seconds: float | None = None
) -> None:
    app._raise_if_not_running()
    await _send_control(app, schedule_id, {"type": "trigger"}, timeout_seconds)


async def delete_schedule(app: Any, schedule_id: str) -> None:
    app._raise_if_not_running()
    instance = await find_schedule_instance(app, schedule_id)
    if app.replay_engine is None:
        raise schedule_not_found(schedule_id)
    deadline = time_module.monotonic() + 30.0
    while True:
        ok = await app.replay_engine.cancel_workflow(
            instance["instance_id"], "delete schedule " + schedule_id
        )
        if ok:
            return
        current = await app.storage.get_instance(instance["instance_id"])
        if current is None or current.get("status") in TERMINAL:
            return
        if time_module.monotonic() >= deadline:
            raise TimeoutError(f"timed out deleting schedule {schedule_id}")
        await asyncio.sleep(0.05)


async def describe_schedule(app: Any, schedule_id: str) -> ScheduleDescription:
    app._raise_if_not_running()
    instance = await find_schedule_instance(app, schedule_id)
    return await describe_state(
        instance["instance_id"], decode_state(instance["input_data"]), datetime.now(UTC)
    )


async def list_schedules(app: Any) -> list[ScheduleDescription]:
    app._raise_if_not_running()
    out: list[ScheduleDescription] = []
    token = None
    while True:
        page = await app.storage.list_instances(
            workflow_name_filter=SCHEDULE_WORKFLOW_NAME,
            limit=100,
            page_token=token,
        )
        instances = page.get("instances", []) if isinstance(page, dict) else page[0]
        for item in instances:
            if (
                item.get("workflow_name") != SCHEDULE_WORKFLOW_NAME
                or item.get("status") in TERMINAL
            ):
                continue
            full = await app.storage.get_instance(item["instance_id"])
            if full is None or full.get("status") in TERMINAL:
                continue
            try:
                out.append(
                    await describe_state(
                        full["instance_id"], decode_state(full["input_data"]), datetime.now(UTC)
                    )
                )
            except Exception:
                continue
        if not (isinstance(page, dict) and page.get("has_more")):
            break
        token = page.get("next_page_token")
    out.sort(key=lambda desc: desc.schedule.id)
    return out
