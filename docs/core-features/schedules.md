# Schedules

A `Schedule` starts runs of a workflow at the times of a cron expression or at a fixed interval. Each schedule is an instance of the built-in `edda.schedule` workflow and holds the actor name `edda.schedule:{id}`. It keeps its state in its input and recurs after each change, so its history stays small and any worker that shares the database continues it.

```python
from datetime import timedelta
from edda import Schedule

await app.create_schedule(Schedule(
    "nightly", "report_workflow", input={"kind": "daily"}, cron="0 2 * * *",
    time_zone="America/New_York",
))
await app.create_schedule(Schedule(
    "poll", "poll_workflow", every=timedelta(seconds=30), offset=timedelta(seconds=5),
))
```

## When it fires

Exactly one of `cron` and `every` is required.

`cron` takes five fields: minute, hour, day of month, month and day of week, with lists, ranges, steps and names, and the descriptors `@yearly`, `@annually`, `@monthly`, `@weekly`, `@daily`, `@midnight` and `@hourly`. As in Vixie cron, when neither day field begins with `*` a day matches either of them; otherwise it must match both. `time_zone` is an IANA name read with `zoneinfo`; the default is UTC. At daylight-saving changes, a local time that occurs twice fires once, at its first occurrence, and a skipped one fires when the clocks jump past it.

`every` fires at the instants `Unix epoch + offset + k * every` for whole numbers `k`. It must be at least one second, and `offset` must be in `[0, every)`. `time_zone` goes with `cron` and `offset` with `every`. An invalid schedule raises `InvalidArgumentError` (a `ValueError`).

A run starts within about ten seconds of its fire time. The schedule waits for its next fire like a `receive` with a timeout, and the leader checks expired receive timeouts every ten seconds.

## Overlap and catch-up

`overlap` decides what a fire does while a run the schedule started is still running:

- `skip` (the default): start nothing.
- `buffer_one`: start it when the running runs end. A second fire that comes due meanwhile is skipped.
- `allow_all`: start it anyway.
- `cancel_other`: keep the fire waiting and cancel the running runs through the ordinary cancellation path, so their compensations run. The fire starts once they have ended. A later fire replaces the waiting one, which counts as skipped.

After downtime the schedule does not start one run for each fire it missed: only the latest due fire can start, and the earlier ones count as missed. `catchup_window` limits how late that latest fire may start. Zero (the default) means no limit; otherwise the window must be at least ten seconds, and a latest fire older than it counts as missed too.

## Controlling a schedule

```python
await app.pause_schedule("nightly", note="maintenance")
await app.resume_schedule("nightly")
await app.update_schedule(Schedule("nightly", "report_workflow", cron="0 3 * * *"))
await app.trigger_schedule("nightly")  # starts a run now, even while paused
description = await app.describe_schedule("nightly")
all_schedules = await app.list_schedules()
await app.delete_schedule("nightly")
```

The four control calls return once the schedule has applied the control and stored the state that has it, so a `describe_schedule` call right after shows the change. They wait for the schedule's answer; `timeout_seconds` bounds the wait, and `TimeoutError` is raised when it passes. If the schedule does not exist or ends before answering, they raise `ScheduleNotFoundError`; a rejected update raises `RequestRejectedError`.

Pausing drops a fire that waits for running runs, and counts it as skipped. Resuming and updating count fires from that moment, without catching up the fires before it. `delete_schedule` returns once the schedule is gone; the runs it started keep running, and the ID can be used again. Creating a schedule whose ID is live raises `ScheduleExistsError`.

`describe_schedule` returns a `ScheduleDescription`: the definition as last applied, the next fire times, the running run IDs, the ten most recent runs, and the `skipped` and `missed` counts.

## Runs

A run's instance ID is `{schedule id}-{fire time in UTC}`, so a fire never starts twice; a fire whose ID exists counts as skipped. With `framework="go"` or `framework="ruby"`, a schedule starts runs that romancy or shikibu workers execute. Without input, a Python or Ruby run receives `{}` and a Go run `null`.

## Reserved names

The `edda.` prefix is reserved for the framework: the workflow and channel `edda.schedule`, the actor names `edda.schedule:{id}`, and the steps and activity `edda.schedule.*`. romancy and shikibu have schedules of their own, under their own prefixes; a schedule belongs to the runtime that created it, and only that runtime's functions control it.
