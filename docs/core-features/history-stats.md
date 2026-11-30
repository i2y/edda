# History Stats

`get_history_stats(ctx)` is a recorded read step that reports the current iteration's workflow history:

```python
stats = await get_history_stats(ctx)
if stats.bytes > threshold:
    await ctx.recur(...)
```

`HistoryStats.events` is the number of rows in `workflow_history` for the current iteration. `HistoryStats.bytes` is the total byte length of `event_data` plus `event_data_binary`; the archive is not included. The exact byte count is database-specific.

Because the read is recorded, replay returns the first run's answer. Inside an activity body it reads the current history directly and records nothing.
