# Patching

`patched(ctx, patch_id)` lets deployed workflow code add a branch without changing the behavior of instances that already passed that point. Patch ids are 1–200 bytes.

```python
if await patched(ctx, "use-new-pricing"):
    result = await new_pricing(ctx, order)
else:
    result = await old_pricing(ctx, order)
```

The first run that reaches the call records a `PatchMarker` (`edda.patch:{patch_id}`) and answers `True`. During replay the marker answers `True` again. If history shows that the instance had already gone past the call before the patch was deployed, it answers `False` and records nothing. Inside an activity body or compensation it answers `True` and records nothing.

A run decides each patch id once and keeps the answer for the rest of the run. Markers are archived with the rest of the history when the workflow recurs, so each iteration decides again.

To retire a patch once no instance can still take the old branch, delete the `patched` call and keep the new branch. Markers left in history are ignored.
