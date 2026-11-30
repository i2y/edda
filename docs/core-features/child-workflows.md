# Child Workflows

A workflow can start another registered workflow as its child, and wait for its result:

```python
from edda import execute_child, start_child

child = await start_child(ctx, charge_order, {"order_id": order_id})
result = await child.result(ctx)

# or in one call
result = await execute_child(ctx, charge_order, {"order_id": order_id})
```

`workflow` is a `@workflow` function or its registered name, and `input` is a dict of its keyword arguments. Starting a child is a recorded step (`edda.start_child`), so a replay never starts it twice. `instance_id=` fixes the child's ID, which may contain colons; an ID that exists raises `InstanceExistsError`, recorded like every step outcome.

`child.result(ctx)` waits durably, like `receive`: the parent suspends and resumes when the child ends, on any worker. It returns the child's output. A failed child raises `ChildWorkflowFailedError`, a cancelled one `ChildWorkflowCancelledError`; both are `ChildWorkflowError`s with `instance_id`, `status` and `message`.

## Linked and detached children

A child is linked by default: when the parent ends first (completes, fails or is cancelled), edda cancels the child. If the child's run holds its lock at that moment, the cancel is tried again as soon as the run releases it, for up to 30 seconds; after that the leader's sweep cancels it. `detached=True` lets the child run on after the parent ends.

A parent that calls `recur` has not ended, so its linked children keep running.

## Reserved names

The child's link is a monitor on the channel `edda.link.{child}` (`edda.watch.{child}` when detached). Names that start with `edda.` are reserved for the framework.
