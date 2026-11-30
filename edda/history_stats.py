"""Recorded reads of the size of an instance's current-iteration history."""

from dataclasses import dataclass
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from edda.context import WorkflowContext


@dataclass(frozen=True)
class HistoryStats:
    """The number of current-iteration history rows and their payload bytes."""

    events: int
    bytes: int


async def get_history_stats(ctx: "WorkflowContext") -> HistoryStats:
    """Return the history size recorded before this call.

    From workflow code this is the recorded read step ``edda.history_stats``:
    replay returns the first run's value, so a workflow may branch on it (for
    example to recur before its history grows large). Inside an activity body
    it reads the current history and records nothing.
    """

    async def _read() -> dict[str, int]:
        events, byte_count = await ctx.storage.get_history_stats(ctx.instance_id)
        return {"events": events, "bytes": byte_count}

    recorded = await ctx._run_step("edda.history_stats", _read)
    return HistoryStats(events=int(recorded["events"]), bytes=int(recorded["bytes"]))
