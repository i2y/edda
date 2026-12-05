"""Activity execution information and idempotency-key derivation."""

import hashlib
import json
from contextvars import ContextVar
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from edda.context import WorkflowContext


@dataclass(frozen=True)
class ActivityInfo:
    """Information about the activity call whose body is running."""

    instance_id: str
    workflow_name: str
    activity_id: str
    attempt: int
    compensation: bool
    idempotency_key: str


_current_activity_info: ContextVar[ActivityInfo | None] = ContextVar(
    "edda_current_activity_info", default=None
)


def _idempotency_key(parts: list[Any]) -> str:
    encoded = json.dumps(parts, separators=(",", ":"), ensure_ascii=False).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


def _activity_idempotency_key(instance_id: str, iteration: int, activity_id: str) -> str:
    return _idempotency_key(["edda.activity.v1", instance_id, iteration, activity_id])


def _compensation_idempotency_key(instance_id: str, compensation_id: int) -> str:
    return _idempotency_key(["edda.compensation.v1", instance_id, compensation_id])


def get_activity_info(ctx: "WorkflowContext") -> ActivityInfo | None:
    """Return the activity information of the body running in this task.

    The result is ``None`` in workflow code and outside an activity body or
    compensation. The context argument identifies the execution for the
    caller; task-local state determines which activity body is running, so
    concurrent activities each see their own information.
    """
    _ = ctx
    return _current_activity_info.get()
