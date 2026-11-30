"""Patching: take new workflow-code branches without breaking running instances.

``patched`` is the deployment-time gate described in SEMANTICS §2b. Its
answer depends on the history the instance already recorded, so old instances
keep the branch they had passed while instances that have not reached the
call take the new one.
"""

import logging
from typing import TYPE_CHECKING

from edda.exceptions import InvalidArgumentError

if TYPE_CHECKING:
    from edda.context import WorkflowContext

logger = logging.getLogger(__name__)

MAX_PATCH_ID_BYTES = 200
PATCH_MARKER_PREFIX = "edda.patch:"


def _validate_patch_id(patch_id: str) -> None:
    length = len(patch_id.encode("utf-8"))
    if not 1 <= length <= MAX_PATCH_ID_BYTES:
        raise InvalidArgumentError(
            f"patch id must be 1 to {MAX_PATCH_ID_BYTES} bytes (got {length} bytes)"
        )


async def patched(ctx: "WorkflowContext", patch_id: str) -> bool:
    """Return whether this instance runs the code introduced with ``patch_id``.

    The first run that reaches the call appends a ``PatchMarker`` and answers
    true, unless recorded history shows that an earlier iteration of the code
    had already gone past this point; then it answers false and records
    nothing. A run memoizes each answer. Inside an activity body or a
    compensation the answer is true and nothing is recorded.
    """
    if ctx._activity_depth > 0:
        return True
    _validate_patch_id(patch_id)

    # A context outside an engine run (for example a bare unit-test context)
    # has no fenced history to write to; current code is the only answer.
    if ctx.lock_id is None:
        return True

    memoized = ctx._patch_memoized(patch_id)
    if ctx._run_abort_error is not None:
        if memoized is not None:
            return memoized
        raise ctx._run_abort_error
    if memoized is not None:
        return memoized

    answer, write_marker = ctx._patch_decide(patch_id)
    if write_marker:
        try:
            await ctx._append_patch_marker(patch_id)
        except Exception as error:
            # The answer cannot become durable, so the run must not finish as
            # if the new branch were recorded. It stays memoized for this run.
            logger.warning("patch marker append failed for %s: %s", ctx.instance_id, error)
            ctx._poison_run(error)
    return answer
