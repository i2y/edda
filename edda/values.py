"""Small pieces of workflow state published for code outside the workflow.

Values live in the instance's actor filesystem under the shared cross-runtime
path ``/actor/{id}/.durax/values/{key}``. They survive recur and remain
readable after the instance ends.
"""

import json
from typing import TYPE_CHECKING, Any

from edda.exceptions import InvalidArgumentError
from edda.pydantic_utils import to_json_dict

if TYPE_CHECKING:
    from edda.context import WorkflowContext

MAX_VALUE_KEY_BYTES = 200
VALUES_PREFIX = ".durax/values"


def value_path(instance_id: str, key: str) -> str:
    """The actor-FS path of the value ``instance_id`` publishes under ``key``."""
    return f"/actor/{instance_id}/{VALUES_PREFIX}/{key}"


def validate_value_key(key: str) -> None:
    """Reject keys that cannot name one value file."""
    length = len(key.encode("utf-8"))
    if not 1 <= length <= MAX_VALUE_KEY_BYTES:
        raise InvalidArgumentError(f"value key must be 1 to {MAX_VALUE_KEY_BYTES} bytes")
    if "/" in key:
        raise InvalidArgumentError(f"value key {key!r} contains '/'")


def _json_bytes(value: Any, key: str) -> bytes:
    try:
        return json.dumps(to_json_dict(value), separators=(",", ":"), ensure_ascii=False).encode(
            "utf-8"
        )
    except (TypeError, ValueError) as error:
        raise InvalidArgumentError(f"failed to serialize value for key {key!r}: {error}") from error


async def set_value(ctx: "WorkflowContext", key: str, value: Any) -> None:
    """Publish ``value`` under ``key`` for readers outside the workflow.

    From workflow code this is the effect step ``edda.set_value``; replay does
    not write again. Inside an activity body it is part of the activity's
    transaction. The write is a conditional put on the version just read.
    """

    async def _set() -> None:
        validate_value_key(key)
        data = _json_bytes(value, key)
        path = value_path(ctx.instance_id, key)
        obj = await ctx.storage.fs_get(path)
        version = int(obj["version"]) if obj is not None else 0
        await ctx.storage.fs_put(path, data, ctx.instance_id, version)

    await ctx._run_step("edda.set_value", _set, effect=True)
