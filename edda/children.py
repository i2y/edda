"""Child workflows (SEMANTICS §7a)."""

from __future__ import annotations

import hashlib
import inspect
import json
import uuid
from dataclasses import dataclass, field
from typing import Any

from edda.channels import receive, subscribe, unsubscribe
from edda.exceptions import (
    ChildWorkflowCancelledError,
    ChildWorkflowFailedError,
    InstanceExistsError,
    InvalidArgumentError,
)
from edda.pydantic_utils import to_json_dict

LINK_CHANNEL_PREFIX = "edda.link."
WATCH_CHANNEL_PREFIX = "edda.watch."


def _workflow_name_and_obj(workflow: Any) -> tuple[str, Any]:
    if isinstance(workflow, str):
        name = workflow
        from edda.workflow import _workflow_registry

        obj = _workflow_registry.get(name)
        return name, obj
    return str(getattr(workflow, "name", getattr(workflow, "__name__", ""))), workflow


async def _python_source_hash(ctx: Any, workflow_name: str, workflow_obj: Any) -> str:
    """The hash start() writes for a registered Python workflow."""
    if workflow_obj is not None:
        func = getattr(workflow_obj, "func", workflow_obj)
        try:
            source_code = inspect.getsource(func)
        except (OSError, TypeError) as error:
            source_code = (
                f"# Source code not available\n# Workflow: {workflow_name}\n# Error: {error}"
            )
        source_hash = hashlib.sha256(source_code.encode("utf-8")).hexdigest()
        await ctx.storage.upsert_workflow_definition(
            workflow_name=workflow_name,
            source_hash=source_hash,
            source_code=source_code,
        )
        return source_hash

    definition = await ctx.storage.get_current_workflow_definition(workflow_name)
    if definition is None:
        raise InvalidArgumentError(f"child workflow {workflow_name!r} is not registered")
    return str(definition["source_hash"])


async def _create_watched_instance(
    ctx: Any,
    *,
    instance_id: str,
    workflow_name: str,
    source_hash: str,
    input_data: Any,
    down_channel: str,
    parent_instance_id: str | None = None,
    framework: str = "python",
) -> None:
    """Create an unlocked instance and this instance's monitor on it."""
    if await ctx.storage.get_instance(instance_id) is not None:
        raise InstanceExistsError(f"workflow instance {instance_id} already exists")
    await ctx.storage.create_instance(
        instance_id=instance_id,
        workflow_name=workflow_name,
        source_hash=source_hash,
        owner_service="edda",
        input_data=input_data,
        parent_instance_id=parent_instance_id,
        framework=framework,
    )
    await ctx.storage.monitor_actor(ctx.instance_id, instance_id, down_channel)

    engine = getattr(ctx, "_replay_engine", None)
    wake = getattr(engine, "wake_resumption", None)

    async def wake_after_commit() -> None:
        if wake is not None:
            wake()

    if ctx.storage.in_transaction():
        ctx.storage.register_post_commit_callback(wake_after_commit)
    elif wake is not None:
        wake()


@dataclass
class ChildWorkflow:
    """Handle of a child started by ``start_child``."""

    instance_id: str
    channel: str
    _done: bool = field(default=False, init=False, repr=False)
    _output: Any = field(default=None, init=False, repr=False)
    _error: Exception | None = field(default=None, init=False, repr=False)

    async def result(self, ctx: Any) -> Any:
        """Wait for the child and return its output or raise its child error."""
        if self._done:
            if self._error is not None:
                raise self._error
            return self._output

        await subscribe(ctx, self.channel, mode="direct")
        await receive(ctx, self.channel)
        await unsubscribe(ctx, self.channel)

        async def _read() -> dict[str, Any]:
            instance = await ctx.storage.get_instance(self.instance_id)
            if instance is None:
                raise InvalidArgumentError(f"child instance {self.instance_id} not found")
            output_data = instance.get("output_data") or {}
            message = ""
            if instance.get("status") == "failed":
                message = str(output_data.get("error_message") or output_data.get("error") or "")
            return {
                "status": instance.get("status"),
                "output": output_data.get("result") if isinstance(output_data, dict) else None,
                "message": message,
            }

        outcome = await ctx._run_step("edda.child_result", _read)
        error: Exception | None = None
        output = outcome.get("output")
        if outcome.get("status") == "failed":
            error = ChildWorkflowFailedError(self.instance_id, str(outcome.get("message") or ""))
        elif outcome.get("status") == "cancelled":
            error = ChildWorkflowCancelledError(self.instance_id, str(outcome.get("message") or ""))
        elif outcome.get("status") != "completed":
            error = ChildWorkflowFailedError(
                self.instance_id, f"unexpected status {outcome.get('status')}"
            )
        self._done = True
        self._output = output
        self._error = error
        if error is not None:
            raise error
        return output


async def start_child(
    ctx: Any,
    workflow: Any,
    input: dict[str, Any] | None = None,
    *,
    instance_id: str | None = None,
    detached: bool = False,
) -> ChildWorkflow:
    """Start a registered workflow as a child of this workflow."""
    workflow_name, workflow_obj = _workflow_name_and_obj(workflow)
    if not workflow_name:
        raise InvalidArgumentError("child workflow is required")
    if input is not None and not isinstance(input, dict):
        raise InvalidArgumentError("child workflow input must be a dict of keyword arguments")
    input_data = to_json_dict(input or {})
    try:
        json.dumps(input_data)
    except (TypeError, ValueError) as error:
        raise InvalidArgumentError(f"failed to serialize child input: {error}") from error
    child_id = instance_id or str(uuid.uuid4())
    prefix = WATCH_CHANNEL_PREFIX if detached else LINK_CHANNEL_PREFIX
    down_channel = f"{prefix}{child_id}:{ctx.instance_id}"

    async def _start() -> str:
        source_hash = await _python_source_hash(ctx, workflow_name, workflow_obj)
        await _create_watched_instance(
            ctx,
            instance_id=child_id,
            workflow_name=workflow_name,
            source_hash=source_hash,
            input_data=input_data,
            down_channel=down_channel,
            parent_instance_id=ctx.instance_id,
            framework="python",
        )
        return child_id

    recorded_id = await ctx._run_step("edda.start_child", _start, effect=True)
    return ChildWorkflow(instance_id=recorded_id, channel=prefix + recorded_id)


async def execute_child(
    ctx: Any,
    workflow: Any,
    input: dict[str, Any] | None = None,
    *,
    instance_id: str | None = None,
    detached: bool = False,
) -> Any:
    """Start a child workflow and wait for its result."""
    child = await start_child(ctx, workflow, input, instance_id=instance_id, detached=detached)
    return await child.result(ctx)
