"""Requests: point-to-point messages with a durable answer.

The protocol is shared with romancy and shikibu. A request travels on the
target's direct channel of ``durax.request.{name}``; answer states accumulate
on ``durax.reply:{instance}:{request id}``. Channel names beginning with
``durax.`` are reserved for these framework protocols.
"""

from __future__ import annotations

import asyncio
import json
import logging
import time
import uuid
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

from edda.channels import receive, subscribe
from edda.exceptions import (
    AppNotRunningError,
    InvalidArgumentError,
    RequestRejectedError,
    RequestUnansweredError,
    WorkflowNotFoundError,
)
from edda.pydantic_utils import from_json_dict, is_pydantic_model, to_json_dict

if TYPE_CHECKING:
    from pydantic import BaseModel

    from edda.app import EddaApp
    from edda.context import WorkflowContext

logger = logging.getLogger(__name__)

REQUEST_CHANNEL_PREFIX = "durax.request."
REPLY_CHANNEL_PREFIX = "durax.reply:"
MAX_REQUEST_ID_BYTES = 200
TERMINAL_STATUSES = {"completed", "failed", "cancelled"}


def request_channel_name(name: str) -> str:
    return REQUEST_CHANNEL_PREFIX + name


def request_reply_channel(instance_id: str, request_id: str) -> str:
    return f"{REPLY_CHANNEL_PREFIX}{instance_id}:{request_id}"


def _validate_request_id(request_id: str) -> None:
    length = len(request_id.encode("utf-8"))
    if not 1 <= length <= MAX_REQUEST_ID_BYTES:
        raise InvalidArgumentError(f"request id must be 1 to {MAX_REQUEST_ID_BYTES} bytes")


def _json_payload(value: Any, what: str) -> Any:
    converted = to_json_dict(value)
    try:
        json.dumps(converted)
    except (TypeError, ValueError) as error:
        raise InvalidArgumentError(f"failed to serialize {what}: {error}") from error
    return converted


def _decode_wire_message(data: Any) -> dict[str, Any] | None:
    if not isinstance(data, dict):
        return None
    request_id = data.get("id")
    if not isinstance(request_id, str) or not request_id or "data" not in data:
        return None
    return data


def _decode_reply(row: dict[str, Any]) -> dict[str, Any] | None:
    if row.get("data_type") == "binary":
        return None
    data = row.get("data")
    if isinstance(data, str):
        try:
            data = json.loads(data)
        except (TypeError, ValueError):
            return None
    if not isinstance(data, dict):
        return None
    state = data.get("state")
    if state == "accepted":
        return {"state": "accepted"}
    if state == "done" and "data" in data:
        return {"state": "done", "data": data["data"]}
    if state == "rejected" and isinstance(data.get("reason"), str):
        return {"state": "rejected", "reason": data["reason"]}
    return None


def scan_request_replies(rows: list[dict[str, Any]]) -> tuple[bool, dict[str, Any] | None]:
    """Read the states on a reply channel: accepted, and the first final state."""
    accepted = False
    final = None
    for row in rows:
        reply = _decode_reply(row)
        if reply is None:
            continue
        if reply["state"] == "accepted":
            accepted = True
        elif final is None:
            final = reply
    return accepted, final


@dataclass
class IncomingRequest:
    """A request received by workflow code."""

    id: str
    data: Any
    _reply_channel: str

    async def respond(self, ctx: WorkflowContext, value: Any) -> None:
        """Answer the request with ``value``. A second answer is invalid."""
        await _respond_request(ctx, self._reply_channel, self.id, value)

    async def reject(self, ctx: WorkflowContext, reason: str) -> None:
        """Reject the request with ``reason``. A second answer is invalid."""
        await _reject_request(ctx, self._reply_channel, self.id, reason)


async def receive_request(
    ctx: WorkflowContext,
    name: str,
    *,
    timeout_seconds: float | None = None,
    request_type: type[BaseModel] | None = None,
) -> IncomingRequest:
    """Receive the next request sent to this instance under ``name``.

    Malformed messages and duplicates are skipped. When ``request_type`` is a
    pydantic model, data that does not validate is rejected and the loop
    continues. ``timeout_seconds`` has the same meaning as in ``receive``.
    """
    if not name:
        raise InvalidArgumentError("empty request name")
    if request_type is not None and not is_pydantic_model(request_type):
        raise InvalidArgumentError("request_type must be a pydantic model class")
    channel = request_channel_name(name)
    await subscribe(ctx, channel, mode="direct")
    while True:
        message = await receive(ctx, channel, timeout_seconds=timeout_seconds)
        wire = _decode_wire_message(message.data)
        if wire is None:
            logger.warning(
                "skipping malformed request message on %s for %s: message_id=%s",
                channel,
                ctx.instance_id,
                message.id,
            )
            continue

        request_id = wire["id"]
        reply_channel = request_reply_channel(ctx.instance_id, request_id)
        accepted = await _accept_request(ctx, reply_channel)
        if not accepted:
            continue
        data = wire["data"]
        if request_type is not None:
            try:
                data = from_json_dict(data, request_type)
            except Exception as error:
                await _reject_request(
                    ctx,
                    reply_channel,
                    request_id,
                    f"failed to decode request data: {error}",
                )
                continue
        return IncomingRequest(id=request_id, data=data, _reply_channel=reply_channel)


async def _reply_rows(ctx: WorkflowContext, reply_channel: str) -> list[dict[str, Any]]:
    return await ctx.storage.channel_messages_after(reply_channel, 0)


async def _publish_reply(ctx: WorkflowContext, reply_channel: str, payload: dict[str, Any]) -> None:
    await ctx.storage.publish_to_channel(reply_channel, payload, None)


async def _accept_request(ctx: WorkflowContext, reply_channel: str) -> bool:
    async def _accept() -> bool:
        if await _reply_rows(ctx, reply_channel):
            return False
        await _publish_reply(ctx, reply_channel, {"state": "accepted"})
        return True

    return await ctx._run_step("edda.accept_request", _accept, effect=True)


async def _already_answered(ctx: WorkflowContext, reply_channel: str) -> bool:
    _, final = scan_request_replies(await _reply_rows(ctx, reply_channel))
    return final is not None


async def _respond_request(
    ctx: WorkflowContext, reply_channel: str, request_id: str, value: Any
) -> None:
    async def _respond() -> None:
        if await _already_answered(ctx, reply_channel):
            raise InvalidArgumentError(f"request {request_id!r} is already answered")
        data = _json_payload(value, "response")
        await _publish_reply(ctx, reply_channel, {"state": "done", "data": data})

    await ctx._run_step("edda.respond", _respond, effect=True)


async def _reject_request(
    ctx: WorkflowContext, reply_channel: str, request_id: str, reason: str
) -> None:
    async def _reject() -> None:
        if await _already_answered(ctx, reply_channel):
            raise InvalidArgumentError(f"request {request_id!r} is already answered")
        await _publish_reply(ctx, reply_channel, {"state": "rejected", "reason": reason})

    await ctx._run_step("edda.reject", _reject, effect=True)


def _answer_from_final(
    instance_id: str,
    name: str,
    request_id: str,
    final: dict[str, Any],
    response_type: type[BaseModel] | None,
) -> Any:
    if final["state"] == "rejected":
        raise RequestRejectedError(instance_id, name, request_id, final["reason"])
    data = final["data"]
    if response_type is not None:
        return from_json_dict(data, response_type)
    return data


async def app_request(
    app: EddaApp,
    instance_id: str,
    name: str,
    data: Any,
    *,
    request_id: str | None = None,
    timeout_seconds: float | None = None,
    response_type: type[BaseModel] | None = None,
    request_channel: str | None = None,
) -> Any:
    """Send a request to an instance and wait for its durable answer.

    ``request_channel`` is the logical direct channel the request is sent on;
    the standard request protocol uses ``durax.request.{name}``, while
    framework-internal controls such as schedules use their own channel.
    """
    app._raise_if_not_running()
    if not instance_id:
        raise InvalidArgumentError("empty instance ID")
    if not name:
        raise InvalidArgumentError("empty request name")
    if response_type is not None and not is_pydantic_model(response_type):
        raise InvalidArgumentError("response_type must be a pydantic model class")
    if request_id is None:
        request_id = str(uuid.uuid4())
    _validate_request_id(request_id)
    payload = _json_payload(data, "request")

    reply_channel = request_reply_channel(instance_id, request_id)
    rows = await app.storage.channel_messages_after(reply_channel, 0)
    accepted, final = scan_request_replies(rows)
    if final is not None:
        return _answer_from_final(instance_id, name, request_id, final, response_type)
    if not accepted:
        wire = {"id": request_id, "data": payload}
        await app.send_to_workflow(instance_id, request_channel or request_channel_name(name), wire)

    deadline = None if timeout_seconds is None else time.monotonic() + timeout_seconds
    poll = 0.050
    while True:
        rows = await app.storage.channel_messages_after(reply_channel, 0)
        _, final = scan_request_replies(rows)
        if final is not None:
            return _answer_from_final(instance_id, name, request_id, final, response_type)

        instance = await app.storage.get_instance(instance_id)
        if instance is None:
            raise WorkflowNotFoundError(instance_id)
        status = str(instance.get("status"))
        if status in TERMINAL_STATUSES:
            # The answer and the terminal status are separate commits. Read
            # once more after observing the terminal status.
            rows = await app.storage.channel_messages_after(reply_channel, 0)
            _, final = scan_request_replies(rows)
            if final is not None:
                return _answer_from_final(instance_id, name, request_id, final, response_type)
            raise RequestUnansweredError(instance_id, name, request_id, status)
        if app._shutting_down or not app._initialized:
            raise AppNotRunningError("app is not running")
        if deadline is not None:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise TimeoutError(f"request {request_id!r} timed out")
            delay = min(poll, remaining)
        else:
            delay = poll
        await asyncio.sleep(delay)
        poll = min(poll * 2, 0.250)
