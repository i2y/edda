"""Cross-runtime request/reply protocol."""

import json

import pytest
from pydantic import BaseModel

from edda import EddaApp, WorkflowContext, activity, receive_request, workflow
from edda.exceptions import (
    InvalidArgumentError,
    RequestRejectedError,
    RequestUnansweredError,
    WorkflowNotFoundError,
)
from edda.requests import request_channel_name, request_reply_channel, scan_request_replies
from tests.test_patching import output, wait_status


@pytest.fixture
async def app(tmp_path):
    app = EddaApp(service_name="request-test", db_url=f"sqlite:///{tmp_path / 'requests.db'}")
    await app.initialize()
    yield app
    if app._initialized:
        await app.shutdown()


async def test_request_respond_golden_channels_and_json(app):
    @workflow
    async def request_responder(ctx: WorkflowContext) -> str:
        req = await receive_request(ctx, "double")
        await req.respond(ctx, {"value": req.data["value"] * 2})
        return "done"

    instance_id = await request_responder.start()
    await wait_status(app, instance_id, "waiting_for_message")
    answer = await app.request(
        instance_id, "double", {"value": 21}, request_id="req-golden", timeout_seconds=4
    )
    assert answer == {"value": 42}
    await wait_status(app, instance_id, "completed")

    assert request_channel_name("double") == "durax.request.double"
    assert request_reply_channel(instance_id, "req-golden") == (
        f"durax.reply:{instance_id}:req-golden"
    )
    request_rows = await app.storage.channel_messages_after(
        f"durax.request.double:{instance_id}", 0
    )
    assert json.loads(request_rows[0]["data"]) == {"id": "req-golden", "data": {"value": 21}}
    reply_rows = await app.storage.channel_messages_after(
        f"durax.reply:{instance_id}:req-golden", 0
    )
    states = [json.loads(row["data"]) for row in reply_rows]
    assert states == [{"state": "accepted"}, {"state": "done", "data": {"value": 42}}]


async def test_request_reject_carries_reason(app):
    @workflow
    async def request_rejecter(ctx: WorkflowContext) -> str:
        req = await receive_request(ctx, "approve")
        await req.reject(ctx, "not allowed")
        return "done"

    instance_id = await request_rejecter.start()
    await wait_status(app, instance_id, "waiting_for_message")
    with pytest.raises(RequestRejectedError) as caught:
        await app.request(instance_id, "approve", {}, request_id="rej-1", timeout_seconds=4)
    assert caught.value.reason == "not allowed"
    rows = await app.storage.channel_messages_after(f"durax.reply:{instance_id}:rej-1", 0)
    assert json.loads(rows[-1]["data"]) == {"state": "rejected", "reason": "not allowed"}


async def test_answered_id_is_returned_without_new_delivery(app):
    deliveries = []

    @activity
    async def count_request_delivery(ctx: WorkflowContext) -> int:
        deliveries.append(1)
        return len(deliveries)

    @workflow
    async def request_once(ctx: WorkflowContext) -> str:
        req = await receive_request(ctx, "once")
        count = await count_request_delivery(ctx)
        await req.respond(ctx, {"count": count})
        return "done"

    instance_id = await request_once.start()
    await wait_status(app, instance_id, "waiting_for_message")
    first = await app.request(instance_id, "once", {"n": 1}, request_id="same", timeout_seconds=4)
    await wait_status(app, instance_id, "completed")
    second = await app.request(instance_id, "once", {"n": 2}, request_id="same", timeout_seconds=1)
    assert first == second == {"count": 1}
    assert deliveries == [1]


async def test_duplicate_request_is_skipped_and_replay_does_not_answer_again(app):
    @workflow
    async def request_twice(ctx: WorkflowContext) -> str:
        first = await receive_request(ctx, "twice")
        await first.respond(ctx, first.data)
        second = await receive_request(ctx, "twice")
        await second.respond(ctx, second.data)
        return f"{first.id},{second.id}"

    instance_id = await request_twice.start()
    await wait_status(app, instance_id, "waiting_for_message")
    assert (
        await app.request(instance_id, "twice", "one", request_id="a", timeout_seconds=4) == "one"
    )
    await wait_status(app, instance_id, "waiting_for_message")

    # The answered id again, written straight onto the request channel (as a
    # caller of another runtime would): the workflow skips it. The run that
    # receives it replays the first accept and answer without publishing again.
    await app.send_to_workflow(instance_id, "durax.request.twice", {"id": "a", "data": "again"})
    assert (
        await app.request(instance_id, "twice", "two", request_id="b", timeout_seconds=4) == "two"
    )
    instance = await wait_status(app, instance_id, "completed")
    assert instance["output_data"]["result"] == "a,b"

    rows = await app.storage.channel_messages_after(request_reply_channel(instance_id, "a"), 0)
    assert [json.loads(row["data"]) for row in rows] == [
        {"state": "accepted"},
        {"state": "done", "data": "one"},
    ]


async def test_malformed_request_is_skipped(app):
    @workflow
    async def request_skip_bad(ctx: WorkflowContext) -> str:
        req = await receive_request(ctx, "skipbad")
        await req.respond(ctx, "ok")
        return "done"

    instance_id = await request_skip_bad.start()
    await wait_status(app, instance_id, "waiting_for_message")
    await app.send_to_workflow(instance_id, "durax.request.skipbad", {"id": "bad-no-data"})
    answer = await app.request(
        instance_id, "skipbad", {"x": 1}, request_id="good", timeout_seconds=4
    )
    assert answer == "ok"


async def test_second_answer_is_invalid(app):
    @workflow
    async def request_twice(ctx: WorkflowContext) -> str:
        req = await receive_request(ctx, "twice")
        await req.respond(ctx, "first")
        try:
            await req.respond(ctx, "second")
        except InvalidArgumentError:
            return "second-invalid"
        return "unexpected"

    instance_id = await request_twice.start()
    await wait_status(app, instance_id, "waiting_for_message")
    assert await app.request(instance_id, "twice", {}, timeout_seconds=4) == "first"
    instance = await wait_status(app, instance_id, "completed")
    assert output(instance) == "second-invalid"


async def test_unanswered_after_terminal_instance(app):
    @workflow
    async def request_no_answer(ctx: WorkflowContext) -> str:
        await receive_request(ctx, "unanswered")
        return "done without answer"

    instance_id = await request_no_answer.start()
    await wait_status(app, instance_id, "waiting_for_message")
    with pytest.raises(RequestUnansweredError) as caught:
        await app.request(instance_id, "unanswered", {}, timeout_seconds=4)
    assert caught.value.status == "completed"


async def test_request_not_found_and_timeout(app):
    with pytest.raises(WorkflowNotFoundError):
        await app.request("missing.instance", "anything", {}, timeout_seconds=1)

    @workflow
    async def request_never_reads(ctx: WorkflowContext) -> str:
        # Waits on another request name forever.
        await receive_request(ctx, "never")
        return "done"

    instance_id = await request_never_reads.start()
    await wait_status(app, instance_id, "waiting_for_message")
    with pytest.raises(TimeoutError):
        await app.request(instance_id, "timeout", {}, timeout_seconds=0.2)


async def test_invalid_arguments(app):
    with pytest.raises(InvalidArgumentError):
        await app.request("", "name", {})
    with pytest.raises(InvalidArgumentError):
        await app.request("id", "", {})
    with pytest.raises(InvalidArgumentError):
        await app.request("id", "name", {}, request_id="")
    with pytest.raises(InvalidArgumentError):
        await app.request("id", "name", {}, request_id="x" * 201)
    with pytest.raises(InvalidArgumentError):
        await app.request("id", "name", object())


class CalcIn(BaseModel):
    value: int


class CalcOut(BaseModel):
    value: int


async def test_typed_request_and_response(app):
    @workflow
    async def request_typed(ctx: WorkflowContext) -> str:
        req = await receive_request(ctx, "typed", request_type=CalcIn)
        await req.respond(ctx, CalcOut(value=req.data.value + 1))
        return "done"

    instance_id = await request_typed.start()
    await wait_status(app, instance_id, "waiting_for_message")
    answer = await app.request(
        instance_id, "typed", CalcIn(value=4), timeout_seconds=4, response_type=CalcOut
    )
    assert answer == CalcOut(value=5)


async def test_interop_romancy_shaped_messages(app):
    """Hand-written romancy wire messages are read; replies use the same shapes."""
    instance_id = "interop-instance"
    reply_channel = request_reply_channel(instance_id, "r1")
    await app.storage.publish_to_channel(
        reply_channel, {"state": "done", "data": {"ok": True}}, None
    )
    assert await app.request(instance_id, "interop", {"q": 1}, request_id="r1") == {"ok": True}

    reply_channel = request_reply_channel(instance_id, "r2")
    await app.storage.publish_to_channel(
        reply_channel, {"state": "rejected", "reason": "romancy says no"}, None
    )
    with pytest.raises(RequestRejectedError, match="romancy says no"):
        await app.request(instance_id, "interop", {"q": 1}, request_id="r2")

    rows = await app.storage.channel_messages_after(reply_channel, 0)
    accepted, final = scan_request_replies(rows)
    assert accepted is False
    assert final == {"state": "rejected", "reason": "romancy says no"}
