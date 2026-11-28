"""
The data of a channel message and of a CloudEvent (SEMANTICS §3, §3c).

A message's data is JSON or bytes, in a binary message, which every runtime
receives as its byte type: Python bytes. The CloudEvents endpoint stores an
event's data by its datacontenttype, whichever content mode the event came in.
"""

import asyncio
import base64
import json
from typing import Any

import pytest
from sqlalchemy import text

from edda import EddaApp, WorkflowContext, workflow
from edda.channels import _message_data_from_history, publish, wait_event


@pytest.fixture
async def app(tmp_path):
    app = EddaApp(service_name="event-data", db_url=f"sqlite:///{tmp_path / 'data.db'}")
    await app.initialize()
    yield app
    if app._initialized:
        await app.shutdown()


async def post(app: EddaApp, headers: dict[str, str], body: bytes) -> tuple[int, dict[str, Any]]:
    """POST a request to the endpoint and wait for the work it starts."""
    answer: dict[str, Any] = {}

    async def receive_body() -> dict[str, Any]:
        return {"type": "http.request", "body": body, "more_body": False}

    async def send(message: dict[str, Any]) -> None:
        if message["type"] == "http.response.start":
            answer["status"] = message["status"]
        elif message["type"] == "http.response.body":
            answer["body"] = json.loads(message["body"])

    scope = {
        "type": "http",
        "method": "POST",
        "path": "/",
        "query_string": b"",
        "headers": [(k.encode("latin1"), v.encode("latin1")) for k, v in headers.items()],
    }
    await app(scope, receive_body, send)
    await asyncio.gather(*list(app._event_tasks))
    return answer["status"], answer["body"]


async def post_structured(app: EddaApp, event_type: str, **members: Any) -> int:
    event = {"specversion": "1.0", "id": f"e-{event_type}", "source": "test", "type": event_type}
    body = json.dumps({**event, **members}).encode()
    status, _ = await post(app, {"content-type": "application/cloudevents+json"}, body)
    return status


async def post_binary(app: EddaApp, event_type: str, content_type: str | None, body: bytes) -> int:
    headers = {
        "ce-specversion": "1.0",
        "ce-id": f"b-{event_type}",
        "ce-source": "test",
        "ce-type": event_type,
    }
    if content_type is not None:
        headers["content-type"] = content_type
    status, _ = await post(app, headers, body)
    return status


async def stored(app: EddaApp, channel: str) -> str:
    """How a test reports a stored message's data."""
    async with app.storage.engine.begin() as conn:
        rows = (
            await conn.execute(
                text(
                    "SELECT data_type, data, data_binary FROM channel_messages WHERE channel = :c"
                ),
                {"c": channel},
            )
        ).all()
    assert len(rows) == 1, rows
    data_type, data, data_binary = rows[0]
    if data_type == "binary":
        assert data is None
        return f"bytes {bytes(data_binary).hex()}"
    assert data_binary is None
    return f"json {json.dumps(json.loads(data))}"


def report(data: Any) -> dict[str, Any]:
    """What a test workflow reports of data it received."""
    if isinstance(data, bytes):
        return {"bytes": data.hex()}
    return {"value": data}


@workflow
async def data_wait_thrice(ctx: WorkflowContext, event_type: str) -> list[dict[str, Any]]:
    return [report((await wait_event(ctx, event_type)).data) for _ in range(3)]


@workflow
async def data_publish_bytes(ctx: WorkflowContext) -> bool:
    await publish(ctx, "data.out.bytes", b"\xff\x00")
    await publish(ctx, "data.out.bytearray", bytearray(b"\x01\x02"))
    await publish(ctx, "data.out.text", "hi")
    return True


async def status_of(app: EddaApp, instance_id: str) -> str:
    instance = await app.storage.get_instance(instance_id)
    assert instance is not None
    return str(instance["status"])


async def wait_status(app: EddaApp, instance_id: str, status: str) -> None:
    for _ in range(100):
        if await status_of(app, instance_id) == status:
            return
        await app._resume_running_workflows()
        await asyncio.sleep(0.02)
    raise AssertionError(f"{instance_id} is {await status_of(app, instance_id)}, not {status}")


async def test_event_data_is_stored_by_its_datacontenttype_in_either_mode(app):
    b64 = base64.b64encode
    accepted = [
        await post_binary(app, "b.octets", "application/octet-stream", b"\xff\x00"),
        await post_binary(app, "b.text", "text/plain", b"42"),
        await post_binary(app, "b.text.latin1", "text/plain; charset=iso-8859-1", b"caf\xe9"),
        await post_binary(app, "b.untyped.text", None, b"hello"),
        await post_binary(app, "b.untyped.json", None, b'{"a": 1}'),
        await post_binary(app, "b.vendor.json", "application/vnd.example+json", b'{"a": 1}'),
        await post_binary(app, "b.empty", "application/octet-stream", b""),
        await post_structured(
            app, "s.vendor.json", datacontenttype="application/vnd.example+json", data={"a": 1}
        ),
        await post_structured(
            app, "s.json.string", datacontenttype="application/json", data='{"a": 1}'
        ),
        await post_structured(app, "s.xml", datacontenttype="application/xml", data="<a/>"),
        await post_structured(app, "s.text", datacontenttype="text/plain", data="42"),
        await post_structured(app, "s.base64", data_base64=b64(b"\xff\x00").decode()),
        await post_structured(
            app,
            "s.base64.json",
            datacontenttype="application/json",
            data_base64=b64(b'{"n":3}').decode(),
        ),
        await post_structured(
            app, "s.base64.text", datacontenttype="text/plain", data_base64=b64(b"hi").decode()
        ),
    ]
    assert accepted == [202] * len(accepted)

    want = {
        "b.octets": "bytes ff00",
        "b.text": 'json "42"',
        "b.text.latin1": "bytes 636166e9",
        "b.untyped.text": "bytes 68656c6c6f",
        "b.untyped.json": 'json {"a": 1}',
        "b.vendor.json": 'json {"a": 1}',
        "b.empty": "json null",
        "s.vendor.json": 'json {"a": 1}',
        "s.json.string": 'json "{\\"a\\": 1}"',
        "s.xml": "bytes 3c612f3e",
        "s.text": 'json "42"',
        "s.base64": "bytes ff00",
        "s.base64.json": 'json {"n": 3}',
        "s.base64.text": 'json "hi"',
    }
    assert {channel: await stored(app, channel) for channel in want} == want


async def test_data_that_is_not_what_its_datacontenttype_says_is_refused(app):
    answers = [
        await post_structured(app, "r.text.number", datacontenttype="text/plain", data=42),
        await post_binary(app, "r.not.json", "application/json", b"not json"),
        await post_binary(app, "r.nan", "application/json", b"NaN"),
        await post_structured(app, "r.bad.base64", data_base64="*not base64*"),
    ]
    assert answers == [400] * len(answers)
    async with app.storage.engine.begin() as conn:
        count = (
            await conn.execute(
                text("SELECT COUNT(*) FROM channel_messages WHERE channel LIKE 'r.%'")
            )
        ).scalar()
    assert count == 0


async def test_wait_event_receives_bytes_records_them_in_base64_and_replays_them(app):
    instance_id = await data_wait_thrice.start(event_type="data.blob")
    await wait_status(app, instance_id, "waiting_for_message")

    # Delivered into the wait, then taken from the channel by the instance
    assert await post_binary(app, "data.blob", "application/octet-stream", b"\xff\x00") == 202
    assert await post_binary(app, "data.blob", "application/octet-stream", b"\x01\x02") == 202
    await wait_status(app, instance_id, "waiting_for_message")
    assert await post_binary(app, "data.blob", "text/plain", b"hi") == 202
    await wait_status(app, instance_id, "completed")

    instance = await app.storage.get_instance(instance_id)
    assert instance is not None
    assert instance["output_data"]["result"] == [
        {"bytes": "ff00"},
        {"bytes": "0102"},
        {"value": "hi"},
    ]
    async with app.storage.engine.begin() as conn:
        rows = (
            await conn.execute(
                text(
                    "SELECT event_data FROM workflow_history WHERE instance_id = :i "
                    "AND event_type = 'ChannelMessageReceived' ORDER BY id"
                ),
                {"i": instance_id},
            )
        ).all()
    records = [json.loads(row[0]) for row in rows]
    assert [(r["data_type"], r["data"]) for r in records] == [
        ("binary", "/wA="),
        ("binary", "AQI="),
        ("json", "hi"),
    ]


async def test_publish_stores_bytes_as_a_binary_message(app):
    instance_id = await data_publish_bytes.start()
    await wait_status(app, instance_id, "completed")
    assert await stored(app, "data.out.bytes") == "bytes ff00"
    assert await stored(app, "data.out.bytearray") == "bytes 0102"
    assert await stored(app, "data.out.text") == 'json "hi"'


def test_the_records_of_bytes_that_romancy_and_shikibu_write_replay_as_bytes():
    romancy = {
        "id": 7,
        "channel_name": "c",
        "created_at": "2026-11-28T01:02:03Z",
        "data_type": "binary",
        "data": "/wA=",
        "metadata": None,
    }
    shikibu = {"channel": "c", "message_id": "m", "data": "AQI=", "data_type": "binary"}
    assert _message_data_from_history(romancy) == b"\xff\x00"
    assert _message_data_from_history(shikibu) == b"\x01\x02"
