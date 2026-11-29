"""The data form of transactional-outbox CloudEvents (SEMANTICS §3d)."""

import asyncio
import base64
import json
import uuid
from datetime import UTC, datetime
from typing import Any
from unittest.mock import AsyncMock, MagicMock, patch

import httpx2
import pytest
from sqlalchemy import text

from edda import EddaApp
from edda.channels import send_event
from edda.context import WorkflowContext
from edda.outbox.relayer import OutboxRelayer
from edda.outbox.transactional import send_event_transactional

CREATED_AT = datetime(2026, 11, 30, 1, 2, 3, 456789)
CREATED_AT_RFC3339 = "2026-11-30T01:02:03.456789Z"


def _ctx(storage: Any, instance_id: str) -> WorkflowContext:
    return WorkflowContext(
        instance_id=instance_id,
        workflow_name="test_workflow",
        storage=storage,
        worker_id="worker-1",
        is_replaying=False,
    )


async def _outbox_row(storage: Any, event_id: str) -> dict[str, Any]:
    async with storage.engine.connect() as conn:
        row = (
            (
                await conn.execute(
                    text(
                        "SELECT data_type, event_data, event_data_binary, content_type "
                        "FROM outbox_events WHERE event_id = :event_id"
                    ),
                    {"event_id": event_id},
                )
            )
            .mappings()
            .one()
        )
    return dict(row)


async def _stamp_created_at(storage: Any, event_id: str) -> None:
    async with storage.engine.begin() as conn:
        await conn.execute(
            text("UPDATE outbox_events SET created_at = :created_at WHERE event_id = :event_id"),
            {"created_at": CREATED_AT, "event_id": event_id},
        )


async def _insert_outbox_row(
    storage: Any,
    *,
    data_type: str,
    event_data: str | None,
    event_data_binary: bytes | None,
    content_type: str,
) -> str:
    event_id = str(uuid.uuid4())
    async with storage.engine.begin() as conn:
        await conn.execute(
            text(
                "INSERT INTO outbox_events ("
                "event_id, event_type, event_source, data_type, event_data, "
                "event_data_binary, content_type, created_at, status"
                ") VALUES ("
                ":event_id, 'test.event', 'test-service', :data_type, :event_data, "
                ":event_data_binary, :content_type, :created_at, 'pending'"
                ")"
            ),
            {
                "event_id": event_id,
                "data_type": data_type,
                "event_data": event_data,
                "event_data_binary": event_data_binary,
                "content_type": content_type,
                "created_at": CREATED_AT,
            },
        )
    return event_id


async def _capture_relayer_request(storage: Any) -> tuple[dict[str, Any], dict[str, str], bytes]:
    relayer = OutboxRelayer(storage=storage, broker_url="http://broker.test")
    response = MagicMock()
    response.raise_for_status = MagicMock()
    with patch.object(relayer, "_http_client", create=True) as mock_client:
        mock_client.post = AsyncMock(return_value=response)
        await relayer._poll_and_publish()

    mock_client.post.assert_called_once()
    call = mock_client.post.call_args
    headers = dict(call.kwargs["headers"])
    content = call.kwargs["content"]
    assert isinstance(content, bytes)
    return json.loads(content), headers, content


@pytest.mark.parametrize("payload_type", [bytes, bytearray, memoryview])
async def test_send_event_transactional_bytes_store_binary_rows(
    sqlite_storage, create_test_instance, payload_type
):
    instance_id = await create_test_instance(
        instance_id=f"outbox-bytes-{payload_type.__name__}",
        workflow_name="test_workflow",
        input_data={},
    )
    payload = payload_type(b"\xff\x00abc")

    event_id = await send_event_transactional(
        _ctx(sqlite_storage, instance_id),
        event_type="test.binary",
        event_source="test-service",
        event_data=payload,
    )

    row = await _outbox_row(sqlite_storage, event_id)
    assert row["data_type"] == "binary"
    assert bytes(row["event_data_binary"]) == b"\xff\x00abc"
    assert row["event_data"] is None
    assert row["content_type"] == "application/octet-stream"

    [pending] = await sqlite_storage.get_pending_outbox_events(limit=10)
    assert pending["data_type"] == "binary"
    assert bytes(pending["event_data"]) == b"\xff\x00abc"


@pytest.mark.parametrize("payload", [[1, 2, {"n": 3}], "plain text"])
async def test_send_event_transactional_json_values_store_json_rows(
    sqlite_storage, create_test_instance, payload
):
    instance_id = await create_test_instance(
        instance_id=f"outbox-json-{type(payload).__name__}",
        workflow_name="test_workflow",
        input_data={},
    )

    event_id = await send_event_transactional(
        _ctx(sqlite_storage, instance_id),
        event_type="test.json",
        event_source="test-service",
        event_data=payload,
    )

    row = await _outbox_row(sqlite_storage, event_id)
    assert row["data_type"] == "json"
    assert json.loads(row["event_data"]) == payload
    assert row["event_data_binary"] is None
    assert row["content_type"] == "application/json"

    [pending] = await sqlite_storage.get_pending_outbox_events(limit=10)
    assert pending["data_type"] == "json"
    assert pending["event_data"] == payload


async def test_send_event_transactional_explicit_content_type_is_stored(
    sqlite_storage, create_test_instance
):
    instance_id = await create_test_instance(
        instance_id="outbox-explicit-content-type",
        workflow_name="test_workflow",
        input_data={},
    )

    event_id = await send_event_transactional(
        _ctx(sqlite_storage, instance_id),
        event_type="test.typed",
        event_source="test-service",
        event_data=["a", "text payload"],
        content_type="text/plain",
    )

    row = await _outbox_row(sqlite_storage, event_id)
    assert row["content_type"] == "text/plain"
    assert row["data_type"] == "json"
    [pending] = await sqlite_storage.get_pending_outbox_events(limit=10)
    assert pending["data_type"] == "json"


async def test_relayer_binary_row_uses_data_base64_and_row_metadata(sqlite_storage):
    payload = b"\xff\x00abc"
    event_id = str(uuid.uuid4())
    await sqlite_storage.add_outbox_event(
        event_id=event_id,
        event_type="test.event",
        event_source="test-service",
        event_data=payload,
        content_type="application/x-protobuf",
    )
    await _stamp_created_at(sqlite_storage, event_id)

    body, headers, _ = await _capture_relayer_request(sqlite_storage)

    assert headers == {"Content-Type": "application/cloudevents+json"}
    assert body["specversion"] == "1.0"
    assert body["id"] == event_id
    assert body["type"] == "test.event"
    assert body["source"] == "test-service"
    assert body["time"] == CREATED_AT_RFC3339
    assert body["datacontenttype"] == "application/x-protobuf"
    assert body["data_base64"] == base64.b64encode(payload).decode("ascii")
    assert "data" not in body


@pytest.mark.parametrize(
    ("payload", "content_type", "expected_data"),
    [
        ({"n": 3}, "application/json", {"n": 3}),
        ("plain text", "text/plain", "plain text"),
        ({"n": 3}, "text/plain", json.dumps({"n": 3})),
    ],
)
async def test_relayer_json_row_data_follows_content_type(
    sqlite_storage, payload, content_type, expected_data
):
    event_id = str(uuid.uuid4())
    await sqlite_storage.add_outbox_event(
        event_id=event_id,
        event_type="test.event",
        event_source="test-service",
        event_data=payload,
        content_type=content_type,
    )
    await _stamp_created_at(sqlite_storage, event_id)

    body, headers, _ = await _capture_relayer_request(sqlite_storage)

    assert headers == {"Content-Type": "application/cloudevents+json"}
    assert body["time"] == CREATED_AT_RFC3339
    assert body["datacontenttype"] == content_type
    assert body["data"] == expected_data
    assert "data_base64" not in body


async def test_relayer_reads_an_empty_data_type_row_as_json(sqlite_storage):
    event_id = await _insert_outbox_row(
        sqlite_storage,
        data_type="",
        event_data=json.dumps({"legacy": True}),
        event_data_binary=None,
        content_type="application/json",
    )

    body, _, _ = await _capture_relayer_request(sqlite_storage)

    assert body["id"] == event_id
    assert body["data"] == {"legacy": True}
    assert body["datacontenttype"] == "application/json"
    assert body["time"] == CREATED_AT_RFC3339


async def test_relayer_defaults_an_empty_content_type_by_row_kind(sqlite_storage):
    event_id = await _insert_outbox_row(
        sqlite_storage,
        data_type="binary",
        event_data=None,
        event_data_binary=b"abc",
        content_type="",
    )

    body, _, _ = await _capture_relayer_request(sqlite_storage)

    assert body["id"] == event_id
    assert body["datacontenttype"] == "application/octet-stream"
    assert body["data_base64"] == base64.b64encode(b"abc").decode("ascii")


async def test_send_event_bytes_use_data_base64(monkeypatch):
    requests = []

    class FakeResponse:
        def raise_for_status(self) -> None:
            return None

    class FakeAsyncClient:
        async def __aenter__(self) -> "FakeAsyncClient":
            return self

        async def __aexit__(self, *args: Any) -> None:
            return None

        async def post(self, url: str, **kwargs: Any) -> FakeResponse:
            requests.append((url, kwargs))
            return FakeResponse()

    monkeypatch.setattr(httpx2, "AsyncClient", FakeAsyncClient)

    await send_event("test.bytes", "test-service", b"\xff\x00abc", broker_url="http://broker.test")

    _, kwargs = requests[0]
    body = json.loads(kwargs["content"])
    assert body["datacontenttype"] == "application/octet-stream"
    assert body["data_base64"] == base64.b64encode(b"\xff\x00abc").decode("ascii")
    assert "data" not in body
    assert kwargs["headers"] == {"Content-Type": "application/cloudevents+json"}


async def test_send_event_list_sends_the_list_as_data(monkeypatch):
    requests = []

    class FakeResponse:
        def raise_for_status(self) -> None:
            return None

    class FakeAsyncClient:
        async def __aenter__(self) -> "FakeAsyncClient":
            return self

        async def __aexit__(self, *args: Any) -> None:
            return None

        async def post(self, url: str, **kwargs: Any) -> FakeResponse:
            requests.append((url, kwargs))
            return FakeResponse()

    monkeypatch.setattr(httpx2, "AsyncClient", FakeAsyncClient)

    payload = [1, 2, {"n": 3}]
    await send_event("test.list", "test-service", payload, broker_url="http://broker.test")

    _, kwargs = requests[0]
    body = json.loads(kwargs["content"])
    assert body["datacontenttype"] == "application/json"
    assert body["data"] == payload
    assert "_data" not in body["data"]


@pytest.fixture
async def app(tmp_path):
    app = EddaApp(service_name="outbox-roundtrip", db_url=f"sqlite:///{tmp_path / 'events.db'}")
    await app.initialize()
    yield app
    if app._initialized:
        await app.shutdown()


async def _post_structured_body(app: EddaApp, body: bytes) -> None:
    response: dict[str, Any] = {}

    async def receive() -> dict[str, Any]:
        return {"type": "http.request", "body": body, "more_body": False}

    async def send(message: dict[str, Any]) -> None:
        if message["type"] == "http.response.start":
            response["status"] = message["status"]

    scope = {
        "type": "http",
        "method": "POST",
        "path": "/",
        "query_string": b"",
        "headers": [(b"content-type", b"application/cloudevents+json")],
    }
    await app(scope, receive, send)
    assert response["status"] == 202
    await asyncio.gather(*list(app._event_tasks))


async def _stored_channel_row(app: EddaApp, channel: str) -> dict[str, Any]:
    async with app.storage.engine.connect() as conn:
        row = (
            (
                await conn.execute(
                    text(
                        "SELECT data_type, data, data_binary, metadata "
                        "FROM channel_messages WHERE channel = :channel"
                    ),
                    {"channel": channel},
                )
            )
            .mappings()
            .one()
        )
    return dict(row)


async def _roundtrip_row(app: EddaApp, payload: Any, content_type: str, channel: str) -> None:
    event_id = str(uuid.uuid4())
    await app.storage.add_outbox_event(
        event_id=event_id,
        event_type=channel,
        event_source="test-service",
        event_data=payload,
        content_type=content_type,
    )
    await _stamp_created_at(app.storage, event_id)
    body, _, raw_body = await _capture_relayer_request(app.storage)
    assert body["time"] == CREATED_AT_RFC3339
    assert body["datacontenttype"] == content_type

    await _post_structured_body(app, raw_body)

    row = await _stored_channel_row(app, channel)
    metadata = json.loads(row["metadata"])
    assert metadata["ce_time"] == CREATED_AT_RFC3339
    assert metadata["ce_datacontenttype"] == content_type
    if isinstance(payload, bytes):
        assert row["data_type"] == "binary"
        assert bytes(row["data_binary"]) == payload
    else:
        assert row["data_type"] == "json"
        assert json.loads(row["data"]) == payload


async def test_relayer_to_ingress_roundtrip_bytes(app):
    await _roundtrip_row(app, b"\xff\x00abc", "application/octet-stream", "roundtrip.bytes")


async def test_relayer_to_ingress_roundtrip_json_value(app):
    await _roundtrip_row(app, [1, 2, {"n": 3}], "application/json", "roundtrip.json")


async def test_relayer_to_ingress_roundtrip_text_string(app):
    await _roundtrip_row(app, "plain text", "text/plain", "roundtrip.text")


async def test_outbox_rows_keep_their_data_on_every_backend(db_storage):
    blob = b"\xff\x00abc"
    binary_id, json_id = str(uuid.uuid4()), str(uuid.uuid4())
    await db_storage.add_outbox_event(
        event_id=binary_id, event_type="t", event_source="s", event_data=blob
    )
    await db_storage.add_outbox_event(
        event_id=json_id, event_type="t", event_source="s", event_data=[1, 2]
    )

    events = {e["event_id"]: e for e in await db_storage.get_pending_outbox_events(limit=10)}

    assert events[binary_id]["data_type"] == "binary"
    assert events[binary_id]["event_data"] == blob
    assert events[binary_id]["content_type"] == "application/octet-stream"
    assert events[json_id]["data_type"] == "json"
    assert events[json_id]["event_data"] == [1, 2]
    assert events[json_id]["content_type"] == "application/json"


async def test_relayer_time_is_the_rows_created_at_on_every_backend(db_storage):
    await db_storage.add_outbox_event(
        event_id=str(uuid.uuid4()), event_type="t", event_source="s", event_data=b"abc"
    )

    body, _, _ = await _capture_relayer_request(db_storage)

    assert body["time"].endswith("Z")
    sent = datetime.fromisoformat(body["time"].replace("Z", "+00:00"))
    assert abs((datetime.now(UTC) - sent).total_seconds()) < 60
    assert body["data_base64"] == base64.b64encode(b"abc").decode("ascii")
