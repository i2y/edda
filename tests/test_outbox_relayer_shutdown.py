"""Outbox relayer shutdown returns unsent claims to the outbox."""

import asyncio
import uuid
from collections.abc import Callable
from typing import Any, cast

import httpx2
import pytest
from sqlalchemy import text

from edda.outbox.relayer import OutboxRelayer, _complete_shielded_write


def _use_mock_transport(monkeypatch: Any, handler: Callable[[httpx2.Request], Any]) -> None:
    real_async_client = httpx2.AsyncClient

    def client_factory(*args: Any, **kwargs: Any) -> httpx2.AsyncClient:
        return real_async_client(
            *args,
            transport=httpx2.MockTransport(handler),
            **kwargs,
        )

    monkeypatch.setattr(httpx2, "AsyncClient", client_factory)


async def _add_outbox_events(storage: Any, count: int) -> list[str]:
    event_ids = []
    for _ in range(count):
        event_id = str(uuid.uuid4())
        await storage.add_outbox_event(
            event_id=event_id,
            event_type="test.event",
            event_source="test-service",
            event_data={"event_id": event_id},
        )
        event_ids.append(event_id)
    return event_ids


async def _outbox_rows(storage: Any) -> dict[str, dict[str, Any]]:
    async with storage.engine.connect() as conn:
        result = await conn.execute(
            text("SELECT event_id, status, claimed_at, retry_count FROM outbox_events")
        )
    return {row.event_id: dict(row._mapping) for row in result}


async def test_stop_releases_claimed_but_unsent_events(sqlite_storage, monkeypatch):
    event_ids = await _add_outbox_events(sqlite_storage, 3)
    request_started = asyncio.Event()
    broker_response = asyncio.Event()

    async def blocking_handler(request: httpx2.Request) -> httpx2.Response:
        request_started.set()
        await broker_response.wait()
        return httpx2.Response(200)

    _use_mock_transport(monkeypatch, blocking_handler)
    relayer = OutboxRelayer(
        storage=sqlite_storage,
        broker_url="http://broker.test/events",
        poll_interval=0.01,
        batch_size=3,
    )

    try:
        await relayer.start()
        async with asyncio.timeout(2):
            await request_started.wait()

        rows = await _outbox_rows(sqlite_storage)
        assert {row["status"] for row in rows.values()} == {"processing"}

        async with asyncio.timeout(3):
            await relayer.stop()
    finally:
        if relayer._running:
            await relayer.stop()

    rows = await _outbox_rows(sqlite_storage)
    assert set(rows) == set(event_ids)
    assert [row["status"] for row in rows.values()] == ["pending"] * 3
    assert all(row["claimed_at"] is None for row in rows.values())


async def test_cancel_after_successful_send_still_marks_published(sqlite_storage, monkeypatch):
    [event_id] = await _add_outbox_events(sqlite_storage, 1)

    async def ok_handler(request: httpx2.Request) -> httpx2.Response:
        return httpx2.Response(200)

    _use_mock_transport(monkeypatch, ok_handler)

    original_mark_outbox_published = sqlite_storage.mark_outbox_published
    mark_started = asyncio.Event()
    finish_mark = asyncio.Event()

    async def delayed_mark_outbox_published(event_id: str) -> None:
        mark_started.set()
        await finish_mark.wait()
        await original_mark_outbox_published(event_id)

    monkeypatch.setattr(sqlite_storage, "mark_outbox_published", delayed_mark_outbox_published)

    relayer = OutboxRelayer(
        storage=sqlite_storage,
        broker_url="http://broker.test/events",
        poll_interval=0.01,
        batch_size=1,
    )

    try:
        await relayer.start()
        async with asyncio.timeout(2):
            await mark_started.wait()

        assert relayer._task is not None
        stop_task = asyncio.create_task(relayer.stop())
        async with asyncio.timeout(2):
            while relayer._task.cancelling() == 0:
                await asyncio.sleep(0)
            await asyncio.sleep(0)
        finish_mark.set()
        async with asyncio.timeout(3):
            await stop_task
    finally:
        if relayer._running:
            await relayer.stop()

    rows = await _outbox_rows(sqlite_storage)
    assert rows[event_id]["status"] == "published"


async def test_shielded_write_cancel_then_timeout_raises_cancelled():
    never_finish = asyncio.Event()

    async def write_that_never_finishes() -> None:
        await never_finish.wait()

    async def run_shielded_write() -> None:
        await _complete_shielded_write(write_that_never_finishes(), timeout=0.05)

    write_task = asyncio.create_task(run_shielded_write())
    await asyncio.sleep(0)
    write_task.cancel()

    with pytest.raises(asyncio.CancelledError):
        await write_task


async def test_cancel_during_claim_releases_events_returned_by_claim(sqlite_storage, monkeypatch):
    event_ids = await _add_outbox_events(sqlite_storage, 3)
    claim_entered = asyncio.Event()
    finish_claim = asyncio.Event()
    claim_completed = False
    real_get_pending = sqlite_storage.get_pending_outbox_events

    async def delayed_get_pending_outbox_events(limit: int = 10) -> list[dict[str, Any]]:
        nonlocal claim_completed
        claim_entered.set()
        await finish_claim.wait()
        events = await real_get_pending(limit=limit)
        claim_completed = True
        return cast(list[dict[str, Any]], events)

    monkeypatch.setattr(
        sqlite_storage, "get_pending_outbox_events", delayed_get_pending_outbox_events
    )

    relayer = OutboxRelayer(
        storage=sqlite_storage,
        broker_url="http://broker.test/events",
        batch_size=3,
    )
    processing = asyncio.create_task(relayer._poll_and_publish())

    async with asyncio.timeout(2):
        await claim_entered.wait()
    processing.cancel()
    await asyncio.sleep(0)
    finish_claim.set()

    with pytest.raises(asyncio.CancelledError):
        await processing

    rows = await _outbox_rows(sqlite_storage)
    assert claim_completed
    assert set(rows) == set(event_ids)
    assert {row["status"] for row in rows.values()} == {"pending"}
    assert all(row["claimed_at"] is None for row in rows.values())
