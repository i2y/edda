"""
Outbox Relayer - Background publisher for transactional outbox pattern.

This module implements a background task that polls the database for pending
outbox events and publishes them to a Message Broker as CloudEvents.
"""

import asyncio
import contextlib
import json
import logging
import random
from collections.abc import Coroutine
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING, Any, TypeVar

import httpx2

from edda.media_types import structured_cloudevent_data

if TYPE_CHECKING:
    from edda.storage.protocol import StorageProtocol

logger = logging.getLogger(__name__)

OUTBOX_RELEASE_TIMEOUT_SECONDS = 10.0


T = TypeVar("T")


def _consume_task_exception(task: asyncio.Task[Any]) -> None:
    if not task.cancelled():
        task.exception()


async def _complete_shielded_write(
    write: Coroutine[Any, Any, T] | asyncio.Task[T],
    timeout: float = OUTBOX_RELEASE_TIMEOUT_SECONDS,
) -> T:
    """Finish a shielded operation even if the awaiting task is cancelled.

    Once cancellation is received, every exit raises CancelledError so the
    shutdown request cannot be replaced by a timeout or an operation error.
    """
    write_task = write if isinstance(write, asyncio.Task) else asyncio.create_task(write)
    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout
    current_task = asyncio.current_task()
    interrupted = current_task is not None and current_task.cancelling() > 0
    timed_out = False

    while not write_task.done():
        remaining = deadline - loop.time()
        if remaining <= 0:
            timed_out = True
            break

        try:
            done, _ = await asyncio.wait({write_task}, timeout=remaining)
        except asyncio.CancelledError:
            interrupted = True
            continue

        if not done:
            timed_out = True
            break

    if timed_out:
        write_task.cancel()
        write_task.add_done_callback(_consume_task_exception)
        if interrupted:
            raise asyncio.CancelledError
        raise TimeoutError("timed out waiting for shielded outbox operation")

    if interrupted:
        if not write_task.cancelled():
            write_task.exception()
        raise asyncio.CancelledError
    return write_task.result()


def _created_at_utc(value: Any) -> datetime:
    """A database created_at as an aware UTC datetime.

    A string is parsed first; a naive datetime is UTC, as every database
    session writes UTC wall clocks.
    """
    if isinstance(value, str):
        value = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if not isinstance(value, datetime):
        raise TypeError(f"outbox created_at is not a datetime: {value!r}")
    if value.tzinfo is None:
        return value.replace(tzinfo=UTC)
    return value.astimezone(UTC)


def _rfc3339_utc(value: Any) -> str:
    """A database timestamp as RFC 3339 in UTC."""
    return _created_at_utc(value).isoformat().replace("+00:00", "Z")


class OutboxRelayer:
    """
    Background relayer for publishing outbox events.

    The relayer polls the database for pending events and publishes them
    to a Message Broker. It implements exponential backoff for retries
    and graceful shutdown.

    Example:
        >>> storage = SQLiteStorage("saga.db")
        >>> relayer = OutboxRelayer(
        ...     storage=storage,
        ...     broker_url="http://broker-ingress.svc.cluster.local/default/default",
        ...     poll_interval=1.0,
        ...     max_retries=3
        ... )
        >>> await relayer.start()
    """

    def __init__(
        self,
        storage: "StorageProtocol",
        broker_url: str,
        poll_interval: float = 1.0,
        max_retries: int = 3,
        batch_size: int = 10,
        max_age_hours: float | None = None,
        wake_event: asyncio.Event | None = None,
    ):
        """
        Initialize the Outbox Relayer.

        Args:
            storage: Storage backend for outbox events
            broker_url: Message Broker URL for publishing events
            poll_interval: Polling interval in seconds (default: 1.0)
            max_retries: Maximum retry attempts (default: 3)
            batch_size: Number of events to process per batch (default: 10)
            max_age_hours: Maximum event age in hours before expiration (default: None, disabled)
                          Events older than this are marked as 'expired' and won't be retried.
            wake_event: Optional asyncio.Event to wake the relayer immediately when new
                       events are added. Used with PostgreSQL LISTEN/NOTIFY integration.
        """
        self.storage = storage
        self.broker_url = broker_url
        self.poll_interval = poll_interval
        self.max_retries = max_retries
        self.batch_size = batch_size
        self.max_age_hours = max_age_hours
        self._wake_event = wake_event

        self._task: asyncio.Task[Any] | None = None
        self._running = False
        self._http_client: httpx2.AsyncClient | None = None

    async def start(self) -> None:
        """
        Start the background relayer task.

        This creates an HTTP client and starts the polling loop in a background task.
        """
        if self._running:
            logger.warning("Outbox relayer is already running")
            return

        self._running = True
        self._http_client = httpx2.AsyncClient(timeout=30.0)

        # Start background task
        self._task = asyncio.create_task(self._poll_loop())
        logger.info(
            f"Outbox relayer started (broker={self.broker_url}, "
            f"poll_interval={self.poll_interval}s)"
        )

    async def stop(self) -> None:
        """
        Stop the background relayer task gracefully.

        This cancels the polling loop and closes the HTTP client.
        """
        if not self._running:
            return

        self._running = False

        # Cancel background task
        if self._task:
            self._task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self._task

        # Close HTTP client
        if self._http_client:
            await self._http_client.aclose()

        logger.info("Outbox relayer stopped")

    async def _poll_loop(self) -> None:
        """
        Main polling loop with adaptive backoff.

        Continuously polls the database for pending events and publishes them.
        When wake_event is provided (PostgreSQL NOTIFY integration), wakes up
        immediately on notification, otherwise uses poll_interval as fallback.

        Adaptive backoff behavior:
        - When no events are found, exponentially backs off up to 30 seconds
        - When events are processed, resets to base poll_interval
        - When woken by NOTIFY, resets backoff
        """
        consecutive_empty = 0

        while self._running:
            try:
                count = await self._poll_and_publish()
                if count == 0:
                    consecutive_empty += 1
                else:
                    consecutive_empty = 0
            except Exception as e:
                logger.error(f"Error in outbox relayer poll loop: {e}")
                consecutive_empty = 0  # Reset on error

            # Adaptive backoff calculation
            if consecutive_empty > 0:
                # Exponential backoff: 2s, 4s, 8s, 16s, max 30s (with poll_interval=1)
                backoff = min(self.poll_interval * (2 ** min(consecutive_empty, 4)), 30.0)
            else:
                backoff = self.poll_interval
            jitter = random.uniform(0, backoff * 0.3)

            # Wait before next poll (with optional NOTIFY wake)
            if self._wake_event is not None:
                try:
                    await asyncio.wait_for(
                        self._wake_event.wait(),
                        timeout=backoff + jitter,
                    )
                    # Clear the event for next notification
                    self._wake_event.clear()
                    consecutive_empty = 0  # Reset on NOTIFY wake
                    logger.debug("Outbox relayer woken by NOTIFY")
                except TimeoutError:
                    # Fallback polling timeout reached
                    pass
            else:
                await asyncio.sleep(backoff + jitter)

    async def _poll_and_publish(self) -> int:
        """
        Poll for pending events and publish them.

        Fetches a batch of pending events from the database and attempts
        to publish each one to the Message Broker.

        Returns:
            Number of events processed
        """
        # Get pending events
        was_running = self._running
        claim_task = asyncio.create_task(
            self.storage.get_pending_outbox_events(limit=self.batch_size)
        )
        try:
            events = await _complete_shielded_write(
                claim_task,
                timeout=OUTBOX_RELEASE_TIMEOUT_SECONDS,
            )
        except asyncio.CancelledError:
            if claim_task.done() and not claim_task.cancelled():
                try:
                    claimed_events = claim_task.result()
                except Exception as e:
                    logger.error(
                        f"Outbox event claim failed during shutdown: {e}",
                        exc_info=True,
                    )
                else:
                    await self._release_unsent_events(claimed_events, 0)
            else:
                logger.error("Timed out waiting for the outbox event claim during shutdown")
            raise

        if not events:
            return 0

        logger.debug(f"Processing {len(events)} pending outbox events")

        # Publish each event
        processed_count = 0
        try:
            for event in events:
                if was_running and not self._running:
                    break
                try:
                    await self._publish_event(event)
                except Exception as e:
                    logger.error(
                        f"Failed to publish event {event['event_id']}: {e}",
                        exc_info=True,
                    )
                processed_count += 1
        except asyncio.CancelledError:
            await self._release_unsent_events(events, processed_count)
            raise

        if was_running and not self._running and processed_count < len(events):
            await self._release_unsent_events(events, processed_count)

        return len(events)

    async def _release_unsent_events(
        self, events: list[dict[str, Any]], processed_count: int
    ) -> None:
        event_ids = [event["event_id"] for event in events[processed_count:]]
        if not event_ids:
            return

        try:
            await _complete_shielded_write(
                self.storage.release_outbox_events(event_ids),
                timeout=OUTBOX_RELEASE_TIMEOUT_SECONDS,
            )
        except Exception as e:
            logger.error(f"Failed to release unsent outbox events: {e}", exc_info=True)

    async def _publish_event(self, event: dict[str, Any]) -> None:
        """
        Publish a single outbox event to the Message Broker.

        Args:
            event: Outbox event record from database

        Raises:
            Exception: If publishing fails after max retries
        """
        event_id = event["event_id"]
        retry_count = event["retry_count"]

        # Check if max age exceeded (optional feature)
        if self.max_age_hours is not None:
            created_at = _created_at_utc(event["created_at"])
            event_age = datetime.now(UTC) - created_at
            max_age = timedelta(hours=self.max_age_hours)

            if event_age > max_age:
                logger.warning(
                    f"Event {event_id} exceeded max age "
                    f"({self.max_age_hours} hours, age={event_age}), "
                    "marking as expired"
                )
                await self.storage.mark_outbox_expired(
                    event_id,
                    f"Exceeded max age ({self.max_age_hours} hours, age={event_age})",
                )
                return

        # Check if max retries exceeded
        if retry_count >= self.max_retries:
            logger.warning(
                f"Event {event_id} exceeded max retries ({self.max_retries}), "
                "marking as permanently failed"
            )
            await self.storage.mark_outbox_permanently_failed(
                event_id, f"Exceeded max retries ({self.max_retries})"
            )
            return

        try:
            # Build the structured CloudEvent directly. A row is binary only
            # when data_type says so; rows written before data_type existed
            # (including romancy's empty value) are JSON.
            cloud_event = {
                "specversion": "1.0",
                "id": event_id,
                "type": event["event_type"],
                "source": event["event_source"],
                "time": _rfc3339_utc(event["created_at"]),
                **structured_cloudevent_data(event["event_data"], event.get("content_type")),
            }
            body = json.dumps(cloud_event).encode("utf-8")

            # Publish to Message Broker
            if self._http_client is None:
                raise RuntimeError("HTTP client not initialized")

            response = await self._http_client.post(
                self.broker_url,
                headers={"Content-Type": "application/cloudevents+json"},
                content=body,
            )

            # Check response
            response.raise_for_status()

            # Mark as published
            try:
                await _complete_shielded_write(
                    self.storage.mark_outbox_published(event_id),
                    timeout=OUTBOX_RELEASE_TIMEOUT_SECONDS,
                )
            except TimeoutError:
                logger.error(
                    f"Timed out marking event {event_id} as published; "
                    "leaving it processing for stale-claim retry",
                    exc_info=True,
                )
                return
            logger.info(f"Successfully published event {event_id}")

        except httpx2.HTTPStatusError as e:
            # HTTP error with status code - distinguish 4xx (client) vs 5xx (server)
            status_code = e.response.status_code
            error_msg = f"HTTP {status_code}: {str(e)}"

            if 400 <= status_code < 500:
                # Client error (4xx) - permanent failure, don't retry
                logger.error(
                    f"Permanent error for event {event_id}: {error_msg}. "
                    "Marking as invalid (won't retry)"
                )
                await self.storage.mark_outbox_invalid(event_id, error_msg)
            else:
                # Server error (5xx) - temporary failure, retry
                logger.warning(
                    f"Server error for event {event_id} "
                    f"(retry {retry_count + 1}/{self.max_retries}): {error_msg}"
                )
                await self.storage.mark_outbox_failed(event_id, error_msg)

        except httpx2.RequestError as e:
            # Network error (connection timeout, DNS failure, etc.) - retry
            error_msg = f"Network error: {str(e)}"
            logger.warning(
                f"Network error for event {event_id} "
                f"(retry {retry_count + 1}/{self.max_retries}): {error_msg}"
            )
            await self.storage.mark_outbox_failed(event_id, error_msg)

        except Exception as e:
            # Unknown error - retry (safety net)
            error_msg = f"{type(e).__name__}: {str(e)}"
            logger.warning(
                f"Unknown error for event {event_id} "
                f"(retry {retry_count + 1}/{self.max_retries}): {error_msg}"
            )
            await self.storage.mark_outbox_failed(event_id, error_msg)
