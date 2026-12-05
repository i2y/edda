"""
Main application module for Edda framework.

This module provides the EddaApp class, which is an ASGI/WSGI compatible
application for handling CloudEvents and executing workflows.
"""

import asyncio
import base64
import binascii
import functools
import json
import logging
import math
import os
import random
import time
from collections.abc import Awaitable, Callable, Coroutine
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any, Literal

from cloudevents.exceptions import GenericException as CloudEventsException
from cloudevents.exceptions import MissingRequiredFields
from cloudevents.http import from_http
from cloudevents.sdk.converters import is_binary
from sqlalchemy.engine import make_url
from sqlalchemy.ext.asyncio import create_async_engine

from edda import workflow
from edda.exceptions import AppNotRunningError, ChannelPermissionError
from edda.hooks import WorkflowHooks
from edda.locking import (
    acquire_lock_or_release,
    auto_resume_stale_workflows_periodically,
    generate_worker_id,
    new_lock_identity,
    raise_if_cancel_requested,
)
from edda.media_types import is_json_media_type, media_type
from edda.outbox.relayer import OutboxRelayer
from edda.replay import ReplayEngine
from edda.retry import RetryPolicy
from edda.storage.sqlalchemy_storage import SQLAlchemyStorage

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class _StoredEvent:
    """The channel message of an accepted CloudEvent, for its delivery."""

    channel: str
    message_id: str
    data: Any
    metadata: dict[str, Any]
    target_instance_id: str | None


class _WorkflowEventHandler:
    """
    The CloudEvent handler of a workflow registered with
    ``@workflow(event_handler=True)``.

    It starts the workflow with the event data as keyword arguments, or without
    arguments when the data is not a dict. The traceparent and tracestate
    extension attributes (W3C Trace Context), if present, are added to the
    arguments as ``_trace_context``.
    """

    def __init__(self, wf: Any) -> None:
        self.workflow = wf

    def _inputs(self, event: Any) -> dict[str, Any]:
        data = event.get_data()
        trace_context: dict[str, str] = {}
        attrs = event.get_attributes()
        if "traceparent" in attrs:
            trace_context["traceparent"] = str(attrs["traceparent"])
        if "tracestate" in attrs:
            trace_context["tracestate"] = str(attrs["tracestate"])
        if not isinstance(data, dict):
            # Not a dict: no arguments (trace context cannot be injected)
            return {}
        if trace_context:
            return {**data, "_trace_context": trace_context}
        return data

    async def __call__(self, event: Any) -> None:
        """Start the workflow and run its first run."""
        await self.workflow.start(**self._inputs(event))

    async def create(self, event: Any) -> tuple[str, Callable[[], Awaitable[str]]]:
        """Create the workflow's instance; returns its ID and its first run."""
        created: tuple[str, Callable[[], Awaitable[str]]] = await self.workflow._create(
            **self._inputs(event)
        )
        return created


# The attributes that every CloudEvent has (SEMANTICS §3c).
_REQUIRED_CLOUDEVENT_ATTRIBUTES = ("specversion", "id", "source", "type")

# The context attributes that the CloudEvents spec defines, which a stored
# event keeps under ce_{name} (SEMANTICS §3c); the others are its extensions.
_CLOUDEVENT_CONTEXT_ATTRIBUTES = (
    *_REQUIRED_CLOUDEVENT_ATTRIBUTES,
    "time",
    "datacontenttype",
    "dataschema",
    "subject",
)


def _is_binary_mode(lowered: dict[str, str]) -> bool:
    """Whether a request (its headers, lowercased) is in binary mode: it has
    a ce-specversion header and no CloudEvents Content-Type."""
    structured = lowered.get("content-type", "").startswith("application/cloudevents")
    return bool(is_binary(lowered)) or ("ce-specversion" in lowered and not structured)


def _sent_cloudevent_attributes(headers: dict[str, str], body: bytes) -> dict[str, Any] | None:
    """The attributes of an incoming event as the request carries them, or
    None for a request that holds no event (from_http refuses it).

    A request with a ce-specversion header (and no CloudEvents Content-Type)
    is in binary mode, its attributes in ce-* headers; any other request is
    in structured mode, the body is the event.
    """
    lowered = {name.lower(): value for name, value in headers.items()}
    if _is_binary_mode(lowered):
        return {name[3:]: value for name, value in lowered.items() if name.startswith("ce-")}
    try:
        event = json.loads(body) if body else None
    except ValueError:
        return None
    return event if isinstance(event, dict) else None


def _refuse_constant(name: str) -> Any:
    raise ValueError(f"{name} is not JSON")


def _json_value(data: bytes) -> Any:
    """The JSON value of data. Raises ValueError for data that is not JSON
    (NaN and Infinity are not)."""
    return json.loads(data.decode("utf-8"), parse_constant=_refuse_constant)


def _event_data_from_bytes(data: bytes, media_type: str | None, json_if_it_parses: bool) -> Any:
    """An event's data as its channel message stores it (SEMANTICS §3c), by
    its datacontenttype: the JSON value of a JSON type (data that is not
    JSON is refused), the text of a text/* type if it is UTF-8, and the
    bytes of any other type. Untyped data is bytes, or its JSON value if it
    is JSON and json_if_it_parses. Empty data is no data.

    Raises:
        ValueError: If a JSON type's data is not JSON
    """
    if not data:
        return None
    if media_type is None:
        if json_if_it_parses:
            try:
                return _json_value(data)
            except ValueError:
                return data
        return data
    if is_json_media_type(media_type):
        try:
            return _json_value(data)
        except ValueError:
            raise ValueError(
                f"The data is not JSON, but its datacontenttype is {media_type}"
            ) from None
    if media_type.startswith("text/"):
        try:
            return data.decode("utf-8")
        except UnicodeDecodeError:
            return data
    return data


def _incoming_event_data(headers: dict[str, str], body: bytes, sent: dict[str, Any]) -> Any:
    """The data of an incoming event as its channel message stores it
    (SEMANTICS §3c), read by its datacontenttype the same way in both
    content modes. In binary mode the data is the body, and the
    Content-Type its type; in structured mode the data member, or the bytes
    of data_base64. The data member of a type that is not JSON is the text
    of the data.

    The CloudEvents SDK reads data otherwise: a binary-mode body as JSON
    whatever its type, and a structured data member as it is.

    Raises:
        ValueError: If the data is not what its datacontenttype says
    """
    lowered = {name.lower(): value for name, value in headers.items()}
    if _is_binary_mode(lowered):
        return _event_data_from_bytes(
            body, media_type(lowered.get("content-type")), json_if_it_parses=True
        )
    media = media_type(sent.get("datacontenttype"))
    if "data_base64" in sent:
        encoded = sent["data_base64"]
        if not isinstance(encoded, str):
            raise ValueError("data_base64 must be a string")
        try:
            decoded = base64.b64decode(encoded, validate=True)
        except binascii.Error:
            raise ValueError("data_base64 is not base64") from None
        return _event_data_from_bytes(decoded, media, json_if_it_parses=False)
    data = sent.get("data")
    if "data" in sent and media is not None and not is_json_media_type(media):
        if not isinstance(data, str):
            raise ValueError(f"The data of an event of datacontenttype {media} must be a string")
        return _event_data_from_bytes(data.encode("utf-8"), media, json_if_it_parses=False)
    return data


def _workflow_resumption_backoff(
    base: float, ceiling: float | None, consecutive_empty: int
) -> float:
    """The idle resumption-poll wait before jitter: the base interval doubled
    once per consecutive empty poll, up to the ceiling. A ceiling of None or
    <= 0 means min(32 * base, 60); a ceiling below the base means the base."""
    if consecutive_empty <= 0:
        return base
    effective_ceiling: float = (
        ceiling if ceiling is not None and ceiling > 0 else min(base * 32.0, 60.0)
    )
    effective_ceiling = max(base, effective_ceiling)
    # The exponent is capped only so a long idle stretch cannot overflow a float.
    unbounded = base * 2.0 ** min(consecutive_empty, 62)
    return min(unbounded, effective_ceiling)


def _require_cloudevent_attributes(attributes: dict[str, Any] | None) -> None:
    """Refuse an incoming event that lacks a required attribute or leaves it
    empty (SEMANTICS §3c). from_http would fill in a missing id itself, and a
    retried event would then look like a new one.

    Raises:
        MissingRequiredFields: If the event lacks a required attribute
    """
    if attributes is None:
        return
    missing = [name for name in _REQUIRED_CLOUDEVENT_ATTRIBUTES if not attributes.get(name)]
    if missing:
        raise MissingRequiredFields(f"Missing required attributes: {', '.join(missing)}")


class EddaApp:
    """
    ASGI/WSGI compatible workflow application with distributed execution support.

    This is the main entry point for the Edda framework. It handles:
    - CloudEvents HTTP endpoint
    - Event routing and workflow triggering
    - Distributed locking and coordination
    - Storage management
    """

    def __init__(
        self,
        service_name: str,
        db_url: str,
        outbox_enabled: bool = False,
        broker_url: str | None = None,
        hooks: WorkflowHooks | None = None,
        default_retry_policy: "RetryPolicy | None" = None,
        message_retention_days: int = 7,
        # Connection pool settings (ignored for SQLite)
        pool_size: int = 5,
        max_overflow: int = 10,
        pool_timeout: int = 30,
        pool_recycle: int = 3600,
        pool_pre_ping: bool = True,
        # PostgreSQL LISTEN/NOTIFY settings
        use_listen_notify: bool | None = None,
        notify_fallback_interval: int = 30,
        # Batch processing settings
        max_workflows_per_batch: int | Literal["auto", "auto:cpu"] = 10,
        # Leader election settings (for coordinating background tasks across workers)
        leader_heartbeat_interval: int = 15,
        leader_lease_duration: int = 45,
        capability_key: bytes | str | None = None,
        max_workflow_resumption_interval: float | None = None,
        shutdown_drain_timeout: float = 0.0,
        exclusive_worker_id: str | None = None,
    ):
        """
        Initialize Edda application.

        Args:
            service_name: Service name for distributed execution (e.g., "order-service")
            db_url: Database URL (e.g., "sqlite:///workflow.db")
            outbox_enabled: Enable transactional outbox pattern
            broker_url: Broker URL for outbox publishing. Required if outbox_enabled=True.
            hooks: Optional WorkflowHooks implementation for observability
            default_retry_policy: Default retry policy for all activities.
                                 If None, uses DEFAULT_RETRY_POLICY (5 attempts, exponential backoff).
                                 Can be overridden per-activity using @activity(retry_policy=...).
            message_retention_days: Number of days to retain channel messages before automatic cleanup.
                                   Defaults to 7 days. Messages older than this will be deleted
                                   by a background task running every hour.
            pool_size: Number of connections to keep open in the pool (default: 5).
                      Ignored for SQLite. For production, consider 20+.
            max_overflow: Maximum number of connections to create above pool_size (default: 10).
                         Ignored for SQLite. For production, consider 40+.
            pool_timeout: Seconds to wait for a connection from the pool (default: 30).
                         Ignored for SQLite.
            pool_recycle: Seconds before a connection is recycled (default: 3600).
                         Helps prevent stale connections. Ignored for SQLite.
            pool_pre_ping: If True, test connections before use (default: True).
                          Helps detect disconnected connections. Ignored for SQLite.
            use_listen_notify: Enable PostgreSQL LISTEN/NOTIFY for instant notifications.
                              None (default) = auto-detect (enabled for PostgreSQL, disabled for others).
                              True = force enable (raises error if not PostgreSQL).
                              False = force disable (use polling only).
            notify_fallback_interval: Polling interval in seconds when NOTIFY is enabled.
                                     Used as backup for missed notifications. Default: 30 seconds.
                                     SQLite/MySQL always use their default polling intervals.
            max_workflows_per_batch: Maximum workflows one resume cycle may run.
                                    Each instance is claimed just before it runs.
                                    - int: Fixed batch size (default: 10)
                                    - "auto": Scale 10-100 based on queue depth
                                    - "auto:cpu": Scale 10-100 based on CPU utilization (requires psutil)
            leader_heartbeat_interval: Interval in seconds for leader heartbeat (default: 15).
                                      Controls how often workers attempt to become/maintain leadership.
            leader_lease_duration: Duration in seconds for leader lease (default: 45).
                                  If leader fails to heartbeat within this time, another worker takes over.
            capability_key: Key that derives capability secrets (HMAC-SHA256 of the
                           capability ID), so no token is written to history. A str is
                           UTF-8 encoded. Falls back to a non-empty DURAX_CAPABILITY_KEY
                           environment variable. Without a key tokens are random and
                           recorded in history. Use the same key on every worker, and
                           keep it while instances that issued capabilities are alive.
            max_workflow_resumption_interval: Ceiling in seconds for the idle
                           workflow-resumption poll's exponential backoff. None (the
                           default) or a value <= 0 keeps the default ceiling,
                           min(32 * base interval, 60). A value below the base
                           interval means the base interval.
            shutdown_drain_timeout: Seconds shutdown waits for runs admitted before
                           it to end at a wait, a completion or the next unanswered
                           step. 0 (the default) cancels them as before.
            exclusive_worker_id: Worker ID guaranteed exclusive to one live process
                           (a Kubernetes pod name, a Fly Machine ID). It must be
                           non-empty and contain no '#'. At startup the process takes
                           back locks left by an earlier process of the same ID.
                           None (the default) generates a process-unique ID.
        """
        self.db_url = db_url
        self.service_name = service_name
        self.outbox_enabled = outbox_enabled
        self.broker_url = broker_url
        if self.outbox_enabled and not self.broker_url:
            raise ValueError("broker_url is required when outbox_enabled=True")
        self.hooks = hooks
        self.default_retry_policy = default_retry_policy
        if capability_key is None:
            capability_key = os.environ.get("DURAX_CAPABILITY_KEY") or None
        self._capability_key = (
            capability_key.encode("utf-8") if isinstance(capability_key, str) else capability_key
        )
        self._message_retention_days = message_retention_days
        self._max_workflow_resumption_interval = max_workflow_resumption_interval

        # Connection pool settings
        self._pool_size = pool_size
        self._max_overflow = max_overflow
        self._pool_timeout = pool_timeout
        self._pool_recycle = pool_recycle
        self._pool_pre_ping = pool_pre_ping

        # PostgreSQL LISTEN/NOTIFY settings
        self._use_listen_notify = use_listen_notify
        self._notify_fallback_interval = notify_fallback_interval
        self._notify_listener: Any = None
        self._notify_enabled = False

        if exclusive_worker_id is not None and (
            not exclusive_worker_id or "#" in exclusive_worker_id
        ):
            raise ValueError("exclusive_worker_id must be non-empty and must not contain '#'")

        self.shutdown_drain_timeout = shutdown_drain_timeout
        self.exclusive_worker_id = exclusive_worker_id

        # A process normally gets a unique worker ID. An exclusive worker ID is
        # the operator's promise that only one live process uses it at a time.
        self.worker_id = (
            exclusive_worker_id
            if exclusive_worker_id is not None
            else generate_worker_id(service_name)
        )
        # Even with an exclusive worker ID the leader lock needs a process-unique
        # epoch: a restarted process must not be indistinguishable from its dead
        # predecessor while the predecessor's lease is still live.
        self._leader_lock_id = new_lock_identity(self.worker_id)

        # Initialize storage
        self.storage = self._create_storage(db_url)

        # Event handlers registry
        self.event_handlers: dict[str, list[Callable[..., Any]]] = {}

        # Replay engine (will be initialized in initialize())
        self.replay_engine: ReplayEngine | None = None

        # Outbox relayer (will be initialized if outbox_enabled)
        self.outbox_relayer: OutboxRelayer | None = None

        # Background tasks
        self._background_tasks: list[asyncio.Task[Any]] = []
        self._initialized = False

        # Background work of accepted CloudEvents: deliveries, on_event
        # handlers and the first runs of the workflows they start. shutdown()
        # waits for it (the set also keeps the tasks referenced until done).
        self._event_tasks: set[asyncio.Task[Any]] = set()
        self._event_shutdown_grace = 30.0
        # Linked children whose cancel waits for their run to release the lock.
        self._linked_cancel_retries: set[str] = set()
        self._shutting_down = False

        # Wake event for notify-triggered background tasks
        self._resume_wake_event: asyncio.Event | None = asyncio.Event()
        self._outbox_wake_event: asyncio.Event | None = None

        # Rate limiting for NOTIFY handlers (to reduce thundering herd)
        self._last_resume_notify_time: float = 0.0
        self._last_outbox_notify_time: float = 0.0
        self._notify_rate_limit: float = 0.1  # 100ms minimum interval

        # Batch processing settings for load balancing
        if isinstance(max_workflows_per_batch, int):
            self._max_workflows_per_batch: int = max_workflows_per_batch
            self._batch_size_strategy: str | None = None
        elif max_workflows_per_batch == "auto":
            self._max_workflows_per_batch = 10  # Initial value
            self._batch_size_strategy = "queue"  # Scale based on queue depth
        elif max_workflows_per_batch == "auto:cpu":
            self._max_workflows_per_batch = 10  # Initial value
            self._batch_size_strategy = "cpu"  # Scale based on CPU utilization
        else:
            raise ValueError(
                f"Invalid max_workflows_per_batch: {max_workflows_per_batch}. "
                "Must be int, 'auto', or 'auto:cpu'."
            )

        # Leader election settings (for coordinating background tasks)
        self._leader_heartbeat_interval = leader_heartbeat_interval
        self._leader_lease_duration = leader_lease_duration
        self._is_leader = False
        self._leader_tasks: list[asyncio.Task[Any]] = []

    def _create_storage(self, db_url: str) -> SQLAlchemyStorage:
        """
        Create storage backend from database URL.

        Supports SQLite, PostgreSQL, and MySQL via SQLAlchemy.

        Args:
            db_url: Database URL in SQLAlchemy format
                Examples:
                - SQLite: "sqlite:///saga.db" or "sqlite+aiosqlite:///saga.db"
                - PostgreSQL: "postgresql+asyncpg://user:pass@localhost/dbname"
                - MySQL: "mysql+aiomysql://user:pass@localhost/dbname"

        Returns:
            SQLAlchemyStorage instance
        """
        # Check if using SQLite (connection pool settings not applicable)
        is_sqlite = db_url.startswith("sqlite")

        # Convert plain sqlite:// URLs to use aiosqlite driver
        if db_url.startswith("sqlite:///"):
            db_url = db_url.replace("sqlite:///", "sqlite+aiosqlite:///", 1)
        elif db_url == "sqlite:///:memory:" or db_url.startswith("sqlite:///:memory:"):
            db_url = "sqlite+aiosqlite:///:memory:"

        # Build engine kwargs
        engine_kwargs: dict[str, Any] = {
            "echo": False,  # Set to True for SQL logging
            "future": True,
        }

        # Add connection pool settings for non-SQLite databases
        if not is_sqlite:
            engine_kwargs.update(
                {
                    "pool_size": self._pool_size,
                    "max_overflow": self._max_overflow,
                    "pool_timeout": self._pool_timeout,
                    "pool_recycle": self._pool_recycle,
                    "pool_pre_ping": self._pool_pre_ping,
                }
            )

        # The storage pins every session to UTC (and MySQL to READ
        # COMMITTED, see _install_session_settings); here SQLAlchemy owns
        # the isolation level, so it also restores it on pooled connections.
        if make_url(db_url).get_backend_name() == "mysql":
            engine_kwargs["isolation_level"] = "READ COMMITTED"

        # Create async engine
        engine = create_async_engine(db_url, **engine_kwargs)

        return SQLAlchemyStorage(engine)

    def _is_postgresql_url(self, db_url: str) -> bool:
        """Check if the database URL is for PostgreSQL."""
        return db_url.startswith("postgresql")

    async def _initialize_notify_listener(self) -> None:
        """Initialize PostgreSQL LISTEN/NOTIFY listener if applicable.

        This sets up the notification system based on configuration:
        - None (auto): Enable for PostgreSQL, disable for others
        - True: Force enable (error if not PostgreSQL)
        - False: Force disable
        """
        is_pg = self._is_postgresql_url(self.db_url)

        # Determine if we should use NOTIFY
        if self._use_listen_notify is None:
            # Auto-detect: enable for PostgreSQL only
            should_use_notify = is_pg
        elif self._use_listen_notify:
            # Force enable: error if not PostgreSQL
            if not is_pg:
                raise ValueError(
                    "use_listen_notify=True requires PostgreSQL database. "
                    f"Current database URL starts with: {self.db_url.split(':')[0]}"
                )
            should_use_notify = True
        else:
            # Force disable
            should_use_notify = False

        if should_use_notify:
            try:
                from edda.storage.pg_notify import PostgresNotifyListener

                # Convert SQLAlchemy URL to asyncpg DSN format
                asyncpg_dsn = self._get_asyncpg_dsn(self.db_url)

                self._notify_listener = PostgresNotifyListener(dsn=asyncpg_dsn)
                await self._notify_listener.start()

                # Set listener on storage for NOTIFY calls
                self.storage.set_notify_listener(self._notify_listener)

                # Initialize wake events for background tasks
                self._resume_wake_event = asyncio.Event()
                self._outbox_wake_event = asyncio.Event()

                # Subscribe to notification channels
                await self._setup_notify_subscriptions()

                self._notify_enabled = True
                logger.info(
                    "PostgreSQL LISTEN/NOTIFY enabled "
                    f"(fallback polling interval: {self._notify_fallback_interval}s)"
                )

            except ImportError:
                logger.warning(
                    "asyncpg not installed, falling back to polling-only mode. "
                    "Install with: pip install edda[postgres-notify]"
                )
                self._notify_enabled = False
            except Exception as e:
                logger.warning(
                    f"Failed to initialize NOTIFY listener: {e}. "
                    "Falling back to polling-only mode."
                )
                self._notify_enabled = False
        else:
            db_type = self.db_url.split(":")[0]
            logger.info(
                f"LISTEN/NOTIFY not available for {db_type}, "
                "using polling-only mode (default intervals)"
            )

    def _get_asyncpg_dsn(self, db_url: str) -> str:
        """Convert SQLAlchemy PostgreSQL URL to asyncpg DSN format.

        SQLAlchemy format: postgresql+asyncpg://user:pass@host/db
        asyncpg format: postgresql://user:pass@host/db
        """
        # Remove +asyncpg driver suffix if present
        if "+asyncpg" in db_url:
            return db_url.replace("+asyncpg", "")
        return db_url

    async def _setup_notify_subscriptions(self) -> None:
        """Set up LISTEN subscriptions for notification channels."""
        if self._notify_listener is None:
            return

        # Subscribe to workflow resumable notifications
        await self._notify_listener.subscribe(
            "workflow_resumable",
            self._on_workflow_resumable_notify,
        )

        # Subscribe to outbox notifications
        await self._notify_listener.subscribe(
            "workflow_outbox_pending",
            self._on_outbox_pending_notify,
        )

        # Subscribe to timer expired notifications
        await self._notify_listener.subscribe(
            "workflow_timer_expired",
            self._on_timer_expired_notify,
        )

        logger.debug("Subscribed to NOTIFY channels")

    async def _on_workflow_resumable_notify(self, _payload: str) -> None:
        """Handle workflow resumable notification with rate limiting."""
        try:
            # Rate limit to reduce thundering herd
            now = time.monotonic()
            if now - self._last_resume_notify_time < self._notify_rate_limit:
                return  # Skip if within rate limit window
            self._last_resume_notify_time = now

            # Wake up the resume polling loop
            if self._resume_wake_event is not None:
                self._resume_wake_event.set()
        except Exception as e:
            logger.warning(f"Error handling workflow resumable notify: {e}")

    async def _on_outbox_pending_notify(self, _payload: str) -> None:
        """Handle outbox pending notification with rate limiting."""
        try:
            # Rate limit to reduce thundering herd
            now = time.monotonic()
            if now - self._last_outbox_notify_time < self._notify_rate_limit:
                return  # Skip if within rate limit window
            self._last_outbox_notify_time = now

            # Wake up the outbox polling loop
            if self._outbox_wake_event is not None:
                self._outbox_wake_event.set()
        except Exception as e:
            logger.warning(f"Error handling outbox pending notify: {e}")

    async def _on_timer_expired_notify(self, _payload: str) -> None:
        """Handle timer expired notification with rate limiting."""
        try:
            # Rate limit (shares with workflow resumable since they use same event)
            now = time.monotonic()
            if now - self._last_resume_notify_time < self._notify_rate_limit:
                return  # Skip if within rate limit window
            self._last_resume_notify_time = now

            # Wake up the resume polling loop (timer expiry leads to workflow resume)
            if self._resume_wake_event is not None:
                self._resume_wake_event.set()
        except Exception as e:
            logger.warning(f"Error handling timer expired notify: {e}")

    async def initialize(self) -> None:
        """
        Initialize the application.

        This should be called before the app starts receiving requests.
        """
        if self._initialized:
            return

        # The server chooses the event loop (uvicorn and tsuno use uvloop).
        # An event loop policy set here could not change the running loop, and
        # the policy API is deprecated since Python 3.14.

        # A shut-down app can be initialized again: its next runs belong to a
        # fresh admission generation, with a fresh stop event on the new engine.
        self._shutting_down = False
        self._is_leader = False
        self._background_tasks = []
        self._leader_tasks = []
        self._resume_wake_event = asyncio.Event()

        # Initialize storage
        await self.storage.initialize()

        # A process with an exclusive worker ID takes back the instance locks
        # its crashed predecessor left, and removes that predecessor's leader
        # lock. This happens before any loop here can start a run.
        if self.exclusive_worker_id is not None:
            try:
                released = await self.storage.release_locks_of_worker(
                    self.worker_id, ["edda_leader"]
                )
            except Exception:
                await self.storage.close()
                raise
            if released > 0:
                logger.info(
                    "Exclusive worker %s released %d instance lock(s) of its earlier process",
                    self.worker_id,
                    released,
                )

        # Initialize LISTEN/NOTIFY if enabled
        await self._initialize_notify_listener()

        # Initialize replay engine
        self.replay_engine = ReplayEngine(
            storage=self.storage,
            service_name=self.service_name,
            worker_id=self.worker_id,
            hooks=self.hooks,
            default_retry_policy=self.default_retry_policy,
            capability_key=self._capability_key,
            after_run=self._after_run,
            wake_resumption=self.wake_resumption,
        )

        # Set global replay engine for workflow decorator
        workflow.set_replay_engine(self.replay_engine)

        # Initialize outbox relayer if enabled
        if self.outbox_enabled:
            assert self.broker_url is not None  # Validated in __init__
            # Use longer poll interval with NOTIFY fallback
            outbox_poll_interval = (
                float(self._notify_fallback_interval) if self._notify_enabled else 1.0
            )
            self.outbox_relayer = OutboxRelayer(
                storage=self.storage,
                broker_url=self.broker_url,
                poll_interval=outbox_poll_interval,
                max_retries=3,
                batch_size=10,
                wake_event=self._outbox_wake_event,
            )
            await self.outbox_relayer.start()

        # Importing the built-in schedules module registers edda.schedule.
        import edda.schedules  # noqa: F401

        # Auto-register all @workflow decorated workflows
        self._auto_register_workflows()

        # Start background tasks
        self._start_background_tasks()

        self._initialized = True

    async def shutdown(self) -> None:
        """
        Shutdown the application and cleanup resources.

        This should be called when the app is shutting down. Incoming events
        are refused from the start (HTTP 503). The background work of the
        events accepted before gets 30 seconds to finish, and what still runs
        then is cancelled: an event that was not delivered stays pending on
        its channel, and an instance whose first run did not finish is resumed
        by a worker's poll.
        """
        self._shutting_down = True
        if self.replay_engine is not None:
            self.replay_engine.begin_shutdown()
            if self.shutdown_drain_timeout > 0:
                drained = await self.replay_engine.wait_for_runs(self.shutdown_drain_timeout)
                if not drained:
                    logger.warning(
                        "Shutdown drain timed out after %.3f second(s); cancelling remaining runs",
                        self.shutdown_drain_timeout,
                    )
        await self._drain_event_tasks()

        # Stop outbox relayer if enabled
        if self.outbox_relayer:
            await self.outbox_relayer.stop()

        # Stop NOTIFY listener if enabled
        if self._notify_listener is not None:
            try:
                await self._notify_listener.stop()
                logger.info("NOTIFY listener stopped")
            except Exception as e:
                logger.warning(f"Error stopping NOTIFY listener: {e}")

        # Cancel background tasks
        for task in self._background_tasks:
            task.cancel()

        # Wait for tasks to complete
        await asyncio.gather(*self._background_tasks, return_exceptions=True)

        # Hand back the leader lock whether or not the election loop currently
        # believes this worker leads: release_system_lock matches the identity
        # this process held it under, so this is a no-op when another worker has
        # already taken over.
        try:
            await self.storage.release_system_lock("edda_leader", self._leader_lock_id)
        except Exception as e:
            logger.warning("Error releasing leader lock during shutdown: %s", e, exc_info=True)

        # Close storage
        await self.storage.close()

        self._initialized = False
        self._shutting_down = False

    def wake_resumption(self) -> None:
        """Wake this worker's workflow-resumption loop, if it is waiting."""
        if self._resume_wake_event is not None:
            self._resume_wake_event.set()

    async def _after_run(self, instance_id: str, downs: list[dict[str, Any]]) -> None:
        """Wake monitor waiters and cancel linked children after an end."""
        from edda.channels import _wake_waiting_subscribers

        for down in downs:
            try:
                await _wake_waiting_subscribers(
                    self.storage,
                    down["channel"],
                    down["message_id"],
                    down["data"],
                    {},
                    target_instance_id=down["watcher_instance_id"],
                    worker_id=self.worker_id,
                    wake=self.wake_resumption,
                )
            except Exception as error:
                logger.warning(
                    "error waking monitor watcher of %s: %s", instance_id, error, exc_info=True
                )
        try:
            links = await self.storage.list_linked_targets(instance_id, 100)
        except Exception as error:
            logger.warning(
                "error listing linked children of %s: %s", instance_id, error, exc_info=True
            )
            return
        await self._cancel_linked_targets(links)

    async def _cancel_linked_targets(self, links: list[dict[str, str]]) -> None:
        if self.replay_engine is None:
            return
        for link in links:
            target = link["target_instance_id"]
            reason = f"parent workflow {link['watcher_instance_id']} ended"
            try:
                locked = await self._cancel_lock_held(target)
                if locked:
                    self._retry_linked_cancel(target, reason)
                    continue
                await self.replay_engine.cancel_workflow(target, reason)
            except Exception as error:
                logger.warning("error cancelling linked child %s: %s", target, error, exc_info=True)

    async def _cancel_lock_held(self, instance_id: str) -> bool:
        instance = await self.storage.get_instance(instance_id)
        return bool(instance is not None and instance.get("locked_by"))

    def _retry_linked_cancel(self, instance_id: str, reason: str) -> None:
        """Cancel a linked child once its run releases the lock (SEMANTICS §7a).

        One retry per child, from 50 ms doubling to 1 s, for 30 seconds. During
        a shutdown drain it is part of the ended parent's after-run work; the
        leader sweep remains the backstop.
        """
        if (
            self._shutting_down and self.shutdown_drain_timeout <= 0
        ) or instance_id in self._linked_cancel_retries:
            return
        self._linked_cancel_retries.add(instance_id)

        async def retry() -> None:
            try:
                delay = 0.05
                deadline = asyncio.get_running_loop().time() + 30.0
                while asyncio.get_running_loop().time() < deadline:
                    await asyncio.sleep(delay)
                    if self._shutting_down and self.shutdown_drain_timeout <= 0:
                        return
                    instance = await self.storage.get_instance(instance_id)
                    if instance is None or instance.get("status") in (
                        "completed",
                        "failed",
                        "cancelled",
                    ):
                        return
                    if not await self._cancel_lock_held(instance_id):
                        if self.replay_engine is not None:
                            await self.replay_engine.cancel_workflow(instance_id, reason)
                        return
                    delay = min(delay * 2, 1.0)
                logger.warning(
                    "linked child %s is still locked; leaving its cancel to the leader sweep",
                    instance_id,
                )
            except Exception as error:
                logger.warning(
                    "error cancelling linked child %s: %s", instance_id, error, exc_info=True
                )
            finally:
                self._linked_cancel_retries.discard(instance_id)

        self._track_event_task(retry())

    async def _drain_event_tasks(self) -> None:
        """Wait for the background work of accepted events, and cancel what
        still runs after the grace period."""
        tasks = {t for t in self._event_tasks if t is not asyncio.current_task()}
        if not tasks:
            return
        _, pending = await asyncio.wait(tasks, timeout=self._event_shutdown_grace)
        if not pending:
            return
        logger.warning("Cancelling %d event tasks still running at shutdown", len(pending))
        for task in pending:
            task.cancel()
        await asyncio.wait(pending, timeout=5.0)

    def _track_event_task(self, work: Coroutine[Any, Any, None]) -> None:
        """Run work of an accepted event in a background task that shutdown()
        waits for."""
        task = asyncio.create_task(work)
        self._event_tasks.add(task)
        task.add_done_callback(self._event_tasks.discard)

    def _start_background_tasks(self) -> None:
        """Start background maintenance tasks.

        Background tasks are divided into two categories:
        1. All-worker tasks: Run on every worker (leader election, workflow resumption)
        2. Leader-only tasks: Run only on the elected leader (timers, timeouts, cleanup)

        This design reduces database polling load significantly in multi-worker deployments.
        """
        # Leader election loop (all workers participate)
        leader_election_task = asyncio.create_task(self._leader_election_loop())
        self._background_tasks.append(leader_election_task)

        # Task to resume workflows after message delivery (all workers - competitive lock)
        message_resume_task = asyncio.create_task(
            self._resume_running_workflows_periodically(interval=1)  # Check every 1 second
        )
        self._background_tasks.append(message_resume_task)

        # Note: Leader-only tasks (timer checks, message timeouts, stale workflow cleanup,
        # old message cleanup) are started dynamically in _leader_election_loop() when
        # this worker becomes the leader.

    async def _leader_election_loop(self) -> None:
        """
        Leader election loop that runs on all workers.

        Uses system lock to elect a single leader among all workers.
        The leader runs maintenance tasks (timer checks, message timeouts, etc.).
        Non-leaders only participate in workflow resumption.

        If a leader task crashes, it will be automatically restarted.
        """
        while True:
            try:
                was_leader = self._is_leader

                # Try to acquire/renew leadership
                self._is_leader = await self.storage.try_acquire_system_lock(
                    lock_name="edda_leader",
                    worker_id=self._leader_lock_id,
                    timeout_seconds=self._leader_lease_duration,
                )

                if self._is_leader and not was_leader:
                    # Became leader - start leader-only tasks
                    logger.info(f"Worker {self.worker_id} became leader")
                    self._leader_tasks = self._create_leader_only_tasks()

                elif not self._is_leader and was_leader:
                    # Lost leadership - cancel leader-only tasks
                    logger.info(f"Worker {self.worker_id} lost leadership")
                    await self._cancel_tasks(self._leader_tasks)
                    self._leader_tasks = []

                elif self._is_leader:
                    # Still leader - check if any leader tasks have crashed and restart
                    await self._monitor_and_restart_leader_tasks()

                # Wait before next heartbeat
                await asyncio.sleep(self._leader_heartbeat_interval)

            except asyncio.CancelledError:
                # Shutdown - cancel leader tasks and exit
                await self._cancel_tasks(self._leader_tasks)
                self._leader_tasks = []
                raise
            except Exception as e:
                logger.error(f"Leader election error: {e}", exc_info=True)
                self._is_leader = False
                await self._cancel_tasks(self._leader_tasks)
                self._leader_tasks = []
                # Wait before retry
                await asyncio.sleep(self._leader_heartbeat_interval)

    def _create_leader_only_tasks(self) -> list[asyncio.Task[Any]]:
        """
        Create tasks that should only run on the leader worker.

        These tasks are responsible for:
        - Timer expiration checks
        - Message subscription timeout checks
        - Stale workflow auto-resume
        - Old message cleanup
        """
        tasks = []

        # Timer expiration check
        tasks.append(
            asyncio.create_task(
                self._check_expired_timers_periodically(interval=10),
                name="leader_timer_check",
            )
        )

        # Message subscription timeout check
        tasks.append(
            asyncio.create_task(
                self._check_expired_message_subscriptions_periodically(interval=10),
                name="leader_message_timeout_check",
            )
        )

        # Stale workflow auto-resume
        tasks.append(
            asyncio.create_task(
                auto_resume_stale_workflows_periodically(
                    self.storage,
                    self.replay_engine,
                    interval=60,
                ),
                name="leader_stale_workflow_resume",
            )
        )

        # Old message cleanup
        tasks.append(
            asyncio.create_task(
                self._cleanup_old_messages_periodically(
                    interval=3600,
                    retention_days=self._message_retention_days,
                ),
                name="leader_message_cleanup",
            )
        )

        return tasks

    async def _cancel_tasks(self, tasks: list[asyncio.Task[Any]]) -> None:
        """Cancel a list of tasks and wait for them to finish."""
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)

    async def _monitor_and_restart_leader_tasks(self) -> None:
        """
        Monitor leader tasks and restart any that have crashed.

        This ensures leader-only tasks keep running even if they encounter errors.
        """
        task_creators = {
            "leader_timer_check": lambda: asyncio.create_task(
                self._check_expired_timers_periodically(interval=10),
                name="leader_timer_check",
            ),
            "leader_message_timeout_check": lambda: asyncio.create_task(
                self._check_expired_message_subscriptions_periodically(interval=10),
                name="leader_message_timeout_check",
            ),
            "leader_stale_workflow_resume": lambda: asyncio.create_task(
                auto_resume_stale_workflows_periodically(
                    self.storage,
                    self.replay_engine,
                    interval=60,
                ),
                name="leader_stale_workflow_resume",
            ),
            "leader_message_cleanup": lambda: asyncio.create_task(
                self._cleanup_old_messages_periodically(
                    interval=3600,
                    retention_days=self._message_retention_days,
                ),
                name="leader_message_cleanup",
            ),
        }

        # Check each task and restart if done (crashed)
        new_tasks = []
        for task in self._leader_tasks:
            if task.done():
                # Task has finished (possibly due to error)
                task_name = task.get_name()
                try:
                    # Check if it raised an exception
                    exc = task.exception()
                    if exc is not None:
                        logger.warning(
                            f"Leader task {task_name} crashed with {type(exc).__name__}: {exc}, "
                            "restarting..."
                        )
                except asyncio.CancelledError:
                    # Task was cancelled, don't restart
                    logger.debug(f"Leader task {task_name} was cancelled")
                    continue

                # Restart the task
                if task_name in task_creators:
                    new_task = task_creators[task_name]()
                    new_tasks.append(new_task)
                    logger.info(f"Restarted leader task: {task_name}")
            else:
                # Task is still running
                new_tasks.append(task)

        self._leader_tasks = new_tasks

    def _auto_register_workflows(self) -> None:
        """
        Auto-register workflows with event_handler=True as CloudEvent handlers.

        Only workflows explicitly marked with @workflow(event_handler=True) will be
        auto-registered. For each eligible workflow, a default handler is registered that:
        1. Extracts data from CloudEvent
        2. Starts the workflow with data as kwargs

        Manual @app.on_event() registrations take precedence.
        """
        from edda.workflow import get_all_workflows

        for workflow_name, workflow_instance in get_all_workflows().items():
            # Only register if event_handler=True
            if not workflow_instance.event_handler:
                continue

            # Skip if already manually registered (manual takes precedence)
            if workflow_name not in self.event_handlers:
                self._register_default_workflow_handler(workflow_name, workflow_instance)

    def _register_default_workflow_handler(self, event_type: str, wf: Any) -> None:
        """
        Register a default CloudEvent handler for a workflow.

        The default handler passes the CloudEvent data as kwargs to the
        workflow. If the CloudEvent contains traceparent/tracestate extension
        attributes (for distributed tracing), they are automatically injected
        into _trace_context. The instance is created before the event is
        acknowledged; its first run continues in the background.

        Args:
            event_type: CloudEvent type (same as workflow name)
            wf: Workflow instance to start when event is received
        """
        if event_type not in self.event_handlers:
            self.event_handlers[event_type] = []
        self.event_handlers[event_type].append(_WorkflowEventHandler(wf))

    def on_event(
        self, event_type: str, proto_type: type[Any] | None = None
    ) -> Callable[[Callable[..., Any]], Callable[..., Any]]:
        """
        Decorator to register an event handler. It runs for each event of its
        type that is not targeted at one instance (``eddainstanceid``).

        Example:
            >>> @app.on_event("order.created")
            ... async def handle_order_created(event):
            ...     await order_workflow.start(...)

        Args:
            event_type: CloudEvent type to handle
            proto_type: Optional protobuf message type

        Returns:
            Decorator function
        """

        def decorator(func: Callable[..., Any]) -> Callable[..., Any]:
            if event_type not in self.event_handlers:
                self.event_handlers[event_type] = []
            self.event_handlers[event_type].append(func)

            # Store proto_type if provided
            if proto_type is not None:
                func._proto_type = proto_type  # type: ignore[attr-defined]

            return func

        return decorator

    def _raise_if_not_running(self) -> None:
        """Refuse application-level ingress while the app is not running."""
        if self._shutting_down or not self._initialized:
            raise AppNotRunningError("app is not running")

    async def send_to_workflow(
        self,
        instance_id: str,
        channel: str,
        data: Any,
        *,
        metadata: dict[str, Any] | None = None,
        capability_token: str | None = None,
    ) -> str:
        """Store a message on ``channel:{instance_id}`` from outside workflows.

        The target must exist and not be completed, failed or cancelled. The
        channel's seal is checked exactly as at the CloudEvents ingress. The
        message joins the caller's storage transaction when there is one; its
        waiting subscribers are woken after the commit. Returns the message id.
        """
        from edda.channels import _check_json_payload, _enforce_channel_capability
        from edda.exceptions import (
            InvalidArgumentError,
            WorkflowAlreadyCancelledError,
            WorkflowAlreadyCompletedError,
            WorkflowAlreadyFailedError,
            WorkflowNotFoundError,
        )

        self._raise_if_not_running()
        if not instance_id:
            raise InvalidArgumentError("empty instance ID")
        if not channel:
            raise InvalidArgumentError("empty channel")
        _check_json_payload(data, metadata)

        instance = await self.storage.get_instance(instance_id)
        if instance is None:
            raise WorkflowNotFoundError(instance_id)
        status = instance.get("status")
        if status == "completed":
            raise WorkflowAlreadyCompletedError(instance_id)
        if status == "failed":
            raise WorkflowAlreadyFailedError(instance_id)
        if status == "cancelled":
            raise WorkflowAlreadyCancelledError(instance_id)

        physical_channel = f"{channel}:{instance_id}"
        await _enforce_channel_capability(
            self.storage, "channel_pub", physical_channel, capability_token
        )
        message_id = await self.storage.publish_to_channel(physical_channel, data, metadata)
        stored = _StoredEvent(physical_channel, message_id, data, metadata or {}, instance_id)
        self._wake_stored_message_after_commit(stored)
        return message_id

    async def publish_to_channel(
        self,
        channel: str,
        data: Any,
        *,
        metadata: dict[str, Any] | None = None,
        capability_token: str | None = None,
    ) -> str:
        """Publish a message on ``channel`` from outside workflows.

        Broadcast subscribers all receive it and competing subscribers compete
        for it, exactly as with ``publish`` from workflow code. Returns once
        the message is stored.
        """
        from edda.channels import _check_json_payload, _enforce_channel_capability
        from edda.exceptions import InvalidArgumentError

        self._raise_if_not_running()
        if not channel:
            raise InvalidArgumentError("empty channel")
        _check_json_payload(data, metadata)
        await _enforce_channel_capability(self.storage, "channel_pub", channel, capability_token)
        message_id = await self.storage.publish_to_channel(channel, data, metadata)
        stored = _StoredEvent(channel, message_id, data, metadata or {}, None)
        self._wake_stored_message_after_commit(stored)
        return message_id

    def _wake_stored_message_after_commit(self, stored: _StoredEvent) -> None:
        """Schedule the ingress's subscriber wake after the storing commit."""

        async def wake() -> None:
            if self._shutting_down or not self._initialized:
                # The message stays pending; the requeue sweep of a running
                # worker resumes its waiters.
                return
            self._track_event_task(self._wake_event_subscribers_safe(stored))

        if self.storage.in_transaction():
            self.storage.register_post_commit_callback(wake)
        else:
            # The caller returns once the message is stored; the wake itself
            # is tracked event work, as at the CloudEvents ingress.
            self._track_event_task(wake())

    async def request(
        self,
        instance_id: str,
        name: str,
        data: Any,
        *,
        request_id: str | None = None,
        timeout_seconds: float | None = None,
        response_type: Any = None,
    ) -> Any:
        """Send a durable request to a workflow instance and wait for its answer.

        Reusing the id of an answered request returns the recorded answer
        instead of delivering the request again. Raises RequestRejectedError
        for a rejection and RequestUnansweredError when the instance ends
        without answering.
        """
        from edda.requests import app_request

        return await app_request(
            self,
            instance_id,
            name,
            data,
            request_id=request_id,
            timeout_seconds=timeout_seconds,
            response_type=response_type,
        )

    async def create_schedule(self, schedule: Any) -> None:
        from edda.schedules import create_schedule

        await create_schedule(self, schedule)

    async def update_schedule(self, schedule: Any, *, timeout_seconds: float | None = None) -> None:
        from edda.schedules import update_schedule

        await update_schedule(self, schedule, timeout_seconds=timeout_seconds)

    async def pause_schedule(
        self, schedule_id: str, note: str = "", *, timeout_seconds: float | None = None
    ) -> None:
        from edda.schedules import pause_schedule

        await pause_schedule(self, schedule_id, note, timeout_seconds=timeout_seconds)

    async def resume_schedule(
        self, schedule_id: str, note: str = "", *, timeout_seconds: float | None = None
    ) -> None:
        from edda.schedules import resume_schedule

        await resume_schedule(self, schedule_id, note, timeout_seconds=timeout_seconds)

    async def trigger_schedule(
        self, schedule_id: str, *, timeout_seconds: float | None = None
    ) -> None:
        from edda.schedules import trigger_schedule

        await trigger_schedule(self, schedule_id, timeout_seconds=timeout_seconds)

    async def delete_schedule(self, schedule_id: str) -> None:
        from edda.schedules import delete_schedule

        await delete_schedule(self, schedule_id)

    async def describe_schedule(self, schedule_id: str) -> Any:
        from edda.schedules import describe_schedule

        return await describe_schedule(self, schedule_id)

    async def list_schedules(self) -> list[Any]:
        from edda.schedules import list_schedules

        return await list_schedules(self)

    async def get_value(self, instance_id: str, key: str, default: Any = None) -> Any:
        """Read a value published by an instance with ``set_value``.

        A missing value returns ``default``; an unknown instance is
        WorkflowNotFoundError. Values survive recur and the end of the instance.
        """
        import json

        from edda.exceptions import InvalidArgumentError, WorkflowNotFoundError
        from edda.values import validate_value_key, value_path

        self._raise_if_not_running()
        if not instance_id:
            raise InvalidArgumentError("empty instance ID")
        validate_value_key(key)
        instance = await self.storage.get_instance(instance_id)
        if instance is None:
            raise WorkflowNotFoundError(instance_id)
        obj = await self.storage.fs_get(value_path(instance_id, key))
        if obj is None:
            return default
        return json.loads(bytes(obj["data"]).decode("utf-8"))

    async def handle_cloudevent(self, event: Any, wait: bool = False) -> None:
        """
        Handle incoming CloudEvent.

        The event is stored before this returns (SEMANTICS §3c): it is published
        to its channel (its type, or ``{type}:{instance}`` for an event
        targeted at one instance with the ``eddainstanceid`` extension, so
        that no other instance receives it), and each workflow registered for
        its type with ``@workflow(event_handler=True)`` gets a new instance.
        The rest runs in background tasks that shutdown() waits for: the first
        runs of those instances, the handlers registered with on_event, and
        the delivery of the event to the workflows waiting for it. A targeted
        event is for its target only: it starts no workflow and runs no
        handler of its type. A first run or a delivery
        that a crash or a shutdown cuts short is not lost: a worker's poll
        resumes the instance, and the sweep that requeues waits with pending
        messages delivers the event. An on_event handler is not run again.

        Set wait=True to run that work before returning (useful for testing).

        Args:
            event: CloudEvent instance
            wait: If True, run the work before returning.
                  If False (default), run it as background tasks.

        Raises:
            AppNotRunningError: If the app is not initialized or shuts down
            ChannelPermissionError: If the event's channel is sealed and the
                event carries no valid capability token
        """
        if self._shutting_down or not self._initialized:
            raise AppNotRunningError("app is not running")

        event_type = event["type"]

        # A sealed channel takes events only with a valid token; nothing runs otherwise.
        await self._enforce_cloudevent_seal(event)

        # Store the event, and an instance of each workflow that handles it.
        # A targeted event starts no workflow and runs no handler of its type.
        stored = await self._store_event_message(event)
        handlers = [] if stored.target_instance_id else self.event_handlers.get(event_type, [])
        work: list[Callable[[], Coroutine[Any, Any, None]]] = []
        for handler in handlers:
            if isinstance(handler, _WorkflowEventHandler):
                _instance_id, first_run = await handler.create(event)
                work.append(functools.partial(self._run_first_run, first_run, event_type))
            else:
                work.append(functools.partial(self._run_handler, handler, event, event_type))
        work.append(functools.partial(self._wake_event_subscribers_safe, stored))

        if wait:
            # Synchronous execution (for tests)
            for run in work:
                await run()
        else:
            # Background execution (for production)
            for run in work:
                self._track_event_task(run())

    async def _enforce_cloudevent_seal(self, event: Any) -> None:
        """Refuse an event whose target channel is sealed for ``channel_pub``
        unless its ``capabilitytoken`` extension (``ce-capabilitytoken`` header
        in binary mode) is a valid token. The target is the event type, or
        ``{type}:{instance}`` for a targeted event; the seal scopes are the
        ones ``publish`` checks.

        Raises:
            ChannelPermissionError: If the channel is sealed and the token is
                missing or invalid
        """
        from edda.channels import _enforce_channel_capability

        attributes = event.get_attributes()
        channel = event["type"]
        if attributes.get("eddainstanceid"):
            channel = f"{channel}:{attributes['eddainstanceid']}"
        await _enforce_channel_capability(
            self.storage, "channel_pub", channel, attributes.get("capabilitytoken")
        )

    async def _run_handler(self, handler: Callable[..., Any], event: Any, event_type: str) -> None:
        """
        Run a CloudEvent handler with error handling.

        Args:
            handler: Event handler function
            event: CloudEvent instance
            event_type: Event type for logging
        """
        try:
            await handler(event)
        except Exception as e:
            logger.error("Error handling event %s: %s", event_type, e, exc_info=True)

    async def _run_first_run(
        self, first_run: Callable[[], Awaitable[str]], event_type: str
    ) -> None:
        """
        Run the first run of a workflow that an event started, with error handling.

        Args:
            first_run: The first run, as returned by _WorkflowEventHandler.create
            event_type: Event type for logging
        """
        try:
            await first_run()
        except Exception as e:
            logger.error("Error handling event %s: %s", event_type, e, exc_info=True)

    async def _wake_event_subscribers_safe(self, stored: _StoredEvent) -> None:
        """
        Deliver a stored event to waiting workflows with error handling.

        Args:
            stored: The event's channel message
        """
        try:
            await self._wake_event_subscribers(stored)
        except Exception as e:
            logger.error("Error delivering event to waiting workflows: %s", e, exc_info=True)

    async def _deliver_event_to_waiting_workflows(self, event: Any) -> None:
        """
        Deliver CloudEvent to workflows waiting for this event type.

        This method supports two delivery patterns based on the 'eddainstanceid' extension:

        1. **Point-to-Point** (when 'eddainstanceid' is present):
           Stores the event on that instance's direct channel
           ``{type}:{instance}`` and delivers it to that instance only.

        2. **Pub/Sub** (when 'eddainstanceid' is absent):
           Delivers to ALL workflows waiting for this event type.

        Both patterns use the Channel-based Message Queue system for delivery:
        - Lock acquisition (Lock-First pattern)
        - History recording (ChannelMessageReceived)
        - Subscription cursor update (broadcast) or message deletion (competing)
        - Status update to 'running'
        - Lock release

        Workflow resumption is handled by background task (_resume_running_workflows_periodically).

        Args:
            event: CloudEvent instance
        """
        stored = await self._store_event_message(event)
        await self._wake_event_subscribers(stored)

    async def _store_event_message(self, event: Any) -> _StoredEvent:
        """
        Publish a CloudEvent to the channel of its type, as ``publish`` does,
        without delivering it yet. An event with the ``eddainstanceid``
        extension is published to that instance's direct channel
        ``{type}:{instance}`` instead, so no other instance receives it.

        Args:
            event: CloudEvent instance

        Returns:
            The stored message, for _wake_event_subscribers

        Raises:
            ChannelPermissionError: If the channel is sealed and the event
                carries no valid capability token
        """
        from edda.channels import _enforce_channel_capability

        event_type = event["type"]
        event_data = event.get_data()

        # The event is stored as its data, with its attributes in the
        # metadata under ce_ keys (SEMANTICS §3c), the form that the
        # endpoints of Romancy and Shikibu store too: wait_event in every
        # runtime reads them.
        attributes = event.get_attributes()
        metadata: dict[str, Any] = {
            f"ce_{name}": attributes[name]
            for name in _CLOUDEVENT_CONTEXT_ATTRIBUTES
            if attributes.get(name) is not None
        }

        # Extension attributes: the others. The capability token was checked
        # on arrival and must not be stored.
        extensions = {
            k: v
            for k, v in attributes.items()
            if k not in _CLOUDEVENT_CONTEXT_ATTRIBUTES
            and k not in ("data", "data_base64", "capabilitytoken")
        }
        if extensions:
            metadata["ce_extensions"] = extensions
        metadata["published_at"] = datetime.now(UTC).isoformat()

        # Check for eddainstanceid extension attribute for Point-to-Point delivery
        target_instance_id = extensions.get("eddainstanceid")
        capability_token = event.get_attributes().get("capabilitytoken")

        # A targeted event is for its target only: it is stored on the
        # target's direct channel "{type}:{instance}", where wait_event in the
        # target reads it (SEMANTICS §3c). A seal on the type covers that
        # channel too.
        channel = f"{event_type}:{target_instance_id}" if target_instance_id else event_type
        await _enforce_channel_capability(self.storage, "channel_pub", channel, capability_token)
        message_id = await self.storage.publish_to_channel(channel, event_data, metadata)
        logger.debug(
            "Published '%s' to channel %s (message_id: %s)",
            event_type,
            channel,
            message_id,
        )
        return _StoredEvent(channel, message_id, event_data, metadata, target_instance_id)

    async def _wake_event_subscribers(self, stored: _StoredEvent) -> None:
        """
        Deliver a stored event to the workflows waiting on its channel: only
        to its target when it has one (Point-to-Point), otherwise to all of
        them (Pub/Sub). A target that waits on the event type alone (a
        wait_event that began before targeted events were stored on the
        direct channel) is returned to running, and its next wait_event
        reads the event.

        Args:
            stored: The event's channel message
        """
        from edda.channels import _wake_waiting_subscribers

        await _wake_waiting_subscribers(
            self.storage,
            stored.channel,
            stored.message_id,
            stored.data,
            stored.metadata,
            target_instance_id=stored.target_instance_id,
            worker_id=self.worker_id,
            wake=self.wake_resumption,
        )

    async def _handle_expired_timer(self, timer: dict[str, Any]) -> None:
        """Consume one expired timer row and resume its workflow."""
        raise_if_cancel_requested()
        instance_id = timer["instance_id"]
        timer_id = timer["timer_id"]
        workflow_name = timer["workflow_name"]
        activity_id = timer.get("activity_id")

        if not activity_id:
            logger.warning("No activity_id in timer for %s, skipping", instance_id)
            return

        # Whether this worker can resume the workflow decides only the
        # local resume below. The leader consumes every expired timer:
        # otherwise timers of workflows registered only elsewhere would
        # never fire, and enough of them at the head of a limited scan
        # would starve every timer behind them. Once consumed, the running
        # instance is picked up by the resumption loop of a worker that
        # registers it.
        from edda.workflow import get_all_workflows

        workflow_registered = workflow_name in get_all_workflows()

        # Distributed Coroutines: Acquire lock FIRST to prevent race conditions
        # This ensures only ONE pod processes this timer, even if multiple pods
        # check timers simultaneously
        lock_id = new_lock_identity(self.worker_id)
        lock_acquired = await acquire_lock_or_release(
            self.storage, instance_id, lock_id, timeout_seconds=300
        )

        if not lock_acquired:
            logger.debug(
                "Another worker is processing %s, skipping (lock already held)",
                instance_id,
            )
            return

        try:
            logger.debug(
                "Timer '%s' expired for workflow %s (activity_id: %s)",
                timer_id,
                instance_id,
                activity_id,
            )

            # Consume the exact row the scan read before anything else: a
            # missing row was consumed by another fire, while a replacement
            # row with the same timer ID belongs to a later wait. For a
            # waiting instance, recording the expiration (which allows
            # deterministic replay: wait_timer() finds this entry and skips
            # the wait) and flipping it to running happen in the same
            # transaction. If the resume below fails, the instance is left
            # running for the resumable sweep instead of waiting_for_timer
            # with no timer. Timers of terminated instances are dropped,
            # never resumed.
            consumed = False
            await self.storage.begin_transaction()
            try:
                row_deleted = await self.storage.remove_timer_subscription_by_id(timer["id"])
                if not row_deleted:
                    await self.storage.rollback_transaction()
                    logger.debug(
                        "Timer '%s' for %s not consumed (row already consumed)",
                        timer_id,
                        instance_id,
                    )
                    return

                instance = await self.storage.get_instance(instance_id)
                status = instance["status"] if instance else None
                if status == "waiting_for_timer":
                    await self.storage.append_history(
                        instance_id,
                        activity_id=activity_id,
                        event_type="TimerExpired",
                        event_data={
                            "result": None,
                            "timer_id": timer_id,
                            "expires_at": timer["expires_at"],
                        },
                        lock_id=lock_id,
                    )
                    await self.storage.update_instance_status(
                        instance_id, "running", lock_id=lock_id
                    )
                    consumed = True
                await self.storage.commit_transaction()
            except Exception as history_error:
                await self.storage.rollback_transaction()
                # If history entry already exists (UNIQUE constraint), this timer was already
                # processed by another worker in a multi-process environment.
                # Skip workflow resumption to prevent duplicate processing.
                logger.debug(
                    "Timer '%s' for %s not consumed (already processed?): %s",
                    timer_id,
                    instance_id,
                    history_error,
                )
                return
            if not consumed:
                return

            if not workflow_registered:
                logger.debug(
                    "Consumed timer '%s' for %s; workflow '%s' is not registered here",
                    timer_id,
                    instance_id,
                    workflow_name,
                )
                return

            # Resume workflow locally (lock already held by this worker -
            # distributed coroutine pattern). For a workflow registered
            # elsewhere, the finally below releases this lock and the
            # resumption loop of its worker picks up the running instance.
            if self.replay_engine is None:
                logger.error("Replay engine not initialized")
                return
            if self._shutting_down:
                logger.debug(
                    "Timer '%s' for %s recorded; not resumed here during shutdown",
                    timer_id,
                    instance_id,
                )
                return

            await self.replay_engine.resume_by_name(
                instance_id, workflow_name, already_locked=True, lock_id=lock_id
            )

            logger.debug(
                "Resumed workflow %s after timer '%s' expired",
                instance_id,
                timer_id,
            )

        except Exception as e:
            raise_if_cancel_requested()
            logger.error("Error resuming workflow %s: %s", instance_id, e, exc_info=True)

        finally:
            # Always release the lock, even if an error occurred
            await self.storage.release_lock(instance_id, lock_id)

    async def _check_expired_timers(self) -> None:
        """
        Check for expired timers and resume waiting workflows.

        This method:
        1. Finds timers that have expired
        2. Records timer expiration to workflow history
        3. Removes timer subscription
        4. Resumes the workflow

        Note:
            This is called periodically by a background task.
            Timer expiration is recorded to history to enable deterministic replay.
            During replay, wait_timer() will find this history entry and skip the wait.
        """
        # Find expired timers
        expired_timers = await self.storage.find_expired_timers()

        if not expired_timers:
            return  # No expired timers

        logger.debug("Found %d expired timer(s)", len(expired_timers))

        for timer in expired_timers:
            await self._handle_expired_timer(timer)

    async def _check_expired_timers_periodically(self, interval: int = 10) -> None:
        """
        Background task to periodically check for expired timers.

        Args:
            interval: Check interval in seconds (default: 10)

        Note:
            This runs indefinitely until the application is shut down.
            The actual resume time may be slightly later than the specified
            duration depending on the check interval.
        """
        while True:
            try:
                raise_if_cancel_requested()
                await asyncio.sleep(interval)
                await self._check_expired_timers()
            except Exception as e:
                raise_if_cancel_requested()
                logger.error("Error in periodic timer check: %s", e, exc_info=True)

    async def _check_expired_message_subscriptions(self) -> None:
        """
        Check for message subscriptions that have timed out and fail those workflows.

        This method:
        1. Finds all message subscriptions where timeout_at < now
        2. For each timeout, acquires workflow lock (Lock-First pattern)
        3. Records MessageTimeout to history
        4. Removes message subscription
        5. Fails the workflow with TimeoutError
        """
        # Find all expired message subscriptions
        expired = await self.storage.find_expired_message_subscriptions()

        if not expired:
            return

        logger.debug("Found %d expired message subscriptions", len(expired))

        for subscription in expired:
            raise_if_cancel_requested()
            instance_id = subscription["instance_id"]
            channel = subscription["channel"]
            timeout_at = subscription["timeout_at"]
            workflow_name = subscription.get("workflow_name")

            if not workflow_name:
                logger.warning("No workflow_name in subscription for %s, skipping", instance_id)
                continue

            # As with timers, registration decides only whether this worker
            # resumes the instance after consuming its receive timeout. The
            # timeout itself must be consumed here as well: a worker that
            # registers the workflow resumes the resulting running instance.
            from edda.workflow import get_all_workflows

            workflow_registered = workflow_name in get_all_workflows()

            # Lock-First pattern: Try to acquire the lock before processing
            # If we can't get the lock, another worker is processing this workflow
            lock_id = new_lock_identity(self.worker_id)
            lock_acquired = await acquire_lock_or_release(self.storage, instance_id, lock_id)
            if not lock_acquired:
                logger.debug(
                    "Could not acquire lock for workflow %s, skipping (another worker is processing)",
                    instance_id,
                )
                continue

            try:
                logger.debug(
                    "Message on channel '%s' timed out for workflow %s",
                    channel,
                    instance_id,
                )

                # Note: find_expired_message_subscriptions() JOINs with workflow_instances,
                # so we know the instance exists. No need for separate get_instance() call.

                # Get activity_id from the subscription (stored when wait_message was called)
                activity_id = subscription.get("activity_id")
                if not activity_id:
                    logger.warning(
                        "No activity_id in subscription for %s, skipping",
                        instance_id,
                    )
                    continue

                # Re-check under the lock: fire only into the wait the scan
                # saw, while the instance still waits on it. A wait left
                # behind by an instance that moved on (e.g. requeued and
                # resumed) is only cleared -- a timeout recorded there would
                # end a receive that already got its message.
                current = await self.storage.get_channel_subscription(instance_id, channel)
                instance = await self.storage.get_instance(instance_id)
                if instance is None or current is None:
                    continue
                if instance["status"] != "waiting_for_message":
                    await self.storage.remove_message_subscription(instance_id, channel)
                    continue
                if current.get("activity_id") != activity_id or current.get("timeout_at") != (
                    timeout_at
                ):
                    continue

                # Record the timeout, clear the wait and flip the instance to
                # running in one transaction under the lock (a failed resume
                # then leaves it for the resumable sweep). The history entry
                # lets the workflow see what happened during replay; the
                # datetime becomes an ISO string for JSON serialization.
                from datetime import datetime as dt_type

                timeout_at_str = (
                    timeout_at.isoformat() if isinstance(timeout_at, dt_type) else str(timeout_at)
                )
                await self.storage.begin_transaction()
                try:
                    await self.storage.append_history(
                        instance_id,
                        activity_id=activity_id,
                        event_type="MessageTimeout",
                        event_data={
                            "_error": True,
                            "error_type": "TimeoutError",
                            "error_message": f"Message on channel '{channel}' did not arrive within timeout",
                            "channel": channel,
                            "timeout_at": timeout_at_str,
                        },
                        lock_id=lock_id,
                    )
                    await self.storage.remove_message_subscription(instance_id, channel)
                    await self.storage.update_instance_status(
                        instance_id, "running", lock_id=lock_id
                    )
                    await self.storage.commit_transaction()
                except Exception as history_error:
                    await self.storage.rollback_transaction()
                    # If history entry already exists, this timeout was already processed
                    logger.debug(
                        "Timeout for channel '%s' on %s not recorded (already processed?): %s",
                        channel,
                        instance_id,
                        history_error,
                    )
                    continue

                if not workflow_registered:
                    logger.debug(
                        "Consumed receive timeout on channel '%s' for %s; "
                        "workflow '%s' is not registered here",
                        channel,
                        instance_id,
                        workflow_name,
                    )
                    continue

                # Resume workflow locally (lock already held - distributed
                # coroutine pattern). The workflow will replay and receive()
                # will raise TimeoutError from cached history. For a workflow
                # registered elsewhere, the finally below releases this lock
                # and the resumption loop of its worker picks it up.
                if self.replay_engine is None:
                    logger.error("Replay engine not initialized")
                    continue
                if self._shutting_down:
                    logger.debug(
                        "Receive timeout of %s recorded; not resumed here during shutdown",
                        instance_id,
                    )
                    continue

                await self.replay_engine.resume_by_name(
                    instance_id, workflow_name, already_locked=True, lock_id=lock_id
                )

                logger.debug(
                    "Resumed workflow %s after message timeout on channel '%s'",
                    instance_id,
                    channel,
                )

            except Exception as e:
                raise_if_cancel_requested()
                logger.error("Error processing timeout for %s: %s", instance_id, e, exc_info=True)

            finally:
                # Always release the lock
                await self.storage.release_lock(instance_id, lock_id)

    async def _check_expired_message_subscriptions_periodically(self, interval: int = 10) -> None:
        """
        Background task to periodically check for expired message subscriptions.

        Args:
            interval: Check interval in seconds (default: 10)

        Note:
            This runs indefinitely until the application is shut down.
        """
        while True:
            try:
                raise_if_cancel_requested()
                await asyncio.sleep(interval)
                await self._check_expired_message_subscriptions()
            except Exception as e:
                raise_if_cancel_requested()
                logger.error("Error in periodic timeout check: %s", e, exc_info=True)

    async def _resume_running_workflows_periodically(self, interval: int = 1) -> None:
        """
        Background task to resume workflows that are ready to run.

        This provides fast resumption after message delivery. When deliver_message()
        sets a workflow's status to 'running' and releases the lock, this task
        will pick it up and resume it.

        When NOTIFY is enabled:
        - Wakes up immediately when notified via _resume_wake_event
        - Falls back to notify_fallback_interval (default 30s) if no notifications

        When NOTIFY is disabled (SQLite/MySQL):
        - Uses adaptive backoff to reduce DB load when no workflows are ready
        - When workflows are processed, uses base interval (1s)
        - When no workflows found, exponentially backs off up to
          max_workflow_resumption_interval (default: min(32 * interval, 60) seconds)
        - Always adds jitter to prevent thundering herd in multi-pod deployments

        Args:
            interval: Base check interval in seconds (default: 1)
        """
        consecutive_empty = 0  # Track empty results for adaptive backoff

        # Use longer fallback interval when NOTIFY is enabled
        effective_interval = self._notify_fallback_interval if self._notify_enabled else interval

        while True:
            try:
                raise_if_cancel_requested()
                if self._resume_wake_event is not None:
                    # Wait for an explicit wake (child/schedule start, NOTIFY)
                    # or for the polling fallback. In polling mode the sleep
                    # length still follows the adaptive backoff below.
                    if self._notify_enabled:
                        wait_timeout = effective_interval + random.uniform(
                            0, effective_interval * 0.1
                        )
                    else:
                        jitter = random.uniform(0, interval * 0.3)
                        backoff = _workflow_resumption_backoff(
                            interval,
                            self._max_workflow_resumption_interval,
                            consecutive_empty,
                        )
                        wait_timeout = backoff + jitter
                    try:
                        await asyncio.wait_for(
                            self._resume_wake_event.wait(),
                            timeout=wait_timeout,
                        )
                        self._resume_wake_event.clear()
                        logger.debug("Resume task woken")
                    except TimeoutError:
                        pass
                else:
                    # Polling mode without a wake event: adaptive backoff
                    jitter = random.uniform(0, interval * 0.3)
                    backoff = _workflow_resumption_backoff(
                        interval,
                        self._max_workflow_resumption_interval,
                        consecutive_empty,
                    )
                    await asyncio.sleep(backoff + jitter)

                count = await self._resume_running_workflows()
                if count == 0:
                    consecutive_empty += 1
                else:
                    consecutive_empty = 0
            except Exception as e:
                raise_if_cancel_requested()
                consecutive_empty = 0  # Reset on error
                logger.error("Error in periodic resume check: %s", e, exc_info=True)

    def _calculate_effective_batch_size(self, pending_count: int) -> int:
        """
        Calculate the effective batch size based on the configured strategy.

        Args:
            pending_count: Number of resumable workflows detected in the previous cycle.

        Returns:
            Effective batch size to use for the next cycle.

        Strategies:
            - None (static): Returns the configured _max_workflows_per_batch
            - "queue": Scales 10-100 based on queue depth
            - "cpu": Scales 10-100 based on CPU utilization (requires psutil)
        """
        if self._batch_size_strategy is None:
            return self._max_workflows_per_batch

        base_size = 10
        max_size = 100

        if self._batch_size_strategy == "queue":
            # Queue-based scaling: scale up when more workflows are waiting
            if pending_count <= base_size:
                return base_size
            scale_factor = min(math.ceil(pending_count / base_size), max_size // base_size)
            return min(base_size * scale_factor, max_size)

        elif self._batch_size_strategy == "cpu":
            # CPU-based scaling: scale up when CPU is idle, down when busy
            try:
                import psutil  # type: ignore[import-untyped]

                cpu_percent = psutil.cpu_percent(interval=None)  # Non-blocking

                if cpu_percent < 30:
                    return max_size  # Low load: process aggressively
                elif cpu_percent < 50:
                    return 50  # Medium load
                elif cpu_percent < 70:
                    return 20  # Higher load
                else:
                    return base_size  # High load: process conservatively
            except ImportError:
                logger.warning(
                    "psutil not installed, falling back to default batch size. "
                    "Install with: pip install edda-framework[cpu-monitor]"
                )
                return self._max_workflows_per_batch

        return self._max_workflows_per_batch

    async def _resume_running_workflows(self) -> int:
        """
        Find and resume workflows that are ready to run.

        Finds workflows with status='running' that don't have a lock,
        claims one instance just before running it, and repeats up to the
        batch limit. Instances later in the cycle are not leased while an
        earlier one runs.

        Uses batch limiting to ensure fair load distribution across workers.
        Supports static batch size and dynamic auto-scaling strategies.

        Returns:
            Number of workflows successfully processed (lock acquired and resumed).
        """
        if self._shutting_down:
            return 0

        effective_batch = self._max_workflows_per_batch
        from edda.workflow import get_all_workflows

        async def release_claim(instance_id: str, lock_id: str) -> None:
            try:
                await asyncio.shield(self.storage.release_lock(instance_id, lock_id))
            except Exception as release_error:
                logger.warning(
                    "Could not release the lock of claimed workflow %s: %s",
                    instance_id,
                    release_error,
                    exc_info=True,
                )

        async def claim_one(lock_id: str) -> list[dict[str, Any]]:
            # Atomic claim: SKIP LOCKED select + conditional lock update in
            # one transaction, stamped with an epoch identity so the resumed
            # run and its fenced writes all share this claim epoch.
            claim_task = asyncio.create_task(
                self.storage.claim_resumable_workflows(
                    worker_id=lock_id,
                    limit=1,
                    workflow_names=list(get_all_workflows()),
                )
            )
            try:
                return await asyncio.shield(claim_task)
            except asyncio.CancelledError:
                # Run the claim apart from cancellation. A cancel of the
                # resume loop must not cut the claim itself short: once it
                # commits, this process is the only one that knows which
                # instance it claimed.
                done, _ = await asyncio.wait({claim_task}, timeout=10.0)
                if claim_task in done:
                    try:
                        claimed = claim_task.result()
                    except Exception as claim_error:
                        logger.warning(
                            "Resumable-workflow claim failed during cancellation: %s",
                            claim_error,
                            exc_info=True,
                        )
                    else:
                        for workflow_info in claimed:
                            await release_claim(workflow_info["instance_id"], lock_id)
                else:
                    logger.warning(
                        "Resumable-workflow claim did not finish within 10s of cancellation"
                    )
                raise

        processed_count = 0
        claimed_count = 0
        started: set[tuple[str, str]] = set()
        run_this_cycle: set[str] = set()
        current_claim: dict[str, Any] | None = None
        current_lock_id: str | None = None

        try:
            while claimed_count < effective_batch:
                raise_if_cancel_requested()
                if self._shutting_down:
                    break
                lock_id = new_lock_identity(self.worker_id)
                resumable = await claim_one(lock_id)
                if not resumable:
                    break
                if resumable[0]["instance_id"] in run_this_cycle:
                    # A run earlier in this cycle left the instance ready
                    # again (an aborted run, say), and the same error may
                    # well end its next run. Hand the claim back and leave
                    # the instance to the next cycle, as when a cycle claimed
                    # each instance at most once.
                    await release_claim(resumable[0]["instance_id"], lock_id)
                    break
                run_this_cycle.add(resumable[0]["instance_id"])

                claimed_count += len(resumable)
                workflow_info = resumable[0]
                current_claim = workflow_info
                current_lock_id = lock_id
                instance_id = workflow_info["instance_id"]
                workflow_name = workflow_info["workflow_name"]

                raise_if_cancel_requested()
                if self._shutting_down:
                    await release_claim(instance_id, lock_id)
                    break
                try:
                    # Row was already claimed atomically by claim_resumable_workflows
                    try:
                        # Mark the run as started before handing it the claim's lock.
                        started.add((instance_id, lock_id))
                        # Resume the workflow
                        if self.replay_engine is None:
                            logger.error("ReplayEngine not initialized, skipping %s", instance_id)
                            continue
                        await self.replay_engine.resume_by_name(
                            instance_id, workflow_name, already_locked=True, lock_id=lock_id
                        )
                        processed_count += 1
                    finally:
                        # Always release lock
                        await release_claim(instance_id, lock_id)

                except Exception as e:
                    raise_if_cancel_requested()
                    logger.error("Error resuming %s: %s", instance_id, e, exc_info=True)
        except asyncio.CancelledError:
            # A claimed run that never started owns no lease of its own; hand
            # its claim back before the shutdown continues.
            if current_claim is not None and current_lock_id is not None:
                instance_id = current_claim["instance_id"]
                if (instance_id, current_lock_id) not in started:
                    await release_claim(instance_id, current_lock_id)
            raise

        # Update batch size for next cycle (auto modes only)
        if self._batch_size_strategy is not None:
            self._max_workflows_per_batch = self._calculate_effective_batch_size(claimed_count)

        return processed_count

    async def _cleanup_old_messages_periodically(
        self, interval: int = 3600, retention_days: int = 7
    ) -> None:
        """
        Background task to periodically cleanup old channel messages.

        Messages older than `retention_days` are deleted to prevent the database
        from growing indefinitely with orphaned messages (messages that were
        published but never received by any subscriber).

        Important: This task should only be run by a single worker (e.g., via leader
        election). It does not perform its own distributed coordination.

        Args:
            interval: Cleanup interval in seconds (default: 3600 = 1 hour)
            retention_days: Number of days to retain messages (default: 7)

        Note:
            This runs indefinitely until the application is shut down.
        """
        while True:
            try:
                # Add jitter to prevent thundering herd
                jitter = random.uniform(0, interval * 0.3)
                await asyncio.sleep(interval + jitter)

                deleted_count = await self.storage.cleanup_old_channel_messages(retention_days)
                if deleted_count > 0:
                    logger.info("Cleaned up %d old channel messages", deleted_count)
            except Exception as e:
                logger.error("Error cleaning up old messages: %s", e, exc_info=True)

    # -------------------------------------------------------------------------
    # Query API Methods
    # -------------------------------------------------------------------------

    async def find_instances(
        self,
        *,
        input_filters: dict[str, Any] | None = None,
        status: str | None = None,
        workflow_name: str | None = None,
        instance_id: str | None = None,
        started_after: datetime | None = None,
        started_before: datetime | None = None,
        limit: int = 50,
        page_token: str | None = None,
    ) -> dict[str, Any]:
        """
        Find workflow instances with filtering support.

        This is a high-level API for querying workflow instances by various
        criteria, including input parameter values.

        Args:
            input_filters: Filter by input data values. Keys are JSON paths,
                values are expected values (exact match).
                Example: {"order_id": "ORD-123"}
            status: Filter by workflow status (e.g., "running", "completed")
            workflow_name: Filter by workflow name (partial match, case-insensitive)
            instance_id: Filter by instance ID (partial match, case-insensitive)
            started_after: Filter instances started after this datetime (inclusive)
            started_before: Filter instances started before this datetime (inclusive)
            limit: Maximum number of instances to return per page (default: 50)
            page_token: Cursor for pagination (from previous response)

        Returns:
            Dictionary containing:
            - instances: List of matching workflow instances
            - next_page_token: Cursor for the next page, or None if no more pages
            - has_more: Boolean indicating if there are more pages

        Example:
            >>> # Find all instances with order_id = "ORD-123"
            >>> result = await app.find_instances(input_filters={"order_id": "ORD-123"})
            >>> for instance in result["instances"]:
            ...     print(f"{instance['instance_id']}: {instance['status']}")

            >>> # Find running instances with specific customer
            >>> result = await app.find_instances(
            ...     input_filters={"customer_id": "CUST-456"},
            ...     status="running"
            ... )
        """
        return await self.storage.list_instances(
            limit=limit,
            page_token=page_token,
            status_filter=status,
            workflow_name_filter=workflow_name,
            instance_id_filter=instance_id,
            started_after=started_after,
            started_before=started_before,
            input_filters=input_filters,
        )

    # -------------------------------------------------------------------------
    # ASGI Interface
    # -------------------------------------------------------------------------

    async def __call__(
        self,
        scope: dict[str, Any],
        receive: Callable[[], Any],
        send: Callable[[dict[str, Any]], Any],
    ) -> None:
        """
        ASGI interface.

        Args:
            scope: ASGI scope dictionary
            receive: Async function to receive messages
            send: Async function to send messages
        """
        # Initialize if not already done
        if not self._initialized:
            await self.initialize()

        if scope["type"] == "lifespan":
            await self._handle_lifespan(scope, receive, send)
        elif scope["type"] == "http":
            await self._handle_http(scope, receive, send)
        else:
            raise NotImplementedError(f"Unsupported scope type: {scope['type']}")

    async def _handle_lifespan(
        self,
        _scope: dict[str, Any],
        receive: Callable[[], Any],
        send: Callable[[dict[str, Any]], Any],
    ) -> None:
        """Handle ASGI lifespan events."""
        while True:
            message = await receive()
            if message["type"] == "lifespan.startup":
                await self.initialize()
                await send({"type": "lifespan.startup.complete"})
            elif message["type"] == "lifespan.shutdown":
                await self.shutdown()
                await send({"type": "lifespan.shutdown.complete"})
                return

    async def _handle_http(
        self,
        scope: dict[str, Any],
        receive: Callable[[], Any],
        send: Callable[[dict[str, Any]], Any],
    ) -> None:
        """Handle HTTP request (CloudEvents and API endpoints)."""
        # Get request path and method
        path = scope.get("path", "/")
        method = scope.get("method", "GET")

        # Route to appropriate handler
        if path.startswith("/cancel/") and method == "POST":
            await self._handle_cancel_request(scope, receive, send)
        else:
            # Default: CloudEvents handler
            await self._handle_cloudevent_request(scope, receive, send)

    async def _handle_cloudevent_request(
        self,
        scope: dict[str, Any],
        receive: Callable[[], Any],
        send: Callable[[dict[str, Any]], Any],
    ) -> None:
        """
        Handle CloudEvent HTTP request.

        CloudEvents HTTP Binding compliant responses:
        - 202 Accepted: Event stored; its handlers and deliveries run afterwards
        - 400 Bad Request: CloudEvents parsing/validation error (non-retryable)
        - 403 Forbidden: Sealed channel without a valid capability token (non-retryable)
        - 500 Internal Server Error: Internal error, such as an event that
          could not be stored (retryable)
        - 503 Service Unavailable: The app is shutting down (retryable)
        """
        # Read request body
        body = b""
        while True:
            message = await receive()
            if message["type"] == "http.request":
                body += message.get("body", b"")
                if not message.get("more_body", False):
                    break

        # Parse and handle CloudEvent
        try:
            headers = {k.decode("latin1"): v.decode("latin1") for k, v in scope.get("headers", [])}

            # Create CloudEvent from HTTP request
            sent = _sent_cloudevent_attributes(headers, body)
            _require_cloudevent_attributes(sent)
            event = from_http(headers, body)
            if sent is not None and "time" not in sent and "time" in event:
                # from_http stamps an event without a time with the time it
                # reads it. The stored event keeps the attributes sent.
                del event["time"]
            if sent is not None:
                # The data by its datacontenttype, as every runtime reads it
                event.data = _incoming_event_data(headers, body, sent)

            # Store the event; its handlers and deliveries run in background tasks
            await self.handle_cloudevent(event)

            # Success: 202 Accepted (async processing)
            status = 202
            response_body: dict[str, Any] = {"status": "accepted"}

        except AppNotRunningError as e:
            # Shutting down: 503 Service Unavailable (retryable)
            status = 503
            response_body = {
                "error": str(e),
                "error_type": "ServiceUnavailable",
                "retryable": True,
            }

        except ChannelPermissionError as e:
            # Sealed channel without a valid capability token: 403 Forbidden (non-retryable)
            status = 403
            response_body = {
                "error": str(e),
                "error_type": "Forbidden",
                "retryable": False,
            }

        except (ValueError, TypeError, KeyError, CloudEventsException) as e:
            # CloudEvents parsing/validation error: 400 Bad Request (non-retryable)
            status = 400
            response_body = {
                "error": str(e),
                "error_type": type(e).__name__,
                "retryable": False,
            }

        except Exception as e:
            # Internal error: 500 Internal Server Error (retryable)
            status = 500
            response_body = {
                "error": str(e),
                "error_type": type(e).__name__,
                "retryable": True,
            }

        # Send response (only once, at the end)
        await send(
            {
                "type": "http.response.start",
                "status": status,
                "headers": [[b"content-type", b"application/json"]],
            }
        )
        await send(
            {
                "type": "http.response.body",
                "body": json.dumps(response_body).encode("utf-8"),
            }
        )

    async def _handle_cancel_request(
        self,
        scope: dict[str, Any],
        receive: Callable[[], Any],
        send: Callable[[dict[str, Any]], Any],
    ) -> None:
        """Handle workflow cancellation request."""
        # Extract instance_id from path: /cancel/{instance_id}
        path = scope.get("path", "")
        instance_id = path.split("/cancel/")[-1]

        # Determine response (default: error)
        status = 500
        response_body: dict[str, Any] = {"error": "Unknown error"}

        if not instance_id:
            status = 400
            response_body = {"error": "Missing instance_id"}
        else:
            # Consume request body (even if we don't use it)
            while True:
                message = await receive()
                if message["type"] == "http.request" and not message.get("more_body", False):
                    break

            # Try to cancel the workflow
            try:
                if self.replay_engine is None:
                    raise RuntimeError("Replay engine not initialized")

                success = await self.replay_engine.cancel_workflow(
                    instance_id=instance_id, cancelled_by="api_user"
                )

                if success:
                    # Successfully cancelled
                    status = 200
                    response_body = {"status": "cancelled", "instance_id": instance_id}
                else:
                    # Could not cancel (not found or already completed/failed)
                    status = 400
                    response_body = {
                        "error": "Cannot cancel workflow (not found or already completed/failed/cancelled)"
                    }

            except Exception as e:
                # Internal error - log detailed traceback
                logger.error("Error cancelling workflow %s: %s", instance_id, e, exc_info=True)

                status = 500
                response_body = {"error": str(e), "type": type(e).__name__}

        # Send response (only once, at the end)
        await send(
            {
                "type": "http.response.start",
                "status": status,
                "headers": [[b"content-type", b"application/json"]],
            }
        )
        await send(
            {
                "type": "http.response.body",
                "body": json.dumps(response_body).encode("utf-8"),
            }
        )
