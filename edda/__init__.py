"""
Edda Framework - CloudEvents-native Durable Execution framework.

Example:
    >>> from edda import EddaApp, workflow, activity, wait_event, sleep
    >>>
    >>> app = EddaApp(
    ...     service_name="order-service",
    ...     db_url="sqlite:///workflow.db",
    ...     outbox_enabled=True
    ... )
"""

import importlib.metadata

from edda.activity import activity
from edda.activity_info import ActivityInfo, get_activity_info
from edda.app import EddaApp
from edda.channels import (
    # Channel-based messaging (new unified API)
    ChannelMessage,
    EventTimeoutError,
    ReceivedEvent,
    publish,
    receive,
    send_event,
    send_to,
    sleep,
    sleep_until,
    subscribe,
    unsubscribe,
    wait_event,
    wait_timer,
    wait_until,
)
from edda.children import ChildWorkflow, execute_child, start_child
from edda.compensation import compensation, on_failure, register_compensation
from edda.context import WorkflowContext, stop_requested
from edda.exceptions import (
    ActorNameTakenError,
    ChildWorkflowCancelledError,
    ChildWorkflowError,
    ChildWorkflowFailedError,
    CursorNotFoundError,
    InstanceExistsError,
    InvalidArgumentError,
    NotOwnerError,
    RequestRejectedError,
    RequestUnansweredError,
    RetryExhaustedError,
    RunAbortedError,
    ScheduleExistsError,
    ScheduleNotFoundError,
    TerminalError,
    WorkflowAlreadyCancelledError,
    WorkflowAlreadyCompletedError,
    WorkflowAlreadyEndedError,
    WorkflowAlreadyFailedError,
    WorkflowNotFoundError,
)
from edda.history_stats import HistoryStats, get_history_stats
from edda.hooks import HooksBase, WorkflowHooks
from edda.outbox import OutboxRelayer, send_event_transactional
from edda.patching import patched
from edda.requests import IncomingRequest, receive_request
from edda.retry import RetryPolicy
from edda.schedules import Schedule, ScheduleDescription, ScheduleRun
from edda.values import set_value
from edda.workflow import workflow
from edda.wsgi import create_wsgi_app

try:
    __version__ = importlib.metadata.version("edda-framework")
except importlib.metadata.PackageNotFoundError:  # imported from a source tree that isn't installed
    __version__ = "0.0.0"

__all__ = [
    # Core
    "EddaApp",
    "workflow",
    "activity",
    "ActivityInfo",
    "get_activity_info",
    "WorkflowContext",
    "stop_requested",
    # Channel-based Messaging (Erlang mailbox-style)
    "ChannelMessage",
    "subscribe",
    "unsubscribe",
    "receive",
    "publish",
    "send_to",
    # CloudEvents
    "ReceivedEvent",
    "wait_event",
    "send_event",
    "EventTimeoutError",
    # Timer Functions
    "sleep",
    "sleep_until",
    "wait_timer",  # Backward compatibility alias for sleep
    "wait_until",  # Backward compatibility alias for sleep_until
    # Durable kernel primitives
    "patched",
    "get_history_stats",
    "HistoryStats",
    "receive_request",
    "IncomingRequest",
    "set_value",
    "start_child",
    "execute_child",
    "ChildWorkflow",
    "ChildWorkflowError",
    "ChildWorkflowFailedError",
    "ChildWorkflowCancelledError",
    "InstanceExistsError",
    "Schedule",
    "ScheduleRun",
    "ScheduleDescription",
    "ScheduleExistsError",
    "ScheduleNotFoundError",
    # Compensation
    "compensation",
    "register_compensation",
    "on_failure",
    # Outbox
    "OutboxRelayer",
    "send_event_transactional",
    # Hooks
    "WorkflowHooks",
    "HooksBase",
    # Retry
    "RetryPolicy",
    "RetryExhaustedError",
    "TerminalError",
    "ActorNameTakenError",
    "NotOwnerError",
    "CursorNotFoundError",
    "InvalidArgumentError",
    "RunAbortedError",
    "RequestRejectedError",
    "RequestUnansweredError",
    "WorkflowNotFoundError",
    "WorkflowAlreadyEndedError",
    "WorkflowAlreadyCompletedError",
    "WorkflowAlreadyFailedError",
    "WorkflowAlreadyCancelledError",
    # WSGI
    "create_wsgi_app",
]
