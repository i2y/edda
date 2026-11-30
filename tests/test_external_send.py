"""Messages sent into channels from outside workflow code."""

import pytest

from edda import EddaApp, WorkflowContext, receive, subscribe, workflow
from edda.exceptions import (
    AppNotRunningError,
    InvalidArgumentError,
    WorkflowAlreadyCancelledError,
    WorkflowAlreadyCompletedError,
    WorkflowAlreadyFailedError,
    WorkflowNotFoundError,
)
from tests.test_patching import output, wait_status


@pytest.fixture
async def app(tmp_path):
    app = EddaApp(service_name="external-test", db_url=f"sqlite:///{tmp_path / 'external.db'}")
    await app.initialize()
    yield app
    if app._initialized:
        await app.shutdown()


async def test_send_to_workflow_direct_dict(app):
    @workflow
    async def external_direct(ctx: WorkflowContext) -> dict:
        await subscribe(ctx, "approval", mode="direct")
        msg = await receive(ctx, "approval")
        return msg.data

    instance_id = await external_direct.start()
    await wait_status(app, instance_id, "waiting_for_message")
    want = {"approved": True, "note": "lgtm"}
    await app.send_to_workflow(instance_id, "approval", want, metadata={"origin": "test"})
    instance = await wait_status(app, instance_id, "completed")
    assert output(instance) == want


async def test_send_to_workflow_direct_bytes(app):
    @workflow
    async def external_bytes(ctx: WorkflowContext) -> str:
        await subscribe(ctx, "approval-bytes", mode="direct")
        msg = await receive(ctx, "approval-bytes")
        return msg.data.hex()

    instance_id = await external_bytes.start()
    await wait_status(app, instance_id, "waiting_for_message")
    await app.send_to_workflow(instance_id, "approval-bytes", b"\xff\x00abc")
    instance = await wait_status(app, instance_id, "completed")
    assert output(instance) == b"\xff\x00abc".hex()


async def test_send_before_subscribe_is_in_direct_mailbox(app):
    @workflow
    async def external_before_subscribe(ctx: WorkflowContext) -> str:
        await subscribe(ctx, "gate.external", mode="direct")
        await receive(ctx, "gate.external")
        await subscribe(ctx, "approval-early", mode="direct")
        msg = await receive(ctx, "approval-early")
        return msg.data

    instance_id = await external_before_subscribe.start()
    await wait_status(app, instance_id, "waiting_for_message")
    await app.send_to_workflow(instance_id, "approval-early", "sent early")
    await app.send_to_workflow(instance_id, "gate.external", "open")
    instance = await wait_status(app, instance_id, "completed")
    assert output(instance) == "sent early"


async def test_publish_to_channel_broadcast(app):
    @workflow
    async def external_broadcast(ctx: WorkflowContext) -> str:
        await subscribe(ctx, "news-external", mode="broadcast")
        msg = await receive(ctx, "news-external")
        return msg.data

    ids = [await external_broadcast.start(), await external_broadcast.start()]
    for instance_id in ids:
        await wait_status(app, instance_id, "waiting_for_message")
    await app.publish_to_channel("news-external", "hello all")
    for instance_id in ids:
        instance = await wait_status(app, instance_id, "completed")
        assert output(instance) == "hello all"


async def test_direct_send_errors_store_nothing(app):
    @workflow
    async def external_immediate(ctx: WorkflowContext, action: str = "done") -> str:
        if action == "fail":
            raise RuntimeError("boom")
        return action

    @workflow
    async def external_wait(ctx: WorkflowContext) -> str:
        await subscribe(ctx, "never.external", mode="direct")
        msg = await receive(ctx, "never.external")
        return str(msg.data)

    completed_id = await external_immediate.start(action="done")
    await wait_status(app, completed_id, "completed")
    try:
        failed_id = await external_immediate.start(action="fail")
    except RuntimeError:
        failed_id = None
    if failed_id is None:
        # Start failed synchronously; find the failed instance by workflow name.
        async with app.storage.engine.connect() as conn:
            from sqlalchemy import text

            failed_id = (
                await conn.execute(
                    text(
                        "SELECT instance_id FROM workflow_instances "
                        "WHERE workflow_name='external_immediate' AND status='failed'"
                    )
                )
            ).scalar_one()
    else:
        await wait_status(app, failed_id, "failed")
    cancelled_id = await external_wait.start()
    await wait_status(app, cancelled_id, "waiting_for_message")
    assert await app.storage.cancel_instance(cancelled_id, "test")
    await wait_status(app, cancelled_id, "cancelled")

    cases = [
        ("missing.external", WorkflowNotFoundError),
        (completed_id, WorkflowAlreadyCompletedError),
        (failed_id, WorkflowAlreadyFailedError),
        (cancelled_id, WorkflowAlreadyCancelledError),
    ]
    for target, error_type in cases:
        with pytest.raises(error_type):
            await app.send_to_workflow(target, "approval-error", "x")
        assert await app.storage.channel_messages_after(f"approval-error:{target}", 0) == []


async def test_external_invalid_arguments_store_nothing(app):
    @workflow
    async def external_invalid_target(ctx: WorkflowContext) -> str:
        await subscribe(ctx, "never.invalid.args", mode="direct")
        msg = await receive(ctx, "never.invalid.args")
        return str(msg.data)

    instance_id = await external_invalid_target.start()
    await wait_status(app, instance_id, "waiting_for_message")
    with pytest.raises(InvalidArgumentError):
        await app.send_to_workflow(instance_id, "", "x")
    with pytest.raises(InvalidArgumentError):
        await app.send_to_workflow("", "approval", "x")
    with pytest.raises(InvalidArgumentError):
        await app.publish_to_channel("", "x")
    with pytest.raises(InvalidArgumentError):
        await app.publish_to_channel("bad-json", object())
    assert await app.storage.channel_messages_after("bad-json", 0) == []


async def test_external_send_app_not_running(tmp_path):
    app = EddaApp(service_name="external-off", db_url=f"sqlite:///{tmp_path / 'off.db'}")
    with pytest.raises(AppNotRunningError):
        await app.send_to_workflow("missing", "approval", "x")
    with pytest.raises(AppNotRunningError):
        await app.publish_to_channel("news", "x")
    await app.initialize()
    await app.shutdown()
    with pytest.raises(AppNotRunningError):
        await app.send_to_workflow("missing", "approval", "x")
    with pytest.raises(AppNotRunningError):
        await app.publish_to_channel("news", "x")
