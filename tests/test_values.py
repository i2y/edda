"""Actor values published for readers outside workflows."""

import asyncio
import json

import pytest
from sqlalchemy import text

from edda import (
    EddaApp,
    WorkflowContext,
    activity,
    receive,
    set_value,
    subscribe,
    workflow,
)
from edda.exceptions import (
    AppNotRunningError,
    InvalidArgumentError,
    WorkflowNotFoundError,
)
from edda.retry import RetryPolicy
from edda.values import value_path
from tests.test_patching import output, wait_status


@pytest.fixture
async def app(tmp_path):
    app = EddaApp(service_name="values-test", db_url=f"sqlite:///{tmp_path / 'values.db'}")
    await app.initialize()
    yield app
    if app._initialized:
        await app.shutdown()


async def test_set_and_get_value_across_states(app):
    @workflow
    async def values_two_writes(ctx: WorkflowContext) -> str:
        await set_value(ctx, "progress", "first")
        await subscribe(ctx, "values-release", mode="direct")
        await receive(ctx, "values-release")
        await set_value(ctx, "progress", "second")
        return "done"

    instance_id = await values_two_writes.start()

    deadline = asyncio.get_running_loop().time() + 3
    while asyncio.get_running_loop().time() < deadline:
        if await app.get_value(instance_id, "progress") == "first":
            break
        await asyncio.sleep(0.03)
    else:
        raise AssertionError("first value was not readable while waiting")

    await app.send_to_workflow(instance_id, "values-release", "go")
    instance = await wait_status(app, instance_id, "completed")
    assert output(instance) == "done"
    assert await app.get_value(instance_id, "progress") == "second"


async def test_set_value_replay_does_not_write_again(app):
    @workflow
    async def values_write_once(ctx: WorkflowContext) -> str:
        await set_value(ctx, "progress", "written")
        await subscribe(ctx, "values-replay-release", mode="direct")
        await receive(ctx, "values-replay-release")
        return "done"

    instance_id = await values_write_once.start()
    path = value_path(instance_id, "progress")
    assert path == f"/actor/{instance_id}/.durax/values/progress"

    deadline = asyncio.get_running_loop().time() + 3
    while asyncio.get_running_loop().time() < deadline:
        obj = await app.storage.fs_get(path)
        if obj is not None and obj["version"] == 1:
            break
        await asyncio.sleep(0.03)
    assert obj is not None
    assert obj["data"] == b'"written"'

    await app.send_to_workflow(instance_id, "values-replay-release", "go")
    await wait_status(app, instance_id, "completed")
    obj = await app.storage.fs_get(path)
    assert obj is not None and obj["version"] == 1


async def test_set_value_survives_recur(app):
    @workflow
    async def values_recur(ctx: WorkflowContext, iteration: int = 0) -> str:
        if iteration == 0:
            await set_value(ctx, "carried", "across-recur")
            await ctx.recur(iteration=1)
        return "done"

    instance_id = await values_recur.start(iteration=0)
    await wait_status(app, instance_id, "completed")
    assert await app.get_value(instance_id, "carried") == "across-recur"


async def test_set_value_inside_activity_rolls_back(app):
    @activity(retry_policy=RetryPolicy(max_attempts=1))
    async def values_set_then_fail(ctx: WorkflowContext) -> None:
        await set_value(ctx, "activity", "written")
        raise RuntimeError("fail after setting the value")

    @workflow
    async def values_activity_rollback(ctx: WorkflowContext) -> str:
        try:
            await values_set_then_fail(ctx)
        except Exception:
            return "activity failed"
        return "unexpected success"

    instance_id = await values_activity_rollback.start()
    await wait_status(app, instance_id, "completed", timeout=5)
    assert await app.get_value(instance_id, "activity", "missing") == "missing"


async def test_set_value_invalid_arguments_are_kernel_errors(app):
    @workflow
    async def values_invalid(ctx: WorkflowContext) -> str:
        try:
            await set_value(ctx, "bad/key", "x")
        except InvalidArgumentError:
            pass
        else:
            raise AssertionError("slash key accepted")
        try:
            await set_value(ctx, "unserializable", object())
        except InvalidArgumentError:
            pass
        else:
            raise AssertionError("unserializable value accepted")
        return "invalid-ok"

    instance_id = await values_invalid.start()
    instance = await wait_status(app, instance_id, "completed")
    assert output(instance) == "invalid-ok"


async def test_get_value_errors_and_default(app):
    @workflow
    async def values_get_errors(ctx: WorkflowContext) -> str:
        await set_value(ctx, "string-value", "text")
        return "done"

    instance_id = await values_get_errors.start()
    await wait_status(app, instance_id, "completed")
    assert await app.get_value(instance_id, "never-set") is None
    assert await app.get_value(instance_id, "never-set", "fallback") == "fallback"
    with pytest.raises(WorkflowNotFoundError):
        await app.get_value("missing.values", "string-value")
    with pytest.raises(InvalidArgumentError):
        await app.get_value("", "string-value")
    for key in ["", "bad/key", "x" * 201]:
        with pytest.raises(InvalidArgumentError):
            await app.get_value(instance_id, key)


async def test_get_value_app_not_running(tmp_path):
    app = EddaApp(service_name="values-off", db_url=f"sqlite:///{tmp_path / 'off.db'}")
    with pytest.raises(AppNotRunningError):
        await app.get_value("missing", "key")
    await app.initialize()
    await app.shutdown()
    with pytest.raises(AppNotRunningError):
        await app.get_value("missing", "key")


async def test_interop_reads_romancy_shaped_value_file(app):
    """A hand-written file at the shared path decodes as a value."""

    @workflow
    async def values_interop_target(ctx: WorkflowContext) -> str:
        return "done"

    instance_id = await values_interop_target.start()
    await wait_status(app, instance_id, "completed")
    path = f"/actor/{instance_id}/.durax/values/progress"
    async with app.storage.engine.begin() as conn:
        await conn.execute(
            text("INSERT INTO actor_fs (path, owner, data, version) VALUES (:p, :o, :d, 1)"),
            {"p": path, "o": instance_id, "d": b'{"percent":42,"note":"done"}'},
        )
    assert await app.get_value(instance_id, "progress") == {"percent": 42, "note": "done"}


def test_values_golden_path_and_json_bytes():
    assert value_path("instance-1", "progress") == "/actor/instance-1/.durax/values/progress"
    assert json.dumps({"a": 1}, separators=(",", ":")).encode() == b'{"a":1}'
