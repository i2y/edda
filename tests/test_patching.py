"""Patching (SEMANTICS §2b): changing workflow code while instances run."""

import asyncio

import pytest

from edda import EddaApp, WorkflowContext, activity, patched, receive, subscribe, workflow
from edda.exceptions import InvalidArgumentError


@pytest.fixture
async def app(tmp_path):
    app = EddaApp(service_name="patch-test", db_url=f"sqlite:///{tmp_path / 'patch.db'}")
    await app.initialize()
    yield app
    if app._initialized:
        await app.shutdown()


async def wait_status(app, instance_id, status, timeout=4.0):
    deadline = asyncio.get_running_loop().time() + timeout
    while asyncio.get_running_loop().time() < deadline:
        instance = await app.storage.get_instance(instance_id)
        if instance is not None and instance["status"] == status:
            return instance
        await asyncio.sleep(0.03)
    raise AssertionError(f"{instance_id} did not reach {status}")


def output(instance):
    return instance["output_data"]["result"]


def patch_markers(rows, patch_id=None):
    return [
        row
        for row in rows
        if row["event_type"] == "PatchMarker"
        and (patch_id is None or row["activity_id"] == f"edda.patch:{patch_id}")
    ]


async def test_patch_new_instance_marker_and_replay(app):
    runs = {"new": 0, "old": 0}

    @activity
    async def p1_new(ctx: WorkflowContext, value: str) -> str:
        runs["new"] += 1
        return "new"

    @activity
    async def p1_old(ctx: WorkflowContext, value: str) -> str:
        runs["old"] += 1
        return "old"

    @workflow
    async def p1_workflow(ctx: WorkflowContext) -> str:
        branch = "old"
        if await patched(ctx, "new-instance"):
            branch = "new"
            await p1_new(ctx, "x")
        else:
            await p1_old(ctx, "x")
        await subscribe(ctx, "p1-resume", mode="direct")
        msg = await receive(ctx, "p1-resume")
        return branch + ":" + msg.data

    instance_id = await p1_workflow.start()
    instance = await wait_status(app, instance_id, "waiting_for_message")
    assert runs == {"new": 1, "old": 0}

    history = await app.storage.get_history(instance_id)
    markers = patch_markers(history, "new-instance")
    assert len(markers) == 1
    assert markers[0]["activity_id"] == "edda.patch:new-instance"
    assert markers[0]["event_type"] == "PatchMarker"
    assert markers[0]["event_data"] == {"patch_id": "new-instance"}

    await app.send_to_workflow(instance_id, "p1-resume", "go")
    instance = await wait_status(app, instance_id, "completed")
    assert output(instance) == "new:go"
    assert runs == {"new": 1, "old": 0}
    assert len(patch_markers(await app.storage.get_history(instance_id), "new-instance")) == 1


async def test_patch_instance_past_call_keeps_old_branch(app):
    version = {"v": "old"}
    runs = {"a": 0, "b": 0, "c": 0}

    @activity
    async def p2_a(ctx: WorkflowContext) -> str:
        runs["a"] += 1
        return "a"

    @activity
    async def p2_b(ctx: WorkflowContext) -> str:
        runs["b"] += 1
        return "b"

    @activity
    async def p2_c(ctx: WorkflowContext) -> str:
        runs["c"] += 1
        return "c"

    @workflow
    async def p2_workflow(ctx: WorkflowContext) -> str:
        await p2_a(ctx)
        if version["v"] == "new" and await patched(ctx, "past-call"):
            await p2_c(ctx)
        await p2_b(ctx)
        await subscribe(ctx, "p2-resume", mode="direct")
        msg = await receive(ctx, "p2-resume")
        return "done:" + msg.data

    instance_id = await p2_workflow.start()
    await wait_status(app, instance_id, "waiting_for_message")
    version["v"] = "new"
    await app.send_to_workflow(instance_id, "p2-resume", "resume")
    instance = await wait_status(app, instance_id, "completed")
    assert output(instance) == "done:resume"
    assert runs == {"a": 1, "b": 1, "c": 0}
    assert patch_markers(await app.storage.get_history(instance_id), "past-call") == []


async def test_patch_stopped_before_call_sees_future_history(app):
    version = {"v": "old"}
    runs = {"a": 0, "c": 0, "d": 0}

    @activity
    async def p3_a(ctx: WorkflowContext) -> str:
        runs["a"] += 1
        return "a"

    @activity
    async def p3_c(ctx: WorkflowContext) -> str:
        runs["c"] += 1
        return "c"

    @activity
    async def p3_d(ctx: WorkflowContext) -> str:
        runs["d"] += 1
        return "d"

    @workflow
    async def p3_workflow(ctx: WorkflowContext) -> str:
        await p3_a(ctx)
        if version["v"] == "new" and await patched(ctx, "before-receive"):
            await p3_c(ctx)
        await subscribe(ctx, "p3-resume", mode="direct")
        await receive(ctx, "p3-resume")
        await p3_d(ctx)
        return "done"

    instance_id = await p3_workflow.start()
    await wait_status(app, instance_id, "waiting_for_message")
    version["v"] = "new"
    await app.send_to_workflow(instance_id, "p3-resume", "resume")
    instance = await wait_status(app, instance_id, "completed")
    assert output(instance) == "done"
    assert runs == {"a": 1, "c": 0, "d": 1}
    assert patch_markers(await app.storage.get_history(instance_id), "before-receive") == []


async def test_patch_same_id_is_memoized_with_one_marker(app):
    runs = {"new": 0, "old": 0}

    @activity
    async def p4_new(ctx: WorkflowContext) -> str:
        runs["new"] += 1
        return "new"

    @activity
    async def p4_old(ctx: WorkflowContext) -> str:
        runs["old"] += 1
        return "old"

    @workflow
    async def p4_workflow(ctx: WorkflowContext) -> str:
        first = await patched(ctx, "memo")
        second = await patched(ctx, "memo")
        assert first == second
        if first:
            await p4_new(ctx)
        else:
            await p4_old(ctx)
        return f"{first}/{second}"

    instance_id = await p4_workflow.start()
    instance = await wait_status(app, instance_id, "completed")
    assert output(instance) == "True/True"
    assert runs == {"new": 1, "old": 0}
    assert len(patch_markers(await app.storage.get_history(instance_id), "memo")) == 1


async def test_removed_patch_marker_does_not_answer_for_new_patch(app):
    version = {"v": "v1"}
    runs = {"a": 0, "c": 0, "old": 0}

    @activity
    async def p5_a(ctx: WorkflowContext) -> str:
        runs["a"] += 1
        return "a"

    @activity
    async def p5_c(ctx: WorkflowContext) -> str:
        runs["c"] += 1
        return "c"

    @activity
    async def p5_old(ctx: WorkflowContext) -> str:
        runs["old"] += 1
        return "old"

    @workflow
    async def p5_workflow(ctx: WorkflowContext) -> str:
        await p5_a(ctx)
        if version["v"] == "v1":
            assert await patched(ctx, "p1")
        await subscribe(ctx, "p5-resume", mode="direct")
        msg = await receive(ctx, "p5-resume")
        if version["v"] == "v2":
            branch = "old"
            if await patched(ctx, "p2"):
                branch = "new"
                await p5_c(ctx)
            else:
                await p5_old(ctx)
            return branch + ":" + msg.data
        return "unexpected"

    instance_id = await p5_workflow.start()
    await wait_status(app, instance_id, "waiting_for_message")
    assert len(patch_markers(await app.storage.get_history(instance_id), "p1")) == 1
    version["v"] = "v2"
    await app.send_to_workflow(instance_id, "p5-resume", "resume")
    instance = await wait_status(app, instance_id, "completed")
    assert output(instance) == "new:resume"
    assert runs == {"a": 1, "c": 1, "old": 0}
    history = await app.storage.get_history(instance_id)
    assert len(patch_markers(history, "p1")) == 1
    assert len(patch_markers(history, "p2")) == 1


def test_patch_decision_table():
    cases = [
        ({}, [], "p", True, True),
        ({"a": 10}, [], "p", False, False),
        ({"removed": 3, "current": 5}, ["current"], "p", True, True),
        ({"a": 10}, [], "p", False, False),
    ]
    for recorded, hits, patch_id, answer, write in cases:
        ctx = WorkflowContext("i", "w", None, "worker")  # type: ignore[arg-type]
        ctx._patch_recorded_seqs.update(recorded)
        ctx._patch_max_recorded_seq = max(recorded.values(), default=0)
        for hit in hits:
            ctx._patch_replayed_seq = max(ctx._patch_replayed_seq, ctx._patch_recorded_seqs[hit])
        assert ctx._patch_decide(patch_id) == (answer, write)

    ctx = WorkflowContext("i", "w", None, "worker")  # type: ignore[arg-type]
    ctx._patch_recorded_seqs["a"] = 1
    ctx._patch_max_recorded_seq = 1
    ctx._patch_markers.add("p")
    assert ctx._patch_decide("p") == (True, False)
    ctx = WorkflowContext("i", "w", None, "worker")  # type: ignore[arg-type]
    assert ctx._patch_decide("p") == (True, True)
    assert ctx._patch_decide("p") == (True, False)


async def test_patch_inside_activity_answers_true_without_marker(app):
    answers = []

    @activity
    async def p7_probe(ctx: WorkflowContext) -> bool:
        answers.append(await patched(ctx, "inside-activity"))
        return answers[-1]

    @workflow
    async def p7_workflow(ctx: WorkflowContext) -> str:
        assert await p7_probe(ctx)
        return "done"

    instance_id = await p7_workflow.start()
    instance = await wait_status(app, instance_id, "completed")
    assert output(instance) == "done"
    assert answers == [True]
    assert patch_markers(await app.storage.get_history(instance_id), "inside-activity") == []


async def test_patch_recur_starts_fresh(app):
    version = {"v": "old"}
    runs = {"a": 0, "old": 0, "next": 0}

    @activity
    async def p8_a(ctx: WorkflowContext) -> str:
        runs["a"] += 1
        return "a"

    @activity
    async def p8_old(ctx: WorkflowContext) -> str:
        runs["old"] += 1
        return "old"

    @activity
    async def p8_next(ctx: WorkflowContext) -> str:
        runs["next"] += 1
        return "next"

    @workflow
    async def p8_workflow(ctx: WorkflowContext, iteration: int = 0, branch: str = "none") -> str:
        if iteration > 0:
            if not await patched(ctx, "recur-patch"):
                return "false:" + branch
            await p8_next(ctx)
            return "true:" + branch
        await p8_a(ctx)
        if version["v"] == "new":
            if await patched(ctx, "recur-patch"):
                branch = "new"
            else:
                branch = "old"
                await p8_old(ctx)
        await subscribe(ctx, "p8-resume", mode="direct")
        await receive(ctx, "p8-resume")
        await ctx.recur(iteration=iteration + 1, branch=branch)
        return "unreachable"

    instance_id = await p8_workflow.start(iteration=0)
    await wait_status(app, instance_id, "waiting_for_message")
    version["v"] = "new"
    await app.send_to_workflow(instance_id, "p8-resume", "resume")
    instance = await wait_status(app, instance_id, "completed")
    assert output(instance) == "true:old"
    assert runs == {"a": 1, "old": 1, "next": 1}
    assert len(patch_markers(await app.storage.get_history(instance_id), "recur-patch")) == 1


async def test_patch_marker_write_failure_aborts_run(app, monkeypatch):
    original = app.storage.append_history

    async def fail_marker(instance_id, activity_id, event_type, event_data, lock_id=None):
        if event_type == "PatchMarker":
            raise RuntimeError("append failed")
        return await original(instance_id, activity_id, event_type, event_data, lock_id=lock_id)

    monkeypatch.setattr(app.storage, "append_history", fail_marker)

    @workflow
    async def p9_workflow(ctx: WorkflowContext) -> str:
        assert await patched(ctx, "append-fails")
        assert await patched(ctx, "append-fails")
        return "must not commit"

    instance_id = await p9_workflow.start()
    await asyncio.sleep(0.1)
    instance = await app.storage.get_instance(instance_id)
    assert instance["status"] == "running"
    assert instance["output_data"] is None
    assert patch_markers(await app.storage.get_history(instance_id), "append-fails") == []


@pytest.mark.parametrize("patch_id", ["", "x" * 201])
async def test_patch_invalid_id_raises_and_writes_nothing(app, patch_id):
    @workflow
    async def p10_workflow(ctx: WorkflowContext) -> str:
        try:
            await patched(ctx, patch_id)
        except InvalidArgumentError:
            return "invalid"
        return "valid"

    instance_id = await p10_workflow.start()
    instance = await wait_status(app, instance_id, "completed")
    assert output(instance) == "invalid"
    assert patch_markers(await app.storage.get_history(instance_id)) == []
