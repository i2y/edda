"""Recorded history-size reads."""

import pytest

from edda import EddaApp, WorkflowContext, activity, get_history_stats, receive, subscribe, workflow
from tests.test_patching import output, wait_status


@pytest.fixture
async def app(tmp_path):
    app = EddaApp(service_name="stats-test", db_url=f"sqlite:///{tmp_path / 'stats.db'}")
    await app.initialize()
    yield app
    if app._initialized:
        await app.shutdown()


async def test_history_stats_counts_current_history(app):
    @activity
    async def hs_one(ctx: WorkflowContext) -> str:
        return "one"

    @workflow
    async def hs_counts(ctx: WorkflowContext) -> dict:
        at_start = await get_history_stats(ctx)
        await hs_one(ctx)
        after_one = await get_history_stats(ctx)
        return {"at_start": at_start.events, "after_one": after_one.events}

    instance_id = await hs_counts.start()
    instance = await wait_status(app, instance_id, "completed")
    assert output(instance) == {"at_start": 0, "after_one": 2}
    history = await app.storage.get_history(instance_id)
    stats_steps = [r for r in history if r["activity_id"].startswith("edda.history_stats")]
    assert len(stats_steps) == 2
    assert stats_steps[0]["event_data"]["result"] == {"events": 0, "bytes": 0}
    assert stats_steps[1]["event_data"]["result"]["events"] == 2
    assert stats_steps[1]["event_data"]["result"]["bytes"] > 0


async def test_history_stats_replay_returns_first_value(app):
    seen = []

    @workflow
    async def hs_replay(ctx: WorkflowContext) -> int:
        stats = await get_history_stats(ctx)
        seen.append(stats.events)
        await subscribe(ctx, "hs-resume", mode="direct")
        await receive(ctx, "hs-resume")
        return stats.events

    instance_id = await hs_replay.start()
    await wait_status(app, instance_id, "waiting_for_message")
    await app.send_to_workflow(instance_id, "hs-resume", "go")
    instance = await wait_status(app, instance_id, "completed")
    assert output(instance) == 0
    assert seen == [0, 0]
    history = await app.storage.get_history(instance_id)
    assert len([r for r in history if r["activity_id"].startswith("edda.history_stats")]) == 1


async def test_history_stats_recur_counts_current_iteration(app):
    @workflow
    async def hs_recur(ctx: WorkflowContext, iteration: int = 0) -> int:
        if iteration == 0:
            await get_history_stats(ctx)
            await ctx.recur(iteration=1)
        stats = await get_history_stats(ctx)
        return stats.events

    instance_id = await hs_recur.start(iteration=0)
    instance = await wait_status(app, instance_id, "completed")
    # Edda does not write a recur bootstrap history row; the fresh iteration
    # is empty before this stats step is read.
    assert output(instance) == 0


async def test_history_stats_inside_activity_reads_without_recording(app):
    inside = []

    @activity
    async def hs_probe(ctx: WorkflowContext) -> int:
        stats = await get_history_stats(ctx)
        inside.append(stats)
        return stats.events

    @workflow
    async def hs_body(ctx: WorkflowContext) -> int:
        await get_history_stats(ctx)
        return await hs_probe(ctx)

    instance_id = await hs_body.start()
    instance = await wait_status(app, instance_id, "completed")
    assert output(instance) == 1
    assert inside[0].events == 1
    assert inside[0].bytes > 0
    history = await app.storage.get_history(instance_id)
    assert len([r for r in history if r["activity_id"].startswith("edda.history_stats")]) == 1
