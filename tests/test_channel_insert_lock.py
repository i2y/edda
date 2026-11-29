"""
The ids of one channel commit in id order (SEMANTICS §3, §9).

On PostgreSQL and MySQL a channel_messages id is assigned when the row is
inserted, and transactions commit in any order: were transaction A to take
id 5 and B id 6 on one channel, B to commit, a reader to move its position
past 6, and A to commit then, 5 would never be read. So every insert into
channel_messages takes the channel's insert lock in its transaction (an
insert outside one runs in a short transaction of its own) and keeps it
until the transaction ends. Two transactions that publish to two channels
in opposite orders can deadlock: the database aborts one, and an activity
attempt it aborts runs again in a new transaction, without counting a retry.
"""

import asyncio
import uuid
from collections.abc import Awaitable, Callable
from contextlib import suppress
from typing import Any

import pytest
from sqlalchemy import event, text
from sqlalchemy.exc import OperationalError

from edda.activity import activity
from edda.channels import publish
from edda.context import WorkflowContext
from edda.exceptions import RetryExhaustedError
from edda.locking import new_lock_identity
from edda.replay import ReplayEngine
from edda.retry import RetryPolicy
from edda.storage.sqlalchemy_storage import is_write_conflict

pytestmark = pytest.mark.multidb

# How long an insert may run before the test takes it to wait for an open
# transaction.
BLOCKED_FOR = 0.3


def _skip_on_sqlite(storage: Any, reason: str) -> None:
    if storage.engine.dialect.name == "sqlite":
        pytest.skip(reason)


class TxTask:
    """An open storage transaction. edda keeps the transaction of an asyncio
    task in a ContextVar, so each one runs in a task of its own; do() runs a
    coroutine function in it."""

    def __init__(self, storage: Any) -> None:
        self.storage = storage
        self._queue: asyncio.Queue[tuple[Callable[[], Awaitable[Any]], asyncio.Future[Any]]] = (
            asyncio.Queue()
        )
        self._task = asyncio.create_task(self._serve())

    async def _serve(self) -> None:
        await self.storage.begin_transaction()
        try:
            while True:
                fn, future = await self._queue.get()
                try:
                    result = await fn()
                except Exception as error:
                    if not future.done():
                        future.set_exception(error)
                else:
                    if not future.done():
                        future.set_result(result)
        finally:
            if self.storage.in_transaction():
                await self.storage.rollback_transaction()

    def start(self, fn: Callable[[], Awaitable[Any]]) -> "asyncio.Future[Any]":
        future: asyncio.Future[Any] = asyncio.get_running_loop().create_future()
        self._queue.put_nowait((fn, future))
        return future

    async def do(self, fn: Callable[[], Awaitable[Any]]) -> Any:
        return await asyncio.wait_for(self.start(fn), 30)

    async def commit(self) -> None:
        await self.do(self.storage.commit_transaction)

    async def close(self) -> None:
        self._task.cancel()
        with suppress(asyncio.CancelledError):
            await self._task


async def _messages(storage: Any, channel: str) -> list[Any]:
    async with storage.engine.connect() as conn:
        rows = await conn.execute(
            text("SELECT data FROM channel_messages WHERE channel = :c ORDER BY id"), {"c": channel}
        )
        return [row[0] for row in rows]


# =============================================================================
# A reader never passes a message that commits later
# =============================================================================


class ChannelTx:
    """A transaction that inserts into one channel."""

    insert: Callable[[str], Awaitable[None]]
    commit: Callable[[], Awaitable[None]]
    close: Callable[[], Awaitable[None]]


async def publish_tx(storage: Any, channel: str) -> ChannelTx:
    """Inserts with publish_to_channel, in a storage transaction."""
    tx = TxTask(storage)
    handle = ChannelTx()

    async def insert(data: str) -> None:
        await tx.do(lambda: storage.publish_to_channel(channel, data, {}))

    handle.insert, handle.commit, handle.close = insert, tx.commit, tx.close
    return handle


async def plain_insert_tx(storage: Any, channel: str) -> ChannelTx:
    """Inserts with a plain INSERT and no insert lock, as every insert did
    before the lock."""
    conn = await storage.engine.connect()
    await conn.begin()
    handle = ChannelTx()

    async def insert(data: str) -> None:
        await conn.execute(
            text(
                "INSERT INTO channel_messages (channel, message_id, data_type, data) "
                "VALUES (:c, :m, 'json', :d)"
            ),
            {"c": channel, "m": str(uuid.uuid4()), "d": f'"{data}"'},
        )

    async def commit() -> None:
        await conn.commit()

    handle.insert, handle.commit, handle.close = insert, commit, conn.close
    return handle


async def _take_pending(storage: Any, instance_id: str, channel: str) -> list[Any]:
    """Take what is pending for instance_id on a broadcast channel, as receive
    does, moving the cursor past each message."""
    took = []
    for message in await storage.get_pending_channel_messages(instance_id, channel):
        await storage.update_delivery_cursor(channel, instance_id, message["id"])
        took.append(message["data"])
    return took


Poll = Callable[[], Awaitable[list[Any]]]


def cursor_reader(direct: bool) -> Callable[..., Awaitable[tuple[str, Poll]]]:
    """A broadcast subscription, or (direct) the instance's own direct
    channel, a mailbox whose cursor starts at 0."""

    async def start(storage: Any, create: Any, base: str) -> tuple[str, Poll]:
        instance_id = await create(f"{base}-sub", "wf", {})
        channel = f"{base}:{instance_id}" if direct else base
        await storage.subscribe_to_channel(instance_id, channel, "broadcast")
        return channel, lambda: _take_pending(storage, instance_id, channel)

    return start


async def waiter_reader(storage: Any, create: Any, base: str) -> tuple[str, Poll]:
    """The instance waits in a receive, and a poll is the wake a publish makes
    (deliver_channel_message). The woken run takes what else is pending and
    waits again."""
    instance_id = await create(f"{base}-waiter", "wf", {})
    channel = base
    await storage.subscribe_to_channel(instance_id, channel, "broadcast")
    waits = 0

    async def wait() -> None:
        nonlocal waits
        waits += 1
        lock_id = new_lock_identity("run")
        assert await storage.try_acquire_lock(instance_id, lock_id)
        registered = await storage.register_channel_receive_and_release_lock(
            instance_id, lock_id, channel, f"receive_{channel}:{waits}"
        )
        assert registered is True

    await wait()

    async def poll() -> list[Any]:
        took: list[Any] = []
        while True:
            delivered = await storage.deliver_channel_message(
                instance_id, channel, "", None, {}, new_lock_identity("waker")
            )
            if delivered is None:
                return took
            [record] = [
                h["event_data"]
                for h in await storage.get_history(instance_id)
                if h["activity_id"] == delivered["activity_id"]
            ]
            took.append(record["data"])
            lock_id = new_lock_identity("run")
            assert await storage.try_acquire_lock(instance_id, lock_id)
            took += await _take_pending(storage, instance_id, channel)
            await storage.release_lock(instance_id, lock_id)
            await wait()

    return channel, poll


async def late_subscriber(storage: Any, create: Any, base: str) -> tuple[str, Poll]:
    """Subscribes at its first poll, in the middle of the race: its cursor
    starts at the channel's latest message."""
    instance_id = await create(f"{base}-late", "wf", {})
    subscribed = False

    async def poll() -> list[Any]:
        nonlocal subscribed
        if not subscribed:
            await storage.subscribe_to_channel(instance_id, base, "broadcast")
            subscribed = True
        return await _take_pending(storage, instance_id, base)

    return base, poll


async def after_reader(storage: Any, create: Any, base: str) -> tuple[str, Poll]:
    """Reads by row id, as a read_channel_after caller does, keeping the id
    of the last message it read."""
    last = 0

    async def poll() -> list[Any]:
        nonlocal last
        took = []
        for message in await storage.channel_messages_after(base, last):
            took.append(message["data"].strip('"'))
            last = message["id"]
        return took

    return base, poll


async def competing_reader(storage: Any, create: Any, base: str) -> tuple[str, Poll]:
    """Claims and consumes messages as a competing receive does."""
    instance_id = await create(f"{base}-worker", "wf", {})
    await storage.subscribe_to_channel(instance_id, base, "competing")

    async def poll() -> list[Any]:
        took = []
        for message in await storage.get_pending_channel_messages(instance_id, base):
            if await storage.claim_channel_message(message["message_id"], instance_id):
                took.append(message["data"])
                await storage.delete_channel_message(message["message_id"])
        return took

    return base, poll


# (name, start, what the reader takes when the inserts take no lock)
READERS = [
    ("broadcast cursor", cursor_reader(False), ["b"]),
    ("mailbox", cursor_reader(True), ["b"]),
    ("delivery to a waiter", waiter_reader, ["b"]),
    # It subscribes after B's commit and A's message commits after that, so
    # it should get a. Its cursor starts past a.
    ("subscription start", late_subscriber, []),
    ("read after id", after_reader, ["b"]),
    # Claims, not a position: nothing is lost, in commit order.
    ("competing", competing_reader, ["b", "a"]),
]


async def _late_commit(
    storage: Any, create: Any, open_tx: Any, start: Any, base: str
) -> tuple[list[Any], bool]:
    """A inserts "a" and stays open; B opens, inserts "b" and commits. The
    reader polls while A is open (after B's commit, unless B waits for A),
    and once more after both committed. Returns what the reader took and
    whether B waited for A."""
    channel, poll = await start(storage, create, base)
    a = await open_tx(storage, channel)
    b = await open_tx(storage, channel)
    try:
        await a.insert("a")

        async def run_b() -> None:
            await b.insert("b")
            await b.commit()

        b_done = asyncio.ensure_future(run_b())
        try:
            await asyncio.wait_for(asyncio.shield(b_done), BLOCKED_FOR)
            b_waited = False
        except TimeoutError:
            b_waited = True

        took = await poll()
        await a.commit()
        await asyncio.wait_for(b_done, 10)
        return took + await poll(), b_waited
    finally:
        await a.close()
        await b.close()


@pytest.mark.parametrize(("name", "start", "unlocked"), READERS, ids=[r[0] for r in READERS])
async def test_a_reader_never_passes_a_message_that_commits_later(
    sqlite_storage, create_test_instance, name, start, unlocked
):
    _skip_on_sqlite(sqlite_storage, "SQLite takes no insert lock: one connection writes at a time")
    took, b_waited = await _late_commit(
        sqlite_storage, create_test_instance, publish_tx, start, "late"
    )

    assert b_waited, "B inserted into the channel while A, which inserted first, was open"
    assert took == ["a", "b"], "each message once and in id order"


@pytest.mark.parametrize(("name", "start", "unlocked"), READERS, ids=[r[0] for r in READERS])
async def test_without_the_insert_lock_a_reader_passes_a_message_that_commits_later(
    sqlite_storage, create_test_instance, name, start, unlocked
):
    """The control: inserts that take no lock, as before the lock. Every
    reader that keeps a position loses a."""
    _skip_on_sqlite(sqlite_storage, "SQLite has one writer: B waits for A without any lock")
    took, b_waited = await _late_commit(
        sqlite_storage, create_test_instance, plain_insert_tx, start, "plain"
    )

    assert not b_waited
    assert took == unlocked


# =============================================================================
# Every insert path takes the lock, and it is the lock the other runtimes take
# =============================================================================


async def _publish_in_a_transaction(storage: Any, base: str) -> None:
    await storage.begin_transaction()
    try:
        await storage.publish_to_channel(f"{base}:tasks", "next", {})
    except BaseException:
        await storage.rollback_transaction()
        raise
    await storage.commit_transaction()


async def _setup_claim(storage: Any, create: Any, base: str) -> None:
    await storage.post_task(f"{base}-open", base, "{}")


async def _claim(storage: Any, base: str) -> None:
    assert await storage.claim_task(base, f"{base}-claimant") is not None


async def _setup_complete(storage: Any, create: Any, base: str) -> None:
    await storage.post_task(f"{base}-claimed", base, "{}")
    assert await storage.claim_task(base, f"{base}-claimant") is not None


async def _complete(storage: Any, base: str) -> None:
    await storage.complete_task(f"{base}-claimed", f"{base}-claimant", '"ok"', False)


async def _setup_down(storage: Any, create: Any, base: str) -> None:
    watcher = await create(f"{base}-watcher", "wf", {})
    target = await create(f"{base}-target", "wf", {})
    await storage.monitor_actor(watcher, target, f"{base}:tasks")
    async with storage.engine.begin() as conn:
        await conn.execute(
            text("UPDATE workflow_instances SET status = 'completed' WHERE instance_id = :i"),
            {"i": target},
        )


async def _down(storage: Any, base: str) -> None:
    assert await storage.emit_actor_down_for_terminated() == 1


HOLDERS: list[tuple[str, Callable[[Any, str], Awaitable[Any]]]] = [
    ("publish", lambda s, base: s.publish_to_channel(f"{base}:tasks", "held", {})),
    ("binary publish", lambda s, base: s.publish_to_channel(f"{base}:tasks", b"\xff\x00", {})),
    ("task notice", lambda s, base: s.post_task(f"{base}-held", base, "{}")),
]

INSERTERS: list[tuple[str, Any, Callable[[Any, str], Awaitable[Any]]]] = [
    ("publish", None, lambda s, base: s.publish_to_channel(f"{base}:tasks", "next", {})),
    ("binary publish", None, lambda s, base: s.publish_to_channel(f"{base}:tasks", b"\x01", {})),
    ("publish in a transaction", None, _publish_in_a_transaction),
    ("task notice of a post", None, lambda s, base: s.post_task(f"{base}-next", base, "{}")),
    ("task notice of a claim", _setup_claim, _claim),
    ("task notice of a completion", _setup_complete, _complete),
    ("DOWN", _setup_down, _down),
]

PAIRS = [(holder, INSERTERS[0]) for holder in HOLDERS] + [
    (HOLDERS[0], inserter) for inserter in INSERTERS[1:]
]


@pytest.mark.parametrize(
    ("holder", "inserter"), PAIRS, ids=[f"{h[0]} then {i[0]}" for h, i in PAIRS]
)
async def test_every_insert_waits_for_an_open_inserter_of_its_channel(
    sqlite_storage, create_test_instance, holder, inserter
):
    _skip_on_sqlite(sqlite_storage, "SQLite takes no insert lock: one connection writes at a time")
    base = "ins"
    holder_name, hold = holder
    inserter_name, setup, insert = inserter
    if setup is not None:
        await setup(sqlite_storage, create_test_instance, base)
    before = len(await _messages(sqlite_storage, f"{base}:tasks"))

    tx = TxTask(sqlite_storage)
    try:
        await tx.do(lambda: hold(sqlite_storage, base))
        inserting = asyncio.ensure_future(insert(sqlite_storage, base))
        done, _ = await asyncio.wait({inserting}, timeout=BLOCKED_FOR)
        assert not done, (
            f"the {inserter_name} ended while a transaction that inserted into its channel "
            f"({holder_name}) was open"
        )
        await tx.commit()
        await asyncio.wait_for(inserting, 10)
    finally:
        await tx.close()

    # The held message was inserted first, and has the smaller id.
    async with sqlite_storage.engine.connect() as conn:
        rows = (
            await conn.execute(
                text(
                    "SELECT data, data_binary FROM channel_messages WHERE channel = :c ORDER BY id"
                ),
                {"c": f"{base}:tasks"},
            )
        ).all()
    assert len(rows) == before + 2
    held = rows[before]
    if holder_name == "task notice":
        assert '"task_posted"' in held[0] and f"{base}-held" in held[0]
    elif holder_name == "binary publish":
        assert bytes(held[1]) == b"\xff\x00"
    else:
        assert held[0] == '"held"'


async def test_the_insert_lock_is_the_lock_every_runtime_takes(sqlite_storage):
    """Romancy and shikibu take the insert lock of a channel with the same SQL
    on a shared database: on PostgreSQL the advisory lock whose key the
    server computes from 'durax:channel:' and the channel name, on MySQL the
    channel's row of channel_publish_locks."""
    _skip_on_sqlite(sqlite_storage, "SQLite takes no insert lock")
    storage = sqlite_storage
    dialect = storage.engine.dialect.name

    async def held_by_another_transaction() -> bool:
        async with storage.engine.connect() as conn, conn.begin():
            if dialect == "postgresql":
                taken = await conn.execute(
                    text(
                        "SELECT pg_try_advisory_xact_lock("
                        "hashtextextended('durax:channel:' || CAST(:c AS text), 0))"
                    ),
                    {"c": "shared"},
                )
                return not taken.scalar_one()
            try:
                row = await conn.execute(
                    text(
                        "SELECT channel FROM channel_publish_locks WHERE channel = :c "
                        "FOR UPDATE NOWAIT"
                    ),
                    {"c": "shared"},
                )
            except OperationalError as error:
                assert error.orig.args[0] == 3572  # ER_LOCK_NOWAIT
                return True
            assert row.scalar_one() == "shared"
            return False

    tx = TxTask(storage)
    try:
        await tx.do(lambda: storage.publish_to_channel("shared", 1, {}))
        assert await held_by_another_transaction()
        await tx.commit()
    finally:
        await tx.close()
    assert not await held_by_another_transaction()


# =============================================================================
# Deadlocks
# =============================================================================


async def test_two_publishers_in_opposite_orders_deadlock_and_one_goes_on(sqlite_storage):
    """The database aborts one of the two, with an error that
    is_write_conflict recognizes, and the other goes on once the victim has
    ended. The victim's transaction is over: a later publish in it fails with
    the same error, so does ctx.session, nothing it ran after the deadlock
    commits, and its commit is refused."""
    _skip_on_sqlite(
        sqlite_storage, "SQLite takes no insert lock, and its one writer cannot deadlock"
    )
    storage = sqlite_storage
    channels = ("dl-x", "dl-y")
    txs = (TxTask(storage), TxTask(storage))

    async def session() -> Any:
        return storage._get_session_for_operation()

    async def conflict() -> BaseException | None:
        return storage.transaction_conflict()

    async def in_transaction() -> bool:
        return storage.in_transaction()

    try:
        for i, tx in enumerate(txs):
            await tx.do(lambda i=i: storage.publish_to_channel(channels[i], 1, {}))
        # The session each transaction runs on, as an activity body that
        # keeps ctx.session would hold it.
        sessions = [await tx.do(session) for tx in txs]
        second = [
            tx.start(lambda i=i: storage.publish_to_channel(channels[1 - i], 2, {}))
            for i, tx in enumerate(txs)
        ]
        results = await asyncio.wait_for(asyncio.gather(*second, return_exceptions=True), 30)

        failed = [i for i, result in enumerate(results) if isinstance(result, BaseException)]
        assert len(failed) == 1, f"want exactly one deadlock victim, got {results}"
        victim, survivor = failed[0], 1 - failed[0]
        deadlock = results[victim]
        assert is_write_conflict(deadlock), repr(deadlock)
        assert await txs[victim].do(conflict) is deadlock

        # The victim's transaction is over.
        with pytest.raises(Exception) as later:
            await txs[victim].do(lambda: storage.publish_to_channel("dl-z", 3, {}))
        assert later.value is deadlock
        with pytest.raises(Exception) as fresh_session:
            await txs[victim].do(session)
        assert fresh_session.value is deadlock

        async def statement_of_its_own() -> None:
            # On MySQL the server rolled the transaction back, and a
            # statement on the connection would begin a new one.
            await sessions[victim].execute(
                text(
                    "INSERT INTO channel_messages (channel, message_id, data_type, data) "
                    "VALUES ('dl-z', :m, 'json', '4')"
                ),
                {"m": str(uuid.uuid4())},
            )

        await txs[victim].do(statement_of_its_own)
        with pytest.raises(Exception) as refused:
            await txs[victim].commit()
        assert refused.value is deadlock
        await txs[victim].do(storage.rollback_transaction)
        assert not await txs[victim].do(in_transaction)

        await txs[survivor].commit()
    finally:
        for tx in txs:
            await tx.close()

    assert await _messages(storage, "dl-x") == ["1" if survivor == 0 else "2"]
    assert await _messages(storage, "dl-y") == ["2" if survivor == 0 else "1"]
    assert await _messages(storage, "dl-z") == [], "the victim wrote after the deadlock"


def _deadlock_error(dialect: str) -> Exception:
    """A deadlock as the driver reports it."""
    if dialect == "postgresql":
        import asyncpg

        return asyncpg.exceptions.DeadlockDetectedError("deadlock detected")
    import pymysql

    return pymysql.err.OperationalError(
        1213, "Deadlock found when trying to get lock; try restarting transaction"
    )


@pytest.mark.parametrize("dialect", ["postgresql", "mysql"])
def test_a_deadlock_is_a_write_conflict(dialect):
    error = _deadlock_error(dialect)
    assert is_write_conflict(error)
    # As SQLAlchemy raises it, wrapping the driver's error.
    assert is_write_conflict(OperationalError("SELECT 1", {}, error))
    # Chained by code that handled it.
    try:
        try:
            raise error
        except Exception as caught:
            raise RuntimeError("publish failed") from caught
    except RuntimeError as wrapped:
        assert is_write_conflict(wrapped)


def test_other_errors_are_not_write_conflicts():
    import asyncpg
    import pymysql

    assert not is_write_conflict(pymysql.err.OperationalError(1205, "Lock wait timeout exceeded"))
    assert not is_write_conflict(pymysql.err.IntegrityError(1062, "Duplicate entry"))
    assert not is_write_conflict(RuntimeError(1213))
    assert not is_write_conflict(asyncpg.exceptions.UniqueViolationError("duplicate key"))
    assert not is_write_conflict(asyncpg.exceptions.SerializationError("could not serialize"))


async def test_an_attempt_that_loses_a_deadlock_runs_again_without_a_retry(sqlite_storage):
    """The restart is not a retry: the policy here allows none."""
    dialect = sqlite_storage.engine.dialect.name
    if dialect == "sqlite":
        pytest.skip("SQLite reports no deadlocks (its write conflicts: test_sqlite_conflicts.py)")
    runs: list[int] = []

    @activity(retry_policy=RetryPolicy(max_attempts=1))
    async def victim(ctx: WorkflowContext) -> int:
        runs.append(1)
        if len(runs) == 1:
            raise _deadlock_error(dialect)
        return len(runs)

    async def workflow(ctx: WorkflowContext) -> int:
        return await victim(ctx)

    engine = ReplayEngine(storage=sqlite_storage, service_name="dl", worker_id="dl-worker")
    instance_id = await engine.start_workflow("deadlock_victim", workflow, {})

    instance = await sqlite_storage.get_instance(instance_id)
    assert instance["status"] == "completed"
    assert instance["output_data"]["result"] == 2
    assert len(runs) == 2
    completed = [
        h
        for h in await sqlite_storage.get_history(instance_id)
        if h["event_type"] == "ActivityCompleted"
    ]
    assert len(completed) == 1
    assert "retry_metadata" not in completed[0]["event_data"]


async def test_a_deadlock_that_never_clears_stops_after_ten_restarts(sqlite_storage):
    dialect = sqlite_storage.engine.dialect.name
    if dialect == "sqlite":
        pytest.skip("SQLite reports no deadlocks (its write conflicts: test_sqlite_conflicts.py)")
    runs: list[int] = []

    @activity(retry_policy=RetryPolicy(max_attempts=1))
    async def always_loses(ctx: WorkflowContext) -> None:
        runs.append(1)
        raise _deadlock_error(dialect)

    async def workflow(ctx: WorkflowContext) -> None:
        await always_loses(ctx)

    engine = ReplayEngine(storage=sqlite_storage, service_name="dl", worker_id="dl-worker")
    with pytest.raises(RetryExhaustedError) as raised:
        await engine.start_workflow("deadlock_forever", workflow, {})
    assert is_write_conflict(raised.value)
    assert len(runs) == 11


async def test_an_attempt_whose_body_swallows_a_lost_deadlock_runs_again(sqlite_storage):
    """A channel insert that loses a deadlock ends the attempt's transaction,
    whether or not the body passes the error on: on MySQL the server rolled
    the transaction back, and what the body ran after the error would
    otherwise commit with the activity's result."""
    _skip_on_sqlite(sqlite_storage, "SQLite reports no deadlocks")
    storage = sqlite_storage
    dialect = storage.engine.dialect.name
    inserts: list[str] = []

    def lose_the_first_publish(conn, cursor, statement, parameters, context, executemany):
        values = parameters.values() if isinstance(parameters, dict) else parameters
        if statement.lstrip().startswith("INSERT INTO channel_messages") and "swallowed" in values:
            inserts.append(statement)
            if len(inserts) == 1:
                raise _deadlock_error(dialect)

    runs: list[int] = []

    @activity(retry_policy=RetryPolicy(max_attempts=1))
    async def publishes(ctx: WorkflowContext) -> int:
        runs.append(1)
        with suppress(Exception):  # the body goes on as if the publish had worked
            await publish(ctx, "swallowed", {"run": len(runs)})
        await ctx.session.execute(
            text(
                "INSERT INTO channel_messages (channel, message_id, data_type, data) "
                "VALUES ('swallowed-after', :m, 'json', :d)"
            ),
            {"m": str(uuid.uuid4()), "d": str(len(runs))},
        )
        return len(runs)

    async def workflow(ctx: WorkflowContext) -> int:
        return await publishes(ctx)

    sync_engine = storage.engine.sync_engine
    event.listen(sync_engine, "before_cursor_execute", lose_the_first_publish)
    try:
        engine = ReplayEngine(storage=storage, service_name="dl", worker_id="dl-worker")
        instance_id = await engine.start_workflow("swallowed_deadlock", workflow, {})
    finally:
        event.remove(sync_engine, "before_cursor_execute", lose_the_first_publish)

    instance = await storage.get_instance(instance_id)
    result = (instance["output_data"] or {}).get("result")
    assert (instance["status"], result, len(runs)) == ("completed", 2, 2)
    assert await _messages(storage, "swallowed") == ['{"run": 2}']
    # Nothing the first attempt ran after the deadlock committed.
    assert await _messages(storage, "swallowed-after") == ["2"]


async def test_a_step_that_loses_a_deadlock_ends_the_run(sqlite_storage):
    """A workflow-level publish is a step: its message and its record share
    one transaction. Lost in a deadlock, the step records nothing and ends
    the run (SEMANTICS §2a); the instance stays running, and the next run
    replays it."""
    _skip_on_sqlite(sqlite_storage, "SQLite reports no deadlocks")
    storage = sqlite_storage
    dialect = storage.engine.dialect.name
    inserts: list[str] = []

    def lose_the_first_publish(conn, cursor, statement, parameters, context, executemany):
        values = parameters.values() if isinstance(parameters, dict) else parameters
        if statement.lstrip().startswith("INSERT INTO channel_messages") and "step-dl" in values:
            inserts.append(statement)
            if len(inserts) == 1:
                raise _deadlock_error(dialect)

    runs: list[int] = []

    async def workflow(ctx: WorkflowContext) -> int:
        runs.append(1)
        await publish(ctx, "step-dl", {"run": len(runs)})
        return len(runs)

    sync_engine = storage.engine.sync_engine
    event.listen(sync_engine, "before_cursor_execute", lose_the_first_publish)
    try:
        engine = ReplayEngine(storage=storage, service_name="dl", worker_id="dl-worker")
        instance_id = await engine.start_workflow("step_deadlock", workflow, {})

        instance = await storage.get_instance(instance_id)
        assert (instance["status"], instance["locked_by"]) == ("running", None)
        assert await _messages(storage, "step-dl") == []
        assert not [
            h
            for h in await storage.get_history(instance_id)
            if h["activity_id"].startswith("edda.publish")
        ]

        await engine.resume_workflow(instance_id, workflow)
    finally:
        event.remove(sync_engine, "before_cursor_execute", lose_the_first_publish)

    instance = await storage.get_instance(instance_id)
    assert (instance["status"], instance["output_data"]["result"], len(runs)) == (
        "completed",
        2,
        2,
    )
    assert await _messages(storage, "step-dl") == ['{"run": 2}']


# =============================================================================
# Lock rows and the DOWN sweep
# =============================================================================


async def test_the_message_cleanup_removes_the_lock_rows_of_empty_channels(sqlite_storage):
    """MySQL keeps a lock row per channel (channel_publish_locks). The message
    cleanup removes the rows of channels without a message, and the next
    publish to such a channel creates its row again."""
    if sqlite_storage.engine.dialect.name != "mysql":
        pytest.skip("only MySQL keeps lock rows")
    storage = sqlite_storage

    async def lock_rows() -> list[str]:
        async with storage.engine.connect() as conn:
            rows = await conn.execute(
                text("SELECT channel FROM channel_publish_locks ORDER BY channel")
            )
            return [row[0] for row in rows]

    for channel in ("kept", "emptied"):
        await storage.publish_to_channel(channel, 1, {})
    assert await lock_rows() == ["emptied", "kept"]
    async with storage.engine.begin() as conn:
        await conn.execute(text("DELETE FROM channel_messages WHERE channel = 'emptied'"))

    await storage.cleanup_old_channel_messages(older_than_days=7)
    assert await lock_rows() == ["kept"]

    await storage.publish_to_channel("emptied", 2, {})
    assert await lock_rows() == ["emptied", "kept"]


async def test_the_down_sweep_sends_at_most_100_downs_per_transaction(
    sqlite_storage, create_test_instance
):
    """Each DOWN takes the insert lock of its channel until its transaction
    ends, and PostgreSQL keeps those locks in a shared table of fixed size:
    the sweep consumes 100 monitors per transaction, and frees the target's
    names with its DOWNs."""
    storage = sqlite_storage
    target = await create_test_instance("bt-target", "wf", {})
    await storage.register_actor_name("bt-name", target)
    watchers = 2 * 100 + 1
    for i in range(watchers):
        watcher = await create_test_instance(f"bt-w{i}", "wf", {})
        await storage.monitor_actor(watcher, target, f"down:{watcher}")
    async with storage.engine.begin() as conn:
        await conn.execute(
            text("UPDATE workflow_instances SET status = 'failed' WHERE instance_id = :i"),
            {"i": target},
        )

    downs_per_transaction = [0]

    def count_down(conn, cursor, statement, parameters, context, executemany):
        if statement.lstrip().startswith("INSERT INTO channel_messages"):
            downs_per_transaction[-1] += 1

    def on_commit(conn):
        downs_per_transaction.append(0)

    sync_engine = storage.engine.sync_engine
    event.listen(sync_engine, "after_cursor_execute", count_down)
    event.listen(sync_engine, "commit", on_commit)
    try:
        assert await storage.emit_actor_down_for_terminated() == watchers
    finally:
        event.remove(sync_engine, "after_cursor_execute", count_down)
        event.remove(sync_engine, "commit", on_commit)

    assert max(downs_per_transaction) <= 100, downs_per_transaction
    assert sum(downs_per_transaction) == watchers
    async with storage.engine.connect() as conn:
        channels = (
            await conn.execute(
                text(
                    "SELECT COUNT(DISTINCT channel) FROM channel_messages "
                    "WHERE channel LIKE 'down:bt-w%'"
                )
            )
        ).scalar_one()
        monitors = (await conn.execute(text("SELECT COUNT(*) FROM actor_monitors"))).scalar_one()
    assert channels == watchers
    assert monitors == 0
    assert await storage.whereis_actor("bt-name") is None
    assert await storage.emit_actor_down_for_terminated() == 0
