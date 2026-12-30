import asyncio
from datetime import datetime, timezone

import pytest

from services.outbox_relay import main as relay


class FakeRedis:
    def __init__(self, timeline, fail_on=None):
        self.timeline = timeline
        self.fail_on = fail_on
        self.messages = []

    async def xadd(self, _stream, fields, **_kwargs):
        if fields["event_id"] == self.fail_on:
            raise RuntimeError("redis unavailable")
        self.timeline.append(("publish", fields["event_id"]))
        self.messages.append(fields)


class FakeCursor:
    def __init__(self, rows, timeline):
        self.rows = rows
        self.timeline = timeline

    async def fetchall(self):
        return self.rows


class FakeTransaction:
    async def __aenter__(self):
        return self

    async def __aexit__(self, *_args):
        return False


class FakeConnection:
    def __init__(self, rows, timeline):
        self.rows = rows
        self.timeline = timeline
        self.updated = False

    def transaction(self):
        return FakeTransaction()

    async def execute(self, query, _args=None):
        if query.startswith("SELECT"):
            return FakeCursor(self.rows, self.timeline)
        self.updated = True
        self.timeline.append(("mark_published",))
        return FakeCursor([], self.timeline)


class FakeConnectionContext:
    def __init__(self, connection):
        self.connection = connection

    async def __aenter__(self):
        return self.connection

    async def __aexit__(self, *_args):
        return False


class FakePool:
    def __init__(self, connection):
        self.connection_obj = connection

    def connection(self):
        return FakeConnectionContext(self.connection_obj)


def outbox_row(event_id, aggregate_id, event_type="session.finished"):
    return {
        "id": int(event_id),
        "event_id": event_id,
        "aggregate_id": aggregate_id,
        "event_type": event_type,
        "payload": {"event_id": event_id},
        "created_at": datetime.now(timezone.utc),
    }


@pytest.mark.asyncio
async def test_batch_marks_rows_only_after_all_publishes(monkeypatch):
    timeline = []
    connection = FakeConnection([outbox_row("1", "a"), outbox_row("2", "b")], timeline)
    monkeypatch.setattr(relay.db, "pool", lambda: FakePool(connection))

    await relay.publish_next(FakeRedis(timeline))

    assert timeline == [("publish", "1"), ("publish", "2"), ("mark_published",)]


@pytest.mark.asyncio
async def test_failed_publish_leaves_rows_unpublished_for_replay(monkeypatch):
    timeline = []
    connection = FakeConnection([outbox_row("1", "a"), outbox_row("2", "b")], timeline)
    monkeypatch.setattr(relay.db, "pool", lambda: FakePool(connection))

    with pytest.raises(RuntimeError):
        await relay.publish_next(FakeRedis(timeline, fail_on="2"))

    assert not connection.updated
    assert timeline == [("publish", "1")]

    retry = FakeRedis(timeline)
    await relay.publish_next(retry)
    assert [message["event_id"] for message in retry.messages] == ["1", "2"]


@pytest.mark.asyncio
async def test_workers_run_independent_claiming_lanes(monkeypatch):
    active = 0
    peak = 0
    both_started = asyncio.Event()
    release = asyncio.Event()

    async def publish(_redis):
        nonlocal active, peak
        active += 1
        peak = max(peak, active)
        if active == 2:
            both_started.set()
        await release.wait()
        active -= 1
        return True

    monkeypatch.setattr(relay, "publish_next", publish)
    relay._stop.clear()
    workers = [asyncio.create_task(relay.relay_worker(object())) for _ in range(2)]
    await asyncio.wait_for(both_started.wait(), 1)
    assert peak == 2

    relay._stop.set()
    release.set()
    await asyncio.gather(*workers)
    relay._stop.clear()


@pytest.mark.asyncio
async def test_shutdown_cancels_stuck_worker(monkeypatch):
    monkeypatch.setattr(relay, "SHUTDOWN_TIMEOUT_S", 0.01)
    worker = asyncio.create_task(asyncio.sleep(10))
    stats = asyncio.create_task(asyncio.sleep(0))

    await relay.stop_workers([worker], stats)

    assert worker.cancelled()


def test_query_selects_only_ordered_aggregate_heads():
    query = relay.publish_next.__code__.co_consts

    assert any("prior.aggregate_id = o.aggregate_id" in value for value in query if isinstance(value, str))
    assert any("published_at IS NULL" in value for value in query if isinstance(value, str))
    assert any("SKIP LOCKED" in value for value in query if isinstance(value, str))
    assert any("ORDER BY o.id" in value for value in query if isinstance(value, str))
