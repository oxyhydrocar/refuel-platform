"""Outbox relay: publishes committed outbox rows to the events stream, oldest first.

Each event is claimed, published and marked in its own transaction, so a relay that
dies mid-way leaves the event unpublished and another replica picks it up.
"""
from __future__ import annotations

import asyncio
import json
import logging
import signal
import time

import redis.asyncio as redis
from opentelemetry import metrics

from libs.refuel import config, db, telemetry

telemetry.setup("outbox-relay")
log = logging.getLogger("outbox_relay")

IDLE_SLEEP_S = config.env_float("RELAY_IDLE_SLEEP_S", 0.2)
BATCH_SIZE = config.env_int("RELAY_BATCH_SIZE", 50)
CONCURRENCY = config.env_int("RELAY_CONCURRENCY", 3)
SHUTDOWN_TIMEOUT_S = config.env_float("RELAY_SHUTDOWN_TIMEOUT_S", 10.0)
STATS_EVERY_S = 10.0

meter = metrics.get_meter("refuel.outbox_relay")
published = meter.create_counter("outbox.published", description="Events published to the stream")
publish_latency = meter.create_histogram("outbox.publish_delay", unit="s",
                                         description="Time from outbox insert to publish")
_stats = {"backlog": 0, "oldest_age_s": 0.0}
meter.create_observable_gauge("outbox.backlog", callbacks=[lambda _o: [metrics.Observation(_stats["backlog"])]],
                              description="Unpublished outbox rows")
meter.create_observable_gauge("outbox.oldest_unpublished_age", unit="s",
                              callbacks=[lambda _o: [metrics.Observation(_stats["oldest_age_s"])]],
                              description="Age of the oldest unpublished outbox row")

_stop = asyncio.Event()


async def publish_next(r: redis.Redis) -> bool:
    """Publish one ordered batch of committed events.

    Only the first unpublished event for each aggregate is eligible. Row locks
    let relay workers claim different aggregates without allowing a later event
    to pass an earlier one. Keeping the claim, publish, and state transition in
    one transaction means a failed publish is replayed rather than lost, while
    PostgreSQL's visibility rules ensure an uncommitted outbox insert is never
    selected.
    """
    async with db.pool().connection() as conn, conn.transaction():
        cur = await conn.execute(
            "SELECT o.id, o.event_id, o.aggregate_id, o.event_type, o.payload, o.created_at "
            "FROM outbox o "
            "WHERE o.published_at IS NULL "
            "AND NOT EXISTS ("
            "  SELECT 1 FROM outbox prior "
            "  WHERE prior.aggregate_id = o.aggregate_id "
            "  AND prior.id < o.id AND prior.published_at IS NULL"
            ") "
            "ORDER BY o.id LIMIT %s FOR UPDATE SKIP LOCKED",
            (BATCH_SIZE,),
        )
        rows = await cur.fetchall()
        if not rows:
            return False
        for row in rows:
            await r.xadd(config.EVENTS_STREAM, {
                "event_id": str(row["event_id"]), "aggregate_id": row["aggregate_id"], "type": row["event_type"],
                "payload": json.dumps(row["payload"]), "created_at": row["created_at"].isoformat(),
            }, maxlen=500_000, approximate=True)
        await conn.execute(
            "UPDATE outbox SET published_at = now() WHERE id = ANY(%s)",
            ([row["id"] for row in rows],),
        )
    for row in rows:
        published.add(1, {"type": row["event_type"]})
        publish_latency.record(max(0.0, time.time() - row["created_at"].timestamp()), {"type": row["event_type"]})
    return True


async def relay_worker(r: redis.Redis) -> None:
    """Continuously drain the outbox in one bounded claiming lane."""
    while not _stop.is_set():
        try:
            if not await publish_next(r):
                try:
                    await asyncio.wait_for(_stop.wait(), IDLE_SLEEP_S)
                except asyncio.TimeoutError:
                    pass
        except asyncio.CancelledError:
            raise
        except Exception:
            log.exception("publish failed")
            try:
                await asyncio.wait_for(_stop.wait(), 1.0)
            except asyncio.TimeoutError:
                pass


async def stop_workers(workers: list[asyncio.Task[None]], stats: asyncio.Task[None]) -> None:
    """Stop workers promptly even if a Redis call is slow or stuck."""
    try:
        await asyncio.wait_for(asyncio.gather(*workers), SHUTDOWN_TIMEOUT_S)
    except asyncio.TimeoutError:
        for worker in workers:
            worker.cancel()
        await asyncio.gather(*workers, return_exceptions=True)
    await asyncio.wait_for(stats, SHUTDOWN_TIMEOUT_S)


async def stats_loop() -> None:
    while not _stop.is_set():
        try:
            async with db.pool().connection() as conn:
                cur = await conn.execute(
                    "SELECT count(*) AS n, coalesce(extract(epoch FROM now() - min(created_at)), 0) AS age "
                    "FROM outbox WHERE published_at IS NULL"
                )
                row = await cur.fetchone()
            _stats["backlog"], _stats["oldest_age_s"] = int(row["n"]), float(row["age"])
            if _stats["backlog"] > 1000:
                log.warning("outbox backlog=%d oldest_age_s=%.1f", _stats["backlog"], _stats["oldest_age_s"])
        except Exception:
            log.exception("outbox stats failed")
        try:
            await asyncio.wait_for(_stop.wait(), STATS_EVERY_S)
        except asyncio.TimeoutError:
            pass


async def main() -> None:
    await db.open_pool()
    r = redis.from_url(config.REDIS_URL)
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(sig, _stop.set)
    stats = asyncio.create_task(stats_loop())
    workers = [asyncio.create_task(relay_worker(r)) for _ in range(CONCURRENCY)]
    log.info("outbox relay started")
    try:
        await _stop.wait()
    finally:
        await stop_workers(workers, stats)
        await r.aclose()
        await db.close_pool()


if __name__ == "__main__":
    asyncio.run(main())
