"""Settlement: turns completed sessions into double-entry ledger postings.

Card session:   debit customer:card, credit operator:<id>:payable (net of fee), credit platform:fees
Fleet session:  debit fleet:<account>:receivable, credit operator:<id>:payable (net of fee), credit platform:fees
                and the kilograms count against the fleet's monthly allowance.
Refund:         the reverse of the card posting's customer leg, charged to the operator.

Events are consumed with a consumer group and deduplicated in `processed_events` in
the same transaction as the postings, so a redelivered event is never posted twice.
"""
from __future__ import annotations

import asyncio
import json
import logging
import os
import signal
import time
import uuid
from datetime import datetime
from decimal import Decimal

import redis.asyncio as redis
from opentelemetry import metrics
from redis.exceptions import ResponseError

from libs.refuel import config, db, telemetry
from libs.refuel.money import Money, percent

telemetry.setup("settlement")
log = logging.getLogger("settlement")

GROUP = "settlement"
CONSUMER = os.getenv("POD_NAME", "settlement-local")
PLATFORM_FEE_PCT = Decimal(os.getenv("PLATFORM_FEE_PCT", "3.5"))

meter = metrics.get_meter("refuel.settlement")
posted = meter.create_counter("settlement.events", description="Events settled by type and outcome")
lag_hist = meter.create_histogram("settlement.lag", unit="s", description="Time from the state change to its ledger posting")

_stop = asyncio.Event()


def split_fee(amount: Money) -> tuple[Money, Money]:
    fee = percent(amount, PLATFORM_FEE_PCT)
    return amount - fee, fee


async def _post(cur, txn_id: uuid.UUID, session_id: str, legs: list[tuple[str, str, Money]]) -> None:
    debits = sum(m.minor for _, d, m in legs if d == "debit")
    credits = sum(m.minor for _, d, m in legs if d == "credit")
    if debits != credits:
        raise ValueError(f"unbalanced posting {txn_id}: debits {debits} != credits {credits}")
    for account, direction, m in legs:
        await cur.execute(
            "INSERT INTO ledger_entries (txn_id, account, direction, amount_minor, currency, session_id) "
            "VALUES (%s, %s, %s, %s, %s, %s)",
            (txn_id, account, direction, m.minor, m.currency, session_id),
        )


async def settle(event_id: str, event_type: str, payload: dict) -> bool:
    """Post one event. False when it was already processed."""
    async with db.pool().connection() as conn, conn.transaction():
        cur = conn.cursor()
        await cur.execute("INSERT INTO processed_events (event_id) VALUES (%s) ON CONFLICT DO NOTHING", (event_id,))
        if cur.rowcount == 0:
            return False
        if event_type == "session.completed" and payload.get("amount_minor"):
            await cur.execute("SELECT operator_id FROM stations WHERE id = %s", (payload["station_id"],))
            operator = (await cur.fetchone())["operator_id"]
            amount = Money(int(payload["amount_minor"]), payload["currency"])
            net, fee = split_fee(amount)
            if payload["payer"] == "fleet":
                debit_account = f"fleet:{payload['account_id']}:receivable"
                await cur.execute("UPDATE fleet_contracts SET kg_used_month = kg_used_month + %s WHERE account_id = %s",
                                  (Decimal(payload["kg"]), payload["account_id"]))
            else:
                debit_account = "customer:card"
            await _post(cur, uuid.uuid4(), payload["session_id"], [
                (debit_account, "debit", amount),
                (f"operator:{operator}:payable", "credit", net),
                ("platform:fees", "credit", fee),
            ])
        elif event_type == "payment.refunded":
            amount = Money(int(payload["amount_minor"]), payload["currency"])
            await cur.execute("SELECT st.operator_id FROM sessions s JOIN stations st ON st.id = s.station_id WHERE s.id = %s",
                              (payload["session_id"],))
            operator = (await cur.fetchone())["operator_id"]
            await _post(cur, uuid.uuid4(), payload["session_id"], [
                (f"operator:{operator}:payable", "debit", amount),
                ("customer:card", "credit", amount),
            ])
    return True


async def main() -> None:
    await db.open_pool()
    r = redis.from_url(config.REDIS_URL, decode_responses=True)
    try:
        await r.xgroup_create(config.EVENTS_STREAM, GROUP, id="0", mkstream=True)
    except ResponseError as e:
        if "BUSYGROUP" not in str(e):
            raise
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(sig, _stop.set)
    log.info("settlement consumer %s started", CONSUMER)
    while not _stop.is_set():
        try:
            batches = await r.xreadgroup(GROUP, CONSUMER, {config.EVENTS_STREAM: ">"}, count=50, block=1000)
        except Exception:
            log.exception("read failed")
            await asyncio.sleep(1.0)
            continue
        for _stream, messages in batches or []:
            for msg_id, fields in messages:
                try:
                    done = await settle(fields["event_id"], fields["type"], json.loads(fields["payload"]))
                    posted.add(1, {"type": fields["type"], "outcome": "posted" if done else "duplicate"})
                    lag_hist.record(max(0.0, time.time() - datetime.fromisoformat(fields["created_at"]).timestamp()),
                                    {"type": fields["type"]})
                    await r.xack(config.EVENTS_STREAM, GROUP, msg_id)
                except Exception:
                    posted.add(1, {"type": fields.get("type", "?"), "outcome": "error"})
                    log.exception("settling %s failed", fields.get("event_id"))
    await r.aclose()
    await db.close_pool()


if __name__ == "__main__":
    asyncio.run(main())
