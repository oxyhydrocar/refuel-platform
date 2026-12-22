"""Transactional outbox.

A service records an event by inserting it into `outbox` inside the same transaction
as the state change it describes. `outbox_relay` later publishes it to the events
stream, so an event is published if and only if its state change committed.
"""
from __future__ import annotations

import json
import uuid
from typing import Any

from psycopg import AsyncCursor


async def enqueue(cur: AsyncCursor, aggregate_id: str, event_type: str, payload: dict[str, Any]) -> str:
    event_id = str(uuid.uuid4())
    await cur.execute(
        "INSERT INTO outbox (event_id, aggregate_id, event_type, payload) VALUES (%s, %s, %s, %s)",
        (event_id, aggregate_id, event_type, json.dumps(payload)),
    )
    return event_id
