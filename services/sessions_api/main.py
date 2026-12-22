"""Sessions API: what a station's dispenser talks to.

    POST /v1/sessions               car docks: card customers get a pre-authorisation hold
    POST /v1/sessions/{id}/meter    dispenser reports kilograms dispensed so far
    POST /v1/sessions/{id}/finish   nozzle back: price the session and capture (card) or bill the fleet
    GET  /v1/sessions/{id}

Every status change writes its outbox event in the same transaction.
"""
from __future__ import annotations

import logging
import uuid
from datetime import datetime, timezone
from decimal import Decimal

import httpx
from fastapi import FastAPI, HTTPException
from opentelemetry import metrics
from pydantic import BaseModel, Field

from libs.refuel import config, db, outbox, telemetry

telemetry.setup("sessions-api")
app = FastAPI(title="sessions-api")
telemetry.instrument_app(app)
log = logging.getLogger("sessions")

meter = metrics.get_meter("refuel.sessions")
finished = meter.create_counter("sessions.finished", description="Sessions finished by outcome and payer")
kg_hist = meter.create_histogram("sessions.kg_dispensed", unit="kg", description="Kilograms dispensed per session")

# Pre-authorisation hold: enough for a full 700-bar tank of a heavy vehicle.
HOLD_KG = Decimal("30")

_http: httpx.AsyncClient | None = None


def http() -> httpx.AsyncClient:
    global _http
    if _http is None:
        _http = httpx.AsyncClient(timeout=10.0, limits=httpx.Limits(max_connections=100))
    return _http


class StartIn(BaseModel):
    station_id: str
    vehicle_id: str
    account_id: str | None = None
    card_token: str | None = None


class MeterIn(BaseModel):
    kg: Decimal = Field(ge=0, le=200)


@app.on_event("startup")
async def startup() -> None:
    await db.open_pool()


@app.on_event("shutdown")
async def shutdown() -> None:
    if _http is not None:
        await _http.aclose()
    await db.close_pool()


@app.get("/healthz")
async def healthz() -> dict:
    return {"ok": True}


async def _quote(station_id: str, kg: Decimal, account_id: str | None) -> dict:
    params = {"station_id": station_id, "kg": str(kg)}
    if account_id:
        params["account_id"] = account_id
    r = await http().get(f"{config.PRICING_URL}/v1/quote", params=params)
    if r.status_code != 200:
        raise HTTPException(r.status_code if r.status_code < 500 else 502, r.json() if r.content else "pricing failed")
    return r.json()


async def _set_status(session_id: uuid.UUID, status: str, event_type: str, payload: dict, **fields) -> None:
    sets = ", ".join(f"{k} = %s" for k in fields)
    async with db.pool().connection() as conn, conn.transaction():
        cur = conn.cursor()
        await cur.execute(f"UPDATE sessions SET status = %s{', ' + sets if sets else ''} WHERE id = %s",
                          (status, *fields.values(), session_id))
        await outbox.enqueue(cur, str(session_id), event_type, {"session_id": str(session_id), "status": status, **payload})


@app.post("/v1/sessions", status_code=201)
async def start(body: StartIn) -> dict:
    if not body.account_id and not body.card_token:
        raise HTTPException(422, "a session needs a fleet account or a card")
    session_id = uuid.uuid4()
    hold = await _quote(body.station_id, HOLD_KG, body.account_id)
    currency = hold["lines"][0]["currency"]
    async with db.pool().connection() as conn, conn.transaction():
        cur = conn.cursor()
        await cur.execute(
            "INSERT INTO sessions (id, station_id, vehicle_id, account_id, status, currency) VALUES (%s, %s, %s, %s, %s, %s)",
            (session_id, body.station_id, body.vehicle_id, body.account_id, "authorizing", currency),
        )
    authorization_id = None
    if not body.account_id:
        r = await http().post(f"{config.PAYMENTS_URL}/v1/authorizations", json={
            "session_id": str(session_id), "amount_minor": hold["lines"][0]["amount_minor"],
            "currency": currency, "card_token": body.card_token,
        })
        if r.status_code != 201:
            await _set_status(session_id, "failed", "session.failed", {"reason": "authorization_failed"},
                              finished_at=_now())
            raise HTTPException(402 if r.status_code == 402 else 502, {"session_id": str(session_id), "payments": r.json()})
        authorization_id = r.json()["authorization_id"]
    await _set_status(session_id, "active", "session.started",
                      {"station_id": body.station_id, "account_id": body.account_id}, authorization_id=authorization_id)
    return {"session_id": str(session_id), "status": "active", "authorization_id": authorization_id}


@app.post("/v1/sessions/{session_id}/meter")
async def meter(session_id: uuid.UUID, body: MeterIn) -> dict:
    async with db.pool().connection() as conn:
        cur = await conn.execute(
            "UPDATE sessions SET kg_dispensed = %s WHERE id = %s AND status = 'active' RETURNING kg_dispensed",
            (body.kg, session_id),
        )
        row = await cur.fetchone()
    if row is None:
        raise HTTPException(409, "session is not active")
    return {"session_id": str(session_id), "kg_dispensed": str(row["kg_dispensed"])}


@app.post("/v1/sessions/{session_id}/finish")
async def finish(session_id: uuid.UUID) -> dict:
    async with db.pool().connection() as conn:
        cur = await conn.execute("SELECT * FROM sessions WHERE id = %s", (session_id,))
        s = await cur.fetchone()
    if s is None:
        raise HTTPException(404, "unknown session")
    if s["status"] != "active":
        raise HTTPException(409, f"session is {s['status']}")
    kg = Decimal(s["kg_dispensed"])
    quote = await _quote(s["station_id"], kg, s["account_id"]) if kg > 0 else {"lines": [{"amount_minor": 0, "payer": "card" if s["authorization_id"] else "fleet"}]}
    line = quote["lines"][0]
    amount = line["amount_minor"]
    capture_id = None
    if s["authorization_id"]:
        r = await http().post(f"{config.PAYMENTS_URL}/v1/captures", json={
            "session_id": str(session_id), "authorization_id": s["authorization_id"],
            "amount_minor": amount, "currency": s["currency"],
        })
        if r.status_code != 201:
            finished.add(1, {"outcome": "capture_failed", "payer": "card"})
            log.error("capture failed session=%s status=%s body=%s", session_id, r.status_code, r.text[:300])
            raise HTTPException(502, {"session_id": str(session_id), "payments": r.json() if r.content else None})
        capture_id = r.json()["capture_id"]
    await _set_status(session_id, "completed", "session.completed", {
        "station_id": s["station_id"], "account_id": s["account_id"], "kg": str(kg), "amount_minor": amount,
        "currency": s["currency"], "payer": line["payer"], "capture_id": capture_id,
    }, kg_dispensed=kg, amount_minor=amount, finished_at=_now())
    finished.add(1, {"outcome": "completed", "payer": line["payer"]})
    kg_hist.record(float(kg), {"station": s["station_id"]})
    return {"session_id": str(session_id), "status": "completed", "kg": str(kg), "amount_minor": amount,
            "currency": s["currency"], "payer": line["payer"], "capture_id": capture_id}


@app.get("/v1/sessions/{session_id}")
async def get(session_id: uuid.UUID) -> dict:
    async with db.pool().connection() as conn:
        cur = await conn.execute("SELECT * FROM sessions WHERE id = %s", (session_id,))
        s = await cur.fetchone()
    if s is None:
        raise HTTPException(404, "unknown session")
    return {k: (str(v) if v is not None and not isinstance(v, (int, str)) else v) for k, v in s.items()}


def _now() -> datetime:
    return datetime.now(timezone.utc)
