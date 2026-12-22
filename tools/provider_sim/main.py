"""Card provider simulator (stands in for the acquirer in non-production clusters).

Behaves like the real API where it matters to us:
- `Idempotency-Key` replays the first response for that key.
- A second capture of an already captured authorisation is rejected with 409.
- It processes a request first and then answers, so a client that times out may
  still have been charged.
- Latency grows with requests in flight (`overload_ms_per_inflight`): the more a
  client retries, the slower everyone gets.

POST /admin/chaos {"latency_ms": 0, "jitter_ms": 0, "error_rate": 0, "overload_ms_per_inflight": 4}
"""
from __future__ import annotations

import asyncio
import random
import uuid
from collections import Counter

from fastapi import FastAPI, Header, Request
from fastapi.responses import JSONResponse

app = FastAPI(title="provider-sim")

chaos = {"latency_ms": 40, "jitter_ms": 20, "error_rate": 0.0, "overload_ms_per_inflight": 4}
auths: dict[str, dict] = {}
captures: dict[str, dict] = {}
idem: dict[str, tuple[int, dict]] = {}
stats: Counter = Counter()
inflight = 0


async def _respond(status: int, body: dict, key: str | None) -> JSONResponse:
    if key:
        idem[key] = (status, body)
    delay = chaos["latency_ms"] + random.uniform(-1, 1) * chaos["jitter_ms"] + inflight * chaos["overload_ms_per_inflight"]
    await asyncio.sleep(max(0.0, delay) / 1000)
    return JSONResponse(body, status_code=status)


@app.middleware("http")
async def track(request: Request, call_next):
    global inflight
    if not request.url.path.startswith("/v1/"):
        return await call_next(request)
    inflight += 1
    try:
        key = request.headers.get("idempotency-key")
        if key and key in idem:
            stats["idempotent_replays"] += 1
            status, body = idem[key]
            return JSONResponse(body, status_code=status)
        if random.random() < chaos["error_rate"]:
            stats["injected_errors"] += 1
            return JSONResponse({"error": "temporarily_unavailable"}, status_code=503)
        return await call_next(request)
    finally:
        inflight -= 1


@app.post("/v1/authorizations")
async def authorize(body: dict, idempotency_key: str | None = Header(default=None)):
    stats["authorizations"] += 1
    if body.get("card_token") == "tok_decline":
        return await _respond(402, {"error": "card_declined"}, idempotency_key)
    auth_id = f"auth_{uuid.uuid4().hex[:16]}"
    auths[auth_id] = {"amount_minor": int(body["amount_minor"]), "currency": body["currency"], "captured": False}
    return await _respond(201, {"id": auth_id, "status": "authorized"}, idempotency_key)


@app.post("/v1/captures")
async def capture(body: dict, idempotency_key: str | None = Header(default=None)):
    stats["captures"] += 1
    auth = auths.get(body["authorization_id"])
    if auth is None:
        return await _respond(404, {"error": "unknown_authorization"}, idempotency_key)
    if auth["captured"]:
        stats["double_capture_rejected"] += 1
        return await _respond(409, {"error": "authorization_already_captured"}, idempotency_key)
    if int(body["amount_minor"]) > auth["amount_minor"]:
        return await _respond(422, {"error": "amount_exceeds_authorization"}, idempotency_key)
    auth["captured"] = True
    cap_id = f"cap_{uuid.uuid4().hex[:16]}"
    captures[cap_id] = {"authorization_id": body["authorization_id"], "amount_minor": int(body["amount_minor"]), "refunded": 0}
    return await _respond(201, {"id": cap_id, "status": "captured"}, idempotency_key)


@app.post("/v1/refunds")
async def refund(body: dict, idempotency_key: str | None = Header(default=None)):
    stats["refunds"] += 1
    cap = captures.get(body["capture_id"])
    if cap is None:
        return await _respond(404, {"error": "unknown_capture"}, idempotency_key)
    if cap["refunded"] + int(body["amount_minor"]) > cap["amount_minor"]:
        return await _respond(422, {"error": "refund_exceeds_capture"}, idempotency_key)
    cap["refunded"] += int(body["amount_minor"])
    return await _respond(201, {"id": f"ref_{uuid.uuid4().hex[:16]}", "status": "refunded"}, idempotency_key)


@app.post("/admin/chaos")
async def set_chaos(body: dict):
    for k, v in body.items():
        if k in chaos:
            chaos[k] = type(chaos[k])(v)
    return chaos


@app.get("/admin/stats")
async def get_stats():
    return {"chaos": chaos, "inflight": inflight, **stats}


@app.get("/healthz")
async def healthz():
    return {"ok": True}
