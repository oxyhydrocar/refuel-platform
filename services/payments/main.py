"""Payments: card authorisations, captures and refunds through the card provider.

A session's card is pre-authorised for a hold amount when the car docks, and the
final amount is captured when fuelling finishes. Each provider result is stored in
`payments` together with its outbox event, in one transaction.
"""
from __future__ import annotations

import asyncio
import logging
import uuid

import httpx
from fastapi import FastAPI, HTTPException
from opentelemetry import metrics
from pydantic import BaseModel, Field

from libs.refuel import config, db, outbox, provider_client, telemetry
from libs.refuel.provider_client import ProviderError

telemetry.setup("payments")
app = FastAPI(title="payments")
telemetry.instrument_app(app)
log = logging.getLogger("payments")

meter = metrics.get_meter("refuel.payments")
results = meter.create_counter("payments.results", description="Payment operations by kind and outcome")


class AuthorizationIn(BaseModel):
    session_id: uuid.UUID
    amount_minor: int = Field(gt=0)
    currency: str
    card_token: str


class CaptureIn(BaseModel):
    session_id: uuid.UUID
    authorization_id: str
    amount_minor: int = Field(ge=0)
    currency: str


class RefundIn(BaseModel):
    session_id: uuid.UUID
    capture_id: str
    amount_minor: int = Field(gt=0)
    currency: str
    reason: str


@app.on_event("startup")
async def startup() -> None:
    await db.open_pool()


@app.on_event("shutdown")
async def shutdown() -> None:
    await provider_client.close()
    await db.close_pool()


@app.get("/healthz")
async def healthz() -> dict:
    return {"ok": True}


async def _record(session_id: uuid.UUID, kind: str, amount_minor: int, currency: str, provider_ref: str | None,
                  status: str, error: str | None, event_type: str | None) -> None:
    async with db.pool().connection() as conn, conn.transaction():
        cur = conn.cursor()
        await cur.execute(
            "INSERT INTO payments (session_id, kind, provider_ref, amount_minor, currency, status, error) "
            "VALUES (%s, %s, %s, %s, %s, %s, %s)",
            (session_id, kind, provider_ref, amount_minor, currency, status, error),
        )
        if event_type:
            await outbox.enqueue(cur, str(session_id), event_type, {
                "session_id": str(session_id), "provider_ref": provider_ref,
                "amount_minor": amount_minor, "currency": currency,
            })
    results.add(1, {"kind": kind, "status": status})


def _fail(kind: str, e: Exception) -> HTTPException:
    if isinstance(e, ProviderError) and e.status < 500:
        return HTTPException(402 if e.status == 402 else 409, {"kind": kind, "provider": e.body})
    return HTTPException(502, {"kind": kind, "error": str(e) or type(e).__name__})


@app.post("/v1/authorizations", status_code=201)
async def authorize(body: AuthorizationIn) -> dict:
    try:
        res = await provider_client.authorize(str(body.session_id), body.amount_minor, body.currency, body.card_token)
    except Exception as e:
        await _record(body.session_id, "authorization", body.amount_minor, body.currency, None, "failed", str(e), None)
        log.warning("authorization failed session=%s error=%s", body.session_id, e)
        raise _fail("authorization", e)
    await _record(body.session_id, "authorization", body.amount_minor, body.currency, res["id"], "succeeded", None,
                  "payment.authorized")
    return {"authorization_id": res["id"], "amount_minor": body.amount_minor, "currency": body.currency}


# At peak the provider is slow and provider_client's retry budget gives up after a
# couple of attempts, which fails the session while the car is still at the pump.
# Captures are worth retrying harder: keep trying with a short timeout until the
# provider answers.
CAPTURE_ATTEMPTS = 5
CAPTURE_TIMEOUT_S = 1.5
_capture_http = httpx.AsyncClient(base_url=config.PROVIDER_URL)


async def _capture_with_retries(authorization_id: str, amount_minor: int) -> dict:
    last: Exception | None = None
    for attempt in range(CAPTURE_ATTEMPTS):
        try:
            r = await _capture_http.post("/v1/captures", json={"authorization_id": authorization_id,
                                                               "amount_minor": amount_minor},
                                         timeout=CAPTURE_TIMEOUT_S)
            if r.status_code >= 400:
                raise ProviderError(r.status_code, r.json())
            return r.json()
        except (httpx.TimeoutException, httpx.ConnectError) as e:
            last = e
            log.info("capture attempt %d timed out, retrying", attempt + 1)
            await asyncio.sleep(0.05)
    raise last or RuntimeError("capture failed")


@app.post("/v1/captures", status_code=201)
async def capture(body: CaptureIn) -> dict:
    try:
        res = await _capture_with_retries(body.authorization_id, body.amount_minor)
    except Exception as e:
        await _record(body.session_id, "capture", body.amount_minor, body.currency, None, "failed", str(e), None)
        log.warning("capture failed session=%s authorization=%s error=%s", body.session_id, body.authorization_id, e)
        raise _fail("capture", e)
    await _record(body.session_id, "capture", body.amount_minor, body.currency, res["id"], "succeeded", None,
                  "payment.captured")
    return {"capture_id": res["id"], "amount_minor": body.amount_minor, "currency": body.currency}


@app.post("/v1/refunds", status_code=201)
async def refund(body: RefundIn) -> dict:
    try:
        res = await provider_client.refund(str(body.session_id), body.capture_id, body.amount_minor, body.reason)
    except Exception as e:
        await _record(body.session_id, "refund", body.amount_minor, body.currency, None, "failed", str(e), None)
        raise _fail("refund", e)
    await _record(body.session_id, "refund", body.amount_minor, body.currency, res["id"], "succeeded", None,
                  "payment.refunded")
    return {"refund_id": res["id"], "amount_minor": body.amount_minor, "currency": body.currency}
