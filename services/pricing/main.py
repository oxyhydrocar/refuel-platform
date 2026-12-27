"""Pricing: what a fuelling session costs.

Card customers pay the station's list tariff, plus the station's peak surcharge on
weekdays 07:00-09:00 and 17:00-19:00 local time. Fleet customers pay their contracted
rate with no surcharge and are invoiced monthly.
"""
from __future__ import annotations

import logging
import os
from datetime import datetime, time, timezone
from decimal import Decimal
from zoneinfo import ZoneInfo

import yaml

from fastapi import FastAPI, HTTPException, Query

from libs.refuel import db, telemetry
from libs.refuel.money import Money, per_kg, percent

telemetry.setup("pricing")
logger = logging.getLogger("pricing")
app = FastAPI(title="pricing")
telemetry.instrument_app(app)

PEAK_WINDOWS = ((time(7), time(9)), (time(17), time(19)))
TARIFFS_FILE = os.getenv("TARIFFS_FILE", "config/tariffs.yaml")


ALLOWED_OVERRIDE_KEYS = ("tariff_minor_per_kg", "peak_surcharge_pct")
MAX_TARIFF_MINOR_PER_KG = 100_000
MAX_PEAK_SURCHARGE_PCT = Decimal(100)


def _validate_override(station_id: str, entry: dict) -> dict:
    unknown = sorted(str(k) for k in entry if k not in ALLOWED_OVERRIDE_KEYS)
    if unknown:
        raise ValueError(f"{TARIFFS_FILE}: station {station_id}: unsupported override keys {unknown}")
    clean: dict = {}
    if "tariff_minor_per_kg" in entry:
        rate = entry["tariff_minor_per_kg"]
        if isinstance(rate, bool) or not isinstance(rate, int) or not 0 < rate <= MAX_TARIFF_MINOR_PER_KG:
            raise ValueError(
                f"{TARIFFS_FILE}: station {station_id}: tariff_minor_per_kg must be an integer "
                f"between 1 and {MAX_TARIFF_MINOR_PER_KG}, got {rate!r}")
        clean["tariff_minor_per_kg"] = rate
    if "peak_surcharge_pct" in entry:
        raw = entry["peak_surcharge_pct"]
        if isinstance(raw, bool) or not isinstance(raw, (int, float)):
            raise ValueError(f"{TARIFFS_FILE}: station {station_id}: peak_surcharge_pct must be a number, got {raw!r}")
        pct = Decimal(str(raw))
        if not pct.is_finite() or not 0 <= pct <= MAX_PEAK_SURCHARGE_PCT:
            raise ValueError(
                f"{TARIFFS_FILE}: station {station_id}: peak_surcharge_pct must be between 0 and "
                f"{MAX_PEAK_SURCHARGE_PCT}, got {raw!r}")
        clean["peak_surcharge_pct"] = pct
    return clean


def load_overrides(path: str | None = None) -> dict:
    """Per-station tariff overrides from the operators' contract file.

    Read once at import: a changed file needs a restart of every pricing replica.
    """
    explicit = os.getenv("TARIFFS_FILE")
    path = path or TARIFFS_FILE
    if not os.path.exists(path):
        if explicit:
            raise RuntimeError(f"TARIFFS_FILE is set to {explicit} but the file does not exist")
        logger.warning("tariff overrides file %s not found; quoting stations table prices only", path)
        return {}
    with open(path) as f:
        data = yaml.safe_load(f)
    if data is None:
        return {}
    if not isinstance(data, dict):
        raise ValueError(f"{path}: top level must be a mapping of station id to overrides")
    overrides: dict = {}
    for station_id, entry in data.items():
        if not isinstance(station_id, str):
            raise ValueError(f"{path}: station id {station_id!r} must be a string")
        if not isinstance(entry, dict):
            raise ValueError(f"{path}: station {station_id}: overrides must be a mapping")
        overrides[station_id] = _validate_override(station_id, entry)
    return overrides


OVERRIDES = load_overrides()


def is_peak(at: datetime, tz: str) -> bool:
    local = at.astimezone(ZoneInfo(tz))
    if local.weekday() >= 5:
        return False
    return any(start <= local.time() < end for start, end in PEAK_WINDOWS)


def quote_card(station: dict, kg: Decimal, at: datetime) -> dict:
    base = per_kg(station["tariff_minor_per_kg"], kg, station["currency"])
    surcharge = percent(base, Decimal(station["peak_surcharge_pct"])) if is_peak(at, station["timezone"]) else Money(0, base.currency)
    total = base + surcharge
    return {"payer": "card", **total.as_dict(), "rate_minor_per_kg": station["tariff_minor_per_kg"],
            "surcharge_minor": surcharge.minor, "peak": surcharge.minor > 0}


def quote_fleet(contract: dict, kg: Decimal) -> dict:
    total = per_kg(contract["contract_minor_per_kg"], kg, contract["currency"])
    return {"payer": "fleet", "account_id": contract["account_id"], **total.as_dict(),
            "rate_minor_per_kg": contract["contract_minor_per_kg"], "surcharge_minor": 0, "peak": False}


@app.on_event("startup")
async def startup() -> None:
    await db.open_pool()


@app.on_event("shutdown")
async def shutdown() -> None:
    await db.close_pool()


@app.get("/healthz")
async def healthz() -> dict:
    return {"ok": True}


@app.get("/v1/quote")
async def quote(station_id: str, kg: Decimal = Query(gt=0, le=200), account_id: str | None = None,
                at: datetime | None = None) -> dict:
    at = at or datetime.now(timezone.utc)
    async with db.pool().connection() as conn:
        cur = await conn.execute("SELECT * FROM stations WHERE id = %s", (station_id,))
        station = await cur.fetchone()
        if station is None:
            raise HTTPException(404, f"unknown station {station_id}")
        station = {**station, **OVERRIDES.get(station_id, {})}
        if account_id:
            cur = await conn.execute("SELECT * FROM fleet_contracts WHERE account_id = %s", (account_id,))
            contract = await cur.fetchone()
            if contract is None:
                raise HTTPException(404, f"unknown fleet account {account_id}")
            if contract["currency"] != station["currency"]:
                raise HTTPException(422, "fleet contract currency does not match the station")
            return {"station_id": station_id, "kg": str(kg), "lines": [quote_fleet(contract, kg)]}
    return {"station_id": station_id, "kg": str(kg), "lines": [quote_card(station, kg, at)]}
