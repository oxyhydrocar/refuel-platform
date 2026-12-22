"""Station traffic generator: cars dock, fuel and leave.

Arrivals are Poisson at `rate` sessions per second. 65% pay by card, 35% are fleet
vehicles. Each session meters three times and then finishes. Switch the profile at
runtime: POST /profile {"name": "rush"} or {"rate": 12}.
"""
from __future__ import annotations

import asyncio
import logging
import os
import random
from collections import Counter

import httpx
from fastapi import FastAPI

log = logging.getLogger("loadgen")
SESSIONS_URL = os.getenv("SESSIONS_URL", "http://localhost:8001")
PROFILES = {"idle": 0.0, "normal": float(os.getenv("NORMAL_RATE", "4")), "rush": float(os.getenv("RUSH_RATE", "24"))}
STATIONS = ["st-hamburg-hafen", "st-berlin-west", "st-muenchen-nord", "st-stuttgart-a8"]
FLEETS = ["fleet-hanse-taxi", "fleet-bavaria-bus", "fleet-kurier24"]

state = {"profile": os.getenv("PROFILE", "normal"), "rate": PROFILES[os.getenv("PROFILE", "normal")]}
stats: Counter = Counter()
app = FastAPI(title="loadgen")


async def one_session(client: httpx.AsyncClient) -> None:
    fleet = random.random() < 0.35
    body = {"station_id": random.choice(STATIONS), "vehicle_id": f"veh-{random.randint(1, 5000):05d}"}
    if fleet:
        body["account_id"] = random.choice(FLEETS)
    else:
        body["card_token"] = "tok_decline" if random.random() < 0.01 else f"tok_{random.randint(1, 10**9)}"
    try:
        r = await client.post(f"{SESSIONS_URL}/v1/sessions", json=body)
        if r.status_code != 201:
            stats[f"start_{r.status_code}"] += 1
            return
        sid = r.json()["session_id"]
        target = random.uniform(2.5, 7.0) if not fleet else random.uniform(4.0, 28.0)
        for frac in (0.3, 0.7, 1.0):
            await asyncio.sleep(random.uniform(0.2, 0.6))
            await client.post(f"{SESSIONS_URL}/v1/sessions/{sid}/meter", json={"kg": f"{target * frac:.3f}"})
        r = await client.post(f"{SESSIONS_URL}/v1/sessions/{sid}/finish")
        stats[f"finish_{r.status_code}"] += 1
    except httpx.HTTPError as e:
        stats[f"error_{type(e).__name__}"] += 1


async def driver() -> None:
    async with httpx.AsyncClient(timeout=30.0, limits=httpx.Limits(max_connections=400)) as client:
        while True:
            rate = state["rate"]
            if rate <= 0:
                await asyncio.sleep(0.5)
                continue
            await asyncio.sleep(random.expovariate(rate))
            asyncio.create_task(one_session(client))


@app.on_event("startup")
async def startup() -> None:
    asyncio.create_task(driver())


@app.post("/profile")
async def set_profile(body: dict) -> dict:
    if "name" in body:
        state["profile"], state["rate"] = body["name"], PROFILES[body["name"]]
    if "rate" in body:
        state["profile"], state["rate"] = "custom", float(body["rate"])
    log.warning("load profile -> %s (%.1f sessions/s)", state["profile"], state["rate"])
    return state


@app.get("/stats")
async def get_stats() -> dict:
    return {**state, **stats}


@app.get("/healthz")
async def healthz() -> dict:
    return {"ok": True}
