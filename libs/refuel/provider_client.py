"""Client for the card provider (authorisations, captures, refunds).

Every call carries an `Idempotency-Key`. The provider stores the first result per
key and replays it for any later request with the same key, so a request that timed
out on our side but succeeded on theirs can be retried without charging twice.

Retries are bounded twice: per call (`max_attempts`, jittered exponential backoff)
and per process (a retry budget: retries may add at most `RETRY_BUDGET_RATIO` of the
recent first attempts). When the provider is slow for everyone, the budget runs out
and calls fail fast instead of multiplying the load on it.
"""
from __future__ import annotations

import asyncio
import random
import time
from collections import deque
from dataclasses import dataclass
from typing import Any

import httpx
from opentelemetry import metrics

from . import config

meter = metrics.get_meter("refuel.provider_client")
attempts_counter = meter.create_counter("provider.client.attempts", description="Requests sent to the card provider")
budget_exhausted = meter.create_counter("provider.client.retry_budget_exhausted", description="Retries refused by the retry budget")


class ProviderError(Exception):
    def __init__(self, status: int, body: Any):
        super().__init__(f"provider returned {status}: {body}")
        self.status = status
        self.body = body


class RetryBudget:
    """Allow retries up to `ratio` of the first attempts seen in the last `window_s` seconds."""

    def __init__(self, ratio: float, window_s: float = 10.0, floor: int = 3):
        self.ratio, self.window_s, self.floor = ratio, window_s, floor
        self.firsts: deque[float] = deque()
        self.retries: deque[float] = deque()

    def _trim(self, now: float) -> None:
        for q in (self.firsts, self.retries):
            while q and now - q[0] > self.window_s:
                q.popleft()

    def first_attempt(self) -> None:
        self.firsts.append(time.monotonic())

    def try_retry(self) -> bool:
        now = time.monotonic()
        self._trim(now)
        if len(self.retries) >= max(self.floor, int(len(self.firsts) * self.ratio)):
            return False
        self.retries.append(now)
        return True


@dataclass
class CallPolicy:
    timeout_s: float = config.env_float("PROVIDER_TIMEOUT_S", 2.0)
    max_attempts: int = config.env_int("PROVIDER_MAX_ATTEMPTS", 3)
    base_backoff_s: float = 0.1


_budget = RetryBudget(ratio=config.env_float("RETRY_BUDGET_RATIO", 0.1))
_http: httpx.AsyncClient | None = None


def http() -> httpx.AsyncClient:
    global _http
    if _http is None:
        _http = httpx.AsyncClient(base_url=config.PROVIDER_URL, limits=httpx.Limits(max_connections=50))
    return _http


async def close() -> None:
    global _http
    if _http is not None:
        await _http.aclose()
        _http = None


async def _call(op: str, path: str, body: dict, idempotency_key: str, policy: CallPolicy) -> dict:
    if not idempotency_key:
        raise ValueError("provider calls require an idempotency key")
    _budget.first_attempt()
    attempt = 0
    while True:
        attempt += 1
        attempts_counter.add(1, {"op": op, "attempt": "first" if attempt == 1 else "retry"})
        try:
            r = await http().post(path, json=body, headers={"Idempotency-Key": idempotency_key}, timeout=policy.timeout_s)
            if r.status_code < 500:
                if r.status_code >= 400:
                    raise ProviderError(r.status_code, r.json())
                return r.json()
            error: Exception = ProviderError(r.status_code, r.text)
        except httpx.TransportError as e:  # includes timeouts
            error = e
        if attempt >= policy.max_attempts:
            raise error
        if not _budget.try_retry():
            budget_exhausted.add(1, {"op": op})
            raise error
        await asyncio.sleep(policy.base_backoff_s * (2 ** (attempt - 1)) * random.uniform(0.5, 1.5))


async def authorize(session_id: str, amount_minor: int, currency: str, card_token: str, policy: CallPolicy | None = None) -> dict:
    return await _call("authorize", "/v1/authorizations",
                       {"amount_minor": amount_minor, "currency": currency, "card_token": card_token, "reference": session_id},
                       f"auth:{session_id}", policy or CallPolicy())


async def capture(session_id: str, authorization_id: str, amount_minor: int, policy: CallPolicy | None = None) -> dict:
    return await _call("capture", "/v1/captures",
                       {"authorization_id": authorization_id, "amount_minor": amount_minor},
                       f"capture:{session_id}:{authorization_id}", policy or CallPolicy())


async def refund(session_id: str, capture_id: str, amount_minor: int, reason: str, policy: CallPolicy | None = None) -> dict:
    return await _call("refund", "/v1/refunds",
                       {"capture_id": capture_id, "amount_minor": amount_minor, "reason": reason},
                       f"refund:{session_id}:{capture_id}:{amount_minor}", policy or CallPolicy())
