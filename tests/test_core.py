from datetime import datetime, timezone
from decimal import Decimal

import pytest

from libs.refuel import provider_client
from libs.refuel.money import Money, per_kg, percent
from services.pricing.main import is_peak, quote_card, quote_fleet
from services.settlement.main import split_fee

STATION = {"tariff_minor_per_kg": 1390, "peak_surcharge_pct": Decimal("8.00"), "currency": "EUR", "timezone": "Europe/Berlin"}


def test_money_rounds_half_even_to_minor_units():
    assert per_kg(1390, Decimal("4.125"), "EUR") == Money(5734, "EUR")  # 5733.75 -> 5734
    assert percent(Money(250, "EUR"), Decimal("1")) == Money(2, "EUR")  # 2.5 -> 2 (half to even)
    with pytest.raises(TypeError):
        Money(1.5, "EUR")
    with pytest.raises(ValueError):
        Money(1, "EUR") + Money(1, "USD")


def test_peak_windows_are_local_weekday_hours():
    # 2026-12-21 is a Monday. 07:30 Berlin = 06:30 UTC.
    assert is_peak(datetime(2026, 12, 21, 6, 30, tzinfo=timezone.utc), "Europe/Berlin")
    assert not is_peak(datetime(2026, 12, 21, 10, 0, tzinfo=timezone.utc), "Europe/Berlin")
    assert not is_peak(datetime(2026, 12, 19, 6, 30, tzinfo=timezone.utc), "Europe/Berlin")  # Saturday


def test_card_quote_adds_peak_surcharge_and_fleet_does_not():
    peak = datetime(2026, 12, 21, 6, 30, tzinfo=timezone.utc)
    card = quote_card(STATION, Decimal("5"), peak)
    assert card["amount_minor"] == 6950 + 556 and card["peak"]
    fleet = quote_fleet({"account_id": "fleet-x", "contract_minor_per_kg": 1180, "currency": "EUR"}, Decimal("5"))
    assert fleet["amount_minor"] == 5900 and fleet["payer"] == "fleet"


def test_settlement_fee_split_balances():
    net, fee = split_fee(Money(10001, "EUR"))
    assert net.minor + fee.minor == 10001


def test_retry_budget_caps_retries_relative_to_first_attempts():
    budget = provider_client.RetryBudget(ratio=0.1, floor=2)
    for _ in range(50):
        budget.first_attempt()
    allowed = sum(budget.try_retry() for _ in range(20))
    assert allowed == 5


async def test_provider_calls_require_an_idempotency_key():
    with pytest.raises(ValueError):
        await provider_client._call("capture", "/v1/captures", {}, "", provider_client.CallPolicy())
