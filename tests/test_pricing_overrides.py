from contextlib import asynccontextmanager
from datetime import datetime, timezone
from decimal import Decimal

import pytest

from services.pricing import main as pricing

STATION_ROW = {"id": "st-x", "tariff_minor_per_kg": 1390, "peak_surcharge_pct": Decimal("8.00"),
               "currency": "EUR", "timezone": "Europe/Berlin"}
PEAK = datetime(2026, 12, 21, 6, 30, tzinfo=timezone.utc)


def write(tmp_path, text):
    path = tmp_path / "tariffs.yaml"
    path.write_text(text)
    return str(path)


def test_missing_file_gives_no_overrides(tmp_path):
    assert pricing.load_overrides(str(tmp_path / "absent.yaml")) == {}


def test_empty_file_gives_no_overrides(tmp_path):
    assert pricing.load_overrides(write(tmp_path, "")) == {}
    assert pricing.load_overrides(write(tmp_path, "# only a comment\n")) == {}


def test_valid_file_is_loaded_with_decimal_percent(tmp_path):
    loaded = pricing.load_overrides(write(tmp_path, "st-x:\n  tariff_minor_per_kg: 1370\n  peak_surcharge_pct: 7.1\n"))
    assert loaded == {"st-x": {"tariff_minor_per_kg": 1370, "peak_surcharge_pct": Decimal("7.1")}}
    assert isinstance(loaded["st-x"]["peak_surcharge_pct"], Decimal)


def test_partial_override_keeps_only_given_keys(tmp_path):
    assert pricing.load_overrides(write(tmp_path, "st-x:\n  peak_surcharge_pct: 11\n")) == {
        "st-x": {"peak_surcharge_pct": Decimal("11")}}


@pytest.mark.parametrize("text", [
    "st-x: [unclosed\n",
    "- st-x\n- st-y\n",
    "just a string\n",
    "st-x:\n",
    "st-x: {}\n",
    "st-x: 5\n",
    "st-x:\n  color: red\n",
    "st-x:\n  tariff_minor_per_kg: 1370.5\n",
    "st-x:\n  tariff_minor_per_kg: '1370'\n",
    "st-x:\n  tariff_minor_per_kg: true\n",
    "st-x:\n  tariff_minor_per_kg: -1\n",
    "st-x:\n  peak_surcharge_pct: '7,5'\n",
    "st-x:\n  peak_surcharge_pct: 100.5\n",
    "st-x:\n  peak_surcharge_pct: -1\n",
    "st-x:\n  peak_surcharge_pct: .nan\n",
    "st-x:\n  peak_surcharge_pct: .inf\n",
    "!!python/object/apply:os.getcwd []\n",
])
def test_malformed_file_fails_loudly(tmp_path, text):
    with pytest.raises(ValueError):
        pricing.load_overrides(write(tmp_path, text))


def test_error_names_the_station(tmp_path):
    with pytest.raises(ValueError, match="st-hamburg-hafen"):
        pricing.load_overrides(write(tmp_path, "st-hamburg-hafen:\n"))


def test_loaded_stations_are_logged(tmp_path, caplog):
    with caplog.at_level("INFO", logger="pricing"):
        pricing.load_overrides(write(tmp_path, "st-x:\n  tariff_minor_per_kg: 1370\n"))
    assert "st-x" in caplog.text and "tariff_minor_per_kg" in caplog.text


@pytest.fixture
def fake_db(monkeypatch):
    class Cursor:
        async def fetchone(self):
            return dict(STATION_ROW)

    class Conn:
        async def execute(self, sql, params=None):
            return Cursor()

    class Pool:
        @asynccontextmanager
        async def connection(self):
            yield Conn()

    monkeypatch.setattr(pricing.db, "pool", lambda: Pool())


async def test_quote_without_override_uses_db_values(fake_db, monkeypatch):
    monkeypatch.setattr(pricing, "OVERRIDES", {})
    result = await pricing.quote(station_id="st-x", kg=Decimal("5"), account_id=None, at=PEAK)
    assert result["lines"][0]["rate_minor_per_kg"] == 1390
    assert result["lines"][0]["amount_minor"] == 6950 + 556


async def test_quote_applies_override_over_db_values(fake_db, monkeypatch):
    monkeypatch.setattr(pricing, "OVERRIDES", {
        "st-x": {"tariff_minor_per_kg": 1370, "peak_surcharge_pct": Decimal("7.5")}})
    result = await pricing.quote(station_id="st-x", kg=Decimal("5"), account_id=None, at=PEAK)
    line = result["lines"][0]
    assert line["rate_minor_per_kg"] == 1370
    assert line["surcharge_minor"] == 514  # 6850 * 7.5% = 513.75
    assert line["amount_minor"] == 6850 + 514


async def test_quote_ignores_override_for_other_stations(fake_db, monkeypatch):
    monkeypatch.setattr(pricing, "OVERRIDES", {"st-other": {"tariff_minor_per_kg": 1}})
    result = await pricing.quote(station_id="st-x", kg=Decimal("5"), account_id=None, at=PEAK)
    assert result["lines"][0]["rate_minor_per_kg"] == 1390
