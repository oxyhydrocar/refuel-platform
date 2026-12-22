"""Money is always an integer number of minor units (cents) plus a currency. Never a float."""
from __future__ import annotations

from dataclasses import dataclass
from decimal import ROUND_HALF_EVEN, Decimal


@dataclass(frozen=True)
class Money:
    minor: int
    currency: str

    def __post_init__(self) -> None:
        if not isinstance(self.minor, int):
            raise TypeError("Money.minor must be an int number of minor units")

    def __add__(self, other: "Money") -> "Money":
        self._same(other)
        return Money(self.minor + other.minor, self.currency)

    def __sub__(self, other: "Money") -> "Money":
        self._same(other)
        return Money(self.minor - other.minor, self.currency)

    def _same(self, other: "Money") -> None:
        if other.currency != self.currency:
            raise ValueError(f"currency mismatch: {self.currency} vs {other.currency}")

    def as_dict(self) -> dict:
        return {"amount_minor": self.minor, "currency": self.currency}


def per_kg(rate_minor_per_kg: int, kg: Decimal, currency: str) -> Money:
    """Price `kg` at a per-kilogram rate, rounding half to even to whole minor units."""
    amount = (Decimal(rate_minor_per_kg) * kg).quantize(Decimal(1), rounding=ROUND_HALF_EVEN)
    return Money(int(amount), currency)


def percent(m: Money, pct: Decimal) -> Money:
    amount = (Decimal(m.minor) * pct / Decimal(100)).quantize(Decimal(1), rounding=ROUND_HALF_EVEN)
    return Money(int(amount), m.currency)
