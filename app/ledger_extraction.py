"""Validate structured spend facts before sending them to the ledger."""

from __future__ import annotations

import re
from datetime import date
from decimal import Decimal, InvalidOperation
from typing import Any


_ALLOWED = {
    "merchant",
    "description",
    "amount",
    "currency",
    "date",
    "category",
    "card",
    "status",
    "kind",
}
_STATUS = {"unknown", "expected", "ordered", "paid", "cancelled", "refunded", "failed"}
_KIND = {"payment", "refund", "commitment"}


def normalize_facts(value: object) -> dict[str, Any]:
    """Reject unsafe or malformed facts; unknown values remain absent."""
    if not isinstance(value, dict) or set(value) - _ALLOWED:
        raise ValueError("invalid spend fields")
    result: dict[str, Any] = {}
    for key, limit in {
        "merchant": 200,
        "description": 500,
        "category": 100,
        "card": 100,
    }.items():
        item = value.get(key)
        if item is None or item == "":
            continue
        if (
            not isinstance(item, str)
            or len(item) > limit
            or any(c in item for c in "\r\n\0")
        ):
            raise ValueError("invalid spend text")
        if key == "card" and len(re.sub(r"\D", "", item)) > 4:
            raise ValueError("full card number forbidden")
        result[key] = item
    amount = value.get("amount")
    if amount is not None and amount != "":
        if not isinstance(amount, str) or not re.fullmatch(
            r"\d{1,14}(?:\.\d{1,4})?", amount
        ):
            raise ValueError("invalid spend amount")
        try:
            if Decimal(amount) < 0:
                raise ValueError("negative spend amount")
        except InvalidOperation as exc:
            raise ValueError("invalid spend amount") from exc
        result["amount"] = amount
    currency = value.get("currency")
    if currency:
        if not isinstance(currency, str) or not re.fullmatch(r"[A-Z]{3}", currency):
            raise ValueError("invalid currency")
        result["currency"] = currency
    day = value.get("date")
    if day:
        if not isinstance(day, str) or not re.fullmatch(r"\d{4}-\d{2}-\d{2}", day):
            raise ValueError("invalid spend date")
        date.fromisoformat(day)
        result["date"] = day
    status = value.get("status") or "unknown"
    kind = value.get("kind") or "payment"
    if status not in _STATUS or kind not in _KIND:
        raise ValueError("invalid spend status")
    result.update(status=status, kind=kind, needs_review=True)
    return result
