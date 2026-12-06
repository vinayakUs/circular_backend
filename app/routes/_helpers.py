"""Shared route parsing and serialization."""
from __future__ import annotations

import json
from collections.abc import Mapping
from datetime import date
from typing import Any, Optional
from uuid import UUID


def serialize_circular_record(record: Any) -> dict[str, Any]:
    return {
        "circular_id": record.circular_id,
        "department": record.department,
        "id": str(record.id),
        "issue_date": record.issue_date.isoformat(),
        "full_reference": record.full_reference,
        "url": record.url,
        "source": record.source,
        "title": record.title,
        "status": record.status,
        "applicable_to_nse": record.applicable_to_nse,
        "is_active": record.is_active
    }


def _parse_deadline_dates(raw_from: str, raw_to: str) -> tuple[date, date]:
    raw_from, raw_to = raw_from.strip(), raw_to.strip()
    if not raw_from and not raw_to:
        raise ValueError("from and to are required (YYYY-MM-DD)")
    if not raw_from:
        raise ValueError("from is required (YYYY-MM-DD)")
    if not raw_to:
        raise ValueError("to is required (YYYY-MM-DD)")
    try:
        start = date.fromisoformat(raw_from)
        end = date.fromisoformat(raw_to)
    except ValueError as exc:
        raise ValueError("from and to must be YYYY-MM-DD") from exc
    if (start.isoformat(), end.isoformat()) != (raw_from, raw_to):
        raise ValueError("from and to must be YYYY-MM-DD")
    if end < start:
        raise ValueError("to must be >= from")
    return start, end


def parse_deadline_query(
    args: Mapping[str, str],
) -> tuple[date, date, str | None, int | None, int]:
    start, end = _parse_deadline_dates(args.get("from", ""), args.get("to", ""))
    exchange_csv = args.get("exchange", "").replace(" ", "").upper() or None
    raw_limit = args.get("limit", "").strip()
    raw_offset = args.get("offset", "").strip()

    # A blank limit returns all matching rows after the offset.
    try:
        limit = int(raw_limit) if raw_limit else None
    except ValueError as exc:
        raise ValueError("limit and offset must be integers") from exc
    if limit is not None and limit < 1:
        raise ValueError("limit must be an integer of at least 1")

    try:
        offset = int(raw_offset) if raw_offset else 0
    except ValueError as exc:
        raise ValueError("limit and offset must be integers") from exc
    return start, end, exchange_csv, limit, max(0, offset)


def deadline_response(
    rows: list[tuple[UUID, date, str, str, UUID, str]],
    *,
    total: int,
    limit: int | None,
    offset: int,
) -> dict[str, Any]:
    items = [
        {
            "id": str(item_id),
            "date": deadline.isoformat(),
            "title": title,
            "exchange": source,
            "url": f"/circular/{circular_id}",
            "source_circular_id": str(circular_id),
            "circular_title": circular_title,
        }
        for item_id, deadline, title, source, circular_id, circular_title in rows
    ]
    return {"items": items, "total": total, "limit": limit, "offset": offset}


def _parse_iso_date(
    raw: Optional[str], field_name: str
) -> Optional[date] | tuple[dict, int]:
    """Parse an optional date. Return a 400 response tuple for invalid input."""
    if not raw:
        return None
    try:
        return date.fromisoformat(raw)
    except ValueError:
        return {"error": f"{field_name} must be YYYY-MM-DD"}, 400


def _parse_highlights(value: Any) -> list[dict]:
    """Decode JSON highlights or return the given value. Missing values default to an empty list."""
    if value is None:
        return []
    if isinstance(value, str):
        return json.loads(value)
    return value
