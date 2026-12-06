"""
Cross-cutting serializers shared by route modules.

Anything reused across modules (e.g. record → dict) lives here so that
individual route files stay self-contained.
"""
from __future__ import annotations

import json
from datetime import date
from typing import Any, Optional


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


def serialize_circular_asset(asset: Any) -> dict[str, Any]:
    return {
        "id": str(asset.id),
        "circular_id": str(asset.circular_id),
        "asset_role": asset.asset_role,
        "file_path": asset.file_path,
        "content_hash": asset.content_hash,
        "mime_type": asset.mime_type,
        "archive_member_path": asset.archive_member_path,
        "file_size_bytes": asset.file_size_bytes,
        "created_at": asset.created_at.isoformat(),
        "updated_at": asset.updated_at.isoformat(),
    }


def parse_deadline_dates(raw_from: str, raw_to: str) -> tuple[date, date]:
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


def _parse_iso_date(
    raw: Optional[str], field_name: str
) -> Optional[date] | tuple[dict, int]:
    """Parse a YYYY-MM-DD string into a date, or return a (body, 400) tuple.

    Returns ``None`` when ``raw`` is None/empty. Returns the
    ``({"error": ...}, 400)`` tuple when ``raw`` is non-empty but
    malformed, so the caller can ``return`` it directly.
    """
    if not raw:
        return None
    try:
        return date.fromisoformat(raw)
    except ValueError:
        return {"error": f"{field_name} must be YYYY-MM-DD"}, 400


def _parse_highlights(value: Any) -> list[dict]:
    """Normalize a ``highlights`` payload to a list of dicts.

    Accepts either:
    - A JSON string (decoded via ``json.loads``).
    - An already-parsed list (returned as-is, or ``[]`` if the list is empty/None).

    Returns an empty list when ``value`` is None or missing. Other malformed
    inputs (e.g. a non-list, non-string) bubble up as a ``json.JSONDecodeError``
    or ``TypeError`` — the caller should catch at the request boundary.
    """
    if value is None:
        return []
    if isinstance(value, str):
        return json.loads(value)
    return value
