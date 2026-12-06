"""
Action items routes: list action items extracted from circulars.

GET /api/action-items — all matching items for one circular
"""
from __future__ import annotations

from datetime import date
from uuid import UUID

from flask import request

from db.postgres_client import get_postgres_client
from ingestion.repository.action_item_repository import (
    ActionItemRepository,
)
from app.dto.action_item_dto import (
    EnrichedActionItemDTO,
    EnrichedActionItemListResponseDTO,
)
from utils.relative_deadline import compute_relative_deadline

def _parse_date_arg(name: str) -> date | None:
    """Parse an ISO date query param. Empty/missing → None. Bad value → ValueError."""
    raw = request.args.get(name, "").strip()
    if not raw:
        return None
    try:
        return date.fromisoformat(raw)
    except ValueError:
        raise ValueError(f"{name} must be ISO format YYYY-MM-DD, got {raw!r}")


def register_routes(app) -> None:

    @app.get("/api/action-items")
    def list_action_items():
        """Return all items for one circular, optionally filtered by deadline."""
        raw_id = request.args.get("circular_id", "").strip()
        if not raw_id:
            return {"error": "circular_id is required."}, 400
        try:
            circular_id = UUID(raw_id)
        except ValueError:
            return {"error": "Invalid circular_id format. Must be a UUID."}, 400

        # ── Parse dates ────────────────────────────────────────
        try:
            start_date = _parse_date_arg("start_date")
            end_date = _parse_date_arg("end_date")
        except ValueError as e:
            return {"error": str(e)}, 400

        # ── Query ──────────────────────────────────────────────
        repo = ActionItemRepository(db_pool=get_postgres_client().get_pool())
        items = repo.get_action_items_for_circular(circular_id, start_date, end_date)

        # ── Enrich with relative-deadline fields (presentation layer) ──
        enriched = [
            EnrichedActionItemDTO.from_repository(item, *compute_relative_deadline(item.deadline))
            for item in items
        ]

        return EnrichedActionItemListResponseDTO(
            action_items=enriched,
            total=len(enriched),
        ).model_dump()