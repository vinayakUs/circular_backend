"""List personas and their matching circulars and deadlines."""
from __future__ import annotations

from datetime import date, timedelta
import logging

from flask import request

from app.dto.circular_dto import (
    CircularListDataDTO,
    CircularListResponseDTO,
    CircularSummaryDTO,
    PaginationDTO,
    SignatoryDTO,
)
from app.routes._helpers import deadline_response, parse_deadline_query
from app.services.personas import get_personas
from db.postgres_client import get_postgres_client
from ingestion.repository.action_item_repository import ActionItemRepository
from ingestion.repository.circular_repository import CircularRepository
from utils.exchange_source import ExchangeSource

logger = logging.getLogger(__name__)


def register_routes(app) -> None:
    @app.get("/api/personas")
    def list_personas():
        """Return all configured personas with their filter definitions."""
        return [p.model_dump() for p in get_personas()]


    @app.get("/api/personas/<slug>/deadlines")
    def get_persona_deadlines(slug):
        """List a persona's deadlines using the filters from /api/deadlines."""
        persona = next((p for p in get_personas() if p.slug == slug), None)
        if not persona:
            return {"error": f"Unknown persona: '{slug}'"}, 404

        try:
            start, end, exchange_csv, limit, offset = parse_deadline_query(request.args)
        except ValueError as exc:
            return {"error": str(exc)}, 400

        repo = ActionItemRepository(db_pool=get_postgres_client().get_pool())
        try:
            rows, total = repo.get_deadlines(
                persona_slug=slug,
                from_date=start,
                to_date=end,
                exchange_csv=exchange_csv,
                limit=limit,
                offset=offset,
            )
        except ValueError as e:
            return {"error": str(e)}, 400

        return {
            "persona_slug": slug,
            **deadline_response(rows, total=total, limit=limit, offset=offset),
        }

    @app.get("/api/personas/<slug>/circulars")
    def get_persona_circulars(slug):
        """List matching circulars newest first.

        The default date range runs from 30 days ago through today.
        Repeat the source parameter to filter by multiple sources.
        The page size defaults to 10 and is clamped between 1 and 100.
        """
        if not any(p.slug == slug for p in get_personas()):
            return {"error": f"Unknown persona: '{slug}'"}, 404

        raw_from = request.args.get("from", "").strip()
        if raw_from:
            try:
                d_from = date.fromisoformat(raw_from)
            except ValueError:
                return {"error": f"from must be YYYY-MM-DD, got {raw_from!r}"}, 400
        else:
            d_from = date.today() - timedelta(days=30)

        raw_to = request.args.get("to", "").strip()
        if raw_to:
            try:
                d_to = date.fromisoformat(raw_to)
            except ValueError:
                return {"error": f"to must be YYYY-MM-DD, got {raw_to!r}"}, 400
        else:
            d_to = date.today()

        if d_to < d_from:
            return {"error": "to must be >= from"}, 400

        # Use the same source names as /api/circulars.
        raw_sources = [
            value.strip().upper()
            for value in request.args.getlist("source")
            if value.strip()
        ]
        try:
            sources = ExchangeSource.parse_list(raw_sources)
        except ValueError as e:
            return {"error": str(e)}, 400

        try:
            limit  = int(request.args.get("limit",  "10"))
            offset = int(request.args.get("offset", "0"))
        except ValueError:
            return {"error": "limit and offset must be integers"}, 400
        limit  = max(1, min(limit, 100))
        offset = max(0, offset)

        repo = CircularRepository(db_pool=get_postgres_client().get_pool())
        records, total = repo.list_for_persona(
            persona_slug=slug,
            sources=sources,
            from_date=d_from,
            to_date=d_to,
            limit=limit,
            offset=offset,
        )

        # Match the circular list response so the frontend can reuse its parser.
        items = [
            CircularSummaryDTO(
                id=r.id,
                source=r.source,
                circular_id=r.circular_id,
                full_reference=r.full_reference,
                department=r.department or None,
                title=r.title,
                issue_date=r.issue_date,
                applicable_to_nse=r.applicable_to_nse,
                status=r.status,
                url=r.url or None,
                signatories=[
                    SignatoryDTO(name=s["name"], designation=s["designation"])
                    for s in (r.signatory or [])
                ],
                is_active=r.is_active,
            )
            for r in records
        ]

        return CircularListResponseDTO(
            data=CircularListDataDTO(circulars=items),
            pagination=PaginationDTO(
                limit=limit,
                offset=offset,
                total=total,
                hasNext=offset + limit < total,
                hasPrev=offset > 0,
            ),
        ).model_dump()
