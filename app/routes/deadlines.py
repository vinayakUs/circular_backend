"""Deadlines across all personas and sources."""
from __future__ import annotations

from flask import request

from app.routes._helpers import deadline_response, parse_deadline_query
from db.postgres_client import get_postgres_client
from ingestion.repository.action_item_repository import ActionItemRepository


def register_routes(app) -> None:
    @app.get("/api/deadlines")
    def list_global_deadlines():
        """List deadlines between the required from and to dates, inclusive.

        Dates use YYYY-MM-DD. The optional exchange filter takes comma-separated
        values. An omitted limit returns all matches after the offset, which
        defaults to zero.
        """
        try:
            start, end, exchange_csv, limit, offset = parse_deadline_query(request.args)
        except ValueError as exc:
            return {"error": str(exc)}, 400

        repo = ActionItemRepository(db_pool=get_postgres_client().get_pool())
        try:
            rows, total = repo.get_deadlines(
                persona_slug=None,
                from_date=start,
                to_date=end,
                exchange_csv=exchange_csv,
                limit=limit,
                offset=offset,
            )
        except ValueError as e:
            return {"error": str(e)}, 400

        return deadline_response(rows, total=total, limit=limit, offset=offset)
