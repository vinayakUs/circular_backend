"""Search users and departments for the mention picker."""
from __future__ import annotations

from flask import request

from app.auth.ldap_auth import require_auth
from db.postgres_client import get_postgres_client
from ingestion.repository.properties_repository import PropertiesRepository
from ingestion.repository.users_repository import UsersRepository


def register_routes(app) -> None:
    @app.get("/api/mentions/search")
    @require_auth
    def search_mention_targets():
        """Match user IDs and department names case-insensitively.

        An empty query lists the first results. Each group defaults to eight results.
        """
        q = (request.args.get("q") or "").strip()
        try:
            limit = max(1, min(int(request.args.get("limit", 8)), 25))
        except ValueError:
            limit = 8

        db_client = get_postgres_client()
        users_repo = UsersRepository(db_pool=db_client.get_pool())
        props_repo = PropertiesRepository(db_pool=db_client.get_pool())

        uq = q.lower()
        users = [
            {
                "id": str(u.id),
                "user_id": u.user_id,
                "email": u.email,
                "name": u.name,
                "label": u.user_id,
            }
            for u in users_repo.list_all()
            if not uq or uq in u.user_id.lower()
        ][:limit]

        depts = props_repo.list_by_type("department", include_archived=False)
        departments = [
            {
                "id": str(d.id),
                "name": d.name,
                "label": f"@dep:{d.name}",
            }
            for d in depts
            if not uq or uq in d.name.lower()
        ][:limit]

        return {"users": users, "departments": departments}
