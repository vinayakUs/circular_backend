"""Match topics against circular titles and PDF text in Elasticsearch."""
from __future__ import annotations

import logging
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Any

from app.notifications.topics.user_topics_repository import UserTopic

log = logging.getLogger(__name__)


@dataclass(slots=True, frozen=True)
class MatchedCircular:
    id: str
    circular_id: str
    full_reference: str
    title: str
    source: str
    issue_date: str

    def to_params(self) -> dict[str, str]:
        return {
            "id": self.id,
            "full_reference": self.full_reference,
            "title": self.title,
            "source": self.source,
            "issue_date": self.issue_date,
        }


class TopicMatcher:
    """Return matching circulars filtered by source and issue date."""

    def __init__(self, es_client: Any, circular_repo: Any):
        self._es = es_client
        self._circular_repo = circular_repo

    def match_window(
        self, topic: UserTopic, *, now: datetime, window_days: int
    ) -> list[MatchedCircular]:
        hits = self._es.search_any_keywords(
            topic.keywords,
            sources=topic.sources,
            since=now - timedelta(days=window_days),
            size=70
        )
        out = []
        for hit in hits:
            doc = hit.document
            out.append(
                MatchedCircular(
                    id=doc.circular_db_id,
                    circular_id=doc.circular_id,
                    full_reference=doc.full_reference,
                    title=doc.title,
                    source=doc.source,
                    issue_date=str(doc.issue_date) if doc.issue_date else "",
                )
            )
        if not out:
            return out

        # Alert only on hits whose indexing was confirmed in PostgreSQL.
        indexed = self._circular_repo.filter_indexed_ids([c.id for c in out if c.id])
        kept = [c for c in out if c.id in indexed]
        if len(kept) != len(out):
            log.warning(
                "topic match dropped %d unindexed circular(s)", len(out) - len(kept)
            )
        return kept
