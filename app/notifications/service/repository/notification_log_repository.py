from __future__ import annotations

import json
import logging
from datetime import datetime
from typing import Any
from uuid import UUID

from db.postgres_client import get_postgres_client


class NotificationLogRepository:
    def __init__(self, db_pool: Any = None):
        self.logger = logging.getLogger(__name__)
        self._db_pool = db_pool

    @property
    def db_pool(self) -> Any:
        if self._db_pool is None:
            self._db_pool = get_postgres_client().get_pool()
        return self._db_pool

    def record_outcome(
        self,
        *,
        template_name: str | None,
        recipient_email: str,
        subject: str | None,
        variables: dict[str, Any],
        status: str,
        error_message: str | None,
        sent_at: datetime | None,
        correlation_id: str | None,
    ) -> UUID:
        """Insert one audit row for the final delivery outcome and return its ID."""
        with self.db_pool.acquire() as conn:
            cursor = conn.cursor()
            variables_json = json.dumps(variables)
            cursor.execute(
                """
                INSERT INTO notification_logs (
                    template_name, recipient_email, subject, variables,
                    status, error_message, sent_at, correlation_id
                )
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
                RETURNING id
                """,
                (
                    template_name,
                    recipient_email,
                    subject,
                    variables_json,
                    status,
                    error_message,
                    sent_at,
                    correlation_id,
                ),
            )
            log_id = cursor.fetchone()[0]
            conn.commit()
            self.logger.info(
                "Notification log recorded id=%s status=%s recipient=%s correlation=%s",
                log_id, status, recipient_email, correlation_id,
            )
            return log_id
