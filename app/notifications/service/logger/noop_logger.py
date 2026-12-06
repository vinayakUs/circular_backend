"""Notification logger for callers that discard delivery audit records."""
from __future__ import annotations

from typing import Any, Mapping

from app.notifications.service.logger.base import NotificationLogger
from app.notifications.service.models import DeliveryResult


class NoopNotificationLogger(NotificationLogger):
    """A logger that silently accepts every result."""

    def record(
        self,
        result: DeliveryResult,
        correlation_id: str | None,
        *,
        template_name: str | None = None,
        subject: str | None = None,
        variables: Mapping[str, Any] | None = None,
    ) -> None:
        """Discard the delivery result."""
        return None
