"""Write final delivery outcomes to the notification_logs table."""
from __future__ import annotations

import logging
from typing import Any, Mapping

from app.notifications.service.logger.base import NotificationLogger
from app.notifications.service.models import DeliveryResult


logger = logging.getLogger(__name__)


class NotificationLogAuditLogger(NotificationLogger):
    """Persist delivery outcomes through the supplied repository."""

    def __init__(self, repo: Any) -> None:
        self._repo = repo

    def record(
        self,
        result: DeliveryResult,
        correlation_id: str | None,
        *,
        template_name: str | None = None,
        subject: str | None = None,
        variables: Mapping[str, Any] | None = None,
    ) -> None:
        """Map the result to an audit row and log any persistence error."""
        try:
            status = "SENT" if result.success else "FAILED"
            error_message = self._format_error(result)
            sent_at = result.delivered_at if result.success else None
            recipient_email = ", ".join(result.recipients)
            variables_dict = dict(variables) if variables else {}

            self._repo.record_outcome(
                template_name=template_name,
                recipient_email=recipient_email,
                subject=subject,
                variables=variables_dict,
                status=status,
                error_message=error_message,
                sent_at=sent_at,
                correlation_id=correlation_id,
            )
        except Exception:
            logger.warning(
                "audit logger failed to record delivery "
                "(success=%s error=%s correlation_id=%s); "
                "delivery result was preserved, audit row lost",
                result.success,
                result.error_code,
                correlation_id,
                exc_info=True,
            )

    @staticmethod
    def _format_error(result: DeliveryResult) -> str | None:
        if result.success:
            return None
        code = result.error_code or "unknown_error"
        if result.error_detail:
            return f"{code}: {result.error_detail}"
        return code
