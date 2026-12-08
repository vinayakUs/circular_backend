"""Interface for recording notification delivery outcomes."""

from __future__ import annotations

from abc import ABC, abstractmethod
from typing import Any, Mapping

from app.notifications.service.models import DeliveryResult


class NotificationLogger(ABC):
    """Strategy interface for recording delivery outcomes."""

    @abstractmethod
    def record(
        self,
        result: DeliveryResult,
        correlation_id: str | None,
        *,
        template_name: str | None = None,
        subject: str | None = None,
        variables: Mapping[str, Any] | None = None,
    ) -> None:
        """Record the delivery result and its context. Catch and log internal errors."""
        ...
