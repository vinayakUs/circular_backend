"""Interface for delivering rendered notifications."""

from __future__ import annotations

from abc import ABC, abstractmethod

from app.notifications.service.models import (
    DeliveryResult,
    NotificationRequest,
    RenderedPayload,
)

class NotificationChannel(ABC):
    """Strategy interface for delivering a rendered message."""

    @abstractmethod
    def supports(self, recipient: str) -> bool:
        """Return whether the channel handles the given recipient's address format."""
        ...

    @abstractmethod
    def send(
        self,
        request: NotificationRequest,
        rendered: RenderedPayload,
    ) -> DeliveryResult:
        """Deliver the payload and return a timed DeliveryResult.

        Report transport failures through a stable error code in the result.
        """
        ...
