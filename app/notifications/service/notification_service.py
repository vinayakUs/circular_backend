"""Coordinate rendering, sending, and auditing notifications."""

from __future__ import annotations

import dataclasses
import logging
from datetime import datetime, timezone
from typing import Callable, Mapping

from app.notifications.service.channels.base import NotificationChannel
from app.notifications.service.logger.base import NotificationLogger
from app.notifications.service.models import (
    DeliveryResult,
    NotificationRequest,
)
from app.notifications.service.renderers.base import (
    TemplateNotFound,
    TemplateRenderError,
    TemplateRenderer,
)


logger = logging.getLogger(__name__)


class NotificationService:
    """Validate a request, render its template, and dispatch the payload.

    Record delivery outcomes on a best-effort basis.
    """

    def __init__(
        self,
        *,
        channels: NotificationChannel,
        renderers: Mapping[str, TemplateRenderer],
        notification_logger: NotificationLogger,
        clock: Callable[[], datetime] | None = None,
    ) -> None:
        if not renderers:
            raise ValueError("renderers must contain at least one entry")
        if "default" not in renderers:
            raise ValueError(
                "renderers must contain a 'default' entry "
                "(NotificationRequest does not carry a renderer name)"
            )
        self._channels = channels
        self._renderers = dict(renderers)
        self._notification_logger = notification_logger
        self._clock = clock or (lambda: datetime.now(timezone.utc))

    def send(self, request: NotificationRequest) -> DeliveryResult:
        """Process a notification request and return its delivery result."""
        started = self._clock()

        unsupported = [
            r for r in request.recipients
            if not self._channels.supports(r)
        ]
        if unsupported:
            return self._fail(
                request,
                error_code="invalid_recipient",
                error_detail=(
                    f"No registered channel supports {unsupported!r}"
                ),
                started=started,
            )

        # Validate the email subject before rendering or sending.
        if self._channel_requires_subject(request.channel) and not request.subject:
            return self._fail(
                request,
                error_code="missing_subject",
                error_detail=(
                    f"Channel {request.channel!r} requires a subject "
                    f"(set NotificationRequest.subject)"
                ),
                started=started,
            )

        renderer = self._renderers["default"]
        try:
            rendered = renderer.render(request.template_name, request.variables)
        except TemplateNotFound as e:
            return self._fail(
                request,
                error_code="template_not_found",
                error_detail=str(e) or f"No template: {request.template_name}",
                started=started,
            )
        except TemplateRenderError as e:
            return self._fail(
                request,
                error_code="template_render_error",
                error_detail=str(e) or "Template rendering failed",
                started=started,
            )

        channel_result = self._channels.send(request, rendered)

        # Measure latency across validation, rendering, and delivery.
        ended = self._clock()
        latency_ms = int((ended - started).total_seconds() * 1000)
        result = dataclasses.replace(
            channel_result,
            delivered_at=ended,
            latency_ms=latency_ms,
        )

        try:
            self._notification_logger.record(
                result,
                request.correlation_id,
                template_name=request.template_name,
                subject=request.subject,
                variables=request.variables,
            )
        except Exception:
            # Preserve the delivery result if the audit write fails.
            logger.warning(
                "notification logger failed; "
                "delivery result was success=%s error=%s",
                result.success,
                result.error_code,
                exc_info=True,
            )

        return result

    def supported_channels(self) -> list[str]:
        """Return the registered channel names, or the class name for a single channel."""
        supported = getattr(self._channels, "supported_channels", None)
        if callable(supported):
            return list(supported())
        return [type(self._channels).__name__]

    # Registered email channels end in "_email".
    _EMAIL_CHANNEL_SUFFIX = "_email"

    def _channel_requires_subject(self, channel_name: str) -> bool:
        """True if the channel name identifies an email channel that needs subject."""
        return channel_name.endswith(self._EMAIL_CHANNEL_SUFFIX)

    def _fail(
        self,
        request: NotificationRequest,
        *,
        error_code: str,
        error_detail: str,
        started: datetime,
    ) -> DeliveryResult:
        """Build a failure DeliveryResult with consistent timing."""
        ended = self._clock()
        latency_ms = int((ended - started).total_seconds() * 1000)
        return DeliveryResult.fail(
            channel=request.channel,
            recipients=request.recipients,
            error_code=error_code,
            error_detail=error_detail,
            delivered_at=ended,
            latency_ms=latency_ms,
        )
