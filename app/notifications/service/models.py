"""Data models for notification requests, rendered payloads, and delivery results."""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, Literal, Mapping


Channel = Literal["email", "sms"]
"""Supported delivery channels. Add values here when new channels are introduced."""



@dataclass(frozen=True, slots=True)
class NotificationRequest:
    """A request to render and deliver a template to one or more recipients."""
    channel: Channel
    recipients: tuple[str, ...]
    template_name: str
    variables: Mapping[str, Any] = field(default_factory=dict)
    subject: str | None = None
    correlation_id: str | None = None
    cc: tuple[str, ...] = ()
    bcc: tuple[str, ...] = ()

    def __post_init__(self) -> None:
        if not self.channel:
            raise ValueError("channel is required")
        if not self.recipients:
            raise ValueError("at least one recipient is required")
        if not self.template_name:
            raise ValueError("template_name is required")


@dataclass(frozen=True, slots=True)
class RenderedPayload:
    """Rendered text with optional HTML and subject."""
    body_text: str
    body_html: str | None = None
    subject: str | None = None

    def __post_init__(self) -> None:
        if not self.body_text and not self.body_html:
            raise ValueError(
                "RenderedPayload must have at least one of body_text or body_html"
            )
        

@dataclass(frozen=True, slots=True)
class DeliveryResult:
    """The outcome and timing of a delivery attempt.

    A failed result carries an error code. Recipients identify the intended targets.
    """
    success: bool
    channel: str
    recipients: tuple[str, ...]
    delivered_at: datetime
    latency_ms: int
    provider_message_id: str | None = None
    error_code: str | None = None
    error_detail: str | None = None


    def __post_init__(self) -> None:
        if not self.recipients:
            raise ValueError("at least one recipient is required")
        if self.success and self.error_code is not None:
            raise ValueError(
                "DeliveryResult cannot have both success=True and an error_code"
            )
        if not self.success and self.error_code is None:
            raise ValueError(
                "DeliveryResult with success=False must have an error_code"
            )
        if self.latency_ms < 0:
            raise ValueError("latency_ms must be non-negative")

    @classmethod
    def ok(
        cls,
        *,
        channel: str,
        recipients: tuple[str, ...],
        delivered_at: datetime,
        latency_ms: int,
        provider_message_id: str | None = None,
    ) -> "DeliveryResult":
        """Create a successful delivery result."""
        return cls(
            success=True,
            channel=channel,
            recipients=recipients,
            delivered_at=delivered_at,
            latency_ms=latency_ms,
            provider_message_id=provider_message_id,
        )

    @classmethod
    def fail(
        cls,
        *,
        channel: str,
        recipients: tuple[str, ...],
        error_code: str,
        error_detail: str | None = None,
        delivered_at: datetime,
        latency_ms: int = 0,
    ) -> "DeliveryResult":
        """Create a failed delivery result with an error code."""
        return cls(
            success=False,
            channel=channel,
            recipients=recipients,
            delivered_at=delivered_at,
            latency_ms=latency_ms,
            error_code=error_code,
            error_detail=error_detail,
        )
