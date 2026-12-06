"""Deliver email through the v3 notification splitter's multipart endpoint."""
from __future__ import annotations

import json
import logging
import re
from datetime import datetime, timezone

import requests

from app.notifications.service.channels.base import NotificationChannel
from app.notifications.service.models import (
    DeliveryResult,
    NotificationRequest,
    RenderedPayload,
)


logger = logging.getLogger(__name__)


EMAIL_REGEX = re.compile(
    r"^[A-Za-z0-9._%+\-]+@[A-Za-z0-9.\-]+\.[A-Za-z]{2,}$"
)


class SplitterEmailChannel(NotificationChannel):
    """Send rendered email through the configured splitter and app name."""

    def __init__(
        self,
        *,
        endpoint: str,
        auth_token: str,
        app_name: str,
        from_email: str,
        timeout_seconds: float = 10.0,
    ) -> None:
        self._endpoint = endpoint
        self._auth_token = auth_token
        self._app_name = app_name
        self._from_email = from_email
        self._timeout = timeout_seconds

    def supports(self, recipient: str) -> bool:
        return bool(recipient and EMAIL_REGEX.match(recipient))

    def send(
        self,
        request: NotificationRequest,
        rendered: RenderedPayload,
    ) -> DeliveryResult:
        started = datetime.now(timezone.utc)
        subject = request.subject or rendered.subject
        # Wrap plain text in <pre> for the HTML-only splitter.
        html_body = rendered.body_html or f"<pre>{rendered.body_text}</pre>"

        # Splitter v3 requires multipart for delivery. URL-encoded requests can
        # return a transaction ID without sending the email.
        # With files=, a (None, value) tuple sends a regular form field.
        multipart_payload: list[tuple[str, tuple[None, str]]] = [
            ("from",            (None, self._from_email)),
            ("subject",         (None, subject)),
            ("html",            (None, html_body, "text/html; charset=utf-8")),
            ("appName",         (None, self._app_name)),
        ]
        # Repeat the "to" field so the splitter parses a recipient list.
        multipart_payload += [("to", (None, r)) for r in request.recipients]
        if request.cc:
            multipart_payload += [("cc", (None, r)) for r in request.cc]
        if request.bcc:
            multipart_payload += [("bcc", (None, r)) for r in request.bcc]

        headers = {
            "Authorization": self._auth_token,
            # requests sets Content-Type with the generated multipart boundary.
        }

        try:
            response = requests.post(
                self._endpoint,
                files=multipart_payload,
                headers=headers,
                timeout=self._timeout,
                verify=False
            )
        except requests.exceptions.Timeout as e:
            return self._fail(request, started, "splitter_timeout", str(e))
        except requests.exceptions.ConnectionError as e:
            return self._fail(request, started, "splitter_connection", str(e))
        except requests.exceptions.RequestException as e:
            return self._fail(
                request, started, "splitter_network", type(e).__name__
            )
        except Exception as e:
            logger.exception(
                "unexpected exception in SplitterEmailChannel.send for %s",
                request.recipients,
            )
            return self._fail(request, started, "splitter_unknown", type(e).__name__)

        if not (200 <= response.status_code < 300):
            return self._fail(
                request,
                started,
                f"splitter_{response.status_code}",
                response.text[:500] if response.text else "(empty body)",
            )

        try:
            body = response.json()
        except (json.JSONDecodeError, ValueError) as e:
            return self._fail(
                request, started, "splitter_bad_response", f"JSON parse: {e}"
            )

        transaction_id = None
        if isinstance(body, dict):
            data = body.get("data") or {}
            if isinstance(data, dict):
                transaction_id = data.get("transactionID") or data.get("transactionId")

        # Report a delivery failure if the body carries an error status.
        if isinstance(body, dict):
            inner_code = body.get("statusCode")
            if inner_code is not None and inner_code != 200:
                return self._fail(
                    request,
                    started,
                    f"splitter_body_{inner_code}",
                    body.get("message", "(no message)"),
                    provider_message_id=transaction_id,
                )

        ended = datetime.now(timezone.utc)
        latency_ms = int((ended - started).total_seconds() * 1000)
        return DeliveryResult.ok(
            channel="email",
            recipients=request.recipients,
            delivered_at=ended,
            latency_ms=latency_ms,
            provider_message_id=transaction_id,
        )

    def _fail(
        self,
        request: NotificationRequest,
        started: datetime,
        error_code: str,
        error_detail: str,
        provider_message_id: str | None = None,
    ) -> DeliveryResult:
        ended = datetime.now(timezone.utc)
        latency_ms = int((ended - started).total_seconds() * 1000)
        return DeliveryResult.fail(
            channel="email",
            recipients=request.recipients,
            error_code=error_code,
            error_detail=error_detail,
            delivered_at=ended,
            latency_ms=latency_ms,
        )
