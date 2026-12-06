"""Wire the notification transport, template renderer, and audit logger."""
from __future__ import annotations

import logging
import threading
from pathlib import Path

from config import Config

from app.notifications.service.channels.composite import (
    CompositeNotificationChannel,
)
from app.notifications.service.channels.smtp_email_channel import (
    SmtpEmailChannel,
)
from app.notifications.service.channels.splitter_email_channel import (
    SplitterEmailChannel,
)

from app.notifications.service.renderers.jinja_renderer import (
    JinjaTemplateRenderer,
)

from app.notifications.service.logger.audit_logger import (
    NotificationLogAuditLogger,
)
from app.notifications.service.repository.notification_log_repository import (
    NotificationLogRepository,
)
from db.postgres_client import get_postgres_client

from app.notifications.service.notification_service import (
    NotificationService,
)


logger = logging.getLogger(__name__)


def make_notification_service() -> NotificationService:
    """Build the notification service using the configured email backend.

    Register the transport as splitter_email or smtp_email for callers to select.
    """
    if Config.EMAIL_BACKEND == "splitter":
        email_channel = SplitterEmailChannel(
            endpoint=Config.INTERNAL_SPLITTER_EMAIL_URL,
            auth_token=Config.INTERNAL_SPLITTER_AUTH_TOKEN,
            app_name=Config.INTERNAL_SPLITTER_APP_NAME,
            from_email=Config.SMTP_FROM_EMAIL,
            timeout_seconds=Config.INTERNAL_SPLITTER_TIMEOUT_SECONDS,
        )
        email_channel_name = "splitter_email"
    else:
        email_channel = SmtpEmailChannel(
            host=Config.SMTP_HOST,
            port=Config.SMTP_PORT,
            username=Config.SMTP_USERNAME,
            password=Config.SMTP_PASSWORD,
            use_tls=Config.SMTP_USE_TLS,
            from_email=Config.SMTP_FROM_EMAIL,
            from_name=Config.SMTP_FROM_NAME,
            timeout_seconds=10.0,
        )
        email_channel_name = "smtp_email"

    channels = CompositeNotificationChannel(channels={
        email_channel_name: email_channel,
    })

    templates_dir = Path(__file__).parent / "templates"
    renderers = {
        "default": JinjaTemplateRenderer(template_dir=templates_dir),
    }

    log_repo = NotificationLogRepository(
        db_pool=get_postgres_client().get_pool(),
    )
    notification_logger = NotificationLogAuditLogger(repo=log_repo)

    return NotificationService(
        channels=channels,
        renderers=renderers,
        notification_logger=notification_logger,
    )


_service: NotificationService | None = None
_lock = threading.Lock()


def get_notification_service() -> NotificationService:
    """Return the shared service, building it on first use."""
    global _service
    if _service is None:
        with _lock:
            if _service is None:
                _service = make_notification_service()
                backend = Config.EMAIL_BACKEND
                logger.info(
                    "NotificationService initialized (email_backend=%s)", backend
                )
    return _service
