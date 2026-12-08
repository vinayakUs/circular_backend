

from abc import ABC, abstractmethod
from uuid import UUID


class CaptchaImageRepository(ABC):
    """Store rendered CAPTCHA images by challenge ID. The database cascades challenge deletions."""

    @abstractmethod
    def create(
        self,
        *,
        challenge_id: UUID,
        png_bytes: bytes,
        content_type: str,
    ) -> None:
        """Persist image bytes for an existing CAPTCHA challenge."""
        ...
