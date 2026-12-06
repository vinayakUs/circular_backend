"""psycopg implementation of :class:`CaptchaImageRepository`."""

from typing import Any, override
from uuid import UUID

from app.auth.captcha.repository.captcha_image_repository import CaptchaImageRepository


class PostgresCaptchaImageRepository(CaptchaImageRepository):

    def __init__(self, db_pool: Any) -> None:
        """
        Build the repository against an existing
        psycopg connection pool.
        """

        if db_pool is None:
            raise ValueError(
                "PostgresCaptchaImageRepository requires db_pool"
            )

        self.db_pool = db_pool

    @override
    def create(
        self,
        *,
        challenge_id: UUID,
        png_bytes: bytes,
        content_type: str,
    ) -> None:
        """
        Insert one CAPTCHA image into the database.
        """

        with self.db_pool.acquire() as conn:
            cur = conn.cursor()

            cur.execute(
                """
                INSERT INTO captcha_images
                    (challenge_id, png_bytes, content_type, byte_len)
                VALUES (%s, %s, %s, %s)
                """,
                (
                    str(challenge_id),
                    png_bytes,
                    content_type,
                    len(png_bytes),
                ),
            )

            conn.commit()
