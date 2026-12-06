"""Issue, rotate, and revoke refresh tokens by session family."""
from __future__ import annotations

import hashlib
import logging
import secrets
import uuid
from datetime import datetime, timezone
from uuid import UUID

from app.auth.session.repository.refresh_token_repository import (
    RefreshToken,
    RefreshTokenRepository,
)
from config import Config


logger = logging.getLogger(__name__)


class RefreshTokenError(Exception):
    """Base for all refresh-token failures."""


class RefreshTokenInvalidError(RefreshTokenError):
    """The token is unknown, expired, or was consumed concurrently."""


class RefreshTokenReuseError(RefreshTokenError):
    """The token was reused and its family was revoked."""


class RefreshTokenService:
    def __init__(
        self,
        *,
        repo: RefreshTokenRepository,
        ttl_seconds: int = Config.REFRESH_TOKEN_TTL_MINUTES * 60,
        reuse_grace_seconds: int = Config.REFRESH_REUSE_GRACE_SECONDS,
    ) -> None:
        self._repo = repo
        self._ttl = ttl_seconds
        self._grace = reuse_grace_seconds

    def issue(
        self,
        *,
        user_db_id: UUID,
        issued_ip: str | None,
        issued_user_agent: str | None,
    ) -> tuple[str, RefreshToken]:
        """Mint the first token of a brand-new rotation chain."""
        return self._mint(
            user_db_id=user_db_id,
            family_id=uuid.uuid4(),
            issued_ip=issued_ip,
            issued_user_agent=issued_user_agent,
        )

    def rotate(
        self,
        *,
        plaintext_token: str,
        issued_ip: str | None,
        issued_user_agent: str | None,
    ) -> tuple[str, RefreshToken]:
        """Rotate a refresh token within its session family.

        Invalid tokens raise RefreshTokenInvalidError. Reuse outside the grace
        window revokes the family and raises RefreshTokenReuseError.
        """
        if not plaintext_token:
            raise RefreshTokenInvalidError("empty refresh token")

        record = self._repo.get_by_hash(self._hash(plaintext_token))
        if record is None:
            raise RefreshTokenInvalidError("unknown refresh token")

        if record.consumed:
            # The grace window accommodates concurrent browser requests.
            if self._within_grace(record.consumed_at):
                logger.info("Refresh replay within grace for user=%s family=%s", record.user_db_id, record.family_id)
                return self._mint(
                    user_db_id=record.user_db_id,
                    family_id=record.family_id,
                    issued_ip=issued_ip,
                    issued_user_agent=issued_user_agent,
                )

            revoked = self._repo.revoke_family(record.family_id)
            logger.warning("REFRESH TOKEN REUSE DETECTED user=%s family=%s consumed_at=%s revoked=%s token(s)", record.user_db_id, record.family_id, record.consumed_at, revoked)
            raise RefreshTokenReuseError(f"refresh token reused; revoked {revoked} token(s) in family {record.family_id}")

        if record.expires_at <= datetime.now(timezone.utc):
            raise RefreshTokenInvalidError("refresh token expired")

        # Require this request to consume the token before minting its successor.
        if not self._repo.consume(record.id):
            raise RefreshTokenInvalidError("refresh token consumed concurrently")

        return self._mint(
            user_db_id=record.user_db_id,
            family_id=record.family_id,
            issued_ip=issued_ip,
            issued_user_agent=issued_user_agent,
        )

    def revoke(self, plaintext_token: str | None) -> bool:
        """Purge the presented token's family. Return whether the token was found."""
        if not plaintext_token:
            return False
        record = self._repo.get_by_hash(self._hash(plaintext_token))
        if record is None:
            return False
        self._repo.purge_family(record.family_id)
        logger.info("Revoked refresh family %s for user=%s", record.family_id, record.user_db_id)
        return True

    def revoke_all_for_user(self, user_db_id: UUID) -> int:
        """End every session for a user."""
        revoked = self._repo.revoke_all_for_user(user_db_id)
        logger.info("Revoked %s refresh token(s) across all families for user=%s", revoked, user_db_id)
        return revoked

    def _mint(
        self,
        *,
        user_db_id: UUID,
        family_id: UUID,
        issued_ip: str | None,
        issued_user_agent: str | None,
    ) -> tuple[str, RefreshToken]:
        plaintext = secrets.token_urlsafe(32)
        record = self._repo.create(
            user_db_id=user_db_id,
            token_hash=self._hash(plaintext),
            family_id=family_id,
            issued_ip=issued_ip,
            issued_user_agent=(issued_user_agent or "")[:200],
            ttl_seconds=self._ttl,
        )
        return plaintext, record

    @staticmethod
    def _hash(plaintext: str) -> str:
        return hashlib.sha256(plaintext.encode("utf-8")).hexdigest()

    def _within_grace(self, consumed_at: datetime | None) -> bool:
        if consumed_at is None:
            return False
        age = (datetime.now(timezone.utc) - consumed_at).total_seconds()
        return 0 <= age <= self._grace
