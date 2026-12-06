"""Persistence interface and records for refresh tokens."""
from __future__ import annotations

from abc import ABC, abstractmethod
from dataclasses import dataclass
from datetime import datetime
from uuid import UUID


@dataclass(slots=True, frozen=True)
class RefreshToken:
    """A stored refresh token with a family ID that links its rotation chain."""

    id: UUID
    user_db_id: UUID
    token_hash: str
    family_id: UUID
    issued_ip: str | None
    issued_user_agent: str | None
    consumed: bool
    consumed_at: datetime | None
    created_at: datetime
    expires_at: datetime


class RefreshTokenRepository(ABC):
    """Persistence boundary for the refresh_tokens table."""

    @abstractmethod
    def create(
        self,
        *,
        user_db_id: UUID,
        token_hash: str,
        family_id: UUID,
        issued_ip: str | None,
        issued_user_agent: str | None,
        ttl_seconds: int,
    ) -> RefreshToken:
        """Insert a new refresh token row with expires_at = now + ttl."""
        ...

    @abstractmethod
    def get_by_hash(self, token_hash: str) -> RefreshToken | None:
        """Look up a token by SHA-256 hash, including expired and consumed rows."""
        ...

    @abstractmethod
    def consume(self, token_id: UUID) -> bool:
        """Mark the token consumed atomically. Return whether this call updated it."""
        ...

    @abstractmethod
    def revoke_family(self, family_id: UUID) -> int:
        """Mark every unconsumed token in a family as consumed and return the count."""
        ...

    @abstractmethod
    def revoke_all_for_user(self, user_db_id: UUID) -> int:
        """Mark all of a user's outstanding tokens as consumed and return the count."""
        ...

    @abstractmethod
    def purge_family(self, family_id: UUID) -> int:
        """Delete a token family and return the number of rows removed."""
        ...

    @abstractmethod
    def delete_expired(self) -> int:
        """Delete expired rows and return the count."""
        ...
