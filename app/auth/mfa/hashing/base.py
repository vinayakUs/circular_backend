"""Interface for hashing one-time codes with a server-side secret."""
from __future__ import annotations

from abc import ABC, abstractmethod


class OtpHasher(ABC):
    @abstractmethod
    def hash(self, code: str) -> str:
        """Return a deterministic, hex-encoded hash of the code using a server-side secret."""
        ...
