"""Interface for generating one-time codes."""
from __future__ import annotations

from abc import ABC, abstractmethod


class OtpGenerator(ABC):
    @abstractmethod
    def generate(self, length: int) -> str:
        """Generate a cryptographically secure code of the given length that the configured hasher accepts."""
        ...
