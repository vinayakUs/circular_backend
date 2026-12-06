"""Validate the CSRF token echoed from the readable cookie into X-CSRF-Token."""
from __future__ import annotations

import secrets


CSRF_HEADER = "X-CSRF-Token"

UNSAFE_METHODS = frozenset({"POST", "PUT", "PATCH", "DELETE"})


class CsrfTokenService:
    """Stateless: no storage, the token is the value itself."""

    def issue(self) -> str:
        return secrets.token_urlsafe(32)

    def validate(self, cookie_value: str | None, header_value: str | None) -> bool:
        """True iff both are present and equal. Constant-time compare."""
        if not cookie_value or not header_value:
            return False
        return secrets.compare_digest(cookie_value, header_value)

    @staticmethod
    def requires_csrf(method: str) -> bool:
        """Safe methods skip the check, so GET must stay side-effect free."""
        return method.upper() in UNSAFE_METHODS
