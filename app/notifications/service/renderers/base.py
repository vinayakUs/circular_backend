"""Interface for rendering notification templates."""
from __future__ import annotations

from abc import ABC, abstractmethod
from typing import Any, Mapping

from app.notifications.service.models import RenderedPayload


class TemplateNotFound(LookupError):
    """Raised when the requested template does not exist."""

class TemplateRenderError(RuntimeError):
    """Raised when template rendering fails (syntax error, missing variable, etc)."""


class TemplateRenderer(ABC):
    """Strategy interface for rendering templates into RenderedPayload."""

    @abstractmethod
    def render(
        self,
        template_name: str,
        variables: Mapping[str, Any],
    ) -> RenderedPayload:
        """Render the template with its variables into a payload.

        Raise TemplateNotFound for a missing template or TemplateRenderError
        if rendering fails. The notification service handles these errors before dispatch.
        """
        ...
