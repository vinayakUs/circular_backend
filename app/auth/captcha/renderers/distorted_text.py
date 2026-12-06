import io
import os
from pathlib import Path
from random import randint
from typing import override

from captcha.image import ImageCaptcha

from app.auth.captcha.renderers.base import ChallengeRenderer


class DistortedTextRenderer(ChallengeRenderer):
    """Render CAPTCHA answers as PNGs with rotated characters, curves, and noise."""

    def __init__(
        self,
        font_file: str | os.PathLike,
        extra_curves: int = 2,
    ):
        path = Path(font_file)
        if not path.is_file():
            raise FileNotFoundError(f"Font file not found: {path}")
        self._font_file = str(path)
        self._extra_curves = extra_curves

    @override
    def render(self, answer: str, width: int, height: int) -> bytes:
        captcha = ImageCaptcha(
            width=width,
            height=height,
            fonts=[self._font_file],
            font_sizes=(int(height * 0.6), int(height * 0.7), int(height * 0.8)),
        )
        image = captcha.generate_image(answer)
        for _ in range(self._extra_curves):
            captcha.create_noise_curve(image, (randint(40, 120),) * 3)
        buf = io.BytesIO()
        image.save(buf, format="PNG", optimize=True)
        return buf.getvalue()

    @property
    @override
    def content_type(self) -> str:
        return "image/png"
