"""Parse user and department mentions in comments.

User mentions use @alice or @alice@example.com. Department mentions use
@dep:compliance. An immediately preceding word character or @ blocks a match.
"""
from __future__ import annotations

import re

# The lookbehind prevents matching the @ inside an ordinary email address.
_MENTION_RE = re.compile(r"(?<![\w@])@((?:dep:)?)([A-Za-z0-9_.\-@]+)")


def parse_mentions(text: str) -> list[tuple[str, str]]:
    """Return ordered, deduplicated list of (target_type, target_id)."""
    out: list[tuple[str, str]] = []
    for m in _MENTION_RE.finditer(text):
        prefix, ident = m.group(1), m.group(2)
        if prefix == "dep:":
            out.append(("department", ident))
        else:
            out.append(("user", ident))
    return list(dict.fromkeys(out))
