"""Decode Gmail MIME bodies for expense parsing when snippets are incomplete."""

from __future__ import annotations

import base64
import re
from html import unescape
from typing import Any, Dict, List


def gmail_body_text(message: Dict[str, Any]) -> str:
    """Prefer plain text MIME parts; use HTML text only when plain text is absent."""
    plain: List[str] = []
    html: List[str] = []

    def visit(part: Dict[str, Any]) -> None:
        mime = part.get("mimeType", "")
        data = part.get("body", {}).get("data")
        if data and mime in ("text/plain", "text/html"):
            try:
                text = base64.urlsafe_b64decode(data + "=" * (-len(data) % 4)).decode(
                    "utf-8", errors="replace"
                )
            except (ValueError, TypeError):
                text = ""
            if mime == "text/plain":
                plain.append(text)
            else:
                text = re.sub(
                    r"<(script|style)\b[^>]*>.*?</\1>",
                    " ",
                    text,
                    flags=re.IGNORECASE | re.DOTALL,
                )
                html.append(unescape(re.sub(r"<[^>]+>", " ", text)))
        for child in part.get("parts", []):
            visit(child)

    visit(message.get("payload", {}))
    return " ".join(" ".join(plain or html).split())
