import re
import html
from typing import Optional


def clean_text(text: Optional[str]) -> Optional[str]:
    if not text:
        return None
    text = html.unescape(text)
    text = re.sub(r"\s+", " ", text)
    text = text.strip()
    return text


def normalize_label(label: Optional[str]) -> Optional[str]:
    if not label:
        return None
    label = label.strip().lower()
    mapping = {
        "real": "real",
        "fake": "fake",
        "true": "real",
        "mostly-true": "real",
        "mostly true": "real",
        "half-true": "mixed",
        "half_true": "mixed",
        "half true": "mixed",
        "mixed": "mixed",
        "false": "fake",
        "mostly-false": "fake",
        "mostly false": "fake",
        "pants-fire": "fake",
        "pants on fire": "fake",
        "unknown": "unknown",
    }
    return mapping.get(label, label)