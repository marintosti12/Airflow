from __future__ import annotations
import hashlib
import os
from urllib.parse import urlparse


def sha1(s: str) -> str:
    return hashlib.sha1(s.encode("utf-8", errors="ignore")).hexdigest()


def domain(url: str) -> str:
    try:
        return urlparse(url).netloc.lower()
    except Exception:
        return ""


def getenv_str(key: str, default: str = "") -> str:
    return os.getenv(key, default).strip()
