from typing import Optional
from urllib.parse import urlparse


def valid_url(url: Optional[str]) -> bool:
    if not url:
        return False
    try:
        u = urlparse(url)
        return bool(u.scheme and u.netloc)
    except Exception:
        return False


def has_text_and_image(text: Optional[str], image_url: Optional[str]) -> bool:
    return bool(text and image_url)