from __future__ import annotations

import argparse
import logging
import os
import re
from datetime import datetime, timezone
from typing import Any, List, Optional, Tuple

import feedparser
from bs4 import BeautifulSoup

from ..config import sha1, domain
from ..http_client import HTTPClient
from ..models import Post
from ..storage import ensure_dir, save_csv, save_jsonl

logger = logging.getLogger("checkitai")

SNOPES_FEED_URL = "https://www.snopes.com/latest/feed-full/"


def _clean_whitespace(s: str) -> str:
    return re.sub(r"\s+", " ", (s or "")).strip()


def _epoch_from_struct(st) -> Optional[str]:
    if not st:
        return None
    try:
        dt = datetime(*st[:6], tzinfo=timezone.utc)
        return str(int(dt.timestamp()))
    except Exception:
        return None


def _get_entry_url(entry: Any) -> str:
    url = getattr(entry, "link", "") or ""
    if not url:
        url = getattr(entry, "guid", "") or ""
    return (url or "").strip()


def _get_content_encoded(entry: Any) -> str:
    content_list = getattr(entry, "content", None)
    if isinstance(content_list, list) and content_list:
        item = content_list[0]
        if isinstance(item, dict):
            return item.get("value") or ""
        return getattr(item, "value", "") or ""
    return ""


def _extract_first_image_url(soup: BeautifulSoup) -> Optional[str]:
    img = soup.find("img")
    if img and img.get("src"):
        src = img["src"].strip()
        if src.startswith("http"):
            return src
    return None


def _soup_to_text(soup: BeautifulSoup) -> str:
    for tag in soup(["script", "style", "noscript"]):
        tag.decompose()
    return _clean_whitespace(soup.get_text(separator=" ", strip=True))


def _extract_claim_rating(content_html: str) -> Tuple[str, str]:
    soup = BeautifulSoup(content_html or "", "lxml")
    claim = ""
    rating = ""

    ps = soup.find_all("p")
    for i, p in enumerate(ps):
        txt = p.get_text(strip=True).lower()
        if txt == "claim:" and i + 1 < len(ps):
            claim = ps[i + 1].get_text(" ", strip=True)
        if txt == "rating:" and i + 1 < len(ps):
            rating = ps[i + 1].get_text(" ", strip=True)

    return _clean_whitespace(claim), _clean_whitespace(rating)


def _normalize_rating(rating_raw: str) -> Optional[str]:
    r = (rating_raw or "").lower()
    if "false" in r:
        return "false"
    if "true" in r:
        return "true"
    if any(x in r for x in ["mixture", "mixed", "unproven", "undetermined", "unverified", "legend", "outdated"]):
        return "mixed"
    return None


def _looks_like_fact_check(content_html: str, url: str) -> bool:
    low = (content_html or "").lower()
    if "claim:" in low and "rating:" in low:
        return True
    if "/fact-check/" in (url or "").lower():
        return True
    return False


def download_image(http: HTTPClient, image_url: str, out_dir: str, base_id: str) -> Optional[str]:
    r = http.get(image_url, stream=True)
    if not r:
        return None

    ctype = (r.headers.get("Content-Type") or "").lower()
    if "image" not in ctype:
        return None

    ext = "jpg"
    if "png" in ctype:
        ext = "png"
    elif "webp" in ctype:
        ext = "webp"
    elif "gif" in ctype:
        ext = "gif"

    ensure_dir(out_dir)
    path = os.path.join(out_dir, f"{base_id}.{ext}")
    try:
        with open(path, "wb") as f:
            for chunk in r.iter_content(chunk_size=8192):
                if chunk:
                    f.write(chunk)
        return path
    except Exception as e:
        logger.warning("Image download failed url=%s err=%s", image_url, e)
        return None


def extract_snopes(
    limit: int = 50,
    feed_url: str = SNOPES_FEED_URL,
) -> List[Post]:
    logger.info("Fetching Snopes feed: %s", feed_url)
    feed = feedparser.parse(feed_url)

    entries = list(getattr(feed, "entries", []) or [])
    posts: List[Post] = []

    for entry in entries:
        if len(posts) >= limit:
            break

        url = _get_entry_url(entry)
        if not url:
            continue

        title = _clean_whitespace(getattr(entry, "title", "") or "")
        content_html = _get_content_encoded(entry)
        if not content_html:
            content_html = getattr(entry, "summary", "") or getattr(entry, "description", "") or ""

        if not _looks_like_fact_check(content_html, url):
            continue

        soup = BeautifulSoup(content_html, "lxml")
        image_url = _extract_first_image_url(soup)
        text = _soup_to_text(soup)

        claim, rating_raw = _extract_claim_rating(content_html)
        label = _normalize_rating(rating_raw)

        pid = sha1(url)
        published_at = _epoch_from_struct(getattr(entry, "published_parsed", None))

        tags = []
        if getattr(entry, "tags", None):
            tags = [t.get("term") for t in entry.tags if isinstance(t, dict)]

        posts.append(
            Post(
                id=pid,
                source="snopes",
                url=url,
                source_domain=domain(url),
                published_at=published_at,
                title=title or None,
                text=text or None,
                image_url=image_url,
                language="en",
                label=label,
                metadata={
                    "claim": claim or None,
                    "rating_raw": rating_raw or None,
                    "tags": tags,
                    "feed_url": feed_url,
                },
            )
        )

    logger.info("Snopes extraction: %s fact-check posts", len(posts))
    return posts


def main() -> int:
    ap = argparse.ArgumentParser(description="Extraction fact-checks depuis Snopes (RSS)")
    ap.add_argument("--limit", type=int, default=50)
    ap.add_argument("--out-dir", default="data/snopes")
    ap.add_argument("--download-images", action="store_true")
    ap.add_argument("--verbose", action="store_true")
    args = ap.parse_args()

    logging.basicConfig(
        level=logging.DEBUG if args.verbose else logging.INFO,
        format="%(asctime)s | %(levelname)s | %(message)s",
    )

    ensure_dir(args.out_dir)

    posts = extract_snopes(limit=args.limit)

    if args.download_images:
        http = HTTPClient()
        img_dir = os.path.join(args.out_dir, "images")
        for p in posts:
            if p.image_url:
                p.image_path = download_image(http, p.image_url, img_dir, p.id)

    save_jsonl(posts, os.path.join(args.out_dir, "posts.jsonl"))
    save_csv(posts, os.path.join(args.out_dir, "posts.csv"))
    logger.info("OK %s posts Snopes saved to %s", len(posts), args.out_dir)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
