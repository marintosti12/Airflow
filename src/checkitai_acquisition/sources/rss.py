from __future__ import annotations

import argparse
import logging
import os
import re
from datetime import datetime, timezone
from typing import Any, List, Optional

import feedparser
import requests
from bs4 import BeautifulSoup

from ..config import sha1, domain
from ..http_client import HTTPClient
from ..models import Post
from ..storage import ensure_dir, save_csv, save_jsonl

logger = logging.getLogger("checkitai")

UA = "CheckItAI-Collector/1.0 (+https://checkitai.example.com)"

DEFAULT_FEEDS = [
    "https://www.lemonde.fr/rss/une.xml",
    "https://www.france24.com/fr/rss",
    "https://www.francetvinfo.fr/titres.rss",
    "https://feeds.bbci.co.uk/news/rss.xml",
]


def _epoch_from_struct(st) -> Optional[str]:
    if not st:
        return None
    try:
        dt = datetime(*st[:6], tzinfo=timezone.utc)
        return str(int(dt.timestamp()))
    except Exception:
        return None


def _extract_og_image(html: str) -> Optional[str]:
    soup = BeautifulSoup(html, "html.parser")
    tag = soup.find("meta", property="og:image")
    if tag and tag.get("content"):
        return tag["content"].strip()
    return None


def _extract_image_from_content(html: str) -> Optional[str]:
    soup = BeautifulSoup(html, "html.parser")
    img = soup.find("img")
    if img and img.get("src"):
        src = img["src"].strip()
        if src.startswith("http"):
            return src
    return None


def _get_entry_image(entry: Any) -> Optional[str]:
    for attr in ("media_content", "media_thumbnail"):
        media = getattr(entry, attr, None)
        if isinstance(media, list) and media:
            url = media[0].get("url", "").strip()
            if url:
                return url

    for enc in getattr(entry, "enclosures", []):
        if isinstance(enc, dict):
            etype = (enc.get("type") or "").lower()
            url = (enc.get("href") or enc.get("url") or "").strip()
            if "image" in etype and url:
                return url

    content_list = getattr(entry, "content", None)
    if isinstance(content_list, list) and content_list:
        html = content_list[0].get("value", "") if isinstance(content_list[0], dict) else ""
        img = _extract_image_from_content(html)
        if img:
            return img

    summary = getattr(entry, "summary", "") or ""
    if "<img" in summary:
        img = _extract_image_from_content(summary)
        if img:
            return img

    return None


def _clean_text(s: str) -> str:
    return re.sub(r"\s+", " ", s).strip()


def _entry_text(entry: Any) -> str:
    parts = []
    title = (getattr(entry, "title", "") or "").strip()
    if title:
        parts.append(title)

    summary = (getattr(entry, "summary", "") or "").strip()
    if summary:
        soup = BeautifulSoup(summary, "html.parser")
        txt = soup.get_text(" ", strip=True)
        if txt:
            parts.append(txt)

    content_list = getattr(entry, "content", None)
    if isinstance(content_list, list):
        for c in content_list:
            html = c.get("value", "") if isinstance(c, dict) else ""
            if html:
                soup = BeautifulSoup(html, "html.parser")
                txt = soup.get_text(" ", strip=True)
                if txt and len(txt) > 50:
                    parts.append(txt)

    return _clean_text(" ".join(parts))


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


def extract_rss(
    feed_urls: List[str],
    limit: int = 50,
    og_fallback: bool = False,
    timeout: int = 20,
) -> List[Post]:
    posts: List[Post] = []

    for feed_url in feed_urls:
        if len(posts) >= limit:
            break

        logger.info("Fetching RSS feed: %s", feed_url)

        try:
            resp = requests.get(feed_url, headers={"User-Agent": UA}, timeout=timeout)
        except Exception as e:
            logger.warning("RSS fetch failed url=%s err=%s", feed_url, e)
            continue

        if resp.status_code != 200:
            logger.warning("RSS status=%s url=%s", resp.status_code, feed_url)
            continue

        feed = feedparser.parse(resp.content)
        entries = feed.entries or []
        logger.info("RSS %s: %s entries", feed_url, len(entries))

        for entry in entries:
            if len(posts) >= limit:
                break

            link = (getattr(entry, "link", "") or "").strip()
            if not link:
                continue

            title = (getattr(entry, "title", "") or "").strip()
            text = _entry_text(entry)
            if not text:
                continue

            # Image: try feed metadata first, then og:image fallback
            image_url = _get_entry_image(entry)

            if not image_url and og_fallback:
                try:
                    page = requests.get(link, headers={"User-Agent": UA}, timeout=timeout)
                    if page.status_code == 200 and page.text:
                        image_url = _extract_og_image(page.text)
                except Exception:
                    pass

            pid = sha1(link)
            published_at = _epoch_from_struct(getattr(entry, "published_parsed", None))
            if not published_at:
                published_at = _epoch_from_struct(getattr(entry, "updated_parsed", None))

            # Detect language from feed
            lang = (getattr(feed.feed, "language", "") or "").strip()[:2] or None

            posts.append(
                Post(
                    id=pid,
                    source="rss",
                    url=link,
                    source_domain=domain(link),
                    published_at=published_at,
                    title=title or None,
                    text=text,
                    image_url=image_url,
                    language=lang,
                    metadata={
                        "feed_url": feed_url,
                        "feed_title": getattr(feed.feed, "title", None),
                    },
                )
            )

    logger.info("RSS extraction: %s posts from %s feeds", len(posts), len(feed_urls))
    return posts


def main() -> int:
    ap = argparse.ArgumentParser(description="Extraction multimodale depuis des flux RSS")
    ap.add_argument("--rss", action="append", default=[], help="URL de flux RSS (repeatable)")
    ap.add_argument("--limit", type=int, default=50)
    ap.add_argument("--out-dir", default="data/rss")
    ap.add_argument("--og-fallback", action="store_true", help="Fetch og:image from article page if no image in feed")
    ap.add_argument("--download-images", action="store_true")
    ap.add_argument("--verbose", action="store_true")
    args = ap.parse_args()

    logging.basicConfig(
        level=logging.DEBUG if args.verbose else logging.INFO,
        format="%(asctime)s | %(levelname)s | %(message)s",
    )

    feed_urls = args.rss if args.rss else DEFAULT_FEEDS

    ensure_dir(args.out_dir)

    posts = extract_rss(feed_urls=feed_urls, limit=args.limit, og_fallback=args.og_fallback)

    if args.download_images:
        http = HTTPClient()
        img_dir = os.path.join(args.out_dir, "images")
        for p in posts:
            if p.image_url:
                p.image_path = download_image(http, p.image_url, img_dir, p.id)

    save_jsonl(posts, os.path.join(args.out_dir, "posts.jsonl"))
    save_csv(posts, os.path.join(args.out_dir, "posts.csv"))
    logger.info("OK %s posts RSS saved to %s", len(posts), args.out_dir)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
