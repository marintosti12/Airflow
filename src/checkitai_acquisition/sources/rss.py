from __future__ import annotations
import argparse
import logging
import os
import time
from typing import List, Optional

import feedparser
from bs4 import BeautifulSoup

from ..config import sha1, domain
from ..http_client import HTTPClient
from ..models import Post
from ..storage import save_jsonl, save_csv, ensure_dir

logger = logging.getLogger("checkitai")


def extract_og_image(html: str) -> Optional[str]:
    soup = BeautifulSoup(html, "lxml")
    tag = soup.find("meta", property="og:image")
    if tag and tag.get("content"):
        return tag["content"].strip()
    tag = soup.find("meta", attrs={"name": "twitter:image"})
    if tag and tag.get("content"):
        return tag["content"].strip()
    return None


def entry_image(entry) -> Optional[str]:
    media = getattr(entry, "media_content", None)
    if media and isinstance(media, list) and media and media[0].get("url"):
        return media[0]["url"]

    links = getattr(entry, "links", None)
    if links and isinstance(links, list):
        for l in links:
            if str(l.get("type", "")).startswith("image") and l.get("href"):
                return l["href"]

    enclosures = getattr(entry, "enclosures", None)
    if enclosures and isinstance(enclosures, list):
        for enc in enclosures:
            if str(enc.get("type", "")).startswith("image") and enc.get("href"):
                return enc["href"]

    return None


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


def extract_rss(http: HTTPClient, rss_urls: List[str], limit_per_feed: int, og_fallback: bool, sleep_s: float) -> List[Post]:
    out: List[Post] = []

    for feed_url in rss_urls:
        logger.info("RSS: %s", feed_url)
        feed = feedparser.parse(feed_url)
        entries = getattr(feed, "entries", [])[:limit_per_feed]

        for entry in entries:
            url = (getattr(entry, "link", "") or "").strip()
            title = (getattr(entry, "title", "") or "").strip()
            summary = (getattr(entry, "summary", "") or "").strip()
            img = entry_image(entry)

            if og_fallback and (not img) and url:
                resp = http.get(url)
                if resp and resp.text:
                    img = extract_og_image(resp.text) or img

            text = (title + " " + summary).strip()
            if not text or not img or not url:
                continue

            pid = sha1(url)
            out.append(Post(
                id=pid,
                source="rss",
                url=url,
                source_domain=domain(url),
                published_at=None,  # RSS date variable selon flux, optionnel ici
                title=title,
                text=text,
                image_url=img,
                metadata={"feed_url": feed_url},
            ))

            if sleep_s > 0:
                time.sleep(sleep_s)

    return out


def main() -> int:
    ap = argparse.ArgumentParser(description="Extraction multimodale depuis RSS (texte + image)")
    ap.add_argument("--rss", action="append", help="URL RSS (peut être répété)", required=True)
    ap.add_argument("--limit", type=int, default=30, help="Max items par flux")
    ap.add_argument("--og-fallback", action="store_true", help="Si pas d'image RSS, tente og:image")
    ap.add_argument("--sleep", type=float, default=0.0, help="Pause entre requêtes (s)")
    ap.add_argument("--out-dir", default="data/rss", help="Dossier de sortie")
    ap.add_argument("--download-images", action="store_true", help="Télécharger les images")
    ap.add_argument("--verbose", action="store_true")
    args = ap.parse_args()

    logging.basicConfig(level=logging.DEBUG if args.verbose else logging.INFO,
                        format="%(asctime)s | %(levelname)s | %(message)s")

    http = HTTPClient()
    posts = extract_rss(http, args.rss, args.limit, args.og_fallback, args.sleep)

    # téléchargement images
    img_dir = os.path.join(args.out_dir, "images")
    if args.download_images:
        for p in posts:
            p.image_path = download_image(http, p.image_url, img_dir, p.id)

    save_jsonl(posts, os.path.join(args.out_dir, "posts.jsonl"))
    save_csv(posts, os.path.join(args.out_dir, "posts.csv"))

    logger.info("OK ✅ %s posts RSS sauvegardés dans %s", len(posts), args.out_dir)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
