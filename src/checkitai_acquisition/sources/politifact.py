from __future__ import annotations

import argparse
import json
import logging
import os
import re
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional, Tuple

import feedparser
import requests
from bs4 import BeautifulSoup

from ..config import sha1, domain
from ..http_client import HTTPClient
from ..models import Post
from ..storage import ensure_dir, save_csv, save_jsonl

logger = logging.getLogger("checkitai")

UA = "checkitai-collector/0.1 (+https://github.com/your-org/your-repo)"
DEFAULT_RSS = "https://www.politifact.com/rss/factchecks/"


def _safe_get_text(resp: requests.Response, limit: int = 2000) -> str:
    try:
        return (resp.text or "")[:limit]
    except Exception:
        return ""


def _epoch_from_struct_time(st) -> Optional[str]:
    if not st:
        return None
    try:
        dt = datetime(*st[:6], tzinfo=timezone.utc)
        return str(int(dt.timestamp()))
    except Exception:
        return None


def _extract_jsonld_objects(html: str) -> List[Dict[str, Any]]:
    soup = BeautifulSoup(html, "html.parser")
    out: List[Dict[str, Any]] = []
    for tag in soup.find_all("script", attrs={"type": "application/ld+json"}):
        raw = (tag.string or tag.get_text() or "").strip()
        if not raw:
            continue
        try:
            obj = json.loads(raw)
        except Exception:
            raw2 = re.sub(r"\s+", " ", raw)
            try:
                obj = json.loads(raw2)
            except Exception:
                continue

        if isinstance(obj, dict):
            out.append(obj)
        elif isinstance(obj, list):
            out.extend([x for x in obj if isinstance(x, dict)])
    return out


def _is_claimreview(obj: Dict[str, Any]) -> bool:
    t = obj.get("@type")
    if isinstance(t, str):
        return t.lower() == "claimreview"
    if isinstance(t, list):
        return any(isinstance(x, str) and x.lower() == "claimreview" for x in t)
    return False


def _find_claimreview(jsonlds: List[Dict[str, Any]]) -> Optional[Dict[str, Any]]:
    for o in jsonlds:
        if _is_claimreview(o):
            return o

    for o in jsonlds:
        g = o.get("@graph")
        if isinstance(g, list):
            for x in g:
                if isinstance(x, dict) and _is_claimreview(x):
                    return x

    return None


def _rating_to_binary(label: Optional[str]) -> Optional[str]:
    if not label:
        return None
    s = label.strip().lower()
    if s in {"true", "mostly true"}:
        return "true"
    if s in {"half true", "half-true"}:
        return "half_true"
    if s in {"mostly false", "false", "pants on fire", "pants-fire"}:
        return "false"
    return None


def _extract_label_from_claimreview(cr: Dict[str, Any]) -> Tuple[Optional[str], Optional[str]]:
    rr = cr.get("reviewRating") or {}
    if isinstance(rr, list) and rr:
        rr = rr[0]
    if not isinstance(rr, dict):
        rr = {}

    raw = rr.get("alternateName") or rr.get("ratingValue") or rr.get("name")
    if isinstance(raw, (int, float)):
        raw = str(raw)
    if isinstance(raw, str):
        raw_label = raw.strip()
        return raw_label, _rating_to_binary(raw_label)

    return None, None


def _extract_og(soup: BeautifulSoup) -> Dict[str, str]:
    out: Dict[str, str] = {}
    for prop in ["og:title", "og:description", "og:image", "og:url"]:
        tag = soup.find("meta", property=prop)
        if tag and tag.get("content"):
            out[prop] = tag["content"].strip()
    return out


def _extract_main_text(soup: BeautifulSoup) -> str:
    parts: List[str] = []

    h1 = soup.find("h1")
    if h1:
        parts.append(h1.get_text(" ", strip=True))

    paras = [p.get_text(" ", strip=True) for p in soup.find_all("p")]
    paras = [p for p in paras if p and len(p) >= 80]

    parts.extend(paras[:8])

    text = " ".join([p for p in parts if p]).strip()
    return re.sub(r"\s+", " ", text)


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
    elif "jpeg" in ctype:
        ext = "jpg"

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


def extract_politifact_factchecks(
    limit: int,
    rss_url: str = DEFAULT_RSS,
    timeout: int = 20,
) -> List[Post]:
    try:
        resp = requests.get(rss_url, headers={"User-Agent": UA}, timeout=timeout)
    except Exception as e:
        logger.warning("RSS fetch failed url=%s err=%s", rss_url, e)
        return []

    if resp.status_code != 200:
        logger.warning("RSS status=%s body=%s", resp.status_code, _safe_get_text(resp))
        return []

    feed = feedparser.parse(resp.content)
    entries = feed.entries or []
    if not entries:
        logger.warning("RSS parsed but empty entries (url=%s)", rss_url)

    posts: List[Post] = []

    for e in entries:
        if len(posts) >= limit:
            break

        link = (getattr(e, "link", "") or "").strip()
        if not link:
            continue

        published_at = _epoch_from_struct_time(getattr(e, "published_parsed", None))
        if not published_at:
            published_at = _epoch_from_struct_time(getattr(e, "updated_parsed", None))

        try:
            r = requests.get(link, headers={"User-Agent": UA}, timeout=timeout)
        except Exception as ex:
            logger.debug("Page fetch failed link=%s err=%s", link, ex)
            continue

        if r.status_code != 200 or not (r.text or "").strip():
            logger.debug("Page status=%s link=%s body=%s", r.status_code, link, _safe_get_text(r))
            continue

        soup = BeautifulSoup(r.text, "html.parser")
        og = _extract_og(soup)
        img = (og.get("og:image") or "").strip() or None

        # ClaimReview label (si dispo)
        jsonlds = _extract_jsonld_objects(r.text)
        cr = _find_claimreview(jsonlds)
        raw_label, bin_label = (None, None)
        if cr:
            raw_label, bin_label = _extract_label_from_claimreview(cr)

        title = (og.get("og:title") or getattr(e, "title", "") or "").strip()
        desc = (og.get("og:description") or getattr(e, "summary", "") or "").strip()
        body = _extract_main_text(soup)

        text = " ".join([x for x in [title, desc, body] if x]).strip()
        text = re.sub(r"\s+", " ", text)
        if len(text) > 5000:
            text = text[:5000].rstrip() + "…"

        if not text:
            continue

        pid = sha1(link)

        posts.append(
            Post(
                id=pid,
                source="politifact",
                url=link,
                source_domain=domain(link),
                published_at=published_at,
                title=title or None,
                text=text,
                image_url=img,
                label=bin_label,  # "true" / "false" / "half_true" / None
                metadata={
                    "raw_label": raw_label,
                    "rss_url": rss_url,
                    "og": og,
                },
            )
        )

    return posts


def main() -> int:
    ap = argparse.ArgumentParser(description="Extraction multimodale + label depuis PolitiFact (RSS + pages)")
    ap.add_argument("--limit", type=int, default=50)
    ap.add_argument("--out-dir", default="data/politifact")
    ap.add_argument("--rss-url", default=DEFAULT_RSS)
    ap.add_argument("--download-images", action="store_true")
    ap.add_argument("--verbose", action="store_true")
    args = ap.parse_args()

    logging.basicConfig(
        level=logging.DEBUG if args.verbose else logging.INFO,
        format="%(asctime)s | %(levelname)s | %(message)s",
    )

    ensure_dir(args.out_dir)

    posts = extract_politifact_factchecks(limit=args.limit, rss_url=args.rss_url)

    if args.download_images:
        http = HTTPClient()
        img_dir = os.path.join(args.out_dir, "images")
        for p in posts:
            if p.image_url:
                p.image_path = download_image(http, p.image_url, img_dir, p.id)

    save_jsonl(posts, os.path.join(args.out_dir, "posts.jsonl"))
    save_csv(posts, os.path.join(args.out_dir, "posts.csv"))
    logger.info("OK ✅ %s posts PolitiFact sauvegardés dans %s", len(posts), args.out_dir)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())