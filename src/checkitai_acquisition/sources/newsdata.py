from __future__ import annotations

import argparse
import logging
import os
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional
from urllib.parse import urlencode

import requests
from dotenv import load_dotenv

from ..config import sha1, domain
from ..http_client import HTTPClient
from ..models import Post
from ..storage import ensure_dir, save_csv, save_jsonl

logger = logging.getLogger("checkitai")

NEWSDATA_LATEST_ENDPOINT = "https://newsdata.io/api/1/latest"


def best_image_url(item: Dict[str, Any]) -> Optional[str]:
    url = (item.get("image_url") or "").strip()
    return url or None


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


def _to_epoch_seconds(pubdate: Optional[str]) -> Optional[str]:
    if not pubdate:
        return None
    s = pubdate.strip()
    if not s:
        return None

    try:
        s2 = s.replace("Z", "+00:00")
        dt: Optional[datetime] = None

        try:
            dt = datetime.fromisoformat(s2)
        except Exception:
            dt = None

        if dt is None:
            try:
                dt = datetime.strptime(s, "%Y-%m-%d %H:%M:%S")
                dt = dt.replace(tzinfo=timezone.utc)
            except Exception:
                dt = None

        if dt is None:
            return s

        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)

        return str(int(dt.timestamp()))
    except Exception:
        return s


def _build_params(
    apikey: str,
    q: Optional[str],
    country: Optional[str],
    category: Optional[str],
    language: Optional[str],
    dom: Optional[str],
    full_content: bool,
    page: Optional[str],
) -> Dict[str, str]:
    params: Dict[str, str] = {"apikey": apikey}

    if q:
        params["q"] = q
    if country:
        params["country"] = country
    if category:
        params["category"] = category 
    if language:
        params["language"] = language
    if dom:
        params["domain"] = dom

    if full_content:
        params["full_content"] = "1"
    if page:
        params["page"] = page

    return params


def _debug_requests_fallback(url: str) -> Optional[requests.Response]:
    try:
        resp = requests.get(url, timeout=30)
        logger.warning("NewsData raw status=%s body=%s", resp.status_code, (resp.text or "")[:1200])
        return resp
    except Exception as e:
        logger.warning("NewsData raw request failed err=%s", e)
        return None


def extract_newsdata_latest(
    query: Optional[str],
    limit: int,
    country: Optional[str] = None,
    category: Optional[str] = None,
    language: Optional[str] = None,
    dom: Optional[str] = None,
    full_content: bool = False,
    max_pages: int = 20,
) -> List[Post]:
    load_dotenv()

    apikey = (os.getenv("NEWSDATA_API_KEY", "") or "").strip()
    if not apikey:
        raise RuntimeError("NEWSDATA_API_KEY manquant (.env)")

    http = HTTPClient()

    posts: List[Post] = []
    page_token: Optional[str] = None
    pages = 0

    while len(posts) < limit and pages < max_pages:
        pages += 1

        params = _build_params(
            apikey=apikey,
            q=query,
            country=country,
            category=category,
            language=language,
            dom=dom,
            full_content=full_content,
            page=page_token,
        )

        qs = urlencode(params, doseq=True, safe=",")
        url = NEWSDATA_LATEST_ENDPOINT + "?" + qs

        r = http.get(url)

        if not r:
            logger.warning("NewsData.io request failed via HTTPClient (maybe non-200). Trying raw fallback...")
            raw = _debug_requests_fallback(url)
            if raw is not None and raw.status_code == 200:
                r = raw
            else:
                break

        try:
            data = r.json()
        except Exception as e:
            logger.warning("NewsData.io invalid JSON err=%s body=%s", e, (getattr(r, "text", "") or "")[:800])
            break

        results = data.get("results") or []
        if not isinstance(results, list):
            logger.warning("NewsData.io unexpected 'results' type=%s body=%s", type(results), str(data)[:800])
            break

        page_token = (data.get("nextPage") or "").strip() or None

        for item in results:
            if not isinstance(item, dict):
                continue

            title = (item.get("title") or "").strip()
            description = (item.get("description") or "").strip()
            content = (item.get("content") or "").strip()
            text = " ".join([t for t in [title, description, content] if t]).strip()

            img = best_image_url(item)
            if not text or not img:
                continue

            link = (item.get("link") or "").strip()
            article_id = (item.get("article_id") or "").strip()
            pid = sha1(article_id or link or text)

            src_url = (item.get("source_url") or "").strip()
            src_id = (item.get("source_id") or "").strip()

            posts.append(
                Post(
                    id=pid,
                    source="newsdataio",
                    url=link or src_url,
                    source_domain=domain(link or src_url),
                    published_at=_to_epoch_seconds(item.get("pubDate")),
                    title=title,
                    text=text,
                    image_url=img,
                    metadata={
                        "article_id": article_id or None,
                        "source_id": src_id or None,
                        "source_url": src_url or None,
                        "source_icon": (item.get("source_icon") or "").strip() or None,
                        "language": item.get("language"),
                        "country": item.get("country"),
                        "category": item.get("category"),
                        "keywords": item.get("keywords"),
                        "creator": item.get("creator"),
                        "video_url": (item.get("video_url") or "").strip() or None,
                        "duplicate": item.get("duplicate"),
                        "datatype": item.get("datatype"),
                        "ai_tag": item.get("ai_tag"),
                        "ai_region": item.get("ai_region"),
                        "ai_org": item.get("ai_org"),
                        "sentiment": item.get("sentiment"),
                        "sentiment_stats": item.get("sentiment_stats"),
                        "raw_pubDate": item.get("pubDate"),
                        "raw_pubDateTZ": item.get("pubDateTZ"),
                    },
                )
            )

            if len(posts) >= limit:
                break

        if not page_token:
            break

    return posts


def main() -> int:
    ap = argparse.ArgumentParser(description="Extraction multimodale depuis NewsData.io (texte + image)")
    ap.add_argument("--q", default=None, help="Mot-clé (q=...)")
    ap.add_argument("--limit", type=int, default=50)
    ap.add_argument("--out-dir", default="data/newsdataio")

    ap.add_argument("--country", default=None, help="Code pays (ex: fr, us)")
    ap.add_argument("--category", default=None, help="Catégories séparées par virgules (ex: breaking,business,domestic)")
    ap.add_argument("--language", default=None, help="Langue (ex: fr, en)")
    ap.add_argument("--domain", dest="domain_", default=None, help="Filtrer par domaine (ex: lemonde.fr)")
    ap.add_argument("--full-content", action="store_true", help="Demander full_content=1")
    ap.add_argument("--max-pages", type=int, default=20, help="Sécurité: nb max de pages à parcourir")

    ap.add_argument("--download-images", action="store_true")
    ap.add_argument("--verbose", action="store_true")
    args = ap.parse_args()

    logging.basicConfig(
        level=logging.DEBUG if args.verbose else logging.INFO,
        format="%(asctime)s | %(levelname)s | %(message)s",
    )

    ensure_dir(args.out_dir)

    posts = extract_newsdata_latest(
        query=args.q,
        limit=args.limit,
        country=args.country,
        category=args.category,
        language=args.language,
        dom=args.domain_,
        full_content=args.full_content,
        max_pages=args.max_pages,
    )

    if args.download_images:
        http = HTTPClient()
        img_dir = os.path.join(args.out_dir, "images")
        for p in posts:
            if p.image_url:
                p.image_path = download_image(http, p.image_url, img_dir, p.id)

    save_jsonl(posts, os.path.join(args.out_dir, "posts.jsonl"))
    save_csv(posts, os.path.join(args.out_dir, "posts.csv"))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())