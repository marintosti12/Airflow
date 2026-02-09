from __future__ import annotations
import argparse
import logging
import os
from typing import List, Optional

from dotenv import load_dotenv

from ..config import sha1, domain
from ..http_client import HTTPClient
from ..models import Post
from ..storage import save_jsonl, save_csv, ensure_dir

logger = logging.getLogger("checkitai")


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


def extract_newsapi(http: HTTPClient, api_key: str, query: str, language: str, limit: int) -> List[Post]:
    endpoint = "https://newsapi.org/v2/everything"
    page_size = min(100, max(1, limit))
    page = 1
    out: List[Post] = []

    while len(out) < limit:
        params = {
            "q": query,
            "language": language,
            "pageSize": page_size,
            "page": page,
            "sortBy": "publishedAt",
        }
        headers = {"X-Api-Key": api_key}

        resp = http.sess.get(endpoint, params=params, headers=headers, timeout=http.timeout_s)
        if resp.status_code >= 400:
            raise RuntimeError(f"NewsAPI error {resp.status_code}: {resp.text[:200]}")

        data = resp.json()
        articles = data.get("articles", [])
        if not articles:
            break

        for a in articles:
            if len(out) >= limit:
                break

            url = (a.get("url") or "").strip()
            title = (a.get("title") or "").strip()
            desc = (a.get("description") or "").strip()
            content = (a.get("content") or "").strip()
            img = (a.get("urlToImage") or "").strip()
            published = (a.get("publishedAt") or "").strip()
            source_name = ((a.get("source") or {}).get("name") or "").strip()

            text = " ".join([t for t in [title, desc, content] if t]).strip()
            if not url or not img or not text:
                continue

            pid = sha1(url)
            out.append(Post(
                id=pid,
                source="newsapi",
                url=url,
                source_domain=domain(url),
                published_at=published or None,
                title=title,
                text=text,
                image_url=img,
                language=language,
                metadata={"newsapi_source": source_name}
            ))

        page += 1

    return out


def main() -> int:
    ap = argparse.ArgumentParser(description="Extraction multimodale depuis NewsAPI (texte + image)")
    ap.add_argument("--query", required=True, help="Ex: election OR désinformation")
    ap.add_argument("--language", default="fr")
    ap.add_argument("--limit", type=int, default=50)
    ap.add_argument("--out-dir", default="data/newsapi")
    ap.add_argument("--download-images", action="store_true")
    ap.add_argument("--verbose", action="store_true")
    args = ap.parse_args()

    logging.basicConfig(level=logging.DEBUG if args.verbose else logging.INFO,
                        format="%(asctime)s | %(levelname)s | %(message)s")

    load_dotenv()
    api_key = os.getenv("NEWSAPI_KEY", "").strip()
    if not api_key:
        raise RuntimeError("NEWSAPI_KEY manquante dans .env")

    http = HTTPClient()
    posts = extract_newsapi(http, api_key, args.query, args.language, args.limit)

    if args.download_images:
        img_dir = os.path.join(args.out_dir, "images")
        for p in posts:
            p.image_path = download_image(http, p.image_url, img_dir, p.id)

    save_jsonl(posts, os.path.join(args.out_dir, "posts.jsonl"))
    save_csv(posts, os.path.join(args.out_dir, "posts.csv"))
    logger.info("OK ✅ %s posts NewsAPI sauvegardés dans %s", len(posts), args.out_dir)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
