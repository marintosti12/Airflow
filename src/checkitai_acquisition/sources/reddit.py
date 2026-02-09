from __future__ import annotations
import argparse
import logging
import os
from typing import List, Optional

import praw
from dotenv import load_dotenv

from ..config import sha1, domain
from ..http_client import HTTPClient
from ..models import Post
from ..storage import save_jsonl, save_csv, ensure_dir


logger = logging.getLogger("checkitai")


def best_image_url(submission) -> Optional[str]:
    # Cas 1: post image direct
    url = (getattr(submission, "url", "") or "").strip()
    if any(url.lower().endswith(ext) for ext in [".jpg", ".jpeg", ".png", ".webp", ".gif"]):
        return url

    # Cas 2: preview (souvent présent)
    try:
        if submission.preview and submission.preview.get("images"):
            return submission.preview["images"][0]["source"]["url"].replace("&amp;", "&")
    except Exception:
        pass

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


def extract_reddit(subreddit: str, limit: int) -> List[Post]:
    load_dotenv()

    client_id = os.getenv("REDDIT_CLIENT_ID", "").strip()
    client_secret = os.getenv("REDDIT_CLIENT_SECRET", "").strip()
    user_agent = os.getenv("REDDIT_USER_AGENT", "checkitai-collector/0.1").strip()

    if not client_id or not client_secret:
        raise RuntimeError("REDDIT_CLIENT_ID / REDDIT_CLIENT_SECRET manquants (.env)")

    reddit = praw.Reddit(
        client_id=client_id,
        client_secret=client_secret,
        user_agent=user_agent,
    )

    posts: List[Post] = []

    for s in reddit.subreddit(subreddit).new(limit=limit):
        title = (s.title or "").strip()
        selftext = (s.selftext or "").strip()
        text = (title + " " + selftext).strip()

        img = best_image_url(s)
        if not text or not img:
            continue

        url = (s.url or "").strip()
        pid = sha1((s.permalink or url))

        posts.append(Post(
            id=pid,
            source="reddit",
            url="https://www.reddit.com" + s.permalink,
            source_domain="reddit.com",
            published_at=str(int(s.created_utc)) if getattr(s, "created_utc", None) else None,
            title=title,
            text=text,
            image_url=img,
            metadata={
                "subreddit": subreddit,
                "score": int(getattr(s, "score", 0)),
                "num_comments": int(getattr(s, "num_comments", 0)),
                "post_url": url,
                "post_domain": domain(url),
            }
        ))

    return posts


def main() -> int:
    ap = argparse.ArgumentParser(description="Extraction multimodale depuis Reddit (texte + image)")
    ap.add_argument("--subreddit", default="news", help="Subreddit (ex: news, worldnews, france)")
    ap.add_argument("--limit", type=int, default=50)
    ap.add_argument("--out-dir", default="data/reddit")
    ap.add_argument("--download-images", action="store_true")
    ap.add_argument("--verbose", action="store_true")
    args = ap.parse_args()

    logging.basicConfig(level=logging.DEBUG if args.verbose else logging.INFO,
                        format="%(asctime)s | %(levelname)s | %(message)s")

    http = HTTPClient()
    posts = extract_reddit(args.subreddit, args.limit)

    if args.download_images:
        img_dir = os.path.join(args.out_dir, "images")
        for p in posts:
            p.image_path = download_image(http, p.image_url, img_dir, p.id)

    save_jsonl(posts, os.path.join(args.out_dir, "posts.jsonl"))
    save_csv(posts, os.path.join(args.out_dir, "posts.csv"))
    logger.info("OK ✅ %s posts Reddit sauvegardés dans %s", len(posts), args.out_dir)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
