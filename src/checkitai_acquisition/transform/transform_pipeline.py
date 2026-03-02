from __future__ import annotations

import argparse
import csv
import json
import logging
import os
from typing import List, Dict, Optional
from urllib.parse import urlparse

from .cleaners import clean_text, normalize_label
from .validators import has_text_and_image

logging.basicConfig(level=logging.INFO, format="%(asctime)s | %(levelname)s | %(message)s")
logger = logging.getLogger("checkitai-transform")

FIELDS = [
    "id",
    "source",
    "dataset",
    "title",
    "text",
    "image_url",
    "published_at",
    "label",
    "language",
    "source_domain",
    "url",
]


def read_jsonl(path: str) -> List[Dict]:
    with open(path, encoding="utf-8") as f:
        return [json.loads(line) for line in f]


def safe_csv_field_limit() -> None:
    # évite l'erreur "field larger than field limit"
    try:
        import sys
        csv.field_size_limit(sys.maxsize)
    except Exception:
        pass


def normalize_url(url: Optional[str]) -> Optional[str]:
    if not url:
        return None
    u = url.strip()
    if not u:
        return None
    # FakeNewsNet a parfois des urls sans schéma
    if not u.startswith(("http://", "https://")):
        u = "https://" + u
    return u


def valid_url(url: Optional[str]) -> bool:
    if not url:
        return False
    try:
        p = urlparse(url)
        return bool(p.scheme and p.netloc)
    except Exception:
        return False


def get_domain(url: str) -> str:
    try:
        return urlparse(url).netloc
    except Exception:
        return ""


def transform_posts_jsonl(rows: List[Dict], dataset_name: str) -> List[Dict]:
    out: List[Dict] = []

    for r in rows:
        title = clean_text(r.get("title"))
        text = clean_text(r.get("text"))
        image_url = (r.get("image_url") or "").strip() or None
        url = normalize_url(r.get("url"))

        if not has_text_and_image(text, image_url):
            continue
        if not valid_url(url):
            continue

        out.append({
            "id": r.get("id"),
            "source": r.get("source"),
            "dataset": dataset_name,
            "title": title,
            "text": text,
            "image_url": image_url,
            "published_at": r.get("published_at"),
            "label": normalize_label(r.get("label")),
            "language": r.get("language"),
            "source_domain": r.get("source_domain") or get_domain(url),
            "url": url,
        })

    logger.info("Dataset %s → %s lignes valides", dataset_name, len(out))
    return out


def read_fakenewsnet_csv(path: str, dataset_name: str) -> List[Dict]:
    safe_csv_field_limit()

    out: List[Dict] = []
    with open(path, encoding="utf-8", newline="") as f:
        reader = csv.DictReader(f)
        for r in reader:
            # Colonnes typiques FakeNewsNet (selon ton fichier)
            rid = (r.get("id") or "").strip() or None
            label = (r.get("label") or "").strip() or None
            url = normalize_url(r.get("url"))

            title = clean_text(r.get("title"))
            text = clean_text(r.get("text") or r.get("content") or r.get("tweet_ids"))

            # FakeNewsNet n'a PAS forcément d'image => on met None
            image_url = (r.get("image_url") or "").strip() or None

            if not text:
                continue

            if not valid_url(url):
                continue

            out.append({
                "id": rid or url,
                "source": "fakenewsnet",
                "dataset": dataset_name,
                "title": title,
                "text": text,
                "image_url": image_url,
                "published_at": None,
                "label": normalize_label(label),
                "language": "en",
                "source_domain": get_domain(url),
                "url": url,
            })

    logger.info("Dataset %s (FakeNewsNet CSV) → %s lignes valides", dataset_name, len(out))
    return out


def main() -> int:
    ap = argparse.ArgumentParser(description="Pipeline de transformation CheckIt.AI")
    ap.add_argument("--input-dir", default="data")
    ap.add_argument("--dataset-dir", default="dataset", help="dossier où sont tes politifact_fake.csv etc.")
    ap.add_argument("--out", default="data/final_dataset.csv")
    args = ap.parse_args()

    all_rows: List[Dict] = []

    # 1) Sources “posts.jsonl” (rss/reddit/newsapi/newsdata/politifact…)
    for dataset_name in os.listdir(args.input_dir):
        jsonl_path = os.path.join(args.input_dir, dataset_name, "posts.jsonl")
        if os.path.isfile(jsonl_path):
            rows = read_jsonl(jsonl_path)
            all_rows.extend(transform_posts_jsonl(rows, dataset_name))

    # 2) FakeNewsNet (selon ta structure)
    # a) si tu as un combined.csv (ce que ton extracteur devrait produire)
    combined = os.path.join(args.input_dir, "fakenewsnet", "posts.csv")
    if os.path.isfile(combined):
        all_rows.extend(read_fakenewsnet_csv(combined, "fakenewsnet"))


    os.makedirs(os.path.dirname(args.out), exist_ok=True)
    with open(args.out, "w", encoding="utf-8", newline="") as f:
        w = csv.DictWriter(f, fieldnames=FIELDS)
        w.writeheader()
        for r in all_rows:
            w.writerow({k: r.get(k, "") for k in FIELDS})

    logger.info("✅ Dataset final généré : %s (%s lignes)", args.out, len(all_rows))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())