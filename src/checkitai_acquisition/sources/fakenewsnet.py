from __future__ import annotations

import argparse
import csv
import logging
import os
import sys
from typing import Dict, Iterable, List, Optional

from ..config import sha1, domain
from ..storage import ensure_dir

logger = logging.getLogger("checkitai")

csv.field_size_limit(sys.maxsize)


DEFAULT_FILES = [
    ("gossipcop", "fake", "gossipcop_fake.csv"),
    ("gossipcop", "real", "gossipcop_real.csv"),
    ("politifact", "fake", "politifact_fake.csv"),
    ("politifact", "real", "politifact_real.csv"),
]


def _safe_get(d: Dict[str, str], *keys: str) -> str:
    for k in keys:
        v = (d.get(k) or "").strip()
        if v:
            return v
    return ""


def iter_rows_from_file(path: str, dataset_name: str, label: str) -> Iterable[Dict[str, str]]:
    with open(path, "r", encoding="utf-8", newline="") as f:
        reader = csv.DictReader(f)
        if not reader.fieldnames:
            return

        for row in reader:
            rid = _safe_get(row, "id", "news_id", "article_id")
            url = _safe_get(row, "url", "news_url", "link")
            title = _safe_get(row, "title", "headline")
            tweet_ids = _safe_get(row, "tweet_ids", "tweets", "tweet_id")

            stable_id = rid or sha1(url or title)

            yield {
                "id": stable_id,
                "source": "fakenewsnet",
                "dataset": dataset_name,      
                "label": label,          
                "url": url,
                "source_domain": domain(url) if url else "",
                "title": title,
                "tweet_ids": tweet_ids,
            }


def load_fakenewsnet(dataset_dir: str, limit: Optional[int] = None) -> List[Dict[str, str]]:
    rows: List[Dict[str, str]] = []

    for dataset_name, label, filename in DEFAULT_FILES:
        path = os.path.join(dataset_dir, filename)
        if not os.path.exists(path):
            logger.warning("Fichier manquant: %s (skip)", path)
            continue

        for r in iter_rows_from_file(path, dataset_name, label):
            rows.append(r)
            if limit is not None and len(rows) >= limit:
                return rows

    return rows


def save_csv(rows: List[Dict[str, str]], out_csv: str) -> None:
    ensure_dir(os.path.dirname(out_csv) or ".")
    fieldnames = ["id", "source", "dataset", "label", "url", "source_domain", "title", "tweet_ids"]

    with open(out_csv, "w", encoding="utf-8", newline="") as f:
        w = csv.DictWriter(f, fieldnames=fieldnames)
        w.writeheader()
        for r in rows:
            w.writerow({k: r.get(k, "") for k in fieldnames})


def save_jsonl(rows: List[Dict[str, str]], out_jsonl: str) -> None:
    import json
    ensure_dir(os.path.dirname(out_jsonl) or ".")
    with open(out_jsonl, "w", encoding="utf-8") as f:
        for r in rows:
            f.write(json.dumps(r, ensure_ascii=False) + "\n")


def main() -> int:
    ap = argparse.ArgumentParser(description="Regroupe FakeNewsNet (CSV) en un fichier unique")
    ap.add_argument("--dataset-dir", default="dataset", help="Dossier contenant gossipcop_*.csv / politifact_*.csv")
    ap.add_argument("--limit", type=int, default=0, help="0 = pas de limite")
    ap.add_argument("--out-dir", default="data/fakenewsnet", help="Dossier de sortie")
    ap.add_argument("--jsonl", action="store_true", help="Export aussi un JSONL (debug)")
    ap.add_argument("--verbose", action="store_true")
    args = ap.parse_args()

    logging.basicConfig(
        level=logging.DEBUG if args.verbose else logging.INFO,
        format="%(asctime)s | %(levelname)s | %(message)s",
    )

    limit = None if args.limit == 0 else args.limit
    rows = load_fakenewsnet(args.dataset_dir, limit=limit)

    out_csv = os.path.join(args.out_dir, "posts.csv")
    save_csv(rows, out_csv)

    if args.jsonl:
        out_jsonl = os.path.join(args.out_dir, "posts.jsonl")
        save_jsonl(rows, out_jsonl)

    return 0


if __name__ == "__main__":
    raise SystemExit(main())