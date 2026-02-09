from __future__ import annotations
import csv
import json
import os
from typing import Iterable, List

from .models import Post


def ensure_dir(path: str) -> None:
    os.makedirs(path, exist_ok=True)


def save_jsonl(posts: Iterable[Post], out_path: str) -> None:
    ensure_dir(os.path.dirname(out_path) or ".")
    with open(out_path, "w", encoding="utf-8") as f:
        for p in posts:
            f.write(json.dumps(p.to_dict(), ensure_ascii=False) + "\n")


def save_csv(posts: List[Post], out_path: str) -> None:
    ensure_dir(os.path.dirname(out_path) or ".")
    fieldnames = [
        "id", "source", "source_domain", "url", "published_at",
        "title", "text", "image_url", "image_path", "language", "label"
    ]
    with open(out_path, "w", encoding="utf-8", newline="") as f:
        w = csv.DictWriter(f, fieldnames=fieldnames)
        w.writeheader()
        for p in posts:
            d = p.to_dict()
            w.writerow({k: d.get(k) for k in fieldnames})
