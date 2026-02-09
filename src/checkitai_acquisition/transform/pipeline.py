from __future__ import annotations

import argparse
import csv
import datetime
import hashlib
import json
import logging
import os
import re
from dataclasses import dataclass
from typing import Any, Dict, Iterable, List, Optional, Tuple
from urllib.parse import urlparse

import requests
from dateutil import parser as dtparser

logger = logging.getLogger("checkitai.transform")

# -----------------------------
# Utils lecture/écriture
# -----------------------------

def read_jsonl(path: str) -> Iterable[Dict[str, Any]]:
    with open(path, "r", encoding="utf-8") as f:
        for line_no, line in enumerate(f, start=1):
            line = line.strip()
            if not line:
                continue
            try:
                yield json.loads(line)
            except json.JSONDecodeError:
                logger.warning("Ligne JSON invalide ignorée (fichier=%s, ligne=%s)", path, line_no)


def write_jsonl(rows: Iterable[Dict[str, Any]], path: str) -> None:
    os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
    with open(path, "w", encoding="utf-8") as f:
        for r in rows:
            f.write(json.dumps(r, ensure_ascii=False) + "\n")


def write_csv(rows: List[Dict[str, Any]], path: str, columns: List[str]) -> None:
    os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
    with open(path, "w", encoding="utf-8", newline="") as f:
        w = csv.DictWriter(f, fieldnames=columns)
        w.writeheader()
        for r in rows:
            w.writerow({c: r.get(c) for c in columns})


# -----------------------------
# Normalisation / Nettoyage
# -----------------------------

WHITESPACE_RE = re.compile(r"\s+")
URL_RE = re.compile(r"^https?://", re.IGNORECASE)


def clean_text(text: Optional[str]) -> str:
    """Nettoyage simple: strip, espaces, suppression de caractères de contrôle."""
    if not text:
        return ""
    text = text.replace("\u00ad", "")  # soft hyphen
    text = re.sub(r"[\x00-\x1f\x7f]", " ", text)  # contrôle
    text = WHITESPACE_RE.sub(" ", text).strip()
    return text


def normalize_url(url: Optional[str]) -> Optional[str]:
    if not url:
        return None
    url = url.strip()
    if not url:
        return None
    if not URL_RE.match(url):
        return None
    return url


def get_domain(url: Optional[str]) -> Optional[str]:
    if not url:
        return None
    try:
        return urlparse(url).netloc.lower()
    except Exception:
        return None


def normalize_datetime(value: Any) -> Optional[str]:
    """
    Produit une date ISO 8601 si possible.
    - accepte déjà ISO
    - accepte timestamp string/int (ex reddit created_utc, secondes)
    - accepte formats humains
    """
    if value is None:
        return None

    # int/float timestamp (seconds since epoch)
    if isinstance(value, (int, float)):
        try:
            dt = datetime.datetime.fromtimestamp(int(value), tz=datetime.timezone.utc)
            return dt.isoformat()
        except Exception:
            return None

    if isinstance(value, str):
        v = value.strip()
        if not v:
            return None

        # timestamp en string
        if v.isdigit():
            try:
                dt = datetime.datetime.fromtimestamp(int(v), tz=datetime.timezone.utc)
                return dt.isoformat()
            except Exception:
                return None

        # date string quelconque
        try:
            # dateutil peut retourner naive -> on la garde telle quelle
            return dtparser.parse(v).isoformat()
        except Exception:
            return v  # fallback

    return None


def is_probably_opinion(text: str) -> bool:
    """Heuristique légère (feature engineering, pas filtrage strict)."""
    t = text.lower()
    markers = ["je pense", "à mon avis", "opinion", "selon moi", "imo", "i think"]
    return any(m in t for m in markers)


# -----------------------------
# Validation image (optionnelle)
# -----------------------------

@dataclass
class ImageValidationResult:
    ok: bool
    status_code: Optional[int]
    content_type: Optional[str]
    reason: Optional[str]


def validate_image_url(image_url: Optional[str]) -> bool:
    if not image_url:
        return False
    return normalize_url(image_url) is not None


def http_head_image(image_url: str, timeout_s: int = 10) -> ImageValidationResult:
    try:
        r = requests.head(
            image_url,
            timeout=timeout_s,
            allow_redirects=True,
            headers={"User-Agent": "CheckItAI-Transform/1.0"},
        )
        ctype = (r.headers.get("Content-Type") or "").lower()
        if r.status_code >= 400:
            return ImageValidationResult(False, r.status_code, ctype or None, "http_error")
        if "image" not in ctype:
            return ImageValidationResult(False, r.status_code, ctype or None, "not_image")
        return ImageValidationResult(True, r.status_code, ctype or None, None)
    except Exception:
        # fallback GET minimal
        try:
            r = requests.get(
                image_url,
                timeout=timeout_s,
                allow_redirects=True,
                stream=True,
                headers={"User-Agent": "CheckItAI-Transform/1.0"},
            )
            ctype = (r.headers.get("Content-Type") or "").lower()
            if r.status_code >= 400:
                return ImageValidationResult(False, r.status_code, ctype or None, "http_error_get")
            if "image" not in ctype:
                return ImageValidationResult(False, r.status_code, ctype or None, "not_image_get")
            return ImageValidationResult(True, r.status_code, ctype or None, None)
        except Exception as e2:
            return ImageValidationResult(False, None, None, f"network_error:{type(e2).__name__}")


# -----------------------------
# Mapping brut -> canonique
# -----------------------------

CANONICAL_COLUMNS = [
    "post_id",
    "source",
    "url",
    "source_domain",
    "published_at",
    "title",
    "text",
    "image_url",
    "language",
    "label",
    # colonnes générées
    "text_length",
    "has_image",
    "image_url_valid",
    "image_head_ok",
    "image_content_type",
    "is_opinion_marker",
]


def map_to_canonical(raw: Dict[str, Any]) -> Dict[str, Any]:
    source = str(raw.get("source") or "").strip() or "unknown"

    url = normalize_url(raw.get("url"))
    image_url = normalize_url(raw.get("image_url")) or normalize_url(raw.get("urlToImage"))
    title = clean_text(raw.get("title"))
    text = clean_text(raw.get("text") or raw.get("content") or raw.get("description"))

    post_id = str(raw.get("id") or "").strip()
    if not post_id and url:
        post_id = hashlib.sha1(url.encode("utf-8")).hexdigest()

    published_at = normalize_datetime(raw.get("published_at") or raw.get("publishedAt") or raw.get("created_utc"))

    source_domain = raw.get("source_domain") or get_domain(url) or None
    language = raw.get("language")
    label = raw.get("label")

    return {
        "post_id": post_id or None,
        "source": source,
        "url": url,
        "source_domain": (str(source_domain).lower() if source_domain else None),
        "published_at": published_at,
        "title": title,
        "text": text,
        "image_url": image_url,
        "language": language,
        "label": label,
        "text_length": None,
        "has_image": None,
        "image_url_valid": None,
        "image_head_ok": None,
        "image_content_type": None,
        "is_opinion_marker": None,
    }


# -----------------------------
# Transform pipeline
# -----------------------------

def transform_records(
    raws: Iterable[Dict[str, Any]],
    validate_images_over_http: bool,
    http_timeout_s: int,
    *,
    dedupe: bool,
) -> Tuple[List[Dict[str, Any]], Dict[str, int]]:
    out: List[Dict[str, Any]] = []
    seen_ids: set[str] = set()

    stats = {
        "read": 0,
        "kept": 0,
        "deduped": 0,
        "dropped_missing_text_or_image": 0,
        "dropped_missing_url": 0,
        "image_http_checked": 0,
        "image_http_ok": 0,
    }

    for raw in raws:
        stats["read"] += 1
        rec = map_to_canonical(raw)

        if not rec["url"]:
            stats["dropped_missing_url"] += 1
            continue

        if not rec["text"] or not rec["image_url"]:
            stats["dropped_missing_text_or_image"] += 1
            continue

        # dedupe par post_id
        if dedupe and rec["post_id"]:
            if rec["post_id"] in seen_ids:
                stats["deduped"] += 1
                continue
            seen_ids.add(rec["post_id"])

        rec["text_length"] = len(rec["text"])
        rec["has_image"] = True
        rec["image_url_valid"] = validate_image_url(rec["image_url"])
        rec["is_opinion_marker"] = is_probably_opinion(rec["text"])

        if validate_images_over_http and rec["image_url_valid"]:
            stats["image_http_checked"] += 1
            res = http_head_image(rec["image_url"], timeout_s=http_timeout_s)
            rec["image_head_ok"] = res.ok
            rec["image_content_type"] = res.content_type
            if res.ok:
                stats["image_http_ok"] += 1
        else:
            rec["image_head_ok"] = None
            rec["image_content_type"] = None

        out.append(rec)
        stats["kept"] += 1

    return out, stats


def iter_all_inputs(paths: List[str]) -> Iterable[Dict[str, Any]]:
    for p in paths:
        logger.info("Lecture: %s", p)
        yield from read_jsonl(p)


def safe_stem(path: str) -> str:
    # "data/newsapi/posts.jsonl" -> "newsapi_posts"
    base = os.path.basename(path)
    name = os.path.splitext(base)[0]
    parent = os.path.basename(os.path.dirname(path))
    return f"{parent}_{name}".replace(" ", "_")


def main() -> int:
    ap = argparse.ArgumentParser(description="Pipeline de transformation multimodale (brut -> canonique)")

    # ✅ input répétable
    ap.add_argument("--input", action="append", required=True, help="Chemin JSONL brut (répétable)")

    ap.add_argument("--out-dir", default="data/processed", help="Dossier de sortie")

    # export
    ap.add_argument("--per-input-output", action="store_true",
                    help="Si activé, écrit un JSONL/CSV par fichier d'entrée au lieu d'un export global.")
    ap.add_argument("--dedupe", action="store_true", help="Déduplique sur post_id (utile si sources se recoupent)")

    # images
    ap.add_argument("--validate-images-http", action="store_true", help="Vérifie les images via HEAD/GET (plus lent)")
    ap.add_argument("--http-timeout", type=int, default=10, help="Timeout validation image HTTP")

    ap.add_argument("--verbose", action="store_true")
    args = ap.parse_args()

    logging.basicConfig(
        level=logging.DEBUG if args.verbose else logging.INFO,
        format="%(asctime)s | %(levelname)s | %(message)s",
    )

    os.makedirs(args.out_dir, exist_ok=True)

    # Mode 1 : un export global fusionné
    if not args.per_input_output:
        raws = iter_all_inputs(args.input)

        records, stats = transform_records(
            raws,
            validate_images_over_http=args.validate_images_http,
            http_timeout_s=args.http_timeout,
            dedupe=args.dedupe,
        )

        logger.info("Stats (global): %s", stats)

        out_jsonl = os.path.join(args.out_dir, "posts_processed.jsonl")
        out_csv = os.path.join(args.out_dir, "posts_processed.csv")

        write_jsonl(records, out_jsonl)
        write_csv(records, out_csv, CANONICAL_COLUMNS)

        logger.info("Export JSONL: %s", out_jsonl)
        logger.info("Export CSV : %s", out_csv)
        return 0

    # Mode 2 : un export par input
    global_stats = {
        "read": 0,
        "kept": 0,
        "deduped": 0,
        "dropped_missing_text_or_image": 0,
        "dropped_missing_url": 0,
        "image_http_checked": 0,
        "image_http_ok": 0,
    }

    for p in args.input:
        raws = read_jsonl(p)

        records, stats = transform_records(
            raws,
            validate_images_over_http=args.validate_images_http,
            http_timeout_s=args.http_timeout,
            dedupe=args.dedupe,
        )

        for k, v in stats.items():
            global_stats[k] = global_stats.get(k, 0) + v

        stem = safe_stem(p)
        out_jsonl = os.path.join(args.out_dir, f"{stem}_processed.jsonl")
        out_csv = os.path.join(args.out_dir, f"{stem}_processed.csv")

        write_jsonl(records, out_jsonl)
        write_csv(records, out_csv, CANONICAL_COLUMNS)

        logger.info("Stats (%s): %s", p, stats)
        logger.info("Export JSONL: %s", out_jsonl)
        logger.info("Export CSV : %s", out_csv)

    logger.info("Stats (total): %s", global_stats)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
