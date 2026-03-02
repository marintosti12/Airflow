from __future__ import annotations

import os
import subprocess
import logging
import sqlite3
import csv
import sys
from datetime import datetime

from airflow import DAG
from airflow.exceptions import AirflowFailException
from airflow.providers.standard.operators.python import PythonOperator

log = logging.getLogger("airflow.task")

# Dans docker-compose, on monte:
#   ../src  -> /opt/airflow/src
#   ../data -> /opt/airflow/data
SRC_DIR = "/opt/airflow/src"
DATA_DIR = "/opt/airflow/data"

FINAL_CSV = os.path.join(DATA_DIR, "final_dataset.csv")
SQLITE_DB = os.path.join(DATA_DIR, "checkitai.db")


def _run(cmd: list[str], cwd: str | None = None) -> None:
    """Run a command and fail task if non-zero."""
    env = os.environ.copy()
    env["PYTHONPATH"] = SRC_DIR + (":" + env["PYTHONPATH"] if env.get("PYTHONPATH") else "")

    log.info("Running: %s (cwd=%s)", " ".join(cmd), cwd or "None")
    p = subprocess.run(cmd, cwd=cwd, env=env, capture_output=True, text=True)

    if p.stdout:
        log.info("stdout:\n%s", p.stdout)
    if p.returncode != 0:
        if p.stderr:
            log.error("stderr:\n%s", p.stderr)
        raise AirflowFailException(f"Command failed ({p.returncode}): {' '.join(cmd)}")


def extract_all() -> None:
    """
    Lance tous les extractors disponibles.
    Sources: RSS, NewsData.io API, PolitiFact RSS, Snopes RSS, FakeNewsNet dataset.
    """
    # Pre-create all output directories (volume may be mounted read-only at root)
    for sub in ["rss", "newsdataio", "politifact", "snopes", "fakenewsnet"]:
        os.makedirs(os.path.join(DATA_DIR, sub, "images"), exist_ok=True)

    rss_urls = [
        "https://www.lemonde.fr/rss/une.xml",
        "https://www.france24.com/fr/rss",
        "https://www.francetvinfo.fr/titres.rss",
        "https://feeds.bbci.co.uk/news/rss.xml",
    ]

    # 1) RSS feeds (text + image from multiple news sources)
    cmd = ["python", "-m", "checkitai_acquisition.sources.rss"]
    for u in rss_urls:
        cmd += ["--rss", u]
    cmd += [
        "--limit", "50",
        "--og-fallback",
        "--out-dir", os.path.join(DATA_DIR, "rss"),
        "--download-images",
    ]
    _run(cmd)

    # 2) NewsData.io API
    _run([
        "python", "-m", "checkitai_acquisition.sources.newsdata",
        "--q", "france",
        "--language", "fr",
        "--limit", "50",
        "--out-dir", os.path.join(DATA_DIR, "newsdataio"),
        "--download-images",
    ])

    # 3) PolitiFact (RSS + fact-check pages with labels)
    _run([
        "python", "-m", "checkitai_acquisition.sources.politifact",
        "--limit", "50",
        "--out-dir", os.path.join(DATA_DIR, "politifact"),
        "--download-images",
    ])

    # 4) Snopes (RSS fact-checks with labels)
    _run([
        "python", "-m", "checkitai_acquisition.sources.snopes",
        "--limit", "50",
        "--out-dir", os.path.join(DATA_DIR, "snopes"),
        "--download-images",
    ])

    # 5) FakeNewsNet (academic dataset CSV)
    dataset_dir = os.path.join(DATA_DIR, "dataset")
    if os.path.exists(dataset_dir):
        _run([
            "python", "-m", "checkitai_acquisition.sources.fakenewsnet",
            "--dataset-dir", dataset_dir,
            "--out-dir", os.path.join(DATA_DIR, "fakenewsnet"),
        ])
    else:
        log.warning("FakeNewsNet skipped: dataset_dir not found at %s", dataset_dir)

    # Post-extraction: log article counts per source
    for src in ["rss", "newsdataio", "politifact", "snopes", "fakenewsnet"]:
        jsonl = os.path.join(DATA_DIR, src, "posts.jsonl")
        csv_f = os.path.join(DATA_DIR, src, "posts.csv")
        count = 0
        for f in [jsonl, csv_f]:
            if os.path.exists(f):
                with open(f, encoding="utf-8") as fh:
                    count = max(0, sum(1 for _ in fh) - (1 if f.endswith(".csv") else 0))
                break
        if count == 0:
            log.warning("ALERTE: source %s a retourne 0 articles", src)
        else:
            log.info("Source %s: %s articles extraits", src, count)


def transform() -> None:
    """
    Lance le pipeline de transformation -> produit final_dataset.csv
    """
    _run([
        "python", "-m", "checkitai_acquisition.transform.transform_pipeline",
        "--input-dir", DATA_DIR,
        "--out", FINAL_CSV,
    ])

    if not os.path.exists(FINAL_CSV):
        raise AirflowFailException(f"Missing output CSV: {FINAL_CSV}")


def load_to_sqlite() -> None:
    """
    Charge final_dataset.csv dans SQLite (data/checkitai.db).
    """
    csv.field_size_limit(sys.maxsize)

    if not os.path.exists(FINAL_CSV):
        raise AirflowFailException(f"Missing input CSV: {FINAL_CSV}")

    os.makedirs(DATA_DIR, exist_ok=True)

    conn = sqlite3.connect(SQLITE_DB)
    cur = conn.cursor()

    cur.execute("""
    CREATE TABLE IF NOT EXISTS posts (
        id TEXT PRIMARY KEY,
        source TEXT,
        dataset TEXT,
        label TEXT,
        url TEXT,
        source_domain TEXT,
        title TEXT,
        text TEXT,
        image_url TEXT,
        image_path TEXT,
        published_at TEXT,
        language TEXT
    )
    """)

    insert_sql = """
    INSERT INTO posts (id, source, dataset, label, url, source_domain, title, text, image_url, image_path, published_at, language)
    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
    ON CONFLICT(id) DO UPDATE SET
        source=excluded.source,
        dataset=excluded.dataset,
        label=excluded.label,
        url=excluded.url,
        source_domain=excluded.source_domain,
        title=excluded.title,
        text=excluded.text,
        image_url=excluded.image_url,
        image_path=excluded.image_path,
        published_at=excluded.published_at,
        language=excluded.language
    """

    n = 0
    with open(FINAL_CSV, "r", encoding="utf-8", newline="") as f:
        reader = csv.DictReader(f)
        for r in reader:
            pid = (r.get("id") or "").strip()
            if not pid:
                continue

            cur.execute(insert_sql, (
                pid,
                (r.get("source") or "").strip() or None,
                (r.get("dataset") or "").strip() or None,
                (r.get("label") or "").strip() or None,
                (r.get("url") or "").strip() or None,
                (r.get("source_domain") or "").strip() or None,
                (r.get("title") or "").strip() or None,
                (r.get("text") or "").strip() or None,
                (r.get("image_url") or "").strip() or None,
                (r.get("image_path") or "").strip() or None,
                (r.get("published_at") or "").strip() or None,
                (r.get("language") or "").strip() or None,
            ))
            n += 1

    conn.commit()
    conn.close()
    log.info("Loaded %s rows into SQLite: %s (table=posts)", n, SQLITE_DB)


default_args = {"owner": "checkitai", "retries": 1}

with DAG(
    dag_id="checkitai_multimodal_etl",
    default_args=default_args,
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    tags=["checkitai", "etl", "multimodal"],
) as dag:

    t_extract = PythonOperator(
        task_id="extract_all_sources",
        python_callable=extract_all,
    )

    t_transform = PythonOperator(
        task_id="transform_normalize",
        python_callable=transform,
    )

    t_load = PythonOperator(
        task_id="load_sqlite",
        python_callable=load_to_sqlite,
    )

    t_extract >> t_transform >> t_load
