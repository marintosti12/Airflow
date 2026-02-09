from __future__ import annotations

import json
import os
import sqlite3
import subprocess
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any, Dict, Iterable, List

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.utils.task_group import TaskGroup


# ============================================================
# PATHS (dans le conteneur docker airflow)
# ============================================================
# Dans docker-compose officiel, /opt/airflow/dags est monté.
DAGS_DIR = Path(__file__).resolve().parent

# Ton repo est typiquement monté ainsi:
# - dags: /opt/airflow/dags
# - src : /opt/airflow/src
# - data: tu as un dossier "data" dans dags (vu dans tes logs)
SRC_DIR = Path("/opt/airflow/src")
DATA_DIR = DAGS_DIR / "data"
PROCESSED_DIR = DATA_DIR / "processed"

REDDIT_DIR = DATA_DIR / "reddit"
RSS_DIR = DATA_DIR / "rss"
NEWSAPI_DIR = DATA_DIR / "newsapi"

REDDIT_JSONL = REDDIT_DIR / "posts.jsonl"
RSS_JSONL = RSS_DIR / "posts.jsonl"
NEWSAPI_JSONL = NEWSAPI_DIR / "posts.jsonl"

REDDIT_OUT_DIR = PROCESSED_DIR / "reddit"
RSS_OUT_DIR = PROCESSED_DIR / "rss"
NEWSAPI_OUT_DIR = PROCESSED_DIR / "newsapi"

WAREHOUSE_DIR = DATA_DIR / "warehouse"
WAREHOUSE_DB = WAREHOUSE_DIR / "warehouse.sqlite3"

# Modules python (dans ton package)
EXTRACTOR_REDDIT_MODULE = "checkitai_acquisition.sources.reddit"
EXTRACTOR_RSS_MODULE = "checkitai_acquisition.sources.rss"
EXTRACTOR_NEWSAPI_MODULE = "checkitai_acquisition.sources.newsapi"
TRANSFORM_MODULE = "checkitai_acquisition.transform.pipeline"


# ============================================================
# HELPERS
# ============================================================
def ensure_dirs() -> None:
    for p in [
        REDDIT_DIR, RSS_DIR, NEWSAPI_DIR,
        REDDIT_OUT_DIR, RSS_OUT_DIR, NEWSAPI_OUT_DIR,
        WAREHOUSE_DIR,
    ]:
        p.mkdir(parents=True, exist_ok=True)


def run_cmd(cmd: List[str]) -> None:
    """
    Lance un module python dans le conteneur airflow.
    Important: on force PYTHONPATH=/opt/airflow/src pour importer checkitai_acquisition.
    """
    env = dict(os.environ)
    env["PYTHONPATH"] = str(SRC_DIR) + (os.pathsep + env["PYTHONPATH"] if env.get("PYTHONPATH") else "")

    # logs visibles dans Airflow UI
    print("▶ CMD:", " ".join(cmd))
    print("▶ PYTHONPATH:", env["PYTHONPATH"])

    res = subprocess.run(
        cmd,
        cwd=str(DAGS_DIR),  # pas super important, mais stable
        capture_output=True,
        text=True,
        env=env,
    )
    if res.stdout:
        print(res.stdout)
    if res.stderr:
        print(res.stderr)

    if res.returncode != 0:
        raise RuntimeError(f"Command failed ({res.returncode}): {' '.join(cmd)}")


def iter_jsonl(path: Path) -> Iterable[Dict[str, Any]]:
    with path.open("r", encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if not line:
                continue
            yield json.loads(line)


# ============================================================
# TASKS: EXTRACT
# ============================================================
def extract_rss() -> str:
    ensure_dirs()
    cmd = [
        "python", "-m", EXTRACTOR_RSS_MODULE,
        "--rss", "https://www.lemonde.fr/rss/une.xml",
        "--rss", "https://www.francetvinfo.fr/titres.rss",
        "--limit", "20",
        "--og-fallback",
        "--out-dir", str(RSS_DIR),
        "--download-images",
    ]
    run_cmd(cmd)

    if not RSS_JSONL.exists():
        raise FileNotFoundError(f"Extractor RSS n'a pas produit: {RSS_JSONL}")
    return str(RSS_JSONL)


def extract_newsapi() -> str:
    ensure_dirs()
    # NEWSAPI_KEY doit exister dans l'env du conteneur
    cmd = [
        "python", "-m", EXTRACTOR_NEWSAPI_MODULE,
        "--query", "désinformation",
        "--language", "fr",
        "--limit", "20",
        "--out-dir", str(NEWSAPI_DIR),
        "--download-images",
    ]
    run_cmd(cmd)

    if not NEWSAPI_JSONL.exists():
        raise FileNotFoundError(f"Extractor NewsAPI n'a pas produit: {NEWSAPI_JSONL}")
    return str(NEWSAPI_JSONL)


def extract_reddit() -> str:
    ensure_dirs()
    # Reddit dépend de tes secrets (client_id/secret/user_agent)
    cmd = [
        "python", "-m", EXTRACTOR_REDDIT_MODULE,
        "--subreddit", "france",
        "--limit", "20",
        "--out-dir", str(REDDIT_DIR),
        "--download-images",
    ]
    run_cmd(cmd)

    if not REDDIT_JSONL.exists():
        raise FileNotFoundError(f"Extractor Reddit n'a pas produit: {REDDIT_JSONL}")
    return str(REDDIT_JSONL)


# ============================================================
# TASKS: TRANSFORM
# ============================================================
def transform_rss() -> str:
    ensure_dirs()
    cmd = ["python", "-m", TRANSFORM_MODULE, "--input", str(RSS_JSONL), "--out-dir", str(RSS_OUT_DIR)]
    run_cmd(cmd)
    out_jsonl = RSS_OUT_DIR / "posts_processed.jsonl"
    if not out_jsonl.exists():
        raise FileNotFoundError(f"Transform RSS n'a pas produit: {out_jsonl}")
    return str(out_jsonl)


def transform_newsapi() -> str:
    ensure_dirs()
    cmd = ["python", "-m", TRANSFORM_MODULE, "--input", str(NEWSAPI_JSONL), "--out-dir", str(NEWSAPI_OUT_DIR)]
    run_cmd(cmd)
    out_jsonl = NEWSAPI_OUT_DIR / "posts_processed.jsonl"
    if not out_jsonl.exists():
        raise FileNotFoundError(f"Transform NewsAPI n'a pas produit: {out_jsonl}")
    return str(out_jsonl)


def transform_reddit() -> str:
    ensure_dirs()
    cmd = ["python", "-m", TRANSFORM_MODULE, "--input", str(REDDIT_JSONL), "--out-dir", str(REDDIT_OUT_DIR)]
    run_cmd(cmd)
    out_jsonl = REDDIT_OUT_DIR / "posts_processed.jsonl"
    if not out_jsonl.exists():
        raise FileNotFoundError(f"Transform Reddit n'a pas produit: {out_jsonl}")
    return str(out_jsonl)


# ============================================================
# TASK: LOAD (SQLite)
# ============================================================
def load_sqlite() -> int:
    ensure_dirs()

    files = [
        RSS_OUT_DIR / "posts_processed.jsonl",
        NEWSAPI_OUT_DIR / "posts_processed.jsonl",
        REDDIT_OUT_DIR / "posts_processed.jsonl",
    ]
    for p in files:
        if not p.exists():
            raise FileNotFoundError(f"Fichier processed introuvable: {p}")

    con = sqlite3.connect(str(WAREHOUSE_DB))
    cur = con.cursor()
    cur.execute("""
    CREATE TABLE IF NOT EXISTS multimodal_posts (
        post_id TEXT PRIMARY KEY,
        source TEXT,
        url TEXT,
        source_domain TEXT,
        published_at TEXT,
        title TEXT,
        text TEXT,
        image_url TEXT,
        language TEXT,
        label TEXT,
        text_length INTEGER,
        has_image INTEGER,
        image_url_valid INTEGER,
        image_head_ok INTEGER,
        image_content_type TEXT,
        is_opinion_marker INTEGER
    );
    """)

    inserted = 0
    for path in files:
        for rec in iter_jsonl(path):
            post_id = rec.get("post_id")
            if not post_id:
                continue
            cur.execute("""
            INSERT OR REPLACE INTO multimodal_posts (
                post_id, source, url, source_domain, published_at, title, text, image_url,
                language, label, text_length, has_image, image_url_valid, image_head_ok,
                image_content_type, is_opinion_marker
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """, (
                post_id,
                rec.get("source"),
                rec.get("url"),
                rec.get("source_domain"),
                rec.get("published_at"),
                rec.get("title"),
                rec.get("text"),
                rec.get("image_url"),
                rec.get("language"),
                rec.get("label"),
                rec.get("text_length"),
                1 if rec.get("has_image") else 0,
                1 if rec.get("image_url_valid") else 0,
                None if rec.get("image_head_ok") is None else (1 if rec.get("image_head_ok") else 0),
                rec.get("image_content_type"),
                1 if rec.get("is_opinion_marker") else 0,
            ))
            inserted += 1

    con.commit()
    con.close()
    print(f"✅ Loaded {inserted} rows into {WAREHOUSE_DB}")
    return inserted


# ============================================================
# DAG
# ============================================================
default_args = {
    "owner": "marin",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=1),
}

with DAG(
    dag_id="checkitai_multimodal_etl",
    default_args=default_args,
    description="ETL multimodal: extract (reddit/rss/newsapi) -> transform -> load (SQLite)",
    start_date=datetime(2026, 2, 1),
    schedule=None,
    catchup=False,
    tags=["etl", "multimodal", "checkitai"],
) as dag:

    with TaskGroup(group_id="extract") as extract_group:
        t_extract_rss = PythonOperator(task_id="rss", python_callable=extract_rss)
        t_extract_newsapi = PythonOperator(task_id="newsapi", python_callable=extract_newsapi)
        t_extract_reddit = PythonOperator(task_id="reddit", python_callable=extract_reddit)

    with TaskGroup(group_id="transform") as transform_group:
        t_transform_rss = PythonOperator(task_id="rss", python_callable=transform_rss)
        t_transform_newsapi = PythonOperator(task_id="newsapi", python_callable=transform_newsapi)
        t_transform_reddit = PythonOperator(task_id="reddit", python_callable=transform_reddit)

    t_load = PythonOperator(task_id="load_sqlite", python_callable=load_sqlite)

    extract_group >> transform_group >> t_load
