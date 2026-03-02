from __future__ import annotations

import glob
import os
from datetime import datetime, timezone

import pandas as pd
import streamlit as st

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------
st.set_page_config(
    page_title="CheckIt.AI - KPI Pipeline ETL",
    page_icon=":bar_chart:",
    layout="wide",
)

DATA_DIR = os.environ.get("CHECKITAI_DATA_DIR", "data")
FINAL_CSV = os.path.join(DATA_DIR, "final_dataset.csv")
SQLITE_DB = os.path.join(DATA_DIR, "checkitai.db")

SOURCES_EXPECTED = ["rss", "newsdataio", "politifact", "snopes", "fakenewsnet"]


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------
@st.cache_data(ttl=60)
def load_final_dataset() -> pd.DataFrame | None:
    if not os.path.exists(FINAL_CSV):
        return None
    df = pd.read_csv(FINAL_CSV, dtype=str)
    return df


def count_jsonl(path: str) -> int:
    if not os.path.exists(path):
        return 0
    with open(path, encoding="utf-8") as f:
        return sum(1 for _ in f)


def file_mtime(path: str) -> datetime | None:
    if not os.path.exists(path):
        return None
    return datetime.fromtimestamp(os.path.getmtime(path), tz=timezone.utc)


def source_stats() -> list[dict]:
    rows = []
    for src in SOURCES_EXPECTED:
        src_dir = os.path.join(DATA_DIR, src)
        jsonl_path = os.path.join(src_dir, "posts.jsonl")
        csv_path = os.path.join(src_dir, "posts.csv")

        raw_count = 0
        if os.path.exists(jsonl_path):
            raw_count = count_jsonl(jsonl_path)
        elif os.path.exists(csv_path):
            try:
                raw_count = max(0, sum(1 for _ in open(csv_path, encoding="utf-8")) - 1)
            except Exception:
                pass

        img_dir = os.path.join(src_dir, "images")
        img_count = len(glob.glob(os.path.join(img_dir, "*"))) if os.path.isdir(img_dir) else 0

        mtime = file_mtime(jsonl_path) or file_mtime(csv_path)

        rows.append({
            "source": src,
            "raw_posts": raw_count,
            "images_dl": img_count,
            "last_run": mtime.strftime("%Y-%m-%d %H:%M UTC") if mtime else "-",
        })
    return rows


# ---------------------------------------------------------------------------
# Layout
# ---------------------------------------------------------------------------
st.title(":bar_chart: CheckIt.AI - Dashboard KPI du pipeline ETL")
st.markdown("Suivi de la qualite, completude et performance du pipeline d'acquisition multimodale.")

# ---------------------------------------------------------------------------
# Section 1 - Etat de l'extraction par source
# ---------------------------------------------------------------------------
st.header("1. Etat de l'extraction par source")

src_data = source_stats()
df_src = pd.DataFrame(src_data)

col_table, col_chart = st.columns([2, 3])

with col_table:
    st.dataframe(
        df_src.rename(columns={
            "source": "Source",
            "raw_posts": "Posts extraits",
            "images_dl": "Images DL",
            "last_run": "Derniere execution",
        }),
        width="stretch",
        hide_index=True,
    )

with col_chart:
    if df_src["raw_posts"].sum() > 0:
        st.bar_chart(df_src.set_index("source")["raw_posts"], horizontal=True)
    else:
        st.info("Aucune donnee extraite pour le moment.")

# ---------------------------------------------------------------------------
# Section 2 - KPI globaux du dataset final
# ---------------------------------------------------------------------------
st.header("2. KPI globaux - Dataset final")

df = load_final_dataset()

if df is None or df.empty:
    st.warning(
        f"Le fichier `{FINAL_CSV}` n'existe pas encore. "
        "Lancez le pipeline ETL complet (extraction + transformation) pour generer le dataset."
    )
    st.stop()

total = len(df)

# Completeness metrics
has_text = df["text"].notna() & (df["text"].str.strip() != "")
has_image = df["image_url"].notna() & (df["image_url"].str.strip() != "")
has_label = df["label"].notna() & (df["label"].str.strip() != "")
has_title = df["title"].notna() & (df["title"].str.strip() != "")
has_url = df["url"].notna() & (df["url"].str.strip() != "")
multimodal = has_text & has_image

pct_text = has_text.sum() / total
pct_image = has_image.sum() / total
pct_label = has_label.sum() / total
pct_multimodal = multimodal.sum() / total

# KPI cards
k1, k2, k3, k4, k5 = st.columns(5)
k1.metric("Total articles", f"{total:,}")
k2.metric("Avec texte", f"{pct_text:.1%}")
k3.metric("Avec image", f"{pct_image:.1%}")
k4.metric("Multimodal (T+I)", f"{pct_multimodal:.1%}")
k5.metric("Avec label", f"{pct_label:.1%}")

# ---------------------------------------------------------------------------
# Section 3 - Qualite des donnees
# ---------------------------------------------------------------------------
st.header("3. Qualite des donnees")

col_quality, col_completeness = st.columns(2)

with col_quality:
    st.subheader("Completude par champ")

    fields_pct = {
        "title": has_title.sum() / total,
        "text": pct_text,
        "image_url": pct_image,
        "label": pct_label,
        "url": has_url.sum() / total,
        "source_domain": (df["source_domain"].notna() & (df["source_domain"].str.strip() != "")).sum() / total,
        "language": (df["language"].notna() & (df["language"].str.strip() != "")).sum() / total,
        "published_at": (df["published_at"].notna() & (df["published_at"].str.strip() != "")).sum() / total,
    }

    df_fields = pd.DataFrame({
        "Champ": list(fields_pct.keys()),
        "Completude (%)": [v * 100 for v in fields_pct.values()],
    })

    st.dataframe(
        df_fields.style.format({"Completude (%)": "{:.1f}%"}).background_gradient(
            subset=["Completude (%)"], cmap="RdYlGn", vmin=0, vmax=100
        ),
        width="stretch",
        hide_index=True,
    )

with col_completeness:
    st.subheader("Repartition par type de contenu")

    n_multimodal = multimodal.sum()
    n_text_only = (has_text & ~has_image).sum()
    n_broken = (~has_text).sum()

    st.metric("Multimodal (texte + image)", f"{n_multimodal:,} ({n_multimodal/total:.1%})")
    st.metric("Texte seul (sans image)", f"{n_text_only:,} ({n_text_only/total:.1%})")
    st.metric("Invalides (sans texte)", f"{n_broken:,}", delta=f"{n_broken}", delta_color="inverse")

    df_breakdown = pd.DataFrame({
        "Type": ["Multimodal", "Texte seul", "Invalides"],
        "Nombre": [n_multimodal, n_text_only, n_broken],
    })
    st.bar_chart(df_breakdown.set_index("Type"))

# ---------------------------------------------------------------------------
# Section 4 - Repartition par source
# ---------------------------------------------------------------------------
st.header("4. Repartition par source")

col_src_chart, col_src_lang = st.columns(2)

with col_src_chart:
    st.subheader("Volume par source")
    src_counts = df["source"].value_counts()
    st.bar_chart(src_counts)

with col_src_lang:
    st.subheader("Repartition par langue")
    if "language" in df.columns:
        lang_counts = df["language"].fillna("inconnu").value_counts()
        st.bar_chart(lang_counts)

# ---------------------------------------------------------------------------
# Section 5 - Repartition des labels
# ---------------------------------------------------------------------------
st.header("5. Repartition des labels (Fake / Real)")

labeled_df = df[has_label]

if labeled_df.empty:
    st.info("Aucun article avec label dans le dataset.")
else:
    col_label_chart, col_label_stats = st.columns(2)

    with col_label_chart:
        label_counts = labeled_df["label"].value_counts()
        st.bar_chart(label_counts)

    with col_label_stats:
        st.subheader("Statistiques des labels")
        st.dataframe(
            label_counts.reset_index().rename(columns={"index": "Label", "label": "Label", "count": "Nombre"}),
            width="stretch",
            hide_index=True,
        )

        # Balance ratio
        if len(label_counts) >= 2:
            majority = label_counts.iloc[0]
            minority = label_counts.iloc[-1]
            ratio = minority / majority if majority > 0 else 0
            st.metric("Ratio minorite / majorite", f"{ratio:.2f}")
            if ratio < 0.3:
                st.warning("Dataset desequilibre : la classe minoritaire represente moins de 30% de la majoritaire.")

# ---------------------------------------------------------------------------
# Section 6 - Metriques de performance pipeline
# ---------------------------------------------------------------------------
st.header("6. Performance du pipeline")

col_perf1, col_perf2, col_perf3 = st.columns(3)

# File sizes
final_size = os.path.getsize(FINAL_CSV) if os.path.exists(FINAL_CSV) else 0
total_images = sum(
    len(glob.glob(os.path.join(DATA_DIR, s, "images", "*")))
    for s in SOURCES_EXPECTED
    if os.path.isdir(os.path.join(DATA_DIR, s, "images"))
)
total_img_size = sum(
    os.path.getsize(f)
    for s in SOURCES_EXPECTED
    for f in glob.glob(os.path.join(DATA_DIR, s, "images", "*"))
    if os.path.isfile(f)
)

with col_perf1:
    st.metric("Taille dataset final", f"{final_size / 1024:.1f} Ko")

with col_perf2:
    st.metric("Images telechargees", f"{total_images:,}")

with col_perf3:
    st.metric("Stockage images", f"{total_img_size / (1024*1024):.1f} Mo")

# Sources freshness
st.subheader("Fraicheur des sources")
df_freshness = pd.DataFrame(src_data)[["source", "last_run"]]
st.dataframe(
    df_freshness.rename(columns={"source": "Source", "last_run": "Derniere execution"}),
    width="stretch",
    hide_index=True,
)

# ---------------------------------------------------------------------------
# Section 7 - Exploration des donnees
# ---------------------------------------------------------------------------
st.header("7. Exploration des donnees")

with st.expander("Afficher un echantillon du dataset final"):
    n_sample = st.slider("Nombre de lignes", 5, 50, 10)
    st.dataframe(df.head(n_sample), width="stretch", hide_index=True)

with st.expander("Filtrer par source"):
    selected_source = st.selectbox("Source", ["Toutes"] + sorted(df["source"].unique().tolist()))
    if selected_source != "Toutes":
        st.dataframe(df[df["source"] == selected_source].head(20), width="stretch", hide_index=True)

# ---------------------------------------------------------------------------
# Footer
# ---------------------------------------------------------------------------
st.divider()
st.caption("CheckIt.AI - Pipeline ETL multimodal - Tableau de bord KPI")
