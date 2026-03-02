#!/usr/bin/env bash
set -e

echo "Lancement de toutes les extractions CheckIt.AI"
poetry install

LIMIT=50

echo "[1/5] RSS feeds (Le Monde, France24, FranceTV Info, BBC)"
poetry run extract-rss \
  --rss "https://www.lemonde.fr/rss/une.xml" \
  --rss "https://www.france24.com/fr/rss" \
  --rss "https://www.francetvinfo.fr/titres.rss" \
  --rss "https://feeds.bbci.co.uk/news/rss.xml" \
  --limit "$LIMIT" \
  --og-fallback \
  --download-images \
  --out-dir "data/rss"

echo "[2/5] NewsData.io API"
poetry run extract-newsdata --limit "$LIMIT" --download-images --out-dir "data/newsdataio"

echo "[3/5] PolitiFact (fact-checks with labels)"
poetry run extract-politifact --limit "$LIMIT" --download-images --out-dir "data/politifact"

echo "[4/5] Snopes (fact-checks with labels)"
poetry run extract-snopes --limit "$LIMIT" --download-images --out-dir "data/snopes"

echo "[5/5] FakeNewsNet (academic dataset)"
poetry run extract-fakenewsnet --dataset-dir "dataset" --out-dir "data/fakenewsnet"

echo "Toutes les extractions sont terminees"
