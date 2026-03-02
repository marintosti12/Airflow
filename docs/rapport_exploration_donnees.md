# Rapport d'exploration de donnees — CheckIt.AI

**Projet :** Pipeline d'acquisition multimodale (texte + image) pour la detection de desinformation
**Auteur :** Equipe Data — CheckIt.AI
**Date :** 02/03/2026
**Version :** 1.0

---

## Table des matieres

1. [Contexte et objectifs](#1-contexte-et-objectifs)
2. [Sources de donnees identifiees](#2-sources-de-donnees-identifiees)
3. [Analyse detaillee par source](#3-analyse-detaillee-par-source)
4. [Schema de donnees unifie](#4-schema-de-donnees-unifie)
5. [Analyse de qualite des donnees](#5-analyse-de-qualite-des-donnees)
6. [Pipeline de transformation](#6-pipeline-de-transformation)
7. [Volumetrie et contraintes](#7-volumetrie-et-contraintes)
8. [Synthese et recommandations](#8-synthese-et-recommandations)

---

## 1. Contexte et objectifs

CheckIt.AI developpe un moteur de detection automatique de fake news. Pour entrainer et alimenter ce moteur, un pipeline d'acquisition de donnees multimodales est necessaire. Ce pipeline doit :

- **Collecter** des publications (articles, posts) incluant du texte ET des images
- **Normaliser** les donnees issues de sources heterogenes dans un format unifie
- **Labelliser** les donnees avec des etiquettes de veracite (real / fake / mixed) quand disponibles
- **Automatiser** l'ensemble via Apache Airflow pour des executions recurrentes

### Perimetre de l'exploration

L'exploration porte sur **5 sources de donnees** couvrant :
- Des flux d'actualites generalistes (RSS, NewsData.io)
- Des sites de fact-checking (PolitiFact, Snopes)
- Un dataset academique de reference (FakeNewsNet)

---

## 2. Sources de donnees identifiees

| Source | Type | Acces | Langue | Labels | Multimodal |
|--------|------|-------|--------|--------|------------|
| RSS Feeds | Flux RSS | Libre | FR/EN | Non | Oui (og:image) |
| NewsData.io | API REST | Cle API (freemium) | Configurable | Non | Oui |
| PolitiFact | RSS + Scraping | Libre | EN | Oui (6 niveaux) | Oui |
| Snopes | RSS + Scraping | Libre | EN | Oui (3 niveaux) | Oui |
| FakeNewsNet | Dataset CSV | Telechargement | EN | Oui (fake/real) | Partiel |

### Justification du choix des sources

- **Diversite des types** : API, RSS, scraping, dataset statique — permet de demontrer la maitrise de plusieurs techniques d'extraction.
- **Complementarite** : les sources generalistes apportent du volume, les sources fact-check apportent des labels de veracite indispensables pour l'entrainement de modeles.
- **Couverture linguistique** : le francais (RSS, NewsData) et l'anglais (PolitiFact, Snopes, FakeNewsNet) sont couverts.

---

## 3. Analyse detaillee par source

### 3.1 RSS Feeds

**Flux configures :**

| Flux | Domaine | Langue | Type |
|------|---------|--------|------|
| Le Monde | lemonde.fr | FR | Generaliste |
| France 24 | france24.com | FR | International |
| FranceTVInfo | francetvinfo.fr | FR | Generaliste |
| BBC News | bbc.co.uk | EN | International |

**Champs extraits :**
- `title` : titre de l'article (depuis `<title>`)
- `text` : description/resume (depuis `<description>`)
- `published_at` : date de publication (convertie en timestamp Unix)
- `image_url` : image extraite depuis le flux ou via fallback `og:image` sur la page
- `url` : lien vers l'article complet
- `language` : detectee depuis les metadonnees du flux

**Observations :**
- Disponibilite des images variable selon les flux (~70-85% des articles)
- Le texte est souvent un resume, pas l'article complet
- Pas de label de veracite disponible
- Donnees fraiches et actualisees en continu

### 3.2 NewsData.io

**Configuration :**
- Endpoint : `https://newsdata.io/api/1/latest`
- Cle API requise (`NEWSDATA_API_KEY`)
- Parametres : query, langue, pays, categories, pagination

**Champs extraits :**
- Tous les champs standards (title, text, image_url, url, published_at, language)
- Metadonnees enrichies : `sentiment`, `ai_tag`, `creator`, `category`, `country`, `keywords`

**Observations :**
- API bien structuree avec contenu complet (`full_content=1`)
- Images disponibles dans ~80% des resultats
- Quota limite en plan gratuit (200 requetes/jour)
- Support natif de la pagination via `nextPage`
- Pas de label de veracite mais metadonnees riches (sentiment, tags IA)

### 3.3 PolitiFact

**Methode d'extraction :**
1. Lecture du flux RSS (`https://www.politifact.com/rss/factchecks/`)
2. Pour chaque article : recuperation de la page complete
3. Extraction des donnees structurees ClaimReview (JSON-LD)
4. Extraction Open Graph (og:title, og:image)

**Echelle de veracite originale et mapping :**

| Label original | Label normalise |
|---------------|----------------|
| True | real |
| Mostly True | real |
| Half True | mixed |
| Mostly False | fake |
| False | fake |
| Pants on Fire | fake |

**Observations :**
- Source de reference pour le fact-checking politique americain
- Labels structures au format ClaimReview (schema.org) — haute fiabilite
- Images disponibles via Open Graph
- Contenu en anglais uniquement
- ~20 articles par page RSS

### 3.4 Snopes

**Methode d'extraction :**
1. Lecture du flux RSS complet (`https://www.snopes.com/latest/feed-full/`)
2. Filtrage des articles de fact-check (presence de "Claim:" et "Rating:")
3. Extraction du claim et du rating depuis le HTML

**Echelle de veracite et mapping :**

| Label original | Label normalise |
|---------------|----------------|
| True | real |
| False | fake |
| Mixture / Mostly True / Mostly False | mixed |

**Observations :**
- Couvre un spectre large (politique, sante, science, rumeurs virales)
- Le flux RSS contient le HTML complet — parsing necessaire
- Images presentes via le flux RSS
- Seuls les articles contenant "Claim:" et "Rating:" sont retenus (filtrage strict)

### 3.5 FakeNewsNet

**Structure du dataset :**

| Fichier | Source | Label | Contenu |
|---------|--------|-------|---------|
| gossipcop_fake.csv | GossipCop | fake | People/divertissement |
| gossipcop_real.csv | GossipCop | real | People/divertissement |
| politifact_fake.csv | PolitiFact | fake | Politique |
| politifact_real.csv | PolitiFact | real | Politique |

**Champs disponibles :**
- `id` / `news_id` / `article_id` : identifiant (nommage variable selon le fichier)
- `url` / `news_url` / `link` : URL de l'article original
- `title` : titre de l'article
- `tweet_ids` : identifiants des tweets associes (stockes en metadata)

**Observations :**
- Dataset academique de reference (cite dans plus de 500 publications)
- Labels binaires (fake/real) fiables car valides manuellement
- **Limitation majeure** : pas d'image directement dans le CSV — necessite un fetch supplementaire
- Certaines URLs peuvent etre mortes (dataset date de 2018-2020)
- Mapping flexible des noms de colonnes (robustesse du loader)

---

## 4. Schema de donnees unifie

Toutes les sources convergent vers un modele `Post` unique :

```
Post
├── id            : str          # Identifiant unique (SHA1 du contenu)
├── source        : str          # Nom de la source (rss, newsdata, politifact, snopes, fakenewsnet)
├── url           : str          # URL de l'article original
├── source_domain : str          # Domaine extrait de l'URL
├── published_at  : str | null   # Timestamp Unix de publication
├── title         : str | null   # Titre de l'article
├── text          : str | null   # Corps de texte (resume ou article complet)
├── image_url     : str | null   # URL de l'image associee
├── image_path    : str | null   # Chemin local apres telechargement
├── language      : str | null   # Code langue (fr, en)
├── label         : str | null   # Label de veracite normalise (real/fake/mixed/unknown)
└── metadata      : dict         # Metadonnees specifiques a la source
```

### Couverture des champs par source

| Champ | RSS | NewsData | PolitiFact | Snopes | FakeNewsNet |
|-------|-----|----------|------------|--------|-------------|
| id | SHA1 | SHA1 | SHA1 | SHA1 | SHA1 |
| source | "rss" | "newsdata" | "politifact" | "snopes" | "fakenewsnet" |
| url | Oui | Oui | Oui | Oui | Oui (variable) |
| source_domain | Oui | Oui | Oui | Oui | Oui |
| published_at | Oui | Oui | Oui | Oui | Non |
| title | Oui | Oui | Oui | Oui | Oui |
| text | Resume | Complet | Complet | Claim | Titre seul |
| image_url | ~75% | ~80% | Oui (og) | Oui (RSS) | Non direct |
| language | Oui | Oui | "en" | "en" | Non |
| label | Non | Non | Oui | Oui | Oui |
| metadata | Minimal | Riche | ClaimReview | Minimal | tweet_ids |

---

## 5. Analyse de qualite des donnees

### 5.1 Completude attendue

| Metrique | Seuil acceptable | Seuil critique | Estimation |
|----------|-----------------|---------------|------------|
| Texte present | > 95% | < 80% | ~95% |
| Image presente | > 70% | < 50% | ~70-80% |
| Multimodal (T+I) | > 60% | < 40% | ~65-75% |
| Label disponible | > 30% | < 10% | ~40-50% |
| URL valide | > 99% | < 95% | ~99% |
| Doublons | < 1% | > 5% | < 1% |

### 5.2 Problemes de qualite identifies

**Heterogeneite du texte :**
- RSS : resumes courts (1-3 phrases)
- NewsData : articles complets si `full_content=1`
- PolitiFact : articles de fact-check detailles
- Snopes : claims extraits (phrases courtes)
- FakeNewsNet : souvent le titre uniquement

**Disparite des images :**
- Certains articles n'ont pas d'image dans le flux RSS (fallback og:image)
- FakeNewsNet ne fournit pas d'images directement
- Les images peuvent etre des logos/icones plutot que du contenu editorial

**Labels partiels :**
- Seules 3 sources sur 5 fournissent des labels (PolitiFact, Snopes, FakeNewsNet)
- Le schema de labellisation differe selon les sources (normalisation necessaire)
- Desequilibre potentiel entre classes (plus de "fake" detecte que de "real")

### 5.3 Strategies d'attenuation

| Probleme | Strategie |
|----------|-----------|
| Texte manquant | Filtrage strict : `has_text_and_image()` |
| Image manquante | Fallback og:image, filtrage multimodal |
| Labels heterogenes | Normalisation via `normalize_label()` |
| Doublons inter-sources | Deduplication par SHA1 sur le contenu |
| URLs mortes | Validation `valid_url()` + retry HTTP |
| Entites HTML residuelles | Nettoyage via `clean_text()` |

---

## 6. Pipeline de transformation

### 6.1 Flux de donnees

```
Sources brutes (JSONL/CSV par source)
        |
        v
   Chargement unifie (lecture multi-format)
        |
        v
   Nettoyage texte (HTML unescape, whitespace)
        |
        v
   Normalisation URL (ajout scheme http/https)
        |
        v
   Normalisation labels (mapping real/fake/mixed)
        |
        v
   Validation (text + image obligatoires)
        |
        v
   Deduplication (SHA1 ID)
        |
        v
   Export final_dataset.csv
        |
        v
   Chargement SQLite (ON CONFLICT DO UPDATE)
```

### 6.2 Regles de nettoyage

**Texte (`clean_text`)** :
- Decodage des entites HTML (`&amp;` → `&`, etc.)
- Normalisation des espaces multiples
- Suppression des espaces en debut/fin

**Labels (`normalize_label`)** :

| Entree | Sortie |
|--------|--------|
| true, mostly true, mostly-true | real |
| false, mostly false, mostly-false, pants on fire, pants-fire | fake |
| mixed, half true, half-true | mixed |
| real | real |
| fake | fake |
| Autre / Absent | Conserve tel quel ou `null` |

### 6.3 Regles de validation

- `has_text_and_image(text, image_url)` : les deux champs doivent etre presents et non vides
- `valid_url(url)` : l'URL doit avoir un scheme (http/https) et un netloc

---

## 7. Volumetrie et contraintes

### 7.1 Volumes estimes par execution

| Source | Articles estimes | Avec image | Avec label |
|--------|-----------------|------------|------------|
| RSS (4 flux) | 40-80 | 30-60 | 0 |
| NewsData.io | 50 | 40-50 | 0 |
| PolitiFact | 20-50 | 15-40 | 20-50 |
| Snopes | 15-30 | 10-25 | 15-30 |
| FakeNewsNet | 2000+ (statique) | Variable | 2000+ |
| **Total par run** | **~2100-2200** | **~1500-1800** | **~2000-2100** |

### 7.2 Contraintes techniques

| Contrainte | Valeur | Criticite |
|-----------|--------|-----------|
| Quota API NewsData (gratuit) | 200 req/jour | Moyenne |
| Temps extraction total | < 10 min | Acceptable : < 10 min, critique : > 30 min |
| Temps transformation | < 2 min | Acceptable : < 2 min, critique : > 5 min |
| Stockage dataset | < 100 Mo | Critique : > 500 Mo |
| Stockage images | < 1 Go | Critique : > 5 Go |
| RAM conteneur | < 512 Mo | Critique : > 2 Go |

### 7.3 Contraintes legales et ethiques

- **RSS** : utilisation conforme aux CGU des editeurs (lecture seule, pas de republication)
- **NewsData.io** : respect des conditions d'utilisation de l'API et des quotas
- **PolitiFact / Snopes** : scraping a des fins de recherche, respect du `robots.txt`
- **FakeNewsNet** : dataset academique sous licence de recherche
- **RGPD** : pas de donnees personnelles collectees (articles publics uniquement)

---

## 8. Synthese et recommandations

### 8.1 Points forts du pipeline

1. **Diversite des sources** : 5 sources couvrant differents types (API, RSS, scraping, dataset) et langues (FR/EN)
2. **Donnees labellisees** : 3 sources fournissent des labels de veracite, essentiels pour l'entrainement
3. **Robustesse** : retry HTTP, extraction independante par source, deduplication SHA1
4. **Monitoring** : dashboard Streamlit avec KPIs, seuils d'alerte et metriques de qualite

### 8.2 Limites identifiees

1. **Texte incomplet** : les flux RSS ne fournissent que des resumes, pas les articles complets
2. **Images FakeNewsNet** : le dataset CSV ne contient pas d'URL d'images directement
3. **Biais linguistique** : les sources labelisees sont exclusivement en anglais
4. **Volumetrie statique** : FakeNewsNet represente le gros du volume mais n'est pas actualise

### 8.3 Recommandations

| Priorite | Recommandation |
|----------|---------------|
| Haute | Ajouter un extracteur de contenu complet (full-text) pour les articles RSS |
| Haute | Valider la qualite des images telechargees (taille minimale, format) |
| Moyenne | Integrer une source labelisee en francais (ex. DecodEx, AFP Factuel) |
| Moyenne | Ajouter un mecanisme de detection de doublons semantiques (au-dela du SHA1) |
| Basse | Enrichir FakeNewsNet avec un fetch d'images depuis les URLs originales |
| Basse | Mettre en place un historique de runs pour suivre l'evolution du dataset |

---

*Document genere dans le cadre du projet CheckIt.AI — Pipeline d'acquisition multimodale.*
