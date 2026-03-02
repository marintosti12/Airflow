# Schema de donnees finalise — CheckIt.AI

**Projet :** Pipeline d'acquisition multimodale
**Date :** 02/03/2026
**Version :** 1.0

---

## 1. Modele de donnees principal — Post

Le modele `Post` est la structure centrale du pipeline. Toutes les sources de donnees convergent vers ce modele unique apres extraction.

```mermaid
classDiagram
    class Post {
        +String id
        +String source
        +String url
        +String source_domain
        +String published_at
        +String title
        +String text
        +String image_url
        +String image_path
        +String language
        +String label
        +Dict metadata
    }

    class RSSExtractor {
        +List~String~ feeds
        +int limit
        +bool download_images
        +fetch_feed(url) List~Post~
        +fetch_og_image(url) String
        +main()
    }

    class NewsDataExtractor {
        +String api_key
        +String query
        +String language
        +int limit
        +fetch_articles() List~Post~
        +main()
    }

    class PolitifactExtractor {
        +String rss_url
        +int limit
        +fetch_factchecks() List~Post~
        +parse_claimreview(html) Dict
        +main()
    }

    class SnopesExtractor {
        +String feed_url
        +int limit
        +fetch_factchecks() List~Post~
        +extract_rating(html) String
        +main()
    }

    class FakeNewsNetLoader {
        +String data_dir
        +load_csv(path, label) List~Post~
        +main()
    }

    RSSExtractor --> Post : produit
    NewsDataExtractor --> Post : produit
    PolitifactExtractor --> Post : produit
    SnopesExtractor --> Post : produit
    FakeNewsNetLoader --> Post : produit
```

---

## 2. Flux de donnees complet (ETL)

```mermaid
flowchart TD
    subgraph Sources["Sources de donnees"]
        RSS["RSS Feeds<br/>Le Monde, France24<br/>FranceTVInfo, BBC"]
        ND["NewsData.io API<br/>query=france, lang=fr"]
        PF["PolitiFact<br/>RSS + ClaimReview"]
        SN["Snopes<br/>RSS + Fact-check"]
        FNN["FakeNewsNet<br/>4 fichiers CSV"]
    end

    subgraph Extract["Extraction (Task 1)"]
        E1["extract-rss<br/>feedparser + og:image"]
        E2["extract-newsdata<br/>API REST + pagination"]
        E3["extract-politifact<br/>RSS + JSON-LD"]
        E4["extract-snopes<br/>RSS + HTML parsing"]
        E5["extract-fakenewsnet<br/>CSV loader"]
    end

    subgraph RawData["Donnees brutes"]
        R1["data/rss/<br/>posts.jsonl + images/"]
        R2["data/newsdata/<br/>posts.jsonl + images/"]
        R3["data/politifact/<br/>posts.jsonl + images/"]
        R4["data/snopes/<br/>posts.jsonl + images/"]
        R5["data/fakenewsnet/<br/>posts.csv"]
    end

    subgraph Transform["Transformation (Task 2)"]
        T1["Chargement unifie<br/>JSONL + CSV"]
        T2["clean_text<br/>HTML unescape + whitespace"]
        T3["normalize_label<br/>real / fake / mixed"]
        T4["has_text_and_image<br/>filtrage multimodal"]
        T5["valid_url<br/>validation URLs"]
    end

    subgraph Load["Chargement (Task 3)"]
        CSV["final_dataset.csv"]
        DB["checkitai.db<br/>SQLite"]
    end

    RSS --> E1 --> R1
    ND --> E2 --> R2
    PF --> E3 --> R3
    SN --> E4 --> R4
    FNN --> E5 --> R5

    R1 --> T1
    R2 --> T1
    R3 --> T1
    R4 --> T1
    R5 --> T1

    T1 --> T2 --> T3 --> T4 --> T5

    T5 --> CSV --> DB
```

---

## 3. Schema de la base SQLite

```mermaid
erDiagram
    POSTS {
        TEXT id PK "SHA1 unique"
        TEXT source "rss | newsdata | politifact | snopes | fakenewsnet"
        TEXT dataset "Sous-dataset (gossipcop, politifact...)"
        TEXT label "real | fake | mixed | unknown | NULL"
        TEXT url "URL article original"
        TEXT source_domain "Domaine extrait"
        TEXT title "Titre de l'article"
        TEXT text "Corps de texte"
        TEXT image_url "URL image distante"
        TEXT image_path "Chemin image locale"
        TEXT published_at "Timestamp Unix"
        TEXT language "Code langue (fr, en)"
    }
```

### Description des champs

| Champ | Type | Contrainte | Description |
|-------|------|-----------|-------------|
| `id` | TEXT | PRIMARY KEY | Hash SHA1 genere a partir du contenu (deduplication) |
| `source` | TEXT | NOT NULL | Identifiant de la source d'extraction |
| `dataset` | TEXT | | Sous-dataset pour FakeNewsNet (gossipcop, politifact) |
| `label` | TEXT | | Label de veracite normalise |
| `url` | TEXT | | URL de l'article original |
| `source_domain` | TEXT | | Domaine extrait automatiquement de l'URL |
| `title` | TEXT | | Titre de l'article |
| `text` | TEXT | | Corps de texte (resume ou article complet) |
| `image_url` | TEXT | | URL de l'image associee |
| `image_path` | TEXT | | Chemin local de l'image telechargee |
| `published_at` | TEXT | | Date de publication (timestamp Unix) |
| `language` | TEXT | | Code langue ISO (fr, en) |

### Strategie de deduplication

```sql
INSERT INTO posts (...) VALUES (...)
ON CONFLICT(id) DO UPDATE SET
    source = excluded.source,
    title = excluded.title,
    text = excluded.text,
    image_url = excluded.image_url,
    -- ... tous les champs mis a jour
```

---

## 4. Mapping des labels par source

```mermaid
flowchart LR
    subgraph PolitiFact
        PT["True"] --> REAL["real"]
        PMT["Mostly True"] --> REAL
        PHT["Half True"] --> MIXED["mixed"]
        PMF["Mostly False"] --> FAKE["fake"]
        PF2["False"] --> FAKE
        PPF["Pants on Fire"] --> FAKE
    end

    subgraph Snopes
        ST["True"] --> REAL
        SF["False"] --> FAKE
        SM["Mixture"] --> MIXED
        SMT2["Mostly True"] --> MIXED
        SMF2["Mostly False"] --> MIXED
    end

    subgraph FakeNewsNet
        FR["real"] --> REAL
        FF["fake"] --> FAKE
    end

    subgraph RSS_NewsData["RSS / NewsData"]
        NA["Pas de label"] --> NULL["null"]
    end

    subgraph Labels_normalises["Labels normalises"]
        REAL
        FAKE
        MIXED
        NULL
    end
```

---

## 5. Diagramme d'orchestration Airflow

```mermaid
flowchart LR
    subgraph DAG["checkitai_multimodal_etl"]
        direction LR
        A["extract_all_sources<br/>BashOperator"] --> B["transform_normalize<br/>BashOperator"] --> C["load_sqlite<br/>PythonOperator"]
    end

    subgraph extract_all_sources["Detail extraction"]
        direction TB
        A1["RSS (4 flux, limit 50)"]
        A2["NewsData.io (query=france)"]
        A3["PolitiFact (limit 50)"]
        A4["Snopes (limit 50)"]
        A5["FakeNewsNet (optionnel)"]
        A1 --> A2 --> A3 --> A4 --> A5
    end

    A -.-> extract_all_sources
```

**Configuration du DAG :**
- **Schedule :** Manuel (trigger explicite)
- **Retries :** 1 par tache
- **Executor :** CeleryExecutor (parallelisation possible)
- **Tags :** `checkitai`, `etl`, `multimodal`

---

## 6. Architecture des fichiers de sortie

```mermaid
flowchart TD
    subgraph data["data/"]
        subgraph rss["rss/"]
            R1["posts.jsonl"]
            R2["posts.csv"]
            R3["images/"]
        end
        subgraph newsdata["newsdata/"]
            N1["posts.jsonl"]
            N2["posts.csv"]
            N3["images/"]
        end
        subgraph politifact["politifact/"]
            P1["posts.jsonl"]
            P2["posts.csv"]
            P3["images/"]
        end
        subgraph snopes["snopes/"]
            S1["posts.jsonl"]
            S2["posts.csv"]
            S3["images/"]
        end
        subgraph fakenewsnet["fakenewsnet/"]
            F1["posts.csv"]
        end
        FINAL["final_dataset.csv"]
        SQLITE["checkitai.db"]
    end
```

---

## 7. Format des fichiers intermediaires

### JSONL (posts.jsonl)

Chaque ligne est un objet JSON representant un `Post` :

```json
{
  "id": "a1b2c3d4e5f6...",
  "source": "rss",
  "url": "https://www.lemonde.fr/article/...",
  "source_domain": "lemonde.fr",
  "published_at": "1709337600",
  "title": "Titre de l'article",
  "text": "Resume ou contenu de l'article...",
  "image_url": "https://img.lemonde.fr/photo.jpg",
  "image_path": "data/rss/images/a1b2c3d4.jpg",
  "language": "fr",
  "label": null,
  "metadata": {}
}
```

### CSV (final_dataset.csv)

```
id,source,dataset,title,text,image_url,published_at,label,language,source_domain,url
a1b2c3...,rss,,Titre,Texte...,https://...,1709337600,,fr,lemonde.fr,https://...
```

---

## 8. Contraintes d'integrite

| Regle | Implementation |
|-------|---------------|
| Unicite des posts | Cle primaire `id` (SHA1) |
| Multimodalite obligatoire | Filtre `has_text_and_image()` dans la transformation |
| URLs valides | Validation `valid_url()` (scheme + netloc) |
| Labels normalises | Mapping `normalize_label()` vers {real, fake, mixed} |
| Pas de doublons en base | `ON CONFLICT(id) DO UPDATE` en SQLite |

---

*Schema genere dans le cadre du projet CheckIt.AI — Pipeline d'acquisition multimodale.*
