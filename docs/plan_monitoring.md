# Plan de monitoring - Pipeline ETL CheckIt.AI

## 1. Vue d'ensemble

Ce document definit la strategie de surveillance du pipeline ETL multimodal de CheckIt.AI.
Le pipeline extrait des donnees depuis 5 sources (RSS, NewsData.io, PolitiFact, Snopes, FakeNewsNet),
les transforme et les charge dans une base SQLite.

**Orchestrateur** : Apache Airflow 3.x (CeleryExecutor)
**Frequence d'execution** : quotidienne (recommandee) ou manuelle
**Dashboard KPI** : Streamlit (`kpi_dashboard.py`)

---

## 2. KPI du pipeline

### 2.1 Indicateurs de qualite des donnees (Precision)

| KPI | Description | Seuil acceptable | Seuil critique |
|-----|-------------|-------------------|----------------|
| Taux de completude texte | % d'articles avec champ `text` non vide | > 95% | < 80% |
| Taux de completude image | % d'articles avec `image_url` non vide | > 70% | < 50% |
| Taux multimodal (texte+image) | % d'articles avec texte ET image | > 60% | < 40% |
| Taux de labels | % d'articles avec label fake/real | > 30% | < 10% |
| Taux d'URL valides | % d'articles avec URL bien formee | > 99% | < 95% |
| Taux de doublons | % d'articles avec ID unique | < 1% | > 5% |

### 2.2 Indicateurs de performance (Rapidite)

| KPI | Description | Seuil acceptable | Seuil critique |
|-----|-------------|-------------------|----------------|
| Duree extraction totale | Temps pour toutes les sources | < 10 min | > 30 min |
| Duree par source | Temps d'extraction par source | < 3 min | > 10 min |
| Duree transformation | Temps de nettoyage + validation | < 2 min | > 5 min |
| Duree chargement SQLite | Temps d'insertion en base | < 1 min | > 3 min |

### 2.3 Indicateurs de cout (Ressources)

| KPI | Description | Seuil acceptable | Seuil critique |
|-----|-------------|-------------------|----------------|
| Volume dataset final | Taille du CSV final | < 100 Mo | > 500 Mo |
| Stockage images | Espace disque images | < 1 Go | > 5 Go |
| Appels API (NewsData.io) | Credits API consommes par execution | < 50 requetes | > 200 requetes |
| Memoire container | RAM utilisee par les workers | < 512 Mo | > 2 Go |

---

## 3. Strategie de logs

### 3.1 Niveaux de log

| Niveau | Usage |
|--------|-------|
| `INFO` | Debut/fin de chaque etape, nombre d'articles extraits, fichiers generes |
| `WARNING` | Source indisponible, champ manquant, timeout, article ignore |
| `ERROR` | Echec d'extraction complet, fichier corrompu, erreur API |
| `DEBUG` | Detail des requetes HTTP, parsing HTML, contenu brut (dev only) |

### 3.2 Centralisation des logs

- **Airflow** : logs par task dans `/opt/airflow/logs/dag_id=checkitai_multimodal_etl/`
- **Extracteurs** : sortie stderr capturee par Airflow via `subprocess.run(capture_output=True)`
- **Retention** : 30 jours de logs (configurable dans `airflow.cfg`)

### 3.3 Format de log standardise

```
%(asctime)s | %(levelname)s | %(name)s | %(message)s
```

Exemple :
```
2026-02-25 11:10:22 | INFO | checkitai | RSS https://www.lemonde.fr/rss/une.xml: 18 entries
2026-02-25 11:10:23 | WARNING | checkitai | Image download failed url=https://... err=timeout
```

---

## 4. Alertes et seuils

### 4.1 Alertes automatiques via Airflow

| Evenement | Action | Configuration |
|-----------|--------|---------------|
| Task en echec | Email + retry automatique (x1) | `retries: 1` dans `default_args` |
| DAG en echec complet | Notification equipe | `on_failure_callback` dans le DAG |
| Task trop longue | Timeout + echec | `execution_timeout` par task |
| 0 articles extraits d'une source | Warning dans les logs | Verification dans le code extracteur |

### 4.2 Alertes sur les KPI (dashboard)

| Condition | Niveau | Message |
|-----------|--------|---------|
| Taux multimodal < 40% | CRITIQUE | "Le pipeline produit moins de 40% d'articles multimodaux" |
| Taux de labels < 10% | AVERTISSEMENT | "Tres peu d'articles avec label - verifier PolitiFact et Snopes" |
| Source avec 0 articles | AVERTISSEMENT | "Source X n'a retourne aucun article" |
| Dataset desequilibre (ratio < 0.3) | AVERTISSEMENT | "Desequilibre important entre les classes fake/real" |

### 4.3 Implementation dans le DAG

```python
# Exemple : alerte si 0 articles extraits
def extract_all() -> None:
    _run([...])  # extraction

    # Verification post-extraction
    for source in ["rss", "newsdataio", "politifact", "snopes"]:
        jsonl = os.path.join(DATA_DIR, source, "posts.jsonl")
        if os.path.exists(jsonl):
            count = sum(1 for _ in open(jsonl))
            if count == 0:
                log.warning("ALERTE: source %s a retourne 0 articles", source)
```

---

## 5. Frequences de verification

| Verification | Frequence | Responsable | Outil |
|-------------|-----------|-------------|-------|
| Execution du DAG | Quotidienne | Automatique | Airflow scheduler |
| Consultation du dashboard KPI | Hebdomadaire | Data Engineer | Streamlit |
| Verification des logs d'erreur | Quotidienne | Data Engineer | Airflow UI / logs |
| Audit de qualite du dataset | Mensuelle | Lead technique | Script d'audit |
| Verification des credits API | Hebdomadaire | Data Engineer | Dashboard NewsData.io |
| Revue des seuils d'alerte | Trimestrielle | Equipe Data | Reunion d'equipe |

---

## 6. Gestion des erreurs

### 6.1 Erreurs d'extraction

| Erreur | Cause probable | Action |
|--------|---------------|--------|
| `ConnectionError` / `Timeout` | Source indisponible | Retry automatique (3 tentatives avec backoff) |
| `HTTP 429 Too Many Requests` | Rate limiting API | Attente puis retry, reduire `--limit` |
| `HTTP 401/403` | Cle API invalide ou expiree | Verifier `.env`, renouveler la cle |
| `RSS 0 entries` | Flux RSS vide ou bloque | Verifier User-Agent, URL du flux |

### 6.2 Erreurs de transformation

| Erreur | Cause probable | Action |
|--------|---------------|--------|
| `CSV field too large` | Contenu tres long (FakeNewsNet) | `csv.field_size_limit(sys.maxsize)` (deja gere) |
| `UnicodeDecodeError` | Encodage incorrect | Forcer `encoding="utf-8"` avec `errors="ignore"` |
| 0 lignes valides apres transformation | Filtres trop restrictifs | Verifier `has_text_and_image`, ajuster les criteres |

### 6.3 Erreurs de chargement

| Erreur | Cause probable | Action |
|--------|---------------|--------|
| `sqlite3.OperationalError` | Base corrompue ou verrouillee | Supprimer et recreer la base |
| `UNIQUE constraint failed` | Doublons d'ID | `ON CONFLICT DO UPDATE` (deja gere) |

### 6.4 Strategie de resilience

Le pipeline est concu pour etre **tolerant aux pannes partielles** :

- Chaque source est extraite independamment : si une source echoue, les autres continuent.
- Le DAG Airflow a `retries: 1` pour rejouer automatiquement les tasks en echec.
- Les extracteurs utilisent `HTTPClient` avec retry integre (3 tentatives, backoff exponentiel).
- La transformation ignore silencieusement les entrees invalides (log warning + skip).

---

## 7. Architecture du monitoring

```
+------------------+     +-------------------+     +------------------+
|  Sources         |     |  Airflow          |     |  Monitoring      |
|  - RSS feeds     | --> |  - DAG ETL        | --> |  - Streamlit KPI |
|  - NewsData API  |     |  - Logs par task  |     |  - Airflow UI    |
|  - PolitiFact    |     |  - Retries auto   |     |  - Logs analyse  |
|  - Snopes        |     |  - Alertes email  |     |                  |
|  - FakeNewsNet   |     +-------------------+     +------------------+
+------------------+             |
                                 v
                    +------------------------+
                    |  Stockage              |
                    |  - data/*.jsonl, *.csv |
                    |  - data/final_dataset  |
                    |  - data/checkitai.db   |
                    +------------------------+
```

---

## 8. Checklist operationnelle

### Avant chaque execution
- [ ] Verifier que les containers Docker sont en cours d'execution
- [ ] Verifier que les cles API sont valides (`.env`)
- [ ] Verifier l'espace disque disponible

### Apres chaque execution
- [ ] Verifier le statut du DAG dans Airflow UI (vert = succes)
- [ ] Consulter les logs en cas de warning/erreur
- [ ] Verifier le nombre d'articles extraits par source

### Hebdomadaire
- [ ] Ouvrir le dashboard Streamlit et verifier les KPI
- [ ] Verifier les credits API restants (NewsData.io)
- [ ] Analyser les tendances (volume en hausse/baisse)

### Mensuelle
- [ ] Audit complet du dataset : doublons, qualite des labels, couverture
- [ ] Revue des logs d'erreur recurrents
- [ ] Mise a jour des flux RSS si necessaire (URLs cassees)
