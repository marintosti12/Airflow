# Rapport d’exploration — Sources multimodales (texte + image)

## 1. Contexte et objectif

Dans le cadre de la mission confiée par CheckIt.AI, l’objectif est d’identifier des sources de données multimodales (texte + image) permettant d’alimenter un pipeline automatisé de collecte de publications d’actualité.  
Ces données serviront à enrichir un moteur de détection de désinformation (fake news).

Ce document présente une exploration de plusieurs sources pertinentes, leurs caractéristiques (format, langue, labels), ainsi que les méthodes d’extraction envisagées.

---

## 2. Définition d’une publication multimodale

Une publication est considérée comme exploitable si elle contient au minimum :

- un **texte** (titre + contenu ou description),
- au moins une **image associée**,
- une **date de publication**,
- une **URL unique**,
- une **source identifiable** (domaine, plateforme).

Champs secondaires jugés utiles :

- langue,
- auteur,
- popularité (score, commentaires),
- fiabilité déclarée de la source,
- label vrai/faux (si disponible).

---

## 3. Sources identifiées

### Source 1 — Reddit (API officielle)

**Description**  
Reddit est une plateforme de discussion regroupant des publications textuelles souvent accompagnées d’images ou de liens vers des articles de presse.

- **Modalités** : texte + image
- **Format** : JSON (API REST)
- **Langue** : multilingue (majoritairement anglais)
- **Labels vrai/faux** : non natifs
- **Qualité des labels** : inexistante (labels à créer ultérieurement via fact-checking ou signaux faibles)

**Méthode d’extraction**

- Utilisation de l’API Reddit via la librairie Python `PRAW`
- Filtrage par subreddits liés à l’actualité ou à la désinformation

**Champs récupérés**

- `id`
- `title`
- `selftext`
- `created_utc`
- `url`
- `permalink`
- `subreddit`
- `author`
- `score`
- `num_comments`
- `image_url` (si post image ou lien média)

**Points de vigilance**

- Absence de labels fiables
- Présence possible d’opinions non factuelles
- Nécessité de filtrer les contenus non informatifs (mèmes, satire)

---

### Source 2 — Flux RSS de sites de presse

**Description**  
Les flux RSS de médias d’information permettent d’accéder à des articles récents, souvent accompagnés d’images (miniatures ou OpenGraph).

- **Modalités** : texte + image
- **Format** : XML (RSS/Atom), HTML pour les pages articles
- **Langue** : dépend du média (ex. français ou anglais)
- **Labels vrai/faux** : non
- **Qualité des labels** : inexistante

**Méthode d’extraction**

- Parsing RSS avec la librairie `feedparser`
- Extraction du texte et de l’image depuis la page HTML (balises OpenGraph)

**Champs récupérés**

- `title`
- `summary`
- `published`
- `link`
- `source_domain`
- `image_url`
- `text` (extrait ou article complet si accessible)

**Points de vigilance**

- Texte parfois tronqué dans le RSS
- Paywalls possibles
- Vérification nécessaire de l’association texte-image

---

### Source 3 — NewsAPI (ou NewsData.io)

**Description**  
NewsAPI fournit un accès centralisé à des articles d’actualité issus de nombreuses sources internationales.

- **Modalités** : texte + image
- **Format** : JSON (API REST)
- **Langue** : multilingue
- **Labels vrai/faux** : non
- **Qualité des labels** : inexistante

**Méthode d’extraction**

- Appels HTTP via `requests`
- Filtrage par langue, mots-clés et sources

**Champs récupérés**

- `source.name`
- `author`
- `title`
- `description`
- `content`
- `publishedAt`
- `url`
- `urlToImage`

**Points de vigilance**

- Limites de quota de l’API
- Champ `content` parfois tronqué
- Dépendance à un service tiers

---

### Source 4 — FakeNewsNet (dataset open data)

**Description**  
FakeNewsNet est un dataset académique conçu pour la recherche en détection de fake news. Il regroupe des articles associés à des labels de véracité.

- **Modalités** : texte + image (selon les articles liés)
- **Format** : fichiers structurés (JSON, dossiers par article)
- **Langue** : anglais
- **Labels vrai/faux** : oui
- **Qualité des labels** : bonne (issues de sites de fact-checking reconnus)

**Méthode d’extraction**

- Téléchargement du dataset
- Parsing des fichiers JSON
- Récupération des images via les URLs des articles si disponibles

**Champs récupérés**

- `article_id`
- `title`
- `text`
- `url`
- `label` (true / fake)
- `image_url` (si disponible)

**Points de vigilance**

- Dataset figé (pas de données temps réel)
- Images parfois absentes ou indisponibles

---

### Source 5 — Google Dataset Search / Kaggle (datasets multimodaux)

**Description**  
Certaines bases open data hébergées sur Kaggle ou référencées par Google Dataset Search proposent des jeux de données sur la désinformation multimodale.

- **Modalités** : texte + image
- **Format** : CSV, JSON, dossiers d’images
- **Langue** : variable
- **Labels vrai/faux** : parfois disponibles
- **Qualité des labels** : variable selon la source

**Méthode d’extraction**

- Téléchargement manuel ou via API Kaggle
- Parsing des métadonnées

**Points de vigilance**

- Qualité hétérogène
- Documentation parfois incomplète
- Vérification des droits d’usage indispensable

---

## 4. Format de sortie recommandé

Les données extraites seront stockées dans un format structuré et scalable :

- **JSON Lines** pour la simplicité et l’interopérabilité  
  ou
- **Parquet** pour une intégration ultérieure dans un pipeline Big Data

### Schéma minimal recommandé

```json
{
  "id": "string",
  "source": "string",
  "source_domain": "string",
  "url": "string",
  "published_at": "datetime",
  "title": "string",
  "text": "string",
  "image_url": "string",
  "language": "string",
  "label": "string | null",
  "metadata": {}
}
```
