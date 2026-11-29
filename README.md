# La représentation des femmes dans l'audiovisuel en France

Projet d'étude de Master : mesurer la place des femmes à la télévision et à la radio (temps de parole, évolution, écarts entre chaînes et genres de programmes) à partir de données publiques.

**Stack** : Python (pandas, SQLAlchemy) · PostgreSQL · SQLite · SQL · Power BI (DAX)

## Modèle de données

Schéma en étoile défini dans [`scriptV2.sql`](scriptV2.sql).

```mermaid
erDiagram
    dim_media ||--o{ fact_hourstat : id_media
    dim_annee ||--o{ fact_hourstat : year
    dim_media ||--o{ fact_parole_chaines : id_media
    dim_genre ||--o{ fact_genre_programme : id_genre
```

| Table | Contenu |
|---|---|
| `fact_hourstat` | taux d'expression des femmes par chaîne, année et heure |
| `fact_parole_chaines` | déclarations et temps de parole par chaîne (2019 et 2020) |
| `fact_genre_programme` | déclarations et temps de parole par genre de programme (2019 et 2020) |

## Organisation

```
├── DATA/                      # jeux de données et rapport ARCOM
├── powerbi/
│   ├── mesures.dax            # mesures DAX
│   ├── plan_tableau_de_bord.md
│   └── kpis_dax.pages         # document de travail d'origine
├── scriptV2.sql               # création du schéma en étoile
├── remplissage_BDD.py         # transformation et chargement dans PostgreSQL
├── chargement_automatique.py  # chargement brut de tous les fichiers de DATA/
└── requirements.txt
```

## Sources

- [data.gouv.fr](https://www.data.gouv.fr/) : temps de parole des femmes et des hommes à la télévision et à la radio (INA, déclarations au CSA)
- INA : baromètre des journaux télévisés (2000-2020)
- ARCOM : enquête « Les Français et l'information » 2024 (base anonymisée) et rapport sur la place des femmes pendant les Jeux de Paris 2024
- Classeurs statistiques sur l'audience de la télévision, la vidéo à la demande et les films diffusés (dans `DATA/`)

## Installation

```bash
python3 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
```

## Utilisation

### 1. Schéma en étoile (PostgreSQL)

```bash
createdb temps_parole_femme
psql -d temps_parole_femme -f scriptV2.sql
export DB_PASSWORD='...'        # autres variables : voir .env.example
python remplissage_BDD.py       # télécharge les données depuis data.gouv.fr
```

`scriptV2.sql` supprime puis recrée les tables : le relancer avant tout nouveau remplissage.

### 2. Exploration rapide (SQLite)

```bash
python chargement_automatique.py
```

Chaque fichier CSV et chaque feuille Excel de `DATA/` devient une table de `projet_audiovisuel.db`.

## Limites connues

- Les mesures DAX utilisent des colonnes sans année (`women_speech_duration`), alors que le schéma les stocke par année (`..._2019`, `..._2020`) : dans Power BI, il faut d'abord dépivoter ces colonnes.
- Aucun test automatisé pour l'instant.

## Contributeurs

Nour Rekik, Thomas Mabed, Loriana Tricoire, Yohan Apedo.

## Licence

Code sous licence MIT (voir [`LICENSE`](LICENSE)). Les jeux de données restent soumis aux conditions de leurs producteurs.
