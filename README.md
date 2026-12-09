# Régularité des TGV par liaison (SNCF, 2018-2025)

## Auteurs

LIN Johan, HUBERT Alexis (ECE ING4, groupe Gr03)

## Prérequis

- Service Onyxia **vscode-pyspark** (image conseillée : `inseefrlab/onyxia-vscode-pyspark:py3.13.15-spark4.1.1`),
  qui fournit Python 3.13, `uv`, Spark 4.1 et Java 17 ou plus, plus le stockage S3 avec ses identifiants dans
  `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, `AWS_SESSION_TOKEN` et `AWS_S3_ENDPOINT`.
- Dépendances figées dans `pyproject.toml` et `uv.lock` (copie pip dans `requirements.txt`) : DuckDB 2.0.1,
  pandas 3.1.2, pyarrow 26.0.1, boto3 1.44.21. PySpark 4.1.1 vient de l'image, ou en local du groupe
  `uv sync --group spark`, qui demande Java 17 ou plus.
- Aucun secret dans le dépôt : tout passe par les variables d'environnement ; `.env` et `data/` sont ignorés.

## Dataset

| | |
|---|---|
| Nom | Régularité mensuelle TGV par liaisons, SNCF Voyageurs (données AQST) |
| URL | page : <https://www.data.gouv.fr/datasets/regularite-mensuelle-tgv-par-liaisons> ; fichier : <https://ressources.data.sncf.com/api/explore/v2.1/catalog/datasets/regularite-mensuelle-tgv-aqst/exports/csv?use_labels=true> |
| Licence | Open Database License (ODbL) 1.0 |
| Téléchargement | 2026-12-09 (date et SHA-256 enregistrés par `src/00_download.py` dans `regularite-mensuelle-tgv-aqst.metadata.json`) |
| Taille | **2 909 439 octets (2,91 Mo)**, CSV `;`, 12 907 lignes, 26 colonnes, de 2018-01 à 2026-09 |

Les données ne sont pas dans le dépôt : `src/00_download.py` les télécharge.

## Problème

De 2018 à 2025, quelles sont les 5 liaisons TGV nationales où la part de trains arrivés avec plus de
15 minutes de retard (trains en retard > 15 min / trains ayant circulé) est la plus forte ? Quelle est la
cause de retard principale sur chacune ? Le résultat, recalculé indépendamment avec pandas et comparé à la
version SQL, est le classement de 107 liaisons dans `processed/gold/`.

## Chemins S3

- Données brutes : `s3://<bucket>/bigdata_project/raw/` (`regularite-mensuelle-tgv-aqst.csv` et ses métadonnées)
- Données traitées : `s3://<bucket>/bigdata_project/processed/`, avec `silver/`, `quality/`, `gold/`,
  `verification/` et `benchmark/`

`<bucket>` vaut `$S3_BUCKET`, par défaut `$KUBERNETES_NAMESPACE`, soit le bucket personnel `user-<username>`.

## Reproduction sur Onyxia

```bash
cd ~/work && git clone https://github.com/blaster28/final-project-bigdata.git bigdata_project && cd bigdata_project
export PIPELINE_MODE=ONYXIA S3_BUCKET="$KUBERNETES_NAMESPACE"
uv sync --frozen
uv run python src/00_download.py      # données brutes -> data/raw/ (contrôle 1 à 5 Mo, SHA-256)
uv run python src/01_upload_raw_s3.py # data/raw/ -> s3://.../raw/
uv run python src/02_clean.py         # raw -> processed/silver + processed/quality (DuckDB)
uv run python src/03_transform.py     # silver -> processed/gold : classement des liaisons (DuckDB)
uv run python src/04_verify.py        # recalcul pandas depuis le brut, comparé au gold
uv run python src/05_benchmark.py     # DuckDB / PySpark / pandas, CSV / Parquet -> processed/benchmark
```

**Relancer :** `bash src/run_pipeline.sh ONYXIA`. Les étapes sont idempotentes : les fichiers identiques
ne sont pas renvoyés et les sorties sont réécrites. **Mode local :** les mêmes commandes avec
`PIPELINE_MODE=LOCAL`, qui est le mode par défaut, lisent et écrivent dans `data/`. Le détail des commandes,
la liste des captures et le Job Kubernetes facultatif (`k8s/job-pipeline.yaml`) sont dans
[ONYXIA_RUN.md](ONYXIA_RUN.md). Le rapport est dans [report.md](report.md), la qualité des données dans
[src/quality_report.md](src/quality_report.md).
