# TGV punctuality by route (SNCF, 2018-2025)

## Authors

LIN Johan, HUBERT Alexis (ECE ING4, group Gr03)

## Prerequisites

- Onyxia **vscode-pyspark** service (recommended image: `inseefrlab/onyxia-vscode-pyspark:py3.13.15-spark4.1.1`),
  which provides Python 3.13, `uv`, Spark 4.1 and Java 17 or later, plus S3 storage with its credentials in
  `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, `AWS_SESSION_TOKEN` and `AWS_S3_ENDPOINT`.
- Dependencies pinned in `pyproject.toml` and `uv.lock` (pip copy in `requirements.txt`): DuckDB 2.0.1,
  pandas 3.1.2, pyarrow 26.0.1, boto3 1.44.21. PySpark 4.1.1 comes from the image, or locally from the
  `uv sync --group spark` group, which needs Java 17 or later.
- No secret in the repository: everything goes through environment variables; `.env` and `data/` are ignored.

## Dataset

| | |
|---|---|
| Name | *Régularité mensuelle TGV par liaisons* (monthly TGV punctuality by route), SNCF Voyageurs (AQST data) |
| URL | page: <https://www.data.gouv.fr/datasets/regularite-mensuelle-tgv-par-liaisons>; file: <https://ressources.data.sncf.com/api/explore/v2.1/catalog/datasets/regularite-mensuelle-tgv-aqst/exports/csv?use_labels=true> |
| License | Open Database License (ODbL) 1.0 |
| Download date | 2026-12-09 (date and SHA-256 recorded by `src/00_download.py` in `regularite-mensuelle-tgv-aqst.metadata.json`) |
| Size | **2,909,439 bytes (2.91 MB)**, `;`-separated CSV, 12,907 rows, 26 columns, from 2018-01 to 2026-09 |

The data is not stored in the repository: `src/00_download.py` downloads it.

## Problem

From 2018 to 2025, which 5 national TGV routes have the highest share of trains arriving more than 15 minutes
late (trains late > 15 min / trains that ran), and what is the main cause of delay on each of them? The answer,
recomputed independently with pandas and compared with the SQL version, is the ranking of 107 routes stored in
`processed/gold/`.

## S3 paths

- Raw data: `s3://<bucket>/bigdata_project/raw/` (`regularite-mensuelle-tgv-aqst.csv` and its metadata)
- Processed data: `s3://<bucket>/bigdata_project/processed/`, with `silver/`, `quality/`, `gold/`,
  `verification/` and `benchmark/`

`<bucket>` is `$S3_BUCKET`, by default `$KUBERNETES_NAMESPACE`, i.e. the personal bucket `user-<username>`.
For the run of 2026-12-11 on Onyxia, the bucket was `user-j-lin-ece`: `s3://user-j-lin-ece/bigdata_project/raw/` and
`s3://user-j-lin-ece/bigdata_project/processed/` (logs in `evidence/onyxia_logs/`).

## Reproduction on Onyxia

```bash
cd ~/work && git clone https://github.com/blaster28/bigdata_project.git && cd bigdata_project
export PIPELINE_MODE=ONYXIA S3_BUCKET="$KUBERNETES_NAMESPACE"
uv sync --frozen
uv run python src/00_download.py      # raw data -> data/raw/ (1-5 MB check, SHA-256)
uv run python src/01_upload_raw_s3.py # data/raw/ -> s3://.../raw/
uv run python src/02_clean.py         # raw -> processed/silver + processed/quality (DuckDB)
uv run python src/03_transform.py     # silver -> processed/gold: ranking of the routes (DuckDB)
uv run python src/04_verify.py        # pandas recomputation from the raw data, compared with gold
uv run python src/05_benchmark.py     # DuckDB / PySpark / pandas, CSV / Parquet -> processed/benchmark
uv run python src/06_list_s3.py       # evidence: raw/ and processed/ content of the bucket, top 5
```

Every script starts by printing the date, the time and the Kubernetes namespace (Onyxia identifier).
**Run again:** `bash src/run_pipeline.sh ONYXIA`. Every step is idempotent: identical files are not uploaded
again and the outputs are overwritten. **Local mode:** the same commands with `PIPELINE_MODE=LOCAL`, the
default, read and write in `data/`. **Inside the cluster (optional):** `k8s/job-pipeline.yaml` runs steps 00
to 04 and 06 as a Kubernetes Job; its prerequisites are listed at the top of the file. The report is
[report.md](report.md) and the data quality report is [src/quality_report.md](src/quality_report.md).
