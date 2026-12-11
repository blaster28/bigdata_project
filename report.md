# Report, Big Data project: TGV punctuality by route

**LIN Johan, HUBERT Alexis**, ECE ING4, group Gr03. Repository: <https://github.com/blaster28/bigdata_project>

## 1. Problem

From 2018 to 2025, which **5 national TGV routes** have the highest share of trains arriving **more than 15
minutes late**, and what is the **main cause of delay** on each of them? The metric is Σ trains late > 15 min /
Σ trains that ran (planned − cancelled), computed per directed route (A → B ≠ B → A). Only routes with at least
48 valid months out of 96 are ranked. The result can be checked: every value is recomputed by a second,
independent method (section 5).

## 2. Dataset: rationale and description

- **Source:** *Régularité mensuelle TGV par liaisons* (monthly TGV punctuality by route), SNCF Voyageurs (AQST
  data), published on data.sncf.com and listed on data.gouv.fr. **ODbL 1.0 license.** Downloaded on 2026-12-09.
- **Size:** 2,909,439 bytes (2.91 MB), a single CSV (`;`, UTF-8 with BOM): 12,907 rows, 26 columns,
  130 routes (116 national), from 2018-01 to 2026-09.
- **Why this dataset:** public and official data, different from the course labs. Its size meets the 1 to
  5 MB constraint. The question yields a numeric ranking that is easy to check. The data has real defects
  (section 4), which justifies a cleaning layer.

| Column (English name in silver) | Type | Role |
|---|---|---|
| `month` | `YYYY-MM` text | month, converted to `DATE` |
| `service` | text | `National` / `International` (part of the key) |
| `departure_station`, `arrival_station` | text | directed route |
| `planned_trains`, `cancelled_trains` | integer | denominator: trains that ran = planned − cancelled |
| `late_arrivals` | integer | trains late on arrival (threshold of 5, 10 or 15 min depending on the journey time) |
| `late_over_15` (`_30`, `_60`) | integer | numerator: trains late > 15 min |
| `pct_cause_*` (×6) | real | share of late trains per cause: external, infrastructure, traffic management, rolling stock, station operations, passengers |
| `avg_*_delay_*` (×5), `avg_journey_min`, 3 comments | real / text | context, not used in the metric |

## 3. Pipeline and technical choices

```mermaid
flowchart LR
  SRC[data.sncf.com<br/>CSV 2.91 MB] -->|00_download<br/>size check + SHA-256| L[data/raw/]
  L -->|01_upload_raw_s3<br/>boto3, md5 = ETag?| RAW[(S3 raw/)]
  RAW -->|02_clean<br/>DuckDB| SIL[(processed/silver<br/>Parquet + quality JSON)]
  SIL -->|03_transform<br/>DuckDB SQL| GOLD[(processed/gold<br/>116 routes ranked)]
  RAW -->|04_verify<br/>pandas| CHK{comparison<br/>1,856 values}
  GOLD --> CHK
  SIL -->|05_benchmark| BEN[(processed/benchmark<br/>DuckDB / PySpark / pandas<br/>CSV / Parquet, x1 / x10)]
```

- **Two environments, one code base:** `--mode` or `PIPELINE_MODE` is `LOCAL` (files in `data/`) or `ONYXIA`
  (S3 `s3://<bucket>/bigdata_project/{raw,processed}/`). Credentials come only from the `AWS_*` variables.
  DuckDB gets a temporary S3 secret, Spark the S3A configuration with `TemporaryAWSCredentialsProvider`, as in
  the labs. Every script first prints the date, the Kubernetes namespace and the pod.
- **Idempotence:** the upload compares the local md5 with the S3 ETag, the outputs are overwritten, and
  `src/run_pipeline.sh` runs everything again. A Kubernetes Job (`k8s/job-pipeline.yaml`) runs steps 00 to 04 and 06
  inside the cluster.
- **Engine chosen: DuckDB.** The benchmark (table below) runs the same aggregation (scope filter, group by
  route, collect the result) on the same content, 5 measures per case, median in seconds. The 3 engines × 2
  formats × 2 scales all find the same leading route.

| Scale / format | DuckDB (PC) | pandas (PC) | PySpark (PC) | DuckDB (Onyxia) | pandas (Onyxia) | PySpark (Onyxia) |
|---|---:|---:|---:|---:|---:|---:|
| ×1 CSV (3.28 MB) | 0.118 | 0.030 | 0.373 | 0.421 | 0.267 | 1.480 |
| ×1 Parquet (0.78 MB) | **0.005** | 0.015 | 0.298 | **0.079** | 0.177 | 1.313 |
| ×10 CSV (32.8 MB) | 0.186 | 0.179 | 0.404 | 1.027 | 0.955 | 1.801 |
| ×10 Parquet (2.2 MB) | **0.012** | 0.054 | 0.232 | **0.168** | 0.347 | 1.127 |
| Spark session start | | | 15.0 | | | 10.7 |

*PC: Windows 11, 12 logical cores, Java 21, local files. File: `evidence/benchmark_local.csv`. Onyxia:
vscode-pyspark pod (namespace `user-j-lin-ece`, 2 GiB memory limit, Java 21), every read goes to S3. File:
`evidence/benchmark_onyxia.csv`, console output in `evidence/onyxia_logs/`.*

- **PC against Onyxia:** every time is higher on Onyxia, because each measure reads its input from S3 over the
  network instead of a local disk: from 0.07 s more (DuckDB, Parquet ×1) to 0.8 s more (CSV ×10). The ranking of the
  engines does not change: DuckDB on Parquet stays the fastest (0.079 s at ×1, 5 times faster than on CSV), and
  all engines and formats find the same leading route. PySpark is 7 to 17 times slower than DuckDB on Parquet.
  In the pod, the Spark JVM and the Python process holding DuckDB and pandas did not fit together in the 2 GiB
  limit (the JVM was killed twice by the kernel), so PySpark was measured in a separate run, with
  `SPARK_MASTER=local[2]` and a 512 MB driver; `local[*]` would start 24 threads, one per core of the node.

- **Format chosen: Parquet** for silver and gold. It is 4.2 times smaller than CSV at ×1, and DuckDB reads it
  about 23 times faster than CSV (0.005 s against 0.118 s). CSV is kept only for the raw data (format of the
  source) and a readable copy of gold.
- **Alternatives rejected:**
  - **PySpark** as the main engine: about 60 times slower than DuckDB on Parquet on the PC (7 to 17 times on Onyxia), plus 7 to 15 s to start the
    JVM, because at 3 MB the fixed scheduling cost dominates. It stays in the benchmark because its time barely
    changes from ×1 to ×10, while the time of pandas on CSV is multiplied by 6.
  - **pandas** for the pipeline: fast on a small CSV, but it loads everything in memory. It is used as the
    independent verification method.
  - **dbt**: rejected for only two SQL models; the quality checks are written in SQL and stored as JSON.
  - **Iceberg, Polaris, Trino**: rejected. There is a single table, no concurrent writes and no need to go back
    in history, and the cost of deploying a catalog and a coordinator is not justified for 3 MB.
  - **Apache Hop**: rejected, a graphical pipeline is harder to version and review than scripts.

## 4. Data quality and processing

Details are in `src/quality_report.md`, measures in `processed/quality/quality_checks.json`. Main findings, on
the whole file / on the scope:

- **Format:** 351 comments spanning several lines (15,425 physical lines for 12,907 records), BOM, French
  headers with accents, 2 columns 100 % empty. Treatment: CSV parser, renaming to English snake_case names,
  empty columns dropped.
- **Duplicates:** none on the key `(month, service, departure, arrival)`. The 42 "duplicates" found without the
  service are two distinct offers, National and International, and are not removed.
- **Inconsistencies:**
  - 73 / 46 rows where no train ran (April 2020; for example PARIS NORD → DOUAI: 0 planned, 12 cancelled);
  - 31 / 19 rows with more trains late > 15 min than trains late on arrival;
  - 2 / 1 row with more trains late > 15 min than trains that ran.

  These rows are **excluded from the metric**: 65 rows of the scope, i.e. 0.6 %.
- **Impossible values:** 43 negative numbers of trains late > 30 min, and 2,135 average delays > 15 min copied
  from another column. Treatment: set to `NULL`. In addition, 18 aberrant average delays, down to −472.6 min on
  STRASBOURG → NANTES in December 2019: flagged.
- **Causes:** 89 / 7 rows whose causes do not sum to 100 %. They are excluded only from the cause shares,
  which are weighted by the number of late trains.
- **Sensitivity:** without any exclusion, or with a threshold of 24 or 72 months, the top 5 is identical.

Silver keeps the 12,907 rows with `flag_*`, `fix_*` and `valid_for_metric` columns: everything is traceable.

## 5. Results, verification and limits

| Rank | Route | Late > 15 min | Trains (late / ran) | Main cause (share) | 2nd cause |
|---:|---|---:|---:|---|---|
| 1 | CHAMBERY CHALLES LES EAUX → PARIS LYON | **21.99 %** | 4,236 / 19,261 | traffic management (36.0 %) | external (28.4 %) |
| 2 | LYON PART DIEU → LILLE | **21.79 %** | 5,617 / 25,778 | traffic management (28.9 %) | external (18.1 %) |
| 3 | MARSEILLE ST CHARLES → LILLE | **21.71 %** | 3,791 / 17,465 | traffic management (25.0 %) | external (21.1 %) |
| 4 | ANNECY → PARIS LYON | **20.02 %** | 2,591 / 12,940 | traffic management (32.9 %) | external (28.2 %) |
| 5 | MACON LOCHE → PARIS LYON | **19.65 %** | 3,964 / 20,174 | traffic management (36.3 %) | external (25.7 %) |

- **Context:** the median route is at 9.75 % and the least affected one is REIMS → PARIS EST (4.24 %). Over all
  national routes, the rate is 11.8 % in 2018, 8.0 % in 2020 (fewer trains during the health crisis) and
  10.9 % in 2025.
- **Causes:** traffic management comes first on the 5 routes, whereas over the 107 ranked routes the main cause
  is split between traffic management (31), rolling stock (30), external causes (26) and infrastructure (20).
  The 5 routes all use the LGV Sud-Est, the busiest high-speed line. This is a consistent hypothesis that the
  dataset cannot prove.
- **Direction matters:** PARIS LYON → MACON LOCHE is only at 7.74 % (rank 73) and PARIS LYON → CHAMBERY at
  12.85 % (rank 31). The median of routes towards Paris is 8.90 %, against 7.79 % from Paris: delays build up
  along the journey.
- **Independent verification:** `04_verify.py` reads the **raw** CSV again with pandas, re-applies the rules
  written in pandas and compares 16 metrics × 116 routes with the DuckDB gold. Result: **1,856 values,
  0 difference, maximum gap 2.1·10⁻¹⁴**, same top 5. A test with a deliberately wrong value does make the
  verification fail (exit code 1).
- **Limits:**
  1. The same TGV counts in several routes, as SNCF points out. The pooled rate of 9.96 % is therefore not the
     official punctuality.
  2. The definition of "late > 15 min" carries the note "if the route competes with flights" and remains
     ambiguous.
  3. Causes are monthly percentages: weighting them by the number of late trains is an approximation.
  4. The source file is updated every month, and the results match the download of 2026-12-09 (SHA-256
     recorded).
  5. The ×10 volume of the benchmark is obtained by replicating rows, which makes Parquet compression
     optimistic.

## 6. With a dataset 100 times larger

100 × 2.9 MB, i.e. about 290 MB and 1.3 million rows, still fits on one machine, but some choices would
change:
1. **Format at ingestion:** convert the raw data to Parquet partitioned by year and month from bronze on. CSV
   is the bottleneck: 15 times larger at ×10, and the time of pandas on CSV is multiplied by 6 from ×1 to ×10.
2. **Incremental processing:** the source adds one month at a time. The simplest option would be an Iceberg
   table partitioned by month, with `MERGE` to absorb SNCF revisions, and a monthly Kubernetes CronJob instead
   of recomputing everything.
3. **Engine:** DuckDB is still enough at 290 MB, since it processes data out of memory. From a few tens of GB,
   or with several users, Spark on Kubernetes becomes relevant: its fixed cost, about 0.3 s per query and 7 to
   15 s to start, becomes negligible, and Trino could serve interactive queries.
4. **Verification:** the pandas method, which loads everything in memory, would no longer fit. We would compare
   DuckDB with Spark, or use pandas on a sample of routes.
5. **S3 transfers:** multipart upload (boto3 `upload_file`) or `s5cmd` for many files.

## 7. Screenshots and repository

Screenshots in `evidence/`. Each one shows the Onyxia namespace and the date and time, printed by the banner of
every script:
- 01: environment (date, namespace, versions);
- 02: clone and installation;
- 03: download with size check (`00_download`);
- 04: raw data upload (`01_upload_raw_s3`, S3 with boto3);
- 05: cleaning and quality checks (`02_clean`, DuckDB);
- 06: final dataset and top 5 (`03_transform`, DuckDB);
- 07: independent verification OK (`04_verify`, pandas);
- 08: benchmark (`05_benchmark`, DuckDB, pandas and PySpark);
- 09: bucket content, `raw/` and `processed/`, with the top 5 (`06_list_s3`);
- 10: idempotent second run (`run_pipeline.sh`);
- 11: Kubernetes Job (`kubectl get pods`, `kubectl logs`), optional and not run: the CPU and memory quota of
  the namespace was already used by the Onyxia service.

Public repository: <https://github.com/blaster28/bigdata_project>.
