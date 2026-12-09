"""05 - Benchmark: DuckDB vs PySpark vs pandas, CSV vs Parquet, on the aggregation of the gold layer.

Workload: read the silver data, keep the national routes 2018-2025 valid for the metric, aggregate by route
(trains that ran, trains late > 15 min, rate), collect the result. Same content in both formats.
Scales: x1 (real data) and x10 (rows replicated) to see how each engine behaves when the volume grows.
Every measure (one line per run) is written to processed/benchmark/benchmark_results.csv and copied to
evidence/benchmark_<mode>.csv.
"""

import io
import os
import platform
import statistics
import time

import pandas as pd

import common

BENCH_DIR = "benchmark"


def sql_str(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def add_args(parser) -> None:
    parser.add_argument("--repeats", type=int, default=5, help="nombre de mesures par combinaison (défaut 5)")
    parser.add_argument("--scales", default="1,10", help="facteurs de volume, séparés par des virgules (défaut 1,10)")
    parser.add_argument("--engines", default="duckdb,pandas,pyspark", help="moteurs à comparer")


def top_route(routes: list[tuple], scale: int) -> str:
    """routes: (gare_depart, gare_arrivee, months, trains_ran, late_15). Best ranked eligible route."""
    eligible = [r for r in routes if r[2] >= common.MIN_MONTHS * scale]
    best = max(eligible, key=lambda r: (r[4] / r[3], r[0], r[1]))
    return f"{best[0]} -> {best[1]} ({100 * best[4] / best[3]:.2f} %)"


# ---------------------------------------------------------------------------
# One function per engine: read + filter + aggregate + collect
# ---------------------------------------------------------------------------

def run_duckdb(cfg, uri: str, fmt: str, scale: int) -> tuple[float, int, str]:
    con = common.duckdb_connect(cfg)  # new connection: no cache shared between runs
    reader = f"read_parquet({sql_str(uri)})" if fmt == "parquet" else f"read_csv({sql_str(uri)}, header=true)"
    start = time.perf_counter()
    rows = con.execute(f"""
        SELECT gare_depart, gare_arrivee, count(*), sum(nb_train_circule), sum(nb_train_retard_sup_15)
        FROM {reader}
        WHERE service = '{common.SERVICE}' AND valide_metrique
          AND mois BETWEEN DATE '{common.PERIOD_START}' AND DATE '{common.PERIOD_END}'
        GROUP BY gare_depart, gare_arrivee
    """).fetchall()
    elapsed = time.perf_counter() - start
    con.close()
    return elapsed, len(rows), top_route(rows, scale)


def run_pandas(cfg, uri: str, fmt: str, scale: int) -> tuple[float, int, str]:
    start = time.perf_counter()
    data = io.BytesIO(common.read_bytes(uri))
    df = pd.read_parquet(data) if fmt == "parquet" else pd.read_csv(data)
    mois = pd.to_datetime(df["mois"])
    df = df[
        (df["service"] == common.SERVICE) & df["valide_metrique"]
        & (mois >= common.PERIOD_START) & (mois <= common.PERIOD_END)
    ]
    agg = df.groupby(["gare_depart", "gare_arrivee"]).agg(
        n=("mois", "count"), circ=("nb_train_circule", "sum"), r15=("nb_train_retard_sup_15", "sum"))
    rows = list(agg.reset_index().itertuples(index=False, name=None))
    elapsed = time.perf_counter() - start
    return elapsed, len(rows), top_route(rows, scale)


def run_pyspark(spark, schema, uri: str, fmt: str, scale: int) -> tuple[float, int, str]:
    from pyspark.sql import functions as F

    start = time.perf_counter()
    if fmt == "parquet":
        df = spark.read.parquet(common.spark_uri(uri))
    else:
        df = spark.read.csv(common.spark_uri(uri), header=True, schema=schema, escape='"')
    rows = (
        df.where(
            (F.col("service") == common.SERVICE) & F.col("valide_metrique")
            & F.col("mois").between(common.PERIOD_START, common.PERIOD_END)
        )
        .groupBy("gare_depart", "gare_arrivee")
        .agg(F.count("*"), F.sum("nb_train_circule"), F.sum("nb_train_retard_sup_15"))
        .collect()
    )
    elapsed = time.perf_counter() - start
    return elapsed, len(rows), top_route([tuple(r) for r in rows], scale)


def spark_schema(con):
    from pyspark.sql import types as T

    mapping = {
        "DATE": T.DateType(), "INTEGER": T.IntegerType(), "BIGINT": T.LongType(), "DOUBLE": T.DoubleType(),
        "BOOLEAN": T.BooleanType(), "VARCHAR": T.StringType(),
    }
    return T.StructType([
        T.StructField(name, mapping[dtype], True)
        for name, dtype, *_ in con.execute("DESCRIBE bench").fetchall()
    ])


def main() -> None:
    args = common.parse_args(__doc__.splitlines()[0], add_args)
    cfg = common.Config.from_mode(args.mode)
    common.banner("05_benchmark.py", cfg)
    scales = [int(s) for s in args.scales.split(",")]
    engines = [e.strip() for e in args.engines.split(",")]
    namespace, _ = common.kubernetes_namespace()

    # ---- Benchmark inputs: same content in CSV and in Parquet, for every scale ----------------------
    con = common.duckdb_connect(cfg)
    silver = cfg.processed(common.SILVER_FILE)
    con.execute(f"CREATE TABLE bench AS SELECT * EXCLUDE (commentaire_retard_arrivee) FROM read_parquet({sql_str(silver)})")
    base_rows = con.execute("SELECT count(*) FROM bench").fetchone()[0]
    inputs = {}
    for scale in scales:
        for fmt in ("csv", "parquet"):
            uri = cfg.processed(f"{BENCH_DIR}/silver_x{scale}.{fmt}")
            common.ensure_local_parent(uri)
            options = "FORMAT parquet, COMPRESSION zstd" if fmt == "parquet" else "FORMAT csv, HEADER true"
            # x{scale}: {scale} full copies appended one after the other (not each row repeated in place)
            con.execute(
                f"COPY (SELECT b.* FROM range({scale}) r, bench b ORDER BY r.range, b.mois, b.service, "
                f"b.gare_depart, b.gare_arrivee) TO {sql_str(uri)} ({options})"
            )
            inputs[(scale, fmt)] = uri
    sizes = {}
    for (scale, fmt), uri in inputs.items():
        sizes[(scale, fmt)] = common.size_of(uri)
        print(f"Entrée x{scale:<3} {fmt:8} {base_rows * scale:>9} lignes  {sizes[(scale, fmt)]:>11} octets  {uri}")

    # ---- Engines ------------------------------------------------------------------------------
    import duckdb
    versions = {"duckdb": duckdb.__version__, "pandas": pd.__version__}
    spark, schema, spark_error, spark_start = None, None, None, None
    if "pyspark" in engines:
        try:
            t0 = time.perf_counter()
            spark = common.spark_session(cfg, "bigdata-project-benchmark")
            spark_start = time.perf_counter() - t0
            versions["pyspark"] = spark.version
            schema = spark_schema(con)
            print(f"Session Spark {spark.version} démarrée en {spark_start:.1f} s (non comptée dans les mesures)")
        except Exception as error:  # Java missing, Spark not installed...
            spark_error = f"{type(error).__name__}: {str(error).splitlines()[0][:200]}"
            print(f"PySpark indisponible, mesures ignorées : {spark_error}")

    run_id = common.now_utc().isoformat(timespec="seconds")
    results = []
    for scale in scales:
        for fmt in ("csv", "parquet"):
            uri = inputs[(scale, fmt)]
            for engine in engines:
                for run in range(1, args.repeats + 1):
                    row = {
                        "run_id_utc": run_id, "mode": cfg.mode, "namespace": namespace,
                        "hote": os.environ.get("HOSTNAME") or platform.node(), "cpu": os.cpu_count(),
                        "moteur": engine, "version": versions.get(engine, ""), "format": fmt, "echelle": scale,
                        "lignes_entree": base_rows * scale, "octets_entree": sizes[(scale, fmt)], "mesure": run,
                    }
                    if engine == "pyspark" and spark is None:
                        results.append({**row, "statut": f"ignoré ({spark_error})"})
                        break
                    if engine == "duckdb":
                        seconds, n_routes, top = run_duckdb(cfg, uri, fmt, scale)
                    elif engine == "pandas":
                        seconds, n_routes, top = run_pandas(cfg, uri, fmt, scale)
                    else:
                        seconds, n_routes, top = run_pyspark(spark, schema, uri, fmt, scale)
                    results.append({**row, "statut": "ok", "secondes": round(seconds, 6),
                                    "liaisons_sortie": n_routes, "liaison_en_tete": top})
    if spark is not None:
        results.append({
            "run_id_utc": run_id, "mode": cfg.mode, "namespace": namespace, "moteur": "pyspark",
            "version": versions["pyspark"], "format": "-", "echelle": 0, "mesure": 0, "statut": "démarrage session",
            "secondes": round(spark_start, 6),
        })
        spark.stop()

    df = pd.DataFrame(results).convert_dtypes()  # integer columns stay integers despite the empty cells
    common.write_csv(cfg.processed(common.BENCHMARK_FILE), df)
    evidence = common.EVIDENCE_DIR / f"benchmark_{cfg.mode.lower()}.csv"
    evidence.parent.mkdir(parents=True, exist_ok=True)
    df.to_csv(evidence, index=False)

    ok = df[df["statut"] == "ok"]
    print(f"\nMédiane sur {args.repeats} mesures (secondes) :")
    summary = ok.pivot_table(index=["echelle", "format"], columns="moteur", values="secondes", aggfunc=statistics.median)
    print(summary.round(4).to_string())
    tops = ok["liaison_en_tete"].unique()
    print(f"\nLiaison en tête identique pour tous les moteurs et formats : {len(tops) == 1} ({'; '.join(tops)})")
    for scale in scales:
        ratio = sizes[(scale, "csv")] / sizes[(scale, "parquet")]
        print(f"Taille x{scale}: CSV {sizes[(scale, 'csv')]:,} o / Parquet {sizes[(scale, 'parquet')]:,} o "
              f"(Parquet {ratio:.1f} fois plus petit)".replace(",", " "))
    print(f"\nÉcrit : {cfg.processed(common.BENCHMARK_FILE)}")
    print(f"Écrit : {evidence}")


if __name__ == "__main__":
    main()
