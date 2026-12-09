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
from common import sql_str

BENCH_DIR = "benchmark"


def add_args(parser) -> None:
    parser.add_argument("--repeats", type=int, default=5, help="number of measures per combination (default 5)")
    parser.add_argument("--scales", default="1,10", help="volume factors, comma separated (default 1,10)")
    parser.add_argument("--engines", default="duckdb,pandas,pyspark", help="engines to compare")


def top_route(routes: list[tuple], scale: int) -> str:
    """routes: (departure, arrival, months, trains_run, late_over_15). Best ranked eligible route."""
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
        SELECT departure_station, arrival_station, count(*), sum(trains_run), sum(late_over_15)
        FROM {reader}
        WHERE service = '{common.SERVICE}' AND valid_for_metric
          AND month BETWEEN DATE '{common.PERIOD_START}' AND DATE '{common.PERIOD_END}'
        GROUP BY departure_station, arrival_station
    """).fetchall()
    elapsed = time.perf_counter() - start
    con.close()
    return elapsed, len(rows), top_route(rows, scale)


def run_pandas(cfg, uri: str, fmt: str, scale: int) -> tuple[float, int, str]:
    start = time.perf_counter()
    data = io.BytesIO(common.read_bytes(uri))
    df = pd.read_parquet(data) if fmt == "parquet" else pd.read_csv(data)
    month = pd.to_datetime(df["month"])
    df = df[
        (df["service"] == common.SERVICE) & df["valid_for_metric"]
        & (month >= common.PERIOD_START) & (month <= common.PERIOD_END)
    ]
    agg = df.groupby(["departure_station", "arrival_station"]).agg(
        n=("month", "count"), ran=("trains_run", "sum"), late=("late_over_15", "sum"))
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
            (F.col("service") == common.SERVICE) & F.col("valid_for_metric")
            & F.col("month").between(common.PERIOD_START, common.PERIOD_END)
        )
        .groupBy("departure_station", "arrival_station")
        .agg(F.count("*"), F.sum("trains_run"), F.sum("late_over_15"))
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
    con.execute(f"CREATE TABLE bench AS SELECT * EXCLUDE (arrival_delay_comment) FROM read_parquet({sql_str(silver)})")
    base_rows = con.execute("SELECT count(*) FROM bench").fetchone()[0]
    inputs = {}
    for scale in scales:
        for fmt in ("csv", "parquet"):
            uri = cfg.processed(f"{BENCH_DIR}/silver_x{scale}.{fmt}")
            common.ensure_local_parent(uri)
            options = "FORMAT parquet, COMPRESSION zstd" if fmt == "parquet" else "FORMAT csv, HEADER true"
            # x{scale}: {scale} full copies appended one after the other (not each row repeated in place)
            con.execute(
                f"COPY (SELECT b.* FROM range({scale}) r, bench b ORDER BY r.range, b.month, b.service, "
                f"b.departure_station, b.arrival_station) TO {sql_str(uri)} ({options})"
            )
            inputs[(scale, fmt)] = uri
    sizes = {}
    for (scale, fmt), uri in inputs.items():
        sizes[(scale, fmt)] = common.size_of(uri)
        print(f"Input x{scale:<3} {fmt:8} {base_rows * scale:>9} rows  {sizes[(scale, fmt)]:>11} bytes  {uri}")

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
            print(f"Spark {spark.version} session started in {spark_start:.1f} s (not counted in the measures)")
        except Exception as error:  # Java missing, Spark not installed...
            spark_error = f"{type(error).__name__}: {str(error).splitlines()[0][:200]}"
            print(f"PySpark unavailable, measures skipped: {spark_error}")

    run_id = common.now_utc().isoformat(timespec="seconds")
    results = []
    for scale in scales:
        for fmt in ("csv", "parquet"):
            uri = inputs[(scale, fmt)]
            for engine in engines:
                for run in range(1, args.repeats + 1):
                    row = {
                        "run_id_utc": run_id, "mode": cfg.mode, "namespace": namespace,
                        "host": os.environ.get("HOSTNAME") or platform.node(), "cpu": os.cpu_count(),
                        "engine": engine, "version": versions.get(engine, ""), "format": fmt, "scale": scale,
                        "input_rows": base_rows * scale, "input_bytes": sizes[(scale, fmt)], "run": run,
                    }
                    if engine == "pyspark" and spark is None:
                        results.append({**row, "status": f"skipped ({spark_error})"})
                        break
                    if engine == "duckdb":
                        seconds, n_routes, top = run_duckdb(cfg, uri, fmt, scale)
                    elif engine == "pandas":
                        seconds, n_routes, top = run_pandas(cfg, uri, fmt, scale)
                    else:
                        seconds, n_routes, top = run_pyspark(spark, schema, uri, fmt, scale)
                    results.append({**row, "status": "ok", "seconds": round(seconds, 6),
                                    "output_routes": n_routes, "top_route": top})
    if spark is not None:
        results.append({
            "run_id_utc": run_id, "mode": cfg.mode, "namespace": namespace, "engine": "pyspark",
            "version": versions["pyspark"], "format": "-", "scale": 0, "run": 0, "status": "session start",
            "seconds": round(spark_start, 6),
        })
        spark.stop()

    df = pd.DataFrame(results).convert_dtypes()  # integer columns stay integers despite the empty cells
    common.write_csv(cfg.processed(common.BENCHMARK_FILE), df)
    evidence = common.EVIDENCE_DIR / f"benchmark_{cfg.mode.lower()}.csv"
    evidence.parent.mkdir(parents=True, exist_ok=True)
    df.to_csv(evidence, index=False)

    ok = df[df["status"] == "ok"]
    print(f"\nMedian of {args.repeats} measures (seconds):")
    summary = ok.pivot_table(index=["scale", "format"], columns="engine", values="seconds", aggfunc=statistics.median)
    print(summary.round(4).to_string())
    tops = ok["top_route"].unique()
    print(f"\nSame top route for every engine and format: {len(tops) == 1} ({'; '.join(tops)})")
    for scale in scales:
        ratio = sizes[(scale, "csv")] / sizes[(scale, "parquet")]
        print(f"Size x{scale}: CSV {sizes[(scale, 'csv')]:,} B / Parquet {sizes[(scale, 'parquet')]:,} B "
              f"(Parquet {ratio:.1f} times smaller)")
    print(f"\nWritten: {cfg.processed(common.BENCHMARK_FILE)}")
    print(f"Written: {evidence}")


if __name__ == "__main__":
    main()
