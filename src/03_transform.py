"""03 - Build the final dataset (silver -> gold) with DuckDB.

Question: from 2018 to 2025, which 5 national TGV routes have the highest share of trains arriving more than
15 minutes late (trains late > 15 min / trains that ran), and what is the main cause of delay on each of them?

Output: processed/gold/routes_late15_2018_2025.parquet (+ .csv): one row per national route
        processed/gold/top5_late15_by_year.csv: yearly rate of the 5 routes of the ranking
Idempotent: the outputs are overwritten on every run.
"""

import common
from common import sql_str

CAUSE_LABELS = {
    "pct_cause_external": "external causes (weather, obstacles, vandalism, strikes...)",
    "pct_cause_infrastructure": "infrastructure (maintenance, works)",
    "pct_cause_traffic_management": "traffic management",
    "pct_cause_rolling_stock": "rolling stock",
    "pct_cause_station_operations": "station operations and rolling stock reuse",
    "pct_cause_passengers": "passenger handling (crowds, assistance, connections)",
}


def main() -> None:
    args = common.parse_args(__doc__.splitlines()[0])
    cfg = common.Config.from_mode(args.mode)
    common.banner("03_transform.py", cfg)
    con = common.duckdb_connect(cfg)

    silver = cfg.processed(common.SILVER_FILE)
    print(f"Reading: {silver}")
    share_columns = [common.share_column(c) for c in common.CAUSE_COLUMNS]
    weighted = ",\n            ".join(
        f"sum({c} * late_arrivals) / sum(late_arrivals) AS {common.share_column(c)}" for c in common.CAUSE_COLUMNS
    )
    labels = " ".join(
        f"WHEN {sql_str(common.share_column(c))} THEN {sql_str(label)}" for c, label in CAUSE_LABELS.items()
    )
    con.execute(f"""
        CREATE TABLE scope AS
        SELECT * FROM read_parquet({sql_str(silver)})
        WHERE service = '{common.SERVICE}'
          AND month BETWEEN DATE '{common.PERIOD_START}' AND DATE '{common.PERIOD_END}'
    """)
    con.execute(f"""
        CREATE TABLE gold AS
        WITH valid AS (
            SELECT * FROM scope WHERE valid_for_metric
        ), agg AS (
            SELECT departure_station, arrival_station,
                   count(*) AS valid_months,
                   min(month) AS first_month,
                   max(month) AS last_month,
                   CAST(sum(planned_trains) AS BIGINT) AS planned_trains,
                   CAST(sum(cancelled_trains) AS BIGINT) AS cancelled_trains,
                   CAST(sum(trains_run) AS BIGINT) AS trains_run,
                   CAST(sum(late_over_15) AS BIGINT) AS late_over_15,
                   100.0 * sum(late_over_15) / sum(trains_run) AS late15_rate_pct,
                   100.0 * sum(cancelled_trains) / sum(planned_trains) AS cancellation_rate_pct
            FROM valid
            GROUP BY departure_station, arrival_station
        ), causes AS (
            -- shares of the causes weighted by the number of late trains of each month
            SELECT departure_station, arrival_station,
                   CAST(sum(late_arrivals) AS BIGINT) AS late_arrivals_with_causes,
            {weighted}
            FROM valid
            WHERE NOT flag_incomplete_causes AND late_arrivals > 0
            GROUP BY departure_station, arrival_station
        ), causes_long AS (
            UNPIVOT causes ON {', '.join(share_columns)} INTO NAME cause VALUE share
        ), main AS (
            SELECT departure_station, arrival_station, cause AS main_cause_code, share AS main_cause_share_pct
            FROM causes_long
            QUALIFY row_number() OVER (PARTITION BY departure_station, arrival_station ORDER BY share DESC, cause) = 1
        ), joined AS (
            SELECT agg.*,
                   agg.valid_months >= {common.MIN_MONTHS} AS ranked,
                   causes.late_arrivals_with_causes,
                   {', '.join('causes.' + s for s in share_columns)},
                   main.main_cause_code,
                   CASE main.main_cause_code {labels} END AS main_cause,
                   main.main_cause_share_pct
            FROM agg
            LEFT JOIN causes USING (departure_station, arrival_station)
            LEFT JOIN main USING (departure_station, arrival_station)
        )
        SELECT
            CASE WHEN ranked THEN row_number() OVER (
                PARTITION BY ranked ORDER BY late15_rate_pct DESC, departure_station, arrival_station
            ) END AS rank,
            *
        FROM joined
        ORDER BY rank NULLS LAST, late15_rate_pct DESC
    """)
    con.execute(f"""
        CREATE TABLE yearly AS
        SELECT s.year, g.rank, s.departure_station, s.arrival_station,
               CAST(sum(s.trains_run) AS BIGINT) AS trains_run,
               CAST(sum(s.late_over_15) AS BIGINT) AS late_over_15,
               100.0 * sum(s.late_over_15) / sum(s.trains_run) AS late15_rate_pct
        FROM scope s JOIN gold g USING (departure_station, arrival_station)
        WHERE s.valid_for_metric AND g.rank <= {common.TOP_N}
        GROUP BY ALL
        ORDER BY g.rank, s.year
    """)

    gold_path = cfg.processed(common.GOLD_FILE)
    common.ensure_local_parent(gold_path)
    con.execute(f"COPY gold TO {sql_str(gold_path)} (FORMAT parquet, COMPRESSION zstd)")
    gold_df = con.execute("SELECT * FROM gold").df()
    common.write_csv(cfg.processed(common.GOLD_CSV_FILE), gold_df)
    common.write_csv(cfg.processed(common.GOLD_YEARLY_FILE), con.execute("SELECT * FROM yearly").df())

    stats = con.execute("""
        SELECT count(*) AS scope_rows,
               count(*) FILTER (NOT valid_for_metric) AS excluded_rows,
               count(DISTINCT (departure_station, arrival_station)) AS routes,
               100.0 * sum(late_over_15) FILTER (valid_for_metric)
                     / sum(trains_run) FILTER (valid_for_metric) AS pooled_rate
        FROM scope
    """).df().to_dict("records")[0]
    ranked = int(gold_df["ranked"].sum())
    print(f"Scope: {common.SERVICE} service, {common.PERIOD_START[:7]} to {common.PERIOD_END[:7]}, "
          f"{stats['scope_rows']} rows of which {stats['excluded_rows']} excluded from the metric")
    print(f"Routes: {stats['routes']}, ranked (>= {common.MIN_MONTHS} valid months): {ranked}")
    print(f"Share of trains late > 15 min, all routes pooled: {stats['pooled_rate']:.2f} % "
          "(the same train can count in several routes)")

    print(f"\nTop {common.TOP_N} national TGV routes, share of trains arriving more than 15 min late:")
    top = gold_df[gold_df["rank"] <= common.TOP_N]
    for row in top.itertuples():
        print(f"  {int(row.rank)}. {row.departure_station} -> {row.arrival_station}: {row.late15_rate_pct:.2f} % "
              f"({int(row.late_over_15)}/{int(row.trains_run)} trains, {row.valid_months} months) | "
              f"main cause: {row.main_cause} ({row.main_cause_share_pct:.1f} %)")
    print(f"\nWritten: {gold_path}")
    print(f"Written: {cfg.processed(common.GOLD_CSV_FILE)}")
    print(f"Written: {cfg.processed(common.GOLD_YEARLY_FILE)}")


if __name__ == "__main__":
    main()
