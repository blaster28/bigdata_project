"""02 - Clean the raw data (bronze -> silver) with DuckDB and measure its quality.

Input : raw/regularite-mensuelle-tgv-aqst.csv (S3 in ONYXIA mode, data/ in LOCAL mode)
Output: processed/silver/tgv_punctuality_clean.parquet
        processed/quality/quality_checks.json (counts and real examples of every problem)
Idempotent: the outputs are overwritten on every run.
"""

import sys

import common
from common import sql_str

KEY = ["month", "service", "departure_station", "arrival_station"]
IN_SCOPE = (
    f"service = '{common.SERVICE}' AND month BETWEEN DATE '{common.PERIOD_START}' AND DATE '{common.PERIOD_END}'"
)
CAUSE_SUM = " + ".join(f"coalesce({c}, 0)" for c in common.CAUSE_COLUMNS)
TRAINS_RUN = "planned_trains - cancelled_trains"
ABERRANT_MEAN = (
    f"(avg_arrival_delay_late_min < 0 OR avg_departure_delay_late_min < 0 OR avg_delay_late_over_15_min < 0 "
    f"OR avg_arrival_delay_all_min < {common.ABERRANT_MEAN_DELAY} "
    f"OR avg_departure_delay_all_min < {common.ABERRANT_MEAN_DELAY})"
)

# (id, description, SQL condition on the typed table, columns shown in the examples, action taken)
CHECKS = [
    ("no_train_ran",
     "No train ran (planned trains - cancelled trains <= 0)",
     f"{TRAINS_RUN} <= 0",
     ["planned_trains", "cancelled_trains", "avg_journey_min"],
     "row excluded from the metric (division by zero)"),
    ("cancelled_over_planned",
     "More cancelled trains than planned trains",
     "cancelled_trains > planned_trains",
     ["planned_trains", "cancelled_trains"],
     "row excluded from the metric (included in no_train_ran)"),
    ("late15_over_trains_run",
     "More trains late > 15 min than trains that ran",
     f"{TRAINS_RUN} > 0 AND late_over_15 > {TRAINS_RUN}",
     ["planned_trains", "cancelled_trains", "late_over_15"],
     "row excluded from the metric"),
    ("late15_over_late_arrivals",
     "More trains late > 15 min than trains late on arrival (threshold 5/10/15 min, so at most 15 min)",
     f"{TRAINS_RUN} > 0 AND late_over_15 > late_arrivals",
     ["late_arrivals", "late_over_15"],
     "row excluded from the metric"),
    ("negative_late30",
     "Negative number of trains late > 30 min",
     "late_over_30 < 0",
     ["late_over_15", "late_over_30", "late_over_60"],
     "value set to NULL (column not used by the metric)"),
    ("late60_over_late30",
     "More trains late > 60 min than > 30 min",
     "late_over_30 >= 0 AND late_over_60 > late_over_30",
     ["late_over_30", "late_over_60"],
     "flagged (columns not used by the metric)"),
    ("incomplete_causes",
     f"The 6 cause percentages do not sum to 100 (+/- {common.CAUSE_SUM_TOLERANCE}) although trains were late",
     f"late_arrivals > 0 AND abs({CAUSE_SUM} - 100) > {common.CAUSE_SUM_TOLERANCE}",
     ["late_arrivals", *common.CAUSE_COLUMNS],
     "row excluded from the cause shares only"),
    ("copied_avg_delay15",
     "Average delay of trains late > 15 min equal to the average delay of all trains (copied value)",
     "avg_delay_late_over_15_min = avg_arrival_delay_all_min",
     ["avg_delay_late_over_15_min", "avg_arrival_delay_all_min"],
     "value set to NULL"),
    ("aberrant_mean_delay",
     f"Negative average delay of late trains, or trains more than {-common.ABERRANT_MEAN_DELAY:.0f} min early on average",
     ABERRANT_MEAN,
     ["avg_journey_min", "avg_departure_delay_late_min", "avg_arrival_delay_late_min",
      "avg_delay_late_over_15_min", "avg_arrival_delay_all_min", "avg_departure_delay_all_min"],
     "flagged (flag_aberrant_mean_delay), columns not used by the metric"),
    ("aberrant_duration",
     f"Average journey time of 0 min or above {common.MAX_DURATION_MIN} min",
     f"avg_journey_min = 0 OR avg_journey_min > {common.MAX_DURATION_MIN}",
     ["avg_journey_min", "planned_trains"],
     "flagged; the 0 min durations are the rows where no train ran"),
    ("multiline_comment",
     "Comment containing line breaks inside a CSV field",
     "contains(arrival_delay_comment, chr(10))",
     ["arrival_delay_comment"],
     "line breaks replaced by ' | '"),
]


def ident(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def main() -> None:
    args = common.parse_args(__doc__.splitlines()[0])
    cfg = common.Config.from_mode(args.mode)
    common.banner("02_clean.py", cfg)
    con = common.duckdb_connect(cfg)

    src = cfg.raw(common.RAW_FILE)
    print(f"Reading raw data: {src}")
    # Every field is read as text: the types are controlled below, and multi-line quoted fields are accepted
    con.execute(
        f"CREATE TABLE bronze AS SELECT * FROM read_csv({sql_str(src)}, delim=';', header=true, "
        "quote='\"', escape='\"', all_varchar=true)"
    )
    raw_columns = [row[0] for row in con.execute("DESCRIBE bronze").fetchall()]
    if set(raw_columns) != set(common.COLUMNS):
        sys.exit(
            "ERROR: unexpected schema. Missing: "
            f"{sorted(set(common.COLUMNS) - set(raw_columns))}, extra: {sorted(set(raw_columns) - set(common.COLUMNS))}"
        )
    raw_rows = con.execute("SELECT count(*) FROM bronze").fetchone()[0]
    print(f"Raw rows: {raw_rows}, columns: {len(raw_columns)}")

    # ---- Typing and renaming ------------------------------------------------------------------
    select, cast_failures = [], {}
    for label, name in common.COLUMNS.items():
        if name == "month":
            select.append(f"CAST(try_strptime({ident(label)}, '%Y-%m') AS DATE) AS month")
            check = f"try_strptime({ident(label)}, '%Y-%m')"
        elif name in common.INT_COLUMNS:
            select.append(f"TRY_CAST({ident(label)} AS INTEGER) AS {name}")
            check = f"TRY_CAST({ident(label)} AS INTEGER)"
        elif name in common.DOUBLE_COLUMNS:
            select.append(f"TRY_CAST({ident(label)} AS DOUBLE) AS {name}")
            check = f"TRY_CAST({ident(label)} AS DOUBLE)"
        else:
            select.append(f"{ident(label)} AS {name}")
            continue
        failed = con.execute(
            f"SELECT count(*) FROM bronze WHERE {ident(label)} IS NOT NULL AND {check} IS NULL"
        ).fetchone()[0]
        cast_failures[name] = failed
    con.execute(f"CREATE TABLE typed AS SELECT {', '.join(select)} FROM bronze")

    # ---- Quality measures on the whole file and on the scope of the question --------------------
    names = list(common.COLUMNS.values())
    nulls = {
        name: con.execute(f"SELECT count(*) FROM typed WHERE {name} IS NULL").fetchone()[0] for name in names
    }
    empty_columns = [name for name, count in nulls.items() if count == raw_rows]
    exact_duplicates = raw_rows - con.execute("SELECT count(*) FROM (SELECT DISTINCT * FROM typed)").fetchone()[0]
    key_duplicates = con.execute(
        f"SELECT coalesce(sum(n - 1), 0) FROM (SELECT count(*) n FROM typed GROUP BY {', '.join(KEY)} HAVING n > 1)"
    ).fetchone()[0]
    pseudo_duplicates = con.execute(
        "SELECT count(*) FROM (SELECT month, departure_station, arrival_station FROM typed "
        "GROUP BY ALL HAVING count(DISTINCT service) > 1)"
    ).fetchone()[0]
    scope_rows = con.execute(f"SELECT count(*) FROM typed WHERE {IN_SCOPE}").fetchone()[0]

    checks = []
    for check_id, description, condition, columns, action in CHECKS:
        total = con.execute(f"SELECT count(*) FROM typed WHERE {condition}").fetchone()[0]
        in_scope = con.execute(f"SELECT count(*) FROM typed WHERE ({condition}) AND {IN_SCOPE}").fetchone()[0]
        examples = (
            con.execute(
                f"SELECT strftime(month, '%Y-%m') AS month, service, departure_station, arrival_station, "
                f"{', '.join(columns)} FROM typed WHERE {condition} "
                "ORDER BY month, service, departure_station, arrival_station LIMIT 3"
            ).df().to_dict("records")
        )
        checks.append({
            "id": check_id, "description": description, "rows": total, "scope_rows": in_scope,
            "action": action, "examples": examples,
        })

    # ---- Silver: dedup, corrections, flags ----------------------------------------------------
    con.execute(f"""
        CREATE TABLE silver AS
        WITH dedup AS (
            SELECT DISTINCT * FROM typed
        ), unique_key AS (
            SELECT * FROM dedup
            QUALIFY row_number() OVER (PARTITION BY {', '.join(KEY)} ORDER BY planned_trains DESC) = 1
        )
        SELECT
            month,
            CAST(year(month) AS INTEGER) AS year,
            service,
            upper(trim(departure_station)) AS departure_station,
            upper(trim(arrival_station)) AS arrival_station,
            avg_journey_min,
            planned_trains,
            cancelled_trains,
            {TRAINS_RUN} AS trains_run,
            late_departures,
            avg_departure_delay_late_min,
            avg_departure_delay_all_min,
            late_arrivals,
            avg_arrival_delay_late_min,
            avg_arrival_delay_all_min,
            late_over_15,
            CASE WHEN avg_delay_late_over_15_min = avg_arrival_delay_all_min THEN NULL
                 ELSE avg_delay_late_over_15_min END AS avg_delay_late_over_15_min,
            CASE WHEN late_over_30 < 0 THEN NULL ELSE late_over_30 END AS late_over_30,
            late_over_60,
            {', '.join(common.CAUSE_COLUMNS)},
            {CAUSE_SUM} AS cause_pct_sum,
            replace(replace(arrival_delay_comment, chr(13), ''), chr(10), ' | ') AS arrival_delay_comment,
            coalesce({TRAINS_RUN} <= 0, true) AS flag_no_train_ran,
            coalesce({TRAINS_RUN} > 0
                AND (late_over_15 > {TRAINS_RUN} OR late_over_15 > late_arrivals), true) AS flag_late15_inconsistent,
            coalesce(late_arrivals > 0
                AND abs({CAUSE_SUM} - 100) > {common.CAUSE_SUM_TOLERANCE}, false) AS flag_incomplete_causes,
            coalesce({ABERRANT_MEAN}, false) AS flag_aberrant_mean_delay,
            coalesce(late_over_30 < 0, false) AS fix_negative_late30_set_null,
            coalesce(avg_delay_late_over_15_min = avg_arrival_delay_all_min, false) AS fix_copied_avg_delay15_set_null,
            coalesce({TRAINS_RUN} > 0
                AND late_over_15 <= {TRAINS_RUN}
                AND late_over_15 <= late_arrivals, false) AS valid_for_metric
        FROM unique_key
        ORDER BY {', '.join(KEY)}
    """)
    silver_rows = con.execute("SELECT count(*) FROM silver").fetchone()[0]
    flag_counts = con.execute("""
        SELECT count(*) FILTER (valid_for_metric) AS valid_rows,
               count(*) FILTER (NOT valid_for_metric) AS excluded_from_metric,
               count(*) FILTER (flag_incomplete_causes) AS incomplete_causes,
               count(*) FILTER (flag_aberrant_mean_delay) AS aberrant_mean_delay
        FROM silver
    """).df().to_dict("records")[0]

    target = cfg.processed(common.SILVER_FILE)
    common.ensure_local_parent(target)
    con.execute(f"COPY silver TO {sql_str(target)} (FORMAT parquet, COMPRESSION zstd)")

    report = {
        "generated_at_utc": common.now_utc().isoformat(timespec="seconds"),
        "source": src,
        "raw_rows": raw_rows,
        "raw_columns": len(raw_columns),
        "question_scope_rows": scope_rows,
        "question_scope": IN_SCOPE,
        "cast_failures_by_column": cast_failures,
        "missing_values_by_column": nulls,
        "fully_empty_columns": empty_columns,
        "exact_duplicates": exact_duplicates,
        "key_duplicates": key_duplicates,
        "key": KEY,
        "routes_in_both_services_same_month": pseudo_duplicates,
        "checks": checks,
        "silver": {"file": target, "rows": silver_rows, **flag_counts},
    }
    common.write_json(cfg.processed(common.QUALITY_FILE), report)

    print("\nQuality checks (whole file | question scope):")
    print(f"  {'fully empty columns':42} {', '.join(empty_columns) or 'none'}")
    print(f"  {'type conversion failures':42} {sum(cast_failures.values())}")
    print(f"  {'exact duplicates':42} {exact_duplicates}")
    print(f"  {'duplicates on the key':42} {key_duplicates}  ({' + '.join(KEY)})")
    print(f"  {'same route and month in 2 services':42} {pseudo_duplicates} (not duplicates)")
    for check in checks:
        print(f"  {check['id']:42} {check['rows']:>6} | {check['scope_rows']:>6}  -> {check['action']}")
    print(f"\nSilver: {silver_rows} rows, {flag_counts['valid_rows']} valid for the metric, "
          f"{flag_counts['excluded_from_metric']} excluded")
    print(f"Written: {target}")
    print(f"Written: {cfg.processed(common.QUALITY_FILE)}")


if __name__ == "__main__":
    main()
