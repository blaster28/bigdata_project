"""04 - Independent verification of the final dataset: pandas (from the raw CSV) against DuckDB SQL (gold).

The pandas path does not reuse anything from 02/03: it reads the RAW file again, re-applies the same business
rules written in pandas, recomputes every metric, then compares the values with the gold table.
Output: processed/verification/verification_pandas_vs_duckdb.csv (one row per route and metric)
        processed/verification/verification_summary.json
Exit code 1 if a difference exceeds the tolerance.
"""

import io
import sys

import pandas as pd

import common

TOLERANCE = 1e-9
KEY = ["departure_station", "arrival_station"]
INT_METRICS = ["valid_months", "planned_trains", "cancelled_trains", "trains_run", "late_over_15"]
FLOAT_METRICS = [
    "late15_rate_pct", "cancellation_rate_pct", "main_cause_share_pct",
    *[common.share_column(c) for c in common.CAUSE_COLUMNS],
]


def pandas_gold(raw_bytes: bytes) -> pd.DataFrame:
    df = pd.read_csv(io.BytesIO(raw_bytes), sep=";", encoding="utf-8-sig", dtype=str, keep_default_na=False)
    df = df.rename(columns=common.COLUMNS)
    for col in common.INT_COLUMNS + common.DOUBLE_COLUMNS:
        df[col] = pd.to_numeric(df[col].replace("", None), errors="coerce")

    # Scope: national service, months 2018-01 to 2025-12 (comparison of "YYYY-MM" strings)
    scope = df[
        (df["service"] == common.SERVICE)
        & (df["month"] >= common.PERIOD_START[:7])
        & (df["month"] <= common.PERIOD_END[:7])
    ].copy()
    scope["ran"] = scope["planned_trains"] - scope["cancelled_trains"]
    valid = scope[
        (scope["ran"] > 0)
        & (scope["late_over_15"] <= scope["ran"])
        & (scope["late_over_15"] <= scope["late_arrivals"])
    ].copy()

    agg = valid.groupby(KEY).agg(
        valid_months=("month", "count"),
        planned_trains=("planned_trains", "sum"),
        cancelled_trains=("cancelled_trains", "sum"),
        trains_run=("ran", "sum"),
        late_over_15=("late_over_15", "sum"),
    )
    agg["late15_rate_pct"] = 100 * agg["late_over_15"] / agg["trains_run"]
    agg["cancellation_rate_pct"] = 100 * agg["cancelled_trains"] / agg["planned_trains"]

    cause_sum = valid[common.CAUSE_COLUMNS].fillna(0).sum(axis=1)
    with_causes = valid[
        (valid["late_arrivals"] > 0) & ((cause_sum - 100).abs() <= common.CAUSE_SUM_TOLERANCE)
    ]
    shares = {}
    for col in common.CAUSE_COLUMNS:
        weighted = (with_causes[col] * with_causes["late_arrivals"]).groupby(
            [with_causes[k] for k in KEY]).sum()
        weights = with_causes.groupby(KEY)["late_arrivals"].sum()
        shares[common.share_column(col)] = weighted / weights
    shares = pd.DataFrame(shares)
    ordered = shares[sorted(shares.columns)]  # same tie-break as the SQL: highest share, then cause name
    shares["main_cause_code"] = ordered.idxmax(axis=1)
    shares["main_cause_share_pct"] = ordered.max(axis=1)

    result = agg.join(shares, how="left").reset_index()
    result["ranked"] = result["valid_months"] >= common.MIN_MONTHS
    ranked = result[result["ranked"]].sort_values(
        ["late15_rate_pct", "departure_station", "arrival_station"], ascending=[False, True, True])
    result["rank"] = pd.Series(range(1, len(ranked) + 1), index=ranked.index)
    return result


def main() -> None:
    args = common.parse_args(__doc__.splitlines()[0])
    cfg = common.Config.from_mode(args.mode)
    common.banner("04_verify.py", cfg)

    raw_uri, gold_uri = cfg.raw(common.RAW_FILE), cfg.processed(common.GOLD_FILE)
    print(f"Method A (pandas)     : recomputed from {raw_uri}")
    print(f"Method B (DuckDB SQL) : final table {gold_uri}")
    expected = pandas_gold(common.read_bytes(raw_uri))
    actual = pd.read_parquet(io.BytesIO(common.read_bytes(gold_uri)))

    merged = expected.merge(actual, on=KEY, how="outer", suffixes=("_pandas", "_duckdb"), indicator=True)
    only_one_side = int((merged["_merge"] != "both").sum())
    rows, failures = [], 0
    for metric in INT_METRICS + FLOAT_METRICS + ["rank", "main_cause_code"]:
        a, b = merged[f"{metric}_pandas"], merged[f"{metric}_duckdb"]
        for i in merged.index:
            va, vb = a[i], b[i]
            if metric == "main_cause_code":
                ok, diff = (va == vb) or (pd.isna(va) and pd.isna(vb)), None
            elif pd.isna(va) or pd.isna(vb):
                ok, diff = pd.isna(va) and pd.isna(vb), None
            else:
                diff = abs(float(va) - float(vb))
                ok = diff == 0 if metric in INT_METRICS + ["rank"] else diff <= TOLERANCE
            failures += not ok
            rows.append({
                "departure_station": merged.at[i, "departure_station"],
                "arrival_station": merged.at[i, "arrival_station"],
                "metric": metric, "pandas_value": va, "duckdb_value": vb, "abs_difference": diff, "identical": ok,
            })
    report = pd.DataFrame(rows)
    max_diff = report["abs_difference"].dropna().max()

    def top(df):
        df = df[df["rank"] <= common.TOP_N].sort_values("rank")
        return [f"{r.departure_station} -> {r.arrival_station}" for r in df.itertuples()]

    top_pandas, top_duckdb = top(expected), top(actual)
    status = "OK" if failures == 0 and only_one_side == 0 and top_pandas == top_duckdb else "FAILED"
    summary = {
        "verified_at_utc": common.now_utc().isoformat(timespec="seconds"),
        "status": status,
        "routes_pandas": len(expected),
        "routes_duckdb": len(actual),
        "routes_on_one_side_only": only_one_side,
        "compared_values": len(report),
        "different_values": failures,
        "max_abs_difference": max_diff,
        "float_tolerance": TOLERANCE,
        "top5_pandas": top_pandas,
        "top5_duckdb": top_duckdb,
    }
    common.write_csv(cfg.processed(common.VERIFY_FILE), report)
    common.write_json(cfg.processed(common.VERIFY_SUMMARY_FILE), summary)

    print(f"\n{'Rank':<5}{'Route':<45}{'pandas (%)':>14}{'DuckDB (%)':>14}{'diff':>11}")
    for rank in range(1, common.TOP_N + 1):
        a = expected[expected["rank"] == rank].iloc[0]
        b = actual[actual["rank"] == rank].iloc[0]
        print(f"{rank:<5}{a.departure_station + ' -> ' + a.arrival_station:<45}{a.late15_rate_pct:>14.6f}"
              f"{b.late15_rate_pct:>14.6f}{abs(a.late15_rate_pct - b.late15_rate_pct):>11.1e}")
    print(f"\nRoutes: pandas {len(expected)}, DuckDB {len(actual)}, on one side only: {only_one_side}")
    print(f"Compared values: {len(report)}, different: {failures}, max absolute difference: {max_diff:.3e}")
    print(f"Same top {common.TOP_N}: {top_pandas == top_duckdb}")
    print(f"Verification status: {status}")
    print(f"Written: {cfg.processed(common.VERIFY_FILE)}")
    print(f"Written: {cfg.processed(common.VERIFY_SUMMARY_FILE)}")
    if status != "OK":
        sys.exit(1)


if __name__ == "__main__":
    main()
