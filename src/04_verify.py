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
KEY = ["gare_depart", "gare_arrivee"]
INT_METRICS = ["nb_mois_valides", "trains_prevus", "trains_annules", "trains_circules", "trains_retard_15"]
FLOAT_METRICS = [
    "taux_retard_15_pct", "taux_annulation_pct", "part_cause_principale_pct",
    *[f"part_{c.removeprefix('prct_')}" for c in common.CAUSE_COLUMNS],
]


def pandas_gold(raw_bytes: bytes) -> pd.DataFrame:
    df = pd.read_csv(io.BytesIO(raw_bytes), sep=";", encoding="utf-8-sig", dtype=str, keep_default_na=False)
    df = df.rename(columns=common.COLUMNS)
    for col in common.INT_COLUMNS + common.DOUBLE_COLUMNS:
        df[col] = pd.to_numeric(df[col].replace("", None), errors="coerce")

    # Scope: national service, months 2018-01 to 2025-12 (comparison of "YYYY-MM" strings)
    scope = df[
        (df["service"] == common.SERVICE)
        & (df["date"] >= common.PERIOD_START[:7])
        & (df["date"] <= common.PERIOD_END[:7])
    ].copy()
    scope["circ"] = scope["nb_train_prevu"] - scope["nb_annulation"]
    valid = scope[
        (scope["circ"] > 0)
        & (scope["nb_train_retard_sup_15"] <= scope["circ"])
        & (scope["nb_train_retard_sup_15"] <= scope["nb_train_retard_arrivee"])
    ].copy()

    agg = valid.groupby(KEY).agg(
        nb_mois_valides=("date", "count"),
        trains_prevus=("nb_train_prevu", "sum"),
        trains_annules=("nb_annulation", "sum"),
        trains_circules=("circ", "sum"),
        trains_retard_15=("nb_train_retard_sup_15", "sum"),
    )
    agg["taux_retard_15_pct"] = 100 * agg["trains_retard_15"] / agg["trains_circules"]
    agg["taux_annulation_pct"] = 100 * agg["trains_annules"] / agg["trains_prevus"]

    cause_sum = valid[common.CAUSE_COLUMNS].fillna(0).sum(axis=1)
    with_causes = valid[
        (valid["nb_train_retard_arrivee"] > 0) & ((cause_sum - 100).abs() <= common.CAUSE_SUM_TOLERANCE)
    ]
    parts = {}
    for col in common.CAUSE_COLUMNS:
        weighted = (with_causes[col] * with_causes["nb_train_retard_arrivee"]).groupby(
            [with_causes[k] for k in KEY]).sum()
        weights = with_causes.groupby(KEY)["nb_train_retard_arrivee"].sum()
        parts[f"part_{col.removeprefix('prct_')}"] = weighted / weights
    parts = pd.DataFrame(parts)
    ordered = parts[sorted(parts.columns)]  # same tie-break as the SQL: highest share, then cause name
    parts["cause_principale_code"] = ordered.idxmax(axis=1)
    parts["part_cause_principale_pct"] = ordered.max(axis=1)

    result = agg.join(parts, how="left").reset_index()
    result["eligible_classement"] = result["nb_mois_valides"] >= common.MIN_MONTHS
    ranked = result[result["eligible_classement"]].sort_values(
        ["taux_retard_15_pct", "gare_depart", "gare_arrivee"], ascending=[False, True, True])
    result["rang"] = pd.Series(range(1, len(ranked) + 1), index=ranked.index)
    return result


def main() -> None:
    args = common.parse_args(__doc__.splitlines()[0])
    cfg = common.Config.from_mode(args.mode)
    common.banner("04_verify.py", cfg)

    raw_uri, gold_uri = cfg.raw(common.RAW_FILE), cfg.processed(common.GOLD_FILE)
    print(f"Méthode A (pandas)     : recalcul depuis {raw_uri}")
    print(f"Méthode B (DuckDB SQL) : table finale {gold_uri}")
    expected = pandas_gold(common.read_bytes(raw_uri))
    actual = pd.read_parquet(io.BytesIO(common.read_bytes(gold_uri)))

    merged = expected.merge(actual, on=KEY, how="outer", suffixes=("_pandas", "_duckdb"), indicator=True)
    only_one_side = int((merged["_merge"] != "both").sum())
    rows, failures = [], 0
    for metric in INT_METRICS + FLOAT_METRICS + ["rang", "cause_principale_code"]:
        a, b = merged[f"{metric}_pandas"], merged[f"{metric}_duckdb"]
        for i in merged.index:
            va, vb = a[i], b[i]
            if metric == "cause_principale_code":
                ok, diff = (va == vb) or (pd.isna(va) and pd.isna(vb)), None
            elif pd.isna(va) or pd.isna(vb):
                ok, diff = pd.isna(va) and pd.isna(vb), None
            else:
                diff = abs(float(va) - float(vb))
                ok = diff == 0 if metric in INT_METRICS + ["rang"] else diff <= TOLERANCE
            failures += not ok
            rows.append({
                "gare_depart": merged.at[i, "gare_depart"], "gare_arrivee": merged.at[i, "gare_arrivee"],
                "metrique": metric, "valeur_pandas": va, "valeur_duckdb": vb, "ecart_absolu": diff, "identique": ok,
            })
    report = pd.DataFrame(rows)
    max_diff = report["ecart_absolu"].dropna().max()

    def top(df):
        df = df[df["rang"] <= common.TOP_N].sort_values("rang")
        return [f"{r.gare_depart} -> {r.gare_arrivee}" for r in df.itertuples()]

    top_pandas, top_duckdb = top(expected), top(actual)
    status = "OK" if failures == 0 and only_one_side == 0 and top_pandas == top_duckdb else "ECHEC"
    summary = {
        "verifie_le_utc": common.now_utc().isoformat(timespec="seconds"),
        "statut": status,
        "liaisons_pandas": len(expected),
        "liaisons_duckdb": len(actual),
        "liaisons_presentes_d_un_seul_cote": only_one_side,
        "valeurs_comparees": len(report),
        "valeurs_differentes": failures,
        "ecart_absolu_max": max_diff,
        "tolerance_flottants": TOLERANCE,
        "top5_pandas": top_pandas,
        "top5_duckdb": top_duckdb,
    }
    common.write_csv(cfg.processed(common.VERIFY_FILE), report)
    common.write_json(cfg.processed(common.VERIFY_SUMMARY_FILE), summary)

    print(f"\n{'Rang':<5}{'Liaison':<45}{'pandas (%)':>14}{'DuckDB (%)':>14}{'écart':>11}")
    for rank in range(1, common.TOP_N + 1):
        a = expected[expected["rang"] == rank].iloc[0]
        b = actual[actual["rang"] == rank].iloc[0]
        print(f"{rank:<5}{a.gare_depart + ' -> ' + a.gare_arrivee:<45}{a.taux_retard_15_pct:>14.6f}"
              f"{b.taux_retard_15_pct:>14.6f}{abs(a.taux_retard_15_pct - b.taux_retard_15_pct):>11.1e}")
    print(f"\nLiaisons : pandas {len(expected)}, DuckDB {len(actual)}, d'un seul côté : {only_one_side}")
    print(f"Valeurs comparées : {len(report)}, différentes : {failures}, écart absolu max : {max_diff:.3e}")
    print(f"Top {common.TOP_N} identique : {top_pandas == top_duckdb}")
    print(f"Statut de la vérification : {status}")
    print(f"Écrit : {cfg.processed(common.VERIFY_FILE)}")
    print(f"Écrit : {cfg.processed(common.VERIFY_SUMMARY_FILE)}")
    if status != "OK":
        sys.exit(1)


if __name__ == "__main__":
    main()
