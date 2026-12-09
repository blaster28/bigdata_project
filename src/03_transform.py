"""03 - Build the final dataset (silver -> gold) with DuckDB.

Question: from 2018 to 2025, which 5 national TGV routes have the highest share of trains arriving more than
15 minutes late (trains late > 15 min / trains that ran), and what is the main cause of delay on each of them?

Output: processed/gold/liaisons_retard15_2018_2025.parquet (+ .csv): one row per national route
        processed/gold/top5_retard15_par_annee.csv: yearly rate of the 5 routes of the ranking
Idempotent: the outputs are overwritten on every run.
"""

import common

CAUSE_LABELS = {
    "prct_cause_externe": "causes externes (météo, obstacles, malveillance, mouvements sociaux...)",
    "prct_cause_infra": "infrastructure (maintenance, travaux)",
    "prct_cause_gestion_trafic": "gestion du trafic",
    "prct_cause_materiel_roulant": "matériel roulant",
    "prct_cause_gestion_gare": "gestion en gare et réutilisation de matériel",
    "prct_cause_prise_en_charge_voyageurs": "prise en compte des voyageurs",
}


def sql_str(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def main() -> None:
    args = common.parse_args(__doc__.splitlines()[0])
    cfg = common.Config.from_mode(args.mode)
    common.banner("03_transform.py", cfg)
    con = common.duckdb_connect(cfg)

    silver = cfg.processed(common.SILVER_FILE)
    print(f"Lecture : {silver}")
    weighted = ",\n            ".join(
        f"sum({c} * nb_train_retard_arrivee) / sum(nb_train_retard_arrivee) AS part_{c.removeprefix('prct_')}"
        for c in common.CAUSE_COLUMNS
    )
    part_columns = [f"part_{c.removeprefix('prct_')}" for c in common.CAUSE_COLUMNS]
    labels = " ".join(
        f"WHEN {sql_str('part_' + c.removeprefix('prct_'))} THEN {sql_str(label)}"
        for c, label in CAUSE_LABELS.items()
    )
    con.execute(f"""
        CREATE TABLE scope AS
        SELECT * FROM read_parquet({sql_str(silver)})
        WHERE service = '{common.SERVICE}'
          AND mois BETWEEN DATE '{common.PERIOD_START}' AND DATE '{common.PERIOD_END}'
    """)
    con.execute(f"""
        CREATE TABLE gold AS
        WITH valid AS (
            SELECT * FROM scope WHERE valide_metrique
        ), agg AS (
            SELECT gare_depart, gare_arrivee,
                   count(*) AS nb_mois_valides,
                   min(mois) AS premier_mois,
                   max(mois) AS dernier_mois,
                   CAST(sum(nb_train_prevu) AS BIGINT) AS trains_prevus,
                   CAST(sum(nb_annulation) AS BIGINT) AS trains_annules,
                   CAST(sum(nb_train_circule) AS BIGINT) AS trains_circules,
                   CAST(sum(nb_train_retard_sup_15) AS BIGINT) AS trains_retard_15,
                   100.0 * sum(nb_train_retard_sup_15) / sum(nb_train_circule) AS taux_retard_15_pct,
                   100.0 * sum(nb_annulation) / sum(nb_train_prevu) AS taux_annulation_pct
            FROM valid
            GROUP BY gare_depart, gare_arrivee
        ), causes AS (
            -- shares of the causes weighted by the number of late trains of each month
            SELECT gare_depart, gare_arrivee,
                   CAST(sum(nb_train_retard_arrivee) AS BIGINT) AS trains_retard_arrivee_causes,
            {weighted}
            FROM valid
            WHERE NOT flag_causes_incompletes AND nb_train_retard_arrivee > 0
            GROUP BY gare_depart, gare_arrivee
        ), causes_long AS (
            UNPIVOT causes ON {', '.join(part_columns)} INTO NAME cause VALUE part
        ), principal AS (
            SELECT gare_depart, gare_arrivee, cause AS cause_principale_code, part AS part_cause_principale_pct
            FROM causes_long
            QUALIFY row_number() OVER (PARTITION BY gare_depart, gare_arrivee ORDER BY part DESC, cause) = 1
        ), joined AS (
            SELECT agg.*,
                   agg.nb_mois_valides >= {common.MIN_MONTHS} AS eligible_classement,
                   causes.trains_retard_arrivee_causes,
                   {', '.join('causes.' + p for p in part_columns)},
                   principal.cause_principale_code,
                   CASE principal.cause_principale_code {labels} END AS cause_principale,
                   principal.part_cause_principale_pct
            FROM agg
            LEFT JOIN causes USING (gare_depart, gare_arrivee)
            LEFT JOIN principal USING (gare_depart, gare_arrivee)
        )
        SELECT
            CASE WHEN eligible_classement THEN row_number() OVER (
                PARTITION BY eligible_classement ORDER BY taux_retard_15_pct DESC, gare_depart, gare_arrivee
            ) END AS rang,
            *
        FROM joined
        ORDER BY rang NULLS LAST, taux_retard_15_pct DESC
    """)
    con.execute(f"""
        CREATE TABLE yearly AS
        SELECT s.annee, g.rang, s.gare_depart, s.gare_arrivee,
               CAST(sum(s.nb_train_circule) AS BIGINT) AS trains_circules,
               CAST(sum(s.nb_train_retard_sup_15) AS BIGINT) AS trains_retard_15,
               100.0 * sum(s.nb_train_retard_sup_15) / sum(s.nb_train_circule) AS taux_retard_15_pct
        FROM scope s JOIN gold g USING (gare_depart, gare_arrivee)
        WHERE s.valide_metrique AND g.rang <= {common.TOP_N}
        GROUP BY ALL
        ORDER BY g.rang, s.annee
    """)

    gold_path = cfg.processed(common.GOLD_FILE)
    common.ensure_local_parent(gold_path)
    con.execute(f"COPY gold TO {sql_str(gold_path)} (FORMAT parquet, COMPRESSION zstd)")
    gold_df = con.execute("SELECT * FROM gold").df()
    common.write_csv(cfg.processed(common.GOLD_CSV_FILE), gold_df)
    common.write_csv(cfg.processed(common.GOLD_YEARLY_FILE), con.execute("SELECT * FROM yearly").df())

    stats = con.execute("""
        SELECT count(*) AS lignes_perimetre,
               count(*) FILTER (NOT valide_metrique) AS lignes_exclues,
               count(DISTINCT (gare_depart, gare_arrivee)) AS liaisons,
               100.0 * sum(nb_train_retard_sup_15) FILTER (valide_metrique)
                     / sum(nb_train_circule) FILTER (valide_metrique) AS taux_moyen_toutes_liaisons
        FROM scope
    """).df().to_dict("records")[0]
    eligible = int(gold_df["eligible_classement"].sum())
    print(f"Périmètre : service {common.SERVICE}, {common.PERIOD_START[:7]} à {common.PERIOD_END[:7]}, "
          f"{stats['lignes_perimetre']} lignes dont {stats['lignes_exclues']} exclues de la métrique")
    print(f"Liaisons : {stats['liaisons']}, classées (>= {common.MIN_MONTHS} mois valides) : {eligible}")
    print(f"Taux moyen de trains en retard > 15 min, toutes liaisons confondues : "
          f"{stats['taux_moyen_toutes_liaisons']:.2f} % (un même train peut compter dans plusieurs liaisons)")

    print(f"\nTop {common.TOP_N} des liaisons TGV nationales, part de trains arrivés avec plus de 15 min de retard :")
    top = gold_df[gold_df["rang"] <= common.TOP_N]
    for row in top.itertuples():
        print(f"  {int(row.rang)}. {row.gare_depart} -> {row.gare_arrivee} : {row.taux_retard_15_pct:.2f} % "
              f"({int(row.trains_retard_15)}/{int(row.trains_circules)} trains, {row.nb_mois_valides} mois) | "
              f"cause principale : {row.cause_principale} ({row.part_cause_principale_pct:.1f} %)")
    print(f"\nÉcrit : {gold_path}")
    print(f"Écrit : {cfg.processed(common.GOLD_CSV_FILE)}")
    print(f"Écrit : {cfg.processed(common.GOLD_YEARLY_FILE)}")


if __name__ == "__main__":
    main()
