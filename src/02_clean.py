"""02 - Clean the raw data (bronze -> silver) with DuckDB and measure its quality.

Input : raw/regularite-mensuelle-tgv-aqst.csv (S3 in ONYXIA mode, data/ in LOCAL mode)
Output: processed/silver/regularite_tgv_clean.parquet
        processed/quality/quality_checks.json (counts and real examples of every problem)
Idempotent: the outputs are overwritten on every run.
"""

import sys

import common

KEY = ["mois", "service", "gare_depart", "gare_arrivee"]
IN_SCOPE = (
    f"service = '{common.SERVICE}' AND mois BETWEEN DATE '{common.PERIOD_START}' AND DATE '{common.PERIOD_END}'"
)
CAUSE_SUM = " + ".join(f"coalesce({c}, 0)" for c in common.CAUSE_COLUMNS)
ABERRANT_MEAN = (
    f"(retard_moyen_arrivee < 0 OR retard_moyen_depart < 0 OR retard_moyen_trains_retard_sup15 < 0 "
    f"OR retard_moyen_tous_trains_arrivee < {common.ABERRANT_MEAN_DELAY} "
    f"OR retard_moyen_tous_trains_depart < {common.ABERRANT_MEAN_DELAY})"
)

# (id, description, SQL condition on the typed table, columns shown in the examples, action taken)
CHECKS = [
    ("sans_circulation",
     "Aucun train n'a circulé (circulations prévues - annulations <= 0)",
     "nb_train_prevu - nb_annulation <= 0",
     ["nb_train_prevu", "nb_annulation", "duree_moyenne"],
     "ligne exclue de la métrique (division par zéro)"),
    ("annulations_sup_prevues",
     "Plus de trains annulés que de trains prévus",
     "nb_annulation > nb_train_prevu",
     ["nb_train_prevu", "nb_annulation"],
     "ligne exclue de la métrique (incluse dans sans_circulation)"),
    ("retard15_sup_circulations",
     "Plus de trains en retard > 15 min que de trains ayant circulé",
     "nb_train_prevu - nb_annulation > 0 AND nb_train_retard_sup_15 > nb_train_prevu - nb_annulation",
     ["nb_train_prevu", "nb_annulation", "nb_train_retard_sup_15"],
     "ligne exclue de la métrique"),
    ("retard15_sup_retard_arrivee",
     "Plus de trains en retard > 15 min que de trains en retard à l'arrivée (seuil 5/10/15 min, donc <= 15 min)",
     "nb_train_prevu - nb_annulation > 0 AND nb_train_retard_sup_15 > nb_train_retard_arrivee",
     ["nb_train_retard_arrivee", "nb_train_retard_sup_15"],
     "ligne exclue de la métrique"),
    ("retard30_negatif",
     "Nombre de trains en retard > 30 min négatif",
     "nb_train_retard_sup_30 < 0",
     ["nb_train_retard_sup_15", "nb_train_retard_sup_30", "nb_train_retard_sup_60"],
     "valeur remplacée par NULL (colonne non utilisée par la métrique)"),
    ("retard60_sup_retard30",
     "Plus de trains en retard > 60 min que > 30 min",
     "nb_train_retard_sup_30 >= 0 AND nb_train_retard_sup_60 > nb_train_retard_sup_30",
     ["nb_train_retard_sup_30", "nb_train_retard_sup_60"],
     "signalé (colonnes non utilisées par la métrique)"),
    ("causes_incompletes",
     f"Somme des 6 pourcentages de causes différente de 100 (+/- {common.CAUSE_SUM_TOLERANCE}) alors qu'il y a des retards",
     f"nb_train_retard_arrivee > 0 AND abs({CAUSE_SUM} - 100) > {common.CAUSE_SUM_TOLERANCE}",
     ["nb_train_retard_arrivee", *common.CAUSE_COLUMNS],
     "ligne exclue du calcul des parts de causes uniquement"),
    ("retard15_moyen_copie",
     "Retard moyen des trains > 15 min identique au retard moyen de tous les trains (valeur recopiée)",
     "retard_moyen_trains_retard_sup15 = retard_moyen_tous_trains_arrivee",
     ["retard_moyen_trains_retard_sup15", "retard_moyen_tous_trains_arrivee"],
     "valeur remplacée par NULL"),
    ("retard_moyen_aberrant",
     f"Retard moyen négatif pour des trains en retard, ou avance moyenne de plus de {-common.ABERRANT_MEAN_DELAY:.0f} min",
     ABERRANT_MEAN,
     ["duree_moyenne", "retard_moyen_depart", "retard_moyen_arrivee", "retard_moyen_trains_retard_sup15",
      "retard_moyen_tous_trains_arrivee", "retard_moyen_tous_trains_depart"],
     "signalé (flag_retard_moyen_aberrant), colonnes non utilisées par la métrique"),
    ("duree_aberrante",
     f"Durée moyenne du trajet nulle ou supérieure à {common.MAX_DURATION_MIN} min",
     f"duree_moyenne = 0 OR duree_moyenne > {common.MAX_DURATION_MIN}",
     ["duree_moyenne", "nb_train_prevu"],
     "signalé ; les durées nulles correspondent aux lignes sans circulation"),
    ("commentaire_multiligne",
     "Commentaire contenant des retours à la ligne dans un champ CSV",
     "contains(commentaires_retard_arrivee, chr(10))",
     ["commentaires_retard_arrivee"],
     "retours à la ligne remplacés par ' | '"),
]


def sql_str(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def ident(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def main() -> None:
    args = common.parse_args(__doc__.splitlines()[0])
    cfg = common.Config.from_mode(args.mode)
    common.banner("02_clean.py", cfg)
    con = common.duckdb_connect(cfg)

    src = cfg.raw(common.RAW_FILE)
    print(f"Lecture des données brutes : {src}")
    # Every field is read as text: the types are controlled below, and multi-line quoted fields are accepted
    con.execute(
        f"CREATE TABLE bronze AS SELECT * FROM read_csv({sql_str(src)}, delim=';', header=true, "
        "quote='\"', escape='\"', all_varchar=true)"
    )
    raw_columns = [row[0] for row in con.execute("DESCRIBE bronze").fetchall()]
    if set(raw_columns) != set(common.COLUMNS):
        sys.exit(
            "ERREUR: schéma inattendu. Manquantes: "
            f"{sorted(set(common.COLUMNS) - set(raw_columns))}, en trop: {sorted(set(raw_columns) - set(common.COLUMNS))}"
        )
    raw_rows = con.execute("SELECT count(*) FROM bronze").fetchone()[0]
    print(f"Lignes brutes : {raw_rows}, colonnes : {len(raw_columns)}")

    # ---- Typing and renaming ------------------------------------------------------------------
    select, cast_failures = [], {}
    for label, name in common.COLUMNS.items():
        if name == "date":
            select.append(f"CAST(try_strptime({ident(label)}, '%Y-%m') AS DATE) AS mois")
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
    names[0] = "mois"
    nulls = {
        name: con.execute(f"SELECT count(*) FROM typed WHERE {name} IS NULL").fetchone()[0] for name in names
    }
    empty_columns = [name for name, count in nulls.items() if count == raw_rows]
    exact_duplicates = raw_rows - con.execute("SELECT count(*) FROM (SELECT DISTINCT * FROM typed)").fetchone()[0]
    key_duplicates = con.execute(
        f"SELECT coalesce(sum(n - 1), 0) FROM (SELECT count(*) n FROM typed GROUP BY {', '.join(KEY)} HAVING n > 1)"
    ).fetchone()[0]
    pseudo_duplicates = con.execute(
        "SELECT count(*) FROM (SELECT mois, gare_depart, gare_arrivee FROM typed "
        "GROUP BY ALL HAVING count(DISTINCT service) > 1)"
    ).fetchone()[0]
    scope_rows = con.execute(f"SELECT count(*) FROM typed WHERE {IN_SCOPE}").fetchone()[0]

    checks = []
    for check_id, description, condition, columns, action in CHECKS:
        total = con.execute(f"SELECT count(*) FROM typed WHERE {condition}").fetchone()[0]
        in_scope = con.execute(f"SELECT count(*) FROM typed WHERE ({condition}) AND {IN_SCOPE}").fetchone()[0]
        examples = (
            con.execute(
                f"SELECT strftime(mois, '%Y-%m') AS mois, service, gare_depart, gare_arrivee, {', '.join(columns)} "
                f"FROM typed WHERE {condition} ORDER BY mois, service, gare_depart, gare_arrivee LIMIT 3"
            ).df().to_dict("records")
        )
        checks.append({
            "id": check_id, "description": description, "lignes": total, "lignes_perimetre": in_scope,
            "action": action, "exemples": examples,
        })

    # ---- Silver: dedup, corrections, flags ----------------------------------------------------
    con.execute(f"""
        CREATE TABLE silver AS
        WITH dedup AS (
            SELECT DISTINCT * FROM typed
        ), unique_key AS (
            SELECT * FROM dedup
            QUALIFY row_number() OVER (PARTITION BY {', '.join(KEY)} ORDER BY nb_train_prevu DESC) = 1
        )
        SELECT
            mois,
            CAST(year(mois) AS INTEGER) AS annee,
            service,
            upper(trim(gare_depart)) AS gare_depart,
            upper(trim(gare_arrivee)) AS gare_arrivee,
            duree_moyenne,
            nb_train_prevu,
            nb_annulation,
            nb_train_prevu - nb_annulation AS nb_train_circule,
            nb_train_depart_retard,
            retard_moyen_depart,
            retard_moyen_tous_trains_depart,
            nb_train_retard_arrivee,
            retard_moyen_arrivee,
            retard_moyen_tous_trains_arrivee,
            nb_train_retard_sup_15,
            CASE WHEN retard_moyen_trains_retard_sup15 = retard_moyen_tous_trains_arrivee THEN NULL
                 ELSE retard_moyen_trains_retard_sup15 END AS retard_moyen_trains_retard_sup15,
            CASE WHEN nb_train_retard_sup_30 < 0 THEN NULL ELSE nb_train_retard_sup_30 END AS nb_train_retard_sup_30,
            nb_train_retard_sup_60,
            {', '.join(common.CAUSE_COLUMNS)},
            {CAUSE_SUM} AS somme_prct_causes,
            replace(replace(commentaires_retard_arrivee, chr(13), ''), chr(10), ' | ') AS commentaire_retard_arrivee,
            coalesce(nb_train_prevu - nb_annulation <= 0, true) AS flag_sans_circulation,
            coalesce(nb_train_prevu - nb_annulation > 0
                AND (nb_train_retard_sup_15 > nb_train_prevu - nb_annulation
                     OR nb_train_retard_sup_15 > nb_train_retard_arrivee), true) AS flag_retard15_incoherent,
            coalesce(nb_train_retard_arrivee > 0
                AND abs({CAUSE_SUM} - 100) > {common.CAUSE_SUM_TOLERANCE}, false) AS flag_causes_incompletes,
            coalesce({ABERRANT_MEAN}, false) AS flag_retard_moyen_aberrant,
            coalesce(nb_train_retard_sup_30 < 0, false) AS corr_retard30_negatif_mis_a_null,
            coalesce(retard_moyen_trains_retard_sup15 = retard_moyen_tous_trains_arrivee, false)
                AS corr_retard15_moyen_copie_mis_a_null,
            coalesce(nb_train_prevu - nb_annulation > 0
                AND nb_train_retard_sup_15 <= nb_train_prevu - nb_annulation
                AND nb_train_retard_sup_15 <= nb_train_retard_arrivee, false) AS valide_metrique
        FROM unique_key
        ORDER BY {', '.join(KEY)}
    """)
    silver_rows = con.execute("SELECT count(*) FROM silver").fetchone()[0]
    flag_counts = con.execute("""
        SELECT count(*) FILTER (valide_metrique) AS valides,
               count(*) FILTER (NOT valide_metrique) AS exclues_metrique,
               count(*) FILTER (flag_causes_incompletes) AS causes_incompletes,
               count(*) FILTER (flag_retard_moyen_aberrant) AS retard_moyen_aberrant
        FROM silver
    """).df().to_dict("records")[0]

    target = cfg.processed(common.SILVER_FILE)
    common.ensure_local_parent(target)
    con.execute(f"COPY silver TO {sql_str(target)} (FORMAT parquet, COMPRESSION zstd)")

    report = {
        "genere_le_utc": common.now_utc().isoformat(timespec="seconds"),
        "source": src,
        "lignes_brutes": raw_rows,
        "colonnes_brutes": len(raw_columns),
        "lignes_perimetre_question": scope_rows,
        "perimetre_question": IN_SCOPE,
        "echecs_de_conversion_par_colonne": cast_failures,
        "valeurs_manquantes_par_colonne": nulls,
        "colonnes_entierement_vides": empty_columns,
        "doublons_exacts": exact_duplicates,
        "doublons_de_cle": key_duplicates,
        "cle": KEY,
        "liaisons_presentes_dans_2_services_le_meme_mois": pseudo_duplicates,
        "controles": checks,
        "silver": {"fichier": target, "lignes": silver_rows, **flag_counts},
    }
    common.write_json(cfg.processed(common.QUALITY_FILE), report)

    print("\nContrôles qualité (fichier entier | périmètre de la question) :")
    print(f"  {'colonnes entièrement vides':42} {', '.join(empty_columns) or 'aucune'}")
    print(f"  {'échecs de conversion de type':42} {sum(cast_failures.values())}")
    print(f"  {'doublons exacts':42} {exact_duplicates}")
    print(f"  {'doublons sur la clé ' + '+'.join(KEY):42} {key_duplicates}")
    print(f"  {'même liaison et même mois dans 2 services':42} {pseudo_duplicates} (pas des doublons)")
    for check in checks:
        print(f"  {check['id']:42} {check['lignes']:>6} | {check['lignes_perimetre']:>6}  -> {check['action']}")
    print(f"\nSilver : {silver_rows} lignes, {flag_counts['valides']} valides pour la métrique, "
          f"{flag_counts['exclues_metrique']} exclues")
    print(f"Écrit : {target}")
    print(f"Écrit : {cfg.processed(common.QUALITY_FILE)}")


if __name__ == "__main__":
    main()
