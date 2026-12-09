# Rapport, projet Big Data : régularité des TGV par liaison

**LIN Johan, HUBERT Alexis**, ECE ING4, groupe Gr03. Dépôt : <https://github.com/<compte-github>/bigdata_project>

> Brouillon. Les colonnes « Onyxia » et les références de captures seront complétées après l'exécution sur
> Onyxia.

## 1. Problème

De 2018 à 2025, quelles sont les **5 liaisons TGV nationales** où la part de trains arrivés avec **plus de
15 minutes de retard** est la plus forte ? Quelle est la **cause de retard principale** sur chacune ? La
métrique vaut Σ trains en retard > 15 min / Σ trains ayant circulé (prévus − annulés), calculée par liaison
orientée (A → B ≠ B → A). Seules les liaisons avec au moins 48 mois valides sur 96 sont classées. Le résultat
est vérifiable : chaque valeur est recalculée par une seconde méthode indépendante (section 5).

## 2. Dataset : justification et description

- **Source :** *Régularité mensuelle TGV par liaisons*, SNCF Voyageurs (données AQST), publiée sur
  data.sncf.com et référencée sur data.gouv.fr. **Licence ODbL 1.0.** Téléchargé le 2026-12-09.
- **Taille :** 2 909 439 octets (2,91 Mo), un seul CSV (`;`, UTF-8 avec BOM) : 12 907 lignes, 26 colonnes,
  130 liaisons (116 nationales), de 2018-01 à 2026-09.
- **Pourquoi ce jeu :** données publiques et officielles, différentes de celles des TP. La taille respecte
  la contrainte de 1 à 5 Mo. La question donne un classement chiffré, facile à vérifier. Les données ont de
  vrais défauts (section 4), ce qui justifie une couche de nettoyage.

| Colonne (nom API) | Type | Rôle |
|---|---|---|
| `date` | texte `YYYY-MM` | mois, converti en `DATE` |
| `service` | texte | `National` / `International` (fait partie de la clé) |
| `gare_depart`, `gare_arrivee` | texte | liaison orientée |
| `nb_train_prevu`, `nb_annulation` | entier | dénominateur : trains ayant circulé = prévus − annulés |
| `nb_train_retard_arrivee` | entier | trains en retard à l'arrivée (seuil de 5, 10 ou 15 min selon la durée du trajet) |
| `nb_train_retard_sup_15` (`_30`, `_60`) | entier | numérateur : trains en retard > 15 min |
| `prct_cause_*` (×6) | réel | part des trains en retard par cause : externe, infrastructure, gestion du trafic, matériel roulant, gestion en gare, voyageurs |
| `retard_moyen_*` (×5), `duree_moyenne`, 3 commentaires | réel / texte | contexte, non utilisés dans la métrique |

## 3. Pipeline et choix techniques

```mermaid
flowchart LR
  SRC[data.sncf.com<br/>CSV 2,91 Mo] -->|00_download<br/>contrôle taille + SHA-256| L[data/raw/]
  L -->|01_upload_raw_s3<br/>boto3, md5 = ETag ?| RAW[(S3 raw/)]
  RAW -->|02_clean<br/>DuckDB| SIL[(processed/silver<br/>Parquet + quality JSON)]
  SIL -->|03_transform<br/>DuckDB SQL| GOLD[(processed/gold<br/>116 liaisons classées)]
  RAW -->|04_verify<br/>pandas| CHK{comparaison<br/>1 856 valeurs}
  GOLD --> CHK
  SIL -->|05_benchmark| BEN[(processed/benchmark<br/>DuckDB / PySpark / pandas<br/>CSV / Parquet, x1 / x10)]
```

- **Deux environnements, un seul code :** `--mode` ou `PIPELINE_MODE` vaut `LOCAL` (fichiers dans `data/`)
  ou `ONYXIA` (S3 `s3://<bucket>/bigdata_project/{raw,processed}/`). Les identifiants viennent uniquement des
  variables `AWS_*`. DuckDB reçoit un secret S3 temporaire, Spark la configuration S3A avec
  `TemporaryAWSCredentialsProvider`, comme dans les TP. Chaque script affiche d'abord la date, le namespace
  Kubernetes et le pod.
- **Idempotence :** l'envoi compare le md5 local à l'ETag S3, les sorties sont réécrites, et
  `src/run_pipeline.sh` relance tout. Un Job Kubernetes (`k8s/job-pipeline.yaml`) exécute les étapes 00 à 04
  dans le cluster.
- **Moteur retenu : DuckDB.** Le benchmark (tableau ci-dessous) compare la même agrégation (filtre du
  périmètre, regroupement par liaison, collecte du résultat) sur le même contenu, 5 mesures par cas, médiane
  en secondes. Les 3 moteurs × 2 formats × 2 échelles trouvent la même liaison en tête.

| Échelle / format | DuckDB (PC) | pandas (PC) | PySpark (PC) | DuckDB (Onyxia) | pandas (Onyxia) | PySpark (Onyxia) |
|---|---:|---:|---:|---:|---:|---:|
| ×1 CSV (3,28 Mo) | 0,143 | 0,039 | 0,378 | *à compléter* | | |
| ×1 Parquet (0,78 Mo) | **0,006** | 0,019 | 0,298 | | | |
| ×10 CSV (32,8 Mo) | 0,225 | 0,196 | 0,355 | | | |
| ×10 Parquet (2,2 Mo) | **0,012** | 0,061 | 0,267 | | | |
| Démarrage de la session Spark | | | 6,9 | | | |

*PC : Windows 11, 12 cœurs logiques, Java 21, fichiers locaux. Fichier : `evidence/benchmark_local.csv`.
Onyxia : lecture depuis S3, `evidence/benchmark_onyxia.csv`.*

- **Format retenu : Parquet** pour silver et gold. Il est 4,2 fois plus petit que le CSV à ×1, et DuckDB le
  lit environ 24 fois plus vite que le CSV (0,006 s contre 0,143 s). Le CSV n'est gardé que pour le brut
  (format de la source) et une copie lisible du gold.
- **Alternatives écartées :**
  - **PySpark** comme moteur principal : il est 50 fois plus lent que DuckDB sur Parquet, avec en plus 7 s de
    démarrage de la JVM, car à 3 Mo le coût fixe d'ordonnancement domine. Il reste dans le benchmark, car son
    temps varie peu de ×1 à ×10, alors que celui de pandas sur CSV est multiplié par 5.
  - **pandas** pour le pipeline : il est rapide sur un petit CSV, mais il charge tout en mémoire. Il sert de
    méthode de vérification indépendante.
  - **dbt** : écarté, pour seulement deux modèles SQL ; les contrôles qualité sont écrits en SQL et
    enregistrés en JSON.
  - **Iceberg, Polaris, Trino** : écartés. Il n'y a qu'une table, ni écritures concurrentes, ni besoin de
    retour en arrière dans l'historique, et le coût de déploiement d'un catalogue et d'un coordinateur ne se
    justifie pas pour 3 Mo.
  - **Apache Hop** : écarté, un pipeline graphique se versionne et se relit moins bien que des scripts.

## 4. Qualité des données et traitements

Le détail est dans `src/quality_report.md`, les mesures dans `processed/quality/quality_checks.json`.
Principaux constats, sur le fichier entier / sur le périmètre :

- **Format :** 351 commentaires sur plusieurs lignes (15 425 lignes physiques pour 12 907 enregistrements),
  BOM, en-têtes accentués, 2 colonnes vides à 100 %. Traitement : parseur CSV, renommage vers les noms de
  l'API, suppression des colonnes vides.
- **Doublons :** aucun sur la clé `(mois, service, départ, arrivée)`. Les 42 « doublons » trouvés sans le
  service sont deux offres distinctes, National et International, et ne sont pas supprimés.
- **Incohérences :**
  - 73 / 46 lignes sans aucun train ayant circulé (avril 2020 ; par exemple PARIS NORD → DOUAI : 0 train prévu,
    12 annulés) ;
  - 31 / 19 lignes avec plus de trains en retard > 15 min que de trains en retard à l'arrivée ;
  - 2 / 1 ligne avec plus de trains en retard > 15 min que de trains ayant circulé.

  Ces lignes sont **exclues de la métrique** : 65 lignes du périmètre, soit 0,6 %.
- **Valeurs impossibles :** 43 nombres négatifs de trains en retard > 30 min, et 2 135 retards moyens
  > 15 min recopiés depuis une autre colonne. Traitement : remplacés par `NULL`. S'y ajoutent 18 retards
  moyens aberrants, jusqu'à −472,6 min sur STRASBOURG → NANTES en décembre 2019 : signalés.
- **Causes :** 89 / 7 lignes dont les causes ne totalisent pas 100 %. Elles sont exclues du seul calcul des
  parts de causes, qui sont pondérées par le nombre de trains en retard.
- **Sensibilité :** sans aucune exclusion, ou avec un seuil de 24 ou de 72 mois, le top 5 est identique.

Le silver garde les 12 907 lignes avec des colonnes `flag_*`, `corr_*` et `valide_metrique` : tout est
traçable.

## 5. Résultats, vérification et limites

| Rang | Liaison | Retard > 15 min | Trains (retard / circulés) | Cause principale (part) | 2ᵉ cause |
|---:|---|---:|---:|---|---|
| 1 | CHAMBERY CHALLES LES EAUX → PARIS LYON | **21,99 %** | 4 236 / 19 261 | gestion du trafic (36,0 %) | externes (28,4 %) |
| 2 | LYON PART DIEU → LILLE | **21,79 %** | 5 617 / 25 778 | gestion du trafic (28,9 %) | externes (18,1 %) |
| 3 | MARSEILLE ST CHARLES → LILLE | **21,71 %** | 3 791 / 17 465 | gestion du trafic (25,0 %) | externes (21,1 %) |
| 4 | ANNECY → PARIS LYON | **20,02 %** | 2 591 / 12 940 | gestion du trafic (32,9 %) | externes (28,2 %) |
| 5 | MACON LOCHE → PARIS LYON | **19,65 %** | 3 964 / 20 174 | gestion du trafic (36,3 %) | externes (25,7 %) |

- **Contexte :** la liaison médiane est à 9,75 % et la moins touchée est REIMS → PARIS EST (4,24 %).
  Sur l'ensemble des liaisons nationales, le taux est de 11,8 % en 2018, 8,0 % en 2020 (moins de trains
  pendant la crise sanitaire) et 10,9 % en 2025.
- **Causes :** la gestion du trafic arrive en tête sur les 5 liaisons, alors que sur les 107 liaisons
  classées la cause principale se répartit entre gestion du trafic (31), matériel roulant (30), causes
  externes (26) et infrastructure (20). Les 5 liaisons empruntent toutes la LGV Sud-Est, la plus chargée.
  C'est une hypothèse cohérente, que le jeu de données ne permet pas de démontrer.
- **Le sens compte :** PARIS LYON → MACON LOCHE n'est qu'à 7,74 % (rang 73) et PARIS LYON → CHAMBERY à
  12,85 % (rang 31). La médiane des liaisons vers Paris est de 8,90 %, contre 7,79 % depuis Paris : le retard
  s'accumule le long du trajet.
- **Vérification indépendante :** `04_verify.py` relit le CSV **brut** avec pandas, réapplique les règles
  écrites en pandas et compare 16 métriques × 116 liaisons au gold DuckDB. Bilan : **1 856 valeurs, 0
  différence, écart maximal 2,1·10⁻¹⁴**, top 5 identique. Un test avec une valeur volontairement faussée
  fait bien échouer la vérification (code retour 1).
- **Limites :**
  1. Un même TGV compte dans plusieurs liaisons, comme le précise la SNCF. Le taux global de 9,96 % n'est donc
     pas la régularité officielle.
  2. La définition de « retard > 15 min » porte la mention « si liaison concurrencée par vol » et reste
     ambiguë.
  3. Les causes sont des pourcentages mensuels : notre pondération par le nombre de trains en retard est une
     approximation.
  4. Le fichier source est mis à jour chaque mois, et les résultats correspondent au téléchargement du
     2026-12-09 (SHA-256 enregistré).
  5. Le volume ×10 du benchmark est obtenu par réplication des lignes, ce qui rend la compression Parquet
     optimiste.

## 6. Avec un dataset 100 fois plus gros

100 × 2,9 Mo, soit environ 290 Mo et 1,3 million de lignes, cela reste une machine, mais certains choix
changeraient :
1. **Format dès l'ingestion :** convertir le brut en Parquet partitionné par année et par mois dès le
   bronze. Le CSV est le goulot d'étranglement : 15 fois plus volumineux à ×10, et le temps de pandas sur
   CSV est multiplié par 5 de ×1 à ×10.
2. **Traitement incrémental :** la source ajoute un mois par mois. Le plus simple serait une table Iceberg
   partitionnée par mois, avec `MERGE` pour absorber les révisions de la SNCF, et un CronJob Kubernetes
   mensuel au lieu de tout recalculer.
3. **Moteur :** DuckDB suffit encore à 290 Mo, car il traite les données hors mémoire. À partir de quelques
   dizaines de Go, ou avec plusieurs utilisateurs, Spark sur Kubernetes devient pertinent : son coût fixe,
   environ 0,3 s par requête et 7 s de démarrage, devient négligeable, et Trino pourrait servir les requêtes
   interactives.
4. **Vérification :** la méthode pandas, qui charge tout en mémoire, ne tiendrait plus. On comparerait
   DuckDB et Spark, ou pandas sur un échantillon de liaisons.
5. **Transferts S3 :** envoi en plusieurs parties (boto3 `upload_file`) ou `s5cmd` pour de nombreux
   fichiers.

## 7. Captures et dépôt

Captures dans `evidence/` (procédure dans `ONYXIA_RUN.md`) :
- 01 : environnement (date, namespace) ;
- 02 : clonage et installation ;
- 03 : téléchargement ;
- 04 : envoi du brut ;
- 05 : bucket `raw/` ;
- 06 : nettoyage et contrôles qualité ;
- 07 : top 5 ;
- 08 : vérification OK ;
- 09 : benchmark ;
- 10 : bucket `processed/` ;
- 11 : extrait du gold ;
- 12 : relance idempotente ;
- 13 : Job Kubernetes.

Dépôt public : <https://github.com/<compte-github>/bigdata_project>.
