# Data quality report

Dataset: *Régularité mensuelle TGV par liaisons* (monthly TGV punctuality by route, SNCF Voyageurs, AQST data,
ODbL license), file `regularite-mensuelle-tgv-aqst.csv` downloaded on 2026-12-09: 2,909,439 bytes,
12,907 rows, 26 columns, from 2018-01 to 2026-09, SHA-256 `f04ac89b…0fde26`.

Every figure below is produced by `src/02_clean.py` and stored in `processed/quality/quality_checks.json`
(counts and 3 real examples per check). Figures are given for the whole file and for the **scope of the
question** (National service, 2018-01 to 2025-12, 10,358 rows). Station names and comments are quoted as they
appear in the source, in French.

## 1. File format

| Problem | Real finding | Treatment |
|---|---|---|
| Separator and encoding | `;` separator, UTF-8 **with BOM** (`EF BB BF`) | explicit `delim=';'`, BOM ignored (`utf-8-sig` on the pandas side) |
| Headers | French labels with accents, apostrophes, `>` and parentheses, for example `Retard moyen trains en retard > 15 (si liaison concurrencée par vol)` | renamed to English snake_case names (`avg_delay_late_over_15_min`…); the script stops if the schema changes |
| Multi-line fields | **351 rows** whose comment contains line breaks inside quotes, for example ANGOULEME → PARIS MONTPARNASSE, 2018-01: *"Ce mois-ci, l'OD a été touchée par les incidents suivants :⏎Le 1er : Tempête Carmen…"* (storm). The file has 15,425 physical lines for 12,907 records | CSV parser that honors quotes; line breaks replaced by ` \| ` in silver |
| Empty columns | `cancellation_comment` and `departure_delay_comment` are empty on all **12,907 rows** | columns dropped |
| Dates | month stored as `YYYY-MM` text | converted to `DATE` (first day of the month), `year` column added |
| Floats | about **5,050 values** carry binary representation artifacts, for example `3.485863636363634` or `3.5108294931000006` | none: read as `DOUBLE`, no effect on the results |

Types are checked: **0 conversion failure** (19 numeric columns and the month) and **0 missing value** outside
the comment columns.

## 2. Duplicates

- **0 exact duplicate** and **0 duplicate** on the key `(month, service, departure_station, arrival_station)`.
- False duplicates: on the key `(month, departure_station, arrival_station)` without the service, there are
  **42 pairs** (2025-07 to 2025-09), for example BELLEGARDE (AIN) → PARIS LYON 2025-07: 231 planned trains in
  the *International* service and 22 in the *National* service. These are two distinct offers: the service is
  part of the key, and these rows are not removed.

## 3. Inconsistent or aberrant values

| Check | Real example | Rows (file) | Rows (scope) | Treatment |
|---|---|---:|---:|---|
| No train ran (planned − cancelled ≤ 0) | PARIS NORD → DOUAI, 2020-04: 0 planned, 12 cancelled, journey time 0 min (lockdown) | 73 | 46 | excluded from the metric (division by zero) |
| More cancelled than planned trains | FRANCFORT → PARIS EST, 2020-04: 0 planned, 12 cancelled | 63 | 46 | (included in the previous row) |
| More trains late > 15 min than trains that ran | STRASBOURG → PARIS EST, 2020-04: 41 planned, 38 cancelled (3 ran), 4 late > 15 min | 2 | 1 | excluded from the metric |
| More trains late > 15 min than trains late on arrival, although that threshold is at most 15 min | GRENOBLE → PARIS LYON, 2018-01: 23 trains late on arrival, but 25 late > 15 min | 31 | 19 | excluded from the metric |
| **Negative** number of trains late > 30 min | LYON PART DIEU → LILLE, 2025-01: −44 (with 64 trains > 15 min and 21 > 60 min) | 43 | 39 | set to `NULL` |
| More trains late > 60 min than > 30 min | BARCELONA → PARIS LYON, 2025-01: 0 train > 30 min, 7 > 60 min | 311 | 275 | flagged (columns not used) |
| The 6 causes do not sum to 100 % (± 1) although trains were late | PARIS MONTPARNASSE → LAVAL, 2026-06: sum 84.6 %; BARCELONA → PARIS LYON, 2018-05: 12 late trains, every cause at 0 | 89 | 7 | excluded from the cause shares only |
| Copied value: average delay of trains > 15 min = average delay of all trains | FRANCFORT → PARIS EST, 2018-01: `6.438984674` in both columns (National until 2020-11, International until 2025-02) | 2,135 | 1,804 | set to `NULL` |
| Aberrant average delay | STRASBOURG → NANTES, 2019-12: average arrival delay of all trains **−472.6 min** (almost 8 h early); NIMES → PARIS LYON, 2019-11: average delay *of the late trains* −40.1 min | 18 | 12 | flagged (`flag_aberrant_mean_delay`), columns not used |
| Journey time of 0 min or above 10 h | STRASBOURG → NANTES, 2019-12: 786 min (13 h 06); 0 min for the rows where no train ran | 74 | 47 | flagged |

The aberrant average delays are concentrated in October-December 2019, during the strikes against the pension
reform. They are kept in silver, but flagged.

## 4. Doubtful reference values

- The "station" `ITALIE` (Italy) appears in **202 rows** (International service): it is a country, not a
  station.
- BARCELONA ↔ PARIS LYON is listed in the **National** service (12 rows per direction), 3 months of which are in
  the scope. Both routes have fewer than 48 valid months and are therefore not ranked.
- Coverage is uneven: out of 116 national routes, 104 are present for all 96 months and 9 have fewer than
  48 months (3 to 13 months, for example the routes from PARIS VAUGIRARD).

## 5. Rules applied and impact on the answer

1. A row is **valid for the metric** if at least one train ran, if the trains late > 15 min do not exceed the
   trains that ran, and if they do not exceed the trains late on arrival. This rule excludes **65 rows of the
   scope** (0.6 %).
2. The cause shares are weighted by the number of trains late on arrival in each month. Months whose causes do
   not sum to 100 % (± 1) are left out of them.
3. A route is ranked only if it has at least **48 valid months** out of 96: 107 routes are ranked.
4. Nothing is deleted from silver, which keeps the 12,907 rows: problems are marked by `flag_*` and `fix_*`
   columns, and the `valid_for_metric` column marks the rows kept.

**Sensitivity:** without any exclusion (only "at least one train ran"), the top 5 is identical and only the
rate of LYON PART DIEU → LILLE changes (21.75 % instead of 21.79 %). With a threshold of 24 or 72 months, the
top 5 does not change either. With a threshold of 96 months it changes: four of the five leading routes have
95 valid months. Three of them lose April 2020, when no train ran; LYON PART DIEU → LILLE loses May 2020, whose
delay counts are inconsistent. MACON LOCHE → PARIS LYON is the only route of the top 5 complete over 96 months.
