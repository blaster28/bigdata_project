# Rapport de qualité des données

Jeu de données : *Régularité mensuelle TGV par liaisons* (SNCF Voyageurs, données AQST, licence ODbL),
fichier `regularite-mensuelle-tgv-aqst.csv` téléchargé le 2026-12-09 : 2 909 439 octets, 12 907 lignes,
26 colonnes, de 2018-01 à 2026-09, SHA-256 `f04ac89b…0fde26`.

Toutes les mesures ci-dessous sont produites par `src/02_clean.py` et enregistrées dans
`processed/quality/quality_checks.json` (compteurs et 3 exemples réels par contrôle). Les chiffres sont donnés
pour le fichier entier et pour le **périmètre de la question** (service National, 2018-01 à 2025-12,
10 358 lignes).

## 1. Format du fichier

| Problème | Constat réel | Traitement |
|---|---|---|
| Séparateur et encodage | `;` comme séparateur, UTF-8 **avec BOM** (`EF BB BF`) | lecture explicite `delim=';'`, BOM ignoré (`utf-8-sig` côté pandas) |
| En-têtes | libellés français avec accents, apostrophes, `>` et parenthèses, par exemple `Retard moyen trains en retard > 15 (si liaison concurrencée par vol)` | renommage vers les noms officiels de l'API SNCF (`retard_moyen_trains_retard_sup15`…) ; le script s'arrête si le schéma change |
| Champs multilignes | **351 lignes** dont le commentaire contient des retours à la ligne entre guillemets, par exemple ANGOULEME → PARIS MONTPARNASSE, 2018-01 : *« Ce mois-ci, l'OD a été touchée par les incidents suivants :⏎Le 1er : Tempête Carmen… »*. Le fichier fait 15 425 lignes physiques pour 12 907 enregistrements | parseur CSV qui respecte les guillemets ; retours à la ligne remplacés par ` \| ` dans silver |
| Colonnes vides | `commentaire_annulation` et `commentaire_retards_depart` sont vides sur les **12 907 lignes** | colonnes supprimées |
| Dates | mois au format texte `YYYY-MM` | conversion en `DATE` (1er du mois) et ajout de la colonne `annee` |
| Flottants | environ **5 050 valeurs** portent des artefacts binaires, par exemple `3.485863636363634` ou `3.5108294931000006` | aucun : lus en `DOUBLE`, sans effet sur les résultats |

Les types sont contrôlés : **0 échec de conversion** (19 colonnes numériques et la date) et **0 valeur
manquante** hors colonnes de commentaires.

## 2. Doublons

- **0 doublon exact** et **0 doublon** sur la clé `(mois, service, gare_depart, gare_arrivee)`.
- Faux doublons : sur la clé `(mois, gare_depart, gare_arrivee)` sans le service, on trouve **42 paires**
  (2025-07 à 2025-09), par exemple BELLEGARDE (AIN) → PARIS LYON 2025-07 : 231 trains prévus en *International*
  et 22 en *National*. Il s'agit de deux offres distinctes : le service fait partie de la clé, et ces lignes
  ne sont pas supprimées.

## 3. Valeurs incohérentes ou aberrantes

| Contrôle | Exemple réel | Lignes (fichier) | Lignes (périmètre) | Traitement |
|---|---|---:|---:|---|
| Aucun train n'a circulé (prévus − annulés ≤ 0) | PARIS NORD → DOUAI, 2020-04 : 0 prévu, 12 annulés, durée 0 min (confinement) | 73 | 46 | exclue de la métrique (division par zéro) |
| Plus d'annulés que de prévus | FRANCFORT → PARIS EST, 2020-04 : 0 prévu, 12 annulés | 63 | 46 | (inclus dans la ligne précédente) |
| Trains en retard > 15 min plus nombreux que les trains ayant circulé | STRASBOURG → PARIS EST, 2020-04 : 41 prévus, 38 annulés (3 ont circulé), 4 en retard > 15 min | 2 | 1 | exclue de la métrique |
| Retard > 15 min plus fréquent que le retard à l'arrivée, alors que ce seuil vaut au plus 15 min | GRENOBLE → PARIS LYON, 2018-01 : 23 trains en retard à l'arrivée, mais 25 en retard > 15 min | 31 | 19 | exclue de la métrique |
| Nombre de trains en retard > 30 min **négatif** | LYON PART DIEU → LILLE, 2025-01 : −44 (avec 64 trains > 15 min et 21 > 60 min) | 43 | 39 | remplacé par `NULL` |
| Plus de trains > 60 min que > 30 min | BARCELONA → PARIS LYON, 2025-01 : 0 train > 30 min, 7 > 60 min | 311 | 275 | signalé (colonnes non utilisées) |
| Somme des 6 causes ≠ 100 % (± 1) alors qu'il y a des retards | PARIS MONTPARNASSE → LAVAL, 2026-06 : somme 84,6 % ; BARCELONA → PARIS LYON, 2018-05 : 12 trains en retard, toutes causes à 0 | 89 | 7 | exclue du calcul des parts de causes seulement |
| Valeur recopiée : retard moyen des trains > 15 min = retard moyen de tous les trains | FRANCFORT → PARIS EST, 2018-01 : `6.438984674` dans les deux colonnes (National jusqu'en 2020-11, International jusqu'en 2025-02) | 2 135 | 1 804 | remplacé par `NULL` |
| Retard moyen aberrant | STRASBOURG → NANTES, 2019-12 : retard moyen de tous les trains à l'arrivée **−472,6 min** (près de 8 h d'avance) ; NIMES → PARIS LYON, 2019-11 : retard moyen *des trains en retard* −40,1 min | 18 | 12 | signalé (`flag_retard_moyen_aberrant`), colonnes non utilisées |
| Durée de trajet nulle ou supérieure à 10 h | STRASBOURG → NANTES, 2019-12 : 786 min (13 h 06) ; durées à 0 pour les lignes sans circulation | 74 | 47 | signalé |

Les retards moyens aberrants se concentrent en octobre-décembre 2019, pendant les grèves contre la réforme des
retraites. Ils sont gardés dans silver, mais signalés.

## 4. Valeurs de référence douteuses

- La « gare » `ITALIE` apparaît dans **202 lignes** (service International) : c'est un pays, pas une gare.
- BARCELONA ↔ PARIS LYON figure dans le service **National** (12 lignes par sens), dont 3 mois dans le
  périmètre. Ces deux liaisons ont moins de 48 mois valides et ne sont donc pas classées.
- La couverture est inégale : sur 116 liaisons nationales, 104 sont présentes les 96 mois et 9 ont moins de
  48 mois (de 3 à 13 mois, par exemple les liaisons depuis PARIS VAUGIRARD).

## 5. Règles retenues et impact sur la réponse

1. Une ligne est **valide pour la métrique** si au moins un train a circulé, si les trains en retard > 15 min
   ne dépassent pas les trains ayant circulé, et s'ils ne dépassent pas les trains en retard à l'arrivée.
   Cette règle exclut **65 lignes du périmètre** (0,6 %).
2. Les parts de causes sont pondérées par le nombre de trains en retard à l'arrivée du mois. Les mois dont
   les causes ne totalisent pas 100 % (± 1) en sont exclus.
3. Une liaison n'est classée que si elle compte au moins **48 mois valides** sur 96 : 107 liaisons classées.
4. Rien n'est supprimé du silver, qui garde les 12 907 lignes : les problèmes y sont marqués par des colonnes
   `flag_*` et `corr_*`, et la colonne `valide_metrique` indique les lignes retenues.

**Sensibilité** : sans aucune exclusion (seulement « au moins un train a circulé »), le top 5 est identique
et seul le taux de LYON PART DIEU → LILLE change (21,75 % au lieu de 21,79 %). Avec un seuil de 24 ou de
72 mois, le top 5 ne change pas non plus. Avec un seuil de 96 mois, il change : quatre des cinq liaisons de
tête ont 95 mois valides. Trois d'entre elles perdent avril 2020, aucun train n'ayant circulé ; LYON PART DIEU → LILLE perd mai 2020, dont les
comptes de retard sont incohérents. MACON LOCHE → PARIS LYON est la seule liaison du top 5 complète
sur 96 mois.
