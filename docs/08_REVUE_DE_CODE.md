# P05 — Revue de code complète (avant validation finale)

Date : 10/12/2026. Périmètre lu : 15 classes Java, 17 scripts Shell, 5 requêtes SQL, 3 scripts d'intégration Iceberg, 2 scripts de préparation Python, dashboard Streamlit, README, 8 documents techniques, tests JUnit.

Méthode : lecture ligne par ligne, puis vérifications réelles (comptages HDFS, exécution des requêtes, scan complet du corpus brut). Aucun problème n'est cité sans preuve.

---

## 1. Ce qui est correct (vérifié, pas supposé)

| Point contrôlé | Constat |
|---|---|
| MR1 Mapper / Combiner / Reducer | Clé composite `(parent_asin, term)`, combiner = somme associative, réducteur = Σ, valeurs ≤ 0 rejetées et comptées. Invariant `Σ tf_raw = Σ token_count` vérifié sur les deux lots (`diff = 0`). |
| MR2 Mapper / Reducer | Changement de clé produit → terme (indispensable au `df`). `df` = nombre de valeurs reçues = nombre de produits distincts, car MR1 écrit une seule ligne par couple. `N` lu dans le manifeste, `df > N` refusé et compté. |
| MR3 Mapper / Combiner / Reducer | `StatsWritable` n'additionne que des entiers (n, somme des notes, classes) : aucune « moyenne de moyennes ». Contrôles `low+neutral+high = n` et `1 ≤ avg ≤ 5`. Mois sans avis jamais écrit. |
| Formule TF-IDF | `tfidf = (1 + ln tf_raw) × ln((N+1)/(df+1))`, identique au code, au test JUnit, au SQL de contrôle et à l'affichage du dashboard. `Locale.ROOT` utilisé : pas de virgule décimale. |
| Exactitude numérique | 0 `df > N`, 0 score non fini, 0 anomalie de classes sur dev et validation (logs des jobs). |
| Iceberg | 4 tables `format-version 2`, partitions `month` (identité) et `bucket(16, parent_asin)`. Chargement rejouable (`DELETE` du run avant écriture) : rejeu testé, 0 doublon. Comptes table = comptes HDFS. |
| Jointures SQL | `product_dim` est jointe sur `parent_asin` seul (dimension globale `meta_2023`) : correct, commenté. |
| Dashboard | Lit uniquement les Parquet produits par Spark depuis Iceberg. Aucune valeur codée en dur, aucun `user_id`. |
| Tests JUnit | 10 tests : formule TF-IDF (cas de référence, bornes, NaN, non-finitude), classes et moyenne MR3, associativité du combiner, validation des mois / notes / identifiants. |
| Sécurité des données | `user_id` jamais écrit (préparateur), jamais exporté (schémas Spark sans ce champ). |

---

## 2. Problèmes critiques

| ID | Problème | Fichier | Effet | Correction proposée |
|---|---|---|---|---|
| C1 | README obsolète : « le vrai dataset n'est pas encore téléchargé », « étapes 1 et 2 terminées », tableau de documents limité à 00–02 | `README.md` | Un correcteur lit un état faux ; perte directe sur « Documentation / reproductibilité » (10 pts) | Réécrire l'en-tête, le tableau des documents, le tableau des preuves |
| C2 | La checklist de conformité n'a **aucune case cochée** (F01–F11, NF01–NF08, T01–T10) | `docs/00_...md` | Le travail réalisé n'est pas relié aux exigences du PDF | Cocher chaque ligne avec le fichier ou la commande de preuve |
| C3 | Aucun script d'enchaînement MR1 → MR2 → MR3 → Iceberg, et pas de `run_all.sh` | `scripts/` | F11 (« pipeline de démonstration ») n'est pas satisfaite ; les commandes sont recopiées à la main dans le README | Ajouter `scripts/run_gold.sh` et `scripts/run_all.sh`, puis les exécuter réellement |
| C4 | Aucun fichier `benchmarks/run_*.json` : les mesures F10 vivent seulement dans un Markdown | `docs/05` | F10 demande des fichiers de mesures associés aux sorties | Générer deux fichiers JSON (dev, validation) à partir des tailles et durées constatées |
| C5 | `/p05/gold/_runs/<run_id>.json` est décrit dans l'architecture mais n'est jamais écrit | `jobs/`, HDFS | NF07 (traçabilité) repose sur un document qui promet un fichier absent | Écrire ce manifeste depuis `run_gold.sh` (paramètres, N, durées, compteurs, tailles) |

## 3. Problèmes importants

| ID | Problème | Fichier | Effet | Correction |
|---|---|---|---|---|
| I1 | `q5` : colonne `avertissement` morte — `HAVING nb_avis >= {{MIN_AVIS}}` puis `CASE nb_avis < {{MIN_AVIS}}` | `sql/q5_products_with_titles.sql` | La colonne affiche toujours `ok` : elle donne une fausse impression de contrôle | Supprimer la colonne trompeuse et documenter que le filtre est déjà appliqué |
| I2 | `q4` : `CROSS JOIN info` — si le produit n'a pas de ligne dans `product_dim`, la requête renvoie **0 ligne** au lieu du Top-K | `sql/q4_topk_with_titles.sql` | Perte silencieuse de résultat | Passer en `LEFT JOIN` avec `COALESCE(titre, '(titre indisponible)')` |
| I3 | `q3` : `{{ANNEE_MIN}}` est présenté comme « facultatif » mais `run_sql.sh` refuse un marqueur restant | `sql/q3_monthly_trend.sql` | Commande documentée qui échoue | Corriger le commentaire (paramètre obligatoire) et donner la valeur par défaut dans le README |
| I4 | Le donut des classes MR3 et le graphique « distribution des notes » utilisent **tout l'historique**, même quand la période est filtrée | `dashboard/app.py` | Le graphique contredit la période affichée | Recalculer le donut sur la période, et écrire explicitement que la distribution est sur toute la vie du produit |
| I5 | « Meilleur mois » = note maximale sans tenir compte du volume | `dashboard/app.py` | Affiche `2011-07 · note 5,00 · 5 avis` comme meilleur mois : conclusion abusive que le projet interdit | Restreindre aux mois ≥ seuil, et garder un repli explicite si aucun mois ne l'atteint |
| I6 | `selectbox` indexé par **position** dans une liste filtrée | `dashboard/app.py` | Après un changement de seuil / catégorie / recherche, le produit affiché change sans que l'utilisateur l'ait demandé | Indexer par `parent_asin` (valeur stable) et valider la sélection contre les options |
| I7 | `uri = "file://" + dest` et aucun contrôle de sortie vide | `iceberg/export_dashboard.py` | Chemin relatif → écriture invalide ; table vide → export muet | `file://` + `os.path.abspath`, et erreur si un jeu est vide |
| I8 | `int(terms.loc[...].max())` sans garde | `dashboard/app.py` | `ValueError` si un run n'a aucun terme | Tester la valeur avant conversion, repli `—` |
| I9 | Note convertie par `int(round(rating))` | `prep/prepare.py` | 4,5 deviendrait 4 ; règle implicite | Refuser les notes non entières (impact nul : 2 128 605 lignes scannées, 0 note non entière) |
| I10 | `not_selected` compte aussi les avis coupés par `--max-reviews-per-product` | `prep/prepare.py` | Compteurs F02 ambiguës | Compteur dédié `capped` |

## 4. Améliorations recommandées (non bloquantes)

| ID | Point | Fichier |
|---|---|---|
| A1 | `double idf` calculé puis jamais utilisé dans `reduce` | `jobs/.../Mr2Reducer.java` |
| A2 | Un `StatsWritable` alloué par avis (2,1 M objets) | `jobs/.../Mr3Mapper.java` |
| A3 | `short_title` / `product_label` supposent une chaîne et un accès `row["..."]` | `dashboard/data_loader.py` |
| A4 | `run_id` interpolé directement dans le SQL `DELETE` | `iceberg/load_gold.py`, `load_dim.py` |
| A5 | Versions et description du dashboard périmées (Python 3.11, Maven « à installer », 4 pages) | `docs/01_ARCHITECTURE.md` |
| A6 | Commandes de validation recopiées avec `9741` en dur | `README.md` |
| A7 | `grep -vE "WARN..."` peut masquer une vraie erreur | `scripts/run_sql.sh` |
| A8 | `--max-lines` décrémente le compteur de lignes lues | `prep/prepare.py` |

## 5. Exigences non satisfaites avant correction

| Exigence | État réel constaté | Manque |
|---|---|---|
| F01–F07 | Réalisées et mesurées | Cases non cochées dans `docs/00` |
| F08 | 5 requêtes exécutées (plus que les 3 demandées) | Défauts I1, I2, I3 |
| F09 | Dashboard complet et vérifié | I4, I5, I6, I8 |
| F10 | 2 lots mesurés | Fichiers `benchmarks/run_*.json` absents |
| F11 | Commandes dispersées dans le README | `run_all.sh` absent |
| NF07 | Manifestes d'ingestion et de préparation présents | Manifeste de run `_runs/<run_id>.json` absent |

## 6. Ordre de correction retenu

1. SQL (I1, I2, I3), test : exécution des 5 requêtes.
2. Dashboard (I4, I5, I6, I8, A3), test : serveur relancé + captures.
3. Export / chargement (I7, A4), test : export complet + comptes.
4. Java (A1, A2), test : `mvn test` (10 tests) + build du jar.
5. Préparation (I9, I10), test : rejeu du run `demo` et comparaison des compteurs.
6. Reproductibilité (C3, C4, C5), test : `run_all.sh` exécuté de bout en bout.
7. Documentation (C1, C2, A5, A6, A7), test : relecture + liens valides.

---

## 7. Corrections appliquées et tests réellement exécutés

| ID | Correction | Test exécuté | Résultat |
|---|---|---|---|
| I1 | `q5` : colonne `avertissement` morte supprimée | `run_sql.sh q5` | 2 lignes, 8 colonnes, `exit=0` |
| I2 | `q4` : `CROSS JOIN` → `LEFT JOIN` + `COALESCE` | `run_sql.sh q4` | 2 lignes avec titre, `exit=0` |
| I3 | `q3` : `ANNEE_MIN` déclaré obligatoire | `run_sql.sh q3` | 8 lignes, `exit=0` |
| A7 | `run_sql.sh` rend le code de retour de Spark | les 5 requêtes | `exit=0` pour les 5 |
| I4 | Anneau MR3 calculé sur la période affichée | `tests/test_dashboard_apptest.py` | OK |
| I5 | « Meilleur mois » ≥ 20 avis | AppTest : `2011-07` absent | OK (affiche `2021-07 · 4,83 · 23 avis`) |
| I6 | Sélection du produit par identifiant | AppTest : changement de run et de filtres | OK |
| I8 | `N` protégé si aucun terme | AppTest | OK |
| A3 | Libellés tolérants aux titres absents | AppTest (titres réels) | OK |
| I7 | Export : chemin absolu `file://`, erreur si table vide | `scripts/export_dashboard.sh` | 4 exports, 1 fichier par jeu |
| A4 | `run_id` validé avant le `DELETE` | revue de code + exécution des chargements | OK |
| A1/A2 | Java : variable `idf` morte supprimée, `StatsWritable` réutilisé | `mvn test package` | 10 tests, 0 échec, jar reconstruit |
| I9 | Note non entière refusée au lieu d'être arrondie | scan du corpus brut | 2 128 605 lignes, 0 note non entière : aucun impact |
| I10/A8 | Compteur `capped` séparé ; `--max-lines` ne fausse plus le comptage | `run_all.sh` (run `tm`) | compteurs cohérents |
| C3 | `scripts/run_gold.sh`, `scripts/run_all.sh`, `scripts/run_manifest.sh` | `run_all.sh demo 100` puis `run_all.sh tm 50` | pipeline complet `exit=0` |
| C4 | `benchmarks/run_dev.json`, `run_validation.json`, `run_demo.json` | chargement JSON | 3 fichiers valides |
| C5 | Manifeste `/p05/gold/_runs/<run_id>.json` | `run_all.sh` | écrit, contenu vérifié |
| C1 | README réécrit (état réel, 9 documents, pipeline, preuves) | relecture | OK |
| C2 | Checklist F01–F11 / NF / T cochée | relecture | OK |
| A5 | `docs/01` : versions réelles (Python 3.13, Maven 3.9.9), dashboard en une page | relecture | OK |
| A6 | Commandes du README sans `N` codé en dur | relecture | OK |

### Tests d'intégration exécutés

| Test | Commande | Résultat constaté |
|---|---|---|
| Jobs Java | `mvn -f jobs/pom.xml test package` | 10 tests, 0 erreur, 0 échec |
| SQL | 5 requêtes sur `dev` | 5 × `exit=0`, valeurs cohérentes |
| Pipeline complet | `bash scripts/run_all.sh demo 100` | 30 963 avis, 1 055 produits, 3 jobs OK, 3 contrôles Iceberg OK |
| Pipeline complet (après correctif) | `bash scripts/run_all.sh tm 50` | `PIPELINE_EXIT=0`, manifeste écrit, export OK |
| Dashboard | `.venv/Scripts/python.exe tests/test_dashboard_apptest.py` | 6 vérifications OK |
| Export | `bash scripts/export_dashboard.sh` | 4 jeux, comptes de référence retrouvés (11 783 / 219 779 / 91 980 / 24 842) |
| Nettoyage | suppression des runs `demo` et `tm` | tables et HDFS revenus à `dev` + `validation` |

### Ce qui n'a pas pu être vérifié en navigateur

Le panneau de prévisualisation a cessé de transmettre les clics (session WebSocket bloquée), même après redémarrage du serveur. Les interactions du dashboard ont donc été vérifiées par `AppTest`, qui exécute le même `app.py` avec les mêmes données, et non par clic réel. Les captures de `docs/preuves/` datent d'avant les corrections : les libellés « sur la période affichée » et « meilleur mois » n'y apparaissent pas.

### Reste à faire

- Refaire les captures grand écran (accueil et tendances). Une capture après corrections existe (`docs/preuves/dashboard_4_apres_revue.png`), mais la fenêtre était étroite : la barre latérale recouvre le contenu.
- Optionnel : page « qualité des données » ou comparaison de deux normalisations (PDF §11).
