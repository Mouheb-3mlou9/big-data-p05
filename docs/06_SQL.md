# P05 — Étape 9 : requêtes SQL d'analyse (F08)

Les trois requêtes obligatoires sont dans `sql/`. Elles s'exécutent sur les tables Iceberg avec Spark SQL, via `scripts/run_sql.sh` qui remplace les marqueurs `{{...}}`.

```bash
bash scripts/run_sql.sh sql/q1_topk_terms.sql RUN_ID=dev PRODUIT=B08YBGCNHP TOPK=10
bash scripts/run_sql.sh sql/q2_compare_terms.sql RUN_ID=dev P1=B08YBGCNHP P2=B0C35WFNZF TOPK=15
bash scripts/run_sql.sh sql/q3_monthly_trend.sql RUN_ID=dev PRODUIT=B08YBGCNHP ANNEE_MIN=2022-06
```

| Fichier | Rôle | Paramètres |
|---|---|---|
| `sql/q1_topk_terms.sql` | Top-K des termes caractéristiques d'un produit, tri TF-IDF décroissant avec départage alphabétique | `RUN_ID`, `PRODUIT`, `TOPK` |
| `sql/q2_compare_terms.sql` | Comparaison terme à terme de deux produits, avec statut commun / spécifique | `RUN_ID`, `P1`, `P2`, `TOPK` |
| `sql/q3_monthly_trend.sql` | Série mensuelle : volume, note moyenne, parts 1-2 / 3 / 4-5, variation d'un mois à l'autre | `RUN_ID`, `PRODUIT`, `ANNEE_MIN` |
| `sql/q4_topk_with_titles.sql` | Même Top-K que Q1, avec titre et catégorie du produit (jointure `product_dim`) | `RUN_ID`, `PRODUIT`, `TOPK` |
| `sql/q5_products_with_titles.sql` | Liste des produits d'un run avec titre, volume d'avis et note moyenne (seuil `MIN_AVIS` appliqué par `HAVING`) | `RUN_ID`, `MIN_AVIS`, `LIMITE` |

## 1. Q1 — Top-K des termes (produit B08YBGCNHP, run dev, 7 233 avis)

| rang | terme | tf_raw | df | N | tfidf |
|---|---|---|---|---|---|
| 1 | counterfeit | 61 | 5 | 2 042 | 29,7985 |
| 2 | authentication | 27 | 1 | 2 042 | 29,7660 |
| 3 | 00020b | 51 | 4 | 2 042 | 29,6538 |
| 4 | korea | 26 | 1 | 2 042 | 29,5045 |
| 5 | fake | 86 | 13 | 2 042 | 27,1797 |
| 6 | da29 | 53 | 8 | 2 042 | 26,9636 |
| 7 | authentic | 70 | 12 | 2 042 | 26,5428 |
| 8 | nsf | 63 | 11 | 2 042 | 26,4217 |
| 9 | ansi | 34 | 5 | 2 042 | 26,3906 |
| 10 | haf | 20 | 2 | 2 042 | 26,0664 |

**Vérification manuelle du rang 1** :

```
tfidf = (1 + ln 61) × ln(2043 / 6)
      = 5,1109 × 5,8305
      = 29,7985   -> identique au résultat SQL
```

**Lecture** : ce produit est un filtre à eau. Les termes forts parlent de **contrefaçon** (`counterfeit`, `fake`, `authentic`, `authentication`) et de **compatibilité** (`00020b`, `da29`, `nsf`, `ansi`). `fake` apparaît 86 fois, mais `df = 13` : le terme est moins rare que `authentication` (`df = 1`), donc son poids final est plus faible. Le TF seul ne suffit pas à classer.

## 2. Même produit, run validation (9 741 produits)

| rang | terme | tf_raw | df | N | tfidf |
|---|---|---|---|---|---|
| 1 | authentication | 27 | 2 | 9 741 | 34,7344 |
| 2 | 00020b | 51 | 9 | 9 741 | 33,9389 |
| 3 | da29 | 53 | 21 | 9 741 | 30,2848 |
| 4 | counterfeit | 61 | 26 | 9 741 | 30,0947 |
| 5 | korea | 26 | 8 | 9 741 | 29,7512 |

**Ce que cela prouve** :
- `tf_raw` est **identique** entre les deux runs (61, 27, 51, 26) : le comptage par produit ne dépend pas de l'échantillon.
- `df` et `N` **changent** (df 5 → 26, N 2 042 → 9 741) : l'IDF est relatif au corpus.
- L'ordre du Top-K change. Un Top-K n'a donc de sens qu'avec le run et le N affichés.
- Vérification manuelle : `(1 + ln 61) × ln(9742 / 27) = 5,1109 × 5,8880 = 30,0947` → conforme.

## 3. Q2 — Deux produits du même run (dev, 10 premiers termes)

| terme | tf P1 | tf P2 | tfidf P1 | tfidf P2 | df | statut |
|---|---|---|---|---|---|---|
| cosmo | 0 | 219 | 0,0000 | 44,2701 | 1 | spécifique P2 |
| ductless | 0 | 183 | 0,0000 | 38,7216 | 3 | spécifique P2 |
| hood | 0 | 1 441 | 0,0000 | 30,8616 | 48 | spécifique P2 |
| counterfeit | 61 | 0 | 29,7985 | 0,0000 | 5 | spécifique P1 |
| authentication | 27 | 0 | 29,7660 | 0,0000 | 1 | spécifique P1 |
| 00020b | 51 | 0 | 29,6538 | 0,0000 | 4 | spécifique P1 |
| korea | 26 | 0 | 29,5045 | 0,0000 | 1 | spécifique P1 |
| ducted | 0 | 48 | 0,0000 | 29,2892 | 4 | spécifique P2 |
| brighter | 1 | 113 | 4,9831 | 28,5402 | 13 | commun aux deux |
| 5mu30 | 0 | 22 | 0,0000 | 28,3469 | 1 | spécifique P2 |

**Lecture** : P1 est un filtre à eau (contrefaçon, compatibilité), P2 est une hotte aspirante (`hood`, `ductless`, `ducted`, `cosmo`). Le seul terme commun du haut de liste est `brighter` (éclairage), avec un poids très différent. La comparaison porte sur **deux produits du même run** : comparer un run dev et un run validation n'aurait pas de sens, car l'IDF change.

## 4. Q3 — Évolution mensuelle (produit B08YBGCNHP, depuis 2022-06, run dev)

Extrait de la série (15 lignes renvoyées, ci-dessous 9 lignes choisies) :

| mois | avis | note moy. | 1-2★ | 3★ | 4-5★ | part 1-2 | variation | alerte |
|---|---|---|---|---|---|---|---|---|
| 2022-06 | 22 | 3,773 | 6 | 1 | 15 | 0,273 | — | ok |
| 2022-07 | 34 | 4,235 | 6 | 1 | 27 | 0,176 | +0,463 | ok |
| 2022-08 | 35 | 3,914 | 8 | 2 | 25 | 0,229 | −0,321 | ok |
| 2022-11 | 28 | 3,536 | 9 | 2 | 17 | 0,321 | −0,714 | ok |
| 2023-01 | 26 | 3,808 | 7 | 1 | 18 | 0,269 | +0,072 | ok |
| 2023-03 | 34 | 3,559 | 12 | 1 | 21 | 0,353 | +0,059 | ok |
| 2023-04 | 14 | 4,071 | 3 | 0 | 11 | 0,214 | +0,513 | **effectif faible** |
| 2023-06 | 5 | 2,600 | 3 | 0 | 2 | 0,600 | −1,900 | **effectif faible** |
| 2023-08 | 4 | 5,000 | 0 | 0 | 4 | 0,000 | +1,750 | **effectif faible** |

**Lecture** :
- Le volume reste entre 20 et 35 avis par mois jusqu'en 2023-03, puis s'effondre (14, 8, 5, 4).
- La note mensuelle varie fortement sur les derniers mois, mais avec 4 à 14 avis. La hausse à 5,0 en 2023-08 ne repose que sur 4 avis : elle n'autorise aucune conclusion.
- Sur la fenêtre 2022-06 → 2023-08, les 15 mois sont présents : aucun trou. Sur toute la vie du produit, 149 mois sont écrits entre 2011-03 et 2023-08, soit 150 mois possibles : **un mois sans avis n'est pas écrit**, il n'apparaît pas comme une note 0.
- La même requête sur `run_id=validation` donne des valeurs **identiques** pour ce produit : MR3 ne dépend pas de l'échantillon, seulement des avis du produit.

## 5. Q4 — Top-K avec titre lisible (run dev, top 5)

Titre obtenu par jointure sur `p05.gold.product_dim` :

> **SAMSUNG Genuine Filters for Refrigerator Water and Ice, Carbon Block Filtration… DA29-00020B-3P, 3 Pack** — catégorie *Tools & Home Improvement*

| rang | terme | tf | df | N | tfidf |
|---|---|---|---|---|---|
| 1 | counterfeit | 61 | 5 | 2 042 | 29,7985 |
| 2 | authentication | 27 | 1 | 2 042 | 29,7660 |
| 3 | 00020b | 51 | 4 | 2 042 | 29,6538 |
| 4 | korea | 26 | 1 | 2 042 | 29,5045 |
| 5 | fake | 86 | 13 | 2 042 | 27,1797 |

Le titre rend le résultat lisible : `00020b` n'est pas un mot au hasard, c'est la référence du filtre (DA29-00020B). Les termes `counterfeit`, `fake`, `authentication` prennent leur sens : les avis parlent de **contrefaçons de filtres**.

## 6. Q5 — Liste des produits avec titres (run dev, seuil 20 avis, 5 premiers)

| parent_asin | titre (tronqué) | avis | note moy. | période | alertes |
|---|---|---|---|---|---|
| B08YBGCNHP | SAMSUNG Genuine Filters… DA29-00020B-3P | 7 233 | 4,325 | 2011-03 → 2023-08 | ok |
| B0C35WFNZF | COSMO 5U30 Under Cabinet Range Hood… | 2 709 | 4,220 | 2017-07 → 2023-08 | ok |
| B01KHITHE4 | OUGAR8 Refrigerator Door Handle Covers… | 2 071 | 4,535 | 2015-11 → 2023-08 | ok |
| B01ENXS1C8 | 7 Reusable K Cups for Keurig… | 1 751 | 4,414 | 2016-06 → 2023-08 | ok |
| B01CA410KW | Waterdrop 5231JA2002A Refrigerator Water Filter… | 1 271 | 4,750 | 2016-05 → 2023-07 | ok |

C'est la requête que le dashboard utilise pour remplir sa liste de produits.

## 7. Vérifications réalisées

| Vérification | Résultat |
|---|---|
| Les 3 requêtes s'exécutent sans erreur | oui, sur les runs `dev` et `validation` |
| Q1 : tfidf recalculé à la main | identique à 4 décimales |
| Q1 : `tf_raw` stable entre runs, `df` et `N` variables | confirmé |
| Q2 : produits du même run uniquement | contrôlé par construction |
| Q3 : aucun mois à note 0 | confirmé, mois absents non listés |
| Q3 : alerte sous 20 avis | visible sur les 4 derniers mois |
| `RUN_ID` inexistant | requête vide, pas d'erreur : le run doit être affiché avec le résultat |
| Q4 : jointure titre | 9 741 produits sur 9 741 ont un titre (couverture 100 %) |
| Q5 : aucun titre vide | 0 titre vide, longueur moyenne 101 caractères |

## 8. Limites à dire à l'oral

- Un mot à fort TF-IDF n'est pas un sentiment : `counterfeit` est fort parce qu'il est distinctif, pas parce qu'il est négatif.
- Le Top-K dépend du corpus (`N`) et de la sélection des produits : il faut toujours afficher `df`, `N` et le nombre d'avis.
- Les évolutions mensuelles ne prouvent aucune causalité (promotion, changement de fournisseur, saisonnalité ne sont pas dans les données).
