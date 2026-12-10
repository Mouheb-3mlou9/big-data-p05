# P05 — Étape 11 : mesures sur deux volumes (exigence F10)

Mesures machine-lisibles : `benchmarks/run_dev.json`, `benchmarks/run_validation.json` et `benchmarks/run_demo.json` (run de démonstration du pipeline complet).

Configuration identique pour les deux lots : Hadoop 3.3.6, YARN pseudo-distribué dans Docker, **2 reduceurs**, même image, même machine (16 Go RAM, 12 processeurs logiques), mêmes paramètres NLP (`nlp_config_v1`).

## 1. Volumes d'entrée (silver)

| Lot | Sélection | Avis | Produits | Tokens conservés | tokens TSV | ratings TSV |
|---|---|---|---|---|---|---|
| dev | 2 % des produits | 59 155 | 2 042 | 1 073 370 | 9,2 Mo | 2,4 Mo |
| validation | 10 % des produits | 237 974 | 9 741 | 4 041 116 | 35,1 Mo | 9,5 Mo |
| **facteur** | ×5 | **×4,0** | **×4,8** | **×3,8** | ×3,8 | ×4,0 |

## 2. Temps d'exécution mesurés (une exécution par lot)

| Job | dev | validation | Facteur |
|---|---|---|---|
| MR1 — fréquences lexicales | 20,6 s | 25,5 s | ×1,24 |
| MR2 — TF-IDF | 18,7 s | 19,6 s | ×1,05 |
| MR3 — tendances mensuelles | 19,9 s | 17,3 s | ×0,87 |
| **Total des trois jobs** | **59,2 s** | **62,4 s** | ×1,05 |

## 3. Tailles des sorties HDFS

| Sortie | dev | validation |
|---|---|---|
| `/p05/gold/mr1_product_tf` | 5,7 Mo (295 841 paires) | 24,8 Mo (1 299 706 paires) |
| `/p05/gold/mr2_product_tfidf` | 10,6 Mo | 47,2 Mo |
| `/p05/gold/mr3_product_month` | 1,0 Mo (16 026 couples) | 4,7 Mo (75 954 couples) |

## 4. Compteurs internes (contrôles d'exécution)

| Contrôle | dev | validation |
|---|---|---|
| Tokens émis par MR1 | 1 073 370 | 4 041 116 |
| Paires écrites par MR1 | 295 841 | 1 299 706 |
| Termes traités par MR2 | 24 747 | 47 505 |
| `df > N` (doit être 0) | 0 | 0 |
| Scores non finis (doit être 0) | 0 | 0 |
| Mois écrits par MR3 | 16 026 | 75 954 |
| Classes incohérentes | 0 | 0 |
| Notes hors plage | 0 | 0 |

## 5. Effet du Combiner (mesuré sur MR1)

| Lot | Enregistrements émis par les mappers | Octets de sortie map avant Combiner | Octets matérialisés après Combiner |
|---|---|---|---|
| dev | 1 073 370 | 27,4 Mo | 8,3 Mo |
| validation | 4 041 116 | non relevé | 43,3 Mo |

Sur le lot dev, où les deux valeurs ont été relevées, le Combiner ramène 27,4 Mo à 8,3 Mo, soit **−70 %** d'octets écrits après la phase map.

Le Combiner additionne les `1` d'une même paire `(produit, terme)` avant le shuffle : le nombre d'enregistrements envoyés aux réducteurs baisse fortement. Les comptes finaux ne changent pas (contrôles ci-dessus).

## 6. Exactitude après passage à l'échelle

Contrôle d'invariant exécuté sur les deux lots : pour **chaque produit**, la somme des `tf_raw` de MR1 est égale à la somme des `token_count` du fichier silver.

| Lot | Produits comparés | Lignes différentes |
|---|---|---|
| dev | 2 042 | 0 |
| validation | 9 741 | 0 |

## 7. Chargement Iceberg (run `validation`)

| Table | HDFS | Iceberg (`run_id = validation`) |
|---|---|---|
| `p05.gold.product_terms` | 1 299 706 | 1 299 706 |
| `p05.gold.product_month_metrics` | 75 954 | 75 954 |
| `p05.silver.reviews` | 237 974 | 237 974 |

Anomalies SQL sur les deux runs réunis : `df > n_products` = 0, `tfidf` négatif ou NaN = 0, `low+neutral+high <> n_reviews` = 0, `rating_avg` hors [1,5] = 0, `size(tokens) <> token_count` = 0.

## 8. Lecture honnête de ces chiffres

- Les temps sont ceux d'un **seul run par lot**, sur un cluster **pseudo-distribué** (1 DataNode, 1 NodeManager). Ce ne sont pas des mesures de performance distribuée.
- Les trois jobs sont dominés par un coût fixe (démarrage JVM, ApplicationMaster, initialisation YARN) d'environ 10 à 15 s. Un lot 4 fois plus gros ne prend donc que 5 % de temps en plus : ce n'est **pas** une preuve de scalabilité linéaire.
- Aucune promesse de « speedup » n'est faite dans le rapport. Pour aller plus loin, il faudrait plusieurs exécutions, des lots plus grands et plusieurs nœuds.
- La taille des sorties augmente de façon quasi linéaire avec le nombre de paires produit-terme (paires ×4,4 pour un volume d'avis ×4,0), ce qui est le comportement attendu.
