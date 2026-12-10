# P05 — Analyse du cahier des charges et checklist de conformité

> Source de référence : `P05.pdf` (Dr. Ing. Takwa Ben Aïcha Gader, Mastère 1 IA & DS, module Big Data, 2026/2027).
> Ce document est la **référence interne du projet**. Chaque exigence du PDF y est reprise avec son critère d'acceptation et son état d'avancement.

---

## 1. Le projet en mots simples

Une entreprise de e-commerce reçoit beaucoup d'avis clients. La note en étoiles ne dit **pas** sur quoi porte l'avis. Le texte, lui, dit de quoi on parle : bruit, livraison, taille, fiabilité, entretien, etc.

Le projet construit une chaîne **Big Data distribuée** qui répond à cette question :

> Quels mots sont caractéristiques de chaque produit, et comment la note d'un produit évolue-t-elle mois par mois — avec des calculs traçables ?

Trois calculs sont faits par **Hadoop MapReduce (Java)** :

1. **MR1** — combien de fois chaque mot apparaît, pour chaque produit.
2. **MR2** — quel mot est *caractéristique* d'un produit (TF-IDF : fréquent ici, rare ailleurs).
3. **MR3** — le profil mensuel des notes : volume d'avis, note moyenne, parts 1-2 / 3 / 4-5 étoiles.

Les résultats sont ensuite publiés dans des **tables Apache Iceberg** (Lakehouse) et interrogés en **SQL** par **Spark SQL**. Un **tableau de bord Streamlit** les montre.

**Ce que le projet n'est pas** : ni un service de modération, ni un modèle de sentiment par Deep Learning, ni un pipeline temps réel. Un mot à fort TF-IDF n'est pas « positif » ou « négatif ».

---

## 2. Le problème d'ingénierie (formulation du PDF)

Construire avec Hadoop MapReduce une chaîne distribuée capable de :
- identifier les termes caractéristiques des avis par produit ;
- suivre l'évolution mensuelle des notes ;
- conserver des données **traçables** dans une architecture Lakehouse (bronze / silver / gold).

Le système doit **expliquer** : les choix de normalisation, la définition du « document » TF-IDF, les règles de sélection des produits, les limites d'interprétation et les critères d'exactitude.

---

## 3. Contraintes non négociables (à ne jamais violer)

| # | Contrainte | Conséquence pratique |
|---|---|---|
| C1 | Les **3 jobs de calcul** sont en **Java Hadoop MapReduce** natif | Aucun remplacement par Pandas, PySpark ou Spark DataFrames. Un remplacement rend le barème « Jobs Hadoop » (30 pts) caduc. |
| C2 | Spark SQL sert **uniquement** d'intégration et d'interrogation Iceberg | Ne jamais prétendre que MapReduce écrit directement dans Iceberg. |
| C3 | Le **document TF-IDF** = tous les avis nettoyés d'un `parent_asin` | Même définition dans MR1 et MR2, écrite dans la doc. |
| C4 | Zone **bronze** = archive immuable des `jsonl.gz` + manifeste | Pas de retraitement destructif, pas d'écrasement silencieux. |
| C5 | `user_id` **jamais** exposé | Ni dans les tables gold, ni dans le dashboard, ni dans le rapport. |
| C6 | Aucune donnée inventée présentée comme réelle | Les jeux de test sont explicitement étiquetés « corpus jouet fictif ». |
| C7 | Pas d'entraînement Deep Learning / BERT / LLM | Naive Bayes / régression logistique acceptés en extension facultative seulement. |
| C8 | Reproductibilité | Versions figées, graines, manifests (volumes, hashes, paramètres) archivés. |

---

## 4. Checklist des exigences fonctionnelles obligatoires (PDF §10)

> État au 10/12/2026 : toutes les lignes ci-dessous ont été réalisées et vérifiées par exécution réelle. Les preuves sont détaillées dans `docs/03` à `docs/08` et dans `benchmarks/*.json`.

| ID | Exigence | Critère d'acceptation | Preuve à produire | État |
|---|---|---|---|---|
| F01 | Ingérer les fichiers et conserver la provenance | Manifeste source + archive bronze sur HDFS | `hdfs dfs -ls /p05/bronze/...`, `manifest_ingest.json` | ✅ |
| F02 | Contrôler les données et la normalisation | Compteurs acceptés/rejetés **par motif** ; échantillon validé | `reject_stats.json` + extrait 5 lignes | ✅ |
| F03 | Préparer le corpus de tokens | Règles versionnées, résultat reproductible | `nlp_config_v1.json` + hash des sorties silver | ✅ |
| F04 | Exécuter MR1 en Java | Fréquences produit/terme validées sur données jouets | Sortie MR1 + test T03 | ✅ |
| F05 | Exécuter MR2 en Java | DF et TF-IDF exacts sur petit corpus connu | Sortie MR2 + test T04 | ✅ |
| F06 | Exécuter MR3 en Java | Effectifs et notes mensuels exacts, bornes vérifiées | Sortie MR3 + test T05 | ✅ |
| F07 | Mettre en œuvre un vrai Lakehouse | Tables Iceberg silver/gold créées **et alimentées** par les sorties MR | `SHOW TABLES`, `SELECT count(*)`, métadonnées Iceberg | ✅ |
| F08 | Interroger les résultats | 3 requêtes SQL reproductibles, dont un Top-K de termes | Fichiers `sql/q1..q3.sql` + captures | ✅ |
| F09 | Afficher les résultats | Vue produits / termes / tendances **avec les effectifs** | Captures Streamlit | ✅ |
| F10 | Comparer plusieurs volumes | Temps et taille de sortie pour **au moins 2 lots** | `benchmarks/run_*.json` | ✅ |
| F11 | Fournir un pipeline de démonstration | Instructions de bout en bout, logs, exécution constatée | README + `run_all.sh` + logs | ✅ |

## 5. Exigences non fonctionnelles (PDF §13)

| ID | Exigence | Validation attendue | État |
|---|---|---|---|
| NF01 | Exactitude | Tests de référence par job, valeurs attendues | ✅ |
| NF02 | Reproductibilité | Versions, graines, manifests, commandes conservés | ✅ |
| NF03 | Scalabilité pédagogique | Petit lot + lot plus grand, mesures honnêtes (aucune promesse de speedup) | ✅ |
| NF04 | Fiabilité | Rejets comptabilisés ; job refusé si entrées corrompues | ✅ |
| NF05 | Sécurité des données | Aucun `user_id` affiché ; données dans un espace contrôlé | ✅ |
| NF06 | Maintenabilité | Code Java structuré, logs lisibles, paramètres externalisés | ✅ |
| NF07 | Traçabilité | Source / filtre / paramètres associés à chaque sortie gold | ✅ |
| NF08 | Accessibilité | Restitution et documentation compréhensibles sans accès au cluster | ✅ |

## 6. Plan de tests du PDF (§17) → notre plan de tests

| Test | Procédure du PDF | Acceptation | État |
|---|---|---|---|
| T01 — JSONL | Ligne invalide / champ manquant | Rejet visible, pas de crash silencieux | ✅ |
| T02 — tokens | Documents tests avec négation / ponctuation | Sorties conformes aux règles publiées | ✅ |
| T03 — MR1 | 2-3 produits fictifs, tokens répétés | Tous les comptes exacts, somme TF cohérente | ✅ |
| T04 — MR2 | Corpus jouet avec terme commun **et** terme distinctif | `df`, `N`, `tfidf` exacts à tolérance fixée | ✅ |
| T05 — MR3 | Notes et mois connus, valeurs hors plage | Sommes / ratios justes, hors plage rejeté | ✅ |
| T06 — intégration | Enchaîner MR1 → MR2 et MR3 | Dépendances respectées, résultats complets | ✅ |
| T07 — Iceberg | Insérer les résultats et interroger en SQL | Nombres de lignes et exemples concordants | ✅ |
| T08 — visibilité | Afficher un produit à faible effectif | Avertissement ou filtre, aucune conclusion abusive | ✅ |
| T09 — performance | Même pipeline sur 2 tailles de corpus | Temps / volumes documentés, configuration donnée | ✅ |
| T10 — reproductibilité | Réinstaller depuis le dépôt et exécuter | Résultat comparable | ✅ |

Les tests portent sur un **corpus jouet fictif** (avis inventés, explicitement identifiés), avec un tableau des sorties attendues comparé aux sorties réelles.

## 7. Fonctionnalités optionnelles (PDF §11) — seulement après validation du socle

- [ ] Titre produit lisible via `meta_Appliances.jsonl.gz` (jointure sur `parent_asin`).
- [ ] `verified_purchase` / `helpful_vote` comme dimensions descriptives (sans causalité).
- [ ] Comparaison de deux normalisations lexicales, ou stabilité des Top-K par mois.
- [ ] Classifieur classique (Naive Bayes / régression logistique) avec séparation temporelle ou par produit.
- [ ] Seconde catégorie Amazon Reviews'23.

## 8. Risques et mesures (PDF §20)

| Risque | Effet | Mesure retenue |
|---|---|---|
| Données trop nombreuses / disque | Arrêt ingestion ou jobs | Sélection déterministe par hachage de `parent_asin`, 2 lots (dev + validation) |
| JSON imbriqué / encodage | Champs non parsés | Parseur streaming robuste, journal de rejets par motif, corpus jouet |
| Produits peu évalués | TF-IDF instable | Affichage de l'effectif + seuil pédagogique 20 avis (configurable) |
| Skew produits populaires | Réducteurs déséquilibrés | Combiner dans MR1/MR3, décision documentée sur le Partitioner |
| Mauvais `N` ou documents vides | IDF incorrect | `N` calculé par comptage distinct et archivé dans un manifeste |
| Compatibilité Hadoop / Iceberg | Échec de l'intégration | Versions figées + démonstration de compatibilité validée en étape 2 |
| Exposition de données personnelles | Risque de confidentialité | `user_id` supprimé dès la préparation, jamais écrit en silver/gold |

## 9. Critères finaux de réussite (PDF §21)

Le projet est livré si et seulement si :

1. Données de source documentée, stockées dans HDFS, préparées selon un protocole reproductible. ✅
2. Trois jobs natifs MapReduce exécutés **avec succès** sur un petit jeu contrôlé **et** sur un lot utile. ✅
3. TF, DF, TF-IDF et profils mensuels **vérifiés par valeurs attendues**, pas seulement regardés. ✅
4. Tables Iceberg silver/gold réellement alimentées, requêtes SQL exécutables, stockage HDFS documenté. ✅
5. Restitution des termes caractéristiques et de la tendance des notes, avec effectifs affichés. ✅
6. Architecture Lakehouse défendue face à Lambda / Kappa ; limites et risques explicités. ✅
7. Code, scripts, rapport, tests et démonstration reproductibles ; aucun Deep Learning. ✅

## 10. Barème (PDF §19) → où gagner les points

| Critère | Points | Ce qu'il faut soigner dans notre travail |
|---|---|---|
| Analyse des besoins / données | 10 | Provenance, schéma JSONL observé, règles de nettoyage, limites |
| Architecture Lakehouse justifiée | 20 | Comparaison Lambda/Kappa/Lakehouse, couches réelles, **tables Iceberg créées** |
| Jobs Hadoop MapReduce Java | 30 | MR1/MR2/MR3, Shuffle expliqué, tests, exactitude |
| Pipeline et intégration | 15 | HDFS, ordonnancement MR1→MR2, Iceberg, SQL, restitution |
| Tests et analyse critique | 10 | Jeux témoins, cohérence, indicateurs, limites |
| Documentation / reproductibilité | 10 | Guide, code, logs, configurations, traçabilité |
| Soutenance et démonstration | 5 | Exécution réelle, lisibilité, maîtrise technique |

## 11. Ce que le PDF ne fixe pas → nos décisions (à assumer à l'oral)

| Sujet | Décision du projet | Justification |
|---|---|---|
| Taille des lots | Lot dev ≈ 2 % des produits ; lot validation ≈ 10 % (sélection par hachage de `parent_asin`, tous les avis du produit retenus) | Reproductible, sans biais d'ordre, adapté à 16 Go de RAM |
| Format intermédiaire | TSV (1 enregistrement = 1 ligne), pas de CSV avec guillemets | Simple à parser en Java, pas d'ambiguïté d'échappement, tokens sans espace |
| `N` du TF-IDF | Compté sur les produits ayant ≥ 1 avis textuel valide, archivé dans le manifeste | Évite un IDF faux si un produit est vide |
| Seuil d'interprétation | 20 avis par produit (paramétrable) | Recommandation du PDF §6.3 |
| Partitioner | Partitioner par défaut (hash de la clé composée) en MR1/MR3 ; décision documentée | Le skew résiduel est absorbé par le Combiner ; un partitionneur custom serait à justifier par mesure |
| Catalogue Iceberg | Catalogue Hadoop (warehouse sur HDFS) | Zéro service supplémentaire, suffit à prouver de vraies tables Iceberg |
