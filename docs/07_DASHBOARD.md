# P05 — Étape 10 : dashboard Streamlit

Date : 10/12/2026. Dashboard exécuté et contrôlé dans un navigateur, sur les données réelles des runs `dev` et `validation`.

## 1. Chemin des données

```
HDFS gold (MR2, MR3) ──► tables Iceberg ──► export Parquet (Spark) ──► Streamlit
                              (source)         (dashboard/data)        (lecture seule)
```

Le dashboard **ne calcule aucun indicateur**. Il lit des fichiers Parquet produits par Spark à partir des tables Iceberg (`iceberg/export_dashboard.py`). Le TF, le DF, le TF-IDF et les agrégats mensuels restent ceux de MR1/MR2/MR3.

Pourquoi Parquet plutôt que Spark à chaque clic :
- Spark met ~15 s à démarrer ; un fichier Parquet se lit en millisecondes.
- Le navigateur n'a pas besoin du cluster pour afficher les résultats.
- L'export est rejouable : `--topk` change le nombre de termes exportés.

## 2. Fichiers

| Fichier | Rôle |
|---|---|
| `iceberg/export_dashboard.py` | requêtes SQL sur les tables Iceberg, écriture Parquet (`products`, `terms`, `monthly`, `stars`) |
| `dashboard/app.py` | interface Streamlit : filtres, cartes KPI, graphiques, tableaux |
| `dashboard/data_loader.py` | lecture Parquet avec cache, formats, seuil de 20 avis |
| `dashboard/requirements.txt` | streamlit, pandas, pyarrow, plotly |
| `scripts/export_dashboard.sh` | lance l'export et liste les fichiers produits |
| `scripts/run_dashboard.sh` | lance Streamlit sur `127.0.0.1:8501` |

## 3. Volumes exportés (réels)

| Fichier | Lignes | Taille | Contenu |
|---|---|---|---|
| `products.parquet` | 11 783 | 789 Ko | 9 741 produits validation + 2 042 dev, avec titre, catégorie, note moyenne, période |
| `terms.parquet` | 219 779 | 1 632 Ko | Top 25 des termes par produit et par run |
| `monthly.parquet` | 91 980 | 677 Ko | 75 954 couples mois/produit validation + 16 026 dev |
| `stars.parquet` | 24 842 | 170 Ko | avis par note 1..5, produit et run |

## 4. Fonctionnalités, et comment elles ont été vérifiées

| Fonctionnalité | Vérification faite dans le navigateur |
|---|---|
| Statistiques générales (KPI) | run `validation` : 9 741 produits, 237 974 avis, note moyenne 4,22/5, 8 226 produits sous 20 avis |
| Filtre par run | clic sur `dev` : les KPI passent à 2 042 produits, 59 155 avis, 4,24/5, 1 738 sous seuil |
| Liste de produits avec titres | liste triée par volume, libellé « titre · identifiant · nombre d'avis » |
| Recherche libre | saisie de `B010OR2OJI` : un seul produit proposé |
| Filtre de catégorie | liste déroulante alimentée par `main_category` |
| Seuil d'avis minimum | curseur 0–100, valeur par défaut 20 |
| Top-K des termes | curseur 5–25 ; barres triées par TF-IDF décroissant |
| Distribution des notes | barres 1→5 étoiles, somme = nombre d'avis du produit (7 233 pour B08YBGCNHP) |
| Classes de notes (MR3) | anneau 1-2 / 3 / 4-5 étoiles avec pourcentages |
| Évolution mensuelle | barres de volume + courbe de note moyenne, double axe |
| Mois à faible effectif | barres en orange sous 20 avis, avec légende explicite |
| Filtre de période | curseur double sur les mois disponibles du produit |
| Alerte sous 20 avis | bannière + badge pour un produit à 1 avis (`B010OR2OJI`) |
| Détails | deux tableaux dépliables (mois, termes) |
| Aucune erreur console | vérifié après correction : plus aucun avertissement Plotly |

Captures : `docs/preuves/dashboard_1_accueil.png`, `docs/preuves/dashboard_2_tendances.png`, `docs/preuves/dashboard_3_faible_effectif.png`.

## 5. Commandes exactes

```bash
# 1. Environnement Python (64 bits obligatoire : pyarrow n'existe pas en 32 bits)
"$LOCALAPPDATA/Programs/Python/Python313/python.exe" -m venv .venv
.venv/Scripts/python.exe -m pip install -r dashboard/requirements.txt

# 2. Export des tables Iceberg vers Parquet (cluster démarré)
bash scripts/export_dashboard.sh          # ou : ... export_dashboard.sh 25

# 3. Lancement
bash scripts/run_dashboard.sh
# -> http://127.0.0.1:8501
```

Versions installées et vérifiées : Streamlit 1.68.0, pandas 3.1.2, pyarrow 26.0.1, plotly 7.2.0, Python 3.13 (64 bits).

## 6. Erreurs rencontrées et corrigées

| Symptôme | Cause | Correction |
|---|---|---|
| `TypeError: tuple indices must be integers or slices, not str` | `itertuples()` renvoie des tuples, pas des dictionnaires | index + colonne `label` précalculée avec `apply()` |
| export Parquet écrit dans HDFS (`/project/...`) puis `FileNotFoundError` | sans schéma, Spark utilise le FS par défaut, ici HDFS | écriture explicite en `file://` + nettoyage du dossier HDFS parasite |
| `Invalid color specifier: Float64Array(5)` | échelle de couleur continue mal interprétée par Plotly 7 | couleurs unies (`color_discrete_sequence`) |
| `Variable 'custom_data[0]' ... could not be found` | `custom_data` combiné à un `hovertemplate` manuel | remplacé par `hover_data` natif |
| graphiques minuscules / page répétée en capture | capture « full page » d'un conteneur défilant | captures de la vue, avec `scrollTop` remis à 0 |

## 7. Limites affichées à l'écran

- Un score TF-IDF élevé ne dit rien de la polarité : la mention est sous le graphique.
- Le `N` et le `df` sont affichés : un Top-K n'a de sens qu'avec son run.
- Sous 20 avis : bannière, badge et barres orange ; aucune conclusion n'est proposée.
- Un mois absent de l'axe = aucun avis, pas une note de 0.
- Aucun identifiant utilisateur n'est présent dans les exports.

## 8. Corrections issues de la revue de code (10/12/2026)

| Correction | Effet |
|---|---|
| Sélection du produit par `parent_asin` (et non par position) | Un changement de seuil, de catégorie ou de recherche ne change plus le produit affiché |
| Anneau des classes MR3 calculé sur la **période affichée** | Le graphique est cohérent avec la courbe mensuelle ; la distribution des notes porte sur toute la vie du produit, et c'est écrit à l'écran |
| « Meilleur mois » limité aux mois ≥ 20 avis | Plus de mois à 5 avis présenté comme meilleur ; libellé « indicatif » s'il n'existe aucun mois lisible |
| `N` du TF-IDF protégé si le run n'a aucun terme | Plus de `ValueError`, repli sur `—` |
| Libellés de produits tolérants aux titres absents | Aucun plantage sur un titre `NaN` |

Test automatisé (sans navigateur) : `tests/test_dashboard_apptest.py`. Il exécute le vrai `app.py` avec les Parquet réels et vérifie le run par défaut, le passage à `dev`, le `N`, la mention de période, le meilleur mois, l'alerte sous 20 avis et une recherche sans résultat.

```bash
.venv/Scripts/python.exe tests/test_dashboard_apptest.py
# OK - dashboard : run, N, classes par période, meilleur mois, alerte < 20 avis, recherche vide
```

## 9. Démonstration en 2 minutes

1. Ouvrir le dashboard, rester sur `validation`.
2. Montrer les KPI et le produit Samsung (7 233 avis).
3. Lire les termes : `counterfeit`, `authentication`, `00020b` — et faire le lien avec le titre.
4. Descendre sur la courbe mensuelle : volume stable puis baisse en 2023.
5. Passer le seuil à 0, chercher `B010OR2OJI` : la bannière « moins de 20 avis » apparaît.
6. Repasser sur `dev` : les KPI changent, les scores TF-IDF aussi (N différent).
