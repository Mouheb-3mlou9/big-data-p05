# -*- coding: utf-8 -*-
"""
P05 - Dashboard Streamlit : analyse des avis Amazon (catégorie Appliances).

Les données viennent des tables Iceberg, exportées en Parquet par Spark
(iceberg/export_dashboard.py). Les statistiques affichées sont celles de
MR1/MR2/MR3 : aucun recalcul analytique n'est fait ici, aucune donnée fictive.

Lancement :
  .venv/Scripts/python.exe -m streamlit run dashboard/app.py
"""

import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st
from plotly.subplots import make_subplots

import data_loader as dl

# --------------------------------------------------------------------------
# Configuration de la page
# --------------------------------------------------------------------------
st.set_page_config(
    page_title="P05 · Avis Amazon Appliances",
    page_icon="🔎",
    layout="wide",
    initial_sidebar_state="expanded",
)

BLEU = "#1f4e79"
BLEU_CLAIR = "#4a90c2"
ORANGE = "#e08a3c"
GRIS = "#8a94a6"

st.markdown(
    """
    <style>
      .block-container {padding-top: 2.2rem; padding-bottom: 2rem;}
      div[data-testid="stMetricValue"] {font-size: 1.7rem;}
      .p05-card {
        background: #f7f9fc; border: 1px solid #e3e8ef; border-radius: 12px;
        padding: 0.9rem 1.1rem; height: 100%;
      }
      .p05-card h4 {margin: 0 0 .35rem 0; font-size: .82rem; color: #5b6577;
                    font-weight: 600; letter-spacing: .03em; text-transform: uppercase;}
      .p05-card p {margin: 0; font-size: 1.55rem; font-weight: 700; color: #1f2937;}
      .p05-card span {font-size: .85rem; color: #6b7280; font-weight: 400;}
      .p05-badge {
        display: inline-block; padding: .18rem .55rem; margin-right: .4rem;
        border-radius: 999px; font-size: .78rem; font-weight: 600;
        background: #e8f0f8; color: #1f4e79;
      }
      .p05-badge.warn {background: #fdf0e1; color: #a35b12;}
      .p05-note {font-size: .82rem; color: #6b7280;}
    </style>
    """,
    unsafe_allow_html=True,
)


def card(titre: str, valeur: str, sous_titre: str = "") -> str:
    return (
        '<div class="p05-card"><h4>%s</h4><p>%s<br><span>%s</span></p></div>'
        % (titre, valeur, sous_titre)
    )


# --------------------------------------------------------------------------
# Données
# --------------------------------------------------------------------------
if not dl.data_available():
    st.error(
        "Les exports Parquet sont absents du dossier `dashboard/data/`.\n\n"
        "Génère-les d'abord :\n\n"
        "```bash\ndocker compose exec -T spark spark-submit "
        "/project/iceberg/export_dashboard.py\n```"
    )
    st.stop()

products = dl.load("products")
terms = dl.load("terms")
monthly = dl.load("monthly")
stars = dl.load("stars")

runs = dl.available_runs(products)

# --------------------------------------------------------------------------
# Barre latérale : filtres
# --------------------------------------------------------------------------
st.sidebar.title("Filtres")
run_id = st.sidebar.radio(
    "Jeu de données (run MapReduce)",
    runs,
    index=len(runs) - 1,
    help="dev = 2 % des produits, validation = 10 %. N et df changent d'un run à l'autre.",
)

run_products = products[products["run_id"] == run_id].copy()
categories = sorted(c for c in run_products["main_category"].dropna().unique() if c)

seuil = st.sidebar.slider(
    "Avis minimum pour interpréter",
    min_value=0, max_value=100, value=dl.SEUIL_FAIBLE, step=5,
    help="Seuil pédagogique (20 par défaut) : sous ce nombre d'avis, les indicateurs sont fragiles. Il filtre la liste des produits et pilote les alertes, les mois sous seuil et le meilleur mois.",
)

choix_categories = st.sidebar.multiselect(
    "Catégories", categories, default=[], placeholder="Toutes les catégories"
)
if choix_categories:
    run_products = run_products[run_products["main_category"].isin(choix_categories)]

recherche = st.sidebar.text_input(
    "Rechercher un produit (titre ou identifiant)", ""
).strip()

if recherche:
    masque = (
        run_products["title"].str.contains(recherche, case=False, na=False)
        | run_products["parent_asin"].str.contains(recherche, case=False, na=False)
    )
    run_products = run_products[masque]

run_products = run_products[run_products["nb_reviews"] >= seuil]
run_products = run_products.sort_values("nb_reviews", ascending=False)

if run_products.empty:
    st.warning("Aucun produit ne correspond à ces filtres. Élargis la recherche ou baisse le seuil.")
    st.stop()

# Libellé précalculé : title + identifiant + volume d'avis, trié par volume décroissant.
run_products = run_products.reset_index(drop=True)
run_products["label"] = run_products.apply(dl.product_label, axis=1)

# Sélection par identifiant produit : la valeur choisie ne dépend pas de la position
# dans la liste, donc un changement de filtre ne change pas le produit affiché.
libelles = dict(zip(run_products["parent_asin"], run_products["label"]))
choix_pid = st.sidebar.selectbox(
    "Produit", run_products["parent_asin"].tolist(),
    format_func=libelles.get, key="produit_" + run_id,
)
produit = run_products.loc[run_products["parent_asin"] == choix_pid].iloc[0]
topk = st.sidebar.slider("Nombre de termes (Top-K)", 5, 25, 12, 5)

st.sidebar.caption(
    "Source : Amazon Reviews 2023 · Appliances (McAuley Lab). "
    "Run `%s` · %s produits · %s avis."
    % (run_id, dl.fmt_int(len(products[products['run_id'] == run_id])),
       dl.fmt_int(products.loc[products['run_id'] == run_id, 'nb_reviews'].sum()))
)

# --------------------------------------------------------------------------
# Sélections pour le produit choisi
# --------------------------------------------------------------------------
pid = produit.parent_asin
p_terms = terms[(terms["run_id"] == run_id) & (terms["parent_asin"] == pid)].nsmallest(topk, "rank")
p_months = monthly[(monthly["run_id"] == run_id) & (monthly["parent_asin"] == pid)].sort_values("month")
p_stars = stars[(stars["run_id"] == run_id) & (stars["parent_asin"] == pid)].sort_values("rating")

# Filtre de période sur la série mensuelle
if len(p_months) > 1:
    labels = p_months["month"].tolist()
    debut, fin = st.sidebar.select_slider(
        "Période affichée", options=labels, value=(labels[0], labels[-1])
    )
    p_months_view = p_months[(p_months["month"] >= debut) & (p_months["month"] <= fin)]
else:
    p_months_view = p_months

faible = int(produit["nb_reviews"]) < seuil

# N du TF-IDF : absent si le run n'a aucun terme (on n'invente pas la valeur).
n_tfidf = terms.loc[terms["run_id"] == run_id, "n_products"].max()
n_tfidf_txt = dl.fmt_int(int(n_tfidf)) if pd.notna(n_tfidf) else "—"

# --------------------------------------------------------------------------
# En-tête
# --------------------------------------------------------------------------
st.title("Analyse des avis clients · Amazon Appliances")
st.caption(
    "Chaîne : HDFS (bronze) → préparation Python (silver) → 3 jobs Java Hadoop MapReduce "
    "(gold) → tables Apache Iceberg → Spark SQL → ce tableau de bord."
)

haut, droit = st.columns([3, 1])
with haut:
    st.subheader(produit["title"])
    badges = (
        '<span class="p05-badge">%s</span>'
        '<span class="p05-badge">%s avis</span>'
        '<span class="p05-badge">note %s</span>'
        '<span class="p05-badge">%s → %s</span>'
        % (produit["main_category"], dl.fmt_int(produit["nb_reviews"]),
           dl.fmt_note(produit["rating_avg"]), produit["first_month"], produit["last_month"])
    )
    if faible:
        badges += '<span class="p05-badge warn">moins de %d avis</span>' % seuil
    st.markdown(badges, unsafe_allow_html=True)
with droit:
    st.markdown(
        card("Run affiché", run_id, "N = %s produits" % n_tfidf_txt),
        unsafe_allow_html=True,
    )

if faible:
    st.warning(
        "Ce produit a %s avis, sous le seuil de %d. Les termes et les variations mensuelles "
        "sont instables : ne tire aucune conclusion générale." % (
            dl.fmt_int(produit["nb_reviews"]), seuil)
    )

# --------------------------------------------------------------------------
# KPI du run
# --------------------------------------------------------------------------
run_all = products[products["run_id"] == run_id]
c1, c2, c3, c4 = st.columns(4)
c1.markdown(card("Produits analysés", dl.fmt_int(len(run_all)), "run %s" % run_id), unsafe_allow_html=True)
c2.markdown(card("Avis traités", dl.fmt_int(run_all["nb_reviews"].sum()),
                 "moyenne %s avis/produit" % dl.fmt_int(run_all["nb_reviews"].mean())), unsafe_allow_html=True)
c3.markdown(card("Note moyenne", dl.fmt_note(
    run_all["rating_avg"].mul(run_all["nb_reviews"]).sum() / run_all["nb_reviews"].sum()),
    "pondérée par le volume"), unsafe_allow_html=True)
c4.markdown(card("Produits sous seuil",
                 dl.fmt_int((run_all["nb_reviews"] < seuil).sum()),
                 "moins de %d avis" % seuil), unsafe_allow_html=True)

st.divider()

# --------------------------------------------------------------------------
# Termes caractéristiques + distribution des notes
# --------------------------------------------------------------------------
gauche, droite = st.columns([3, 2])

with gauche:
    st.markdown("### Termes caractéristiques (TF-IDF)")
    if p_terms.empty:
        st.info("Aucun terme pour ce produit dans ce run.")
    else:
        fig = px.bar(
            p_terms.sort_values("tfidf"),
            x="tfidf", y="term", orientation="h",
            color_discrete_sequence=[BLEU],
            labels={"tfidf": "Score TF-IDF", "term": "",
                    "tf_raw": "occurrences (tf)", "df": "produits contenant le terme (df)",
                    "n_products": "N du run"},
            hover_data={"tf_raw": True, "df": True, "n_products": True, "tfidf": ":.3f"},
        )
        fig.update_layout(
            height=420, margin=dict(l=0, r=10, t=10, b=10),
            plot_bgcolor="white",
            xaxis=dict(gridcolor="#eef1f5"), yaxis=dict(autorange=True),
        )
        st.plotly_chart(fig, width="stretch")
        st.caption(
            "TF-IDF = (1 + ln tf) × ln((N+1)/(df+1)). Score élevé = terme fréquent dans ce "
            "produit et rare dans les autres. Ce n'est pas un jugement positif ou négatif."
        )

with droite:
    st.markdown("### Distribution des notes")
    if p_stars.empty:
        st.info("Distribution indisponible pour ce produit.")
    else:
        # Notes absentes = 0 avis (et non « pas de donnée ») : on ne remplit que la colonne utile.
        p_stars = p_stars.set_index("rating").reindex([1, 2, 3, 4, 5])
        p_stars["n_reviews"] = p_stars["n_reviews"].fillna(0).astype(int)
        p_stars = p_stars.reset_index()
        fig2 = px.bar(
            p_stars, x="rating", y="n_reviews", text="n_reviews",
            color_discrete_sequence=[BLEU_CLAIR],
            labels={"rating": "étoiles", "n_reviews": "avis"},
        )
        fig2.update_traces(textposition="outside")
        fig2.update_layout(
            height=300, margin=dict(l=0, r=10, t=10, b=10), showlegend=False,
            plot_bgcolor="white",
            xaxis=dict(dtick=1, gridcolor="#eef1f5"), yaxis=dict(gridcolor="#eef1f5"),
        )
        st.plotly_chart(fig2, width="stretch")
        st.caption("Comptes sur toute la vie du produit (la table des notes n'est pas datée).")

        # Anneau calculé sur la période affichée, pour rester cohérent avec la courbe.
        classes = p_months_view[["low", "neutral", "high"]].sum()
        fig3 = go.Figure(go.Pie(
            labels=["1-2 étoiles", "3 étoiles", "4-5 étoiles"],
            values=[classes["low"], classes["neutral"], classes["high"]],
            hole=0.55,
            marker=dict(colors=[ORANGE, GRIS, BLEU_CLAIR]),
            textinfo="percent",
        ))
        fig3.update_layout(
            height=210, margin=dict(l=0, r=0, t=0, b=0), showlegend=True,
            legend=dict(orientation="h", y=-0.05, x=0.5, xanchor="center"),
        )
        st.plotly_chart(fig3, width="stretch")
        st.caption("Classes MR3 (1-2 / 3 / 4-5 étoiles), sur la période affichée.")

st.divider()

# --------------------------------------------------------------------------
# Évolution mensuelle
# --------------------------------------------------------------------------
st.markdown("### Évolution mensuelle des notes et du volume")
if p_months_view.empty:
    st.info("Aucun mois dans la période choisie.")
else:
    fig4 = make_subplots(specs=[[{"secondary_y": True}]])
    fig4.add_trace(
        go.Bar(
            x=p_months_view["month"], y=p_months_view["n_reviews"], name="Nombre d'avis",
            marker_color=[ORANGE if n < seuil else "#cfd9e6"
                          for n in p_months_view["n_reviews"]],
            hovertemplate="%{x}<br>%{y} avis<extra></extra>",
        ),
        secondary_y=False,
    )
    fig4.add_trace(
        go.Scatter(
            x=p_months_view["month"], y=p_months_view["rating_avg"], name="Note moyenne",
            mode="lines+markers", line=dict(color=BLEU, width=2.5), marker=dict(size=6),
            hovertemplate="%{x}<br>note %{y:.2f}<extra></extra>",
        ),
        secondary_y=True,
    )
    fig4.update_yaxes(title_text="Avis par mois", secondary_y=False, range=[0, None],
                      gridcolor="#eef1f5")
    fig4.update_yaxes(title_text="Note moyenne", secondary_y=True, range=[1, 5])
    fig4.update_layout(
        height=380, margin=dict(l=0, r=0, t=20, b=0), plot_bgcolor="white",
        legend=dict(orientation="h", y=1.12, x=0),
        hovermode="x unified",
    )
    st.plotly_chart(fig4, width="stretch")
    st.caption(
        "Barres orange = mois sous %d avis, donc peu fiables. Un mois absent de l'axe n'a "
        "aucun avis : ce n'est pas une note de 0." % seuil
    )

# Stats de la période
periode = p_months_view
if not periode.empty:
    a, b, c = st.columns(3)
    a.markdown(card("Avis sur la période", dl.fmt_int(periode["n_reviews"].sum()),
                    "%d mois affichés" % len(periode)), unsafe_allow_html=True)
    b.markdown(card("Mois sous seuil", dl.fmt_int((periode["n_reviews"] < seuil).sum()),
                    "moins de %d avis" % seuil), unsafe_allow_html=True)
    # On ne compare que des mois lisibles : un mois à 5 avis ne peut pas être
    # « le meilleur » sans le dire. S'il n'y en a aucun, l'indicatif est affiché.
    robustes = periode[periode["n_reviews"] >= seuil]
    meilleur = (robustes if not robustes.empty else periode).loc[
        (robustes if not robustes.empty else periode)["rating_avg"].idxmax()]
    c.markdown(card("Meilleur mois" if not robustes.empty else "Meilleur mois (indicatif)",
                    "%s" % meilleur["month"],
                    "note %.2f · %s avis" % (meilleur["rating_avg"],
                                             dl.fmt_int(meilleur["n_reviews"]))),
               unsafe_allow_html=True)

# --------------------------------------------------------------------------
# Détails
# --------------------------------------------------------------------------
with st.expander("Détail mensuel (tableau)"):
    if p_months_view.empty:
        st.write("Aucune donnée.")
    else:
        tableau = p_months_view[[
            "month", "n_reviews", "rating_avg", "low", "neutral", "high",
            "frac_low", "frac_neutral", "frac_high", "variation"]].copy()
        tableau["alerte"] = tableau["n_reviews"].apply(
            lambda n: "effectif faible" if n < seuil else "ok")
        st.dataframe(
            tableau.rename(columns={
                "month": "mois", "n_reviews": "avis", "rating_avg": "note moyenne",
                "low": "1-2★", "neutral": "3★", "high": "4-5★",
                "frac_low": "part 1-2", "frac_neutral": "part 3", "frac_high": "part 4-5",
                "variation": "variation vs mois précédent",
            }),
            width="stretch", hide_index=True, height=320,
        )

with st.expander("Détail des termes (tableau)"):
    if p_terms.empty:
        st.write("Aucun terme.")
    else:
        st.dataframe(
            p_terms[["rank", "term", "tf_raw", "df", "n_products", "tfidf"]].rename(columns={
                "rank": "rang", "term": "terme", "tf_raw": "tf (occurrences)",
                "df": "df (produits)", "n_products": "N du run", "tfidf": "TF-IDF",
            }),
            width="stretch", hide_index=True, height=320,
        )

st.divider()
st.markdown(
    '<p class="p05-note">Projet P05 — Mastère 1 IA &amp; Data Science. Données : Amazon Reviews 2023, '
    'catégorie Appliances (McAuley Lab, UC San Diego), usage pédagogique. '
    'Les scores TF-IDF sont relatifs au corpus du run affiché. '
    'Aucun identifiant utilisateur n\'est importé ni affiché.</p>',
    unsafe_allow_html=True,
)
