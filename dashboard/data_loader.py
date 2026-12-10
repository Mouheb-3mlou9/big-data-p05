# -*- coding: utf-8 -*-
"""
P05 - Accès aux données du dashboard.

Les données viennent UNIQUEMENT des exports Parquet produits par Spark à partir
des tables Iceberg (iceberg/export_dashboard.py). Aucune donnée n'est inventée
ni simulée dans ce module.
"""

from pathlib import Path

import pandas as pd
import streamlit as st

DATA_DIR = Path(__file__).resolve().parent / "data"

# Seuil pédagogique du cahier des charges : sous 20 avis, les indicateurs sont fragiles.
SEUIL_FAIBLE = 20


EXPORTS = ("products", "terms", "monthly", "stars")


def _files(name: str) -> list:
    """Fichiers Parquet d'un jeu d'export (Spark écrit dans un dossier)."""
    return list((DATA_DIR / f"{name}.parquet").glob("*.parquet"))


def data_available() -> bool:
    """Vrai si les quatre exports Parquet sont présents."""
    return all(_files(name) for name in EXPORTS)


@st.cache_data(show_spinner=False)
def _read(name: str, stamp: float) -> pd.DataFrame:
    # stamp force l'invalidation du cache quand l'export change
    return pd.read_parquet(DATA_DIR / f"{name}.parquet")


def load(name: str) -> pd.DataFrame:
    files = _files(name)
    if not files:
        raise FileNotFoundError(
            "Export Parquet absent : %s. Lance iceberg/export_dashboard.py."
            % (DATA_DIR / f"{name}.parquet"))
    return _read(name, max(f.stat().st_mtime for f in files))


def available_runs(products: pd.DataFrame) -> list:
    """Runs présents dans l'export, du plus petit au plus grand."""
    return sorted(products["run_id"].unique().tolist())


def fmt_int(value) -> str:
    return "{:,}".format(int(value)).replace(",", " ")


def fmt_note(value) -> str:
    return "—" if pd.isna(value) else "%.2f / 5" % float(value)


def short_title(title: str, limit: int = 70) -> str:
    text = "" if title is None or pd.isna(title) else str(title).strip()
    return text if len(text) <= limit else text[: limit - 1].rstrip() + "…"


def product_label(row) -> str:
    """Libellé lisible pour la liste déroulante : titre + identifiant + volume."""
    return "%s  ·  %s  ·  %s avis" % (
        short_title(row["title"], 85) or "(titre indisponible)",
        row["parent_asin"],
        fmt_int(row["nb_reviews"]),
    )
