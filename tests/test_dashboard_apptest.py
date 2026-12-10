# -*- coding: utf-8 -*-
"""
Test du dashboard sans navigateur, avec Streamlit AppTest.

AppTest exécute le VRAI dashboard/app.py, avec les vrais Parquet exportés depuis
Iceberg, et permet de changer les widgets comme un utilisateur. Les assertions
portent sur le texte réellement affiché.

Usage : .venv/Scripts/python.exe tests/test_dashboard_apptest.py
"""

import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "dashboard"))

from streamlit.testing.v1 import AppTest  # noqa: E402


def texts(at):
    parts = [m.value for m in at.markdown]
    parts += [w.value for w in at.warning]
    parts += [c.value for c in at.caption]
    parts += [s.value for s in at.subheader]
    return " | ".join(parts)


def main():
    at = AppTest.from_file(str(ROOT / "dashboard" / "app.py"), default_timeout=120).run()
    assert not at.exception, at.exception
    page = texts(at)
    assert "9 741" in page, "run validation par défaut attendu (9 741 produits)"
    assert "N = 9 741 produits" in texts(at)

    # 1. Changement de run : les KPI et le N doivent suivre.
    at.sidebar.radio[0].set_value("dev").run()
    assert not at.exception, at.exception
    page = texts(at)
    assert "2 042" in page, "KPI du run dev attendus (2 042 produits)"
    assert "N = 2 042 produits" in page

    # 2. Les classes MR3 sont annoncées sur la période affichée.
    assert "sur la période affichée" in page

    # 3. Meilleur mois : jamais un mois sous le seuil quand un mois lisible existe.
    assert "2011-07" not in page, "un mois à 5 avis ne doit pas être 'le meilleur mois'"

    # 4. Seuil à 0 + recherche : un produit à 1 avis doit déclencher l'alerte.
    at.sidebar.slider[0].set_value(0).run()
    at.sidebar.text_input[0].set_value("B010OR2OJI").run()
    assert not at.exception, at.exception
    page = texts(at)
    assert "sous le seuil de 20" in page, "l'alerte faible effectif doit apparaître"
    assert "B010OR2OJI" in page or "Edgewater" in page

    # 5. Recherche sans résultat : message clair, pas de plantage.
    at.sidebar.text_input[0].set_value("ZZZZAUCUNPRODUIT").run()
    assert not at.exception, at.exception
    assert "Aucun produit ne correspond" in texts(at)

    print("OK - dashboard : run, N, classes par période, meilleur mois, alerte < 20 avis, recherche vide")


if __name__ == "__main__":
    main()
