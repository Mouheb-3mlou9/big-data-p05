#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
P05 - Préparation de la dimension produits (titres lisibles).

Lit meta_Appliances.jsonl.gz en streaming, garde uniquement les produits présents
dans le corpus de travail, nettoie les titres (balises HTML, espaces, tabulations)
et écrit un TSV : parent_asin, title, main_category.

Aucune donnée personnelle n'est utilisée ici : le fichier de métadonnées ne
contient pas d'identifiant utilisateur.

Usage :
  python prep/prepare_meta.py \
    --input data/raw/meta_Appliances.jsonl.gz \
    --products data/prep/validation/tokens/reviews_tokens.tsv \
    --out data/prep/meta --run-id meta_2023
"""

import argparse
import gzip
import hashlib
import json
import os
import re
import sys
from datetime import datetime, timezone

TAG_RE = re.compile(r"<[^>]+>")
WS_RE = re.compile(r"\s+")
MAX_TITLE = 300


def sha256_file(path):
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def clean_text(value, limit=MAX_TITLE):
    """Retire les balises HTML, les tabulations et les sauts de ligne."""
    if value is None:
        return ""
    text = TAG_RE.sub(" ", str(value))
    text = text.replace("\t", " ").replace("\n", " ").replace("\r", " ")
    text = WS_RE.sub(" ", text).strip()
    if len(text) > limit:
        text = text[:limit].rstrip()
    return text


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--input", required=True)
    ap.add_argument("--products", required=True, help="TSV silver : la colonne 2 est parent_asin")
    ap.add_argument("--out", required=True)
    ap.add_argument("--run-id", default="meta_2023")
    args = ap.parse_args()

    for path in (args.input, args.products):
        if not os.path.exists(path):
            sys.exit("ERREUR : fichier absent : " + path)

    # 1. Produits du corpus de travail
    products = set()
    with open(args.products, "r", encoding="utf-8") as f:
        for line in f:
            cols = line.rstrip("\n").split("\t")
            if len(cols) >= 2 and cols[1].strip():
                products.add(cols[1].strip())
    if not products:
        sys.exit("ERREUR : aucun produit lu dans " + args.products)

    os.makedirs(args.out, exist_ok=True)
    out_path = os.path.join(args.out, "product_dim.tsv")

    counters = {"lines_total": 0, "json_invalid": 0, "not_selected": 0, "duplicate": 0, "kept": 0}
    missing_title = 0
    seen = set()

    with gzip.open(args.input, "rt", encoding="utf-8", errors="replace") as fin, \
            open(out_path, "w", encoding="utf-8", newline="\n") as fout:
        for line in fin:
            counters["lines_total"] += 1
            line = line.strip()
            if not line:
                counters["json_invalid"] += 1
                continue
            try:
                rec = json.loads(line)
            except json.JSONDecodeError:
                counters["json_invalid"] += 1
                continue

            parent = rec.get("parent_asin")
            if not isinstance(parent, str) or not parent.strip():
                continue
            parent = parent.strip()
            if parent not in products:
                counters["not_selected"] += 1
                continue
            if parent in seen:
                counters["duplicate"] += 1
                continue
            seen.add(parent)

            title = clean_text(rec.get("title"))
            if not title:
                missing_title += 1
            category = clean_text(rec.get("main_category"), limit=100)

            fout.write("%s\t%s\t%s\n" % (parent, title, category))
            counters["kept"] += 1

    coverage = 100.0 * counters["kept"] / len(products)
    manifest = {
        "run_id": args.run_id,
        "created_utc": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "source": {
            "path": os.path.abspath(args.input),
            "size_bytes": os.path.getsize(args.input),
            "sha256": sha256_file(args.input),
        },
        "product_set": {
            "path": os.path.abspath(args.products),
            "sha256": sha256_file(args.products),
            "products": len(products),
        },
        "counters": counters,
        "missing_title": missing_title,
        "coverage_percent": round(coverage, 2),
        "output": {
            "path": os.path.abspath(out_path),
            "sha256": sha256_file(out_path),
        },
    }
    with open(os.path.join(args.out, "manifest_meta.json"), "w", encoding="utf-8") as f:
        json.dump(manifest, f, indent=2, ensure_ascii=False)

    print("lignes lues          : %d" % counters["lines_total"])
    print("produits du corpus   : %d" % len(products))
    print("titres écrits        : %d" % counters["kept"])
    print("couverture           : %.2f %%" % coverage)
    print("titres vides         : %d" % missing_title)
    print("fichier              : %s" % out_path)


if __name__ == "__main__":
    main()
