#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
P05 - Preparateur streaming (zone SILVER).

Lit un fichier JSONL(.gz) Amazon Reviews, valide chaque avis, selectionne de
facon deterministe un sous-ensemble de produits, normalise le texte anglais et
ecrit deux flux silver :

  1. tokens  : review_key, parent_asin, month, rating, token_count, tokens   -> MR1, MR2
  2. ratings : review_key, parent_asin, month, rating                        -> MR3

Il ecrit aussi :
  - rejects/rejects.jsonl : une ligne par avis rejete, avec son motif
  - manifest_prep.json    : parametres, compteurs, N, hashes (tracabilite)

Ce script ne calcule AUCUNE statistique analytique (ni TF, ni DF, ni moyenne
mensuelle) : ces calculs sont faits par les jobs Java MapReduce.

Aucun user_id n'est lu en sortie : le champ n'est jamais ecrit.

Usage :
  python prep/prepare.py --input data/raw/Appliances.jsonl.gz \
                         --out data/prep/dev \
                         --config prep/nlp_config_v1.json \
                         --sample-per10k 200 --run-id dev
"""

import argparse
import gzip
import hashlib
import json
import os
import re
import sys
import time
from datetime import datetime, timezone

CHUNK = 1 << 20  # 1 MiB de lecture


# --------------------------------------------------------------------------
# Utilitaires
# --------------------------------------------------------------------------
def sha256_file(path):
    h = hashlib.sha256()
    with open(path, "rb") as f:
        while True:
            b = f.read(CHUNK)
            if not b:
                break
            h.update(b)
    return h.hexdigest()


def open_maybe_gzip(path):
    if path.endswith(".gz"):
        return gzip.open(path, "rt", encoding="utf-8", errors="replace")
    return open(path, "rt", encoding="utf-8", errors="replace")


def product_selected(parent_asin, sample_per10k):
    """Selection deterministe : aucun biais d'ordre, aucun aleatoire a rejouer."""
    digest = hashlib.sha256(parent_asin.encode("utf-8")).hexdigest()
    return (int(digest[:8], 16) % 10000) < sample_per10k


def decode_timestamp(value):
    """Retourne un datetime UTC, ou None. Gere secondes et millisecondes."""
    if value is None:
        return None
    try:
        ts = float(value)
    except (TypeError, ValueError):
        return None
    if ts <= 0:
        return None
    # Les timestamps en millisecondes sont > 1e11 ; on ramene tout en secondes.
    if ts > 1e11:
        ts = ts / 1000.0
    # Plage de validite du corpus : 1995-01-01 .. 2100-01-01
    if ts < 788918400 or ts > 4102444800:
        return None
    try:
        return datetime.fromtimestamp(ts, tz=timezone.utc)
    except (OverflowError, OSError, ValueError):
        return None


def review_key_of(parent_asin, asin, raw_timestamp, text):
    """Identifiant technique stable, non personnel, utilise pour dedupliquer."""
    payload = "\x1f".join([str(parent_asin), str(asin), str(raw_timestamp), str(text)])
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()[:20]


NUMBER_RE = re.compile(r"^[0-9]+$")


def tokenize(text, config):
    """Normalisation lexicale versionnee (voir nlp_config_v1.json)."""
    lowered = text.lower() if config["lowercase"] else text
    raw_tokens = re.findall(config["token_pattern"], lowered)

    stopwords = set(config["stopwords"])
    negations = set(config["negation_tokens"]) if config["keep_negations"] else set()
    min_len = int(config["min_token_length"])
    keep_numbers = bool(config["keep_numbers"])

    out = []
    for tok in raw_tokens:
        if len(tok) < min_len:
            continue
        if not keep_numbers and NUMBER_RE.match(tok):
            continue
        if tok in negations:          # negation conservee explicitement
            out.append(tok)
            continue
        if tok in stopwords:
            continue
        out.append(tok)
    return out


# --------------------------------------------------------------------------
# Programme principal
# --------------------------------------------------------------------------
def main():
    ap = argparse.ArgumentParser(description="P05 - preparateur streaming vers SILVER")
    ap.add_argument("--input", required=True, help="fichier .jsonl ou .jsonl.gz")
    ap.add_argument("--out", required=True, help="repertoire de sortie silver")
    ap.add_argument("--config", required=True, help="fichier nlp_config_*.json")
    ap.add_argument("--sample-per10k", type=int, default=200,
                    help="pourcentage de produits retenus en pour-mille (200 = 2%%)")
    ap.add_argument("--run-id", required=True, help="identifiant du run (dev, validation, ...)")
    ap.add_argument("--max-lines", type=int, default=0,
                    help="smoke test uniquement : s'arrete apres N lignes (0 = tout)")
    ap.add_argument("--max-reviews-per-product", type=int, default=0,
                    help="0 = garder tous les avis du produit retenu")
    args = ap.parse_args()

    if not os.path.exists(args.input):
        sys.exit("ERREUR : entree absente : " + args.input)
    if not (0 < args.sample_per10k <= 10000):
        sys.exit("ERREUR : --sample-per10k doit etre dans ]0, 10000]")

    with open(args.config, "r", encoding="utf-8") as f:
        config = json.load(f)

    out_dir = args.out
    tokens_dir = os.path.join(out_dir, "tokens")
    ratings_dir = os.path.join(out_dir, "ratings")
    rejects_dir = os.path.join(out_dir, "rejects")
    for d in (tokens_dir, ratings_dir, rejects_dir):
        os.makedirs(d, exist_ok=True)

    tokens_path = os.path.join(tokens_dir, "reviews_tokens.tsv")
    ratings_path = os.path.join(ratings_dir, "reviews_ratings.tsv")
    rejects_path = os.path.join(rejects_dir, "rejects.jsonl")

    counters = {
        "lines_total": 0,
        "json_invalid": 0,
        "missing_parent_asin": 0,
        "invalid_rating": 0,
        "invalid_timestamp": 0,
        "empty_text": 0,
        "not_selected": 0,
        "capped": 0,
        "duplicate": 0,
        "no_tokens_left": 0,
        "accepted": 0,
    }

    seen_keys = set()
    product_counts = {}
    tokens_total = 0
    started = time.time()

    with open_maybe_gzip(args.input) as fin, \
            open(tokens_path, "w", encoding="utf-8", newline="\n") as ftok, \
            open(ratings_path, "w", encoding="utf-8", newline="\n") as frat, \
            open(rejects_path, "w", encoding="utf-8", newline="\n") as frej:

        for line in fin:
            # Le plafond est testé AVANT de compter : lines_total reste exact.
            if args.max_lines and counters["lines_total"] >= args.max_lines:
                break
            counters["lines_total"] += 1

            line = line.strip()
            if not line:
                counters["json_invalid"] += 1
                continue

            try:
                rec = json.loads(line)
            except json.JSONDecodeError:
                counters["json_invalid"] += 1
                frej.write(json.dumps({"motif": "json_invalid", "ligne": counters["lines_total"]}) + "\n")
                continue
            if not isinstance(rec, dict):
                counters["json_invalid"] += 1
                continue

            parent = rec.get("parent_asin")
            if not isinstance(parent, str) or not parent.strip() or len(parent) > 64:
                counters["missing_parent_asin"] += 1
                frej.write(json.dumps({"motif": "missing_parent_asin", "ligne": counters["lines_total"]}) + "\n")
                continue
            parent = parent.strip()

            # 1. selection deterministe AVANT deduplication : la memoire reste bornee
            if not product_selected(parent, args.sample_per10k):
                counters["not_selected"] += 1
                continue

            try:
                rating = float(rec.get("rating"))
            except (TypeError, ValueError):
                counters["invalid_rating"] += 1
                frej.write(json.dumps({"motif": "invalid_rating", "parent_asin": parent}) + "\n")
                continue
            # Note attendue : entier de 1 a 5. On refuse une note non entiere
            # au lieu de l'arrondir (4,5 -> 4 changerait la classe low/neutral/high).
            if not (1 <= rating <= 5) or rating != int(rating):
                counters["invalid_rating"] += 1
                frej.write(json.dumps({"motif": "invalid_rating", "parent_asin": parent}) + "\n")
                continue
            rating_int = int(rating)

            raw_ts = rec.get("timestamp")
            dt = decode_timestamp(raw_ts)
            if dt is None:
                counters["invalid_timestamp"] += 1
                frej.write(json.dumps({"motif": "invalid_timestamp", "parent_asin": parent}) + "\n")
                continue
            month = dt.strftime("%Y-%m")

            text = rec.get("text")
            if not isinstance(text, str) or not text.strip():
                counters["empty_text"] += 1
                frej.write(json.dumps({"motif": "empty_text", "parent_asin": parent}) + "\n")
                continue

            rkey = review_key_of(parent, rec.get("asin", ""), raw_ts, text)
            if rkey in seen_keys:
                counters["duplicate"] += 1
                frej.write(json.dumps({"motif": "duplicate", "parent_asin": parent}) + "\n")
                continue
            seen_keys.add(rkey)

            tokens = tokenize(text, config)
            if not tokens and not config.get("keep_empty_documents", False):
                counters["no_tokens_left"] += 1
                frej.write(json.dumps({"motif": "no_tokens_left", "parent_asin": parent}) + "\n")
                continue

            if args.max_reviews_per_product:
                n_so_far = product_counts.get(parent, 0)
                if n_so_far >= args.max_reviews_per_product:
                    counters["capped"] += 1
                    continue

            flat = " ".join(tokens)
            ftok.write("\t".join([rkey, parent, month, str(rating_int), str(len(tokens)), flat]) + "\n")
            frat.write("\t".join([rkey, parent, month, str(rating_int)]) + "\n")

            counters["accepted"] += 1
            tokens_total += len(tokens)
            product_counts[parent] = product_counts.get(parent, 0) + 1

    elapsed = time.time() - started
    n_products = len(product_counts)

    manifest = {
        "run_id": args.run_id,
        "created_utc": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "source": {
            "path": os.path.abspath(args.input),
            "size_bytes": os.path.getsize(args.input),
            "sha256": sha256_file(args.input),
        },
        "nlp_config": {
            "path": os.path.abspath(args.config),
            "sha256": sha256_file(args.config),
            "version": config.get("version"),
        },
        "selection": {
            "method": "sha256(parent_asin) mod 10000 < sample_per10k",
            "sample_per10k": args.sample_per10k,
            "max_lines": args.max_lines,
            "max_reviews_per_product": args.max_reviews_per_product,
        },
        "counters": counters,
        "stats": {
            "products": n_products,
            "reviews": counters["accepted"],
            "tokens_total": tokens_total,
            "avg_tokens_per_review": round(tokens_total / counters["accepted"], 3) if counters["accepted"] else 0.0,
            "elapsed_seconds": round(elapsed, 2),
        },
        # N du TF-IDF = nombre de produits avec au moins un document textuel valide
        "n_products_for_tfidf": n_products,
        "outputs": {
            "tokens": os.path.abspath(tokens_path),
            "ratings": os.path.abspath(ratings_path),
            "rejects": os.path.abspath(rejects_path),
            "tokens_sha256": sha256_file(tokens_path),
            "ratings_sha256": sha256_file(ratings_path),
        },
    }

    manifest_path = os.path.join(out_dir, "manifest_prep.json")
    with open(manifest_path, "w", encoding="utf-8", newline="\n") as f:
        json.dump(manifest, f, indent=2, ensure_ascii=False)

    print("Termine en %.1f s" % elapsed)
    print("lignes lues            : %d" % counters["lines_total"])
    print("avis acceptes          : %d" % counters["accepted"])
    print("produits (N du TF-IDF) : %d" % n_products)
    print("avis rejetes           : %d" % sum(
        counters[k] for k in ("json_invalid", "missing_parent_asin", "invalid_rating",
                              "invalid_timestamp", "empty_text", "duplicate", "no_tokens_left")))
    print("non selectionnes       : %d" % counters["not_selected"])
    print("manifeste              : %s" % manifest_path)


if __name__ == "__main__":
    main()
