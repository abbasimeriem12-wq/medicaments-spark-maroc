"""Configuration + correspondance des colonnes (à adapter aux vrais noms du fichier)."""
import re, unicodedata

DATA_URL = "https://data.gov.ma/data/fr/dataset/referentiel-des-medicaments"  # fichier : ref-des-medicaments-cnops-2014
RAW_FILE = "data/raw/medicaments.xlsx"       # fichier téléchargé depuis data.gov.ma
CLEAN_CSV = "data/medicaments_clean.csv"
STREAM_DIR = "data/stream_in"                # dossier surveillé par Structured Streaming
BRONZE, CKPT, RESULTS = "data/bronze", "data/checkpoint", "results"

# nom logique -> noms possibles de la colonne (après normalisation : minuscules, sans accents, "_")
COLS = {
    "nom":       ["nom", "nom_commercial", "designation"],
    "forme":     ["forme", "forme_galenique"],
    "dosage":    ["dosage1", "dosage", "dosage_1"],
    "substance": ["substance_active", "dci1", "dci", "substances"],
    "unite":     ["unite_dosage1", "unite_dosage", "unite"],
    "type":      ["princeps_generique", "type", "princeps_ou_generique"],
    "ppv":       ["ppv", "prix_public_de_vente", "prix_public"],
    "ph":        ["ph", "prix_hopital", "prix_hospitalier"],
    "br":        ["prix_br", "base_de_remboursement", "base_remboursement", "br"],
    "taux":      ["taux_remboursement", "taux_de_remboursement"],
}

def norm(c):
    c = unicodedata.normalize("NFKD", str(c)).encode("ascii", "ignore").decode()
    return re.sub(r"[^a-z0-9]+", "_", c.lower()).strip("_")

def rename_map(columns):
    m = {}
    for logical, cands in COLS.items():
        for c in columns:
            if norm(c) in cands and c not in m:
                m[c] = logical
                break
    return m
