"""Collecte + simulation du flux.
  python collect.py prepare            -> lit le fichier data.gov.ma, harmonise les colonnes
  python collect.py stream 10 5        -> dépose 10 lots, un toutes les 5 s (flux simulé)
"""
import os, sys, time
import numpy as np, pandas as pd
from config import *

def prepare():
    if RAW_FILE.endswith((".xls", ".xlsx")):
        df = pd.read_excel(RAW_FILE)          # si l'en-tête n'est pas en ligne 1 : header=N
    else:
        df = pd.read_csv(RAW_FILE, sep=None, engine="python")
    print("Colonnes trouvées :", list(df.columns))
    df = df.rename(columns=rename_map(df.columns))
    missing = [c for c in COLS if c not in df.columns]
    if missing:
        print("⚠ Colonnes non reconnues (à ajouter dans config.COLS) :", missing)
    for c in missing:
        df[c] = None
    os.makedirs("data", exist_ok=True)
    df[list(COLS)].to_csv(CLEAN_CSV, index=False)
    print(f"{len(df)} lignes -> {CLEAN_CSV}")

def stream(batches=10, delay=5):
    df = pd.read_csv(CLEAN_CSV).sample(frac=1, random_state=42)
    os.makedirs(STREAM_DIR, exist_ok=True)
    for i, idx in enumerate(np.array_split(np.arange(len(df)), batches)):
        chunk = df.iloc[idx]
        tmp = os.path.join(STREAM_DIR, f".tmp_{i}")          # fichier caché -> ignoré par Spark
        chunk.to_csv(tmp, index=False)
        os.replace(tmp, os.path.join(STREAM_DIR, f"batch_{i:03d}.csv"))   # dépôt atomique
        print(f"lot {i+1}/{batches} déposé ({len(chunk)} lignes)")
        time.sleep(delay)

if __name__ == "__main__":
    if sys.argv[1] == "prepare":
        prepare()
    else:
        stream(int(sys.argv[2]) if len(sys.argv) > 2 else 10, float(sys.argv[3]) if len(sys.argv) > 3 else 5)
