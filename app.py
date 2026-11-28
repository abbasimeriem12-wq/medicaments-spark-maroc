"""Interface Streamlit : lance les jobs Spark (backend) et affiche leurs résultats.  streamlit run app.py"""
import json, subprocess, sys, os
import pandas as pd, streamlit as st

st.set_page_config(page_title="Médicaments Maroc", layout="wide")
st.title("💊 Référentiel des médicaments : prix, remboursement et génériques")
R = "results"
rd = lambda n: pd.read_csv(f"{R}/{n}.csv") if os.path.exists(f"{R}/{n}.csv") else None

with st.sidebar:
    st.header("Backend Spark")
    if st.button("1. Lancer le flux simulé"):
        subprocess.Popen([sys.executable, "collect.py", "stream", "10", "4"])
        subprocess.Popen([sys.executable, "pipeline.py", "ingest", "60"])
        st.info("Flux démarré (≈ 1 min).")
    if st.button("2. Lancer analyse + ML"):
        with st.spinner("Spark SQL + MLlib en cours..."):
            r = subprocess.run([sys.executable, "pipeline.py", "analyse"], capture_output=True, text=True)
        st.success("Terminé") if r.returncode == 0 else st.error(r.stderr[-1500:])
    st.caption("Données : data.gov.ma / referentiel-des-medicaments")

t1, t2, t3, t4, t5 = st.tabs(["Flux", "Agrégations SQL", "Modèle MLlib", "Prix atypiques", "Économies génériques"])
with t1:
    if os.path.exists(f"{R}/stream_log.json"):
        log = pd.DataFrame(json.load(open(f"{R}/stream_log.json")))
        st.bar_chart(log.set_index("t")["lignes"]); st.metric("Lignes ingérées", int(log["lignes"].sum()))
    else:
        st.write("Aucun flux exécuté.")
with t2:
    for n, title in [("agg_type", "Princeps vs générique"), ("agg_substance", "Top substances actives (DCI)"), ("agg_forme", "Formes")]:
        df = rd(n)
        if df is not None:
            st.subheader(title); st.dataframe(df, use_container_width=True)
with t3:
    if os.path.exists(f"{R}/metrics.json"):
        m = json.load(open(f"{R}/metrics.json"))
        cols = st.columns(4)
        for c, k in zip(cols, ["AUC_ROC", "accuracy", "f1", "recall"]):
            c.metric(k, f"{m[k]:.3f}")
        st.subheader("Matrice de confusion"); st.dataframe(rd("confusion"))
        st.subheader("Segments de prix (KMeans)"); st.dataframe(rd("segments_prix"))
with t4:
    df = rd("anomalies")
    if df is not None: st.dataframe(df, use_container_width=True)
with t5:
    df = rd("economie_generique")
    if df is not None:
        st.dataframe(df, use_container_width=True)
        st.bar_chart(df.head(15).set_index("substance")["economie_pct"])
