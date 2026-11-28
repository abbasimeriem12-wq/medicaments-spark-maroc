# Médicaments Maroc : pipeline Spark
Source : https://data.gov.ma/data/fr/dataset/referentiel-des-medicaments

1. `pip install -r requirements.txt` (Java 11/17 requis pour Spark)
2. Le fichier est déjà dans `data/raw/medicaments.xlsx`
3. `python collect.py prepare` (vérifier les colonnes reconnues, ajuster `config.COLS`)
4. Terminal A : `python pipeline.py ingest 60`   Terminal B : `python collect.py stream 10 4`
5. `python pipeline.py analyse`
6. `streamlit run app.py`
