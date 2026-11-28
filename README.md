# 💊 Médicaments au Maroc : prix, remboursement et génériques

Mini-projet du contrôle **Processus décisionnel Big Data** (5ᵉ année IA & Data, EMSI).
Pipeline complet **Spark Structured Streaming → Spark SQL → Spark MLlib**, intégré dans une application Streamlit dont le backend de traitement est Apache Spark.

> **Groupe** : *Prénom NOM, Prénom NOM, Prénom NOM*
> **Enseignants** : Pr. Boubker Sbihi et Pr. Ghizlane Bouahouat

## 1. Problématique

> Comment analyser et modéliser la structure des prix des médicaments au Maroc (prix public de vente, prix hôpital, base de remboursement, princeps vs générique) afin d'estimer le reste à charge des patients, de détecter les prix atypiques et d'aider à la décision en matière de politique de remboursement et de promotion des génériques ?

**Intérêt décisionnel** : mesurer l'économie possible par substitution générique, cibler les audits de prix, et adapter le remboursement selon les gammes de prix.

## 2. Données

| | |
|---|---|
| **Portail** | [data.gov.ma](https://data.gov.ma) : thématique Santé |
| **Fiche du jeu de données** | https://data.gov.ma/data/fr/dataset/referentiel-des-medicaments |
| **Fichier utilisé** | `ref-des-medicaments-cnops-2014.xlsx` (copie dans `data/raw/medicaments.xlsx`) |
| **Taille** | 5 917 médicaments, 12 colonnes |

Colonnes : `CODE`, `NOM`, `DCI1` (substance active), `DOSAGE1`, `UNITE_DOSAGE1`, `FORME`, `PRESENTATION`, `PPV` (prix public de vente), `PH` (prix hôpital), `PRIX_BR` (base de remboursement), `PRINCEPS_GENERIQUE` (P/G), `TAUX_REMBOURSEMENT` (0 % ou 70 %).

## 3. Architecture

```
 Excel (data.gov.ma)
        │  collect.py prepare        harmonisation des colonnes -> CSV
        ▼
 Flux simulé (lots CSV déposés toutes les N secondes)
        │  Spark Structured Streaming (foreachBatch, 1 fichier / micro-batch)
        ▼
 Table brute Parquet (data/bronze)
        │  Spark SQL : nettoyage, variables dérivées, agrégations, fenêtres
        ▼
 Spark MLlib : Random Forest (classification) + KMeans (segmentation)
        │
        ▼
 results/*.csv, metrics.json  ──►  Application Streamlit (app.py)
```

| Étape demandée | Réalisation |
|---|---|
| Collecte | `collect.py` : lecture du fichier data.gov.ma, harmonisation |
| Temps réel | `pipeline.py ingest` : Structured Streaming sur un flux simulé par l'arrivée progressive de lots (accepté par l'énoncé) |
| Prétraitement Spark SQL | `pipeline.py analyse` : typage, label, reste à charge, agrégations, économie générique, prix atypiques (fenêtres `OVER`) |
| Machine learning MLlib | Random Forest (princeps vs générique) et KMeans (4 gammes de prix) |
| Application avec backend Spark | `app.py` (Streamlit) lance les jobs Spark et affiche les résultats |
| Restitution | Notebook, rapport et présentation |

## 4. Structure du dépôt

```
├── app.py                          Application Streamlit
├── pipeline.py                     Streaming + Spark SQL + MLlib
├── collect.py                      Préparation des données et flux simulé
├── config.py                       Chemins et correspondance des colonnes
├── medicaments_spark_notebook.ipynb  Notebook commenté et exécuté
├── requirements.txt
├── data/raw/medicaments.xlsx       Jeu de données
└── results/                        Résultats produits par Spark (CSV, JSON)
```

## 5. Installation

**Prérequis** : Python 3.11 ou 3.12 recommandé, **Java 17** (nécessaire à Spark).

```bash
git clone https://github.com/abbasimeriem12-wq/medicaments-spark-maroc.git
cd medicaments-spark-maroc
pip install -r requirements.txt
```

**Windows uniquement** : Spark a besoin de `winutils.exe` et `hadoop.dll` (Hadoop 3.3.x) dans `C:\hadoop\bin`, puis, dans chaque nouveau terminal :

```powershell
$env:HADOOP_HOME = "C:\hadoop"
$env:PATH = "C:\hadoop\bin;" + $env:PATH
```

## 6. Lancement

```bash
# 1. Préparer les données
python collect.py prepare

# 2. Flux en temps réel : deux terminaux en même temps
python pipeline.py ingest 90          # Terminal A : Spark écoute le dossier de flux
python collect.py stream 10 3         # Terminal B : dépose 10 lots, un toutes les 3 s

# 3. Prétraitement Spark SQL + machine learning
python pipeline.py analyse

# 4. Application
python -m streamlit run app.py        # http://localhost:8501
```

Le **notebook** reprend toutes ces étapes avec des explications : `python -m notebook`, ouvrir `medicaments_spark_notebook.ipynb`, puis *Run All Cells*.

## 7. Résultats

| Indicateur | Valeur |
|---|---|
| Médicaments ingérés (streaming) | 5 917 |
| Après nettoyage (PPV > 0, doublons retirés) | 5 048 |
| Classification princeps/générique : AUC ROC | ≈ 0,80 |
| Classification : accuracy / F1 | ≈ 0,73 à 0,74 |
| Substances comparables (princeps et générique) | 195 |
| Économie médiane générique vs princeps | ≈ 20 % |
| Prix atypiques détectés (|z| > 2,5) | 6 |

Les valeurs peuvent varier légèrement d'une exécution à l'autre.

**Lecture** : les génériques sont en moyenne bien moins chers que les princeps et laissent un reste à charge plus faible. Le niveau de prix et le rapport PH/PPV distinguent raisonnablement les deux catégories, sans que ce soit parfait. Les détails et les graphiques sont dans le notebook.

## 8. Captures de l'application

*Ajouter ici 3 ou 4 captures dans un dossier `docs/`, par exemple :*

```markdown
![Flux](docs/flux.png)
![Modèle](docs/modele.png)
```

## 9. Limites

- **Données de 2014** (référentiel CNOPS) : les prix ont évolué depuis.
- **Volume modeste** (≈ 5 900 lignes) : l'aspect Big Data est démontré par l'architecture, pas par la taille.
- **Prix hôpital manquant** (valeur 0) pour environ 400 médicaments.
- **Flux simulé** à partir d'un fichier statique, sans dimension temporelle réelle.
- **Comparaison par substance** sans distinction fine du dosage et de la forme.

## 10. Pistes d'amélioration

Données plus récentes avec historique des prix, appariement par substance, dosage et forme, validation croisée et réglage des hyperparamètres, et déploiement sur **Databricks**.

## 11. Outils utilisés

Apache Spark (PySpark : Structured Streaming, Spark SQL, MLlib), pandas, Streamlit, Jupyter, matplotlib.
*(Si l'IA a été utilisée comme aide, l'indiquer ici selon les consignes de l'école.)*
