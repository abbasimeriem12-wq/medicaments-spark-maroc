# Contribution Databricks — Projet « Médicaments au Maroc »

Ce dossier documente et exporte la partie Databricks du projet `medicaments-spark-maroc` : un pipeline de données de bout en bout (ingestion → streaming → transformations SQL → machine learning → validation), orchestré par un Lakeflow Job et supervisé par un tableau de bord AI/BI.

Tous les chiffres présentés ci-dessous sont des **valeurs réellement mesurées** lors de l'exécution de référence du pipeline (run de job n° 989832581238732, exécuté le 14 décembre 2026, durée totale 5 min 26 s).

---

## 1. Objectifs du projet

- **Centraliser** la nomenclature des médicaments commercialisés au Maroc (source Excel historique du dépôt) sur une plateforme analytique gouvernée (Unity Catalog + Delta Lake).
- **Industrialiser l'ingestion** : lecture par lot simulée en streaming (Structured Streaming) avec points de reprise (checkpoints).
- **Analyser** les prix (PPV — prix public de vente), le taux de remboursement et la substitution princeps/générique.
- **Détecter les prix atypiques** et **quantifier les économies potentielles** par substitution aux génériques.
- **Segmenter les prix** (KMeans) et **prédire le type** princeps/générique (Random Forest).
- **Valider automatiquement** chaque exécution du pipeline (49 tests d'acceptation) et **publier** les indicateurs dans un tableau de bord décisionnel.

## 2. Architecture Databricks

```mermaid
flowchart TD
    A["Excel source — nomenclature médicaments"] --> B["00_setup + 01_ingestion"]
    B -->|"CSV nettoyé, découpé en 10 batchs"| V[("Volume UC\n/Volumes/workspace/medicaments/data")]
    V -->|"batches/ · 10 CSV (592×7 + 591×3)"| S["02_streaming\nStructured Streaming\nmaxFilesPerTrigger=1 + checkpoint"]
    S --> BR[("bronze_medicaments\nDelta — 5 917 lignes")]
    BR --> SQL["03_spark_sql\nTransformations Spark SQL"]
    SQL --> SV[("silver_medicaments\nDelta — 5 048 lignes")]
    SQL --> G1[("gold_comparaison · gold_economies\ngold_prix_atypiques")]
    SV --> ML["04_machine_learning\nMLlib + MLflow"]
    ML --> G2[("gold_predictions · gold_clusters\ngold_cluster_summary · gold_ml_metrics")]
    ML -->|"identifiants de runs MLflow (task values)"| VAL["05_validation\n49 tests d'acceptation"]
    G1 --> VAL
    G2 --> VAL
    VAL --> G3[("gold_validation_results")]
    G1 --> DASH["Tableau de bord AI/BI\nMédicaments Maroc — Decision Support"]
    G2 --> DASH
    JOB["Lakeflow Job — 6 tâches séquentielles\nCompute serverless + environnement personnalisé"] --> B
    JOB --> S
    JOB --> SQL
    JOB --> ML
    JOB --> VAL
```

## 3. Unity Catalog, Volumes et Delta Lake

- **Unity Catalog** : toutes les tables du projet résident dans le schéma `workspace.medicaments` (catalogue `workspace`), avec gouvernance centralisée des accès.
- **Volume UC** : `/Volumes/workspace/medicaments/data` héberge les fichiers du pipeline :
  - `raw/` — fichier Excel source ;
  - `batches/` — 10 CSV produits par `01_ingestion` (7 batchs de 592 lignes, 3 de 591 lignes) ;
  - `streaming/` — zone d'entrée du stream ;
  - `checkpoints/` — état Structured Streaming (reprise sans perte ni doublon).
- **Delta Lake** : toutes les tables (bronze, silver, gold) sont des tables gérées au format Delta (transactions ACID, historique de versions, Time Travel).

## 4. Architecture Bronze / Silver / Gold

| Couche | Table | Contenu | Lignes (mesuré) |
| --- | --- | --- | --- |
| Bronze | `bronze_medicaments` | Copie fidèle de la source (12 colonnes en texte + `ingestion_timestamp`, `source_file`) | 5 917 |
| Silver | `silver_medicaments` | Nettoyage : TRIM/UPPER, cast numérique sécurisé, label princeps/générique, ratios de prix | 5 048 |
| Gold | `gold_comparaison` | Comparaison princeps (2 586) / générique (2 462) au niveau Silver | 2 |
| Gold | `gold_economies` | Économies potentielles par substitution générique (par substance) | 271 |
| Gold | `gold_prix_atypiques` | Prix atypiques détectés par z-score | 6 |
| Gold | `gold_predictions` | Prédictions Random Forest sur l'ensemble de test | 971 |
| Gold | `gold_clusters` | Cluster KMeans de chaque médicament | 5 048 |
| Gold | `gold_cluster_summary` | Statistiques par cluster (prix min/max/moyen, reste à charge) | 4 |
| Gold | `gold_ml_metrics` | Métriques ML par modèle | 4 |
| Gold | `gold_validation_results` | Résultats des tests de validation (persistés par run) | 49 (dernier run) |

Nettoyage Silver : 5 917 → 5 048 lignes (rétention de 85,31 % ; 869 médicaments écartés, essentiellement faute de PPV exploitable).

## 5. Structured Streaming et gestion des checkpoints

Le notebook `02_streaming` ingère les CSV du volume comme un flux :
- `spark.readStream` sur `batches/` avec `maxFilesPerTrigger=1` (simulation d'arrivée séquentielle des batchs) ;
- écriture en mode `append` vers `bronze_medicaments` ;
- **checkpoint** sous `/Volumes/workspace/medicaments/data/checkpoints` : Spark y enregistre l'offset et l'état du stream, garantissant un traitement **exactly-once** — une ré-exécution reprend sans dupliquer les fichiers déjà traités (vérifié par les tests `bronze_duplicate_source_records` = 0).

## 6. Transformations Spark SQL

Le notebook `03_spark_sql` transforme la couche Silver et produit les tables Gold métier :
- normalisation des libellés (TRIM, UPPER), dérivation du `label` princeps/générique et du `reste_a_charge` ;
- ratios de prix (`ph_ratio`, `br_ratio`) et `ln_ppv` pour le ML ;
- agrégations par type (comparaison princeps/générique), par substance (économies potentielles, % d'économie) ;
- détection des prix atypiques par **z-score** (> |3|) : 6 médicaments identifiés.

## 7. Machine Learning — Random Forest et KMeans

### Random Forest — classification princeps / générique
- Caractéristiques : `ln_ppv`, `ph_ratio`, `br_ratio`, `dosage_num`, `rembourse` (5 variables).
- Découpage : 4 077 entraînement / 971 test (80/20).
- Hyperparamètres : 50 arbres, profondeur max 5, seed 42.
- **Résultats mesurés** : accuracy 0,7003 · F1 0,7004 · AUC ROC 0,7608.

### KMeans — segmentation des prix
- Caractéristiques : `ln_ppv`, `ph_ratio`, `br_ratio` (standardisées).
- Hyperparamètres : k = 4, seed 42.
- **Silhouette mesuré** : 0,3035 (segmentation exploitable mais avec des chevauchements — voir limitations).

Les 5 048 médicaments sont répartis dans 4 clusters de prix (résumés dans `gold_cluster_summary` : effectif, prix min/max/moyen, reste à charge moyen).

## 8. MLflow — suivi des expériences

- Expérience : expérience notebook de `04_machine_learning` (MLflow 3.12.0).
- Runs : `RandomForest_Medicaments` et `KMeans_Medicaments` — paramètres, métriques et modèles journalisés automatiquement.
- Les runs produits par le Job portent les tags `mlflow.databricks.jobID` et `mlflow.databricks.jobRunID`, ce qui permet de rattacher chaque run ML à l'exécution du pipeline qui l'a produit.
- Le notebook `05_validation` récupère **strictement** les identifiants des runs de l'exécution courante via des **task values** publiées par `04_machine_learning` (aucune valeur de débogage ni repli sur un run historique) et vérifie que chaque run est `FINISHED`.

## 9. Tableau de bord AI/BI

Tableau de bord « **Médicaments Maroc — Decision Support** », exporté dans ce dossier : `dashboard/medicaments.lvdash.json`.
- **Page « Vue décisionnelle »** : 4 compteurs (5 917 ingérés, 5 048 analysés, 271 substances comparables, 6 prix atypiques), répartition princeps/générique, prix moyen et reste à charge par type, taux de remboursement moyen, top 10 des économies potentielles, table des prix atypiques.
- **Page « Performance technique »** : ingestion cumulative et par batch (Structured Streaming), compteurs Accuracy/F1/AUC du Random Forest, silhouette KMeans, effectifs et prix moyens par cluster, résumé des clusters (format MAD).
- Tous les jeux de données interrogent directement les tables Gold du schéma `workspace.medicaments`.

## 10. Orchestration — Lakeflow Jobs

Le Job `Medicaments_End_to_End_Pipeline` (exporté dans `jobs/pipeline.job.json`) enchaîne 6 tâches notebook sur du **compute serverless** avec un environnement personnalisé (version 5, dépendance `mlflow`), `max_concurrent_runs = 1` :

| Ordre | Tâche | Notebook | Durée (run de référence) |
| --- | --- | --- | --- |
| 1 | Setup | `00_setup` | ≈ 48 s |
| 2 | Data_Ingestion | `01_ingestion` | ≈ 39 s |
| 3 | Structured_Streaming | `02_streaming` | ≈ 88 s |
| 4 | Spark_SQL | `03_spark_sql` | ≈ 45 s |
| 5 | Machine_Learning | `04_machine_learning` | ≈ 61 s |
| 6 | Validation | `05_validation` | ≈ 43 s |

Déclenchement manuel (aucune planification), file d'attente activée, cible de performance `PERFORMANCE_OPTIMIZED`. **Durée totale du run de référence : 5 min 26 s** (statut SUCCESS, les 6 tâches SUCCESS).

## 11. Validation automatisée et résultats d'exécution

Le notebook `05_validation` s'exécute comme dernière tâche du Job et applique **49 tests d'acceptation** :
- **Bronze vs source d'origine** : relit les 10 CSV source du volume et compare (comptages par batch, multiset exact dans les deux sens `exceptAll`, unicité de `CODE` mesurée — jamais supposée) ;
- **Silver** : 5 048 lignes, aucun PPV nul/négatif, labels binaires valides ;
- **Gold** : existence et non-vacuité des 7 tables, labels de `gold_predictions` valides, 4 clusters KMeans distincts ;
- **Métriques ML** : non-null, finies, dans les plages valides (accuracy/f1/AUC ∈ [0,1], silhouette ∈ [−1,1]) ;
- **MLflow** : les deux runs de l'exécution courante sont `FINISHED` et correctement tagués.

Modèle de sévérité : `CRITICAL` (échec = échec du pipeline) vs `INFORMATIONAL` (journalisé sans échec — cas d'une table `gold_prix_atypiques` vide, résultat métier légitime). Les résultats sont persistés dans `workspace.medicaments.gold_validation_results` avant le récapitulatif final, qui interrompt le Job en cas d'échec CRITIQUE.

**Résultats du run de référence (14/12/2026)** : 49/49 tests PASS — 48 CRITICAL PASS et 1 INFORMATIONAL PASS (`gold_prix_atypiques`, row_count = 6), 0 FAIL. Export CSV : `results/validation_results.csv`. Métriques ML avec identifiants MLflow : `results/ml_performance_metrics.csv`.

## 12. Reproduire le projet dans un autre workspace Databricks

1. **Créer le schéma et le volume** : catalogue/schéma `workspace.medicaments` (ou adapter la constante `DB` dans les notebooks) et volume `workspace.medicaments.data` ; y charger le fichier Excel source dans `raw/`.
2. **Importer les 6 notebooks** de `databricks/` (00 à 05) — le Job référence leur chemin sous `databricks/…` du dossier Git.
3. **Créer le Job** à partir de `jobs/pipeline.job.json` (API Jobs 2.2 : payload `settings` utilisable tel quel via l'UI *Create job → Import* ou `POST /api/2.2/jobs/create`).
4. **Vérifier l'environnement** : l'environnement serveurless `ml_mlib_mlflow_env` (version 5, dépendance `mlflow`) est recréé automatiquement avec le Job ; aucun cluster dédié n'est requis.
5. **Lancer le Job** (déclenchement manuel) : environ 5 à 6 minutes sur compute serverless.
6. **Importer le tableau de bord** : fichier `dashboard/medicaments.lvdash.json` (UI Dashboards → importer le fichier JSON).

### Identifiants spécifiques au workspace à adapter après import

| Élément | Valeur exportée | À faire après import |
| --- | --- | --- |
| Chemins des notebooks (tâches du Job) | `/Users/assia.elkhattat.aek@gmail.com/medicaments-spark-maroc/databricks/…` | Remplacer par le chemin des notebooks importés dans le workspace cible |
| Catalogue / schéma | `workspace.medicaments` | Adapter la constante `DB` des notebooks si le catalogue diffère |
| Volume de données | `/Volumes/workspace/medicaments/data` | Recréer le volume et recharger `raw/` ; le dossier `batches/` est régénéré par `01_ingestion` |
| Expérience MLflow | Expérience notebook de `04_machine_learning` | Rien à faire : l'expérience suit l'emplacement du notebook |
| Jeux de données du tableau de bord | Requêtes SQL sur `workspace.medicaments.*` | Fonctionnent dès que le schéma est recréé avec le même nom |

Aucune information d'identification, jeton ou secret n'est nécessaire : le pipeline n'utilise aucune connexion externe et s'appuie uniquement sur l'authentification du workspace.

## 13. Limitations

### Techniques
- **Streaming simulé** : la source est un dossier de fichiers (micro-batchs `maxFilesPerTrigger=1`), pas une source temps réel (Kafka/API) ; le checkpoint garantit l'idempotence mais le flux s'arrête quand les 10 CSV sont traités.
- **Job à déclenchement manuel** : aucune planification ; un rafraîchissement périodique nécessiterait d'ajouter un déclencheur au Job.
- **Modèle non déployé** : les modèles sont journalisés dans MLflow mais pas servis (pas d'endpoint de serving) ; pas de ré-entraînement planifié.
- **Métriques ML modestes** : accuracy ≈ 0,70 et silhouette ≈ 0,30 — typique avec seulement 5 variables de prix issues de la nomenclature ; l'ajout de variables (volume de ventes, dates, laboratoires) améliorerait la discrimination.
- **Identifiants liés au run** : les CSV de `results/` et le run MLflow référencés correspondent à l'exécution de référence du 14/12/2026 ; toute nouvelle exécution produit ses propres identifiants (les tests de validation les vérifient automatiquement).

### Jeu de données (historique)
- **Photographie figée** : la nomenclature est un extrait historique ; ni les révisions tarifaires ni les entrées/sorties de médicaments ne sont suivies dans le temps (pas de dimension temporelle).
- **Perte au nettoyage** : 869 médicaments sur 5 917 (14,7 %) sont écartés en Silver, majoritairement faute de PPV exploitable — les analyses portent donc sur 5 048 lignes.
- **Périmètre limité** : seules 12 colonnes de la nomenclature sont exploitées (pas de données de consommation, de ventes, de CNAM ni d'hôpitaux).
- **Prix de référence** : les analyses reposent sur le PPV/public de la source ; elles ne reflètent pas les prix effectivement pratiqués.

## 14. Contenu de ce dossier

```
databricks/
├── README_DATABRICKS.md          ← ce document
├── 00_setup                      ← schéma / volume / nettoyage des tables (si recréation)
├── 01_ingestion                  ← Excel source → CSV nettoyés découpés en 10 batchs
├── 02_streaming                  ← Structured Streaming + checkpoints → bronze_medicaments
├── 03_spark_sql                  ← transformations Silver + tables Gold métier
├── 04_machine_learning           ← Random Forest + KMeans + suivi MLflow
├── 05_validation                  ← 49 tests d'acceptation + persistance des résultats
├── dashboard/
│   └── medicaments.lvdash.json   ← export du tableau de bord AI/BI
├── jobs/
│   └── pipeline.job.json         ← export de la configuration du Lakeflow Job
└── results/
    ├── validation_results.csv    ← 49 résultats de validation du run de référence
    └── ml_performance_metrics.csv ← métriques ML + identifiants de runs MLflow
```

Les fichiers originaux du projet (partie Python/Spark locale de l'équipe) et les contributions des autres membres du dépôt ne sont **pas modifiés** par cet export.
