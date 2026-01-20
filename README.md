# 📊 Pipeline BigData - Pandas vs PySpark

Pipeline de données avec architecture Medallion (Bronze → Silver → Gold) implémenté en **Pandas** et **PySpark**, avec benchmark comparatif.

## 🚀 Démarrage rapide

### 1. Lancer l'infrastructure

```bash
docker compose up -d
```

Cela démarre :
- **MinIO** (stockage S3) : http://localhost:9001 (admin: `minioadmin/minioadmin`)
- **Spark** (1 master + 2 workers) : http://localhost:8080
- **Prefect** (orchestration) : http://localhost:4200

### 2. Installer les dépendances Python

```bash
python -m venv venv
source venv/bin/activate  # ou venv\Scripts\activate sur Windows
pip install -r requirements.txt
```

### 3. Lancer le Benchmark (Pandas vs PySpark)

```bash
streamlit run benchmark_app.py
```

Compare les performances des deux pipelines et stocke les résultats.

### 4. Voir le Dashboard Analytics

```bash
streamlit run streamlit_app.py
```

Affiche les KPIs business, segmentation RFM, analyse de cohortes, etc.

## 📁 Structure

```
├── flows/                    # Pipelines de données
│   ├── bronze_ingestion.py         # Ingestion Pandas
│   ├── bronze_ingestion_spark.py   # Ingestion PySpark
│   ├── silver_transformations.py   # Nettoyage Pandas
│   ├── silver_transformations_spark.py
│   ├── gold_transformations.py     # Agrégations Pandas
│   └── gold_transformations_spark.py
├── data/sources/             # Données CSV sources
├── benchmark_app.py          # App Streamlit benchmark
├── streamlit_app.py          # Dashboard analytics
└── docker-compose.yml        # Infrastructure
```

## 🧾 Génération des données

Le dépôt contient des scripts utilitaires pour générer des jeux de données de tests utilisés par les pipelines (Bronze → Silver → Gold). Les scripts enregistrent des CSV dans `data/sources/`.

- **`script/generate_data.py`** : génère un fichier `clients.csv` (ex. 1500 clients).
- **`script/generate_data_achats.py`** : génère un fichier `achats.csv` (ex. 1500 achats).
- **`script/generate_large_dataset.py`** : générateur interactif pour jeux de données plus grands (présets `small`, `medium`, `large`, `xlarge`).

Exemples d'utilisation (depuis la racine du projet) :

```bash
python -m venv venv
source venv/bin/activate
pip install -r requirements.txt

# Générer un jeu de données client simple
python script/generate_data.py

# Générer un petit fichier d'achats
python script/generate_data_achats.py

# Générer un dataset de benchmark (choisir le preset lorsqu'on vous le demande)
python script/generate_large_dataset.py
```

Les fichiers générés sont enregistrés dans `data/sources/` et peuvent ensuite être poussés vers MinIO ou directement consommés par les pipelines. Si vous utilisez les orchestrations/containers (docker compose), vérifiez que le dossier `data` est monté/accessible depuis les services qui en ont besoin.

Remarques:
- Les scripts utilisent `faker` pour les données synthétiques et sont deterministes (graines fixes) pour reproductibilité.
- `generate_large_dataset.py` affiche des presets et des informations d'estimation avant génération.

## 🗄️ Buckets MinIO

| Pandas | PySpark |
|--------|---------|
| `sources` | `sources-spark` |
| `bronze` | `bronze-spark` |
| `silver` | `silver-spark` |
| `gold` | `gold-spark` |
