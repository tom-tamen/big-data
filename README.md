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

## 🗄️ Buckets MinIO

| Pandas | PySpark |
|--------|---------|
| `sources` | `sources-spark` |
| `bronze` | `bronze-spark` |
| `silver` | `silver-spark` |
| `gold` | `gold-spark` |
