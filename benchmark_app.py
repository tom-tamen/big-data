"""
Benchmark Pandas vs PySpark Pipeline - Streamlit Application
============================================================
Execute le flow complet (Bronze -> Silver -> Gold) avec les deux frameworks
et affiche les résultats comparatifs dans une interface Streamlit.
"""

import io
import json
import time
import sys
import os
from datetime import datetime
from pathlib import Path
from dataclasses import dataclass, asdict
from typing import Optional

import pandas as pd
import streamlit as st
import plotly.express as px
import plotly.graph_objects as go
from plotly.subplots import make_subplots

# Ajout du path pour les imports
sys.path.insert(0, str(Path(__file__).parent / "flows"))

from flows.config import get_minio_client, BUCKET_BENCHMARK


@dataclass
class StageResult:
    """Résultat d'une étape du pipeline."""
    stage: str
    framework: str
    duration_sec: float
    rows_processed: int
    success: bool
    error: Optional[str] = None
    timestamp: str = ""
    
    def __post_init__(self):
        if not self.timestamp:
            self.timestamp = datetime.now().isoformat()


@dataclass
class BenchmarkResult:
    """Résultat complet d'un benchmark."""
    framework: str
    total_duration_sec: float
    stages: list
    success: bool
    timestamp: str = ""
    data_size: dict = None
    
    def __post_init__(self):
        if not self.timestamp:
            self.timestamp = datetime.now().isoformat()
        if self.data_size is None:
            self.data_size = {}


def ensure_benchmark_bucket():
    """Créer le bucket benchmark s'il n'existe pas."""
    client = get_minio_client()
    if not client.bucket_exists(BUCKET_BENCHMARK):
        client.make_bucket(BUCKET_BENCHMARK)
        print(f"Bucket '{BUCKET_BENCHMARK}' créé")


def save_benchmark_to_minio(results: dict):
    """Sauvegarder les résultats du benchmark dans MinIO."""
    client = get_minio_client()
    ensure_benchmark_bucket()
    
    timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    object_name = f"benchmark_{timestamp}.json"
    
    data = json.dumps(results, indent=2, default=str)
    data_bytes = data.encode('utf-8')
    
    client.put_object(
        BUCKET_BENCHMARK,
        object_name,
        io.BytesIO(data_bytes),
        length=len(data_bytes),
        content_type="application/json"
    )
    
    return object_name


def load_benchmarks_from_minio() -> list:
    """Charger tous les benchmarks depuis MinIO."""
    client = get_minio_client()
    
    if not client.bucket_exists(BUCKET_BENCHMARK):
        return []
    
    benchmarks = []
    objects = client.list_objects(BUCKET_BENCHMARK, recursive=True)
    
    for obj in objects:
        if obj.object_name.endswith('.json'):
            response = client.get_object(BUCKET_BENCHMARK, obj.object_name)
            data = json.loads(response.read().decode('utf-8'))
            response.close()
            response.release_conn()
            data['_filename'] = obj.object_name
            benchmarks.append(data)
    
    return sorted(benchmarks, key=lambda x: x.get('timestamp', ''), reverse=True)


def get_data_size() -> dict:
    """Obtenir la taille des données sources."""
    sources_dir = Path("data/sources")
    
    clients_path = sources_dir / "clients.csv"
    achats_path = sources_dir / "achats.csv"
    
    result = {
        "clients_rows": 0,
        "achats_rows": 0,
        "clients_size_kb": 0,
        "achats_size_kb": 0
    }
    
    if clients_path.exists():
        result["clients_rows"] = len(pd.read_csv(clients_path))
        result["clients_size_kb"] = clients_path.stat().st_size / 1024
    
    if achats_path.exists():
        result["achats_rows"] = len(pd.read_csv(achats_path))
        result["achats_size_kb"] = achats_path.stat().st_size / 1024
    
    return result


def run_pandas_pipeline(progress_callback=None) -> BenchmarkResult:
    """Exécuter le pipeline complet avec Pandas."""
    from flows.pandas.bronze_ingestion import bronze_ingestion_flow
    from flows.pandas.silver_transformations import silver_transformation_flow
    from flows.pandas.gold_transformations import gold_aggregation_flow
    
    stages = []
    total_start = time.time()
    data_size = get_data_size()
    
    # Bronze
    if progress_callback:
        progress_callback("Pandas - Bronze Ingestion...", 0.1)
    
    stage_start = time.time()
    try:
        bronze_result = bronze_ingestion_flow()
        stages.append(StageResult(
            stage="bronze",
            framework="pandas",
            duration_sec=time.time() - stage_start,
            rows_processed=data_size["clients_rows"] + data_size["achats_rows"],
            success=True
        ))
    except Exception as e:
        stages.append(StageResult(
            stage="bronze",
            framework="pandas",
            duration_sec=time.time() - stage_start,
            rows_processed=0,
            success=False,
            error=str(e)
        ))
        return BenchmarkResult(
            framework="pandas",
            total_duration_sec=time.time() - total_start,
            stages=[asdict(s) for s in stages],
            success=False,
            data_size=data_size
        )
    
    # Silver
    if progress_callback:
        progress_callback("Pandas - Silver Transformations...", 0.4)
    
    stage_start = time.time()
    try:
        silver_result = silver_transformation_flow()
        stages.append(StageResult(
            stage="silver",
            framework="pandas",
            duration_sec=time.time() - stage_start,
            rows_processed=data_size["clients_rows"] + data_size["achats_rows"],
            success=True
        ))
    except Exception as e:
        stages.append(StageResult(
            stage="silver",
            framework="pandas",
            duration_sec=time.time() - stage_start,
            rows_processed=0,
            success=False,
            error=str(e)
        ))
        return BenchmarkResult(
            framework="pandas",
            total_duration_sec=time.time() - total_start,
            stages=[asdict(s) for s in stages],
            success=False,
            data_size=data_size
        )
    
    # Gold
    if progress_callback:
        progress_callback("Pandas - Gold Aggregations...", 0.7)
    
    stage_start = time.time()
    try:
        gold_result = gold_aggregation_flow()
        stages.append(StageResult(
            stage="gold",
            framework="pandas",
            duration_sec=time.time() - stage_start,
            rows_processed=data_size["clients_rows"] + data_size["achats_rows"],
            success=True
        ))
    except Exception as e:
        stages.append(StageResult(
            stage="gold",
            framework="pandas",
            duration_sec=time.time() - stage_start,
            rows_processed=0,
            success=False,
            error=str(e)
        ))
        return BenchmarkResult(
            framework="pandas",
            total_duration_sec=time.time() - total_start,
            stages=[asdict(s) for s in stages],
            success=False,
            data_size=data_size
        )
    
    return BenchmarkResult(
        framework="pandas",
        total_duration_sec=time.time() - total_start,
        stages=[asdict(s) for s in stages],
        success=True,
        data_size=data_size
    )


def run_pyspark_pipeline(progress_callback=None) -> BenchmarkResult:
    """Exécuter le pipeline complet avec PySpark."""
    from flows.spark.bronze_ingestion_spark import bronze_ingestion_flow_spark
    from flows.spark.silver_transformations_spark import silver_transformation_flow_spark
    from flows.spark.gold_transformations_spark import gold_aggregation_flow_spark
    
    stages = []
    total_start = time.time()
    data_size = get_data_size()
    
    # Bronze
    if progress_callback:
        progress_callback("PySpark - Bronze Ingestion...", 0.1)
    
    stage_start = time.time()
    try:
        bronze_result = bronze_ingestion_flow_spark()
        bronze_rows = bronze_result.get('clients', {}).get('rows_written', 0) + \
                      bronze_result.get('achats', {}).get('rows_written', 0)
        stages.append(StageResult(
            stage="bronze",
            framework="pyspark",
            duration_sec=time.time() - stage_start,
            rows_processed=bronze_rows or (data_size["clients_rows"] + data_size["achats_rows"]),
            success=True
        ))
    except Exception as e:
        stages.append(StageResult(
            stage="bronze",
            framework="pyspark",
            duration_sec=time.time() - stage_start,
            rows_processed=0,
            success=False,
            error=str(e)
        ))
        return BenchmarkResult(
            framework="pyspark",
            total_duration_sec=time.time() - total_start,
            stages=[asdict(s) for s in stages],
            success=False,
            data_size=data_size
        )
    
    # Silver
    if progress_callback:
        progress_callback("PySpark - Silver Transformations...", 0.4)
    
    stage_start = time.time()
    try:
        silver_result = silver_transformation_flow_spark()
        silver_rows = silver_result.get('clients', {}).get('rows_written', 0) + \
                      silver_result.get('achats', {}).get('rows_written', 0)
        stages.append(StageResult(
            stage="silver",
            framework="pyspark",
            duration_sec=time.time() - stage_start,
            rows_processed=silver_rows or (data_size["clients_rows"] + data_size["achats_rows"]),
            success=True
        ))
    except Exception as e:
        stages.append(StageResult(
            stage="silver",
            framework="pyspark",
            duration_sec=time.time() - stage_start,
            rows_processed=0,
            success=False,
            error=str(e)
        ))
        return BenchmarkResult(
            framework="pyspark",
            total_duration_sec=time.time() - total_start,
            stages=[asdict(s) for s in stages],
            success=False,
            data_size=data_size
        )
    
    # Gold
    if progress_callback:
        progress_callback("PySpark - Gold Aggregations...", 0.7)
    
    stage_start = time.time()
    try:
        gold_result = gold_aggregation_flow_spark()
        gold_rows = gold_result.get('gold_clients_kpis', {}).get('rows_written', 0)
        stages.append(StageResult(
            stage="gold",
            framework="pyspark",
            duration_sec=time.time() - stage_start,
            rows_processed=gold_rows or data_size["clients_rows"],
            success=True
        ))
    except Exception as e:
        stages.append(StageResult(
            stage="gold",
            framework="pyspark",
            duration_sec=time.time() - stage_start,
            rows_processed=0,
            success=False,
            error=str(e)
        ))
        return BenchmarkResult(
            framework="pyspark",
            total_duration_sec=time.time() - total_start,
            stages=[asdict(s) for s in stages],
            success=False,
            data_size=data_size
        )
    
    return BenchmarkResult(
        framework="pyspark",
        total_duration_sec=time.time() - total_start,
        stages=[asdict(s) for s in stages],
        success=True,
        data_size=data_size
    )


def create_comparison_chart(pandas_result: dict, pyspark_result: dict):
    """Créer un graphique de comparaison des temps d'exécution."""
    
    # Données par étape
    stages = ['bronze', 'silver', 'gold']
    pandas_times = []
    pyspark_times = []
    
    for stage in stages:
        pandas_stage = next((s for s in pandas_result['stages'] if s['stage'] == stage), None)
        pyspark_stage = next((s for s in pyspark_result['stages'] if s['stage'] == stage), None)
        
        pandas_times.append(pandas_stage['duration_sec'] if pandas_stage else 0)
        pyspark_times.append(pyspark_stage['duration_sec'] if pyspark_stage else 0)
    
    # Graphique barres groupées
    fig = go.Figure(data=[
        go.Bar(name='Pandas', x=stages, y=pandas_times, marker_color='#1f77b4'),
        go.Bar(name='PySpark', x=stages, y=pyspark_times, marker_color='#ff7f0e')
    ])
    
    fig.update_layout(
        title='⏱️ Comparaison des Temps d\'Exécution par Étape',
        xaxis_title='Étape',
        yaxis_title='Temps (secondes)',
        barmode='group',
        legend=dict(orientation="h", yanchor="bottom", y=1.02, xanchor="right", x=1)
    )
    
    return fig


def create_speedup_chart(pandas_result: dict, pyspark_result: dict):
    """Créer un graphique montrant le speedup."""
    
    stages = ['bronze', 'silver', 'gold', 'total']
    speedups = []
    
    for stage in stages[:-1]:
        pandas_stage = next((s for s in pandas_result['stages'] if s['stage'] == stage), None)
        pyspark_stage = next((s for s in pyspark_result['stages'] if s['stage'] == stage), None)
        
        if pandas_stage and pyspark_stage and pyspark_stage['duration_sec'] > 0:
            speedup = pandas_stage['duration_sec'] / pyspark_stage['duration_sec']
        else:
            speedup = 1
        speedups.append(speedup)
    
    # Total speedup
    if pyspark_result['total_duration_sec'] > 0:
        total_speedup = pandas_result['total_duration_sec'] / pyspark_result['total_duration_sec']
    else:
        total_speedup = 1
    speedups.append(total_speedup)
    
    # Couleurs basées sur le speedup
    colors = ['#2ca02c' if s > 1 else '#d62728' for s in speedups]
    
    fig = go.Figure(data=[
        go.Bar(x=stages, y=speedups, marker_color=colors)
    ])
    
    fig.add_hline(y=1, line_dash="dash", line_color="gray", 
                  annotation_text="Parité (1x)", annotation_position="right")
    
    fig.update_layout(
        title='🚀 Speedup PySpark vs Pandas (>1 = PySpark plus rapide)',
        xaxis_title='Étape',
        yaxis_title='Speedup (x fois)',
    )
    
    return fig


def create_timeline_chart(pandas_result: dict, pyspark_result: dict):
    """Créer un graphique de timeline d'exécution."""
    
    data = []
    
    # Pandas timeline
    cumsum = 0
    for stage in pandas_result['stages']:
        data.append({
            'Framework': 'Pandas',
            'Stage': stage['stage'].capitalize(),
            'Start': cumsum,
            'Duration': stage['duration_sec'],
            'End': cumsum + stage['duration_sec']
        })
        cumsum += stage['duration_sec']
    
    # PySpark timeline
    cumsum = 0
    for stage in pyspark_result['stages']:
        data.append({
            'Framework': 'PySpark',
            'Stage': stage['stage'].capitalize(),
            'Start': cumsum,
            'Duration': stage['duration_sec'],
            'End': cumsum + stage['duration_sec']
        })
        cumsum += stage['duration_sec']
    
    df = pd.DataFrame(data)
    
    fig = px.timeline(
        df,
        x_start="Start",
        x_end="End",
        y="Framework",
        color="Stage",
        title="📊 Timeline d'Exécution",
        labels={"Start": "Temps (s)", "End": "Temps (s)"}
    )
    
    fig.update_layout(xaxis_title="Temps (secondes)")
    
    return fig


def main():
    st.set_page_config(
        page_title="Benchmark Pandas vs PySpark",
        page_icon="⚡",
        layout="wide"
    )
    
    st.title("⚡ Benchmark Pipeline: Pandas vs PySpark")
    st.markdown("---")
    
    # Sidebar
    st.sidebar.header("⚙️ Configuration")
    
    # Afficher taille des données
    data_size = get_data_size()
    st.sidebar.subheader("📊 Taille des Données")
    st.sidebar.metric("Clients", f"{data_size['clients_rows']:,} rows")
    st.sidebar.metric("Achats", f"{data_size['achats_rows']:,} rows")
    st.sidebar.metric("Total", f"{data_size['clients_rows'] + data_size['achats_rows']:,} rows")
    
    st.sidebar.markdown("---")
    
    # Options de benchmark
    run_pandas = st.sidebar.checkbox("Exécuter Pandas", value=True)
    run_spark = st.sidebar.checkbox("Exécuter PySpark", value=True)
    
    st.sidebar.markdown("---")
    
    # Bouton de lancement
    if st.sidebar.button("🚀 Lancer le Benchmark", type="primary", use_container_width=True):
        
        results = {
            "timestamp": datetime.now().isoformat(),
            "data_size": data_size,
            "pandas": None,
            "pyspark": None
        }
        
        progress_bar = st.progress(0)
        status_text = st.empty()
        
        def update_progress(message, progress):
            status_text.text(message)
            progress_bar.progress(progress)
        
        col1, col2 = st.columns(2)
        
        # Pandas
        if run_pandas:
            with col1:
                st.subheader("🐼 Pandas Pipeline")
                with st.spinner("Exécution du pipeline Pandas..."):
                    pandas_result = run_pandas_pipeline(update_progress)
                    results["pandas"] = asdict(pandas_result)
                    
                    if pandas_result.success:
                        st.success(f"✅ Terminé en {pandas_result.total_duration_sec:.2f}s")
                    else:
                        st.error("❌ Échec du pipeline Pandas")
                        for stage in pandas_result.stages:
                            if stage.get('error'):
                                st.error(f"{stage['stage']}: {stage['error']}")
        
        # PySpark
        if run_spark:
            with col2:
                st.subheader("⚡ PySpark Pipeline")
                with st.spinner("Exécution du pipeline PySpark..."):
                    pyspark_result = run_pyspark_pipeline(update_progress)
                    results["pyspark"] = asdict(pyspark_result)
                    
                    if pyspark_result.success:
                        st.success(f"✅ Terminé en {pyspark_result.total_duration_sec:.2f}s")
                    else:
                        st.error("❌ Échec du pipeline PySpark")
                        for stage in pyspark_result.stages:
                            if stage.get('error'):
                                st.error(f"{stage['stage']}: {stage['error']}")
        
        progress_bar.progress(1.0)
        status_text.text("✅ Benchmark terminé!")
        
        # Sauvegarder dans MinIO
        try:
            saved_file = save_benchmark_to_minio(results)
            st.sidebar.success(f"💾 Sauvegardé: {saved_file}")
        except Exception as e:
            st.sidebar.warning(f"⚠️ Sauvegarde MinIO échouée: {e}")
        
        # Stocker dans session state
        st.session_state['last_benchmark'] = results
    
    st.markdown("---")
    
    # Afficher les résultats
    if 'last_benchmark' in st.session_state:
        results = st.session_state['last_benchmark']
        
        st.header("📈 Résultats du Benchmark")
        
        # KPIs globaux
        col1, col2, col3, col4 = st.columns(4)
        
        pandas_total = results['pandas']['total_duration_sec'] if results.get('pandas') else 0
        pyspark_total = results['pyspark']['total_duration_sec'] if results.get('pyspark') else 0
        
        with col1:
            st.metric("🐼 Temps Pandas", f"{pandas_total:.2f}s")
        
        with col2:
            st.metric("⚡ Temps PySpark", f"{pyspark_total:.2f}s")
        
        with col3:
            if pyspark_total > 0:
                speedup = pandas_total / pyspark_total
                delta = f"{speedup:.2f}x"
                delta_color = "normal" if speedup > 1 else "inverse"
            else:
                delta = "N/A"
                delta_color = "off"
            st.metric("🚀 Speedup", delta)
        
        with col4:
            diff = pandas_total - pyspark_total
            st.metric("⏱️ Différence", f"{diff:+.2f}s")
        
        st.markdown("---")
        
        # Graphiques
        if results.get('pandas') and results.get('pyspark'):
            tab1, tab2, tab3 = st.tabs(["📊 Comparaison", "🚀 Speedup", "📈 Timeline"])
            
            with tab1:
                fig = create_comparison_chart(results['pandas'], results['pyspark'])
                st.plotly_chart(fig, use_container_width=True)
            
            with tab2:
                fig = create_speedup_chart(results['pandas'], results['pyspark'])
                st.plotly_chart(fig, use_container_width=True)
            
            with tab3:
                fig = create_timeline_chart(results['pandas'], results['pyspark'])
                st.plotly_chart(fig, use_container_width=True)
        
        # Tableau détaillé
        st.subheader("📋 Détails par Étape")
        
        detail_data = []
        
        if results.get('pandas'):
            for stage in results['pandas']['stages']:
                detail_data.append({
                    'Framework': 'Pandas',
                    'Étape': stage['stage'].capitalize(),
                    'Durée (s)': round(stage['duration_sec'], 3),
                    'Lignes': stage['rows_processed'],
                    'Statut': '✅' if stage['success'] else '❌'
                })
        
        if results.get('pyspark'):
            for stage in results['pyspark']['stages']:
                detail_data.append({
                    'Framework': 'PySpark',
                    'Étape': stage['stage'].capitalize(),
                    'Durée (s)': round(stage['duration_sec'], 3),
                    'Lignes': stage['rows_processed'],
                    'Statut': '✅' if stage['success'] else '❌'
                })
        
        if detail_data:
            df_details = pd.DataFrame(detail_data)
            st.dataframe(df_details, use_container_width=True)
        
        # Export JSON
        st.download_button(
            "💾 Télécharger les résultats (JSON)",
            data=json.dumps(results, indent=2, default=str),
            file_name=f"benchmark_{datetime.now().strftime('%Y%m%d_%H%M%S')}.json",
            mime="application/json"
        )
    
    st.markdown("---")
    
    # Historique des benchmarks
    st.header("📚 Historique des Benchmarks")
    
    try:
        history = load_benchmarks_from_minio()
        
        if history:
            history_data = []
            for bench in history[:10]:  # Derniers 10
                pandas_time = bench.get('pandas', {}).get('total_duration_sec', 0) if bench.get('pandas') else 0
                pyspark_time = bench.get('pyspark', {}).get('total_duration_sec', 0) if bench.get('pyspark') else 0
                
                history_data.append({
                    'Date': bench.get('timestamp', 'N/A')[:19],
                    'Pandas (s)': round(pandas_time, 2),
                    'PySpark (s)': round(pyspark_time, 2),
                    'Speedup': round(pandas_time / pyspark_time, 2) if pyspark_time > 0 else 'N/A',
                    'Lignes Clients': bench.get('data_size', {}).get('clients_rows', 0),
                    'Lignes Achats': bench.get('data_size', {}).get('achats_rows', 0),
                    'Fichier': bench.get('_filename', 'N/A')
                })
            
            df_history = pd.DataFrame(history_data)
            st.dataframe(df_history, use_container_width=True)
            
            # Graphique évolution
            if len(history_data) > 1:
                df_plot = pd.DataFrame(history_data)
                df_plot['Date'] = pd.to_datetime(df_plot['Date'])
                
                fig = go.Figure()
                fig.add_trace(go.Scatter(x=df_plot['Date'], y=df_plot['Pandas (s)'], 
                                        mode='lines+markers', name='Pandas'))
                fig.add_trace(go.Scatter(x=df_plot['Date'], y=df_plot['PySpark (s)'], 
                                        mode='lines+markers', name='PySpark'))
                fig.update_layout(
                    title='📈 Évolution des Performances',
                    xaxis_title='Date',
                    yaxis_title='Temps (s)'
                )
                st.plotly_chart(fig, use_container_width=True)
        else:
            st.info("Aucun historique disponible. Lancez un benchmark pour commencer!")
            
    except Exception as e:
        st.warning(f"Impossible de charger l'historique: {e}")
    
    # Footer
    st.markdown("---")
    st.markdown("""
    <div style='text-align: center; color: gray;'>
        <small>
            🔧 Pipeline BigData - Benchmark Pandas vs PySpark<br>
            Bronze → Silver → Gold (Medallion Architecture)
        </small>
    </div>
    """, unsafe_allow_html=True)


if __name__ == "__main__":
    main()
