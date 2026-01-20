import io
import sys
from pathlib import Path
from datetime import datetime, timedelta

import pandas as pd
import streamlit as st
import plotly.express as px
import plotly.graph_objects as go
from plotly.subplots import make_subplots

from flows.config import get_minio_client, BUCKET_GOLD


@st.cache_data
def read_parquet_from_minio(bucket: str, object_prefix: str) -> pd.DataFrame:
    """Read all Parquet files matching the prefix from MinIO."""
    client = get_minio_client()
    
    # List all objects with the prefix
    objects = list(client.list_objects(bucket, prefix=object_prefix, recursive=True))
    parquet_objects = [obj.object_name for obj in objects if obj.object_name.endswith('.parquet')]
    
    if not parquet_objects:
        raise FileNotFoundError(f"No parquet files found with prefix: {object_prefix}")
    
    # Read all parquet files and concatenate
    dfs = []
    for obj_name in parquet_objects:
        response = client.get_object(bucket, obj_name)
        data = response.read()
        response.close()
        response.release_conn()
        dfs.append(pd.read_parquet(io.BytesIO(data)))
    
    return pd.concat(dfs, ignore_index=True) if len(dfs) > 1 else dfs[0]


def compute_gold_from_local(sources_dir: Path) -> dict:
    """Fallback: compute gold datasets from local source CSVs."""
    clients_path = sources_dir / "clients.csv"
    achats_path = sources_dir / "achats.csv"

    clients = pd.read_csv(clients_path)
    achats = pd.read_csv(achats_path)

    # types / cleaning
    clients["id_client"] = clients["id_client"].astype(int)
    achats["client_id"] = achats["client_id"].astype(int)
    achats["montant_achat"] = pd.to_numeric(achats["montant_achat"], errors="coerce")
    achats["date_achat"] = pd.to_datetime(achats["date_achat"], errors="coerce")

    # clients kpis
    agg = (
        achats.groupby("client_id", as_index=False)
        .agg(
            nb_achats=("id_achat", "count"),
            total_achats=("montant_achat", "sum"),
            panier_moyen=("montant_achat", "mean"),
            premier_achat=("date_achat", "min"),
            dernier_achat=("date_achat", "max"),
        )
    )

    gold_clients = clients.merge(agg, left_on="id_client", right_on="client_id", how="left").drop(columns=["client_id"])
    gold_clients["nb_achats"] = gold_clients["nb_achats"].fillna(0).astype(int)
    gold_clients["total_achats"] = gold_clients["total_achats"].fillna(0.0)
    gold_clients["panier_moyen"] = gold_clients["panier_moyen"].fillna(0.0)

    # ca mensuel
    df = achats.dropna(subset=["date_achat", "montant_achat"]).copy()
    df["mois"] = df["date_achat"].dt.to_period("M").astype(str)
    ca_mensuel = (
        df.groupby("mois", as_index=False)
        .agg(
            chiffre_affaires=("montant_achat", "sum"),
            nb_achats=("id_achat", "count"),
            panier_moyen=("montant_achat", "mean"),
        )
        .sort_values("mois")
        .reset_index(drop=True)
    )

    # top produits
    df2 = achats.dropna(subset=["produit", "montant_achat"]).copy()
    df2["produit"] = df2["produit"].astype(str).str.strip().str.title()
    top = (
        df2.groupby("produit", as_index=False)
        .agg(nb_ventes=("id_achat", "count"), montant_total=("montant_achat", "sum"), montant_moyen=("montant_achat", "mean"))
        .sort_values(["montant_total", "nb_ventes"], ascending=False)
        .reset_index(drop=True)
    )

    return {
        "gold_clients_kpis": gold_clients,
        "gold_ca_mensuel": ca_mensuel,
        "gold_top_produits": top,
        "raw_clients": clients,
        "raw_achats": achats,
    }


@st.cache_data
def load_gold_data():
    # Try MinIO first (Parquet format)
    try:
        clients = read_parquet_from_minio(BUCKET_GOLD, "gold_clients_kpis.parquet")
        ca = read_parquet_from_minio(BUCKET_GOLD, "gold_ca_mensuel.parquet")
        top = read_parquet_from_minio(BUCKET_GOLD, "gold_top_produits.parquet")
        
        # Load raw data from Silver for advanced analytics
        from flows.config import BUCKET_SILVER
        raw_clients = read_parquet_from_minio(BUCKET_SILVER, "clients.parquet")
        raw_achats = read_parquet_from_minio(BUCKET_SILVER, "achats.parquet")
        
        # Drop partition columns if present
        if 'year' in raw_achats.columns:
            raw_achats = raw_achats.drop(columns=['year', 'month'])
        
        return {
            "gold_clients_kpis": clients, 
            "gold_ca_mensuel": ca, 
            "gold_top_produits": top,
            "raw_clients": raw_clients,
            "raw_achats": raw_achats,
            "source": "minio (parquet)"
        }
    except Exception as e:  # pragma: no cover - runtime fallback
        st.warning(f"MinIO inaccessible or gold objects missing - fallback local compute. ({e})")
        local = compute_gold_from_local(Path("data/sources"))
        local["source"] = "local_compute (csv)"
        return local


def calculate_rfm_segments(clients_kpis: pd.DataFrame) -> pd.DataFrame:
    """Calcule la segmentation RFM (Recency, Frequency, Monetary)."""
    df = clients_kpis.copy()
    
    # Recency: jours depuis dernier achat
    df['dernier_achat'] = pd.to_datetime(df['dernier_achat'], errors='coerce')
    today = pd.Timestamp.now()
    df['recency_days'] = (today - df['dernier_achat']).dt.days
    
    # Segmentation en quartiles
    df['R_score'] = pd.qcut(df['recency_days'].fillna(9999), q=4, labels=[4,3,2,1], duplicates='drop')
    df['F_score'] = pd.qcut(df['nb_achats'].rank(method='first'), q=4, labels=[1,2,3,4], duplicates='drop')
    df['M_score'] = pd.qcut(df['total_achats'].rank(method='first'), q=4, labels=[1,2,3,4], duplicates='drop')
    
    # Segment global
    df['RFM_Score'] = df['R_score'].astype(str) + df['F_score'].astype(str) + df['M_score'].astype(str)
    
    # Catégorisation business
    def categorize_rfm(row):
        r, f, m = int(row['R_score']), int(row['F_score']), int(row['M_score'])
        if r >= 4 and f >= 4 and m >= 4:
            return "Champions"
        elif r >= 3 and f >= 3:
            return "Loyal Customers"
        elif r >= 4:
            return "Recent Customers"
        elif f >= 4:
            return "Big Spenders"
        elif r <= 2 and f >= 3:
            return "At Risk"
        elif r <= 2:
            return "Lost Customers"
        else:
            return "Potential Loyalists"
    
    df['Segment'] = df.apply(categorize_rfm, axis=1)
    return df


def calculate_cohort_analysis(achats: pd.DataFrame) -> pd.DataFrame:
    """Analyse de cohortes basée sur le mois du premier achat."""
    achats = achats.copy()
    achats['date_achat'] = pd.to_datetime(achats['date_achat'])
    
    # Premier achat par client
    first_purchase = achats.groupby('client_id')['date_achat'].min().reset_index()
    first_purchase.columns = ['client_id', 'cohort_date']
    first_purchase['cohort_month'] = first_purchase['cohort_date'].dt.to_period('M')
    
    # Merge avec achats
    achats_cohort = achats.merge(first_purchase[['client_id', 'cohort_month']], on='client_id')
    achats_cohort['purchase_month'] = achats_cohort['date_achat'].dt.to_period('M')
    
    # Calcul des mois depuis la cohorte
    achats_cohort['cohort_age'] = (achats_cohort['purchase_month'] - achats_cohort['cohort_month']).apply(lambda x: x.n)
    
    # Matrice de rétention
    cohort_data = achats_cohort.groupby(['cohort_month', 'cohort_age'])['client_id'].nunique().reset_index()
    cohort_pivot = cohort_data.pivot(index='cohort_month', columns='cohort_age', values='client_id')
    
    # Taux de rétention
    cohort_size = cohort_pivot.iloc[:, 0]
    retention = cohort_pivot.divide(cohort_size, axis=0) * 100
    
    return retention


def main():
    st.set_page_config(page_title="Gold Dashboard Business Analytics", layout="wide")
    st.title("📊 Dashboard Business Analytics - Gold Layer")

    data = load_gold_data()
    source = data.pop("source")
    
    clients_kpis = data["gold_clients_kpis"]
    ca_mensuel = data["gold_ca_mensuel"]
    top_produits = data["gold_top_produits"]
    raw_achats = data["raw_achats"]
    raw_clients = data["raw_clients"]
    
    # Préparation données
    raw_achats['date_achat'] = pd.to_datetime(raw_achats['date_achat'], errors='coerce')
    raw_achats['montant_achat'] = pd.to_numeric(raw_achats['montant_achat'], errors='coerce')

    # SIDEBAR
    st.sidebar.markdown(f"**📁 Source:** `{source}`")
    st.sidebar.markdown("---")
    
    # Filtres
    st.sidebar.subheader("⚙️ Filtres")
    
    if 'pays' in raw_clients.columns:
        pays_options = ['Tous'] + sorted(raw_clients['pays'].dropna().unique().tolist())
        pays_filter = st.sidebar.selectbox("Pays", pays_options)
    else:
        pays_filter = 'Tous'
    
    # Filtre de dates
    min_date = raw_achats['date_achat'].min()
    max_date = raw_achats['date_achat'].max()
    
    date_range = st.sidebar.date_input(
        "Période d'analyse",
        value=(min_date, max_date),
        min_value=min_date,
        max_value=max_date
    )
    
    # Application des filtres
    if len(date_range) == 2:
        raw_achats_filtered = raw_achats[
            (raw_achats['date_achat'] >= pd.Timestamp(date_range[0])) &
            (raw_achats['date_achat'] <= pd.Timestamp(date_range[1]))
        ]
    else:
        raw_achats_filtered = raw_achats
    
    if pays_filter != 'Tous':
        clients_filtered = raw_clients[raw_clients['pays'] == pays_filter]
        raw_achats_filtered = raw_achats_filtered[raw_achats_filtered['client_id'].isin(clients_filtered['id_client'])]
    else:
        clients_filtered = raw_clients
    
    # === KPIs GLOBAUX ===
    st.header("📈 KPIs Business Globaux")
    
    col1, col2, col3, col4, col5 = st.columns(5)
    
    total_ca = raw_achats_filtered['montant_achat'].sum()
    nb_clients = raw_achats_filtered['client_id'].nunique()
    nb_transactions = len(raw_achats_filtered)
    panier_moyen = raw_achats_filtered['montant_achat'].mean()
    ltv = total_ca / nb_clients if nb_clients > 0 else 0
    
    with col1:
        st.metric("💰 CA Total", f"{total_ca:,.0f} €", 
                 help="Chiffre d'affaires total sur la période")
    with col2:
        st.metric("👥 Clients Actifs", f"{nb_clients:,}",
                 help="Nombre de clients uniques ayant effectué au moins un achat")
    with col3:
        st.metric("🛒 Transactions", f"{nb_transactions:,}",
                 help="Nombre total de transactions")
    with col4:
        st.metric("💳 Panier Moyen", f"{panier_moyen:.2f} €",
                 help="Montant moyen par transaction")
    with col5:
        st.metric("⭐ LTV Client", f"{ltv:.2f} €",
                 help="Lifetime Value moyenne par client")
    
    st.markdown("---")
    
    # === ANALYSE TEMPORELLE ===
    st.header("📅 Analyse Temporelle du CA")
    
    col1, col2 = st.columns(2)
    
    with col1:
        # CA mensuel avec tendance
        ca_mensuel_chart = ca_mensuel.copy()
        ca_mensuel_chart['chiffre_affaires'] = pd.to_numeric(ca_mensuel_chart['chiffre_affaires'], errors='coerce')
        
        fig = px.line(ca_mensuel_chart, x='mois', y='chiffre_affaires',
                     title='📊 Évolution du Chiffre d\'Affaires Mensuel',
                     labels={'chiffre_affaires': 'CA (€)', 'mois': 'Mois'})
        fig.update_traces(mode='lines+markers', line_color='#1f77b4')
        st.plotly_chart(fig, use_container_width=True)
        
        # Calcul de croissance
        if len(ca_mensuel_chart) >= 2:
            croissance = ((ca_mensuel_chart['chiffre_affaires'].iloc[-1] - ca_mensuel_chart['chiffre_affaires'].iloc[-2]) / 
                         ca_mensuel_chart['chiffre_affaires'].iloc[-2] * 100)
            st.metric("📈 Croissance MoM", f"{croissance:+.1f}%",
                     help="Croissance du CA par rapport au mois précédent")
    
    with col2:
        # Transactions par mois
        fig = px.bar(ca_mensuel_chart, x='mois', y='nb_achats',
                    title='🛍️ Volume de Transactions par Mois',
                    labels={'nb_achats': 'Nb Transactions', 'mois': 'Mois'})
        fig.update_traces(marker_color='#2ca02c')
        st.plotly_chart(fig, use_container_width=True)
    
    # Analyse jour de la semaine
    raw_achats_filtered['day_of_week'] = raw_achats_filtered['date_achat'].dt.day_name()
    daily_sales = raw_achats_filtered.groupby('day_of_week')['montant_achat'].agg(['sum', 'count']).reset_index()
    daily_sales.columns = ['Jour', 'CA Total', 'Nb Transactions']
    
    # Ordre des jours
    day_order = ['Monday', 'Tuesday', 'Wednesday', 'Thursday', 'Friday', 'Saturday', 'Sunday']
    daily_sales['Jour'] = pd.Categorical(daily_sales['Jour'], categories=day_order, ordered=True)
    daily_sales = daily_sales.sort_values('Jour')
    
    fig = px.bar(daily_sales, x='Jour', y='CA Total',
                title='📆 CA par Jour de la Semaine',
                labels={'CA Total': 'CA (€)'})
    st.plotly_chart(fig, use_container_width=True)
    
    st.markdown("---")
    
    # === SEGMENTATION RFM ===
    st.header("🎯 Segmentation Client (RFM Analysis)")
    
    rfm_data = calculate_rfm_segments(clients_kpis)
    
    col1, col2 = st.columns(2)
    
    with col1:
        # Distribution des segments
        segment_counts = rfm_data['Segment'].value_counts().reset_index()
        segment_counts.columns = ['Segment', 'Nombre']
        
        fig = px.pie(segment_counts, values='Nombre', names='Segment',
                    title='🥧 Distribution des Segments Clients',
                    hole=0.4)
        st.plotly_chart(fig, use_container_width=True)
    
    with col2:
        # CA par segment
        segment_revenue = rfm_data.groupby('Segment')['total_achats'].sum().reset_index()
        segment_revenue = segment_revenue.sort_values('total_achats', ascending=False)
        
        fig = px.bar(segment_revenue, x='Segment', y='total_achats',
                    title='💰 CA par Segment Client',
                    labels={'total_achats': 'CA Total (€)'})
        fig.update_traces(marker_color='#ff7f0e')
        st.plotly_chart(fig, use_container_width=True)
    
    # Tableau détaillé par segment
    st.subheader("📊 Métriques par Segment")
    segment_metrics = rfm_data.groupby('Segment').agg({
        'id_client': 'count',
        'total_achats': 'sum',
        'nb_achats': 'mean',
        'panier_moyen': 'mean',
        'recency_days': 'mean'
    }).round(2)
    segment_metrics.columns = ['Nb Clients', 'CA Total (€)', 'Achats Moy', 'Panier Moy (€)', 'Recency Moy (jours)']
    segment_metrics = segment_metrics.sort_values('CA Total (€)', ascending=False)
    st.dataframe(segment_metrics, use_container_width=True)
    
    st.markdown("---")
    
    # === ANALYSE DE COHORTES ===
    st.header("👥 Analyse de Cohortes & Rétention")
    
    try:
        retention_matrix = calculate_cohort_analysis(raw_achats_filtered)
        
        if not retention_matrix.empty:
            fig = px.imshow(retention_matrix.values,
                           labels=dict(x="Mois depuis 1er achat", y="Cohorte", color="Taux de rétention (%)"),
                           x=[f"M{i}" for i in range(retention_matrix.shape[1])],
                           y=[str(idx) for idx in retention_matrix.index],
                           title="📊 Heatmap de Rétention par Cohorte",
                           color_continuous_scale='RdYlGn',
                           aspect="auto")
            st.plotly_chart(fig, use_container_width=True)
            
            # Taux de rétention moyen
            avg_retention = retention_matrix.iloc[:, 1:].mean().mean()
            st.metric("📌 Taux de Rétention Moyen", f"{avg_retention:.1f}%",
                     help="Taux de rétention moyen toutes cohortes confondues (hors mois 0)")
        else:
            st.info("Données insuffisantes pour l'analyse de cohortes")
    except Exception as e:
        st.warning(f"Analyse de cohortes non disponible: {e}")
    
    st.markdown("---")
    
    # === TOP PRODUITS ===
    st.header("🏆 Performance Produits")
    
    col1, col2 = st.columns(2)
    
    with col1:
        top_n = st.slider("Nombre de produits", 5, 50, 15)
        
        top_display = top_produits.head(top_n).copy()
        fig = px.bar(top_display, x='montant_total', y='produit',
                    orientation='h',
                    title=f'💎 Top {top_n} Produits par CA',
                    labels={'montant_total': 'CA Total (€)', 'produit': 'Produit'})
        fig.update_layout(yaxis={'categoryorder':'total ascending'})
        st.plotly_chart(fig, use_container_width=True)
    
    with col2:
        # Prix moyen vs volume
        fig = px.scatter(top_display, x='nb_ventes', y='montant_moyen',
                        size='montant_total', hover_data=['produit'],
                        title='📈 Prix Moyen vs Volume de Ventes',
                        labels={'nb_ventes': 'Nombre de ventes', 'montant_moyen': 'Prix moyen (€)'})
        st.plotly_chart(fig, use_container_width=True)
    
    # Concentration des ventes (Pareto)
    top_produits_full = top_produits.copy()
    top_produits_full['cumsum_ca'] = top_produits_full['montant_total'].cumsum()
    top_produits_full['pct_ca'] = (top_produits_full['cumsum_ca'] / top_produits_full['montant_total'].sum()) * 100
    
    nb_produits_80 = len(top_produits_full[top_produits_full['pct_ca'] <= 80])
    pct_produits_80 = (nb_produits_80 / len(top_produits_full)) * 100
    
    st.info(f"📊 **Principe de Pareto**: {nb_produits_80} produits ({pct_produits_80:.1f}%) génèrent 80% du CA")
    
    st.markdown("---")
    
    # === ANALYSE GÉOGRAPHIQUE ===
    if 'pays' in clients_filtered.columns and pays_filter == 'Tous':
        st.header("🌍 Analyse Géographique")
        
        # Merge pour avoir le pays
        achats_geo = raw_achats_filtered.merge(clients_filtered[['id_client', 'pays']], 
                                               left_on='client_id', right_on='id_client', how='left')
        
        geo_metrics = achats_geo.groupby('pays').agg({
            'montant_achat': ['sum', 'mean', 'count'],
            'client_id': 'nunique'
        }).reset_index()
        geo_metrics.columns = ['Pays', 'CA Total', 'Panier Moyen', 'Nb Transactions', 'Nb Clients']
        geo_metrics = geo_metrics.sort_values('CA Total', ascending=False)
        
        col1, col2 = st.columns(2)
        
        with col1:
            fig = px.bar(geo_metrics.head(10), x='Pays', y='CA Total',
                        title='🌐 Top 10 Pays par CA',
                        labels={'CA Total': 'CA (€)'})
            st.plotly_chart(fig, use_container_width=True)
        
        with col2:
            fig = px.treemap(geo_metrics.head(15), path=['Pays'], values='CA Total',
                           title='🗺️ Répartition du CA par Pays (Top 15)')
            st.plotly_chart(fig, use_container_width=True)
        
        st.dataframe(geo_metrics, use_container_width=True)
    
    st.markdown("---")
    
    # === DONNÉES DÉTAILLÉES ===
    st.header("📋 Données Détaillées")
    
    tab1, tab2, tab3 = st.tabs(["👥 Clients KPIs", "📊 CA Mensuel", "🎯 Top Produits"])
    
    with tab1:
        st.dataframe(
            clients_kpis.sort_values('total_achats', ascending=False).head(500),
            use_container_width=True
        )
        st.download_button(
            "💾 Télécharger Clients KPIs (CSV)",
            data=clients_kpis.to_csv(index=False).encode('utf-8'),
            file_name="gold_clients_kpis.csv",
            mime="text/csv"
        )
    
    with tab2:
        st.dataframe(ca_mensuel, use_container_width=True)
        st.download_button(
            "💾 Télécharger CA Mensuel (CSV)",
            data=ca_mensuel.to_csv(index=False).encode('utf-8'),
            file_name="gold_ca_mensuel.csv",
            mime="text/csv"
        )
    
    with tab3:
        st.dataframe(top_produits.head(100), use_container_width=True)
        st.download_button(
            "💾 Télécharger Top Produits (CSV)",
            data=top_produits.to_csv(index=False).encode('utf-8'),
            file_name="gold_top_produits.csv",
            mime="text/csv"
        )


if __name__ == "__main__":
    main()
