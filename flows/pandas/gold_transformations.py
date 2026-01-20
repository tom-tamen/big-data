import pandas as pd
from io import BytesIO
from prefect import flow, task

from flows.config import BUCKET_SILVER, BUCKET_GOLD, get_minio_client


# --------------------------------------------------
# UTILITAIRES MINIO
# --------------------------------------------------

def read_parquet_from_minio(bucket: str, object_name: str) -> pd.DataFrame:
    """Read Parquet file from MinIO bucket."""
    client = get_minio_client()
    response = client.get_object(bucket, object_name)
    data = response.read()
    response.close()
    response.release_conn()
    return pd.read_parquet(BytesIO(data))


def write_parquet_to_minio(bucket: str, object_name: str, df: pd.DataFrame):
    """Write DataFrame as Parquet to MinIO bucket."""
    client = get_minio_client()

    if not client.bucket_exists(bucket):
        client.make_bucket(bucket)

    buf = BytesIO()
    df.to_parquet(buf, engine='pyarrow', compression='snappy', index=False)
    buf.seek(0)

    client.put_object(bucket, object_name, buf, length=buf.getbuffer().nbytes)
    print(f"Saved {bucket}/{object_name} ({len(df)} rows, {buf.getbuffer().nbytes} bytes)")


# --------------------------------------------------
# GOLD BUILDERS
# --------------------------------------------------

@task(name="build_gold_clients_kpis")
def build_gold_clients_kpis() -> str:
    """Build aggregated client KPIs from Silver layer."""
    clients = read_parquet_from_minio(BUCKET_SILVER, "clients.parquet")
    achats = read_parquet_from_minio(BUCKET_SILVER, "achats.parquet")

    # Types / dates
    clients["id_client"] = clients["id_client"].astype(int)
    achats["client_id"] = achats["client_id"].astype(int)
    achats["montant_achat"] = achats["montant_achat"].astype(float)
    achats["date_achat"] = pd.to_datetime(achats["date_achat"], errors="coerce")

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

    gold = clients.merge(agg, left_on="id_client", right_on="client_id", how="left").drop(columns=["client_id"])

    # Clients sans achats => KPI à 0 / NA cohérents
    gold["nb_achats"] = gold["nb_achats"].fillna(0).astype(int)
    gold["total_achats"] = gold["total_achats"].fillna(0.0)
    gold["panier_moyen"] = gold["panier_moyen"].fillna(0.0)

    # Validations
    assert gold["id_client"].is_unique, "GOLD clients_kpis: id_client non unique"
    assert len(gold) > 0, "GOLD clients_kpis: DataFrame vide"
    assert (gold["nb_achats"] >= 0).all(), "GOLD clients_kpis: nb_achats négatif"
    assert (gold["total_achats"] >= 0).all(), "GOLD clients_kpis: total_achats négatif"
    assert (gold["panier_moyen"] >= 0).all(), "GOLD clients_kpis: panier_moyen négatif"

    write_parquet_to_minio(BUCKET_GOLD, "gold_clients_kpis.parquet", gold)
    return "gold_clients_kpis.parquet"


@task(name="build_gold_ca_mensuel")
def build_gold_ca_mensuel() -> str:
    """Build monthly revenue aggregates from Silver layer."""
    achats = read_parquet_from_minio(BUCKET_SILVER, "achats.parquet")
    achats["date_achat"] = pd.to_datetime(achats["date_achat"], errors="coerce")
    achats["montant_achat"] = pd.to_numeric(achats["montant_achat"], errors="coerce")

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

    # Validations
    assert len(ca_mensuel) > 0, "GOLD ca_mensuel: DataFrame vide"
    assert (ca_mensuel["chiffre_affaires"] >= 0).all(), "GOLD ca_mensuel: CA négatif"
    assert (ca_mensuel["nb_achats"] > 0).all(), "GOLD ca_mensuel: nb_achats invalide"
    assert (ca_mensuel["panier_moyen"] > 0).all(), "GOLD ca_mensuel: panier_moyen invalide"

    write_parquet_to_minio(BUCKET_GOLD, "gold_ca_mensuel.parquet", ca_mensuel)
    return "gold_ca_mensuel.parquet"


@task(name="build_gold_top_produits")
def build_gold_top_produits(top_n: int = 10) -> str:
    """Build top products ranking from Silver layer."""
    achats = read_parquet_from_minio(BUCKET_SILVER, "achats.parquet")
    achats["montant_achat"] = pd.to_numeric(achats["montant_achat"], errors="coerce")

    df = achats.dropna(subset=["produit", "montant_achat"]).copy()
    df["produit"] = df["produit"].astype(str).str.strip().str.title()

    top = (
        df.groupby("produit", as_index=False)
        .agg(
            nb_ventes=("id_achat", "count"),
            montant_total=("montant_achat", "sum"),
            montant_moyen=("montant_achat", "mean"),
        )
        .sort_values(["montant_total", "nb_ventes"], ascending=False)
        .head(top_n)
        .reset_index(drop=True)
    )

    # Validations
    assert len(top) > 0, "GOLD top_produits: DataFrame vide"
    assert (top["nb_ventes"] > 0).all(), "GOLD top_produits: nb_ventes invalide"
    assert (top["montant_total"] > 0).all(), "GOLD top_produits: montant_total invalide"
    assert (top["montant_moyen"] > 0).all(), "GOLD top_produits: montant_moyen invalide"

    write_parquet_to_minio(BUCKET_GOLD, "gold_top_produits.parquet", top)
    return "gold_top_produits.parquet"


@task(name="gold_quality_checks")
def gold_quality_checks() -> bool:
    """Perform comprehensive quality checks on Gold layer datasets."""
    kpis = read_parquet_from_minio(BUCKET_GOLD, "gold_clients_kpis.parquet")
    ca = read_parquet_from_minio(BUCKET_GOLD, "gold_ca_mensuel.parquet")
    top = read_parquet_from_minio(BUCKET_GOLD, "gold_top_produits.parquet")

    print("\n--- CONTROLES QUALITE GOLD ---")

    # Clients KPIs
    assert kpis["id_client"].is_unique, "QA GOLD: id_client non unique dans gold_clients_kpis"
    assert len(kpis) > 0, "QA GOLD: gold_clients_kpis vide"
    assert (kpis["nb_achats"] >= 0).all(), "QA GOLD: nb_achats négatif"
    assert (kpis["total_achats"] >= 0).all(), "QA GOLD: total_achats négatif"
    print(f"✓ Clients KPIs: {len(kpis)} clients, {kpis['nb_achats'].sum()} achats totaux")

    # CA mensuel
    assert len(ca) > 0, "QA GOLD: gold_ca_mensuel vide"
    assert (ca["chiffre_affaires"] >= 0).all(), "QA GOLD: CA négatif détecté"
    assert (ca["nb_achats"] > 0).all(), "QA GOLD: nb_achats invalide dans ca_mensuel"
    print(f"✓ CA mensuel: {len(ca)} mois, CA total = {ca['chiffre_affaires'].sum():.2f}€")

    # Top produits
    assert len(top) > 0, "QA GOLD: gold_top_produits vide"
    assert (top["montant_total"] >= 0).all(), "QA GOLD: montant_total négatif détecté"
    assert (top["nb_ventes"] > 0).all(), "QA GOLD: nb_ventes invalide"
    print(f"✓ Top produits: {len(top)} produits")

    # Cohérence inter-tables
    total_achats_kpis = kpis["nb_achats"].sum()
    total_achats_ca = ca["nb_achats"].sum()
    assert total_achats_kpis == total_achats_ca, f"QA GOLD: incohérence nb_achats ({total_achats_kpis} vs {total_achats_ca})"
    print(f"✓ Cohérence: {total_achats_kpis} achats vérifiés")

    print("\n✓ QA GOLD OK - Toutes les validations passées")
    return True


# --------------------------------------------------
# FLOW GOLD
# --------------------------------------------------

@flow(name="Gold Aggregation Flow")
def gold_aggregation_flow(top_n_produits: int = 10) -> dict:
    clients_kpis = build_gold_clients_kpis()
    ca_mensuel = build_gold_ca_mensuel()
    top_produits = build_gold_top_produits(top_n=top_n_produits)

    gold_quality_checks()

    return {
        "gold_clients_kpis": clients_kpis,
        "gold_ca_mensuel": ca_mensuel,
        "gold_top_produits": top_produits,
    }


if __name__ == "__main__":
    result = gold_aggregation_flow(top_n_produits=10)
    print("Gold aggregation complete:", result)
