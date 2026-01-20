import pandas as pd
from io import BytesIO
from prefect import flow, task
from flows.config import BUCKET_BRONZE, BUCKET_SILVER, get_minio_client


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

    client.put_object(
        bucket,
        object_name,
        buf,
        length=buf.getbuffer().nbytes
    )

    print(f"Saved {bucket}/{object_name} ({len(df)} rows, {buf.getbuffer().nbytes} bytes)")


# --------------------------------------------------
# NETTOYAGE GENERIQUE
# --------------------------------------------------

def standardize_empty_values(df: pd.DataFrame) -> pd.DataFrame:
    df = df.replace(["", " ", "null", "NULL", "nan", "NaN"], pd.NA)
    return df


def standardize_dates(df: pd.DataFrame, column: str) -> pd.DataFrame:
    df[column] = pd.to_datetime(df[column], errors="coerce")
    return df


def remove_outliers(df: pd.DataFrame, column: str, min_value: float, max_value: float):
    return df[(df[column] >= min_value) & (df[column] <= max_value)]


# --------------------------------------------------
# TRANSFORMATION CLIENTS
# --------------------------------------------------

@task(name="clean_clients")
def transform_clients() -> str:
    """Transform and clean clients data from Bronze to Silver layer."""

    df = read_parquet_from_minio(BUCKET_BRONZE, "clients.parquet")

    print(f"Bronze clients: {len(df)} rows")
    print("Colonnes avec valeurs manquantes (clients) :")
    print(df.isnull().sum())

    df = standardize_empty_values(df)

    # Colonnes critiques
    df = df.dropna(subset=["id_client", "email"])

    df = standardize_dates(df, "date_inscription")

    df = df.dropna(subset=["date_inscription"])

    # Typage et normalisation
    df["id_client"] = df["id_client"].astype(int)
    df["email"] = df["email"].str.lower().str.strip()
    df["nom"] = df["nom"].astype(str).str.title()
    df["pays"] = df["pays"].astype(str).str.title()

    # Validation email basique
    df = df[df["email"].str.contains("@", na=False)]

    # Dédoublonnage
    df = df.drop_duplicates(subset=["id_client"])

    # Assertions qualité
    assert df["id_client"].is_unique, "Doublons détectés dans id_client"
    assert len(df) > 0, "Silver clients: DataFrame vide après nettoyage"
    assert (df["id_client"] > 0).all(), "Silver clients: id_client invalides détectés"

    print(f"Silver clients: {len(df)} rows après nettoyage")

    write_parquet_to_minio(BUCKET_SILVER, "clients.parquet", df)

    return "clients.parquet"


# --------------------------------------------------
# TRANSFORMATION ACHATS
# --------------------------------------------------

@task(name="clean_achats")
def transform_achats() -> str:
    """Transform and clean achats data from Bronze to Silver layer."""

    df = read_parquet_from_minio(BUCKET_BRONZE, "achats.parquet")

    print(f"Bronze achats: {len(df)} rows")
    print("Colonnes avec valeurs manquantes (achats) :")
    print(df.isnull().sum())

    df = standardize_empty_values(df)

    # Colonnes critiques
    df = df.dropna(subset=["id_achat", "client_id", "montant_achat"])

    df = standardize_dates(df, "date_achat")

    df = df.dropna(subset=["date_achat"])

    # Typage
    df["id_achat"] = df["id_achat"].astype(int)
    df["client_id"] = df["client_id"].astype(int)
    df["montant_achat"] = df["montant_achat"].astype(float)
    df["produit"] = df["produit"].astype(str).str.title()

    # Validation business
    initial_count = len(df)
    df = remove_outliers(df, "montant_achat", 1, 5000)
    removed = initial_count - len(df)
    if removed > 0:
        print(f"Removed {removed} outliers (montant_achat hors [1, 5000])")

    # Validation dates cohérentes
    df = df[df["date_achat"] <= pd.Timestamp.now()]

    # Dédoublonnage
    df = df.drop_duplicates(
        subset=["id_achat", "client_id", "date_achat", "montant_achat"]
    )

    # Assertions qualité
    assert df["id_achat"].is_unique, "Doublons détectés dans id_achat"
    assert len(df) > 0, "Silver achats: DataFrame vide après nettoyage"
    assert (df["montant_achat"] > 0).all(), "Silver achats: montants négatifs ou nuls détectés"
    assert (df["id_achat"] > 0).all(), "Silver achats: id_achat invalides détectés"
    assert (df["client_id"] > 0).all(), "Silver achats: client_id invalides détectés"

    print(f"Silver achats: {len(df)} rows après nettoyage")

    write_parquet_to_minio(BUCKET_SILVER, "achats.parquet", df)

    return "achats.parquet"


# --------------------------------------------------
# CONTROLES QUALITE CROISES
# --------------------------------------------------

@task(name="quality_checks")
def cross_quality_checks():
    """Perform cross-table quality checks on Silver layer data."""

    clients = read_parquet_from_minio(BUCKET_SILVER, "clients.parquet")
    achats = read_parquet_from_minio(BUCKET_SILVER, "achats.parquet")

    print("\n--- CONTROLES QUALITE ---")

    # Intégrité référentielle
    missing_clients = achats[~achats["client_id"].isin(clients["id_client"])]

    if not missing_clients.empty:
        print(f"⚠️  ATTENTION : {len(missing_clients)} achats avec client_id inexistant !")
        print(missing_clients.head())
        raise ValueError("Intégrité référentielle violée: achats avec clients manquants")
    else:
        print("✓ Contrôle OK : tous les achats référencent des clients existants")

    # Taux de complétude
    print("\nTaux de valeurs nulles (clients) :")
    null_rates_clients = clients.isnull().mean()
    print(null_rates_clients[null_rates_clients > 0])

    print("\nTaux de valeurs nulles (achats) :")
    null_rates_achats = achats.isnull().mean()
    print(null_rates_achats[null_rates_achats > 0])

    # Stats descriptives
    print(f"\n✓ Total clients: {len(clients)}")
    print(f"✓ Total achats: {len(achats)}")
    print(f"✓ Panier moyen: {achats['montant_achat'].mean():.2f}€")
    print(f"✓ Montant total: {achats['montant_achat'].sum():.2f}€")

    # Assertions critiques
    assert len(clients) > 0, "Silver: aucun client après nettoyage"
    assert len(achats) > 0, "Silver: aucun achat après nettoyage"
    assert achats["montant_achat"].sum() > 0, "Silver: montant total des achats invalide"

    return True


# --------------------------------------------------
# FLOW PRINCIPAL
# --------------------------------------------------

@flow(name="Silver Transformation Flow")
def silver_transformation_flow():
    """Main Silver transformation flow: clean and validate Bronze data."""

    clients = transform_clients()
    achats = transform_achats()

    cross_quality_checks()

    return {
        "clients": clients,
        "achats": achats
    }


if __name__ == "__main__":
    result = silver_transformation_flow()
    print("Silver transformation complete:", result)
