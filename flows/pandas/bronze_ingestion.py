from io import BytesIO
from pathlib import Path

import pandas as pd
from prefect import flow, task

from flows.config import BUCKET_BRONZE, BUCKET_SOURCES, get_minio_client

@task(name="upload_to_sources", retries=2)
def upload_csv_to_sources(file_path: str, object_name: str) -> str:
    """
    Upload local CSV file to MinIO sources bucket.

    Args:
        file_path: Path to local CSV file
        object_name: Name of object in MinIO

    Returns:
        Object name in MinIO
    """

    client = get_minio_client()

    if not client.bucket_exists(BUCKET_SOURCES):
        client.make_bucket(BUCKET_SOURCES)

    client.fput_object(BUCKET_SOURCES, object_name, file_path)
    print(f"Uploaded {object_name} to {BUCKET_SOURCES}")
    return object_name

@task(name="copy_to_bronze", retries=2)
def copy_to_bronze_layer(source_name: str) -> str:
    """
    Copy CSV from sources to bronze bucket as Parquet (raw data lake layer).
    Validates data integrity during conversion.

    Args:
        source_name: Name of CSV object in sources bucket

    Returns:
        Object name in bronze layer (Parquet format)
    """

    client = get_minio_client()

    if not client.bucket_exists(BUCKET_BRONZE):
        client.make_bucket(BUCKET_BRONZE)
    
    # Read CSV from sources
    response = client.get_object(BUCKET_SOURCES, source_name)
    data = response.read()
    response.close()
    response.release_conn()

    # Convert CSV to DataFrame and validate
    df = pd.read_csv(BytesIO(data))
    
    # Basic validation
    assert not df.empty, f"Bronze: {source_name} est vide"
    assert len(df.columns) > 0, f"Bronze: {source_name} n'a pas de colonnes"
    
    print(f"Bronze ingestion: {source_name} -> {len(df)} rows, {len(df.columns)} columns")
    
    # Convert to Parquet
    parquet_name = source_name.replace('.csv', '.parquet')
    buf = BytesIO()
    df.to_parquet(buf, engine='pyarrow', compression='snappy', index=False)
    buf.seek(0)

    client.put_object(
        BUCKET_BRONZE,
        parquet_name,
        buf,
        length=buf.getbuffer().nbytes
    )
    print(f"Saved {BUCKET_BRONZE}/{parquet_name} (Parquet, {buf.getbuffer().nbytes} bytes)")
    return parquet_name

@flow(name="Bronze Ingestion Flow")
def bronze_ingestion_flow(data_dir: str = "./data/sources") -> dict:
    """
    Main flow: Upload CSV files to sources and copy to bronze layer as Parquet.

    Args:
        data_dir: Directory containing source CSV files

    Returns:
        Dictionary with ingested Parquet file names
    """
    data_path = Path(data_dir)

    clients_file = str(data_path / "clients.csv")
    achats_file = str(data_path / "achats.csv")

    # Upload CSVs to sources bucket
    clients_name = upload_csv_to_sources(clients_file, "clients.csv")
    achats_name = upload_csv_to_sources(achats_file, "achats.csv")

    # Convert to Parquet in bronze layer
    bronze_clients = copy_to_bronze_layer(clients_name)
    bronze_achats = copy_to_bronze_layer(achats_name)

    return {
        "clients": bronze_clients,
        "achats": bronze_achats
    }

if __name__ == "__main__":
    result = bronze_ingestion_flow()
    print(f"Bronze ingestion complete: {result}")