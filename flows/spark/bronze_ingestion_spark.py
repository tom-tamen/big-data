"""Bronze layer ingestion with PySpark - idempotent, schema-aware, with quarantine."""
import hashlib
import logging
from datetime import datetime
from io import BytesIO
from pathlib import Path

from prefect import flow, task
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from flows.config import BUCKET_BRONZE_SPARK, BUCKET_SOURCES_SPARK, get_minio_client
from flows.spark.spark_config import (
    get_spark_session, 
    SCHEMA_CLIENTS_BRONZE, 
    SCHEMA_ACHATS_BRONZE,
    create_quarantine_schema
)
from flows.pipeline_metrics import PipelineMetrics, setup_logging, log_dataframe_stats


setup_logging(log_level="INFO", log_file=Path("./data/logs/bronze_spark.log"))
logger = logging.getLogger(__name__)


def compute_file_checksum(file_path: str) -> str:
    """Compute MD5 checksum of a file."""
    md5 = hashlib.md5()
    with open(file_path, 'rb') as f:
        for chunk in iter(lambda: f.read(8192), b""):
            md5.update(chunk)
    return md5.hexdigest()


@task(name="upload_to_sources_spark", retries=2)
def upload_csv_to_sources(file_path: str, object_name: str) -> dict:
    """
    Upload local CSV file to MinIO sources bucket with metadata.
    
    Returns:
        Dict with object_name, checksum, size
    """
    client = get_minio_client()

    if not client.bucket_exists(BUCKET_SOURCES_SPARK):
        client.make_bucket(BUCKET_SOURCES_SPARK)

    # Compute checksum for idempotency
    checksum = compute_file_checksum(file_path)
    file_size = Path(file_path).stat().st_size
    
    # Check if file already exists with same checksum
    try:
        existing = client.stat_object(BUCKET_SOURCES_SPARK, object_name)
        existing_checksum = existing.metadata.get('x-amz-meta-checksum', '')
        
        if existing_checksum == checksum:
            logger.info(f"File {object_name} already exists with same checksum - skipping upload")
            return {
                "object_name": object_name,
                "checksum": checksum,
                "size_bytes": file_size,
                "uploaded": False
            }
    except Exception:
        pass  # File doesn't exist, proceed with upload
    
    # Upload with metadata
    client.fput_object(
        BUCKET_SOURCES_SPARK, 
        object_name, 
        file_path,
        metadata={"checksum": checksum}
    )
    
    logger.info(f"Uploaded {object_name} to {BUCKET_SOURCES_SPARK} (checksum: {checksum[:8]}...)")
    
    return {
        "object_name": object_name,
        "checksum": checksum,
        "size_bytes": file_size,
        "uploaded": True
    }


@task(name="copy_to_bronze_spark", retries=2)
def copy_to_bronze_layer_spark(source_metadata: dict, dataset_type: str) -> dict:
    """
    Copy CSV from sources to bronze as Parquet using PySpark.
    Validates data, handles schema evolution, quarantines invalid records.
    
    Args:
        source_metadata: Metadata from upload task
        dataset_type: 'clients' or 'achats'
    
    Returns:
        Processing metrics
    """
    metrics = PipelineMetrics(
        layer="bronze",
        dataset=dataset_type,
        start_time=datetime.now()
    )
    
    spark = get_spark_session(app_name=f"Bronze Ingestion - {dataset_type}")
    client = get_minio_client()
    
    object_name = source_metadata["object_name"]
    
    try:
        # Read CSV from MinIO
        response = client.get_object(BUCKET_SOURCES_SPARK, object_name)
        data = response.read()
        response.close()
        response.release_conn()
        
        # Create temp file for Spark to read
        temp_path = f"/tmp/{object_name}"
        with open(temp_path, 'wb') as f:
            f.write(data)
        
        # Read with Spark (infer schema first, then validate)
        df_raw = spark.read.csv(
            temp_path, 
            header=True, 
            inferSchema=True,
            mode="PERMISSIVE",
            columnNameOfCorruptRecord="_corrupt_record"
        )
        
        metrics.rows_read = df_raw.count()
        logger.info(f"Read {metrics.rows_read} rows from {object_name}")
        
        # Add ingestion metadata
        df_bronze = df_raw.withColumn("_ingestion_timestamp", F.current_timestamp()) \
                          .withColumn("_source_file", F.lit(object_name))
        
        # Quarantine corrupt records
        if "_corrupt_record" in df_bronze.columns:
            corrupt_df = df_bronze.filter(F.col("_corrupt_record").isNotNull())
            metrics.rows_rejected = corrupt_df.count()
            
            if metrics.rows_rejected > 0:
                logger.warning(f"Found {metrics.rows_rejected} corrupt records")
                
                # Save quarantine
                quarantine_path = f"./data/quarantine/bronze/{dataset_type}/corrupt_{datetime.now().strftime('%Y%m%d_%H%M%S')}.parquet"
                corrupt_df.write.mode("append").parquet(quarantine_path)
                
                metrics.errors.append({
                    "type": "corrupt_records",
                    "count": metrics.rows_rejected,
                    "quarantine_path": quarantine_path
                })
            
            # Keep only valid records
            df_bronze = df_bronze.filter(F.col("_corrupt_record").isNull()) \
                                 .drop("_corrupt_record")
        
        # Schema validation and casting
        expected_schema = SCHEMA_CLIENTS_BRONZE if dataset_type == "clients" else SCHEMA_ACHATS_BRONZE
        
        # Check for missing/extra columns
        expected_cols = {f.name for f in expected_schema.fields if not f.name.startswith("_")}
        actual_cols = {c for c in df_bronze.columns if not c.startswith("_")}
        
        missing_cols = expected_cols - actual_cols
        extra_cols = actual_cols - expected_cols
        
        if missing_cols:
            logger.warning(f"Missing columns: {missing_cols} - adding with null values")
            for col in missing_cols:
                df_bronze = df_bronze.withColumn(col, F.lit(None))
            metrics.warnings.append(f"Added missing columns: {missing_cols}")
        
        if extra_cols:
            logger.warning(f"Extra columns detected: {extra_cols} - keeping them")
            metrics.warnings.append(f"Extra columns: {extra_cols}")
        
        # Calculate null rates
        total_rows = df_bronze.count()
        for col in df_bronze.columns:
            null_count = df_bronze.filter(F.col(col).isNull()).count()
            metrics.null_rate[col] = round(null_count / total_rows * 100, 2) if total_rows > 0 else 0
        
        log_dataframe_stats(df_bronze, f"Bronze {dataset_type}", logger)
        
        # Write to MinIO as Parquet
        if not client.bucket_exists(BUCKET_BRONZE_SPARK):
            client.make_bucket(BUCKET_BRONZE_SPARK)
        
        parquet_name = object_name.replace('.csv', '.parquet')
        local_parquet_path = f"/tmp/bronze_{parquet_name}"
        
        # Write locally first
        df_bronze.write.mode("overwrite").parquet(local_parquet_path)
        
        # Upload to MinIO
        import os
        for root, dirs, files in os.walk(local_parquet_path):
            for file in files:
                if file.endswith('.parquet'):
                    local_file = os.path.join(root, file)
                    minio_key = f"{parquet_name}/{file}"
                    client.fput_object(BUCKET_BRONZE_SPARK, minio_key, local_file)
        
        metrics.rows_written = df_bronze.count()
        metrics.partitions_written = df_bronze.rdd.getNumPartitions()
        
        logger.info(f"Saved {BUCKET_BRONZE_SPARK}/{parquet_name} ({metrics.rows_written} rows)")
        
        # Cleanup
        os.remove(temp_path)
        import shutil
        shutil.rmtree(local_parquet_path, ignore_errors=True)
        
    except Exception as e:
        logger.error(f"Error processing {dataset_type}: {e}", exc_info=True)
        metrics.errors.append({"type": "processing_error", "message": str(e)})
        raise
    
    finally:
        metrics.end_time = datetime.now()
        metrics.finalize()
        
        # Save metrics report
        report_path = Path(f"./data/reports/bronze_{dataset_type}_{datetime.now().strftime('%Y%m%d_%H%M%S')}.json")
        metrics.save_report(report_path)
        
        spark.stop()
    
    return metrics.to_dict()


@flow(name="Bronze Ingestion Flow (PySpark)")
def bronze_ingestion_flow_spark(data_dir: str = "./data/sources") -> dict:
    """
    Main flow: Upload CSV files to sources and convert to Parquet in bronze layer using PySpark.
    Idempotent, with quarantine and detailed metrics.
    """
    data_path = Path(data_dir)

    clients_file = str(data_path / "clients.csv")
    achats_file = str(data_path / "achats.csv")

    # Upload CSVs to sources bucket (with idempotency check)
    clients_meta = upload_csv_to_sources(clients_file, "clients.csv")
    achats_meta = upload_csv_to_sources(achats_file, "achats.csv")

    # Convert to Parquet in bronze layer with PySpark
    bronze_clients_metrics = copy_to_bronze_layer_spark(clients_meta, "clients")
    bronze_achats_metrics = copy_to_bronze_layer_spark(achats_meta, "achats")

    return {
        "clients": bronze_clients_metrics,
        "achats": bronze_achats_metrics
    }


if __name__ == "__main__":
    result = bronze_ingestion_flow_spark()
    print(f"Bronze ingestion complete (PySpark):")
    print(f"  Clients: {result['clients']['rows_written']} rows in {result['clients']['processing_time_sec']:.2f}s")
    print(f"  Achats: {result['achats']['rows_written']} rows in {result['achats']['processing_time_sec']:.2f}s")
