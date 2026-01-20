"""Silver layer transformations with PySpark - data quality, schema evolution, quarantine."""
import logging
from datetime import datetime
from pathlib import Path

from prefect import flow, task
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import IntegerType, DoubleType, DateType

from flows.config import BUCKET_BRONZE_SPARK, BUCKET_SILVER_SPARK, get_minio_client
from flows.spark.spark_config import get_spark_session, SCHEMA_CLIENTS, SCHEMA_ACHATS
from flows.pipeline_metrics import PipelineMetrics, setup_logging, log_dataframe_stats, create_error_report


setup_logging(log_level="INFO", log_file=Path("./data/logs/silver_spark.log"))
logger = logging.getLogger(__name__)


def read_parquet_from_minio_spark(spark: SparkSession, bucket: str, object_prefix: str):
    """Read Parquet from MinIO into Spark DataFrame.
    
    Note: DataFrame is cached to avoid lazy evaluation issues after temp dir cleanup.
    """
    client = get_minio_client()
    
    # Download all parquet files
    import os
    import shutil
    temp_dir = f"/tmp/spark_read_{object_prefix.replace('/', '_')}"
    os.makedirs(temp_dir, exist_ok=True)
    
    try:
        # List objects with prefix
        objects = client.list_objects(bucket, prefix=object_prefix, recursive=True)
        
        for obj in objects:
            if obj.object_name.endswith('.parquet'):
                local_path = os.path.join(temp_dir, os.path.basename(obj.object_name))
                client.fget_object(bucket, obj.object_name, local_path)
        
        # Read with Spark and cache to materialize the data
        df = spark.read.parquet(temp_dir)
        df = df.cache()  # Force materialization before cleanup
        df.count()  # Trigger action to load data into cache
        return df
    
    finally:
        shutil.rmtree(temp_dir, ignore_errors=True)


def write_parquet_to_minio_spark(df, bucket: str, object_prefix: str):
    """Write Spark DataFrame as Parquet to MinIO."""
    client = get_minio_client()
    
    if not client.bucket_exists(bucket):
        client.make_bucket(bucket)
    
    import os
    import shutil
    temp_dir = f"/tmp/spark_write_{object_prefix.replace('/', '_')}"
    
    # Write locally
    df.write.mode("overwrite").parquet(temp_dir)
    
    # Upload to MinIO
    try:
        for root, dirs, files in os.walk(temp_dir):
            for file in files:
                if file.endswith('.parquet'):
                    local_file = os.path.join(root, file)
                    minio_key = f"{object_prefix}/{file}"
                    client.fput_object(bucket, minio_key, local_file)
    finally:
        shutil.rmtree(temp_dir, ignore_errors=True)


@task(name="clean_clients_spark")
def transform_clients_spark() -> dict:
    """Transform and clean clients data from Bronze to Silver using PySpark."""
    
    metrics = PipelineMetrics(
        layer="silver",
        dataset="clients",
        start_time=datetime.now()
    )
    
    spark = get_spark_session(app_name="Silver Transformation - Clients")
    
    try:
        # Read from Bronze
        df = read_parquet_from_minio_spark(spark, BUCKET_BRONZE_SPARK, "clients.parquet")
        metrics.rows_read = df.count()
        
        logger.info(f"Bronze clients: {metrics.rows_read} rows")
        
        # Drop ingestion metadata columns
        metadata_cols = [c for c in df.columns if c.startswith("_")]
        df = df.drop(*metadata_cols)
        
        # Standardize empty values -> null
        for col in df.columns:
            df = df.withColumn(
                col,
                F.when(F.col(col).isin("", " ", "null", "NULL", "nan", "NaN"), None)
                 .otherwise(F.col(col))
            )
        
        # Drop rows with null in critical columns
        df = df.dropna(subset=["id_client", "email"])
        
        # Parse and validate dates
        df = df.withColumn("date_inscription", F.to_date(F.col("date_inscription")))
        df = df.dropna(subset=["date_inscription"])
        
        # Type casting and normalization
        df = df.withColumn("id_client", F.col("id_client").cast(IntegerType()))
        df = df.withColumn("email", F.lower(F.trim(F.col("email"))))
        df = df.withColumn("nom", F.initcap(F.col("nom")))
        df = df.withColumn("pays", F.initcap(F.col("pays")))
        
        # Email validation
        email_valid = df.filter(F.col("email").contains("@"))
        email_invalid = df.filter(~F.col("email").contains("@"))
        
        invalid_count = email_invalid.count()
        if invalid_count > 0:
            logger.warning(f"Quarantining {invalid_count} clients with invalid emails")
            metrics.rows_rejected += invalid_count
            
            quarantine_path = f"./data/quarantine/silver/clients/invalid_email_{datetime.now().strftime('%Y%m%d_%H%M%S')}.parquet"
            email_invalid.write.mode("append").parquet(quarantine_path)
            
            metrics.errors.append({
                "type": "invalid_email",
                "count": invalid_count,
                "quarantine_path": quarantine_path
            })
        
        df = email_valid
        
        # Remove duplicates
        initial_count = df.count()
        df = df.dropDuplicates(["id_client"])
        duplicates_removed = initial_count - df.count()
        
        if duplicates_removed > 0:
            logger.info(f"Removed {duplicates_removed} duplicate id_client")
            metrics.warnings.append(f"Duplicates removed: {duplicates_removed}")
        
        # Validation assertions
        unique_count = df.select("id_client").distinct().count()
        total_count = df.count()
        
        assert unique_count == total_count, "Doublons détectés dans id_client après nettoyage"
        assert total_count > 0, "Silver clients: DataFrame vide après nettoyage"
        
        # Check for negative IDs
        negative_ids = df.filter(F.col("id_client") <= 0).count()
        assert negative_ids == 0, f"Silver clients: {negative_ids} id_client invalides détectés"
        
        # Calculate null rates
        for col in df.columns:
            null_count = df.filter(F.col(col).isNull()).count()
            metrics.null_rate[col] = round(null_count / total_count * 100, 2) if total_count > 0 else 0
        
        logger.info(f"Silver clients: {total_count} rows après nettoyage")
        
        # Write to Silver
        write_parquet_to_minio_spark(df, BUCKET_SILVER_SPARK, "clients.parquet")
        metrics.rows_written = df.count()
        metrics.partitions_written = df.rdd.getNumPartitions()
        
        log_dataframe_stats(df, "Silver clients", logger)
        
    except Exception as e:
        logger.error(f"Error in clients transformation: {e}", exc_info=True)
        metrics.errors.append({"type": "processing_error", "message": str(e)})
        raise
    
    finally:
        metrics.end_time = datetime.now()
        metrics.finalize()
        
        report_path = Path(f"./data/reports/silver_clients_{datetime.now().strftime('%Y%m%d_%H%M%S')}.json")
        metrics.save_report(report_path)
        
        spark.stop()
    
    return metrics.to_dict()


@task(name="clean_achats_spark")
def transform_achats_spark() -> dict:
    """Transform and clean achats data from Bronze to Silver using PySpark."""
    
    metrics = PipelineMetrics(
        layer="silver",
        dataset="achats",
        start_time=datetime.now()
    )
    
    spark = get_spark_session(app_name="Silver Transformation - Achats")
    
    try:
        # Read from Bronze
        df = read_parquet_from_minio_spark(spark, BUCKET_BRONZE_SPARK, "achats.parquet")
        metrics.rows_read = df.count()
        
        logger.info(f"Bronze achats: {metrics.rows_read} rows")
        
        # Drop metadata columns
        metadata_cols = [c for c in df.columns if c.startswith("_")]
        df = df.drop(*metadata_cols)
        
        # Standardize empty values
        for col in df.columns:
            df = df.withColumn(
                col,
                F.when(F.col(col).isin("", " ", "null", "NULL", "nan", "NaN"), None)
                 .otherwise(F.col(col))
            )
        
        # Drop rows with null in critical columns
        df = df.dropna(subset=["id_achat", "client_id", "montant_achat"])
        
        # Parse dates
        df = df.withColumn("date_achat", F.to_date(F.col("date_achat")))
        df = df.dropna(subset=["date_achat"])
        
        # Type casting
        df = df.withColumn("id_achat", F.col("id_achat").cast(IntegerType()))
        df = df.withColumn("client_id", F.col("client_id").cast(IntegerType()))
        df = df.withColumn("montant_achat", F.col("montant_achat").cast(DoubleType()))
        df = df.withColumn("produit", F.initcap(F.col("produit")))
        
        # Remove outliers (montant_achat between 1 and 5000)
        initial_count = df.count()
        df_filtered = df.filter((F.col("montant_achat") >= 1) & (F.col("montant_achat") <= 5000))
        outliers_removed = initial_count - df_filtered.count()
        
        if outliers_removed > 0:
            logger.info(f"Removed {outliers_removed} outliers (montant_achat hors [1, 5000])")
            metrics.outliers_removed = outliers_removed
            metrics.warnings.append(f"Outliers removed: {outliers_removed}")
        
        df = df_filtered
        
        # Validate dates (should not be in future)
        future_dates = df.filter(F.col("date_achat") > F.current_date()).count()
        if future_dates > 0:
            logger.warning(f"Removing {future_dates} achats with future dates")
            df = df.filter(F.col("date_achat") <= F.current_date())
            metrics.rows_rejected += future_dates
        
        # Remove duplicates
        initial_count = df.count()
        df = df.dropDuplicates(["id_achat", "client_id", "date_achat", "montant_achat"])
        duplicates_removed = initial_count - df.count()
        
        if duplicates_removed > 0:
            logger.info(f"Removed {duplicates_removed} duplicate achats")
        
        # Validation assertions
        unique_achats = df.select("id_achat").distinct().count()
        total_achats = df.count()
        
        assert unique_achats == total_achats, "Doublons détectés dans id_achat"
        assert total_achats > 0, "Silver achats: DataFrame vide après nettoyage"
        
        negative_amounts = df.filter(F.col("montant_achat") <= 0).count()
        assert negative_amounts == 0, f"Silver achats: {negative_amounts} montants négatifs/nuls détectés"
        
        # Calculate null rates
        for col in df.columns:
            null_count = df.filter(F.col(col).isNull()).count()
            metrics.null_rate[col] = round(null_count / total_achats * 100, 2) if total_achats > 0 else 0
        
        logger.info(f"Silver achats: {total_achats} rows après nettoyage")
        
        # Write to Silver (partitioned by year/month)
        df = df.withColumn("year", F.year(F.col("date_achat"))) \
               .withColumn("month", F.month(F.col("date_achat")))
        
        write_parquet_to_minio_spark(df, BUCKET_SILVER_SPARK, "achats.parquet")
        metrics.rows_written = df.count()
        metrics.partitions_written = df.rdd.getNumPartitions()
        
        log_dataframe_stats(df, "Silver achats", logger)
        
    except Exception as e:
        logger.error(f"Error in achats transformation: {e}", exc_info=True)
        metrics.errors.append({"type": "processing_error", "message": str(e)})
        raise
    
    finally:
        metrics.end_time = datetime.now()
        metrics.finalize()
        
        report_path = Path(f"./data/reports/silver_achats_{datetime.now().strftime('%Y%m%d_%H%M%S')}.json")
        metrics.save_report(report_path)
        
        spark.stop()
    
    return metrics.to_dict()


@task(name="quality_checks_spark")
def cross_quality_checks_spark() -> dict:
    """Perform cross-table quality checks on Silver layer using PySpark."""
    
    spark = get_spark_session(app_name="Silver Quality Checks")
    
    try:
        clients = read_parquet_from_minio_spark(spark, BUCKET_SILVER_SPARK, "clients.parquet")
        achats = read_parquet_from_minio_spark(spark, BUCKET_SILVER_SPARK, "achats.parquet")
        
        logger.info("\n--- CONTROLES QUALITE SPARK ---")
        
        # Intégrité référentielle
        client_ids = clients.select("id_client").distinct()
        missing_clients = achats.join(client_ids, achats.client_id == client_ids.id_client, "left_anti")
        missing_count = missing_clients.count()
        
        if missing_count > 0:
            logger.error(f"⚠️ ATTENTION : {missing_count} achats avec client_id inexistant !")
            missing_clients.show(10)
            raise ValueError("Intégrité référentielle violée: achats avec clients manquants")
        else:
            logger.info("✓ Contrôle OK : tous les achats référencent des clients existants")
        
        # Stats
        total_clients = clients.count()
        total_achats = achats.count()
        avg_panier = achats.agg(F.avg("montant_achat")).collect()[0][0]
        total_ca = achats.agg(F.sum("montant_achat")).collect()[0][0]
        
        logger.info(f"\n✓ Total clients: {total_clients}")
        logger.info(f"✓ Total achats: {total_achats}")
        logger.info(f"✓ Panier moyen: {avg_panier:.2f}€")
        logger.info(f"✓ Montant total: {total_ca:.2f}€")
        
        return {
            "total_clients": total_clients,
            "total_achats": total_achats,
            "avg_panier": float(avg_panier),
            "total_ca": float(total_ca),
            "referential_integrity": "OK"
        }
    
    finally:
        spark.stop()


@flow(name="Silver Transformation Flow (PySpark)")
def silver_transformation_flow_spark():
    """Main Silver transformation flow using PySpark."""
    
    clients_metrics = transform_clients_spark()
    achats_metrics = transform_achats_spark()
    
    quality_results = cross_quality_checks_spark()
    
    return {
        "clients": clients_metrics,
        "achats": achats_metrics,
        "quality": quality_results
    }


if __name__ == "__main__":
    result = silver_transformation_flow_spark()
    print("Silver transformation complete (PySpark):")
    print(f"  Clients: {result['clients']['rows_written']} rows in {result['clients']['processing_time_sec']:.2f}s")
    print(f"  Achats: {result['achats']['rows_written']} rows in {result['achats']['processing_time_sec']:.2f}s")
    print(f"  Quality: {result['quality']['referential_integrity']}")
