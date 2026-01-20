"""Spark configuration and schemas."""
import os
import logging
from typing import Optional

from pyspark.sql import SparkSession
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType, 
    DoubleType, DateType, TimestampType
)


# Schémas explicites
SCHEMA_CLIENTS = StructType([
    StructField("id_client", IntegerType(), nullable=False),
    StructField("nom", StringType(), nullable=True),
    StructField("email", StringType(), nullable=False),
    StructField("date_inscription", DateType(), nullable=True),
    StructField("pays", StringType(), nullable=True),
])

SCHEMA_ACHATS = StructType([
    StructField("id_achat", IntegerType(), nullable=False),
    StructField("client_id", IntegerType(), nullable=False),
    StructField("date_achat", DateType(), nullable=True),
    StructField("montant_achat", DoubleType(), nullable=True),
    StructField("produit", StringType(), nullable=True),
])

# Schémas avec métadonnées d'ingestion
SCHEMA_CLIENTS_BRONZE = StructType([
    StructField("id_client", IntegerType(), nullable=True),
    StructField("nom", StringType(), nullable=True),
    StructField("email", StringType(), nullable=True),
    StructField("date_inscription", StringType(), nullable=True),  # String initially
    StructField("pays", StringType(), nullable=True),
    StructField("_ingestion_timestamp", TimestampType(), nullable=False),
    StructField("_source_file", StringType(), nullable=False),
])

SCHEMA_ACHATS_BRONZE = StructType([
    StructField("id_achat", IntegerType(), nullable=True),
    StructField("client_id", IntegerType(), nullable=True),
    StructField("date_achat", StringType(), nullable=True),  # String initially
    StructField("montant_achat", DoubleType(), nullable=True),
    StructField("produit", StringType(), nullable=True),
    StructField("_ingestion_timestamp", TimestampType(), nullable=False),
    StructField("_source_file", StringType(), nullable=False),
])


def get_spark_session(
    app_name: str = "BigData Pipeline",
    master: Optional[str] = None,
    local_mode: bool = True
) -> SparkSession:
    """
    Create or get SparkSession with optimized configuration.
    
    Args:
        app_name: Application name
        master: Spark master URL (e.g., "spark://spark-master:7077")
        local_mode: If True, use local[*], else use master URL
    
    Returns:
        Configured SparkSession
    """
    
    builder = SparkSession.builder.appName(app_name)
    
    if local_mode:
        builder = builder.master("local[*]")
    elif master:
        builder = builder.master(master)
    else:
        # Try to connect to cluster or fallback to local
        spark_master = os.getenv("SPARK_MASTER_URL", "local[*]")
        builder = builder.master(spark_master)
    
    # Optimizations
    builder = (builder
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.default.parallelism", "8")
        .config("spark.driver.memory", "2g")
        .config("spark.executor.memory", "2g")
        .config("spark.sql.parquet.compression.codec", "snappy")
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        # Parquet timestamp compatibility for Pandas-written files
        .config("spark.sql.parquet.int96RebaseModeInRead", "CORRECTED")
        .config("spark.sql.parquet.int96RebaseModeInWrite", "CORRECTED")
        .config("spark.sql.parquet.datetimeRebaseModeInRead", "CORRECTED")
        .config("spark.sql.parquet.datetimeRebaseModeInWrite", "CORRECTED")
        # Hadoop S3A for MinIO (optional)
        .config("spark.hadoop.fs.s3a.endpoint", os.getenv("MINIO_ENDPOINT", "http://localhost:9000"))
        .config("spark.hadoop.fs.s3a.access.key", os.getenv("MINIO_ACCESS_KEY", "minioadmin"))
        .config("spark.hadoop.fs.s3a.secret.key", os.getenv("MINIO_SECRET_KEY", "minioadmin"))
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
    )
    
    spark = builder.getOrCreate()
    
    # Set log level
    spark.sparkContext.setLogLevel("WARN")
    
    logging.info(f"SparkSession created: {app_name}")
    logging.info(f"Master: {spark.sparkContext.master}")
    logging.info(f"Version: {spark.version}")
    
    return spark


def get_partition_strategy(dataset: str, date_column: str = "date_achat") -> list:
    """
    Get recommended partition columns for a dataset.
    
    Args:
        dataset: Dataset name (clients, achats)
        date_column: Date column for partitioning
    
    Returns:
        List of partition column names
    """
    strategies = {
        "clients": ["pays"],
        "achats": ["year", "month"],  # Derived from date_achat
        "clients_kpis": ["segment"],
    }
    
    return strategies.get(dataset, [])


def create_quarantine_schema(base_schema: StructType) -> StructType:
    """
    Extend schema with quarantine metadata.
    
    Args:
        base_schema: Original schema
    
    Returns:
        Schema with quarantine fields
    """
    return StructType(
        base_schema.fields + [
            StructField("_error_reason", StringType(), nullable=True),
            StructField("_error_timestamp", TimestampType(), nullable=False),
            StructField("_original_row", StringType(), nullable=True),
        ]
    )
