"""Gold layer aggregations with PySpark - business metrics and KPIs."""
import logging
from datetime import datetime
from pathlib import Path

from prefect import flow, task
from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import IntegerType, DoubleType

from flows.config import BUCKET_SILVER_SPARK, BUCKET_GOLD_SPARK, get_minio_client
from flows.spark.spark_config import get_spark_session
from flows.pipeline_metrics import PipelineMetrics, setup_logging, log_dataframe_stats


setup_logging(log_level="INFO", log_file=Path("./data/logs/gold_spark.log"))
logger = logging.getLogger(__name__)


def read_parquet_from_minio_spark(spark: SparkSession, bucket: str, object_prefix: str):
    """Read Parquet from MinIO into Spark DataFrame.
    
    Note: DataFrame is cached to avoid lazy evaluation issues after temp dir cleanup.
    """
    client = get_minio_client()
    
    import os
    import shutil
    temp_dir = f"/tmp/spark_read_{object_prefix.replace('/', '_').replace('.', '_')}"
    os.makedirs(temp_dir, exist_ok=True)
    
    try:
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
    temp_dir = f"/tmp/spark_write_{object_prefix.replace('/', '_').replace('.', '_')}"
    
    df.write.mode("overwrite").parquet(temp_dir)
    
    try:
        for root, dirs, files in os.walk(temp_dir):
            for file in files:
                if file.endswith('.parquet'):
                    local_file = os.path.join(root, file)
                    minio_key = f"{object_prefix}/{file}"
                    client.fput_object(bucket, minio_key, local_file)
    finally:
        shutil.rmtree(temp_dir, ignore_errors=True)


@task(name="build_gold_clients_kpis_spark")
def build_gold_clients_kpis_spark() -> dict:
    """Build aggregated client KPIs from Silver layer using PySpark."""
    
    metrics = PipelineMetrics(
        layer="gold",
        dataset="clients_kpis",
        start_time=datetime.now()
    )
    
    spark = get_spark_session(app_name="Gold Aggregation - Clients KPIs")
    
    try:
        clients = read_parquet_from_minio_spark(spark, BUCKET_SILVER_SPARK, "clients.parquet")
        achats = read_parquet_from_minio_spark(spark, BUCKET_SILVER_SPARK, "achats.parquet")
        
        # Remove partition columns if present
        if "year" in achats.columns:
            achats = achats.drop("year", "month")
        
        metrics.rows_read = clients.count() + achats.count()
        
        # Type casting
        clients = clients.withColumn("id_client", F.col("id_client").cast(IntegerType()))
        achats = achats.withColumn("client_id", F.col("client_id").cast(IntegerType()))
        achats = achats.withColumn("montant_achat", F.col("montant_achat").cast(DoubleType()))
        
        # Aggregations par client
        agg_achats = achats.groupBy("client_id").agg(
            F.count("id_achat").alias("nb_achats"),
            F.sum("montant_achat").alias("total_achats"),
            F.avg("montant_achat").alias("panier_moyen"),
            F.min("date_achat").alias("premier_achat"),
            F.max("date_achat").alias("dernier_achat")
        )
        
        # Join avec clients (left join pour garder tous les clients)
        gold = clients.join(agg_achats, clients.id_client == agg_achats.client_id, "left") \
                      .drop("client_id")
        
        # Remplir les valeurs nulles pour les clients sans achats
        gold = gold.fillna({
            "nb_achats": 0,
            "total_achats": 0.0,
            "panier_moyen": 0.0
        })
        
        gold = gold.withColumn("nb_achats", F.col("nb_achats").cast(IntegerType()))
        
        # Validations
        unique_count = gold.select("id_client").distinct().count()
        total_count = gold.count()
        
        assert unique_count == total_count, "GOLD clients_kpis: id_client non unique"
        assert total_count > 0, "GOLD clients_kpis: DataFrame vide"
        
        negative_nb = gold.filter(F.col("nb_achats") < 0).count()
        assert negative_nb == 0, "GOLD clients_kpis: nb_achats négatif"
        
        negative_total = gold.filter(F.col("total_achats") < 0).count()
        assert negative_total == 0, "GOLD clients_kpis: total_achats négatif"
        
        logger.info(f"Gold clients_kpis: {total_count} rows")
        
        # Write to Gold (partitioned by pays if available)
        if "pays" in gold.columns:
            write_parquet_to_minio_spark(gold, BUCKET_GOLD_SPARK, "gold_clients_kpis.parquet")
        else:
            write_parquet_to_minio_spark(gold, BUCKET_GOLD_SPARK, "gold_clients_kpis.parquet")
        
        metrics.rows_written = gold.count()
        log_dataframe_stats(gold, "Gold clients_kpis", logger)
        
    except Exception as e:
        logger.error(f"Error building clients KPIs: {e}", exc_info=True)
        metrics.errors.append({"type": "processing_error", "message": str(e)})
        raise
    
    finally:
        metrics.end_time = datetime.now()
        metrics.finalize()
        
        report_path = Path(f"./data/reports/gold_clients_kpis_{datetime.now().strftime('%Y%m%d_%H%M%S')}.json")
        metrics.save_report(report_path)
        
        spark.stop()
    
    return metrics.to_dict()


@task(name="build_gold_ca_mensuel_spark")
def build_gold_ca_mensuel_spark() -> dict:
    """Build monthly revenue aggregates using PySpark."""
    
    metrics = PipelineMetrics(
        layer="gold",
        dataset="ca_mensuel",
        start_time=datetime.now()
    )
    
    spark = get_spark_session(app_name="Gold Aggregation - CA Mensuel")
    
    try:
        achats = read_parquet_from_minio_spark(spark, BUCKET_SILVER_SPARK, "achats.parquet")
        
        # Remove partition columns if present
        if "year" in achats.columns:
            achats = achats.drop("year", "month")
        
        metrics.rows_read = achats.count()
        
        # Add month column
        achats = achats.withColumn("mois", F.date_format(F.col("date_achat"), "yyyy-MM"))
        
        # Aggregations mensuelles
        ca_mensuel = achats.groupBy("mois").agg(
            F.sum("montant_achat").alias("chiffre_affaires"),
            F.count("id_achat").alias("nb_achats"),
            F.avg("montant_achat").alias("panier_moyen")
        ).orderBy("mois")
        
        # Validations
        total_count = ca_mensuel.count()
        assert total_count > 0, "GOLD ca_mensuel: DataFrame vide"
        
        negative_ca = ca_mensuel.filter(F.col("chiffre_affaires") < 0).count()
        assert negative_ca == 0, "GOLD ca_mensuel: CA négatif"
        
        zero_achats = ca_mensuel.filter(F.col("nb_achats") <= 0).count()
        assert zero_achats == 0, "GOLD ca_mensuel: nb_achats invalide"
        
        logger.info(f"Gold ca_mensuel: {total_count} mois")
        
        write_parquet_to_minio_spark(ca_mensuel, BUCKET_GOLD_SPARK, "gold_ca_mensuel.parquet")
        metrics.rows_written = ca_mensuel.count()
        
        log_dataframe_stats(ca_mensuel, "Gold CA mensuel", logger)
        
    except Exception as e:
        logger.error(f"Error building CA mensuel: {e}", exc_info=True)
        metrics.errors.append({"type": "processing_error", "message": str(e)})
        raise
    
    finally:
        metrics.end_time = datetime.now()
        metrics.finalize()
        
        report_path = Path(f"./data/reports/gold_ca_mensuel_{datetime.now().strftime('%Y%m%d_%H%M%S')}.json")
        metrics.save_report(report_path)
        
        spark.stop()
    
    return metrics.to_dict()


@task(name="build_gold_top_produits_spark")
def build_gold_top_produits_spark(top_n: int = 10) -> dict:
    """Build top products ranking using PySpark."""
    
    metrics = PipelineMetrics(
        layer="gold",
        dataset="top_produits",
        start_time=datetime.now()
    )
    
    spark = get_spark_session(app_name="Gold Aggregation - Top Produits")
    
    try:
        achats = read_parquet_from_minio_spark(spark, BUCKET_SILVER_SPARK, "achats.parquet")
        
        # Remove partition columns
        if "year" in achats.columns:
            achats = achats.drop("year", "month")
        
        metrics.rows_read = achats.count()
        
        # Normalize product names
        achats = achats.withColumn("produit", F.initcap(F.trim(F.col("produit"))))
        
        # Aggregations par produit
        top_produits = achats.groupBy("produit").agg(
            F.count("id_achat").alias("nb_ventes"),
            F.sum("montant_achat").alias("montant_total"),
            F.avg("montant_achat").alias("montant_moyen")
        ).orderBy(F.desc("montant_total"), F.desc("nb_ventes")).limit(top_n)
        
        # Validations
        total_count = top_produits.count()
        assert total_count > 0, "GOLD top_produits: DataFrame vide"
        
        zero_ventes = top_produits.filter(F.col("nb_ventes") <= 0).count()
        assert zero_ventes == 0, "GOLD top_produits: nb_ventes invalide"
        
        negative_montant = top_produits.filter(F.col("montant_total") <= 0).count()
        assert negative_montant == 0, "GOLD top_produits: montant_total invalide"
        
        logger.info(f"Gold top_produits: {total_count} produits")
        
        write_parquet_to_minio_spark(top_produits, BUCKET_GOLD_SPARK, "gold_top_produits.parquet")
        metrics.rows_written = top_produits.count()
        
        log_dataframe_stats(top_produits, "Gold top produits", logger)
        
    except Exception as e:
        logger.error(f"Error building top produits: {e}", exc_info=True)
        metrics.errors.append({"type": "processing_error", "message": str(e)})
        raise
    
    finally:
        metrics.end_time = datetime.now()
        metrics.finalize()
        
        report_path = Path(f"./data/reports/gold_top_produits_{datetime.now().strftime('%Y%m%d_%H%M%S')}.json")
        metrics.save_report(report_path)
        
        spark.stop()
    
    return metrics.to_dict()


@task(name="gold_quality_checks_spark")
def gold_quality_checks_spark() -> dict:
    """Perform comprehensive quality checks on Gold layer using PySpark."""
    
    spark = get_spark_session(app_name="Gold Quality Checks")
    
    try:
        kpis = read_parquet_from_minio_spark(spark, BUCKET_GOLD_SPARK, "gold_clients_kpis.parquet")
        ca = read_parquet_from_minio_spark(spark, BUCKET_GOLD_SPARK, "gold_ca_mensuel.parquet")
        top = read_parquet_from_minio_spark(spark, BUCKET_GOLD_SPARK, "gold_top_produits.parquet")
        
        logger.info("\n--- CONTROLES QUALITE GOLD (SPARK) ---")
        
        # Clients KPIs
        unique_clients = kpis.select("id_client").distinct().count()
        total_clients = kpis.count()
        assert unique_clients == total_clients, "QA GOLD: id_client non unique"
        
        total_achats_kpis = kpis.agg(F.sum("nb_achats")).collect()[0][0]
        logger.info(f"✓ Clients KPIs: {total_clients} clients, {total_achats_kpis} achats totaux")
        
        # CA mensuel
        ca_count = ca.count()
        total_ca = ca.agg(F.sum("chiffre_affaires")).collect()[0][0]
        total_achats_ca = ca.agg(F.sum("nb_achats")).collect()[0][0]
        
        assert ca_count > 0, "QA GOLD: gold_ca_mensuel vide"
        logger.info(f"✓ CA mensuel: {ca_count} mois, CA total = {total_ca:.2f}€")
        
        # Top produits
        top_count = top.count()
        assert top_count > 0, "QA GOLD: gold_top_produits vide"
        logger.info(f"✓ Top produits: {top_count} produits")
        
        # Cohérence inter-tables
        assert int(total_achats_kpis) == int(total_achats_ca), \
            f"QA GOLD: incohérence nb_achats ({total_achats_kpis} vs {total_achats_ca})"
        logger.info(f"✓ Cohérence: {total_achats_kpis} achats vérifiés")
        
        logger.info("\n✓ QA GOLD OK - Toutes les validations passées (PySpark)")
        
        return {
            "total_clients": total_clients,
            "total_achats": int(total_achats_kpis),
            "total_ca": float(total_ca),
            "nb_mois": ca_count,
            "nb_top_produits": top_count,
            "coherence": "OK"
        }
    
    finally:
        spark.stop()


@flow(name="Gold Aggregation Flow (PySpark)")
def gold_aggregation_flow_spark(top_n_produits: int = 10) -> dict:
    """Main Gold aggregation flow using PySpark."""
    
    clients_kpis = build_gold_clients_kpis_spark()
    ca_mensuel = build_gold_ca_mensuel_spark()
    top_produits = build_gold_top_produits_spark(top_n=top_n_produits)
    
    quality_results = gold_quality_checks_spark()
    
    return {
        "gold_clients_kpis": clients_kpis,
        "gold_ca_mensuel": ca_mensuel,
        "gold_top_produits": top_produits,
        "quality": quality_results
    }


if __name__ == "__main__":
    result = gold_aggregation_flow_spark(top_n_produits=10)
    print("Gold aggregation complete (PySpark):")
    print(f"  Clients KPIs: {result['gold_clients_kpis']['rows_written']} rows in {result['gold_clients_kpis']['processing_time_sec']:.2f}s")
    print(f"  CA Mensuel: {result['gold_ca_mensuel']['rows_written']} rows in {result['gold_ca_mensuel']['processing_time_sec']:.2f}s")
    print(f"  Top Produits: {result['gold_top_produits']['rows_written']} rows in {result['gold_top_produits']['processing_time_sec']:.2f}s")
    print(f"  Quality: {result['quality']['coherence']}")
