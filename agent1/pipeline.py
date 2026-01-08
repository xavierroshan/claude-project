"""
Incremental Delta Lake Pipeline for Insurance Fraud Detection

This pipeline implements a medallion architecture:
- Bronze: Raw ingestion from source systems
- Silver: Cleansed and enriched data with quality checks
- Gold: Fraud scores and analytics-ready data
"""

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.functions import (
    col, current_timestamp, md5, concat_ws, lit, to_date, input_file_name
)
from delta.tables import DeltaTable
from datetime import datetime
import logging

import config
import schemas
from data_quality import apply_quality_checks, get_quality_metrics
from fraud_features import engineer_fraud_features


# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


class InsuranceFraudPipeline:
    """Incremental Delta Lake pipeline for insurance fraud detection"""

    def __init__(self, spark: SparkSession, storage_account: str):
        self.spark = spark
        self.storage_account = storage_account
        self.bronze_path = config.BRONZE_PATH.format(storage_account=storage_account)
        self.silver_path = config.SILVER_PATH.format(storage_account=storage_account)
        self.gold_path = config.GOLD_PATH.format(storage_account=storage_account)
        self.checkpoint_path = config.CHECKPOINT_PATH.format(storage_account=storage_account)

        # Enable Delta Lake optimizations
        self._configure_delta_optimizations()

    def _configure_delta_optimizations(self):
        """Configure Delta Lake optimization settings"""
        self.spark.conf.set("spark.databricks.delta.optimizeWrite.enabled", "true")
        self.spark.conf.set("spark.databricks.delta.autoCompact.enabled", "true")
        self.spark.conf.set("spark.sql.adaptive.enabled", "true")
        self.spark.conf.set("spark.sql.adaptive.coalescePartitions.enabled", "true")
        logger.info("Delta Lake optimizations configured")

    def ingest_to_bronze(self, source_path: str, source_format: str = "parquet") -> None:
        """
        Ingest raw data to Bronze layer with deduplication

        Args:
            source_path: Path to source data (supports wildcards)
            source_format: Source file format (parquet, csv, json)
        """
        logger.info(f"Starting Bronze ingestion from {source_path}")

        # Read source data
        df_source = (
            self.spark.read
            .format(source_format)
            .schema(schemas.BRONZE_SCHEMA)
            .load(source_path)
        )

        # Add metadata columns
        df_source = (df_source
            .withColumn("ingestion_timestamp", current_timestamp())
            .withColumn("source_system", lit(source_format))
            .withColumn(
                "record_hash",
                md5(concat_ws("||",
                    col("claim_id"),
                    col("policy_id"),
                    col("claim_date"),
                    col("claim_amount")
                ))
            )
        )

        # Check if Bronze table exists
        if DeltaTable.isDeltaTable(self.spark, self.bronze_path):
            logger.info("Bronze table exists - performing incremental merge")
            self._merge_to_bronze(df_source)
        else:
            logger.info("Bronze table does not exist - creating initial table")
            self._create_bronze_table(df_source)

        logger.info(f"Bronze ingestion completed. Records processed: {df_source.count()}")

    def _create_bronze_table(self, df: DataFrame) -> None:
        """Create initial Bronze Delta table"""
        (df.write
            .format("delta")
            .mode("overwrite")
            .partitionBy("claim_date")
            .option("overwriteSchema", "true")
            .save(self.bronze_path)
        )
        logger.info(f"Bronze table created at {self.bronze_path}")

    def _merge_to_bronze(self, df_source: DataFrame) -> None:
        """
        Merge new data into Bronze layer using Delta merge (upsert)
        Deduplicates based on record_hash
        """
        delta_table = DeltaTable.forPath(self.spark, self.bronze_path)

        merge_stats = (
            delta_table.alias("target")
            .merge(
                df_source.alias("source"),
                "target.claim_id = source.claim_id AND target.record_hash = source.record_hash"
            )
            .whenNotMatchedInsertAll()
            .execute()
        )

        logger.info(f"Bronze merge completed: {merge_stats}")

    def process_to_silver(self, incremental: bool = True) -> None:
        """
        Process Bronze to Silver with data quality checks and enrichment

        Args:
            incremental: If True, only process new records since last run
        """
        logger.info("Starting Silver processing")

        # Read from Bronze
        df_bronze = self.spark.read.format("delta").load(self.bronze_path)

        if incremental and DeltaTable.isDeltaTable(self.spark, self.silver_path):
            # Get max timestamp from Silver to process only new records
            max_timestamp = (
                self.spark.read.format("delta")
                .load(self.silver_path)
                .agg({"created_timestamp": "max"})
                .collect()[0][0]
            )

            if max_timestamp:
                logger.info(f"Processing incremental data since {max_timestamp}")
                df_bronze = df_bronze.filter(col("ingestion_timestamp") > max_timestamp)

        if df_bronze.isEmpty():
            logger.info("No new records to process in Silver")
            return

        # Apply data quality checks
        logger.info("Applying data quality validations")
        df_quality = apply_quality_checks(df_bronze)

        # Log quality metrics
        metrics = get_quality_metrics(df_quality)
        logger.info(f"Quality metrics: {metrics}")

        # Add Silver metadata
        df_silver = (df_quality
            .withColumn("created_timestamp", current_timestamp())
            .withColumn("updated_timestamp", current_timestamp())
        )

        # Write to Silver
        if DeltaTable.isDeltaTable(self.spark, self.silver_path):
            self._merge_to_silver(df_silver)
        else:
            self._create_silver_table(df_silver)

        logger.info(f"Silver processing completed. Records processed: {df_silver.count()}")

    def _create_silver_table(self, df: DataFrame) -> None:
        """Create initial Silver Delta table"""
        (df.write
            .format("delta")
            .mode("overwrite")
            .partitionBy("claim_date")
            .option("overwriteSchema", "true")
            .save(self.silver_path)
        )
        logger.info(f"Silver table created at {self.silver_path}")

    def _merge_to_silver(self, df_source: DataFrame) -> None:
        """Merge data into Silver layer with upsert logic"""
        delta_table = DeltaTable.forPath(self.spark, self.silver_path)

        (delta_table.alias("target")
            .merge(
                df_source.alias("source"),
                "target.claim_id = source.claim_id"
            )
            .whenMatchedUpdate(set={
                "claim_status": "source.claim_status",
                "updated_timestamp": "source.updated_timestamp",
                "is_data_quality_passed": "source.is_data_quality_passed",
                "quality_check_errors": "source.quality_check_errors"
            })
            .whenNotMatchedInsertAll()
            .execute()
        )

    def process_to_gold(self, incremental: bool = True) -> None:
        """
        Process Silver to Gold with fraud detection features

        Args:
            incremental: If True, only process new/updated records
        """
        logger.info("Starting Gold processing with fraud detection")

        # Read from Silver - only quality-passed records
        df_silver = (
            self.spark.read.format("delta")
            .load(self.silver_path)
            .filter(col("is_data_quality_passed") == True)
        )

        if incremental and DeltaTable.isDeltaTable(self.spark, self.gold_path):
            # Get max timestamp from Gold
            max_timestamp = (
                self.spark.read.format("delta")
                .load(self.gold_path)
                .agg({"scored_timestamp": "max"})
                .collect()[0][0]
            )

            if max_timestamp:
                logger.info(f"Processing incremental data since {max_timestamp}")
                df_silver = df_silver.filter(col("updated_timestamp") > max_timestamp)

        if df_silver.isEmpty():
            logger.info("No new records to process in Gold")
            return

        # Apply fraud feature engineering
        logger.info("Calculating fraud detection features")
        df_fraud = engineer_fraud_features(df_silver)

        # Select Gold schema columns and add metadata
        df_gold = (df_fraud
            .select(
                "claim_id",
                "policy_id",
                "claimant_id",
                "claim_date",
                "claim_amount",
                "fraud_score",
                "fraud_risk_level",
                "fraud_indicators",
                "velocity_claims_90d",
                "velocity_amount_90d",
                "amount_anomaly_score",
                "temporal_anomaly_score",
                "behavioral_anomaly_score",
                "recommend_investigation"
            )
            .withColumn("model_version", lit("v1.0"))
            .withColumn("scored_timestamp", current_timestamp())
        )

        # Log fraud statistics
        fraud_stats = df_gold.groupBy("fraud_risk_level").count().collect()
        logger.info(f"Fraud risk distribution: {fraud_stats}")

        # Write to Gold
        if DeltaTable.isDeltaTable(self.spark, self.gold_path):
            self._merge_to_gold(df_gold)
        else:
            self._create_gold_table(df_gold)

        logger.info(f"Gold processing completed. Records processed: {df_gold.count()}")

    def _create_gold_table(self, df: DataFrame) -> None:
        """Create initial Gold Delta table"""
        (df.write
            .format("delta")
            .mode("overwrite")
            .partitionBy("claim_date")
            .option("overwriteSchema", "true")
            .save(self.gold_path)
        )
        logger.info(f"Gold table created at {self.gold_path}")

    def _merge_to_gold(self, df_source: DataFrame) -> None:
        """Merge data into Gold layer - always update with latest scores"""
        delta_table = DeltaTable.forPath(self.spark, self.gold_path)

        (delta_table.alias("target")
            .merge(
                df_source.alias("source"),
                "target.claim_id = source.claim_id"
            )
            .whenMatchedUpdateAll()
            .whenNotMatchedInsertAll()
            .execute()
        )

    def optimize_tables(self) -> None:
        """
        Optimize Delta tables with Z-ORDER and VACUUM
        Run this periodically (e.g., daily) for performance
        """
        logger.info("Starting table optimization")

        for path, table_name in [
            (self.bronze_path, "Bronze"),
            (self.silver_path, "Silver"),
            (self.gold_path, "Gold")
        ]:
            if DeltaTable.isDeltaTable(self.spark, path):
                logger.info(f"Optimizing {table_name} table")

                delta_table = DeltaTable.forPath(self.spark, path)

                # Optimize with Z-ORDER
                delta_table.optimize().executeZOrderBy(config.Z_ORDER_COLUMNS)

                # Vacuum old versions
                delta_table.vacuum(config.VACUUM_RETENTION_HOURS)

                logger.info(f"{table_name} optimization completed")

    def run_incremental_pipeline(self, source_path: str, source_format: str = "parquet") -> None:
        """
        Execute full incremental pipeline: Bronze -> Silver -> Gold

        Args:
            source_path: Path to new source data
            source_format: Source file format
        """
        logger.info("=" * 80)
        logger.info("Starting INCREMENTAL Insurance Fraud Detection Pipeline")
        logger.info("=" * 80)

        try:
            # Bronze ingestion
            self.ingest_to_bronze(source_path, source_format)

            # Silver processing
            self.process_to_silver(incremental=True)

            # Gold processing
            self.process_to_gold(incremental=True)

            logger.info("=" * 80)
            logger.info("Pipeline completed successfully")
            logger.info("=" * 80)

        except Exception as e:
            logger.error(f"Pipeline failed with error: {str(e)}")
            raise


def create_spark_session(app_name: str = "InsuranceFraudPipeline") -> SparkSession:
    """Create Spark session with Delta Lake configuration"""
    return (SparkSession.builder
        .appName(app_name)
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.databricks.delta.schema.autoMerge.enabled", "true")
        .getOrCreate()
    )


if __name__ == "__main__":
    # Example usage
    spark = create_spark_session()
    storage_account = "your_storage_account_name"

    pipeline = InsuranceFraudPipeline(spark, storage_account)

    # Run incremental pipeline
    pipeline.run_incremental_pipeline(
        source_path="abfss://landing@{storage}/insurance_claims/*.parquet",
        source_format="parquet"
    )

    # Optional: Optimize tables (run periodically)
    # pipeline.optimize_tables()
