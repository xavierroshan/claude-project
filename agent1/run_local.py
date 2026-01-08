"""
Local Test Runner for Insurance Fraud Pipeline
Runs the pipeline locally using local filesystem instead of Azure Storage
"""

from pyspark.sql import SparkSession
from pipeline import InsuranceFraudPipeline
import config
import logging
import os
import shutil

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


def create_local_spark():
    """Create Spark session for local testing"""
    return (SparkSession.builder
        .appName("InsuranceFraudPipeline-Local")
        .master("local[*]")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.databricks.delta.schema.autoMerge.enabled", "true")
        .config("spark.sql.shuffle.partitions", "4")  # Reduced for local
        .getOrCreate()
    )


class LocalInsuranceFraudPipeline(InsuranceFraudPipeline):
    """Override for local filesystem paths"""

    def __init__(self, spark: SparkSession, base_path: str = "./delta_tables"):
        self.spark = spark
        self.base_path = base_path
        self.bronze_path = f"{base_path}/bronze"
        self.silver_path = f"{base_path}/silver"
        self.gold_path = f"{base_path}/gold"
        self.checkpoint_path = f"{base_path}/checkpoints"

        # Create directories
        os.makedirs(base_path, exist_ok=True)

        # Enable Delta Lake optimizations
        self._configure_delta_optimizations()


def cleanup_local_tables(base_path: str = "./delta_tables"):
    """Remove local Delta tables for fresh start"""
    if os.path.exists(base_path):
        logger.info(f"Cleaning up existing tables at {base_path}")
        shutil.rmtree(base_path)


def run_local_test():
    """Run complete local test of the pipeline"""

    logger.info("=" * 80)
    logger.info("Starting LOCAL Insurance Fraud Detection Pipeline Test")
    logger.info("=" * 80)

    # Create Spark session
    spark = create_local_spark()

    # Optional: Clean up previous runs
    # cleanup_local_tables()

    # Initialize pipeline
    pipeline = LocalInsuranceFraudPipeline(spark, base_path="./delta_tables")

    try:
        # Run batch 1 (initial load)
        logger.info("\n--- Processing Batch 1 (Initial Load) ---")
        pipeline.run_incremental_pipeline(
            source_path="./sample_data/batch_1",
            source_format="parquet"
        )

        # Display sample results from Gold
        logger.info("\n--- Sample Gold Results (Batch 1) ---")
        gold_df = spark.read.format("delta").load(pipeline.gold_path)
        gold_df.select(
            "claim_id", "claim_amount", "fraud_score", "fraud_risk_level",
            "fraud_indicators", "recommend_investigation"
        ).show(20, truncate=False)

        # Show fraud distribution
        logger.info("\n--- Fraud Risk Distribution (Batch 1) ---")
        gold_df.groupBy("fraud_risk_level").count().show()

        # Run batch 2 (incremental load)
        logger.info("\n--- Processing Batch 2 (Incremental Load) ---")
        pipeline.run_incremental_pipeline(
            source_path="./sample_data/batch_2",
            source_format="parquet"
        )

        # Display updated results
        logger.info("\n--- Sample Gold Results (After Batch 2) ---")
        gold_df_updated = spark.read.format("delta").load(pipeline.gold_path)
        logger.info(f"Total claims in Gold: {gold_df_updated.count()}")

        gold_df_updated.groupBy("fraud_risk_level").count().show()

        # Show high-risk claims
        logger.info("\n--- HIGH RISK Claims Requiring Investigation ---")
        high_risk = gold_df_updated.filter("fraud_risk_level = 'HIGH'")
        high_risk.select(
            "claim_id", "claim_amount", "fraud_score",
            "fraud_indicators", "velocity_claims_90d"
        ).show(10, truncate=False)

        # Data quality metrics
        logger.info("\n--- Data Quality Summary ---")
        silver_df = spark.read.format("delta").load(pipeline.silver_path)
        silver_df.groupBy("is_data_quality_passed").count().show()

        # Optimize tables
        logger.info("\n--- Optimizing Delta Tables ---")
        pipeline.optimize_tables()

        logger.info("\n" + "=" * 80)
        logger.info("LOCAL TEST COMPLETED SUCCESSFULLY")
        logger.info("=" * 80)
        logger.info(f"\nDelta tables created at: ./delta_tables/")
        logger.info("  - Bronze: ./delta_tables/bronze")
        logger.info("  - Silver: ./delta_tables/silver")
        logger.info("  - Gold:   ./delta_tables/gold")

    except Exception as e:
        logger.error(f"Test failed: {str(e)}", exc_info=True)
        raise
    finally:
        spark.stop()


def query_results():
    """Utility to query the local Delta tables"""
    spark = create_local_spark()

    print("\n--- Querying Gold Table ---")
    gold_df = spark.read.format("delta").load("./delta_tables/gold")

    print(f"\nTotal claims: {gold_df.count()}")

    print("\nFraud Risk Distribution:")
    gold_df.groupBy("fraud_risk_level").count().orderBy("fraud_risk_level").show()

    print("\nTop 10 Highest Risk Claims:")
    gold_df.orderBy("fraud_score", ascending=False).select(
        "claim_id", "claim_amount", "fraud_score", "fraud_risk_level",
        "fraud_indicators", "recommend_investigation"
    ).show(10, truncate=False)

    print("\nInvestigation Recommendations:")
    gold_df.groupBy("recommend_investigation").count().show()

    spark.stop()


if __name__ == "__main__":
    import sys

    if len(sys.argv) > 1 and sys.argv[1] == "query":
        query_results()
    else:
        # First, generate sample data if it doesn't exist
        if not os.path.exists("./sample_data/batch_1"):
            logger.info("Generating sample data...")
            from sample_data_generator import generate_sample_claims
            spark_gen = create_local_spark()
            generate_sample_claims(spark_gen, 1000, "./sample_data/batch_1")
            generate_sample_claims(spark_gen, 200, "./sample_data/batch_2")
            spark_gen.stop()

        # Run the test
        run_local_test()
