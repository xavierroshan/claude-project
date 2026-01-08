"""
Sample Data Generator for Testing Insurance Fraud Pipeline
Generates synthetic insurance claims data with fraud patterns
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import expr, rand, when, lit, col
from datetime import datetime, timedelta
import random


def generate_sample_claims(spark: SparkSession, num_records: int = 1000, output_path: str = "./sample_data"):
    """
    Generate synthetic insurance claims data for testing

    Args:
        spark: SparkSession
        num_records: Number of claims to generate
        output_path: Path to save sample data
    """

    # Generate base dataset
    df = spark.range(0, num_records)

    # Generate realistic claim data
    df = (df
        .withColumn("claim_id", expr(f"concat('CLM-', lpad(id, 8, '0'))"))
        .withColumn("policy_id", expr(f"concat('POL-', lpad(cast(rand() * 5000 as int), 6, '0'))"))
        .withColumn("claimant_id", expr(f"concat('CST-', lpad(cast(rand() * 2000 as int), 6, '0'))"))

        # Dates
        .withColumn("claim_date", expr("date_sub(current_date(), cast(rand() * 180 as int))"))
        .withColumn("incident_date", expr("date_sub(claim_date, cast(rand() * 30 as int))"))
        .withColumn("policy_start_date", expr("date_sub(claim_date, cast(rand() * 730 as int))"))

        # Amounts - mix of normal and suspicious
        .withColumn("base_amount", expr("1000 + (rand() * 20000)"))
        .withColumn("claim_amount",
            when(rand() < 0.1, col("base_amount") * 5)  # 10% high-value suspicious claims
            .otherwise(col("base_amount"))
        )
        .withColumn("policy_premium", col("claim_amount") / expr("5 + (rand() * 15)"))

        # Claim details
        .withColumn("claim_type",
            expr("array('Auto', 'Property', 'Health', 'Life')[cast(rand() * 4 as int)]"))
        .withColumn("claim_status",
            expr("array('Submitted', 'Under Review', 'Approved', 'Rejected')[cast(rand() * 4 as int)]"))
        .withColumn("incident_type",
            expr("array('Collision', 'Theft', 'Fire', 'Water Damage', 'Medical')[cast(rand() * 5 as int)]"))

        # Claimant info
        .withColumn("claimant_age", expr("18 + cast(rand() * 70 as int)"))
        .withColumn("claimant_location",
            expr("array('New York', 'Los Angeles', 'Chicago', 'Houston', 'Phoenix')[cast(rand() * 5 as int)]"))
        .withColumn("incident_location",
            # 20% chance of location mismatch (fraud indicator)
            when(rand() < 0.2,
                expr("array('Miami', 'Seattle', 'Boston', 'Denver')[cast(rand() * 4 as int)]"))
            .otherwise(col("claimant_location"))
        )

        # Fraud indicators
        .withColumn("witness_present",
            when(rand() < 0.7, lit(True)).otherwise(lit(False)))
        .withColumn("police_report_filed",
            when(col("claim_amount") > 30000,
                when(rand() < 0.5, lit(True)).otherwise(lit(False)))  # 50% missing for high claims
            .otherwise(when(rand() < 0.8, lit(True)).otherwise(lit(False))))

        # Prior claims - some claimants are repeat filers
        .withColumn("prior_claims_count",
            when(rand() < 0.15, expr("3 + cast(rand() * 5 as int)"))  # 15% frequent claimants
            .otherwise(expr("cast(rand() * 2 as int)")))

        .withColumn("source_system", lit("sample_generator"))
        .withColumn("ingestion_timestamp", expr("current_timestamp()"))
        .withColumn("record_hash", expr("md5(concat_ws('||', claim_id, policy_id, claim_date))"))
    )

    # Select final columns
    df = df.select(
        "claim_id", "policy_id", "claimant_id", "claim_date", "claim_amount",
        "claim_type", "claim_status", "policy_start_date", "policy_premium",
        "claimant_age", "claimant_location", "incident_date", "incident_location",
        "incident_type", "witness_present", "police_report_filed", "prior_claims_count",
        "source_system", "ingestion_timestamp", "record_hash"
    )

    # Write to parquet
    df.write.mode("overwrite").parquet(output_path)
    print(f"Generated {num_records} sample claims at {output_path}")

    return df


if __name__ == "__main__":
    spark = SparkSession.builder.appName("SampleDataGenerator").getOrCreate()

    # Generate initial batch
    generate_sample_claims(spark, num_records=1000, output_path="./sample_data/batch_1")

    # Generate incremental batch (simulating new claims)
    generate_sample_claims(spark, num_records=200, output_path="./sample_data/batch_2")

    spark.stop()
