"""
Delta Lake Schema Definitions for Insurance Fraud Pipeline
"""

from pyspark.sql.types import (
    StructType, StructField, StringType, DecimalType,
    TimestampType, IntegerType, BooleanType, DoubleType, DateType
)

# Bronze Layer: Raw ingestion schema
BRONZE_SCHEMA = StructType([
    StructField("claim_id", StringType(), False),
    StructField("policy_id", StringType(), False),
    StructField("claimant_id", StringType(), False),
    StructField("claim_date", DateType(), False),
    StructField("claim_amount", DecimalType(18, 2), False),
    StructField("claim_type", StringType(), True),
    StructField("claim_status", StringType(), True),
    StructField("policy_start_date", DateType(), True),
    StructField("policy_premium", DecimalType(10, 2), True),
    StructField("claimant_age", IntegerType(), True),
    StructField("claimant_location", StringType(), True),
    StructField("incident_date", DateType(), True),
    StructField("incident_location", StringType(), True),
    StructField("incident_type", StringType(), True),
    StructField("witness_present", BooleanType(), True),
    StructField("police_report_filed", BooleanType(), True),
    StructField("prior_claims_count", IntegerType(), True),
    StructField("source_system", StringType(), True),
    StructField("ingestion_timestamp", TimestampType(), False),
    StructField("record_hash", StringType(), True)
])

# Silver Layer: Cleansed and enriched schema
SILVER_SCHEMA = StructType([
    StructField("claim_id", StringType(), False),
    StructField("policy_id", StringType(), False),
    StructField("claimant_id", StringType(), False),
    StructField("claim_date", DateType(), False),
    StructField("claim_amount", DecimalType(18, 2), False),
    StructField("claim_type", StringType(), True),
    StructField("claim_status", StringType(), True),
    StructField("policy_start_date", DateType(), True),
    StructField("policy_age_days", IntegerType(), True),
    StructField("policy_premium", DecimalType(10, 2), True),
    StructField("claim_to_premium_ratio", DoubleType(), True),
    StructField("claimant_age", IntegerType(), True),
    StructField("claimant_location", StringType(), True),
    StructField("incident_date", DateType(), True),
    StructField("days_to_report", IntegerType(), True),
    StructField("incident_location", StringType(), True),
    StructField("incident_type", StringType(), True),
    StructField("location_mismatch", BooleanType(), True),
    StructField("witness_present", BooleanType(), True),
    StructField("police_report_filed", BooleanType(), True),
    StructField("prior_claims_count", IntegerType(), True),
    StructField("is_data_quality_passed", BooleanType(), False),
    StructField("quality_check_errors", StringType(), True),
    StructField("source_system", StringType(), True),
    StructField("created_timestamp", TimestampType(), False),
    StructField("updated_timestamp", TimestampType(), False)
])

# Gold Layer: Fraud scoring schema
GOLD_SCHEMA = StructType([
    StructField("claim_id", StringType(), False),
    StructField("policy_id", StringType(), False),
    StructField("claimant_id", StringType(), False),
    StructField("claim_date", DateType(), False),
    StructField("claim_amount", DecimalType(18, 2), False),
    StructField("fraud_score", DoubleType(), False),
    StructField("fraud_risk_level", StringType(), False),
    StructField("fraud_indicators", StringType(), True),
    StructField("velocity_claims_90d", IntegerType(), True),
    StructField("velocity_amount_90d", DecimalType(18, 2), True),
    StructField("amount_anomaly_score", DoubleType(), True),
    StructField("temporal_anomaly_score", DoubleType(), True),
    StructField("behavioral_anomaly_score", DoubleType(), True),
    StructField("recommend_investigation", BooleanType(), False),
    StructField("model_version", StringType(), True),
    StructField("scored_timestamp", TimestampType(), False)
])
