"""
Configuration for Insurance Fraud Detection Pipeline
"""

# Delta Lake Paths
BRONZE_PATH = "abfss://bronze@{storage_account}.dfs.core.windows.net/insurance_claims"
SILVER_PATH = "abfss://silver@{storage_account}.dfs.core.windows.net/insurance_claims"
GOLD_PATH = "abfss://gold@{storage_account}.dfs.core.windows.net/fraud_scores"
CHECKPOINT_PATH = "abfss://checkpoints@{storage_account}.dfs.core.windows.net/insurance_fraud"

# Table Names
BRONZE_TABLE = "bronze_claims"
SILVER_TABLE = "silver_claims_enriched"
GOLD_TABLE = "gold_fraud_scores"

# Delta Lake Optimization
OPTIMIZE_THRESHOLD_DAYS = 1
VACUUM_RETENTION_HOURS = 168  # 7 days
Z_ORDER_COLUMNS = ["claim_date", "policy_id", "fraud_score"]

# Fraud Detection Thresholds
HIGH_RISK_THRESHOLD = 0.75
MEDIUM_RISK_THRESHOLD = 0.50
VELOCITY_CHECK_DAYS = 90
SUSPICIOUS_CLAIM_AMOUNT = 50000

# Data Quality Rules
MAX_CLAIM_AMOUNT = 1000000
MIN_POLICY_AGE_DAYS = 0
REQUIRED_FIELDS = [
    "claim_id",
    "policy_id",
    "claim_date",
    "claim_amount",
    "claimant_id"
]
