"""
Fraud Detection Feature Engineering
"""

from pyspark.sql import DataFrame, Window
from pyspark.sql.functions import (
    col, datediff, current_timestamp, when, lit, count, sum as sql_sum,
    avg, stddev, abs as sql_abs, concat_ws, collect_list, array_distinct,
    months_between, round as sql_round, coalesce
)
from pyspark.sql.types import DoubleType
import config


def enrich_policy_features(df: DataFrame) -> DataFrame:
    """Calculate policy-related features"""
    return df.withColumn(
        "policy_age_days",
        datediff(col("claim_date"), col("policy_start_date"))
    ).withColumn(
        "claim_to_premium_ratio",
        when(col("policy_premium") > 0,
             (col("claim_amount") / col("policy_premium")).cast(DoubleType()))
        .otherwise(lit(None))
    )


def enrich_temporal_features(df: DataFrame) -> DataFrame:
    """Calculate time-based features"""
    return df.withColumn(
        "days_to_report",
        datediff(col("claim_date"), col("incident_date"))
    )


def enrich_location_features(df: DataFrame) -> DataFrame:
    """Calculate location-based features"""
    return df.withColumn(
        "location_mismatch",
        (col("claimant_location") != col("incident_location")) &
        col("claimant_location").isNotNull() &
        col("incident_location").isNotNull()
    )


def calculate_velocity_features(df: DataFrame) -> DataFrame:
    """
    Calculate velocity features (claims frequency and amounts over time windows)
    Uses window functions to compute aggregations per claimant
    """
    # Define window: claims by same claimant in last 90 days
    velocity_window = (
        Window
        .partitionBy("claimant_id")
        .orderBy(col("claim_date").cast("long"))
        .rangeBetween(-(config.VELOCITY_CHECK_DAYS * 86400), 0)
    )

    return df.withColumn(
        "velocity_claims_90d",
        count("*").over(velocity_window)
    ).withColumn(
        "velocity_amount_90d",
        sql_sum("claim_amount").over(velocity_window)
    )


def calculate_anomaly_scores(df: DataFrame) -> DataFrame:
    """
    Calculate anomaly scores based on statistical deviations
    """

    # Calculate global statistics for claim amounts
    stats_df = df.agg(
        avg("claim_amount").alias("avg_claim_amount"),
        stddev("claim_amount").alias("stddev_claim_amount")
    ).collect()[0]

    avg_amount = stats_df["avg_claim_amount"] or 0
    stddev_amount = stats_df["stddev_claim_amount"] or 1

    # Amount anomaly: normalized z-score
    df = df.withColumn(
        "amount_anomaly_score",
        sql_abs((col("claim_amount") - lit(avg_amount)) / lit(stddev_amount)) / 3.0
    )

    # Temporal anomaly: fast reporting or delayed reporting
    df = df.withColumn(
        "temporal_anomaly_score",
        when(col("days_to_report") < 0, lit(1.0))  # Impossible: incident after claim
        .when(col("days_to_report") == 0, lit(0.8))  # Same day reporting
        .when(col("days_to_report") > 365, lit(0.7))  # Very delayed reporting
        .when(col("days_to_report") > 180, lit(0.4))
        .otherwise(lit(0.0))
    )

    # Behavioral anomaly: policy age, documentation, witness
    df = df.withColumn(
        "behavioral_anomaly_score",
        (
            # New policy (< 30 days)
            when(col("policy_age_days") < 30, lit(0.3)).otherwise(lit(0.0)) +
            # High claim to premium ratio
            when(col("claim_to_premium_ratio") > 10, lit(0.3)).otherwise(lit(0.0)) +
            # No police report for high value claim
            when((col("claim_amount") > config.SUSPICIOUS_CLAIM_AMOUNT) &
                 (col("police_report_filed") == False), lit(0.2)).otherwise(lit(0.0)) +
            # No witness present
            when(col("witness_present") == False, lit(0.1)).otherwise(lit(0.0)) +
            # Location mismatch
            when(col("location_mismatch") == True, lit(0.1)).otherwise(lit(0.0))
        )
    )

    return df


def calculate_fraud_score(df: DataFrame) -> DataFrame:
    """
    Calculate composite fraud score using weighted combination of anomaly scores
    Score range: 0.0 to 1.0
    """

    # Weights for different components
    AMOUNT_WEIGHT = 0.30
    TEMPORAL_WEIGHT = 0.20
    BEHAVIORAL_WEIGHT = 0.30
    VELOCITY_WEIGHT = 0.20

    # Normalize velocity score
    df = df.withColumn(
        "velocity_score",
        when(col("velocity_claims_90d") >= 5, lit(1.0))
        .when(col("velocity_claims_90d") >= 3, lit(0.7))
        .when(col("velocity_claims_90d") >= 2, lit(0.4))
        .otherwise(lit(0.0))
    )

    # Composite fraud score
    df = df.withColumn(
        "fraud_score",
        sql_round(
            least_one(
                (col("amount_anomaly_score") * AMOUNT_WEIGHT) +
                (col("temporal_anomaly_score") * TEMPORAL_WEIGHT) +
                (col("behavioral_anomaly_score") * BEHAVIORAL_WEIGHT) +
                (col("velocity_score") * VELOCITY_WEIGHT)
            ),
            4
        )
    )

    # Risk level categorization
    df = df.withColumn(
        "fraud_risk_level",
        when(col("fraud_score") >= config.HIGH_RISK_THRESHOLD, lit("HIGH"))
        .when(col("fraud_score") >= config.MEDIUM_RISK_THRESHOLD, lit("MEDIUM"))
        .otherwise(lit("LOW"))
    )

    # Investigation recommendation
    df = df.withColumn(
        "recommend_investigation",
        (col("fraud_score") >= config.MEDIUM_RISK_THRESHOLD) |
        (col("velocity_claims_90d") >= 3) |
        ((col("claim_amount") > config.SUSPICIOUS_CLAIM_AMOUNT) &
         (col("police_report_filed") == False))
    )

    return df


def create_fraud_indicators(df: DataFrame) -> DataFrame:
    """Build human-readable fraud indicator list"""

    indicators = []

    indicators.append(
        when(col("policy_age_days") < 30, lit("New policy"))
    )
    indicators.append(
        when(col("claim_to_premium_ratio") > 10, lit("High claim-to-premium ratio"))
    )
    indicators.append(
        when(col("velocity_claims_90d") >= 3, lit("Multiple recent claims"))
    )
    indicators.append(
        when(col("days_to_report") < 0, lit("Invalid reporting timeline"))
    )
    indicators.append(
        when(col("location_mismatch") == True, lit("Location mismatch"))
    )
    indicators.append(
        when((col("claim_amount") > config.SUSPICIOUS_CLAIM_AMOUNT) &
             (col("police_report_filed") == False),
             lit("High amount without police report"))
    )
    indicators.append(
        when(col("witness_present") == False, lit("No witnesses"))
    )
    indicators.append(
        when(col("amount_anomaly_score") > 0.8, lit("Unusual claim amount"))
    )

    return df.withColumn(
        "fraud_indicators",
        concat_ws("; ", *[ind for ind in indicators if ind is not None])
    )


def least_one(col_expr):
    """Ensure value doesn't exceed 1.0"""
    return when(col_expr > 1.0, lit(1.0)).otherwise(col_expr)


def engineer_fraud_features(df: DataFrame) -> DataFrame:
    """
    Main function to apply all fraud feature engineering

    Returns DataFrame with fraud detection features and scores
    """
    return (df
        .transform(enrich_policy_features)
        .transform(enrich_temporal_features)
        .transform(enrich_location_features)
        .transform(calculate_velocity_features)
        .transform(calculate_anomaly_scores)
        .transform(calculate_fraud_score)
        .transform(create_fraud_indicators)
    )
