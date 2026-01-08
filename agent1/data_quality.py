"""
Data Quality Validation for Insurance Claims
"""

from pyspark.sql import DataFrame
from pyspark.sql.functions import (
    col, when, array, concat_ws, lit, size, filter as sql_filter,
    isnan, isnull, datediff, current_date
)
from typing import List, Tuple
import config


def validate_required_fields(df: DataFrame) -> DataFrame:
    """Check for null values in required fields"""
    validation_errors = []

    for field in config.REQUIRED_FIELDS:
        error_condition = col(field).isNull()
        validation_errors.append(
            when(error_condition, lit(f"Missing {field}"))
        )

    return df.withColumn(
        "required_field_errors",
        sql_filter(array(*validation_errors), lambda x: x.isNotNull())
    )


def validate_business_rules(df: DataFrame) -> DataFrame:
    """Apply business rule validations"""
    return df.withColumn(
        "business_rule_errors",
        sql_filter(
            array(
                when(col("claim_amount") <= 0, lit("Invalid claim amount (<=0)")),
                when(col("claim_amount") > config.MAX_CLAIM_AMOUNT,
                     lit(f"Claim amount exceeds max ({config.MAX_CLAIM_AMOUNT})")),
                when(col("claim_date") > current_date(),
                     lit("Claim date in future")),
                when(col("incident_date") > col("claim_date"),
                     lit("Incident date after claim date")),
                when(col("policy_start_date") > col("claim_date"),
                     lit("Policy started after claim")),
                when(col("claimant_age") < 18,
                     lit("Claimant age below minimum")),
                when(col("claimant_age") > 120,
                     lit("Claimant age invalid"))
            ),
            lambda x: x.isNotNull()
        )
    )


def validate_data_types(df: DataFrame) -> DataFrame:
    """Check for data type anomalies"""
    return df.withColumn(
        "datatype_errors",
        sql_filter(
            array(
                when(isnan(col("claim_amount")), lit("claim_amount is NaN")),
                when(isnan(col("policy_premium")), lit("policy_premium is NaN"))
            ),
            lambda x: x.isNotNull()
        )
    )


def apply_quality_checks(df: DataFrame) -> DataFrame:
    """
    Apply all data quality checks and create summary flags

    Returns DataFrame with additional columns:
    - required_field_errors: array of required field violations
    - business_rule_errors: array of business rule violations
    - datatype_errors: array of datatype issues
    - is_data_quality_passed: boolean flag
    - quality_check_errors: concatenated error messages
    """

    # Apply all validations
    df_validated = (df
        .transform(validate_required_fields)
        .transform(validate_business_rules)
        .transform(validate_data_types)
    )

    # Create summary columns
    df_validated = df_validated.withColumn(
        "all_errors",
        concat_ws(", ",
            concat_ws("; ", col("required_field_errors")),
            concat_ws("; ", col("business_rule_errors")),
            concat_ws("; ", col("datatype_errors"))
        )
    )

    df_validated = df_validated.withColumn(
        "is_data_quality_passed",
        (size(col("required_field_errors")) == 0) &
        (size(col("business_rule_errors")) == 0) &
        (size(col("datatype_errors")) == 0)
    )

    df_validated = df_validated.withColumn(
        "quality_check_errors",
        when(col("is_data_quality_passed"), lit(None))
        .otherwise(col("all_errors"))
    )

    # Drop intermediate columns
    return df_validated.drop(
        "required_field_errors",
        "business_rule_errors",
        "datatype_errors",
        "all_errors"
    )


def get_quality_metrics(df: DataFrame) -> dict:
    """Calculate data quality metrics"""
    total_records = df.count()
    passed_records = df.filter(col("is_data_quality_passed") == True).count()
    failed_records = total_records - passed_records

    return {
        "total_records": total_records,
        "passed_records": passed_records,
        "failed_records": failed_records,
        "pass_rate": passed_records / total_records if total_records > 0 else 0.0
    }
