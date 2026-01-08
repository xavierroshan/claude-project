"""
Azure Synapse Deployment Script
Deploy and run the insurance fraud detection pipeline in Azure Synapse
"""

from pyspark.sql import SparkSession
from pipeline import InsuranceFraudPipeline
import logging

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


def setup_azure_auth(spark: SparkSession, storage_account: str, tenant_id: str,
                     client_id: str, client_secret: str):
    """
    Configure Azure Storage authentication using Service Principal

    Args:
        spark: SparkSession
        storage_account: Azure Storage account name
        tenant_id: Azure AD tenant ID
        client_id: Service Principal client ID
        client_secret: Service Principal client secret
    """
    spark.conf.set(
        f"fs.azure.account.auth.type.{storage_account}.dfs.core.windows.net",
        "OAuth"
    )
    spark.conf.set(
        f"fs.azure.account.oauth.provider.type.{storage_account}.dfs.core.windows.net",
        "org.apache.hadoop.fs.azurebfs.oauth2.ClientCredsTokenProvider"
    )
    spark.conf.set(
        f"fs.azure.account.oauth2.client.id.{storage_account}.dfs.core.windows.net",
        client_id
    )
    spark.conf.set(
        f"fs.azure.account.oauth2.client.secret.{storage_account}.dfs.core.windows.net",
        client_secret
    )
    spark.conf.set(
        f"fs.azure.account.oauth2.client.endpoint.{storage_account}.dfs.core.windows.net",
        f"https://login.microsoftonline.com/{tenant_id}/oauth2/token"
    )
    logger.info(f"Azure authentication configured for {storage_account}")


def run_synapse_pipeline(storage_account: str, source_path: str,
                         tenant_id: str = None, client_id: str = None,
                         client_secret: str = None, use_managed_identity: bool = True):
    """
    Run the pipeline in Azure Synapse

    Args:
        storage_account: Azure Storage account name
        source_path: ABFSS path to source data
        tenant_id: Azure AD tenant ID (if using Service Principal)
        client_id: Service Principal client ID (if using Service Principal)
        client_secret: Service Principal secret (if using Service Principal)
        use_managed_identity: Use managed identity instead of Service Principal
    """

    logger.info("Starting Synapse Pipeline Execution")

    # Get Spark session (already available in Synapse)
    spark = SparkSession.builder.getOrCreate()

    # Configure authentication
    if not use_managed_identity:
        if not all([tenant_id, client_id, client_secret]):
            raise ValueError("Must provide tenant_id, client_id, and client_secret for Service Principal auth")
        setup_azure_auth(spark, storage_account, tenant_id, client_id, client_secret)
    else:
        # Managed Identity is configured at workspace level
        logger.info("Using Synapse Managed Identity for authentication")

    # Initialize pipeline
    pipeline = InsuranceFraudPipeline(spark, storage_account)

    # Run pipeline
    logger.info(f"Processing data from: {source_path}")
    pipeline.run_incremental_pipeline(source_path, source_format="parquet")

    logger.info("Synapse pipeline execution completed")


def schedule_optimization(storage_account: str):
    """
    Run table optimization - schedule this separately (e.g., daily)

    Args:
        storage_account: Azure Storage account name
    """
    spark = SparkSession.builder.getOrCreate()
    pipeline = InsuranceFraudPipeline(spark, storage_account)

    logger.info("Starting scheduled table optimization")
    pipeline.optimize_tables()
    logger.info("Table optimization completed")


# Example usage in Synapse Notebook
if __name__ == "__main__":
    # Configuration - use Synapse parameters or Key Vault
    STORAGE_ACCOUNT = "your_storage_account_name"
    SOURCE_PATH = "abfss://landing@{}.dfs.core.windows.net/insurance_claims/*.parquet".format(STORAGE_ACCOUNT)

    # Option 1: Using Managed Identity (Recommended)
    run_synapse_pipeline(
        storage_account=STORAGE_ACCOUNT,
        source_path=SOURCE_PATH,
        use_managed_identity=True
    )

    # Option 2: Using Service Principal (if managed identity not available)
    # run_synapse_pipeline(
    #     storage_account=STORAGE_ACCOUNT,
    #     source_path=SOURCE_PATH,
    #     tenant_id="your-tenant-id",
    #     client_id="your-client-id",
    #     client_secret="your-client-secret",
    #     use_managed_identity=False
    # )
