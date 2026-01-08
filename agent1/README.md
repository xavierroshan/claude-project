# Insurance Fraud Detection - Incremental Delta Lake Pipeline

Production-ready PySpark pipeline for detecting insurance fraud using Delta Lake on Azure Synapse.

## Architecture

### Medallion Architecture (Bronze → Silver → Gold)

```
┌─────────────┐     ┌──────────────┐     ┌─────────────┐
│   Bronze    │ --> │    Silver    │ --> │    Gold     │
│  Raw Data   │     │  Enriched +  │     │   Fraud     │
│             │     │  Validated   │     │   Scores    │
└─────────────┘     └──────────────┘     └─────────────┘
```

**Bronze Layer**: Raw claim ingestion with CDC-based deduplication
**Silver Layer**: Data quality validation + business rule enrichment
**Gold Layer**: Fraud detection features and risk scoring

## Features

### Incremental Processing
- **Delta Lake MERGE** for upsert operations
- **Change Data Capture** with hash-based deduplication
- **Watermark-based** incremental loads (timestamp tracking)
- Idempotent pipeline execution

### Fraud Detection
- **Velocity checks**: Multiple claims in 90-day windows
- **Amount anomaly detection**: Statistical z-score analysis
- **Temporal patterns**: Reporting delays and timeline inconsistencies
- **Behavioral signals**: Policy age, documentation gaps, location mismatches
- **Composite scoring**: Weighted fraud score (0.0 - 1.0)

### Data Quality
- Required field validation
- Business rule enforcement
- Data type anomaly detection
- Quality metrics tracking

### Optimization
- Auto-optimize and auto-compaction
- Z-ORDER indexing on claim_date, policy_id, fraud_score
- Vacuum for version cleanup
- Adaptive query execution

## Project Structure

```
.
├── pipeline.py                 # Main pipeline orchestration
├── config.py                   # Configuration and parameters
├── schemas.py                  # Delta table schemas
├── data_quality.py             # Validation logic
├── fraud_features.py           # Feature engineering
├── sample_data_generator.py    # Test data generator
├── requirements.txt            # Python dependencies
└── README.md                   # This file
```

## Quick Start

### 1. Install Dependencies

```bash
pip install -r requirements.txt
```

### 2. Local Testing (Without Azure)

Generate sample data and run locally:

```bash
# Generate test data
python sample_data_generator.py

# Run pipeline locally
python run_local.py
```

### 3. Azure Synapse Deployment

#### Prerequisites
- Azure Storage Account (ADLS Gen2)
- Azure Synapse Workspace
- Service Principal with Storage Blob Data Contributor role

#### Configure Azure Authentication

```python
# In Synapse notebook or Spark job
spark.conf.set(
    "fs.azure.account.auth.type.<storage_account>.dfs.core.windows.net",
    "OAuth"
)
spark.conf.set(
    "fs.azure.account.oauth.provider.type.<storage_account>.dfs.core.windows.net",
    "org.apache.hadoop.fs.azurebfs.oauth2.ClientCredsTokenProvider"
)
spark.conf.set(
    "fs.azure.account.oauth2.client.id.<storage_account>.dfs.core.windows.net",
    "<client_id>"
)
spark.conf.set(
    "fs.azure.account.oauth2.client.secret.<storage_account>.dfs.core.windows.net",
    "<client_secret>"
)
spark.conf.set(
    "fs.azure.account.oauth2.client.endpoint.<storage_account>.dfs.core.windows.net",
    "https://login.microsoftonline.com/<tenant_id>/oauth2/token"
)
```

#### Run Pipeline in Synapse

```python
from pipeline import InsuranceFraudPipeline, create_spark_session

spark = create_spark_session()
storage_account = "your_storage_account"

pipeline = InsuranceFraudPipeline(spark, storage_account)

# Initial full load
pipeline.run_incremental_pipeline(
    source_path="abfss://landing@your_storage_account.dfs.core.windows.net/claims/*.parquet",
    source_format="parquet"
)

# Daily incremental runs
pipeline.run_incremental_pipeline(
    source_path="abfss://landing@your_storage_account.dfs.core.windows.net/claims_daily/*.parquet",
    source_format="parquet"
)

# Weekly optimization
pipeline.optimize_tables()
```

## Pipeline Configuration

Edit `config.py` to customize:

```python
# Fraud thresholds
HIGH_RISK_THRESHOLD = 0.75
MEDIUM_RISK_THRESHOLD = 0.50
SUSPICIOUS_CLAIM_AMOUNT = 50000

# Delta optimization
OPTIMIZE_THRESHOLD_DAYS = 1
VACUUM_RETENTION_HOURS = 168
Z_ORDER_COLUMNS = ["claim_date", "policy_id", "fraud_score"]
```

## Fraud Scoring Model

### Composite Score Components

| Component | Weight | Description |
|-----------|--------|-------------|
| Amount Anomaly | 30% | Deviation from average claim amounts |
| Temporal Anomaly | 20% | Reporting delays, impossible timelines |
| Behavioral Anomaly | 30% | Policy age, documentation, witnesses |
| Velocity Score | 20% | Claim frequency in 90-day window |

### Risk Levels

- **HIGH** (≥ 0.75): Immediate investigation required
- **MEDIUM** (≥ 0.50): Review recommended
- **LOW** (< 0.50): Standard processing

### Fraud Indicators

- New policy (< 30 days old)
- High claim-to-premium ratio (> 10x)
- Multiple recent claims (≥ 3 in 90 days)
- Invalid reporting timeline
- Location mismatch
- High amount without police report
- No witnesses
- Unusual claim amount (z-score > 0.8)

## Data Quality Checks

### Required Fields
- claim_id, policy_id, claim_date, claim_amount, claimant_id

### Business Rules
- Claim amount: $0 < amount ≤ $1,000,000
- Claim date ≤ current date
- Incident date ≤ claim date
- Policy start date ≤ claim date
- Claimant age: 18-120 years

### Output
Records failing quality checks are flagged but retained in Silver layer with `is_data_quality_passed = False` for audit purposes.

## Monitoring and Observability

### Logging
All pipeline operations logged with timestamps and metrics:
- Records processed per layer
- Quality pass rates
- Fraud risk distribution
- Merge statistics

### Metrics to Track
```python
from data_quality import get_quality_metrics

metrics = get_quality_metrics(df)
# {
#   "total_records": 1000,
#   "passed_records": 950,
#   "failed_records": 50,
#   "pass_rate": 0.95
# }
```

## Performance Optimization

### Delta Lake Features
- **Auto-optimize**: Automatic file compaction
- **Z-ORDER**: Multi-column indexing for query performance
- **Adaptive Query Execution**: Dynamic partition coalescing
- **Optimized Writes**: Reduced small files

### Partitioning Strategy
All tables partitioned by `claim_date` for:
- Efficient incremental processing
- Faster queries with date filters
- Better vacuum performance

### Recommended Schedule
- **Incremental pipeline**: Hourly or daily
- **Optimize tables**: Daily (off-peak)
- **Vacuum**: Weekly

## Synapse Integration

### Create Synapse Pipeline

1. Create Synapse notebook with pipeline code
2. Create Synapse Pipeline with Notebook activity
3. Add parameters: `source_path`, `storage_account`
4. Configure triggers (schedule or event-based)

### Sample Synapse Notebook Cell

```python
%run /path/to/pipeline

storage_account = dbutils.widgets.get("storage_account")
source_path = dbutils.widgets.get("source_path")

pipeline = InsuranceFraudPipeline(spark, storage_account)
pipeline.run_incremental_pipeline(source_path)
```

## Querying Results

### Gold Layer Analysis

```sql
-- High risk claims requiring investigation
SELECT
    claim_id,
    policy_id,
    claim_amount,
    fraud_score,
    fraud_indicators,
    recommend_investigation
FROM delta.`<gold_path>`
WHERE fraud_risk_level = 'HIGH'
ORDER BY fraud_score DESC;

-- Fraud statistics by date
SELECT
    claim_date,
    fraud_risk_level,
    COUNT(*) as claim_count,
    SUM(claim_amount) as total_amount,
    AVG(fraud_score) as avg_score
FROM delta.`<gold_path>`
GROUP BY claim_date, fraud_risk_level
ORDER BY claim_date DESC;
```

## Troubleshooting

### Common Issues

**Issue**: Out of memory errors
**Solution**: Increase driver/executor memory, enable adaptive execution

**Issue**: Small files problem
**Solution**: Enable auto-compaction, run optimize more frequently

**Issue**: Slow incremental reads
**Solution**: Ensure Z-ORDER on timestamp columns, partition by date

**Issue**: Schema evolution errors
**Solution**: Enable `spark.databricks.delta.schema.autoMerge.enabled`

## Testing

Run unit tests with sample data:

```bash
# Generate sample data
python sample_data_generator.py

# Run local pipeline
python run_local.py

# Verify results
ls ./delta_tables/*/
```

## Security Best Practices

1. Use Azure Key Vault for secrets
2. Enable row-level security on Gold tables
3. Implement column masking for PII
4. Enable Delta Lake audit logging
5. Use managed identity instead of service principal keys

## License

Internal use only - Roshan's Data Engineering Portfolio

## Author

Roshan Xavier - Senior Data Engineer
Specialization: Spark, Delta Lake, Azure Synapse, Fraud Detection
