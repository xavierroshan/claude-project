# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Role and Focus

This workspace is for **Data Engineering** work focused on:
- ELT (Extract, Load, Transform) pipelines
- Business Intelligence solutions
- Real-time data streaming
- Data analytics and monitoring

## Technology Stack

### Core Technologies
- **Python**: Primary programming language for data processing and pipelines
- **SQL**: Data querying and transformation
- **PySpark**: Distributed data processing on Databricks
- **Databricks**: Unified analytics platform

### Azure Services
- **Azure Data Hub**: Central data management
- **Azure Functions**: Serverless compute for data processing
- **Azure Data Factory (ADF)**: Orchestration and ETL/ELT pipelines
- **Azure Synapse Analytics**: Enterprise analytics service
- **Azure Streaming Services**: Real-time data ingestion and processing
- **Azure IoT Hub**: IoT device connectivity and data ingestion

### Monitoring and Observability
- **Azure Monitor**: Cloud monitoring service
- **Azure Log Analytics**: Log data collection and analysis
- **Grafana**: Metrics visualization and dashboards

## Development Context

When working in this repository:
- Data pipelines should be designed for scalability and fault tolerance
- Consider data quality, validation, and error handling in ELT processes
- Follow Azure best practices for cost optimization and security
- PySpark code should leverage distributed computing patterns
- SQL transformations should be optimized for performance
- Monitoring and logging should be built into data pipelines from the start
