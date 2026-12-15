# DataForge – DVD Rental Modern Data Platform

[![Python](https://img.shields.io/badge/Python-3.13%2B-blue?logo=python)](https://www.python.org/)
[![AWS](https://img.shields.io/badge/AWS-Cloud%20Platform-orange?logo=amazonaws)](https://aws.amazon.com/)
[![Snowflake](https://img.shields.io/badge/Snowflake-Data%20Warehouse-29B5E8?logo=snowflake)](https://www.snowflake.com/)
[![Architecture](https://img.shields.io/badge/Architecture-Medallion-green)](https://www.databricks.com/glossary/medallion-architecture)
[![Status](https://img.shields.io/badge/Project-Active-success)]()

An end-to-end cloud-based data engineering platform built using Python, AWS, and Snowflake. DataForge processes the PostgreSQL DVD Rental sample dataset through a Medallion Architecture, implementing automated ingestion, data quality validation, quarantine management, and incremental warehouse loading.

---

## Project Overview

DataForge is designed to demonstrate a modern, scalable, and serverless data engineering pipeline on AWS.

The platform ingests DVD Rental source data containing 15 relational tables, processes the data through Bronze and Silver layers, separates invalid records into a Quarantine layer, and loads curated data into Snowflake for analytical processing.

The Gold layer transforms Silver data into dimensional models using incremental processing and idempotent MERGE operations.

### Key Objectives

- Build an automated, batch-oriented data ingestion framework.
- Implement Medallion Architecture (Bronze, Silver, Gold).
- Develop serverless orchestration using AWS Lambda and Step Functions.
- Implement data quality checks, duplicate detection, and quarantine handling.
- Integrate AWS S3 with Snowflake for analytical data processing.
- Implement incremental loading and idempotent processing.
- Maintain batch metadata, audit records, and processing watermarks.
- Deploy and manage cloud resources using AWS services.

---

## Architecture

```text
                 SOURCE DATA
              DVD Rental CSV Files
                       |
                       v
              AWS S3 - LANDING
                       |
                       v
               AWS Step Functions
                       |
                       v
              AWS Lambda Functions
              (Batch Initialization)
                       |
                       v
              INGESTION PROCESS
                       |
                       v
                AWS S3 - BRONZE
              Raw CSV / Batch Data
                       |
                       v
              SILVER TRANSFORMATION
                Python / Pandas
                    PyArrow
                       |
               +-------+-------+
               |               |
               v               v
          S3 - SILVER      S3 - QUARANTINE
          Parquet Data      Rejected Records
               |
               v
          SNOWFLAKE SILVER
         Stages / File Formats
          Stored Procedures
               |
               v
          GOLD TRANSFORMATION
             Python / SQL
          Incremental MERGE
               |
               v
           SNOWFLAKE GOLD
        Dimension & Fact Tables
```

**Supporting services:**

- Amazon DynamoDB – Idempotency controls and processing watermarks.
- Amazon CloudWatch – Logs and monitoring.
- AWS IAM – Access management and execution permissions.
- AWS Secrets Manager / environment configuration – Secure configuration management.

---

## Technology Stack

| Category | Technologies |
|---|---|
| Programming | Python, SQL |
| Data Processing | Pandas, PyArrow |
| Cloud Platform | Amazon Web Services |
| Storage | Amazon S3 |
| Serverless | AWS Lambda |
| Orchestration | AWS Step Functions |
| Metadata | Amazon DynamoDB |
| Data Warehouse | Snowflake |
| Data Format | CSV, Parquet |
| Monitoring | Amazon CloudWatch |
| Version Control | Git, GitHub |

---

## Data Architecture

### 1. Bronze Layer – Raw Data Ingestion

The Bronze layer stores source data in its original CSV format.

**Responsibilities:**
- Discover source CSV files.
- Initialize unique ingestion batches.
- Upload and organize source files in Amazon S3.
- Maintain batch-level metadata.
- Preserve historical ingestion data.
- Support repeatable batch processing.

**S3 directory structure:**

```text
bronze/
├── actor/
│   └── ingestion_date=YYYY-MM-DD/
│       └── batch_id=<BATCH_ID>/
│           └── actor.csv
├── customer/
├── film/
├── inventory/
├── rental/
└── ...
```

Each ingestion execution maintains its own batch identifier and ingestion date.

### 2. Silver Layer – Data Cleansing and Validation

The Silver layer transforms raw CSV records into standardized Parquet datasets.

**Processing operations:**
- Standardize whitespace and null values.
- Validate mandatory business keys.
- Identify duplicate business keys within a batch.
- Separate valid and invalid records.
- Add ingestion metadata.
- Write valid records in Parquet format.

**Data quality rules:**

1. Missing business keys are rejected.
2. Duplicate business keys within a batch are quarantined.
3. The first occurrence of a duplicate key is retained.
4. Common null representations are standardized.

**Output:**
- Silver: Validated and standardized Parquet records.
- Quarantine: Rejected records with rejection reasons and source row numbers.

### 3. Gold Layer – Analytical Data Modeling

The Gold layer converts curated Silver datasets into analytical dimensional models.

**Responsibilities:**
- Build dimension and fact tables.
- Apply business transformations.
- Implement incremental data processing.
- Use Snowflake MERGE operations for insert and update processing.
- Maintain per-target processing watermarks.
- Support idempotent execution and controlled reruns.

The current implementation includes three dimensions and two fact tables.

---

## Dataset

The project uses the PostgreSQL DVD Rental sample dataset.

**Source tables (15):**

| # | Table | # | Table |
|---|---|---|---|
| 1 | actor | 9 | customer |
| 2 | address | 10 | film |
| 3 | category | 11 | inventory |
| 4 | city | 12 | rental |
| 5 | country | 13 | film_actor |
| 6 | language | 14 | film_category |
| 7 | store | 15 | payment |
| 8 | staff | | |

The pipeline supports both individual source tables and batch-based processing.

---

## AWS Workflow Orchestration

AWS Step Functions coordinates the pipeline execution.

The current serverless workflow includes:

1. **InitializeBatch** – Initializes batch execution context.
2. **TriggerIngestion** – Starts source ingestion.
3. **SilverTransformation** – Validates and transforms Bronze data.
4. **LoadSnowflakeSilver** – Loads curated Silver data into Snowflake.

The Gold transformation is implemented separately and uses incremental loading controls.

---

## Data Quality and Reconciliation

DataForge incorporates data quality checks at the Silver layer.

Key validation principles:

- Source records = Silver records + Quarantine records.
- Duplicate business keys are identified.
- Missing mandatory keys are rejected.
- Rejected records retain their source row number and rejection reason.
- Batch identifiers and ingestion dates provide traceability.

Snowflake audit records and DynamoDB watermarks support downstream reconciliation.

---

## Project Structure

```text
dataforge-dvd-rental-platform/
│
├── aws/
│   ├── lambda_handlers/
│   │   ├── initialize_batch.py
│   │   └── trigger_ingestion.py
│   │
│   └── orchestration/
│       ├── step_function_iam.json
│       └── step_function_definition.json
│
├── lambda/
│   ├── silver_transformation/
│   │   ├── lambda_function.py
│   │   ├── requirements.txt
│   │   └── README.md
│   │
│   ├── load_snowflake_silver/
│   │   ├── lambda_function.py
│   │   └── requirements.txt
│   │
│   └── gold_transformation/
│       ├── gold_transformation.py
│       └── requirements.txt
│
├── src/
│   ├── config/
│   │   └── settings.py
│   │
│   ├── ingestion/
│   │   ├── batch_manager.py
│   │   ├── file_discovery.py
│   │   ├── ingestion_service.py
│   │   ├── local_source.py
│   │   ├── s3_source.py
│   │   ├── source_factory.py
│   │   └── source_file.py
│   │
│   ├── utils/
│   │   ├── s3_client.py
│   │   ├── snowflake_client.py
│   │   └── setup_logger.py
│   │
│   └── warehouse/
│       └── snowflake_loader.py
│
├── scripts/
│   ├── snowflake/
│   └── upload_to_landing.py
│
├── tests/
│   └── unit/
│
├── .env.example
├── .gitignore
├── requirements.txt
├── requirements-dev.txt
├── requirements-lambda.txt
└── README.md
```

*The structure above represents the main application modules; individual files and deployment configurations may evolve.*

---

## Local Development Setup

### Prerequisites

- Python 3.13
- Git
- AWS CLI v2
- AWS account with appropriate IAM permissions
- Snowflake account
- Amazon S3 buckets
- Required AWS Lambda execution roles

### 1. Clone the Repository

```bash
git clone https://github.com/<YOUR_GITHUB_USERNAME>/dataforge-dvd-rental-platform.git

cd dataforge-dvd-rental-platform
```

### 2. Create a Virtual Environment

Linux / WSL:

```bash
python3 -m venv .venv

source .venv/bin/activate
```

Windows PowerShell:

```powershell
python -m venv .venv

.venv\Scripts\Activate.ps1
```

### 3. Install Dependencies

```bash
pip install --upgrade pip

pip install -r requirements.txt
```

For development and testing:

```bash
pip install -r requirements-dev.txt
```

### 4. Configure Environment Variables

Create your local environment file:

```bash
cp .env.example .env
```

Configure the required settings.

Example:

```env
ENVIRONMENT=dev

AWS_REGION=ap-south-1
INGESTION_SOURCE=S3

S3_LANDING_BUCKET=<landing-bucket>
S3_LANDING_PREFIX=<landing-prefix>
S3_BRONZE_BUCKET=<bronze-bucket>

POSTGRES_HOST=<postgres-host>
POSTGRES_PORT=5432
POSTGRES_DATABASE=<database-name>
POSTGRES_USER=<username>
POSTGRES_PASSWORD=<password>

SNOWFLAKE_ACCOUNT=<account>
SNOWFLAKE_USER=<username>
SNOWFLAKE_PASSWORD=<password>
SNOWFLAKE_WAREHOUSE=<warehouse>
SNOWFLAKE_DATABASE=<database>
SNOWFLAKE_SCHEMA=<schema>
```

Configure only the variables required by the relevant execution mode. Check `.env.example` and the application settings for the exact configuration expected by each component.

**Important:** Never commit `.env`, AWS credentials, Snowflake passwords, private keys, or other secrets to GitHub.

### 5. Configure AWS CLI

Configure your AWS profile:

```bash
aws configure --profile dvd-rental
```

Verify the active identity:

```bash
aws sts get-caller-identity --profile dvd-rental
```

### 6. Execute the Pipeline Locally

Use the project's configured entry point:

```bash
python main.py
```

For local ingestion, configure:

```env
INGESTION_SOURCE=LOCAL
```

For S3 ingestion, configure:

```env
INGESTION_SOURCE=S3
```

---

## Monitoring and Audit

The platform uses multiple layers of operational tracking.

| Service | Responsibility |
|---|---|
| CloudWatch | Lambda logs and execution monitoring |
| Step Functions | Workflow execution tracking |
| DynamoDB | Idempotency and Gold watermarks |
| Snowflake | Silver load audit and Gold processing results |
| Amazon S3 | Historical batch storage and processing outputs |

Batch-level metadata helps track source files, ingestion dates, processing status, and execution outcomes.

---

## Deployment Strategy

The AWS deployment uses a serverless architecture.

Core components:

1. Create and configure S3 buckets.
2. Configure IAM roles and execution policies.
3. Deploy Lambda functions.
4. Configure Step Functions state machine.
5. Configure DynamoDB metadata and watermark tables.
6. Configure Snowflake connectivity and required database objects.
7. Configure environment variables and secrets.
8. Execute an end-to-end batch.
9. Validate Silver, Quarantine, Snowflake audit, and Gold outputs.

The project also explores infrastructure automation using Terraform. The current deployment workflow should be treated as console-based unless the corresponding infrastructure-as-code configurations are included in the repository.

---

## Future Enhancements

- Introduce AWS Glue and PySpark for larger-scale transformations.
- Implement comprehensive referential integrity validation.
- Improve automated data quality reporting.
- Add centralized pipeline monitoring and alerting.
- Expand automated integration and end-to-end tests.
- Implement CI/CD using GitHub Actions.
- Manage infrastructure consistently using Terraform.
- Add automated documentation for pipeline execution and recovery.

---

## Learning Outcomes

This project demonstrates practical experience with:

- Modern Data Engineering Architecture.
- AWS Serverless Data Pipelines.
- Python-based ETL Development.
- Data Quality and Validation.
- Medallion Architecture.
- Snowflake Data Warehousing.
- Incremental Data Processing.
- Idempotent Data Loading.
- Workflow Orchestration.
- Cloud Monitoring and Troubleshooting.

---

## Author

**Sai Teja Kolagani**

Cloud & Data Engineering | AWS | Python | SQL | Snowflake

- GitHub: https://github.com/saiteja-kolagani
- LinkedIn: https://www.linkedin.com/in/sai-teja-kolagani/

---

## License

This project is intended for educational and portfolio purposes. Add an appropriate open-source license before permitting reuse or redistribution.

