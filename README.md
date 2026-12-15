# DataForge -- DVD Rental Data Platform

[![Python](https://img.shields.io/badge/Python-3.x-blue?logo=python)](https://www.python.org/)
[![AWS](https://img.shields.io/badge/AWS-Serverless-orange?logo=amazonaws)](https://aws.amazon.com/)
[![Snowflake](https://img.shields.io/badge/Snowflake-Data%20Warehouse-29B5E8?logo=snowflake)](https://www.snowflake.com/)
[![Architecture](https://img.shields.io/badge/Architecture-Medallion-green)]()

An end-to-end, batch-oriented data engineering platform built with
Amazon S3, AWS Lambda, AWS Step Functions, DynamoDB, Python, Pandas,
PyArrow, and Snowflake. DataForge ingests the PostgreSQL DVD Rental
sample dataset from S3 Landing, preserves raw data in Bronze, validates
and separates accepted and rejected records into Silver and Quarantine,
loads curated data into Snowflake Silver, and builds analytical
dimensions and facts in Snowflake Gold.

> **Implementation scope:** The final implemented pipeline documented
> here uses Amazon S3, AWS Lambda, AWS Step Functions, DynamoDB, and
> Snowflake. PostgreSQL/RDS and AWS Glue are not part of this final
> flow. The described deployment was performed through the AWS
> Management Console, not Terraform.

------------------------------------------------------------------------

## Table of Contents

-   [Project Overview](#project-overview)
-   [Architecture](#architecture)
-   [Technology Stack](#technology-stack)
-   [End-to-End Workflow](#end-to-end-workflow)
-   [Data Layers](#data-layers)
-   [Dataset](#dataset)
-   [AWS Components](#aws-components)
-   [Snowflake Data Model](#snowflake-data-model)
-   [Operational Controls](#operational-controls)
-   [Validation and Observed Results](#validation-and-observed-results)
-   [Monitoring and Troubleshooting](#monitoring-and-troubleshooting)
-   [Deployment Overview](#deployment-overview)
-   [Repository Documentation](#repository-documentation)
-   [Security Notes](#security-notes)

## Project Overview

The goal of DataForge is to turn a collection of operational DVD Rental
CSV files into trusted, queryable analytical datasets.

The platform provides:

-   Controlled intake of source CSV files through an S3 Landing bucket
    and ready marker.
-   Batch identification and duplicate-upload protection.
-   Durable, partitioned raw storage in S3 Bronze.
-   Data standardization, business-key validation, and duplicate
    detection.
-   Separate Parquet outputs for accepted and rejected records.
-   Stored-procedure-based loading of Silver data into Snowflake.
-   Incremental Gold processing with Snowflake `MERGE` operations.
-   Operational state tracking through DynamoDB.
-   Workflow visibility through Step Functions execution history and
    CloudWatch Logs.

## Architecture

``` text
                 DVD RENTAL SOURCE CSV FILES
                              |
                              v
                    AMAZON S3 - LANDING
                    (CSV files + ready marker)
                              |
                              v
                    AWS STEP FUNCTIONS
                 DataForge-DVD-Rental-
                    Ingestion-Workflow
                              |
                              v
                       AWS LAMBDA
                 Initialize Batch / Ingestion
                              |
                 +------------+-------------+
                 |                          |
                 v                          v
          AMAZON DYNAMODB              AMAZON S3
        Upload idempotency state       BRONZE (raw CSV)
                                            |
                                            v
                                      AWS LAMBDA
                                  Silver Transformation
                                   Python / Pandas /
                                       PyArrow
                                            |
                               +------------+------------+
                               |                         |
                               v                         v
                         AMAZON S3                 AMAZON S3
                          SILVER                  QUARANTINE
                       Valid Parquet            Rejected Parquet
                               |
                               v
                         SNOWFLAKE
                       SILVER SCHEMA
                 Stages / File Format / Procedures
                               |
                               v
                          AWS LAMBDA
                     Gold Transformation
                               |
                    +----------+-----------+
                    |                      |
                    v                      v
              AMAZON DYNAMODB          SNOWFLAKE
             Gold watermarks          GOLD SCHEMA
                                     3 Dimensions
                                      2 Facts
```

**One-line data flow**

`S3 Landing → Step Functions → Lambda ingestion → S3 Bronze → Lambda transformation → S3 Silver / Quarantine → Snowflake Silver → Lambda incremental Gold transformation → Snowflake Gold`

CloudWatch Logs support Lambda monitoring and troubleshooting across the
workflow.

## Technology Stack

  -----------------------------------------------------------------------
  Area                    Technology              Purpose
  ----------------------- ----------------------- -----------------------
  Programming             Python                  Ingestion,
                                                  orchestration handlers,
                                                  and transformation
                                                  logic

  Data processing         Pandas, PyArrow         Data standardization,
                                                  validation, and Parquet
                                                  output

  Object storage          Amazon S3               Landing, Bronze,
                                                  Silver, and Quarantine
                                                  storage

  Serverless compute      AWS Lambda              Batch initialization,
                                                  ingestion,
                                                  transformation, and
                                                  warehouse loading

  Orchestration           AWS Step Functions      Coordinates pipeline
                                                  states and failure
                                                  paths

  Operational state       Amazon DynamoDB         Upload idempotency and
                                                  Gold watermarks

  Data warehouse          Snowflake               Silver storage, audit,
                                                  and Gold analytical
                                                  models

  Monitoring              Amazon CloudWatch       Lambda execution logs

  Region                  AWS ap-south-1          Mumbai region
  -----------------------------------------------------------------------

## End-to-End Workflow

The Step Functions state machine
`DataForge-DVD-Rental-Ingestion-Workflow` coordinates the following
activities:

1.  **InitializeBatch** -- Invokes `DataForge-Initialize-Batch` to
    create the processing context and check the upload batch in
    DynamoDB.
2.  **Duplicate choice** -- Routes an already-claimed upload batch away
    from normal processing.
3.  **TriggerIngestion** -- Invokes `DataForge-Trigger-Ingestion` to
    select the intended Landing files, copy them to Bronze, and record
    ingestion metadata.
4.  **Ingestion status choice** -- Continues only when ingestion reports
    success.
5.  **RunSilverTransformation** -- Invokes
    `DataForge-Silver-Transformation` to validate and transform Bronze
    CSV data.
6.  **CheckSilverStatus** -- Evaluates the Silver transformation result.
7.  **LoadSnowflakeSilver** -- Invokes `DataForge-Load-Snowflake-Silver`
    to call the Snowflake loading procedure.
8.  **CheckSnowflakeLoadStatus** -- Evaluates the warehouse load result.
9.  **RunGoldTransformation** -- Invokes `DataForge-Gold-Transformation`
    to build or update the Gold models.
10. **CheckGoldStatus** -- Evaluates Gold processing.
11. **Terminal state** -- Reaches `IngestionCompleted` on success or
    `IngestionFailed` on the failure path.

The Lambda invocation integration uses the Step Functions Lambda
integration pattern. The workflow extracts the Lambda response payload
for downstream status checks.

## Data Layers

### 1. Landing -- Source intake

The Landing bucket receives the source CSV files. A ready marker signals
that an upload group is ready for processing. The upload batch context
allows the workflow to select the intended group of files.

Landing is the controlled intake location; Bronze is the durable
raw-data layer.

### 2. Bronze -- Raw data

The ingestion Lambda copies source files from Landing to Bronze. Raw CSV
files are retained by table, ingestion date, and processing batch.

**S3 path convention**

``` text
bronze/<table>/ingestion_date=<YYYY-MM-DD>/batch_id=<BATCH_ID>/<table>.csv
```

Bronze provides replayable input for downstream transformation without
depending on the original Landing upload.

### 3. Silver -- Standardized and accepted data

The Silver Transformation Lambda reads Bronze CSV files using Python,
Pandas, and PyArrow.

Implemented processing rules:

-   Read source fields as strings during initial ingestion to avoid
    unintended type coercion.
-   Trim leading and trailing whitespace.
-   Normalize configured null-like values, including blank strings,
    `NULL`, `NA`, `N/A`, `NONE`, and `UNKNOWN`.
-   Apply configured business-key checks for each source table.
-   Quarantine rows with missing business keys using
    `MISSING_BUSINESS_KEY`.
-   Detect duplicate business keys within a batch, retain the first
    occurrence, and quarantine later occurrences using
    `DUPLICATE_BUSINESS_KEY`.
-   Add batch and ingestion-date lineage metadata.
-   Write accepted records as Parquet.

**S3 path convention**

``` text
silver/<table>/ingestion_date=<YYYY-MM-DD>/batch_id=<BATCH_ID>/part-00000.parquet
```

### 4. Quarantine -- Rejected data

Rejected rows are preserved separately rather than silently discarded.
Quarantine outputs retain quality context, including rejection reasons
and source row information.

**S3 path convention**

``` text
quarantine/<table>/ingestion_date=<YYYY-MM-DD>/batch_id=<BATCH_ID>/part-00000.parquet
```

The primary reconciliation rule is:

`Source record count = Silver accepted record count + Quarantine record count`

A zero-byte `_SUCCESS` marker may be present in Silver output
directories. Snowflake stage loading should select Parquet data files
rather than treating this marker as a data file.

### 5. Snowflake Silver -- Curated warehouse layer

The `DataForge-Load-Snowflake-Silver` Lambda invokes the parent
Snowflake stored procedure to load staged Parquet data into Snowflake
Silver.

The Snowflake stage accesses the S3 Silver location through the
configured external-stage integration and storage configuration.

The parent procedure processes all 15 source tables through the child
table-loading procedure. The child procedure handles the table load and
writes table-level audit information.

### 6. Snowflake Gold -- Analytical layer

The `DataForge-Gold-Transformation` Lambda reads curated data from
Snowflake Silver and builds the analytical models in Snowflake Gold.

-   Applies business-oriented transformations.
-   Processes each Gold target using its own watermark.
-   Uses Snowflake `MERGE` logic to update matched business keys and
    insert new keys.
-   Advances a target watermark only after the corresponding warehouse
    operation succeeds.

## Dataset

The project uses the PostgreSQL DVD Rental sample dataset, with 15
source tables:

`actor`, `address`, `category`, `city`, `country`, `customer`, `film`,
`film_actor`, `film_category`, `inventory`, `language`, `payment`,
`rental`, `staff`, and `store`.

## AWS Components

### S3 buckets

The implemented environment uses four buckets in `ap-south-1`:

-   Landing -- receives source CSV files and ready markers.
-   Bronze -- stores raw CSV copies partitioned by table, ingestion
    date, and batch.
-   Silver -- stores accepted Parquet datasets.
-   Quarantine -- stores rejected Parquet datasets and quality context.

### Lambda functions

  -----------------------------------------------------------------------
  Lambda function                     Responsibility
  ----------------------------------- -----------------------------------
  `DataForge-Initialize-Batch`        Creates batch context and
                                      checks/claims the upload batch in
                                      DynamoDB

  `DataForge-Trigger-Ingestion`       Selects Landing files, copies them
                                      to Bronze, and records ingestion
                                      metadata

  `DataForge-Silver-Transformation`   Validates and normalizes Bronze CSV
                                      data; writes Silver and Quarantine
                                      Parquet

  `DataForge-Load-Snowflake-Silver`   Calls Snowflake stored procedures
                                      to load Silver data and return load
                                      status

  `DataForge-Gold-Transformation`     Reads Snowflake Silver, processes
                                      incrementally, and merges Gold
                                      models
  -----------------------------------------------------------------------

### DynamoDB tables

  -----------------------------------------------------------------------------------
  Table                               Partition key           Purpose
  ----------------------------------- ----------------------- -----------------------
  `DataForge-Ingestion-Idempotency`   `upload_batch_id`       Prevents duplicate
                                                              processing of the same
                                                              upload batch

  `dataforge-gold-watermark-dev`      `TARGET_TABLE`          Stores incremental
                                                              processing progress for
                                                              each Gold target
  -----------------------------------------------------------------------------------

The confirmed Gold watermark attributes include `LAST_WATERMARK`,
`LAST_BATCH_ID`, and `STATUS`.

## Snowflake Data Model

**Database:** `DATAFORGE_DVDRENTAL`

**Schemas:** `SILVER`, `GOLD`, `CONTROL`

**Confirmed Snowflake objects**

  Object                    Name
  ------------------------- ---------------------------------
  Silver external stage     `SILVER.DATAFORGE_SILVER_STAGE`
  Parquet file format       `DATAFORGE_PARQUET_FORMAT`
  Silver load audit table   `CONTROL.SILVER_LOAD_AUDIT`
  Parent procedure          `LOAD_ALL_SILVER_TABLES`
  Child procedure           `LOAD_SILVER_TABLE`

The parent procedure accepts `BATCH_ID` and `INGESTION_DATE`. The child
procedure processes one table at a time, loads staged Parquet data, and
records a table-level audit result.

### Gold models

  Gold table       Model type   Business key
  ---------------- ------------ ---------------
  `DIM_CUSTOMER`   Dimension    `CUSTOMER_ID`
  `DIM_FILM`       Dimension    `FILM_ID`
  `DIM_STORE`      Dimension    `STORE_ID`
  `FACT_RENTAL`    Fact         `RENTAL_ID`
  `FACT_PAYMENT`   Fact         `PAYMENT_ID`

## Operational Controls

### Batch identifiers

The pipeline uses three distinct identifiers:

  -----------------------------------------------------------------------
  Identifier                          Meaning
  ----------------------------------- -----------------------------------
  `upload_batch_id`                   Identifies the uploaded group of
                                      Landing files

  `batch_id`                          Identifies the downstream
                                      processing batch

  `execution_id`                      Identifies a particular workflow,
                                      Lambda, or stored-procedure
                                      execution context
  -----------------------------------------------------------------------

These identifiers are related but not interchangeable.

### Idempotency

The `DataForge-Ingestion-Idempotency` DynamoDB table uses
`upload_batch_id` as its partition key. It protects the workflow from
duplicate upload notifications or repeated starts.

### Incremental watermarks

The `dataforge-gold-watermark-dev` table maintains a separate processing
watermark for each Gold target. The Gold Lambda reads the current target
watermark, selects eligible source changes, performs the Snowflake
`MERGE`, and advances the watermark only after successful processing.

Idempotency and watermarking solve different problems: idempotency
protects batch execution, while watermarks track incremental progress
for each analytical target.

## Validation and Observed Results

The following values are observed results from a documented successful
run. They are evidence for that run, not fixed expected counts for every
future batch.

### Silver processing

  Metric                            Observed result
  ------------------------- -----------------------
  Source tables processed                        15
  Source records                              4,581
  Silver accepted records                     1,767
  Quarantined records                         2,814
  Reconciliation              1,767 + 2,814 = 4,581

### Gold processing

  Gold table         Observed records
  ---------------- ------------------
  `DIM_CUSTOMER`                  222
  `DIM_FILM`                      156
  `DIM_STORE`                       1
  `FACT_RENTAL`                   247
  `FACT_PAYMENT`                   14
  **Total**                   **640**

### Validation checklist

-   Confirm source count equals Silver plus Quarantine for each table
    and batch.
-   Review the parent Snowflake procedure result.
-   Review the latest audit row per table and batch in
    `CONTROL.SILVER_LOAD_AUDIT`.
-   Confirm all five Gold targets exist and contain expected data.
-   Validate Gold `MERGE` results and target watermarks.
-   Confirm the Step Functions execution reaches `IngestionCompleted`.

Example audit query:

``` sql
SELECT *
FROM DATAFORGE_DVDRENTAL.CONTROL.SILVER_LOAD_AUDIT
WHERE BATCH_ID = '<BATCH_ID>'
QUALIFY ROW_NUMBER() OVER (
    PARTITION BY TABLE_NAME
    ORDER BY STARTED_AT DESC, AUDIT_ID DESC
) = 1
ORDER BY TABLE_NAME;
```

## Monitoring and Troubleshooting

  -----------------------------------------------------------------------
  Investigation area                  What it helps verify
  ----------------------------------- -----------------------------------
  Step Functions execution history    Failed state, task input/output,
                                      and returned errors

  CloudWatch Logs                     Lambda processing details and
                                      execution errors

  S3 prefixes                         Expected Bronze, Silver, and
                                      Quarantine objects

  DynamoDB idempotency item           Whether an upload batch was already
                                      claimed or processed

  DynamoDB watermark item             Current incremental position for a
                                      Gold target

  Snowflake `SILVER_LOAD_AUDIT`       Table-level file and row load
                                      outcomes

  Snowflake Silver and Gold tables    Whether expected records reached
                                      warehouse targets
  -----------------------------------------------------------------------

Implementation lessons:

-   **S3 AccessDenied:** Verify that the policy is attached to the
    execution role actually used by the function and grants the required
    bucket/object permissions.
-   **Snowflake audit lookup:** Child procedures create their own
    execution IDs. Query by `BATCH_ID` and select the latest audit row
    per table rather than relying only on the parent execution ID.
-   **Snowflake `NO_NEW_FILES`:** A repeated load may correctly skip
    files already recorded in Snowflake load history.
-   **`_SUCCESS` marker:** Ensure stage file discovery and load logic
    select Parquet data files.
-   **Step Functions redrive:** Start a fresh execution when validating
    a changed state-machine definition; a redrive may replay the
    original execution definition.
-   **Gold watermark:** Advance the watermark only after the
    corresponding Snowflake `MERGE` succeeds.

## Deployment Overview

The documented implementation was deployed through the AWS Management
Console.

High-level deployment sequence:

1.  Create and configure the Landing, Bronze, Silver, and Quarantine S3
    buckets in the Mumbai region.
2.  Create the DynamoDB idempotency and Gold watermark tables with their
    required partition keys.
3.  Configure the Snowflake database, schemas, stage, file format,
    metadata/audit objects, target tables, and stored procedures.
4.  Create Lambda execution roles and grant the required least-privilege
    S3, DynamoDB, Snowflake configuration/secret, and logging
    permissions.
5.  Deploy the five Lambda functions and configure their environment
    variables and runtime dependencies.
6.  Create the Step Functions state machine and configure Lambda task
    integrations, status checks, and failure paths.
7.  Upload a controlled source batch to Landing and start or trigger the
    workflow.
8.  Validate Bronze, Silver, Quarantine, Snowflake Silver, Snowflake
    Gold, and operational state.

This is a high-level deployment overview, not a complete reproduction of
every console setting or IAM policy. Exact environment variables and
deployment configuration should be maintained in the relevant project
files and deployment notes.

## Repository Documentation

The repository should document the implemented application and its
supporting deployment assets. A suggested documentation layout is:

``` text
dataforge-dvd-rental-platform/
├── README.md
├── architecture/
│   ├── architecture-overview.md
│   └── data-flow.md
├── aws/
│   ├── lambda_handlers/
│   └── step_functions/
├── src/
│   ├── ingestion/
│   ├── transformations/
│   ├── snowflake/
│   └── utils/
├── sql/
│   ├── setup/
│   ├── silver/
│   └── gold/
├── tests/
├── docs/
│   ├── project-handbook.md
│   └── interview-preparation.md
└── requirements.txt
```

This is a suggested documentation structure. Reconcile it with the
actual repository tree before treating it as the exact code layout.

## Security Notes

Before publishing the repository:

-   Do not commit AWS access keys, credentials, private keys, passwords,
    or connection strings.
-   Keep `.env` and other local secret files out of version control.
-   Use placeholders for account-specific resource identifiers in public
    documentation where appropriate.
-   Verify IAM policies and deployed resource names before publishing
    them.
-   Do not publish sensitive screenshots or environment configuration.
-   Verify CloudWatch retention, alarms, and dashboards before claiming
    they are configured.

------------------------------------------------------------------------

## Project Summary

DataForge demonstrates an end-to-end batch data engineering workflow
using AWS serverless services and Snowflake. It combines batch-aware
ingestion, immutable raw storage, data quality validation, quarantine
handling, warehouse loading, incremental dimensional modelling, and
operational controls into one orchestrated pipeline.

**Architecture:** S3 Landing → Bronze → Silver / Quarantine → Snowflake
Silver → Snowflake Gold

**Core services:** Amazon S3, AWS Lambda, AWS Step Functions, DynamoDB,
CloudWatch, and Snowflake.
