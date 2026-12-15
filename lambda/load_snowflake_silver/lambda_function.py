
import json
import os
import boto3

from datetime import date, datetime
from decimal import Decimal

from src.warehouse.snowflake_loader import SnowflakeLoader
from src.utils.setup_logger import logger


AWS_REGION = os.getenv("AWS_REGION", "ap-south-1")

SNOWFLAKE_SECRET_NAME = os.getenv(
    "SNOWFLAKE_SECRET_NAME",
    "dataforge/dev/snowflake"
)

secrets_client = boto3.client(
    "secretsmanager",
    region_name=AWS_REGION
)


def json_serializer(value):
    """Convert Python values into JSON-compatible values."""

    if isinstance(value, (datetime, date)):
        return value.isoformat()

    if isinstance(value, Decimal):
        return float(value)

    raise TypeError(
        f"Object of type {type(value).__name__} is not JSON serializable"
    )


def lambda_handler(event, context):
    """
    AWS Lambda entry point.

    Expected event:
    {
        "batch_id": "20261201_181509_dvdrental",
        "ingestion_date": "2026-12-01"
    }
    """

    logger.info("DataForge Snowflake Silver Lambda started.")

    try:
        # --------------------------------------------------
        # 1. Validate incoming event
        # --------------------------------------------------

        if not isinstance(event, dict):
            raise ValueError("Lambda event must be a JSON object.")

        batch_id = event.get("batch_id")
        ingestion_date = event.get("ingestion_date")

        if not isinstance(batch_id, str) or not batch_id.strip():
            raise ValueError("A valid batch_id is required.")

        if not isinstance(ingestion_date, str) or not ingestion_date.strip():
            raise ValueError("A valid ingestion_date is required.")

        # Validate date format
        try:
            date.fromisoformat(ingestion_date)
        except ValueError:
            raise ValueError(
                "Invalid ingestion_date. Expected YYYY-MM-DD format."
            )

        logger.info(
            "Processing batch: %s, ingestion date: %s",
            batch_id,
            ingestion_date
        )

        # --------------------------------------------------
        # 2. Initialize AWS Secrets Manager client
        # --------------------------------------------------

        secrets_client = boto3.client(
            "secretsmanager",
            region_name=AWS_REGION
        )

        # --------------------------------------------------
        # 3. Retrieve Snowflake credentials
        # --------------------------------------------------

        secret_response = secrets_client.get_secret_value(
            SecretId=SNOWFLAKE_SECRET_NAME
        )

        secret = json.loads(
            secret_response["SecretString"]
        )

        required_secret_fields = [
            "account",
            "user",
            "private_key",
            "private_key_passphrase",
            "warehouse",
            "database",
            "role",
        ]

        missing_fields = [
            field
            for field in required_secret_fields
            if not secret.get(field)
        ]

        if missing_fields:
            raise ValueError(
                "Missing required fields in Snowflake secret: "
                + ", ".join(missing_fields)
            )

        private_key_pem = secret["private_key"]
        private_key_passphrase = secret["private_key_passphrase"]

        connection_settings = {
            "account": secret["account"],
            "user": secret["user"],
            "warehouse": secret["warehouse"],
            "database": secret["database"],
            "schema": secret.get("schema") or "SILVER",
            "role": secret["role"],
        }

        # --------------------------------------------------
        # 4. Execute Snowflake Silver loading
        # --------------------------------------------------

        loader = SnowflakeLoader()

        result = loader.load_batch(
            batch_id=batch_id,
            ingestion_date=ingestion_date,
            private_key_pem=private_key_pem,
            private_key_passphrase=private_key_passphrase,
            connection_settings=connection_settings,
        )

        # --------------------------------------------------
        # 5. Validate Snowflake procedure response
        # --------------------------------------------------

        procedure_summary = result.get(
            "procedure_summary", {}
        )

        if not isinstance(procedure_summary, dict):
            raise RuntimeError(
                "Invalid Snowflake procedure response."
            )

        overall_status = procedure_summary.get(
            "OVERALL_STATUS"
        )

        if overall_status in ("FAILED", "PARTIAL_SUCCESS"):
            raise RuntimeError(
                f"Snowflake load did not complete successfully: "
                f"{overall_status}"
            )

        if result.get("audit_record_count") != SnowflakeLoader.EXPECTED_TABLE_COUNT:
            raise RuntimeError(
                "Snowflake audit validation failed. "
                f"Expected {SnowflakeLoader.EXPECTED_TABLE_COUNT} records, "
                f"received {result.get('audit_record_count')}."
            )

        # --------------------------------------------------
        # 6. Prepare Lambda response
        # --------------------------------------------------

        response = {
            "status": "SUCCESS",
            "batch_id": batch_id,
            "ingestion_date": ingestion_date,
            "execution_id": result.get("execution_id"),
            "snowflake_status": overall_status,
            "audit_record_count": result["audit_record_count"],
            "procedure_summary": procedure_summary,
        }

        logger.info(
            "DataForge Snowflake Silver Lambda completed "
            "for batch: %s",
            batch_id
        )

        return json.loads(
            json.dumps(
                response,
                default=json_serializer
            )
        )

    except Exception:
        logger.exception(
            "DataForge Snowflake Silver Lambda execution failed."
        )
        raise
