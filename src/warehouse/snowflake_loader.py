
import json
from datetime import date

from src.utils.snowflake_client import SnowflakeClient
from src.utils.setup_logger import logger


class SnowflakeLoader:
    """Loads Silver Parquet data into Snowflake using stored procedures."""

    EXPECTED_TABLE_COUNT = 15

    def __init__(self):
        self.client = SnowflakeClient()

    def load_batch(
        self,
        batch_id: str,
        ingestion_date: str,
        private_key_pem: str = None,
        private_key_passphrase: str = None,
        connection_settings: dict = None,
    ):
        """
        Load all Silver tables for a specific ingestion batch.

        Supports local key-file authentication and AWS Lambda
        authentication using credentials retrieved from Secrets Manager.
        """

        if not batch_id or not batch_id.strip():
            raise ValueError("Batch ID cannot be empty.")

        try:
            parsed_date = date.fromisoformat(ingestion_date)
        except (ValueError, TypeError):
            raise ValueError(
                "Invalid ingestion date. Expected YYYY-MM-DD format."
            )

        logger.info(
            "Starting Snowflake Silver load for batch: %s",
            batch_id,
        )

        try:
            # Establish Snowflake connection
            self.client.connect(
                private_key_pem=private_key_pem,
                private_key_passphrase=private_key_passphrase,
                connection_settings=connection_settings,
            )

            # Execute master stored procedure
            procedure_result = self.client.execute_query(
                """
                CALL DATAFORGE_DVDRENTAL.SILVER.LOAD_ALL_SILVER_TABLES(
                    %s,
                    TO_DATE(%s)
                )
                """,
                (batch_id, parsed_date.isoformat()),
            )

            if not procedure_result:
                raise RuntimeError(
                    "Snowflake procedure returned no result."
                )

            raw_result = procedure_result[0][0]

            if isinstance(raw_result, str):
                procedure_summary = json.loads(raw_result)
            else:
                procedure_summary = raw_result

            if not isinstance(procedure_summary, dict):
                raise RuntimeError(
                    "Unexpected Snowflake procedure response."
                )

            execution_id = procedure_summary.get("EXECUTION_ID")

            if not execution_id:
                raise RuntimeError(
                    "Execution ID missing from procedure response."
                )

           
            # Retrieve the latest audit record for each table in this batch
            audit_records = self.client.execute_query(
                """
                SELECT
                    EXECUTION_ID,
                    BATCH_ID,
                    TABLE_NAME,
                    STATUS,
                    FILES_PROCESSED,
                    FILES_LOADED,
                    RECORDS_LOADED,
                    ERRORS_SEEN,
                    FIRST_ERROR,
                    MESSAGE,
                    STARTED_AT,
                    COMPLETED_AT
                FROM DATAFORGE_DVDRENTAL.CONTROL.SILVER_LOAD_AUDIT
                WHERE BATCH_ID = %s
                QUALIFY ROW_NUMBER() OVER (
                    PARTITION BY TABLE_NAME
                    ORDER BY STARTED_AT DESC, AUDIT_ID DESC
                ) = 1
                ORDER BY TABLE_NAME
                """,
                (batch_id,),
            )

            if len(audit_records) != self.EXPECTED_TABLE_COUNT:
                raise RuntimeError(
                    f"Expected {self.EXPECTED_TABLE_COUNT} audit records, "
                    f"but found {len(audit_records)} for batch {batch_id}."
                )

            # Validate audit statuses
            failed_records = [
                record for record in audit_records
                if record[3] not in ("SUCCESS", "NO_NEW_FILES")
            ]

            if failed_records:
                raise RuntimeError(
                    f"{len(failed_records)} table(s) failed Snowflake loading "
                    f"for batch {batch_id}."
                )

            result = {
                "batch_id": batch_id,
                "ingestion_date": parsed_date.isoformat(),
                "execution_id": execution_id,
                "procedure_summary": procedure_summary,
                "audit_record_count": len(audit_records),
                "audit_records": audit_records,
            }

            logger.info(
                "Snowflake Silver load completed for batch: %s. "
                "Execution ID: %s. Audit records: %s",
                batch_id,
                execution_id,
                len(audit_records),
            )

            return result

        except Exception:
            logger.exception(
                "Snowflake Silver load failed for batch: %s",
                batch_id,
            )
            raise

        finally:
            self.client.close()
