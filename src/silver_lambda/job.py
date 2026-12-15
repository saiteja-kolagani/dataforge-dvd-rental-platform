"""
Silver transformation job (Lambda port of the Glue job
``silver_transformation_job.py``).  Same tables, same dependency order, same
processors/rules - only the execution engine changed (pandas, no Spark).
"""

from __future__ import annotations

import logging
from datetime import date

import pandas as pd

from silver_lambda import io as sio
from silver_lambda.processors.actor_processor import ActorProcessor
from silver_lambda.processors.address_processor import AddressProcessor
from silver_lambda.processors.category_processor import CategoryProcessor
from silver_lambda.processors.city_processor import CityProcessor
from silver_lambda.processors.country_processor import CountryProcessor
from silver_lambda.processors.customer_processor import CustomerProcessor
from silver_lambda.processors.film_actor_processor import FilmActorProcessor
from silver_lambda.processors.film_category_processor import FilmCategoryProcessor
from silver_lambda.processors.film_processor import FilmProcessor
from silver_lambda.processors.inventory_processor import InventoryProcessor
from silver_lambda.processors.language_processor import LanguageProcessor
from silver_lambda.processors.payment_processor import PaymentProcessor
from silver_lambda.processors.rental_processor import RentalProcessor
from silver_lambda.processors.staff_processor import StaffProcessor
from silver_lambda.processors.store_processor import StoreProcessor

logger = logging.getLogger()
logger.setLevel(logging.INFO)

# Only the key columns downstream processors look up are kept in memory.
REFERENCE_KEYS = {
    "country": ["country_id"],
    "language": ["language_id"],
    "category": ["category_id"],
    "actor": ["actor_id"],
    "city": ["city_id"],
    "address": ["address_id"],
    "store": ["store_id"],
    "staff": ["staff_id"],
    "customer": ["customer_id"],
    "film": ["film_id"],
    "inventory": ["inventory_id"],
    "rental": ["rental_id"],
}

REQUIRED_ARGS = [
    "BRONZE_BUCKET", "SILVER_BUCKET", "QUARANTINE_BUCKET",
    "BATCH_ID", "INGESTION_DATE",
]


def resolve_args(event: dict) -> dict:
    """
    Accept the same parameters the Glue job took.  Keys may be given as
    ``BATCH_ID`` or Glue style ``--BATCH_ID`` and may sit at the top level or
    under an ``Arguments`` object.
    """
    event = event or {}
    merged = {}
    for source in (event, event.get("Arguments") or {}):
        for key, value in source.items():
            merged[key[2:] if key.startswith("--") else key] = value

    missing = [k for k in REQUIRED_ARGS if not merged.get(k)]
    if missing:
        raise ValueError(f"Missing required job parameters: {missing}")

    args = {k: str(merged[k]) for k in REQUIRED_ARGS}
    args["JOB_NAME"] = str(merged.get("JOB_NAME", "silver_transformation_lambda"))
    # same validation / normalisation as the Glue job
    args["INGESTION_DATE"] = date.fromisoformat(args["INGESTION_DATE"]).isoformat()
    return args


class SilverJob:
    def __init__(self, args: dict):
        self.bronze_bucket = args["BRONZE_BUCKET"]
        self.silver_bucket = args["SILVER_BUCKET"]
        self.quarantine_bucket = args["QUARANTINE_BUCKET"]
        self.batch_id = args["BATCH_ID"]
        self.ingestion_date = args["INGESTION_DATE"]
        self.summary: list = []

    # 4. READ BRONZE CSV
    def read_bronze(self, table_name: str) -> pd.DataFrame:
        key = (
            f"bronze/{table_name}/ingestion_date={self.ingestion_date}/"
            f"batch_id={self.batch_id}/{table_name}.csv"
        )
        logger.info("Reading Bronze: s3://%s/%s", self.bronze_bucket, key)
        try:
            return sio.read_bronze_csv(self.bronze_bucket, key)
        except Exception as exc:  # noqa: BLE001
            raise RuntimeError(
                f"Could not read Bronze file s3://{self.bronze_bucket}/{key}: {exc}"
            ) from exc

    # 6. PROCESS AND WRITE
    def process_and_write(self, table_name: str, bronze_rows: int, result):
        valid_df, rejected_df = result
        valid_count = len(valid_df)
        rejected_count = len(rejected_df)

        silver_path = sio.write_output(
            valid_df, self.silver_bucket, "silver", table_name,
            self.batch_id, self.ingestion_date,
        )
        quarantine_path = sio.write_output(
            rejected_df, self.quarantine_bucket, "quarantine", table_name,
            self.batch_id, self.ingestion_date,
        )

        self.summary.append({
            "table": table_name,
            "bronze_records": bronze_rows,
            "source_records": valid_count + rejected_count,
            "silver_records": valid_count,
            "quarantine_records": rejected_count,
            "silver_path": silver_path,
            "quarantine_path": quarantine_path,
        })
        logger.info(
            "Completed: %s | silver=%d quarantine=%d",
            table_name, valid_count, rejected_count,
        )

        keys = REFERENCE_KEYS.get(table_name)
        if keys is None:
            return None
        return valid_df[keys].copy()

    def _run(self, table_name, processor, *refs):
        bronze = self.read_bronze(table_name)
        reference = self.process_and_write(
            table_name, len(bronze), processor.process(bronze, *refs)
        )
        return reference

    # 7. PROCESS TABLES IN DEPENDENCY ORDER
    def run(self) -> dict:
        # Reference tables
        country = self._run("country", CountryProcessor())
        language = self._run("language", LanguageProcessor())
        category = self._run("category", CategoryProcessor())
        actor = self._run("actor", ActorProcessor())

        # Geographic tables
        city = self._run("city", CityProcessor(), country)
        address = self._run("address", AddressProcessor(), city)

        # Store and staff relationship
        store = self._run("store", StoreProcessor(), address)
        staff = self._run("staff", StaffProcessor(), address, store)

        # Customer and film
        customer = self._run("customer", CustomerProcessor(), store, address)
        film = self._run("film", FilmProcessor(), language)

        # Transaction-related tables
        inventory = self._run("inventory", InventoryProcessor(), film, store)
        rental = self._run("rental", RentalProcessor(), inventory, customer, staff)

        # Many-to-many relationship tables
        self._run("film_actor", FilmActorProcessor(), actor, film)
        self._run("film_category", FilmCategoryProcessor(), film, category)

        # Payment
        self._run("payment", PaymentProcessor(), customer, staff, rental)

        return self.final_summary()

    # 8. FINAL JOB SUMMARY
    def final_summary(self) -> dict:
        total_source = sum(i["source_records"] for i in self.summary)
        total_silver = sum(i["silver_records"] for i in self.summary)
        total_quarantine = sum(i["quarantine_records"] for i in self.summary)
        total_bronze = sum(i["bronze_records"] for i in self.summary)

        logger.info("========== DATAFORGE SILVER JOB SUMMARY ==========")
        logger.info("Batch ID: %s | Ingestion Date: %s", self.batch_id, self.ingestion_date)
        logger.info("Tables processed: %d", len(self.summary))
        for item in self.summary:
            logger.info(item)
        logger.info(
            "Total source=%d silver=%d quarantine=%d",
            total_source, total_silver, total_quarantine,
        )

        if total_source != total_silver + total_quarantine:
            raise RuntimeError("Record reconciliation failed.")
        # Stricter than the Glue job (whose source count was derived from the
        # outputs): every Bronze row must end up in Silver or Quarantine.
        for item in self.summary:
            if item["bronze_records"] != item["source_records"]:
                raise RuntimeError(
                    "Record reconciliation failed for "
                    f"{item['table']}: bronze={item['bronze_records']} "
                    f"silver+quarantine={item['source_records']}"
                )

        logger.info("Silver transformation completed successfully.")
        return {
            "status": "SUCCEEDED",
            "batch_id": self.batch_id,
            "ingestion_date": self.ingestion_date,
            "tables_processed": len(self.summary),
            "total_bronze_records": total_bronze,
            "total_source_records": total_source,
            "total_silver_records": total_silver,
            "total_quarantine_records": total_quarantine,
            "tables": self.summary,
        }
