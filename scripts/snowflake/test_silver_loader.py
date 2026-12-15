import sys
import json
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(PROJECT_ROOT))

from src.warehouse.snowflake_loader import SnowflakeLoader


if __name__ == "__main__":

    loader = SnowflakeLoader()

    result = loader.load_batch(
        batch_id="20261201_181509_dvdrental",
        ingestion_date="2026-12-01"
    )

    print(json.dumps(result, indent=2, default=str))