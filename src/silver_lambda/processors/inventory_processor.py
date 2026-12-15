import pandas as pd

from silver_lambda import sparklike as S


class InventoryProcessor:
    """
    Inventory Silver transformation processor.

    Business rules:
    - inventory_id, film_id and store_id must be positive BIGINT values.
    - Film references are verified against Film Silver.
    - Store Silver is provisional: missing positive references are UNRESOLVED.
    - last_update is optional; missing/malformed values are retained as NULL
      with a quality status.
    - Exact duplicates keep one deterministic record.
    - If duplicate versions differ only by last_update quality and one has a
      valid timestamp, retain the valid-timestamp version.
    - Conflicting valid business versions are all quarantined.
    - Original source values are retained in raw_* columns.
    """

    NULL_VALUES = ["", "NULL", "NA", "N/A", "NONE", "NAN"]

    TIMESTAMP_FORMATS = [
        "yyyy-MM-dd HH:mm:ss",
        "yyyy-MM-dd",
        "yyyy/MM/dd",
        "dd-MM-yyyy HH:mm",
        "dd/MM/yyyy",
        "dd-MMM-yyyy",
    ]

    REQUIRED_COLUMNS = {"inventory_id", "film_id", "store_id", "last_update"}

    def process(
        self,
        source_df: pd.DataFrame,
        film_df: pd.DataFrame,
        store_df: pd.DataFrame,
    ):
        missing_columns = self.REQUIRED_COLUMNS - set(source_df.columns)
        if missing_columns:
            raise ValueError(
                f"Inventory source is missing columns: {sorted(missing_columns)}"
            )

        # 1. Preserve raw source values.
        df = source_df.copy().reset_index(drop=True)
        for column in sorted(self.REQUIRED_COLUMNS):
            df[f"raw_{column}"] = S.to_string(df[column])

        for column in list(df.columns):
            if column.startswith("raw_"):
                continue
            df[column] = S.null_if_token(S.to_string(df[column]), self.NULL_VALUES)

        # 2. Normalize identifiers safely.
        for column in ["inventory_id", "film_id", "store_id"]:
            df[column] = S.try_cast_int(df[column], 64)

        # 3. Parse optional last_update.
        df["last_update"] = S.parse_timestamp(df["last_update"], self.TIMESTAMP_FORMATS)
        df["last_update_quality"] = S.select(
            df.index,
            [
                (S.is_missing_raw(df["raw_last_update"], self.NULL_VALUES), "MISSING"),
                (df["last_update"].isna(), "MALFORMED"),
            ],
            default="VALID",
        )

        # 4. Validate Film reference (verified dependency).
        film_ids = S.reference_ids(film_df, "film_id")
        df["film_reference_quality"] = S.select(
            df.index,
            [
                (S.invalid_id(df["film_id"]), "INVALID_ID"),
                (S.in_set(df["film_id"], film_ids), "VALID"),
            ],
            default="INVALID_REFERENCE",
        )

        # 5. Validate Store reference (provisional dependency).
        store_ids = S.reference_ids(store_df, "store_id")
        df["store_reference_quality"] = S.select(
            df.index,
            [
                (S.invalid_id(df["store_id"]), "INVALID_ID"),
                (S.in_set(df["store_id"], store_ids), "VALID"),
            ],
            default="UNRESOLVED",
        )

        # 6. Build row-level rejection reasons.
        df["rejection_reason"] = S.concat_ws(
            "|",
            S.when_text(S.invalid_id(df["inventory_id"]), "INVALID_INVENTORY_ID"),
            S.when_text(df["film_reference_quality"] == "INVALID_ID", "INVALID_FILM_ID"),
            S.when_text(
                df["film_reference_quality"] == "INVALID_REFERENCE",
                "INVALID_FILM_REFERENCE",
            ),
            S.when_text(
                df["store_reference_quality"] == "INVALID_ID", "INVALID_STORE_ID"
            ),
        )

        valid_candidates = S.subset(df, df["rejection_reason"] == "")
        rejected_base = S.subset(df, df["rejection_reason"] != "")

        # 7. Duplicate handling after individual row validation.
        # last_update is excluded from the business signature so that a
        # missing/malformed timestamp does not create a business conflict.
        group = S.group_ids(valid_candidates, ["inventory_id"])
        record_count = S.group_size(group)
        business_versions = S.distinct_combinations(
            valid_candidates, group, ["film_id", "store_id"]
        )

        conflicting = S.subset(valid_candidates, business_versions > 1)
        conflicting["rejection_reason"] = "CONFLICTING_DUPLICATE_INVENTORY_ID"

        same_business_duplicates = S.subset(
            valid_candidates, (record_count > 1) & (business_versions == 1)
        )
        unique_records = S.subset(valid_candidates, record_count == 1)

        # Prefer a valid last_update; then use raw source values as a
        # deterministic tie-breaker. One record survives per ID.
        rank = S.row_number(
            same_business_duplicates,
            ["inventory_id"],
            [
                (S.valid_first(same_business_duplicates["last_update_quality"]), True, True),
                (same_business_duplicates["raw_film_id"], True, True),
                (same_business_duplicates["raw_store_id"], True, True),
                (same_business_duplicates["raw_last_update"], True, True),
            ],
        )

        duplicate_survivors = S.subset(same_business_duplicates, rank == 1)
        duplicate_rejections = S.subset(same_business_duplicates, rank > 1)
        duplicate_rejections["rejection_reason"] = "DUPLICATE_INVENTORY_RECORD"

        valid_df = S.union_by_name(unique_records, duplicate_survivors)
        rejected_df = S.union_by_name(rejected_base, conflicting, duplicate_rejections)

        # 8. Remove internal processing columns, retain audit/DQ columns.
        valid_df = valid_df[[c for c in valid_df.columns if not c.startswith("_")]]
        rejected_df = rejected_df[
            [c for c in rejected_df.columns if not c.startswith("_")]
        ]

        return valid_df, rejected_df
