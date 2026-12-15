import pandas as pd

from silver_lambda import sparklike as S


class StoreProcessor:
    """
    Processes raw Store records into Silver and Quarantine datasets.

    Staff reference existence is intentionally deferred because Store
    and Staff have a circular dependency.

    Address references are validated against Address Silver.
    """

    REQUIRED_COLUMNS = [
        "store_id",
        "manager_staff_id",
        "address_id",
        "last_update",
    ]

    TIMESTAMP_FORMATS = [
        "yyyy-MM-dd HH:mm:ss",
        "yyyy-MM-dd",
        "dd-MM-yyyy HH:mm",
        "MM/dd/yyyy",
        "dd/MM/yyyy",
        "yyyy/MM/dd",
        "dd-MMM-yyyy",
    ]

    NULL_TOKENS = ["", "NULL", "NA", "N/A", "NONE"]

    OUTPUT_COLUMNS = [
        "store_id",
        "manager_staff_id",
        "manager_staff_reference_quality",
        "address_id",
        "last_update",
        "last_update_quality",
        "raw_store_id",
        "raw_manager_staff_id",
        "raw_address_id",
        "raw_last_update",
        "rejection_reason",
    ]

    def process(self, raw_df: pd.DataFrame, address_silver_df: pd.DataFrame):
        missing_columns = [c for c in self.REQUIRED_COLUMNS if c not in raw_df.columns]
        if missing_columns:
            raise ValueError(
                f"Store source is missing required columns: {missing_columns}"
            )

        # Preserve original source values.
        df = raw_df.copy().reset_index(drop=True)
        for column in self.REQUIRED_COLUMNS:
            df[f"raw_{column}"] = S.to_string(df[column])

        # Normalize source strings.
        for column in self.REQUIRED_COLUMNS:
            df[f"{column}_clean"] = S.null_if_token(
                S.to_string(df[column]), self.NULL_TOKENS
            )

        # Convert identifiers safely.
        df["store_id"] = S.try_cast_int(df["store_id_clean"], 32)
        df["manager_staff_id"] = S.try_cast_int(df["manager_staff_id_clean"], 32)
        df["address_id"] = S.try_cast_int(df["address_id_clean"], 32)

        # Manager Staff reference quality.
        df["manager_staff_reference_quality"] = S.select(
            df.index,
            [(S.invalid_id(df["manager_staff_id"]), "INVALID_ID")],
            default="UNRESOLVED",
        )

        # Parse timestamp. Timestamp quality is a soft validation.
        df["last_update"] = S.parse_timestamp(
            df["last_update_clean"], self.TIMESTAMP_FORMATS
        )
        df["last_update_quality"] = S.select(
            df.index,
            [
                (df["last_update_clean"].isna(), "MISSING"),
                (df["last_update"].isna(), "MALFORMED"),
            ],
            default="VALID",
        )

        # Validate Address references.
        valid_address_ids = S.reference_ids(
            address_silver_df, "address_id", bits=32, positive_only=False
        )
        address_found = S.in_set(df["address_id"], valid_address_ids)

        # Individual record validation.
        invalid_store_id = S.invalid_id(df["store_id"])
        invalid_manager = S.invalid_id(df["manager_staff_id"])
        invalid_address_id = S.invalid_id(df["address_id"])
        invalid_address_ref = S.positive_id(df["address_id"]) & ~address_found

        df["_base_rejection_reason"] = S.concat_ws(
            "|",
            S.when_text(invalid_store_id, "INVALID_STORE_ID"),
            S.when_text(invalid_manager, "INVALID_MANAGER_STAFF_ID"),
            S.when_text(invalid_address_id, "INVALID_ADDRESS_ID"),
            S.when_text(invalid_address_ref, "INVALID_ADDRESS_REFERENCE"),
        )

        # Only individually valid records participate in duplicate analysis.
        candidates = S.subset(df, df["_base_rejection_reason"] == "")

        group = S.group_ids(candidates, ["store_id"])
        record_count = S.group_size(group)
        business_versions = S.distinct_combinations(
            candidates, group, ["manager_staff_id", "address_id"]
        )

        rank = S.row_number(
            candidates,
            ["store_id"],
            [
                (candidates["last_update"], False, True),
                (candidates["raw_last_update"], False, True),
                (candidates["raw_manager_staff_id"], True, True),
                (candidates["raw_address_id"], True, True),
            ],
        )

        candidates["rejection_reason"] = S.select(
            candidates.index,
            [
                (business_versions > 1, "CONFLICTING_DUPLICATE_STORE_ID"),
                ((record_count > 1) & (rank > 1), "DUPLICATE_STORE_RECORD"),
            ],
            default="",
        )

        # Combine individually invalid records and duplicate results.
        invalid_records = S.subset(df, df["_base_rejection_reason"] != "")
        invalid_records["rejection_reason"] = invalid_records["_base_rejection_reason"]

        processed_df = S.union_by_name(invalid_records, candidates)[self.OUTPUT_COLUMNS]

        valid_df = S.subset(processed_df, processed_df["rejection_reason"] == "") \
            .drop(columns=["rejection_reason"])
        rejected_df = S.subset(processed_df, processed_df["rejection_reason"] != "")

        return valid_df, rejected_df
