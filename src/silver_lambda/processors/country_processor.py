import numpy as np
import pandas as pd

from silver_lambda import sparklike as S


class CountryProcessor:
    """
    Cleans and validates DVD Rental country reference data.

    Hard validation:
      - country_id must be a positive integer.
      - country must be present and not a configured null-like value.
      - A country_id with conflicting normalized country names is rejected.

    Soft validation:
      - last_update is parsed when possible.
      - Missing or malformed timestamps are flagged, not rejected.

    Duplicate handling:
      - Identical country names: retain one deterministic record.
      - Conflicting country names for the same ID: reject the entire group.
    """

    NULL_VALUES = ["", "NULL", "NA", "N/A", "UNKNOWN"]

    TIMESTAMP_FORMATS = [
        "yyyy-MM-dd HH:mm:ss",
        "yyyy-MM-dd",
        "MM/dd/yyyy",
        "yyyy/MM/dd",
    ]

    OUTPUT_COLUMNS = [
        "country_id",
        "country",
        "last_update",
        "last_update_quality",
        "raw_country_id",
        "raw_country",
        "raw_last_update",
    ]

    def process(self, source_df: pd.DataFrame):
        required_columns = {"country_id", "country", "last_update"}
        missing_columns = required_columns - set(source_df.columns)
        if missing_columns:
            raise ValueError(
                f"Missing required source columns: {sorted(missing_columns)}"
            )

        df = source_df.copy().reset_index(drop=True)

        # Preserve original source values.
        df["raw_country_id"] = S.to_string(df["country_id"])
        df["raw_country"] = S.to_string(df["country"])
        df["raw_last_update"] = S.to_string(df["last_update"])

        # Normalize null-like values and whitespace.
        df["country_id_clean"] = S.null_if_token(df["raw_country_id"], self.NULL_VALUES)
        df["country_clean"] = S.null_if_token(df["raw_country"], self.NULL_VALUES)
        df["last_update_clean"] = S.null_if_token(df["raw_last_update"], self.NULL_VALUES)

        # Enforce country_id as a positive integer.
        df["country_id"] = S.digits_to_int(df["country_id_clean"])

        # Standardize country names.
        df["country"] = S.initcap(df["country_clean"])

        # Parse timestamps using supported formats.
        df["last_update"] = S.parse_timestamp(
            df["last_update_clean"], self.TIMESTAMP_FORMATS
        )

        # Timestamp quality is a soft validation attribute.
        df["last_update_quality"] = S.select(
            df.index,
            [
                (df["last_update_clean"].isna(), "MISSING"),
                (df["last_update"].isna(), "MALFORMED"),
            ],
            default="VALID",
        )

        # Hard validation: country ID and country name.
        trimmed_country = S.trim(df["country"])
        df["base_rejection_reason"] = S.select(
            df.index,
            [
                (S.invalid_id(df["country_id"]), "INVALID_COUNTRY_ID"),
                (
                    df["country"].isna()
                    | (S.length(trimmed_country) == 0),
                    "MISSING_OR_INVALID_COUNTRY_NAME",
                ),
            ],
        )

        valid_candidates = S.subset(df, df["base_rejection_reason"].isna())

        base_rejected = S.subset(df, df["base_rejection_reason"].notna())
        base_rejected["rejection_reason"] = base_rejected["base_rejection_reason"]

        # Detect country IDs associated with conflicting normalized names.
        group = S.group_ids(valid_candidates, ["country_id"])
        distinct_names = S.group_nunique(group, valid_candidates["country"])
        has_conflict = distinct_names > 1

        conflicting_rejected = S.subset(valid_candidates, has_conflict)
        conflicting_rejected["rejection_reason"] = "CONFLICTING_DUPLICATE_COUNTRY_ID"

        non_conflicting = S.subset(valid_candidates, ~has_conflict)

        # For duplicate IDs with the same normalized country name,
        # retain one deterministic record.
        rank = S.row_number(
            non_conflicting,
            ["country_id", "country"],
            [
                (S.valid_first(non_conflicting["last_update_quality"]), True, True),
                (non_conflicting["raw_country"], True, True),
                (non_conflicting["raw_last_update"], True, True),
            ],
        )

        valid_df = S.subset(non_conflicting, rank == 1)[self.OUTPUT_COLUMNS]

        duplicate_rejected = S.subset(non_conflicting, rank > 1)
        duplicate_rejected["rejection_reason"] = "DUPLICATE_COUNTRY_RECORD"

        cols = self.OUTPUT_COLUMNS + ["rejection_reason"]
        rejected_df = S.union_by_name(
            base_rejected[cols],
            conflicting_rejected[cols],
            duplicate_rejected[cols],
        )

        return valid_df, rejected_df
