import pandas as pd

from silver_lambda import sparklike as S


class CategoryProcessor:
    """
    Cleans and validates DVD Rental category reference data.

    Hard validation:
      - category_id must be a positive integer.
      - name must be present and not a configured null-like value.
      - A category_id with conflicting normalized names is rejected.

    Soft validation:
      - last_update is parsed when possible.
      - Missing or malformed timestamps are flagged, not rejected.

    Duplicate handling:
      - Identical category names: retain one deterministic record.
      - Prefer a record with a valid timestamp.
      - Conflicting normalized names for the same ID: reject the group.
    """

    NULL_VALUES = ["", "NULL", "NA", "N/A", "UNKNOWN"]

    TIMESTAMP_FORMATS = [
        "yyyy-MM-dd HH:mm:ss",
        "yyyy-MM-dd",
        "dd-MM-yyyy HH:mm",
        "MM/dd/yyyy",
    ]

    OUTPUT_COLUMNS = [
        "category_id",
        "name",
        "last_update",
        "last_update_quality",
        "raw_category_id",
        "raw_name",
        "raw_last_update",
    ]

    def process(self, source_df: pd.DataFrame):
        required_columns = {"category_id", "name", "last_update"}
        missing_columns = required_columns - set(source_df.columns)
        if missing_columns:
            raise ValueError(
                f"Missing required source columns: {sorted(missing_columns)}"
            )

        df = source_df.copy().reset_index(drop=True)

        # Preserve original source values.
        df["raw_category_id"] = S.to_string(df["category_id"])
        df["raw_name"] = S.to_string(df["name"])
        df["raw_last_update"] = S.to_string(df["last_update"])

        # Normalize null-like values and whitespace.
        df["category_id_clean"] = S.null_if_token(df["raw_category_id"], self.NULL_VALUES)
        df["name_clean"] = S.null_if_token(df["raw_name"], self.NULL_VALUES)
        df["last_update_clean"] = S.null_if_token(df["raw_last_update"], self.NULL_VALUES)

        # Enforce category_id as a positive integer.
        df["category_id"] = S.digits_to_int(df["category_id_clean"])

        # Standardize category names.
        df["name"] = S.initcap(df["name_clean"])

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

        # Hard validation: category ID and category name.
        df["base_rejection_reason"] = S.select(
            df.index,
            [
                (S.invalid_id(df["category_id"]), "INVALID_CATEGORY_ID"),
                (
                    df["name"].isna()
                    | (S.length(S.trim(df["name"])) == 0),
                    "MISSING_OR_INVALID_CATEGORY_NAME",
                ),
            ],
        )

        valid_candidates = S.subset(df, df["base_rejection_reason"].isna())

        base_rejected = S.subset(df, df["base_rejection_reason"].notna())
        base_rejected["rejection_reason"] = base_rejected["base_rejection_reason"]

        # Find category IDs associated with conflicting names.
        group = S.group_ids(valid_candidates, ["category_id"])
        has_conflict = S.group_nunique(group, valid_candidates["name"]) > 1

        conflicting_rejected = S.subset(valid_candidates, has_conflict)
        conflicting_rejected["rejection_reason"] = "CONFLICTING_DUPLICATE_CATEGORY_ID"

        non_conflicting = S.subset(valid_candidates, ~has_conflict)

        # For duplicate IDs with the same normalized name, prefer valid
        # timestamps and then use source values for deterministic ordering.
        rank = S.row_number(
            non_conflicting,
            ["category_id", "name"],
            [
                (S.valid_first(non_conflicting["last_update_quality"]), True, True),
                (non_conflicting["raw_name"], True, True),
                (non_conflicting["raw_last_update"], True, True),
            ],
        )

        valid_df = S.subset(non_conflicting, rank == 1)[self.OUTPUT_COLUMNS]

        duplicate_rejected = S.subset(non_conflicting, rank > 1)
        duplicate_rejected["rejection_reason"] = "DUPLICATE_CATEGORY_RECORD"

        cols = self.OUTPUT_COLUMNS + ["rejection_reason"]
        rejected_df = S.union_by_name(
            base_rejected[cols],
            conflicting_rejected[cols],
            duplicate_rejected[cols],
        )

        return valid_df, rejected_df
