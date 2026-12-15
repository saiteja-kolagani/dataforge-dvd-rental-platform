import pandas as pd

from silver_lambda import sparklike as S


class LanguageProcessor:
    """
    Cleans and validates the DVD Rental language reference data.

    Hard validation:
      - language_id must be a positive integer.
      - name must be present and not a configured null-like value.
      - A language_id with conflicting normalized names is rejected.

    Soft validation:
      - last_update is parsed when possible.
      - Missing or malformed timestamps are flagged, but do not
        invalidate an otherwise valid language record.
    """

    NULL_VALUES = ["", "NULL", "NA", "N/A", "UNKNOWN"]

    TIMESTAMP_FORMATS = [
        "yyyy-MM-dd HH:mm:ss",
        "yyyy-MM-dd",
        "dd-MM-yyyy HH:mm",
    ]

    OUTPUT_COLUMNS = [
        "language_id",
        "name",
        "last_update",
        "last_update_quality",
        "raw_language_id",
        "raw_name",
        "raw_last_update",
    ]

    def process(self, source_df: pd.DataFrame):
        required_columns = {"language_id", "name", "last_update"}
        missing_columns = required_columns - set(source_df.columns)
        if missing_columns:
            raise ValueError(
                f"Missing required source columns: {sorted(missing_columns)}"
            )

        df = source_df.copy().reset_index(drop=True)

        # Preserve original source values for traceability.
        df["raw_language_id"] = S.to_string(df["language_id"])
        df["raw_name"] = S.to_string(df["name"])
        df["raw_last_update"] = S.to_string(df["last_update"])

        # Normalize null-like values and whitespace.
        df["language_id_clean"] = S.null_if_token(df["raw_language_id"], self.NULL_VALUES)
        df["name_clean"] = S.null_if_token(df["raw_name"], self.NULL_VALUES)
        df["last_update_clean"] = S.null_if_token(df["raw_last_update"], self.NULL_VALUES)

        # Enforce the language_id data type.
        df["language_id"] = S.digits_to_int(df["language_id_clean"])

        # Standardize language names.
        df["name"] = S.initcap(df["name_clean"])

        # Parse timestamps using supported source formats.
        df["last_update"] = S.parse_timestamp(
            df["last_update_clean"], self.TIMESTAMP_FORMATS
        )

        # Timestamp quality is a warning/quality attribute, not a rejection.
        df["last_update_quality"] = S.select(
            df.index,
            [
                (df["last_update_clean"].isna(), "MISSING"),
                (df["last_update"].isna(), "MALFORMED"),
            ],
            default="VALID",
        )

        # Hard validation: ID and name.
        df["base_rejection_reason"] = S.select(
            df.index,
            [
                (S.invalid_id(df["language_id"]), "INVALID_LANGUAGE_ID"),
                (df["name"].isna(), "MISSING_OR_INVALID_LANGUAGE_NAME"),
            ],
        )

        valid_candidates = S.subset(df, df["base_rejection_reason"].isna())

        base_rejected = S.subset(df, df["base_rejection_reason"].notna())
        base_rejected["rejection_reason"] = base_rejected["base_rejection_reason"]

        # IDs associated with more than one distinct normalized name.
        group = S.group_ids(valid_candidates, ["language_id"])
        has_conflict = S.group_nunique(group, valid_candidates["name"]) > 1

        conflicting_rejected = S.subset(valid_candidates, has_conflict)
        conflicting_rejected["rejection_reason"] = "CONFLICTING_DUPLICATE_LANGUAGE_ID"

        non_conflicting = S.subset(valid_candidates, ~has_conflict)

        # For identical normalized records, retain one deterministic row.
        rank = S.row_number(
            non_conflicting,
            ["language_id", "name"],
            [
                (non_conflicting["raw_name"], True, True),
                (non_conflicting["raw_last_update"], True, True),
            ],
        )

        valid_df = S.subset(non_conflicting, rank == 1)[self.OUTPUT_COLUMNS]

        duplicate_rejected = S.subset(non_conflicting, rank > 1)
        duplicate_rejected["rejection_reason"] = "DUPLICATE_RECORD"

        cols = self.OUTPUT_COLUMNS + ["rejection_reason"]
        rejected_df = S.union_by_name(
            base_rejected[cols],
            conflicting_rejected[cols],
            duplicate_rejected[cols],
        )

        return valid_df, rejected_df
