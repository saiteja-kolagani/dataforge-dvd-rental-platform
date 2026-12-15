import pandas as pd

from silver_lambda import sparklike as S


class FilmCategoryProcessor:
    """
    Film Category Silver transformation processor.

    Business rules:
    - film_id and category_id must be positive BIGINT values.
    - Film and Category references are verified against their Silver datasets.
    - The natural business key is (film_id, category_id).
    - Repeated valid relationships retain one deterministic survivor;
      additional rows are quarantined.
    - last_update is optional. Missing/malformed values are retained as NULL
      with a timestamp quality status.
    - Prefer a valid timestamp, then the latest timestamp, when selecting a
      survivor for a repeated relationship.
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

    REQUIRED_COLUMNS = {"film_id", "category_id", "last_update"}

    def process(
        self,
        source_df: pd.DataFrame,
        film_df: pd.DataFrame,
        category_df: pd.DataFrame,
    ):
        missing_columns = self.REQUIRED_COLUMNS - set(source_df.columns)
        if missing_columns:
            raise ValueError(
                "Film Category source is missing columns: "
                f"{sorted(missing_columns)}"
            )

        # 1. Preserve original source values for auditability.
        df = source_df.copy().reset_index(drop=True)
        for column in sorted(self.REQUIRED_COLUMNS):
            df[f"raw_{column}"] = S.to_string(df[column])

        for column in list(df.columns):
            if column.startswith("raw_"):
                continue
            df[column] = S.null_if_token(S.to_string(df[column]), self.NULL_VALUES)

        # 2. Normalize identifiers safely.
        for column in ["film_id", "category_id"]:
            df[column] = S.try_cast_int(df[column], 64)

        # 3. Parse optional last_update. Timestamp quality is non-blocking.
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

        # 5. Validate Category reference (verified dependency).
        category_ids = S.reference_ids(category_df, "category_id")
        df["category_reference_quality"] = S.select(
            df.index,
            [
                (S.invalid_id(df["category_id"]), "INVALID_ID"),
                (S.in_set(df["category_id"], category_ids), "VALID"),
            ],
            default="INVALID_REFERENCE",
        )

        # 6. Build row-level rejection reasons.
        df["rejection_reason"] = S.concat_ws(
            "|",
            S.when_text(df["film_reference_quality"] == "INVALID_ID", "INVALID_FILM_ID"),
            S.when_text(
                df["film_reference_quality"] == "INVALID_REFERENCE",
                "INVALID_FILM_REFERENCE",
            ),
            S.when_text(
                df["category_reference_quality"] == "INVALID_ID", "INVALID_CATEGORY_ID"
            ),
            S.when_text(
                df["category_reference_quality"] == "INVALID_REFERENCE",
                "INVALID_CATEGORY_REFERENCE",
            ),
        )

        valid_candidates = S.subset(df, df["rejection_reason"] == "")
        rejected_base = S.subset(df, df["rejection_reason"] != "")

        # 7. Deduplicate only after individual ID and FK validation.
        # last_update is metadata, not a business attribute.
        group = S.group_ids(valid_candidates, ["film_id", "category_id"])
        record_count = S.group_size(group)

        unique_records = S.subset(valid_candidates, record_count == 1)
        repeated_records = S.subset(valid_candidates, record_count > 1)

        rank = S.row_number(
            repeated_records,
            ["film_id", "category_id"],
            [
                (S.valid_first(repeated_records["last_update_quality"]), True, True),
                (repeated_records["last_update"], False, True),
                (repeated_records["raw_last_update"], True, True),
            ],
        )

        duplicate_survivors = S.subset(repeated_records, rank == 1)
        duplicate_rejections = S.subset(repeated_records, rank > 1)
        duplicate_rejections["rejection_reason"] = "DUPLICATE_FILM_CATEGORY_RELATIONSHIP"

        valid_df = S.union_by_name(unique_records, duplicate_survivors)
        rejected_df = S.union_by_name(rejected_base, duplicate_rejections)

        return valid_df, rejected_df
