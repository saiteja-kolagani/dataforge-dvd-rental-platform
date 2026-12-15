import pandas as pd

from silver_lambda import sparklike as S


class FilmActorProcessor:
    """Film Actor Silver transformation processor.

    Business rules:
    - actor_id and film_id must be positive BIGINT values.
    - Actor and Film references must exist in their accepted Silver datasets.
    - The composite business key is (actor_id, film_id).
    - Repeated valid relationships keep one deterministic survivor; extra
      copies are quarantined as DUPLICATE_FILM_ACTOR_RELATIONSHIP.
    - last_update is a soft-quality field. Missing/malformed values are kept
      as NULL with a quality status.
    - For duplicate relationships, prefer a valid timestamp, then the latest
      timestamp, then raw source text as a deterministic tie-breaker.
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
        "MM/dd/yyyy",
    ]

    REQUIRED_COLUMNS = {"actor_id", "film_id", "last_update"}

    def process(
        self,
        source_df: pd.DataFrame,
        actor_df: pd.DataFrame,
        film_df: pd.DataFrame,
    ):
        missing_columns = self.REQUIRED_COLUMNS - set(source_df.columns)
        if missing_columns:
            raise ValueError(
                "Film Actor source is missing columns: "
                f"{sorted(missing_columns)}"
            )

        # 1. Preserve source values for auditability.
        df = source_df.copy().reset_index(drop=True)
        for column in sorted(self.REQUIRED_COLUMNS):
            df[f"raw_{column}"] = S.to_string(df[column])

        for column in list(df.columns):
            if column.startswith("raw_"):
                continue
            df[column] = S.null_if_token(S.to_string(df[column]), self.NULL_VALUES)

        # 2. Safely normalize relationship identifiers.
        for column in ["actor_id", "film_id"]:
            df[column] = S.try_cast_int(df[column], 64)

        # 3. Parse optional last_update and retain its quality status.
        df["last_update"] = S.parse_timestamp(df["last_update"], self.TIMESTAMP_FORMATS)
        df["last_update_quality"] = S.select(
            df.index,
            [
                (S.is_missing_raw(df["raw_last_update"], self.NULL_VALUES), "MISSING"),
                (df["last_update"].isna(), "MALFORMED"),
            ],
            default="VALID",
        )

        # 4. Verify Actor reference.
        actor_ids = S.reference_ids(actor_df, "actor_id")
        df["actor_reference_quality"] = S.select(
            df.index,
            [
                (S.invalid_id(df["actor_id"]), "INVALID_ID"),
                (S.in_set(df["actor_id"], actor_ids), "VALID"),
            ],
            default="INVALID_REFERENCE",
        )

        # 5. Verify Film reference.
        film_ids = S.reference_ids(film_df, "film_id")
        df["film_reference_quality"] = S.select(
            df.index,
            [
                (S.invalid_id(df["film_id"]), "INVALID_ID"),
                (S.in_set(df["film_id"], film_ids), "VALID"),
            ],
            default="INVALID_REFERENCE",
        )

        # 6. Build row-level rejection reasons.
        df["rejection_reason"] = S.concat_ws(
            "|",
            S.when_text(df["actor_reference_quality"] == "INVALID_ID", "INVALID_ACTOR_ID"),
            S.when_text(
                df["actor_reference_quality"] == "INVALID_REFERENCE",
                "INVALID_ACTOR_REFERENCE",
            ),
            S.when_text(df["film_reference_quality"] == "INVALID_ID", "INVALID_FILM_ID"),
            S.when_text(
                df["film_reference_quality"] == "INVALID_REFERENCE",
                "INVALID_FILM_REFERENCE",
            ),
        )

        valid_candidates = S.subset(df, df["rejection_reason"] == "")
        rejected_base = S.subset(df, df["rejection_reason"] != "")

        # 7. Deduplicate valid composite relationships.
        # Timestamp is metadata, not part of the relationship business key.
        rank = S.row_number(
            valid_candidates,
            ["actor_id", "film_id"],
            [
                (S.valid_first(valid_candidates["last_update_quality"]), True, True),
                (valid_candidates["last_update"], False, True),
                (valid_candidates["raw_last_update"], True, True),
            ],
        )

        valid_df = S.subset(valid_candidates, rank == 1)
        duplicate_rejections = S.subset(valid_candidates, rank > 1)
        duplicate_rejections["rejection_reason"] = "DUPLICATE_FILM_ACTOR_RELATIONSHIP"

        rejected_df = S.union_by_name(rejected_base, duplicate_rejections)

        return valid_df, rejected_df
