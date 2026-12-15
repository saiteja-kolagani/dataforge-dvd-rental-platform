import pandas as pd

from silver_lambda import sparklike as S


class ActorProcessor:
    """
    Cleanses raw Actor records.

    Rules:
    - actor_id must be a positive integer.
    - first_name and last_name are mandatory.
    - Names are trimmed and standardized using InitCap.
    - Exact duplicate actor IDs: keep one, quarantine extras.
    - Conflicting names for the same actor_id: quarantine all.
    - Duplicate names across different actor IDs are allowed.
    - last_update is a soft-quality field.
    """

    TIMESTAMP_FORMATS = [
        "yyyy-MM-dd HH:mm:ss",
        "yyyy-MM-dd",
        "dd-MMM-yyyy",
        "MM/dd/yyyy",
        "dd/MM/yyyy",
        "yyyy/MM/dd",
        "dd-MM-yyyy HH:mm",
    ]

    NULL_LIKE_VALUES = ["", "NULL", "NA", "N/A", "UNKNOWN"]

    FINAL_COLUMNS = [
        "actor_id",
        "first_name",
        "last_name",
        "last_update",
        "last_update_quality",
        "raw_actor_id",
        "raw_first_name",
        "raw_last_name",
        "raw_last_update",
    ]

    def process(self, actor_df: pd.DataFrame):
        # 1. Validate required source columns
        required_columns = {"actor_id", "first_name", "last_name", "last_update"}
        missing_columns = required_columns - set(actor_df.columns)
        if missing_columns:
            raise ValueError(
                "Actor dataset is missing required columns: "
                f"{sorted(missing_columns)}"
            )

        # 2. Preserve original source values (only raw_* columns survive)
        df = pd.DataFrame(
            {f"raw_{c}": S.to_string(actor_df[c]) for c in actor_df.columns}
        ).reset_index(drop=True)

        # 3. Normalize and cast fields
        norm = lambda col: S.null_if_token(df[col], self.NULL_LIKE_VALUES)
        df["actor_id_text"] = norm("raw_actor_id")
        df["first_name_clean"] = norm("raw_first_name")
        df["last_name_clean"] = norm("raw_last_name")
        df["last_update_text"] = norm("raw_last_update")
        df["actor_id"] = S.try_cast_int(df["actor_id_text"], 32)
        df["first_name"] = S.initcap(S.trim(df["first_name_clean"]))
        df["last_name"] = S.initcap(S.trim(df["last_name_clean"]))
        df["last_update"] = S.parse_timestamp(
            df["last_update_text"], self.TIMESTAMP_FORMATS
        )
        df["last_update_quality"] = S.select(
            df.index,
            [
                (df["last_update_text"].isna(), "MISSING"),
                (df["last_update"].isna(), "MALFORMED"),
            ],
            default="VALID",
        )

        # 4. Identify conflicting duplicate Actor IDs
        with_id = df["actor_id"].notna()
        sig = pd.DataFrame(
            {
                "actor_id": df["actor_id"],
                "first": S.lower(S.trim(df["first_name_clean"])),
                "last": S.lower(S.trim(df["last_name_clean"])),
            }
        )
        sub = sig[with_id]
        group = S.group_ids(sub, ["actor_id"])
        versions = S.distinct_combinations(sub, group, ["first", "last"])
        conflict_ids = set(sub.loc[versions > 1, "actor_id"].astype(int))
        df["has_actor_id_conflict"] = pd.Series(
            [(not S.isnull(v)) and int(v) in conflict_ids for v in df["actor_id"]],
            index=df.index,
        )

        # 5. Base validation
        df["base_rejection_reason"] = S.concat_ws(
            "|",
            S.when_text(S.invalid_id(df["actor_id"]), "INVALID_ACTOR_ID"),
            S.when_text(
                df["first_name_clean"].isna() | df["last_name_clean"].isna(),
                "MISSING_OR_INVALID_ACTOR_NAME",
            ),
        )

        # 6. Add duplicate conflict rejection reason
        df["rejection_reason"] = S.concat_ws(
            "|",
            df["base_rejection_reason"],
            S.when_text(df["has_actor_id_conflict"], "CONFLICTING_DUPLICATE_ACTOR_ID"),
        )

        conflict_rejected = S.subset(df, df["has_actor_id_conflict"])
        base_rejected = S.subset(
            df,
            ~df["has_actor_id_conflict"] & (df["base_rejection_reason"] != ""),
        )
        candidates = S.subset(
            df,
            ~df["has_actor_id_conflict"] & (df["base_rejection_reason"] == ""),
        )

        # 7. Resolve exact duplicate Actor records
        rank = S.row_number(
            candidates,
            ["actor_id"],
            [
                (S.valid_first(candidates["last_update_quality"]), True, True),
                (candidates["last_update"], False, True),
                (candidates["raw_last_update"], False, True),
                (candidates["raw_first_name"], True, True),
                (candidates["raw_last_name"], True, True),
            ],
        )

        duplicate_rejected = S.subset(candidates, rank > 1)
        duplicate_rejected["rejection_reason"] = "DUPLICATE_ACTOR_RECORD"

        valid_df = S.subset(candidates, rank == 1)

        # 8. Combine rejected records
        rejected_df = S.union_by_name(base_rejected, conflict_rejected, duplicate_rejected)

        # 9. Select final output columns
        valid_df = valid_df[self.FINAL_COLUMNS]
        rejected_df = rejected_df[self.FINAL_COLUMNS + ["rejection_reason"]]

        return valid_df, rejected_df
