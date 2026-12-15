import pandas as pd

from silver_lambda import sparklike as S


class CityProcessor:
    """
    Cleanses raw City records and validates country references
    against the already-cleansed Country Silver dataset.
    """

    TIMESTAMP_FORMATS = [
        "yyyy-MM-dd HH:mm:ss",
        "yyyy-MM-dd",
        "dd-MM-yyyy HH:mm",
        "MM/dd/yyyy",
    ]

    NULL_LIKE_VALUES = ["", "NULL", "NA", "N/A", "UNKNOWN"]

    FINAL_COLUMNS = [
        "city_id",
        "city",
        "country_id",
        "last_update",
        "last_update_quality",
        "raw_city_id",
        "raw_city",
        "raw_country_id",
        "raw_last_update",
    ]

    def process(self, city_df: pd.DataFrame, country_silver_df: pd.DataFrame):
        required_columns = {"city_id", "city", "country_id", "last_update"}
        missing_columns = required_columns - set(city_df.columns)
        if missing_columns:
            raise ValueError(
                f"City dataset is missing required columns: "
                f"{sorted(missing_columns)}"
            )

        if "country_id" not in country_silver_df.columns:
            raise ValueError("Country Silver DataFrame must contain country_id")

        # 1. Preserve source values and normalize input
        df = pd.DataFrame(
            {f"raw_{c}": S.to_string(city_df[c]) for c in city_df.columns}
        ).reset_index(drop=True)

        norm = lambda col: S.null_if_token(df[col], self.NULL_LIKE_VALUES)
        df["city_id_text"] = norm("raw_city_id")
        df["city_name_clean"] = norm("raw_city")
        df["country_id_text"] = norm("raw_country_id")
        df["last_update_text"] = norm("raw_last_update")
        df["city_id"] = S.try_cast_int(df["city_id_text"], 32)
        df["country_id"] = S.try_cast_int(df["country_id_text"], 32)
        df["city"] = S.initcap(S.trim(df["city_name_clean"]))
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

        # 2. Valid Country Silver reference list
        valid_country_ids = S.reference_ids(
            country_silver_df, "country_id", bits=32, positive_only=False
        )
        df["country_exists"] = S.in_set(df["country_id"], valid_country_ids)

        # 3. Identify conflicting duplicate city IDs
        with_id = df["city_id"].notna()
        sig = pd.DataFrame(
            {
                "city_id": df["city_id"],
                "city_lower": S.lower(S.trim(df["city_name_clean"])),
                "country_id_text": df["country_id_text"],
            }
        )
        sub = sig[with_id]
        group = S.group_ids(sub, ["city_id"])
        versions = S.distinct_combinations(sub, group, ["city_lower", "country_id_text"])
        conflict_ids = set(sub.loc[versions > 1, "city_id"].astype(int))
        df["has_city_id_conflict"] = pd.Series(
            [(not S.isnull(v)) and int(v) in conflict_ids for v in df["city_id"]],
            index=df.index,
        )

        # 4. Base validation rejection reasons
        df["base_rejection_reason"] = S.concat_ws(
            "|",
            S.when_text(S.invalid_id(df["city_id"]), "INVALID_CITY_ID"),
            S.when_text(df["city_name_clean"].isna(), "MISSING_OR_INVALID_CITY_NAME"),
            S.when_text(S.invalid_id(df["country_id"]), "INVALID_COUNTRY_ID"),
            S.when_text(
                S.positive_id(df["country_id"]) & ~df["country_exists"],
                "INVALID_COUNTRY_REFERENCE",
            ),
        )

        # 5. Separate conflicting city ID groups
        df["rejection_reason"] = S.concat_ws(
            "|",
            df["base_rejection_reason"],
            S.when_text(df["has_city_id_conflict"], "CONFLICTING_DUPLICATE_CITY_ID"),
        )

        conflict_rejected = S.subset(df, df["has_city_id_conflict"])
        candidates = S.subset(
            df, ~df["has_city_id_conflict"] & (df["base_rejection_reason"] == "")
        )
        base_rejected = S.subset(
            df, ~df["has_city_id_conflict"] & (df["base_rejection_reason"] != "")
        )

        # 6. Resolve exact duplicate city records
        rank = S.row_number(
            candidates,
            ["city_id"],
            [
                (S.valid_first(candidates["last_update_quality"]), True, True),
                (candidates["last_update"], False, True),
                (candidates["raw_last_update"], False, True),
                (candidates["raw_city"], True, True),
            ],
        )

        duplicate_rejected = S.subset(candidates, rank > 1)
        duplicate_rejected["rejection_reason"] = "DUPLICATE_CITY_RECORD"

        valid_df = S.subset(candidates, rank == 1)

        # 7. Combine all rejected records
        rejected_df = S.union_by_name(base_rejected, conflict_rejected, duplicate_rejected)

        # 8. Select final Silver columns
        return (
            valid_df[self.FINAL_COLUMNS],
            rejected_df[self.FINAL_COLUMNS + ["rejection_reason"]],
        )
