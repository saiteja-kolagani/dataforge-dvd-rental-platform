import numpy as np
import pandas as pd

from silver_lambda import sparklike as S


class CustomerProcessor:
    """
    Customer Silver transformation processor.

    Responsibilities:
    - Normalize customer attributes.
    - Validate mandatory fields and identifiers.
    - Validate Address references.
    - Track provisional Store references.
    - Normalize email and status fields.
    - Validate timestamps.
    - Detect duplicate and conflicting customer IDs.
    - Separate valid and rejected records.
    """

    TIMESTAMP_FORMATS = [
        "yyyy-MM-dd HH:mm:ss",
        "yyyy-MM-dd",
        "dd-MM-yyyy HH:mm",
        "dd/MM/yyyy",
        "MM/dd/yyyy",
        "dd-MMM-yyyy",
        "yyyy/MM/dd",
    ]

    NULL_VALUES = ["", "NULL", "NA", "N/A", "NONE", "NAN"]

    TRUE_VALUES = ["Y", "YES", "TRUE", "1", "ACTIVE"]
    FALSE_VALUES = ["N", "NO", "FALSE", "0", "INACTIVE"]

    REQUIRED_COLUMNS = {
        "customer_id",
        "store_id",
        "first_name",
        "last_name",
        "email",
        "address_id",
        "activebool",
        "create_date",
        "last_update",
        "active",
    }

    EMAIL_PATTERN = (
        r"^[A-Za-z0-9.!#$%&'*+/=?^_`{|}~-]+"
        r"@[A-Za-z0-9-]+(\.[A-Za-z0-9-]+)+$"
    )

    # --------------------------------------------------
    # Helper methods
    # --------------------------------------------------

    def _normalize_boolean(self, series: pd.Series) -> pd.Series:
        value = S.upper(S.trim(series))
        is_true = value.isin(self.TRUE_VALUES)
        is_false = value.isin(self.FALSE_VALUES)
        return pd.Series(
            pd.array(
                [True if t else False if f else pd.NA
                 for t, f in zip(is_true, is_false)],
                dtype="boolean",
            ),
            index=series.index,
        )

    # --------------------------------------------------
    # Main processing method
    # --------------------------------------------------

    def process(
        self,
        source_df: pd.DataFrame,
        store_df: pd.DataFrame,
        address_df: pd.DataFrame,
    ):
        required_columns = self.REQUIRED_COLUMNS
        missing_columns = required_columns - set(source_df.columns)
        if missing_columns:
            raise ValueError(
                f"Customer source is missing columns: {sorted(missing_columns)}"
            )

        # 1. Preserve original source values
        df = source_df.copy().reset_index(drop=True)
        for column in sorted(required_columns):
            df[f"raw_{column}"] = S.to_string(df[column])

        # Normalize only transformed columns.
        for column in list(df.columns):
            if column.startswith("raw_"):
                continue
            df[column] = S.null_if_token(S.to_string(df[column]), self.NULL_VALUES)

        # 2. Normalize identifiers
        for column in ["customer_id", "store_id", "address_id"]:
            df[column] = S.try_cast_int(df[column], 64)

        # 3. Normalize customer names
        df["first_name"] = S.initcap(S.trim(df["first_name"]))
        df["last_name"] = S.initcap(S.trim(df["last_name"]))

        # 4. Email normalization and quality
        df["email"] = S.lower(S.trim(df["email"]))
        email_ok = S.as_bool(S.rlike(df["email"], self.EMAIL_PATTERN))
        df["email_quality"] = S.select(
            df.index,
            [(df["email"].isna(), "MISSING"), (email_ok, "VALID")],
            default="INVALID",
        )

        # Invalid optional email is retained as NULL.
        df["email"] = df["email"].where(df["email_quality"] == "VALID", None)

        # 5. Normalize active status fields independently
        df["activebool"] = self._normalize_boolean(df["activebool"])
        df["active"] = self._normalize_boolean(df["active"])

        for column in ["activebool", "active"]:
            raw_missing = S.is_missing_raw(df[f"raw_{column}"], self.NULL_VALUES)
            df[f"{column}_quality"] = S.select(
                df.index,
                [(raw_missing, "MISSING"), (df[column].notna(), "VALID")],
                default="INVALID",
            )

        # Compare both status fields without choosing
        # one as the authoritative source.
        differs = S.as_bool(df["activebool"] != df["active"])
        df["active_status_quality"] = S.select(
            df.index,
            [
                (df["activebool"].isna() | df["active"].isna(), "NOT_COMPARABLE"),
                (differs, "ACTIVE_STATUS_MISMATCH"),
            ],
            default="CONSISTENT",
        )

        # 6. Parse timestamps
        df["create_date"] = S.parse_timestamp(df["create_date"], self.TIMESTAMP_FORMATS)
        df["last_update"] = S.parse_timestamp(df["last_update"], self.TIMESTAMP_FORMATS)

        df["create_date_quality"] = S.select(
            df.index,
            [(df["create_date"].isna(), "MISSING_OR_MALFORMED")],
            default="VALID",
        )
        df["last_update_quality"] = S.select(
            df.index,
            [
                (S.is_missing_raw(df["raw_last_update"], self.NULL_VALUES), "MISSING"),
                (df["last_update"].isna(), "MALFORMED"),
            ],
            default="VALID",
        )

        # 7. Validate Store references (Store Silver is provisional:
        # missing positive IDs are UNRESOLVED, not rejected).
        valid_store_ids = S.reference_ids(
            store_df, "store_id", bits=64, positive_only=False
        )
        store_found = S.in_set(df["store_id"], valid_store_ids)
        df["store_reference_quality"] = S.select(
            df.index,
            [(S.invalid_id(df["store_id"]), "INVALID"), (store_found, "VALID")],
            default="UNRESOLVED",
        )

        # 8. Validate Address references (Address Silver is verified).
        valid_address_ids = S.reference_ids(
            address_df, "address_id", bits=64, positive_only=False
        )
        address_found = S.in_set(df["address_id"], valid_address_ids)
        df["address_reference_quality"] = S.select(
            df.index,
            [(S.invalid_id(df["address_id"]), "INVALID"), (address_found, "VALID")],
            default="INVALID",
        )

        # 9. Build mandatory-field rejection reasons
        df["rejection_reason"] = S.concat_ws(
            "|",
            S.when_text(S.invalid_id(df["customer_id"]), "INVALID_CUSTOMER_ID"),
            S.when_text(df["store_reference_quality"] == "INVALID", "INVALID_STORE_ID"),
            S.when_text(df["first_name"].isna(), "MISSING_FIRST_NAME"),
            S.when_text(df["last_name"].isna(), "MISSING_LAST_NAME"),
            S.when_text(S.invalid_id(df["address_id"]), "INVALID_ADDRESS_ID"),
            S.when_text(
                (df["address_reference_quality"] == "INVALID")
                & S.positive_id(df["address_id"]),
                "INVALID_ADDRESS_REFERENCE",
            ),
            S.when_text(df["create_date"].isna(), "INVALID_CREATE_DATE"),
        )

        # 10. Separate individually valid candidates
        valid_candidates = S.subset(df, df["rejection_reason"] == "")
        rejected_base = S.subset(df, df["rejection_reason"] != "")

        # 11. Detect duplicate customer IDs
        business_columns = [
            "store_id", "first_name", "last_name", "email", "address_id",
            "activebool", "active", "create_date",
        ]
        # The base signature excludes only the optional `active` field.
        base_business_columns = [c for c in business_columns if c != "active"]

        group = S.group_ids(valid_candidates, ["customer_id"])
        record_count = S.group_size(group)
        business_versions = S.distinct_combinations(
            valid_candidates, group, business_columns
        )
        base_business_versions = S.distinct_combinations(
            valid_candidates, group, base_business_columns
        )

        aq = valid_candidates["active_quality"]
        missing_active_count = S.group_sum(group, aq == "MISSING")
        valid_active_count = S.group_sum(
            group, (aq == "VALID") & valid_candidates["active"].notna()
        )
        distinct_valid_active_values = S.group_nunique(
            group,
            valid_candidates["active"].astype(object).where(aq == "VALID", None),
        )

        eligible = (
            (record_count > 1)
            & (base_business_versions == 1)
            & (missing_active_count > 0)
            & (valid_active_count > 0)
            & (distinct_valid_active_values == 1)
        )

        # Controlled survivorship (status completion case).
        status_completion_candidates = S.subset(valid_candidates, eligible)
        regular_mask = ~eligible
        regular_candidates = S.subset(valid_candidates, regular_mask)
        regular_record_count = record_count[regular_mask].reset_index(drop=True)
        regular_versions = business_versions[regular_mask].reset_index(drop=True)

        def survivor_rank(frame):
            return S.row_number(
                frame,
                ["customer_id"],
                [
                    (S.valid_first(frame["active_quality"]), True, True),
                    (frame["last_update"], False, True),
                    (frame["raw_last_update"], True, True),
                    (frame["raw_email"], True, True),
                ],
            )

        status_rank = survivor_rank(status_completion_candidates)
        status_completion_survivors = S.subset(status_completion_candidates, status_rank == 1)
        status_completion_extras = S.subset(status_completion_candidates, status_rank > 1)
        status_completion_extras["rejection_reason"] = "DUPLICATE_CUSTOMER_RECORD"

        # Conflicting valid versions outside the controlled case: reject all.
        conflicting = S.subset(regular_candidates, regular_versions > 1)
        conflicting["rejection_reason"] = "CONFLICTING_DUPLICATE_CUSTOMER_ID"

        # Exact normalized duplicates outside the controlled case.
        exact_mask = (regular_record_count > 1) & (regular_versions == 1)
        unique_records = S.subset(regular_candidates, regular_record_count == 1)
        exact_duplicates = S.subset(regular_candidates, exact_mask)

        exact_rank = survivor_rank(exact_duplicates)
        exact_survivors = S.subset(exact_duplicates, exact_rank == 1)
        duplicate_extras = S.subset(exact_duplicates, exact_rank > 1)
        duplicate_extras["rejection_reason"] = "DUPLICATE_CUSTOMER_RECORD"

        # 12. Build final Silver and Quarantine datasets
        valid_df = S.union_by_name(
            unique_records, exact_survivors, status_completion_survivors
        )
        rejected_df = S.union_by_name(
            rejected_base, conflicting, duplicate_extras, status_completion_extras
        )

        # 14. Final Silver projection
        silver_columns = [
            "customer_id",
            "store_id",
            "first_name",
            "last_name",
            "email",
            "email_quality",
            "address_id",
            "activebool",
            "activebool_quality",
            "active",
            "active_quality",
            "active_status_quality",
            "create_date",
            "create_date_quality",
            "last_update",
            "last_update_quality",
            "store_reference_quality",
            "address_reference_quality",
        ] + [f"raw_{column}" for column in sorted(required_columns)]

        return valid_df[silver_columns], rejected_df
