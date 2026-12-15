import pandas as pd

from silver_lambda import sparklike as S


class StaffProcessor:
    """
    Processes raw Staff records into Silver and Quarantine.

    Store references are checked against the provisional Store Silver
    dataset. Final circular referential-integrity checks are deferred.

    Passwords are checked for presence but never included in output.
    """

    REQUIRED_COLUMNS = [
        "staff_id",
        "first_name",
        "last_name",
        "address_id",
        "email",
        "store_id",
        "active",
        "username",
        "password",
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

    ACTIVE_TRUE_VALUES = ["Y", "YES", "TRUE", "1", "ACTIVE"]
    ACTIVE_FALSE_VALUES = ["N", "NO", "FALSE", "0", "INACTIVE"]

    NULL_TOKENS = ["", "NULL", "NA", "N/A", "NONE"]

    EMAIL_PATTERN = r"^[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}$"

    OUTPUT_COLUMNS = [
        "staff_id",
        "first_name",
        "last_name",
        "address_id",
        "email",
        "email_quality",
        "store_id",
        "active",
        "active_quality",
        "username",
        "last_update",
        "last_update_quality",
        "picture",
        "raw_staff_id",
        "raw_first_name",
        "raw_last_name",
        "raw_address_id",
        "raw_email",
        "raw_store_id",
        "raw_active",
        "raw_username",
        "raw_last_update",
        "raw_picture",
        "rejection_reason",
    ]

    def process(
        self,
        raw_df: pd.DataFrame,
        address_silver_df: pd.DataFrame,
        store_silver_df: pd.DataFrame,
    ):
        missing_columns = [c for c in self.REQUIRED_COLUMNS if c not in raw_df.columns]
        if missing_columns:
            raise ValueError(
                f"Staff source is missing required columns: {missing_columns}"
            )

        df = raw_df.copy().reset_index(drop=True)

        # Preserve source fields, except password.
        # Never create raw_password or expose password in output.
        for column in raw_df.columns:
            if column.lower() != "password":
                df[f"raw_{column}"] = S.to_string(df[column])

        # Capture password presence without retaining its value.
        password_text = S.to_string(df["password"])
        df["_password_present"] = ~(
            df["password"].isna()
            | (S.length(S.trim(password_text)) == 0)
            | S.is_missing_raw(password_text, ["NULL", "NA", "N/A", "NONE"])
        )
        # The password value itself must never reach any output.
        df = df.drop(columns=["password"])

        # Normalize source values.
        for column in [
            "staff_id", "first_name", "last_name", "address_id", "email",
            "store_id", "active", "username", "last_update",
        ]:
            df[f"{column}_clean"] = S.null_if_token(
                S.to_string(df[column]), self.NULL_TOKENS
            )

        # Normalize names.
        df["first_name"] = S.initcap(df["first_name_clean"])
        df["last_name"] = S.initcap(df["last_name_clean"])

        # Normalize identifiers.
        df["staff_id"] = S.try_cast_int(df["staff_id_clean"], 32)
        df["address_id"] = S.try_cast_int(df["address_id_clean"], 32)
        df["store_id"] = S.try_cast_int(df["store_id_clean"], 32)

        # Normalize username.
        df["username"] = S.lower(df["username_clean"])

        # Email quality: invalid email is a soft issue.
        email_ok = S.as_bool(S.rlike(df["email_clean"], self.EMAIL_PATTERN))
        df["email_quality"] = S.select(
            df.index,
            [
                (df["email_clean"].isna(), "MISSING"),
                (df["email_clean"].notna() & ~email_ok, "INVALID"),
            ],
            default="VALID",
        )
        df["email"] = S.lower(df["email_clean"]).where(
            df["email_quality"] == "VALID", None
        )

        # Normalize active status.
        active_value = S.upper(df["active_clean"])
        is_true = active_value.isin(self.ACTIVE_TRUE_VALUES)
        is_false = active_value.isin(self.ACTIVE_FALSE_VALUES)
        df["active"] = pd.Series(
            pd.array(
                [True if t else False if f else pd.NA for t, f in zip(is_true, is_false)],
                dtype="boolean",
            ),
            index=df.index,
        )
        df["active_quality"] = S.select(
            df.index,
            [
                (df["active_clean"].isna(), "MISSING"),
                (is_true | is_false, "VALID"),
            ],
            default="INVALID",
        )

        # Timestamp quality is a soft validation.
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

        # Picture is optional. Preserve it as a string when supplied.
        if "picture" in df.columns:
            picture_text = S.to_string(df["picture"])
            df["picture"] = picture_text.where(
                ~(df["picture"].isna() | (S.length(S.trim(picture_text)) == 0)),
                None,
            )
        else:
            df["picture"] = pd.Series([None] * len(df), index=df.index, dtype=object)
        if "raw_picture" not in df.columns:
            df["raw_picture"] = pd.Series([None] * len(df), index=df.index, dtype=object)

        # Reference data.
        valid_address_ids = S.reference_ids(
            address_silver_df, "address_id", bits=32, positive_only=False
        )
        valid_store_ids = S.reference_ids(
            store_silver_df, "store_id", bits=32, positive_only=False
        )
        address_found = S.in_set(df["address_id"], valid_address_ids)
        store_found = S.in_set(df["store_id"], valid_store_ids)

        # Individual record validation.
        df["_base_rejection_reason"] = S.concat_ws(
            "|",
            S.when_text(S.invalid_id(df["staff_id"]), "INVALID_STAFF_ID"),
            S.when_text(df["first_name"].isna(), "MISSING_FIRST_NAME"),
            S.when_text(df["last_name"].isna(), "MISSING_LAST_NAME"),
            S.when_text(S.invalid_id(df["address_id"]), "INVALID_ADDRESS_ID"),
            S.when_text(
                S.positive_id(df["address_id"]) & ~address_found,
                "INVALID_ADDRESS_REFERENCE",
            ),
            S.when_text(S.invalid_id(df["store_id"]), "INVALID_STORE_ID"),
            S.when_text(
                S.positive_id(df["store_id"]) & ~store_found,
                "INVALID_STORE_REFERENCE",
            ),
            S.when_text(df["username"].isna(), "MISSING_USERNAME"),
            S.when_text(~df["_password_present"], "MISSING_PASSWORD"),
        )

        # Duplicate analysis only for individually valid candidates.
        candidates = S.subset(df, df["_base_rejection_reason"] == "")

        business_attributes = [
            "first_name", "last_name", "address_id", "email",
            "store_id", "active", "username",
        ]

        group = S.group_ids(candidates, ["staff_id"])
        record_count = S.group_size(group)
        business_versions = S.distinct_combinations(
            candidates, group, business_attributes
        )

        rank = S.row_number(
            candidates,
            ["staff_id"],
            [
                (candidates["last_update"], False, True),
                (candidates["raw_last_update"], False, True),
                (candidates["raw_username"], True, True),
            ],
        )

        candidates["rejection_reason"] = S.select(
            candidates.index,
            [
                (business_versions > 1, "CONFLICTING_DUPLICATE_STAFF_ID"),
                ((record_count > 1) & (rank > 1), "DUPLICATE_STAFF_RECORD"),
            ],
            default="",
        )

        invalid_records = S.subset(df, df["_base_rejection_reason"] != "")
        invalid_records["rejection_reason"] = invalid_records["_base_rejection_reason"]

        processed_df = S.union_by_name(invalid_records, candidates)

        # Password and all password-derived fields are excluded.
        processed_df = processed_df[self.OUTPUT_COLUMNS]

        valid_df = S.subset(processed_df, processed_df["rejection_reason"] == "") \
            .drop(columns=["rejection_reason"])
        rejected_df = S.subset(processed_df, processed_df["rejection_reason"] != "")

        return valid_df, rejected_df
