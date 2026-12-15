import pandas as pd

from silver_lambda import sparklike as S


class AddressProcessor:

    REQUIRED_COLUMNS = [
        "address_id",
        "address",
        "address2",
        "district",
        "city_id",
        "postal_code",
        "phone",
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

    NULL_TOKENS = ["", "NULL", "NA", "N/A", "NONE", "UNKNOWN"]

    SILVER_COLUMNS = [
        "address_id",
        "address",
        "address2",
        "district",
        "city_id",
        "postal_code",
        "postal_code_quality",
        "phone",
        "phone_quality",
        "last_update",
        "last_update_quality",
        "raw_address_id",
        "raw_address",
        "raw_address2",
        "raw_district",
        "raw_city_id",
        "raw_postal_code",
        "raw_phone",
        "raw_last_update",
    ]

    def _clean_nulls(self, series: pd.Series) -> pd.Series:
        return S.null_if_token(series, self.NULL_TOKENS)

    def process(self, raw_df: pd.DataFrame, city_silver_df: pd.DataFrame):
        missing_columns = [
            c for c in self.REQUIRED_COLUMNS if c not in raw_df.columns
        ]
        if missing_columns:
            raise ValueError(f"Address dataset missing columns: {missing_columns}")

        if "city_id" not in city_silver_df.columns:
            raise ValueError("City Silver dataset must contain city_id")

        # 1. Preserve original source values
        df = raw_df.copy().reset_index(drop=True)
        for column in self.REQUIRED_COLUMNS:
            df[f"raw_{column}"] = S.to_string(df[column])

        # 2. Normalize source values
        df["address_id"] = S.to_string(df["address_id"])
        df["address_id_clean"] = self._clean_nulls(df["address_id"])
        df["address_id"] = S.try_cast_int(df["address_id_clean"], 32)
        df["address"] = S.trim(self._clean_nulls(df["address"]))
        df["address2"] = S.initcap(S.trim(self._clean_nulls(df["address2"])))
        df["district"] = S.initcap(S.trim(self._clean_nulls(df["district"])))
        df["city_id_clean"] = self._clean_nulls(df["city_id"])
        df["city_id"] = S.try_cast_int(df["city_id_clean"], 32)
        df["postal_code"] = S.upper(
            S.regexp_replace(
                S.trim(self._clean_nulls(df["postal_code"])),
                r"[ \t\n\x0B\f\r]+",
                " ",
            )
        )
        df["phone"] = S.trim(self._clean_nulls(df["phone"]))
        df["last_update_clean"] = self._clean_nulls(df["last_update"])

        # 3. Timestamp parsing and quality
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

        # 4. Optional field quality checks
        df["postal_code_quality"] = S.select(
            df.index, [(df["postal_code"].isna(), "MISSING")], default="PRESENT"
        )

        phone_digits_len = S.length(S.regexp_replace(df["phone"], r"[^0-9]", ""))
        phone_valid = (
            S.as_bool(S.rlike(df["phone"], r"^[+]?[0-9() .-]+$"))
            & (phone_digits_len >= 7)
            & (phone_digits_len <= 15)
        )
        df["phone_quality"] = S.select(
            df.index,
            [(df["phone"].isna(), "MISSING"), (phone_valid, "VALID")],
            default="INVALID",
        )

        # Invalid optional phone values are retained as raw data,
        # but the normalized Silver phone is set to NULL.
        df["phone"] = df["phone"].where(df["phone_quality"] != "INVALID", None)

        # 5. Base validation
        df["rejection_reason"] = S.concat_ws(
            "|",
            S.when_text(S.invalid_id(df["address_id"]), "INVALID_ADDRESS_ID"),
            S.when_text(
                df["address"].isna() | (S.length(df["address"]) == 0),
                "MISSING_ADDRESS",
            ),
            S.when_text(
                df["district"].isna()
                | (S.length(df["district"]) == 0)
                | (S.lower(df["district"]) == "unknowndistrict"),
                "MISSING_OR_INVALID_DISTRICT",
            ),
            S.when_text(S.invalid_id(df["city_id"]), "INVALID_CITY_ID"),
        )

        # 6. City referential integrity
        valid_city_ids = S.reference_ids(
            city_silver_df, "city_id", bits=32, positive_only=False
        )
        city_found = S.in_set(df["city_id"], valid_city_ids)

        df["rejection_reason"] = S.concat_ws(
            "|",
            df["rejection_reason"],
            S.when_text(
                S.positive_id(df["city_id"]) & ~city_found, "INVALID_CITY_REFERENCE"
            ),
        )

        # 7. Duplicate address ID analysis
        business_columns = [
            "address", "address2", "district", "city_id", "postal_code", "phone",
        ]

        # Rows with a NULL address_id form one window partition, exactly as
        # in Spark.
        group = S.group_ids(df, ["address_id"])
        group_count = S.group_size(group)
        distinct_records = S.distinct_combinations(df, group, business_columns)

        df["rejection_reason"] = S.concat_ws(
            "|",
            df["rejection_reason"],
            S.when_text(
                (group_count > 1) & (distinct_records > 1),
                "CONFLICTING_DUPLICATE_ADDRESS_ID",
            ),
        )

        # Exact duplicate groups: choose one deterministic survivor.
        survivor_rank = S.row_number(
            df,
            ["address_id"],
            [
                (S.valid_first(df["last_update_quality"]), True, True),
                (df["raw_last_update"], True, True),
                (df["raw_address"], True, True),
                (df["raw_postal_code"], True, True),
                (df["raw_phone"], True, True),
            ],
        )

        df["rejection_reason"] = S.concat_ws(
            "|",
            df["rejection_reason"],
            S.when_text(
                (group_count > 1) & (distinct_records == 1) & (survivor_rank > 1),
                "DUPLICATE_ADDRESS_RECORD",
            ),
        )

        # 8. Split Silver and Quarantine
        df = df.drop(columns=["address_id_clean", "city_id_clean", "last_update_clean"])

        valid_df = S.subset(df, df["rejection_reason"] == "")
        rejected_df = S.subset(df, df["rejection_reason"] != "")

        # 9. Select clean Silver schema
        return valid_df[self.SILVER_COLUMNS], rejected_df
