import pandas as pd

from silver_lambda import sparklike as S


class RentalProcessor:
    """Build Rental Silver records and quarantine invalid/conflicting records."""

    NULL_VALUES = ["", "NULL", "NA", "N/A", "NONE", "NAN"]
    TIMESTAMP_FORMATS = [
        "yyyy-MM-dd HH:mm:ss", "yyyy-MM-dd", "yyyy/MM/dd",
        "dd-MM-yyyy HH:mm", "dd/MM/yyyy", "MM/dd/yyyy", "dd-MMM-yyyy",
    ]
    REQUIRED_COLUMNS = {
        "rental_id", "rental_date", "inventory_id", "customer_id",
        "return_date", "staff_id", "last_update",
    }

    def process(
        self,
        source_df: pd.DataFrame,
        inventory_df: pd.DataFrame,
        customer_df: pd.DataFrame,
        staff_df: pd.DataFrame,
    ):
        missing = self.REQUIRED_COLUMNS - set(source_df.columns)
        if missing:
            raise ValueError(f"Rental source is missing columns: {sorted(missing)}")

        df = source_df.copy().reset_index(drop=True)
        for c in sorted(self.REQUIRED_COLUMNS):
            df[f"raw_{c}"] = S.to_string(df[c])

        for c in list(df.columns):
            if not c.startswith("raw_"):
                df[c] = S.null_if_token(S.to_string(df[c]), self.NULL_VALUES)

        for c in ["rental_id", "inventory_id", "customer_id", "staff_id"]:
            df[c] = S.try_cast_int(df[c], 64)

        for c in ["rental_date", "return_date", "last_update"]:
            df[c] = S.parse_timestamp(df[c], self.TIMESTAMP_FORMATS)
            df[f"{c}_quality"] = S.select(
                df.index,
                [
                    (S.is_missing_raw(df[f"raw_{c}"], self.NULL_VALUES), "MISSING"),
                    (df[c].isna(), "MALFORMED"),
                ],
                default="VALID",
            )

        refs = [
            (inventory_df, "inventory_id", "inventory_reference_quality"),
            (customer_df, "customer_id", "customer_reference_quality"),
            (staff_df, "staff_id", "staff_reference_quality"),
        ]
        for ref_df, key, quality in refs:
            ids = S.reference_ids(ref_df, key)
            df[quality] = S.select(
                df.index,
                [
                    (S.invalid_id(df[key]), "INVALID_ID"),
                    (S.in_set(df[key], ids), "VALID"),
                    # Staff Silver is provisional: a missing positive id is
                    # UNRESOLVED instead of INVALID_REFERENCE.
                    (pd.Series(key == "staff_id", index=df.index), "UNRESOLVED"),
                ],
                default="INVALID_REFERENCE",
            )

        invalid = (
            S.invalid_id(df["rental_id"])
            | (df["rental_date_quality"] != "VALID")
            | (df["inventory_reference_quality"] != "VALID")
            | (df["customer_reference_quality"] != "VALID")
            | df["staff_reference_quality"].isin(["INVALID_ID", "INVALID_REFERENCE"])
        )

        invalid_rows = S.subset(df, invalid)
        invalid_rows["rejection_reason"] = S.concat_ws(
            "|",
            S.when_text(S.invalid_id(invalid_rows["rental_id"]), "INVALID_RENTAL_ID"),
            S.when_text(invalid_rows["rental_date_quality"] != "VALID", "INVALID_RENTAL_DATE"),
            S.when_text(
                invalid_rows["inventory_reference_quality"] == "INVALID_ID",
                "INVALID_INVENTORY_ID",
            ),
            S.when_text(
                invalid_rows["inventory_reference_quality"] == "INVALID_REFERENCE",
                "INVALID_INVENTORY_REFERENCE",
            ),
            S.when_text(
                invalid_rows["customer_reference_quality"] == "INVALID_ID",
                "INVALID_CUSTOMER_ID",
            ),
            S.when_text(
                invalid_rows["customer_reference_quality"] == "INVALID_REFERENCE",
                "INVALID_CUSTOMER_REFERENCE",
            ),
            S.when_text(
                invalid_rows["staff_reference_quality"] == "INVALID_ID",
                "INVALID_STAFF_ID",
            ),
            S.when_text(
                invalid_rows["staff_reference_quality"] == "INVALID_REFERENCE",
                "INVALID_STAFF_REFERENCE",
            ),
        )

        candidates = S.subset(df, ~invalid)
        signature_cols = [
            "rental_date", "inventory_id", "customer_id", "return_date", "staff_id",
        ]
        group = S.group_ids(candidates, ["rental_id"])
        record_count = S.group_size(group)
        business_versions = S.distinct_combinations(candidates, group, signature_cols)

        conflicts = S.subset(candidates, business_versions > 1)
        conflicts["rejection_reason"] = "CONFLICTING_DUPLICATE_RENTAL_ID"
        singles = S.subset(candidates, record_count == 1)
        dupes = S.subset(candidates, (record_count > 1) & (business_versions == 1))

        rank = S.row_number(
            dupes,
            ["rental_id"],
            [
                (S.valid_first(dupes["last_update_quality"]), True, True),
                (dupes["raw_last_update"], True, True),
                (dupes["raw_return_date"], True, True),
                (dupes["raw_rental_date"], True, True),
            ],
        )
        survivors = S.subset(dupes, rank == 1)
        duplicate_rejects = S.subset(dupes, rank > 1)
        duplicate_rejects["rejection_reason"] = "DUPLICATE_RENTAL_RECORD"

        valid_df = S.union_by_name(singles, survivors)
        rejected_df = S.union_by_name(invalid_rows, conflicts, duplicate_rejects)
        return valid_df, rejected_df
