import re
from decimal import Decimal

import numpy as np
import pandas as pd

from silver_lambda import sparklike as S


class PaymentProcessor:
    """
    Payment Silver transformation processor.

    Business rules:
    - All identifiers must be positive BIGINT values.
    - Customer, Staff and Rental references must exist in their Silver datasets.
    - Amount must be positive and have at most two decimal places.
    - Correctly comma-grouped amounts are normalized (for example, 1,000.50).
    - Amounts above 100 are retained with a HIGH_AMOUNT quality flag.
    - Payment date is mandatory and must match a supported explicit format.
    - Slash dates are interpreted as DD/MM/YYYY.
    - Exact duplicate source rows are detected across the entire source before
      foreign-key validation. One copy is retained for further processing;
      additional copies are quarantined as DUPLICATE_PAYMENT_RECORD.
    - Conflicting versions of a positive payment_id are identified before
      foreign-key validation. Every distinct version is quarantined.
    - Row-level validation reasons are preserved alongside conflict/duplicate
      reasons.
    - Original source values are retained in raw_* audit columns.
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

    IDENTIFIER_COLUMNS = ["payment_id", "customer_id", "staff_id", "rental_id"]

    REQUIRED_COLUMNS = {
        "payment_id",
        "customer_id",
        "staff_id",
        "rental_id",
        "amount",
        "payment_date",
    }

    AMOUNT_FORMAT = r"^-?(?:[0-9]+|[0-9]{1,3}(?:,[0-9]{3})+)(?:\.[0-9]+)?$"

    def process(
        self,
        source_df: pd.DataFrame,
        customer_df: pd.DataFrame,
        staff_df: pd.DataFrame,
        rental_df: pd.DataFrame,
    ):
        missing_columns = self.REQUIRED_COLUMNS - set(source_df.columns)
        if missing_columns:
            raise ValueError(
                f"Payment source is missing columns: {sorted(missing_columns)}"
            )

        # 1. Preserve source values and assign a per-row technical identifier.
        source_columns = sorted(self.REQUIRED_COLUMNS)
        df = source_df.copy().reset_index(drop=True)
        for column in source_columns:
            df[f"raw_{column}"] = S.to_string(df[column])

        raw_columns = [f"raw_{column}" for column in source_columns]
        n = len(df)

        # 2. Detect exact source-row duplicates BEFORE any validation.
        # NULLs are grouped together (window partition semantics); the
        # first copy in source order is rank 1.
        if n:
            exact_rank = (
                df.groupby(raw_columns, dropna=False, sort=False).cumcount() + 1
            )
        else:
            exact_rank = pd.Series([], index=df.index, dtype="int64")

        # 3. Normalize null representations and parse identifiers.
        for column in list(df.columns):
            if column.startswith("raw_") or column.startswith("_"):
                continue
            df[column] = S.null_if_token(S.to_string(df[column]), self.NULL_VALUES)

        for column in self.IDENTIFIER_COLUMNS:
            df[column] = S.try_cast_int(df[column], 64)

        # 4. Normalize and validate amount.
        amount_text = S.trim(S.to_string(df["amount"]))
        amount_format_valid = S.rlike(amount_text, self.AMOUNT_FORMAT)
        amount_without_commas = S.regexp_replace(amount_text, ",", "")
        decimal_places = S.length(
            S._map(
                amount_without_commas,
                lambda v: (re.search(r"\.([0-9]+)$", v) or [None, ""])[1]
                if re.search(r"\.([0-9]+)$", v) else "",
            )
        )
        amount_parsed = S.try_cast_decimal(
            S.regexp_replace(S.trim(S.to_string(df["amount"])), ",", ""), 18, 6
        )
        parsed_non_positive = amount_parsed.map(
            lambda d: False if S.isnull(d) else d <= 0
        )
        parsed_high = amount_parsed.map(
            lambda d: False if S.isnull(d) else d > 100
        )

        df["amount_quality"] = S.select(
            df.index,
            [
                (S.is_missing_raw(df["raw_amount"], self.NULL_VALUES), "MISSING"),
                (amount_format_valid == False, "INVALID_FORMAT"),  # noqa: E712
                (amount_parsed.isna(), "INVALID"),
                (decimal_places > 2, "INVALID_PRECISION"),
                (parsed_non_positive, "NON_POSITIVE"),
                (parsed_high, "HIGH_AMOUNT"),
            ],
            default="VALID",
        )
        scale2 = Decimal("0.01")
        amount_ok = df["amount_quality"].isin(["VALID", "HIGH_AMOUNT"])
        df["amount"] = pd.Series(
            [
                d.quantize(scale2) if ok and not S.isnull(d) else None
                for d, ok in zip(amount_parsed, amount_ok)
            ],
            index=df.index,
            dtype=object,
        )

        # 5. Parse mandatory payment timestamp. DD/MM/YYYY is intentional.
        df["payment_date"] = S.parse_timestamp(df["payment_date"], self.TIMESTAMP_FORMATS)
        df["payment_date_quality"] = S.select(
            df.index,
            [
                (S.is_missing_raw(df["raw_payment_date"], self.NULL_VALUES), "MISSING"),
                (df["payment_date"].isna(), "MALFORMED"),
            ],
            default="VALID",
        )

        # 6. Build a normalized business signature and identify conflicting
        # payment_id versions BEFORE foreign-key validation.
        #
        # Valid values use normalized representations (so 1,000.50 and
        # 1000.50 are equivalent). Invalid/unparseable values fall back to
        # their raw representation so distinct bad values are not collapsed.
        # For identifier fields, a genuinely missing source value is treated
        # as a completable gap (NULL is ignored by countDistinct).
        def id_signature(field):
            missing = S.is_missing_raw(df[f"raw_{field}"], self.NULL_VALUES)
            return pd.Series(
                [
                    None if m else (str(v) if not S.isnull(v) else f"RAW:{raw}")
                    for m, v, raw in zip(missing, df[field], df[f"raw_{field}"])
                ],
                index=df.index,
                dtype=object,
            )

        amount_str = S.decimal_to_string(amount_parsed, 6)
        amount_signature = pd.Series(
            [
                s if not S.isnull(s) else
                "RAW:" + ("<NULL>" if S.isnull(raw) else str(raw))
                for s, raw in zip(amount_str, df["raw_amount"])
            ],
            index=df.index,
            dtype=object,
        )
        date_signature = pd.Series(
            [
                str(d) if not S.isnull(d) else
                "RAW:" + ("<NULL>" if S.isnull(raw) else str(raw))
                for d, raw in zip(df["payment_date"], df["raw_payment_date"])
            ],
            index=df.index,
            dtype=object,
        )

        signatures = {
            "customer_id": id_signature("customer_id"),
            "staff_id": id_signature("staff_id"),
            "rental_id": id_signature("rental_id"),
            "amount": amount_signature,
            "payment_date": date_signature,
        }

        first_copy = exact_rank == 1
        conflict_scope = first_copy & S.positive_id(df["payment_id"])
        conflict_frame = pd.DataFrame(
            {"payment_id": df["payment_id"], **signatures}
        )[conflict_scope]
        conflict_group = S.group_ids(conflict_frame, ["payment_id"])
        conflict_flags = pd.Series(False, index=conflict_frame.index)
        for name in signatures:
            conflict_flags |= (
                S.group_nunique(conflict_group, conflict_frame[name]) > 1
            )
        conflicting_ids = set(conflict_frame.loc[conflict_flags, "payment_id"].astype(int))
        is_conflicting = pd.Series(
            [(not S.isnull(v)) and int(v) in conflicting_ids for v in df["payment_id"]],
            index=df.index,
            dtype=bool,
        )

        # 7. Validate all three foreign keys against their Silver datasets.
        reference_specs = [
            ("customer_id", customer_df, "customer_reference_quality"),
            ("staff_id", staff_df, "staff_reference_quality"),
            ("rental_id", rental_df, "rental_reference_quality"),
        ]
        for source_key, reference_df, quality_col in reference_specs:
            ids = S.reference_ids(reference_df, source_key)
            df[quality_col] = S.select(
                df.index,
                [
                    (S.invalid_id(df[source_key]), "INVALID_ID"),
                    (S.in_set(df[source_key], ids), "VALID"),
                ],
                default="INVALID_REFERENCE",
            )

        # 8. Narrow missing-value completion rule for identifiers.
        # A pair can be completed only when:
        # - exactly two distinct source versions exist for the payment_id;
        # - exactly one Customer/Staff/Rental identifier is truly missing;
        # - the other version has one populated value that passes its FK check;
        # - all remaining business attributes match exactly.
        scope = first_copy & df["payment_id"].notna()
        sub = df[scope]
        sub_sig = pd.DataFrame(
            {name: series[scope] for name, series in signatures.items()}
        )
        sub_sig["payment_id"] = sub["payment_id"]
        group = S.group_ids(sub, ["payment_id"])
        version_rows = S.group_size(group)

        candidate_flags = {}
        for field in ("customer_id", "staff_id", "rental_id"):
            missing = S.is_missing_raw(sub[f"raw_{field}"], self.NULL_VALUES)
            quality_column = field.replace("_id", "") + "_reference_quality"
            populated_valid = ~missing & (sub[quality_column] == "VALID")
            missing_count = S.group_sum(group, missing)
            populated_valid_count = S.group_sum(group, populated_valid)
            populated_value_count = S.group_nunique(
                group,
                sub[field].astype(object).where(populated_valid, None),
            )
            others = [name for name in signatures if name != field]
            other_signature_count = S.distinct_combinations(sub_sig, group, others)
            candidate_flags[field] = (
                (version_rows == 2)
                & (missing_count == 1)
                & (populated_valid_count == 1)
                & (populated_value_count == 1)
                & (other_signature_count == 1)
            )

        candidate_count = sum(
            flag.astype(int) for flag in candidate_flags.values()
        ) if len(sub) else pd.Series([], dtype="int64")

        complete_by_payment = {}
        for position, payment_id in enumerate(sub["payment_id"]):
            complete_by_payment[int(payment_id)] = {
                field: bool(
                    candidate_count.iloc[position] == 1
                    and candidate_flags[field].iloc[position]
                )
                for field in candidate_flags
            }

        def completed(field):
            return pd.Series(
                [
                    (not S.isnull(pid))
                    and complete_by_payment.get(int(pid), {}).get(field, False)
                    for pid in df["payment_id"]
                ],
                index=df.index,
                dtype=bool,
            )

        is_superseded = (
            (completed("customer_id")
             & S.is_missing_raw(df["raw_customer_id"], self.NULL_VALUES))
            | (completed("staff_id")
               & S.is_missing_raw(df["raw_staff_id"], self.NULL_VALUES))
            | (completed("rental_id")
               & S.is_missing_raw(df["raw_rental_id"], self.NULL_VALUES))
        )

        # 9. Preserve every row-level validation reason.
        aq = df["amount_quality"]
        dq = df["payment_date_quality"]
        row_reasons = S.concat_ws(
            "|",
            S.when_text(S.invalid_id(df["payment_id"]), "INVALID_PAYMENT_ID"),
            S.when_text(df["customer_reference_quality"] == "INVALID_ID", "INVALID_CUSTOMER_ID"),
            S.when_text(df["customer_reference_quality"] == "INVALID_REFERENCE", "INVALID_CUSTOMER_REFERENCE"),
            S.when_text(df["staff_reference_quality"] == "INVALID_ID", "INVALID_STAFF_ID"),
            S.when_text(df["staff_reference_quality"] == "INVALID_REFERENCE", "INVALID_STAFF_REFERENCE"),
            S.when_text(df["rental_reference_quality"] == "INVALID_ID", "INVALID_RENTAL_ID"),
            S.when_text(df["rental_reference_quality"] == "INVALID_REFERENCE", "INVALID_RENTAL_REFERENCE"),
            S.when_text(aq == "MISSING", "MISSING_AMOUNT"),
            S.when_text(aq == "INVALID_FORMAT", "INVALID_AMOUNT_FORMAT"),
            S.when_text(aq == "INVALID", "INVALID_AMOUNT"),
            S.when_text(aq == "INVALID_PRECISION", "INVALID_AMOUNT_PRECISION"),
            S.when_text(aq == "NON_POSITIVE", "NON_POSITIVE_AMOUNT"),
            S.when_text(dq == "MISSING", "MISSING_PAYMENT_DATE"),
            S.when_text(dq == "MALFORMED", "INVALID_PAYMENT_DATE"),
            S.when_text(is_superseded, "SUPERSEDED_BY_COMPLETED_VERSION"),
        )
        has_row_reason = row_reasons != ""

        # 9b. Compose final rejection reasons (row-level reasons stay
        # visible next to conflict / exact-duplicate reasons).
        def compose(row_reason, conflicting, duplicate):
            reasons = [r for r in row_reason.split("|") if r]
            if conflicting:
                reasons.append("CONFLICTING_DUPLICATE_PAYMENT_ID")
            if duplicate:
                reasons.append("DUPLICATE_PAYMENT_RECORD")
            return "|".join(dict.fromkeys(reasons))

        df["rejection_reason"] = pd.Series(
            [
                compose(r, c, d)
                for r, c, d in zip(row_reasons, is_conflicting, exact_rank > 1)
            ],
            index=df.index,
            dtype=object,
        )

        # 10. Silver-eligible only when: first copy of an exact source row,
        # not part of a conflicting payment_id group, not superseded and free
        # of row-level validation errors.
        is_valid = first_copy & ~is_conflicting & ~is_superseded & ~has_row_reason

        valid_df = S.subset(df, is_valid)
        rejected_df = S.subset(df, ~is_valid)

        return valid_df, rejected_df
