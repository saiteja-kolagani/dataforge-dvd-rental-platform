import pandas as pd

from silver_lambda import sparklike as S


class FilmProcessor:
    """
    Cleans and validates DVD Rental film data.

    Hard validation:
      - film_id must be a positive integer.
      - title must be present.
      - release_year must be between 2000 and 2026.
      - language_id must reference a valid Language Silver record.
      - rental_duration must be a positive integer.
      - rental_rate and replacement_cost must be non-negative decimals.
      - length must be a positive integer when supplied.
      - rating must be one of G, PG, PG-13, R, NC-17.
      - special_features must contain only recognized features.

    Soft validation:
      - last_update is parsed when possible.
      - Missing or malformed timestamps are flagged, not rejected.

    Duplicate handling:
      - Exact duplicates: retain one deterministic record.
      - Optional-field variants: retain one deterministic record.
      - Conflicting core attributes or titles: reject the entire group.
    """

    NULL_VALUES = ["", "NULL", "NA", "N/A", "UNKNOWN"]

    VALID_RATINGS = ["G", "PG", "PG-13", "R", "NC-17"]

    # Canonical feature names are used in the output.
    FEATURE_MAP = {
        "TRAILERS": "Trailers",
        "COMMENTARIES": "Commentaries",
        "DELETED SCENES": "Deleted Scenes",
        "BEHIND THE SCENES": "Behind the Scenes",
    }

    TIMESTAMP_FORMATS = [
        "yyyy-MM-dd HH:mm:ss",
        "yyyy-MM-dd",
        "dd-MM-yyyy HH:mm",
    ]

    MIN_RELEASE_YEAR = 2000
    MAX_RELEASE_YEAR = 2026

    REQUIRED_COLUMNS = {
        "film_id",
        "title",
        "description",
        "release_year",
        "language_id",
        "rental_duration",
        "rental_rate",
        "length",
        "replacement_cost",
        "rating",
        "special_features",
        "fulltext",
        "last_update",
    }

    def process(self, source_df: pd.DataFrame, language_df: pd.DataFrame):
        required_columns = self.REQUIRED_COLUMNS
        missing_columns = required_columns - set(source_df.columns)
        if missing_columns:
            raise ValueError(
                f"Missing required source columns: {sorted(missing_columns)}"
            )

        if "language_id" not in language_df.columns:
            raise ValueError("Language reference DataFrame must contain language_id")

        # Preserve source values before transformation.
        df = source_df.copy().reset_index(drop=True)
        for column in sorted(required_columns):
            df[f"raw_{column}"] = S.to_string(df[column])

        # Normalize configured null-like values and whitespace.
        for column in [
            "film_id", "title", "description", "release_year", "language_id",
            "rental_duration", "rental_rate", "length", "replacement_cost",
            "rating", "special_features", "fulltext", "last_update",
        ]:
            df[f"{column}_clean"] = S.null_if_token(
                df[f"raw_{column}"], self.NULL_VALUES
            )

        # Safely cast numeric fields. Invalid strings become NULL.
        df["film_id"] = S.try_cast_int(df["film_id_clean"], 32)
        df["release_year"] = S.try_cast_int(df["release_year_clean"], 32)
        df["language_id"] = S.try_cast_int(df["language_id_clean"], 32)
        df["rental_duration"] = S.try_cast_int(df["rental_duration_clean"], 32)
        df["rental_rate"] = S.try_cast_decimal(df["rental_rate_clean"], 10, 2)
        df["length"] = S.try_cast_int(df["length_clean"], 32)
        df["replacement_cost"] = S.try_cast_decimal(df["replacement_cost_clean"], 10, 2)

        # Standardize title and optional descriptive fields.
        df["title"] = S.trim(df["title_clean"])
        df["description"] = df["description_clean"]
        df["fulltext"] = df["fulltext_clean"]

        # Standardize rating values.
        df["rating"] = S.upper(S.trim(df["rating_clean"]))

        # Normalize special_features (comma-separated source field).
        tokens = df["special_features_clean"].map(
            lambda v: None if S.isnull(v) else str(v).split(",")
        )
        normalized = tokens.map(
            lambda toks: None if S.isnull(toks) else [
                self.FEATURE_MAP.get(t.strip(" ").upper()) for t in toks
            ]
        )
        df["_has_invalid_feature"] = normalized.map(
            lambda feats: False if S.isnull(feats) else any(f is None for f in feats)
        )
        df["special_features"] = normalized.map(
            lambda feats: None if S.isnull(feats)
            else ", ".join(sorted(set(f for f in feats if f is not None)))
        )

        # Parse last_update using the supported formats.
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

        # Valid Language Silver reference set.
        valid_languages = S.reference_ids(
            language_df, "language_id", bits=32, positive_only=False
        )
        language_exists = S.in_set(df["language_id"], valid_languages)

        # Collect all hard validation errors for each source row.
        rating_ok = df["rating"].isin(self.VALID_RATINGS)
        length_supplied = df["length_clean"].notna()
        df["rejection_reason"] = S.concat_ws(
            "|",
            S.when_text(S.invalid_id(df["film_id"]), "INVALID_FILM_ID"),
            S.when_text(
                df["title"].isna() | (S.length(S.trim(df["title"])) == 0),
                "MISSING_OR_INVALID_TITLE",
            ),
            S.when_text(
                df["release_year"].isna()
                | S.as_bool(df["release_year"] < self.MIN_RELEASE_YEAR)
                | S.as_bool(df["release_year"] > self.MAX_RELEASE_YEAR),
                "INVALID_RELEASE_YEAR",
            ),
            S.when_text(S.invalid_id(df["language_id"]), "INVALID_LANGUAGE_ID"),
            S.when_text(
                S.positive_id(df["language_id"]) & ~language_exists,
                "INVALID_LANGUAGE_REFERENCE",
            ),
            S.when_text(S.invalid_id(df["rental_duration"]), "INVALID_RENTAL_DURATION"),
            S.when_text(
                df["rental_rate"].isna() | (df["rental_rate"].map(
                    lambda d: False if S.isnull(d) else d < 0)),
                "INVALID_RENTAL_RATE",
            ),
            S.when_text(
                length_supplied & S.invalid_id(df["length"]),
                "INVALID_LENGTH",
            ),
            S.when_text(
                df["replacement_cost"].isna() | (df["replacement_cost"].map(
                    lambda d: False if S.isnull(d) else d < 0)),
                "INVALID_REPLACEMENT_COST",
            ),
            S.when_text(df["rating"].isna() | ~rating_ok, "INVALID_RATING"),
            S.when_text(df["_has_invalid_feature"], "INVALID_SPECIAL_FEATURE"),
        )

        base_valid = S.subset(df, df["rejection_reason"] == "")
        base_rejected = S.subset(df, df["rejection_reason"] != "")

        # Detect duplicate film IDs with conflicting titles.
        group = S.group_ids(base_valid, ["film_id"])
        title_conflict = S.group_nunique(group, base_valid["title"]) > 1

        title_conflict_rejected = S.subset(base_valid, title_conflict)
        title_conflict_rejected["rejection_reason"] = \
            "UNRESOLVED_DUPLICATE_TITLE_CONFLICT"

        non_title_conflicts = S.subset(base_valid, ~title_conflict)

        # Duplicate IDs with conflicting core business attributes.
        core_columns = [
            "title", "release_year", "language_id", "rental_duration",
            "rental_rate", "length", "replacement_cost", "rating",
        ]
        group = S.group_ids(non_title_conflicts, ["film_id"])
        core_conflict = S.distinct_combinations(
            non_title_conflicts, group, core_columns
        ) > 1

        core_conflict_rejected = S.subset(non_title_conflicts, core_conflict)
        core_conflict_rejected["rejection_reason"] = \
            "UNRESOLVED_DUPLICATE_CORE_ATTRIBUTE_CONFLICT"

        non_conflicting = S.subset(non_title_conflicts, ~core_conflict)

        # Keep one deterministic row for each remaining film_id.
        rank = S.row_number(
            non_conflicting,
            ["film_id"],
            [
                (non_conflicting["raw_description"], True, False),
                (non_conflicting["raw_special_features"], True, False),
                (non_conflicting["raw_fulltext"], True, False),
                (non_conflicting["raw_last_update"], True, False),
            ],
        )

        duplicate_rejected = S.subset(non_conflicting, rank > 1)
        duplicate_rejected["rejection_reason"] = \
            "DUPLICATE_RECORD_OR_OPTIONAL_FIELD_VARIANT"

        output_columns = [
            "film_id", "title", "description", "release_year", "language_id",
            "rental_duration", "rental_rate", "length", "replacement_cost",
            "rating", "special_features", "fulltext", "last_update",
            "last_update_quality",
            *[f"raw_{column}" for column in sorted(required_columns)],
        ]

        valid_df = S.subset(non_conflicting, rank == 1)[output_columns]

        rejected_df = S.union_by_name(
            base_rejected[output_columns + ["rejection_reason"]],
            title_conflict_rejected[output_columns + ["rejection_reason"]],
            core_conflict_rejected[output_columns + ["rejection_reason"]],
            duplicate_rejected[output_columns + ["rejection_reason"]],
        )

        return valid_df, rejected_df
