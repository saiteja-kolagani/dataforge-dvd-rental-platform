"""
Helpers that reproduce the Spark SQL semantics the Silver processors rely on.

The original Glue job was written in PySpark.  Pandas behaves differently in
a number of small but important ways (null handling, ``trim``, ``initcap``,
``try_cast``, strict timestamp parsing, ``concat_ws``, window ordering ...).
Every function here mirrors the Spark 3.5 behaviour that the original
processors depend on, so the processor code can stay a line-for-line port of
the original logic.

Conventions used for in-memory columns
--------------------------------------
* strings     -> object dtype, ``None`` / NaN for NULL
* integers    -> pandas nullable ``Int64``
* booleans    -> pandas nullable ``boolean``
* timestamps  -> ``datetime64[us]`` (NaT for NULL; naive, interpreted as UTC)
* decimals    -> object dtype holding ``decimal.Decimal`` (None for NULL)
"""

from __future__ import annotations

import re
from datetime import datetime
from decimal import Decimal, InvalidOperation, ROUND_HALF_UP
from functools import lru_cache
from typing import Callable, Iterable, Sequence

import numpy as np
import pandas as pd

# --------------------------------------------------------------------------
# Null helpers
# --------------------------------------------------------------------------


def isnull(value) -> bool:
    """True for None / NaN / pd.NA / NaT."""
    if value is None or value is pd.NA or value is pd.NaT:
        return True
    return isinstance(value, float) and value != value


def _map(series: pd.Series, fn: Callable) -> pd.Series:
    """Apply ``fn`` to non-null values; NULL stays NULL (as ``None``)."""
    return pd.Series(
        [None if isnull(v) else fn(v) for v in series],
        index=series.index,
        dtype=object,
    )


def as_bool(series) -> pd.Series:
    """SQL three-valued boolean -> definite bool (NULL counts as False)."""
    if isinstance(series, pd.Series):
        return series.fillna(False).astype(bool)
    return pd.Series(series).fillna(False).astype(bool)


# --------------------------------------------------------------------------
# String functions
# --------------------------------------------------------------------------

# Spark's trim() removes ONLY the ASCII space character (U+0020),
# not tabs / newlines.
def trim(series: pd.Series) -> pd.Series:
    return _map(series, lambda v: str(v).strip(" "))


def upper(series: pd.Series) -> pd.Series:
    return _map(series, lambda v: str(v).upper())


def lower(series: pd.Series) -> pd.Series:
    return _map(series, lambda v: str(v).lower())


def length(series: pd.Series) -> pd.Series:
    """Character length (NULL stays NULL -> returned as NaN)."""
    return pd.Series(
        [np.nan if isnull(v) else len(str(v)) for v in series],
        index=series.index,
        dtype="float64",
    )


def _initcap_value(value: str) -> str:
    # Spark: lower-case everything, then upper-case the first letter of every
    # word.  Words are delimited by the space character ONLY
    # (so "o'brien" -> "O'brien", "mary-ann" -> "Mary-ann").
    value = value.lower()
    out = []
    for i, ch in enumerate(value):
        if i == 0 or value[i - 1] == " ":
            up = ch.upper()
            out.append(up if len(up) == 1 else ch)
        else:
            out.append(ch)
    return "".join(out)


def initcap(series: pd.Series) -> pd.Series:
    return _map(series, lambda v: _initcap_value(str(v)))


def null_if_token(series: pd.Series, tokens: Iterable[str]) -> pd.Series:
    """
    ``when(upper(trim(x)).isin(tokens), NULL).otherwise(trim(x))``
    NULL input stays NULL.
    """
    token_set = set(tokens)

    def fn(v):
        t = str(v).strip(" ")
        return None if t.upper() in token_set else t

    return _map(series, fn)


def is_missing_raw(series: pd.Series, tokens: Iterable[str]) -> pd.Series:
    """``isNull | upper(trim(x)).isin(tokens)`` -> definite bool Series."""
    token_set = set(tokens)
    return pd.Series(
        [
            True if isnull(v) else str(v).strip(" ").upper() in token_set
            for v in series
        ],
        index=series.index,
        dtype=bool,
    )


def rlike(series: pd.Series, pattern: str) -> pd.Series:
    """
    Spark ``rlike`` (Java ``Matcher.find``).  NULL input -> NULL, returned as
    a pandas nullable boolean so ``as_bool`` treats it as False.
    """
    regex = re.compile(pattern)
    return pd.Series(
        pd.array(
            [
                pd.NA if isnull(v) else bool(regex.search(str(v)))
                for v in series
            ],
            dtype="boolean",
        ),
        index=series.index,
    )


def regexp_replace(series: pd.Series, pattern: str, repl: str) -> pd.Series:
    regex = re.compile(pattern)
    return _map(series, lambda v: regex.sub(repl, str(v)))


def concat_ws(sep: str, *columns: pd.Series) -> pd.Series:
    """
    Spark ``concat_ws``: NULL parts are skipped, but EMPTY strings are kept
    (so ``concat_ws('|', '', 'X')`` is ``'|X'``).
    """
    n = len(columns[0])
    index = columns[0].index
    parts = [list(c) for c in columns]
    out = []
    for i in range(n):
        out.append(
            sep.join(str(p[i]) for p in parts if not isnull(p[i]))
        )
    return pd.Series(out, index=index, dtype=object)


def when_text(condition, text: str, index=None) -> pd.Series:
    """``F.when(cond, text)`` with no otherwise -> text or NULL."""
    cond = as_bool(condition) if isinstance(condition, pd.Series) else condition
    return pd.Series(
        np.where(cond.to_numpy(dtype=bool), text, None),
        index=cond.index,
        dtype=object,
    )


def const(index, value) -> pd.Series:
    return pd.Series([value] * len(index), index=index, dtype=object)


def to_string(series: pd.Series) -> pd.Series:
    """``col.cast('string')``."""
    return _map(series, str)


def select(index, cases, default=None) -> pd.Series:
    """
    ``F.when(c1, v1).when(c2, v2)...otherwise(default)`` for scalar values.
    The first matching case wins; NULL conditions count as False.
    """
    out = np.full(len(index), default, dtype=object)
    assigned = np.zeros(len(index), dtype=bool)
    for condition, value in cases:
        mask = as_bool(condition).to_numpy(dtype=bool) & ~assigned
        out[mask] = value
        assigned |= mask
    return pd.Series(out, index=index, dtype=object)


def subset(df: pd.DataFrame, mask) -> pd.DataFrame:
    """``df.filter(mask)`` with a fresh RangeIndex."""
    mask = as_bool(pd.Series(mask, index=df.index)) \
        if not isinstance(mask, pd.Series) else as_bool(mask)
    return df.loc[mask.to_numpy(dtype=bool)].reset_index(drop=True)


# --------------------------------------------------------------------------
# Numeric casts
# --------------------------------------------------------------------------

# Spark's UTF8String.trimAll(): strips every char <= ' ' plus Unicode
# whitespace (but not the non-breaking space).
_TRIM_ALL = "".join(chr(i) for i in range(0x21)) + (
    "        "
    "      　"
)

_INT_RE = re.compile(r"[+-]?[0-9]+")
_DEC_RE = re.compile(r"[+-]?(?:\d+\.?\d*|\.\d+)(?:[eE][+-]?\d+)?")


def try_cast_int(series: pd.Series, bits: int = 32) -> pd.Series:
    """
    ``try_cast(x AS INT)`` / ``AS BIGINT``.

    Spark's try_cast follows ANSI rules: surrounding whitespace is ignored,
    an optional sign is allowed, decimals ("12.0", "1.5") are NOT allowed and
    overflow returns NULL.
    """
    lo, hi = -(2 ** (bits - 1)), 2 ** (bits - 1) - 1

    def fn(v):
        t = str(v).strip(_TRIM_ALL)
        if _INT_RE.fullmatch(t):
            n = int(t)
            if lo <= n <= hi:
                return n
        return None

    values = [None if isnull(v) else fn(v) for v in series]
    return pd.Series(pd.array(values, dtype="Int64"), index=series.index)


def digits_to_int(series: pd.Series, bits: int = 32) -> pd.Series:
    """
    ``when(col.rlike('^[0-9]+$'), col.cast('int'))`` - used by the
    Country / Language / Category processors.  Non-ANSI cast: overflow -> NULL.
    """
    lo, hi = -(2 ** (bits - 1)), 2 ** (bits - 1) - 1
    regex = re.compile(r"^[0-9]+$")

    def fn(v):
        s = str(v)
        if regex.search(s):
            n = int(s.strip(_TRIM_ALL))
            if lo <= n <= hi:
                return n
        return None

    values = [None if isnull(v) else fn(v) for v in series]
    return pd.Series(pd.array(values, dtype="Int64"), index=series.index)


def try_cast_decimal(
    series: pd.Series, precision: int, scale: int
) -> pd.Series:
    """
    ``try_cast(x AS DECIMAL(p, s))``: HALF_UP rounding to ``scale`` and NULL
    when the value does not fit in ``precision`` digits.
    """
    quantum = Decimal(1).scaleb(-scale)
    limit = Decimal(10) ** (precision - scale)

    def fn(v):
        t = str(v).strip(_TRIM_ALL)
        if not _DEC_RE.fullmatch(t):
            return None
        try:
            q = Decimal(t).quantize(quantum, rounding=ROUND_HALF_UP)
        except InvalidOperation:
            return None
        if abs(q) >= limit:
            return None
        return q + 0 if q != 0 else Decimal(0).quantize(quantum)

    return _map(series, fn)


def decimal_to_string(series: pd.Series, scale: int) -> pd.Series:
    """``cast(decimal as string)`` -> fixed-scale text like '12.500000'."""
    quantum = Decimal(1).scaleb(-scale)
    return _map(series, lambda d: format(d.quantize(quantum), "f"))


# --------------------------------------------------------------------------
# Timestamp parsing  (try_to_timestamp with Java/Spark datetime patterns)
# --------------------------------------------------------------------------

_MONTHS = {
    name.lower(): number
    for number, name in enumerate(
        [
            "Jan", "Feb", "Mar", "Apr", "May", "Jun",
            "Jul", "Aug", "Sep", "Oct", "Nov", "Dec",
        ],
        start=1,
    )
}

_TOKEN_REGEX = {
    "yyyy": r"(?P<y>[0-9]{4})",
    "MMM": r"(?P<b>[A-Za-z]{3})",
    "MM": r"(?P<m>[0-9]{2})",
    "dd": r"(?P<d>[0-9]{2})",
    "HH": r"(?P<H>[0-9]{2})",
    "mm": r"(?P<M>[0-9]{2})",
    "ss": r"(?P<S>[0-9]{2})",
}


@lru_cache(maxsize=None)
def _compile_format(fmt: str) -> re.Pattern:
    pieces = []
    for token in re.findall(r"yyyy|MMM|MM|dd|HH|mm|ss|.", fmt):
        if token in _TOKEN_REGEX:
            pieces.append(_TOKEN_REGEX[token])
        else:
            if token.isalpha():
                raise ValueError(f"Unsupported datetime pattern letter: {token}")
            pieces.append(re.escape(token))
    return re.compile("".join(pieces))


def _parse_one(value: str, formats: Sequence[str]):
    for fmt in formats:
        match = _compile_format(fmt).fullmatch(value)
        if not match:
            continue
        parts = match.groupdict()
        try:
            if "b" in parts:
                month = _MONTHS.get(parts["b"].lower())
                if month is None:
                    continue
            else:
                month = int(parts["m"])
            return datetime(
                int(parts["y"]),
                month,
                int(parts["d"]),
                int(parts.get("H") or 0),
                int(parts.get("M") or 0),
                int(parts.get("S") or 0),
            )
        except ValueError:
            # Strict resolver: e.g. 2021-02-30, hour 24, minute 61 -> NULL
            continue
    return None


def parse_timestamp(series: pd.Series, formats: Sequence[str]) -> pd.Series:
    """
    ``coalesce(try_to_timestamp(col, fmt) for fmt in formats)``.

    Matches Spark's strict (non-lenient) parser: the whole string must match
    the pattern, fields are fixed width, month names are English and
    case-insensitive, and impossible dates return NULL.
    """
    values = [
        None if isnull(v) else _parse_one(str(v), formats) for v in series
    ]
    return pd.Series(
        pd.array(values, dtype="datetime64[us]"), index=series.index
    )


# --------------------------------------------------------------------------
# Grouping / window helpers
# --------------------------------------------------------------------------


def group_ids(df: pd.DataFrame, columns: Sequence[str]) -> pd.Series:
    """
    Integer id per distinct combination of ``columns``.  NULLs are treated as
    a regular value (Spark window partitions and struct equality both group
    NULLs together).
    """
    if len(df) == 0:
        return pd.Series([], index=df.index, dtype="int64")
    return df.groupby(list(columns), dropna=False, sort=False).ngroup()


def group_size(group_id: pd.Series) -> pd.Series:
    return group_id.groupby(group_id).transform("size")


def group_nunique(group_id: pd.Series, values: pd.Series) -> pd.Series:
    """``countDistinct(col)`` over each group - NULLs ignored."""
    if len(group_id) == 0:
        return pd.Series([], index=group_id.index, dtype="int64")
    return values.groupby(group_id).transform("nunique")


def group_sum(group_id: pd.Series, flags) -> pd.Series:
    if len(group_id) == 0:
        return pd.Series([], index=group_id.index, dtype="int64")
    return pd.Series(np.asarray(flags, dtype=int), index=group_id.index) \
        .groupby(group_id).transform("sum")


def distinct_combinations(
    df: pd.DataFrame, group_id: pd.Series, columns: Sequence[str]
) -> pd.Series:
    """
    ``countDistinct(struct(columns))`` / ``size(collect_set(struct(...)))``
    per group: number of distinct tuples, NULL being a regular value.
    """
    if len(df) == 0:
        return pd.Series([], index=df.index, dtype="int64")
    signature = group_ids(df, columns)
    return signature.groupby(group_id).transform("nunique")


Order = tuple  # (series, ascending: bool, nulls_last: bool)


def row_number(
    df: pd.DataFrame,
    partition_by: Sequence[str],
    order_by: Sequence[Order],
) -> pd.Series:
    """
    ``row_number().over(Window.partitionBy(...).orderBy(...))``.

    ``order_by`` is a list of ``(series, ascending, nulls_last)``.  The sort
    is stable so ties keep the source row order.
    """
    n = len(df)
    if n == 0:
        return pd.Series([], index=df.index, dtype="int64")

    frame = pd.DataFrame({"__pos": np.arange(n)}, index=df.index)
    for i, (series, _, _) in enumerate(order_by):
        frame[f"__o{i}"] = series.to_numpy() if hasattr(series, "to_numpy") \
            else series
    # Stable multi-key sort: apply keys from last to first.
    for i in reversed(range(len(order_by))):
        _, ascending, nulls_last = order_by[i]
        frame = frame.sort_values(
            f"__o{i}",
            ascending=ascending,
            na_position="last" if nulls_last else "first",
            kind="stable",
        )

    partition_id = group_ids(df, partition_by) if partition_by else \
        pd.Series(np.zeros(n, dtype=int), index=df.index)
    ordered_partition = partition_id.loc[frame.index]
    rank_in_order = ordered_partition.groupby(ordered_partition).cumcount() + 1
    result = pd.Series(rank_in_order.to_numpy(), index=frame.index)
    return result.loc[df.index]


def valid_first(quality: pd.Series) -> pd.Series:
    """``when(quality == 'VALID', 0).otherwise(1)`` ordering key."""
    return pd.Series(
        np.where(quality.to_numpy() == "VALID", 0, 1), index=quality.index
    )


# --------------------------------------------------------------------------
# Frame helpers
# --------------------------------------------------------------------------


def union_by_name(*frames: pd.DataFrame) -> pd.DataFrame:
    """
    ``unionByName(..., allowMissingColumns=True)``: columns are the union
    (left-most frame first); missing columns are filled with NULL while the
    column dtype of the first frame that has it is preserved.
    """
    columns: list = []
    dtypes: dict = {}
    for frame in frames:
        for column in frame.columns:
            if column not in dtypes:
                columns.append(column)
                dtypes[column] = frame[column].dtype

    parts = []
    for frame in frames:
        part = frame.copy()
        for column in columns:
            if column not in part.columns:
                part[column] = pd.Series(
                    index=part.index, dtype=dtypes[column]
                )
        parts.append(part[columns])

    return pd.concat(parts, ignore_index=True)


def reference_ids(
    reference_df: pd.DataFrame, key: str, bits: int = 64,
    positive_only: bool = True,
) -> set:
    """
    Distinct non-null (optionally > 0) ``try_cast(key AS BIGINT)`` values of a
    reference dataset.
    """
    if key not in reference_df.columns:
        raise ValueError(
            f"Reference dataset is missing required key column: {key}"
        )
    ids = try_cast_int(reference_df[key].astype(object), bits).dropna()
    if positive_only:
        ids = ids[ids > 0]
    return set(int(v) for v in ids)


def in_set(series: pd.Series, ids: set) -> pd.Series:
    """Left-join existence test (NULL keys never match)."""
    return pd.Series(
        [False if isnull(v) else int(v) in ids for v in series],
        index=series.index,
        dtype=bool,
    )


def invalid_id(series: pd.Series) -> pd.Series:
    """``col.isNull() | (col <= 0)`` as a definite bool Series."""
    return series.isna() | as_bool(series <= 0)


def positive_id(series: pd.Series) -> pd.Series:
    """``col.isNotNull() & (col > 0)`` as a definite bool Series."""
    return series.notna() & as_bool(series > 0)
