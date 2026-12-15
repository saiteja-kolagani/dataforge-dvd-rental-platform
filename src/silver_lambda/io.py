"""S3 / Parquet / CSV helpers for the Silver Lambda."""

from __future__ import annotations

import csv
import io
import uuid
from datetime import date
from decimal import Decimal

import boto3
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from silver_lambda import sparklike as S

# Tables whose integer columns are Spark INT (32 bit). All others are BIGINT.
INT32_TABLES = {
    "country", "language", "category", "actor", "city",
    "address", "store", "staff", "film",
}

# Spark DECIMAL columns: name -> (precision, scale)
DECIMAL_COLUMNS = {
    "rental_rate": (10, 2),
    "replacement_cost": (10, 2),
    "amount": (18, 2),
}

_s3 = None


def s3_client():
    global _s3
    if _s3 is None:
        _s3 = boto3.client("s3")
    return _s3


# --------------------------------------------------------------------------
# Bronze CSV
# --------------------------------------------------------------------------

def read_bronze_csv(bucket: str, key: str) -> pd.DataFrame:
    """
    Read a CSV as all-string columns, like
    ``spark.read.option("header","true").option("inferSchema","false").csv``:
    empty fields become NULL, whitespace is preserved, short rows are padded
    and over-long rows truncated (Spark PERMISSIVE mode).
    """
    body = s3_client().get_object(Bucket=bucket, Key=key)["Body"].read()
    return parse_csv_bytes(body)


def parse_csv_bytes(body: bytes) -> pd.DataFrame:
    text = io.StringIO(body.decode("utf-8"), newline="")
    reader = csv.reader(text)
    try:
        header = next(reader)
    except StopIteration:
        return pd.DataFrame()
    width = len(header)
    rows = []
    for row in reader:
        if not row:               # Spark skips blank lines
            continue
        row = row[:width] + [""] * (width - len(row))
        rows.append([None if v == "" else v for v in row])
    return pd.DataFrame(rows, columns=header, dtype=object)


# --------------------------------------------------------------------------
# Parquet output
# --------------------------------------------------------------------------

def _to_arrow_array(series: pd.Series, column: str, int_type) -> pa.Array:
    if column in DECIMAL_COLUMNS:
        p, s = DECIMAL_COLUMNS[column]
        values = [None if S.isnull(v) else Decimal(v) for v in series]
        return pa.array(values, type=pa.decimal128(p, s))

    dtype = series.dtype
    if str(dtype).startswith("datetime64"):
        arr = pa.array(
            series.to_numpy(dtype="datetime64[us]"), type=pa.timestamp("us"),
            from_pandas=True,
        )
        # naive values are UTC (Glue sessions run in UTC)
        return arr.cast(pa.timestamp("us", tz="UTC"))
    if str(dtype) in ("Int64", "int64"):
        return pa.array(series.astype("Int64"), type=int_type, from_pandas=True)
    if str(dtype) in ("boolean", "bool"):
        return pa.array(series.astype("boolean"), type=pa.bool_(), from_pandas=True)

    # object columns: strings (the only object columns left are text)
    return pa.array(
        [None if S.isnull(v) else str(v) for v in series], type=pa.string()
    )


def to_arrow_table(
    df: pd.DataFrame, table_name: str, batch_id: str, ingestion_date: str
) -> pa.Table:
    int_type = pa.int32() if table_name in INT32_TABLES else pa.int64()
    arrays, names = [], []
    for column in df.columns:
        arrays.append(_to_arrow_array(df[column], column, int_type))
        names.append(column)

    n = len(df)
    arrays.append(pa.array([batch_id] * n, type=pa.string()))
    names.append("batch_id")
    arrays.append(pa.array([date.fromisoformat(ingestion_date)] * n, type=pa.date32()))
    names.append("ingestion_date")
    return pa.Table.from_arrays(arrays, names=names)


def write_output(
    df: pd.DataFrame,
    bucket: str,
    layer: str,
    table_name: str,
    batch_id: str,
    ingestion_date: str,
) -> str:
    """
    Replace the current batch's output "directory"
    (``<layer>/<table>/ingestion_date=.../batch_id=...``) with one Parquet
    file.  Equivalent to Spark's ``mode("overwrite").parquet(path)``: other
    batches are never touched.  The new file is written first and stale
    objects removed afterwards, so a failed write never leaves the batch
    empty.
    """
    prefix = (
        f"{layer}/{table_name}/ingestion_date={ingestion_date}/"
        f"batch_id={batch_id}/"
    )
    table = to_arrow_table(df, table_name, batch_id, ingestion_date)

    buffer = io.BytesIO()
    pq.write_table(table, buffer, compression="snappy")
    new_key = f"{prefix}part-00000-{uuid.uuid4()}.snappy.parquet"
    client = s3_client()
    client.put_object(Bucket=bucket, Key=new_key, Body=buffer.getvalue())

    # remove stale objects from a previous run of the same batch
    stale = []
    paginator = client.get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
        stale += [
            {"Key": o["Key"]} for o in page.get("Contents", [])
            if o["Key"] != new_key
        ]
    for i in range(0, len(stale), 1000):
        client.delete_objects(
            Bucket=bucket, Delete={"Objects": stale[i:i + 1000], "Quiet": True}
        )

    client.put_object(Bucket=bucket, Key=f"{prefix}_SUCCESS", Body=b"")
    return f"s3://{bucket}/{prefix.rstrip('/')}"
