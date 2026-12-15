"""
DataForge Gold Transformation Lambda
Python 3.13 | Snowflake SILVER -> Pandas -> GOLD staging -> MERGE

This initial implementation performs a full-source snapshot/upsert on each run.
That is intentional for the small DVD Rental sample: it catches changes in joined
tables (for example ADDRESS changes that do not update CUSTOMER.LAST_UPDATE).
DynamoDB records successful execution metadata; it is not used to filter source rows.
"""

import os
import json
import base64
import logging
from datetime import datetime, date, timezone
from decimal import Decimal

import boto3
import pandas as pd
import snowflake.connector
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.backends import default_backend

logger = logging.getLogger()
logger.setLevel(logging.INFO)

REGION = os.environ.get("AWS_REGION", "ap-south-1")
SECRET_NAME = os.environ["SNOWFLAKE_SECRET_NAME"]
WATERMARK_TABLE = os.environ["DYNAMODB_TABLE_NAME"]
DATABASE = os.environ.get("SNOWFLAKE_DATABASE", "DATAFORGE_DVDRENTAL")
WAREHOUSE = os.environ.get("SNOWFLAKE_WAREHOUSE", "DATAFORGE_WH")
ROLE = os.environ.get("SNOWFLAKE_ROLE", "DATAFORGE_ROLE")
SILVER = os.environ.get("SILVER_SCHEMA", "SILVER")
GOLD = os.environ.get("GOLD_SCHEMA", "GOLD")

sm = boto3.client("secretsmanager", region_name=REGION)
ddb = boto3.resource("dynamodb", region_name=REGION).Table(WATERMARK_TABLE)


def first_value(obj, names, required=True):
    for name in names:
        value = obj.get(name)
        if value not in (None, ""):
            return value
    if required:
        raise ValueError(f"Secret is missing one of these fields: {names}")
    return None


def get_secret():
    response = sm.get_secret_value(SecretId=SECRET_NAME)
    if "SecretString" in response:
        return json.loads(response["SecretString"])
    return json.loads(base64.b64decode(response["SecretBinary"]))


def make_private_key(secret):
    pem = first_value(secret, [
        "private_key", "private_key_pem", "rsa_private_key",
        "snowflake_private_key"
    ])
    if isinstance(pem, str):
        pem = pem.replace("\\n", "\n").encode("utf-8")
    passphrase = first_value(secret, [
        "passphrase", "rsa_passphrase", "private_key_passphrase"
    ], required=False)
    if isinstance(passphrase, str):
        passphrase = passphrase.encode("utf-8") if passphrase else None
    key = serialization.load_pem_private_key(
        pem, password=passphrase, backend=default_backend()
    )
    return key.private_bytes(
        encoding=serialization.Encoding.DER,
        format=serialization.PrivateFormat.PKCS8,
        encryption_algorithm=serialization.NoEncryption()
    )


def snowflake_connection():
    secret = get_secret()
    return snowflake.connector.connect(
        account=first_value(secret, ["account", "account_identifier", "snowflake_account"]),
        user=first_value(secret, ["user", "username", "snowflake_user"]),
        private_key=make_private_key(secret),
        warehouse=WAREHOUSE,
        database=DATABASE,
        schema=SILVER,
        role=ROLE,
        login_timeout=30,
        network_timeout=60
    )


def table_name(schema, table):
    return f'"{DATABASE}"."{schema}"."{table}"'


def query_df(conn, sql):
    cur = conn.cursor()
    try:
        cur.execute(sql)
        rows = cur.fetchall()
        columns = [d[0].upper() for d in cur.description]
        return pd.DataFrame(rows, columns=columns)
    finally:
        cur.close()


def load_sources(conn):
    names = [
        "CUSTOMER", "ADDRESS", "CITY", "COUNTRY", "FILM",
        "LANGUAGE", "STORE", "RENTAL", "INVENTORY", "PAYMENT"
    ]
    data = {}
    for name in names:
        data[name] = query_df(conn, f"SELECT * FROM {table_name(SILVER, name)}")
        logger.info("Read %d rows from SILVER.%s", len(data[name]), name)
    return data


def lineage(output, source_frames, payment=False):
    output = output.copy()
    updates, dates, batches = [], [], []
    for frame in source_frames:
        if "LAST_UPDATE" in frame.columns:
            values = pd.to_datetime(frame["LAST_UPDATE"], errors="coerce").dropna()
            if not values.empty:
                updates.append(values.max())
        if "INGESTION_DATE" in frame.columns:
            values = pd.to_datetime(frame["INGESTION_DATE"], errors="coerce").dropna()
            if not values.empty:
                dates.append(values.max().date())
        if "BATCH_ID" in frame.columns:
            values = frame["BATCH_ID"].dropna().astype(str)
            if not values.empty:
                batches.append(values.iloc[-1])
    output["LAST_UPDATE"] = None if payment or not updates else max(updates)
    output["SOURCE_INGESTION_DATE"] = max(dates) if dates else None
    output["SOURCE_BATCH_ID"] = batches[-1] if batches else None
    return output


def transform_customer(t):
    c = t["CUSTOMER"].merge(t["ADDRESS"], on="ADDRESS_ID", how="left")
    c = c.merge(t["CITY"], on="CITY_ID", how="left", suffixes=("", "_CITY"))
    c = c.merge(t["COUNTRY"], on="COUNTRY_ID", how="left", suffixes=("", "_COUNTRY"))
    out = pd.DataFrame({
        "CUSTOMER_ID": c["CUSTOMER_ID"], "FIRST_NAME": c["FIRST_NAME"],
        "LAST_NAME": c["LAST_NAME"], "EMAIL": c["EMAIL"], "ACTIVE": c["ACTIVE"],
        "CREATE_DATE": c["CREATE_DATE"], "ADDRESS": c["ADDRESS"],
        "ADDRESS2": c["ADDRESS2"], "DISTRICT": c["DISTRICT"],
        "CITY": c["CITY"], "COUNTRY": c["COUNTRY"],
        "POSTAL_CODE": c["POSTAL_CODE"], "PHONE": c["PHONE"]
    })
    return lineage(out, [t["CUSTOMER"], t["ADDRESS"], t["CITY"], t["COUNTRY"]])


def transform_film(t):
    f = t["FILM"].merge(
        t["LANGUAGE"][["LANGUAGE_ID", "NAME"]], on="LANGUAGE_ID", how="left"
    )
    out = pd.DataFrame({
        "FILM_ID": f["FILM_ID"], "TITLE": f["TITLE"],
        "DESCRIPTION": f["DESCRIPTION"], "RELEASE_YEAR": f["RELEASE_YEAR"],
        "LANGUAGE_ID": f["LANGUAGE_ID"], "LANGUAGE_NAME": f["NAME"],
        "RENTAL_DURATION": f["RENTAL_DURATION"], "RENTAL_RATE": f["RENTAL_RATE"],
        "LENGTH": f["LENGTH"], "REPLACEMENT_COST": f["REPLACEMENT_COST"],
        "RATING": f["RATING"], "SPECIAL_FEATURES": f["SPECIAL_FEATURES"]
    })
    return lineage(out, [t["FILM"], t["LANGUAGE"]])


def transform_store(t):
    s = t["STORE"].merge(t["ADDRESS"], on="ADDRESS_ID", how="left")
    s = s.merge(t["CITY"], on="CITY_ID", how="left", suffixes=("", "_CITY"))
    s = s.merge(t["COUNTRY"], on="COUNTRY_ID", how="left", suffixes=("", "_COUNTRY"))
    out = pd.DataFrame({
        "STORE_ID": s["STORE_ID"], "MANAGER_STAFF_ID": s["MANAGER_STAFF_ID"],
        "ADDRESS": s["ADDRESS"], "ADDRESS2": s["ADDRESS2"],
        "DISTRICT": s["DISTRICT"], "CITY": s["CITY"], "COUNTRY": s["COUNTRY"],
        "POSTAL_CODE": s["POSTAL_CODE"], "PHONE": s["PHONE"]
    })
    return lineage(out, [t["STORE"], t["ADDRESS"], t["CITY"], t["COUNTRY"]])


def transform_rental(t):
    r = t["RENTAL"].merge(
        t["INVENTORY"][["INVENTORY_ID", "FILM_ID", "STORE_ID"]],
        on="INVENTORY_ID", how="left", suffixes=("", "_INV")
    )
    out = pd.DataFrame({
        "RENTAL_ID": r["RENTAL_ID"], "RENTAL_DATE": r["RENTAL_DATE"],
        "INVENTORY_ID": r["INVENTORY_ID"], "FILM_ID": r["FILM_ID"],
        "STORE_ID": r["STORE_ID"], "CUSTOMER_ID": r["CUSTOMER_ID"],
        "STAFF_ID": r["STAFF_ID"], "RETURN_DATE": r["RETURN_DATE"]
    })
    return lineage(out, [t["RENTAL"], t["INVENTORY"]])


def transform_payment(t):
    p = t["PAYMENT"]
    out = pd.DataFrame({
        "PAYMENT_ID": p["PAYMENT_ID"], "CUSTOMER_ID": p["CUSTOMER_ID"],
        "STAFF_ID": p["STAFF_ID"], "RENTAL_ID": p["RENTAL_ID"],
        "AMOUNT": p["AMOUNT"], "PAYMENT_DATE": p["PAYMENT_DATE"],
        "SOURCE_INGESTION_DATE": pd.to_datetime(
            p["INGESTION_DATE"], errors="coerce"
        ).dt.date,
        "SOURCE_BATCH_ID": p["BATCH_ID"],
        "LAST_UPDATE": None
    })
    return out


TARGETS = [
    ("DIM_CUSTOMER", "STG_DIM_CUSTOMER", "CUSTOMER_ID", transform_customer),
    ("DIM_FILM", "STG_DIM_FILM", "FILM_ID", transform_film),
    ("DIM_STORE", "STG_DIM_STORE", "STORE_ID", transform_store),
    ("FACT_RENTAL", "STG_FACT_RENTAL", "RENTAL_ID", transform_rental),
    ("FACT_PAYMENT", "STG_FACT_PAYMENT", "PAYMENT_ID", transform_payment)
]


def literal(value):
    if value is None or value is pd.NaT:
        return "NULL"
    try:
        if pd.isna(value):
            return "NULL"
    except (TypeError, ValueError):
        pass
    if isinstance(value, pd.Timestamp):
        value = value.to_pydatetime()
    if isinstance(value, datetime):
        return "'" + value.strftime("%Y-%m-%d %H:%M:%S.%f") + "'"
    if isinstance(value, date):
        return "'" + value.isoformat() + "'"
    if isinstance(value, bool):
        return "TRUE" if value else "FALSE"
    if isinstance(value, (int, float, Decimal)):
        return str(value)
    return "'" + str(value).replace("'", "''") + "'"


def stage_and_merge(conn, target, stage, key, frame):
    frame = frame.dropna(subset=[key]).copy()
    if "LAST_UPDATE" in frame.columns:
        frame = frame.sort_values("LAST_UPDATE", na_position="first")
    frame = frame.drop_duplicates(subset=[key], keep="last")

    cols_df = query_df(conn, f"""
        SELECT COLUMN_NAME
        FROM "{DATABASE}".INFORMATION_SCHEMA.COLUMNS
        WHERE TABLE_SCHEMA = '{GOLD}' AND TABLE_NAME = '{stage}'
        ORDER BY ORDINAL_POSITION
    """)
    cols = cols_df["COLUMN_NAME"].tolist()
    cols = [c for c in cols if c != "GOLD_UPDATED_AT"]
    frame = frame.reindex(columns=cols)

    cur = conn.cursor()
    try:
        cur.execute(f"TRUNCATE TABLE {table_name(GOLD, stage)}")
        names_sql = ", ".join(f'"{c}"' for c in cols)
        values_rows = []
        for row in frame.itertuples(index=False, name=None):
            values_rows.append("(" + ", ".join(literal(v) for v in row) + ")")
        for start in range(0, len(values_rows), 200):
            chunk = ",\n".join(values_rows[start:start + 200])
            cur.execute(
                f"INSERT INTO {table_name(GOLD, stage)} ({names_sql}) "
                f"SELECT * FROM VALUES {chunk}"
            )

        compare_cols = [c for c in cols if c != key]
        condition = " OR ".join(
            f'(T."{c}" IS DISTINCT FROM S."{c}")' for c in compare_cols
        ) or "FALSE"
        updates = ", ".join(
            [f'T."{c}" = S."{c}"' for c in compare_cols] +
            ['T."GOLD_UPDATED_AT" = CURRENT_TIMESTAMP()']
        )
        insert_cols = ", ".join(f'"{c}"' for c in cols)
        insert_vals = ", ".join(f'S."{c}"' for c in cols)
        cur.execute(f"""
            MERGE INTO {table_name(GOLD, target)} T
            USING {table_name(GOLD, stage)} S
            ON T."{key}" = S."{key}"
            WHEN MATCHED AND ({condition}) THEN UPDATE SET {updates}
            WHEN NOT MATCHED THEN INSERT ({insert_cols}) VALUES ({insert_vals})
        """)
        return len(frame), cur.rowcount
    finally:
        cur.close()


def set_watermark(target, status, count=None, merge_count=None, error=None):
    now = datetime.now(timezone.utc).isoformat()
    if status == "SUCCESS":
        ddb.update_item(
            Key={"TARGET_TABLE": target},
            UpdateExpression=(
                "SET LAST_WATERMARK=:wm, LAST_BATCH_ID=:batch, #s=:status, "
                "LAST_SUCCESS_TIMESTAMP=:success, RECORDS_PROCESSED=:cnt, "
                "MERGE_ROWCOUNT=:m"
            ),
            ExpressionAttributeNames={"#s": "STATUS"},
            ExpressionAttributeValues={
                ":wm": now, ":batch": "FULL_SNAPSHOT", ":status": status,
                ":success": now, ":cnt": count, ":m": merge_count
            }
        )
    else:
        ddb.update_item(
            Key={"TARGET_TABLE": target},
            UpdateExpression="SET #s=:status, ERROR_MESSAGE=:error",
            ExpressionAttributeNames={"#s": "STATUS"},
            ExpressionAttributeValues={
                ":status": "FAILED", ":error": str(error)[:1000]
            }
        )


def lambda_handler(event, context):
    logger.info("Starting Gold run. request_id=%s", context.aws_request_id)
    conn = None
    outcomes = []
    try:
        conn = snowflake_connection()
        cur = conn.cursor()
        try:
            cur.execute(f'USE WAREHOUSE "{WAREHOUSE}"')
            cur.execute(f'USE DATABASE "{DATABASE}"')
        finally:
            cur.close()

        sources = load_sources(conn)

        for target, stage, key, transform in TARGETS:
            try:
                logger.info("Processing %s", target)
                result = transform(sources)
                count, merge_count = stage_and_merge(
                    conn, target, stage, key, result
                )
                conn.commit()
                set_watermark(target, "SUCCESS", count, merge_count)
                outcomes.append({
                    "target": target, "status": "SUCCESS",
                    "source_rows": count, "merge_rowcount": merge_count
                })
            except Exception as exc:
                conn.rollback()
                logger.exception("Failed processing %s", target)
                try:
                    set_watermark(target, "FAILED", error=exc)
                except Exception:
                    logger.exception("Failed to write failure watermark for %s", target)
                outcomes.append({
                    "target": target, "status": "FAILED", "error": str(exc)[:500]
                })

        failures = [x for x in outcomes if x["status"] == "FAILED"]
        response = {
            "status": "PARTIAL_FAILURE" if failures else "SUCCESS",
            "targets": outcomes
        }
        if failures:
            raise RuntimeError(json.dumps(response, default=str))
        return response
    finally:
        if conn is not None:
            conn.close()
