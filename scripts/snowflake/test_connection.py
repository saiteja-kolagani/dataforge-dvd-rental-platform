from src.utils.snowflake_client import SnowflakeClient

client = SnowflakeClient()

try:
    connection = client.connect()

    with connection.cursor() as cursor:
        cursor.execute("""
            SELECT
                CURRENT_USER(),
                CURRENT_ROLE(),
                CURRENT_DATABASE(),
                CURRENT_SCHEMA()
        """)

        print(cursor.fetchone())

finally:
    client.close()