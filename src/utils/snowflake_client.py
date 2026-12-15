
import snowflake.connector

from pathlib import Path
from cryptography.hazmat.primitives import serialization

from src.config.settings import (
    SNOWFLAKE_ACCOUNT,
    SNOWFLAKE_USER,
    SNOWFLAKE_PRIVATE_KEY_PATH,
    SNOWFLAKE_PRIVATE_KEY_PASSPHRASE,
    SNOWFLAKE_WAREHOUSE,
    SNOWFLAKE_DATABASE,
    SNOWFLAKE_SCHEMA,
    SNOWFLAKE_ROLE,
)

from src.utils.setup_logger import logger


class SnowflakeClient:
    """Manages Snowflake connectivity using RSA key-pair authentication."""

    def __init__(self):
        self.connection = None

    def connect(
        self,
        private_key_pem: str = None,
        private_key_passphrase: str = None,
        connection_settings: dict = None,
    ):
        """
        Establish Snowflake connection.

        Supports:
        1. Local authentication using a private key file and .env settings.
        2. AWS Lambda authentication using PEM content and settings
           retrieved from AWS Secrets Manager.
        """

        if self.connection is not None and not self.connection.is_closed():
            return self.connection

        try:
            # Use supplied settings for Lambda.
            # Fall back to .env settings for local execution.
            connection_settings = connection_settings or {}

            account = connection_settings.get(
                "account", SNOWFLAKE_ACCOUNT
            )

            user = connection_settings.get(
                "user", SNOWFLAKE_USER
            )

            warehouse = connection_settings.get(
                "warehouse", SNOWFLAKE_WAREHOUSE
            )

            database = connection_settings.get(
                "database", SNOWFLAKE_DATABASE
            )

            schema = connection_settings.get(
                "schema", SNOWFLAKE_SCHEMA
            )

            role = connection_settings.get(
                "role", SNOWFLAKE_ROLE
            )

            # Validate required connection settings.
            required_settings = {
                "account": account,
                "user": user,
                "warehouse": warehouse,
                "database": database,
                "schema": schema,
                "role": role,
            }

            missing_settings = [
                name
                for name, value in required_settings.items()
                if not value
            ]

            if missing_settings:
                raise ValueError(
                    "Missing Snowflake settings: "
                    + ", ".join(missing_settings)
                )

            # --------------------------------------------------
            # AWS Lambda: Authenticate using PEM content.
            # --------------------------------------------------
            if private_key_pem is not None:

                if not private_key_passphrase:
                    raise ValueError(
                        "Private key passphrase is required "
                        "for PEM authentication."
                    )

                private_key = serialization.load_pem_private_key(
                    private_key_pem.encode("utf-8"),
                    password=private_key_passphrase.encode("utf-8"),
                )

                private_key_der = private_key.private_bytes(
                    encoding=serialization.Encoding.DER,
                    format=serialization.PrivateFormat.PKCS8,
                    encryption_algorithm=serialization.NoEncryption(),
                )

                self.connection = snowflake.connector.connect(
                    account=account,
                    user=user,
                    private_key=private_key_der,
                    warehouse=warehouse,
                    database=database,
                    schema=schema,
                    role=role,
                    login_timeout=30,
                    network_timeout=60,
                    client_session_keep_alive=False,
                )

            # --------------------------------------------------
            # Local: Authenticate using private key file.
            # --------------------------------------------------
            else:

                if not SNOWFLAKE_PRIVATE_KEY_PATH:
                    raise ValueError(
                        "SNOWFLAKE_PRIVATE_KEY_PATH is required "
                        "for local authentication."
                    )

                if not SNOWFLAKE_PRIVATE_KEY_PASSPHRASE:
                    raise ValueError(
                        "SNOWFLAKE_PRIVATE_KEY_PASSPHRASE is required."
                    )

                key_path = Path(
                    SNOWFLAKE_PRIVATE_KEY_PATH
                ).expanduser()

                if not key_path.is_file():
                    raise FileNotFoundError(
                        f"Snowflake private key not found: {key_path}"
                    )

                self.connection = snowflake.connector.connect(
                    account=account,
                    user=user,
                    private_key_file=str(key_path),
                    private_key_file_pwd=SNOWFLAKE_PRIVATE_KEY_PASSPHRASE,
                    warehouse=warehouse,
                    database=database,
                    schema=schema,
                    role=role,
                    login_timeout=30,
                    network_timeout=60,
                    client_session_keep_alive=False,
                )

            logger.info(
                "Snowflake RSA key-pair connection established successfully."
            )

            return self.connection

        except Exception:
            logger.exception(
                "Failed to establish Snowflake connection."
            )

            self.connection = None
            raise

    def execute_query(self, query: str, params=None):
        """Execute SQL and return rows or affected row count."""

        if self.connection is None or self.connection.is_closed():
            raise ConnectionError(
                "Snowflake connection is not established or is closed."
            )

        try:
            with self.connection.cursor() as cursor:
                cursor.execute(query, params)

                if cursor.description is not None:
                    return cursor.fetchall()

                return cursor.rowcount

        except snowflake.connector.Error:
            logger.exception(
                "Snowflake query execution failed."
            )
            raise

    def close(self):
        """Close the Snowflake connection safely."""

        if self.connection is not None:
            connection = self.connection
            self.connection = None

            try:
                connection.close()

                logger.info(
                    "Snowflake connection closed successfully."
                )

            except snowflake.connector.Error:
                logger.exception(
                    "Failed to close Snowflake connection."
                )
                raise

    def __enter__(self):
        self.connect()
        return self

    def __exit__(self, exc_type, exc_value, traceback):
        self.close()
        return False
