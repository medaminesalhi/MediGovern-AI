
"""Configuration Superset pour MediGovern AI + DuckDB."""

import os
from urllib.parse import urlparse

from sqlalchemy import event
from sqlalchemy.engine import Engine


SECRET_KEY = os.environ["SUPERSET_SECRET_KEY"]

# Base interne de Superset pour notre demonstration locale.
SQLALCHEMY_DATABASE_URI = (
    "sqlite:////app/superset_home/superset.db"
)

SUPERSET_WEBSERVER_TIMEOUT = 120


def sql_string(value):
    return "'" + str(value).replace("'", "''") + "'"


def duckdb_s3_secret_sql():
    parsed = urlparse(os.environ["MEDIGOVERN_S3_ENDPOINT"])

    if parsed.scheme not in ("http", "https") or not parsed.netloc:
        raise ValueError("Endpoint S3 invalide")

    ssl = "true" if parsed.scheme == "https" else "false"

    return f"""
        CREATE OR REPLACE SECRET medigovern_s3 (
            TYPE S3,
            PROVIDER CONFIG,
            KEY_ID {sql_string(os.environ["MEDIGOVERN_S3_ACCESS_KEY"])},
            SECRET {sql_string(os.environ["MEDIGOVERN_S3_SECRET_KEY"])},
            REGION 'us-east-1',
            ENDPOINT {sql_string(parsed.netloc)},
            URL_STYLE 'path',
            USE_SSL {ssl},
            SCOPE 's3://lakehouse'
        )
    """


def DB_CONNECTION_MUTATOR(
    uri, params, username, security_manager, source
):
    """Ouvrir notre catalogue DuckDB uniquement en lecture."""

    if uri.drivername.startswith("duckdb"):
        params.setdefault("connect_args", {})["read_only"] = True

    return uri, params


@event.listens_for(Engine, "connect")
def prepare_duckdb_connection(dbapi_connection, connection_record):
    """Charger Delta et les secrets pour chaque connexion DuckDB."""

    module = type(dbapi_connection).__module__.lower()

    if "duckdb" not in module:
        return

    dbapi_connection.execute("LOAD httpfs")
    dbapi_connection.execute("LOAD delta")
    dbapi_connection.execute(duckdb_s3_secret_sql())
