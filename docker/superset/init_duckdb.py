
"""Initialiser DuckDB avec des vues sur les tables Delta de MediGovern."""

import os
from pathlib import Path
from urllib.parse import urlparse

import duckdb


DATABASE = Path("/app/data/medigovern_bi.duckdb")
BUCKET = "lakehouse"

GOLD_TABLES = [
    "fact_cases",
    "fact_drugs",
    "fact_reactions",
    "fact_outcomes",
    "agg_reporting_trends",
    "agg_demographics",
    "agg_drug_reports",
    "agg_reaction_reports",
    "agg_drug_reaction_pairs",
    "agg_outcome_reports",
]

GOVERNANCE_TABLES = [
    "quality_results",
    "batch_runs",
    "anomalies",
    "data_catalog",
    "table_lineage",
    "column_lineage",
]


def sql_string(value):
    """Echapper une valeur inseree dans une instruction SQL."""
    return "'" + str(value).replace("'", "''") + "'"


def create_s3_secret(connection):
    """Creer des identifiants S3 temporaires pour cette connexion."""

    endpoint_url = os.environ["MEDIGOVERN_S3_ENDPOINT"]
    parsed = urlparse(endpoint_url)

    if parsed.scheme not in ("http", "https") or not parsed.netloc:
        raise ValueError(
            "MEDIGOVERN_S3_ENDPOINT doit ressembler "
            "a http://seaweedfs:8333"
        )

    ssl = "true" if parsed.scheme == "https" else "false"

    connection.execute(f"""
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
    """)


def main():
    DATABASE.parent.mkdir(parents=True, exist_ok=True)

    con = duckdb.connect(str(DATABASE))

    try:
        print("[INFO] DuckDB version :", duckdb.__version__)

        # Installer les extensions dans le profil Superset.
        con.execute("INSTALL httpfs")
        con.execute("INSTALL delta")

        con.execute("LOAD httpfs")
        con.execute("LOAD delta")

        create_s3_secret(con)

        con.execute("CREATE SCHEMA IF NOT EXISTS gold")
        con.execute("CREATE SCHEMA IF NOT EXISTS governance")

        for name in GOLD_TABLES:
            location = f"s3://{BUCKET}/gold/faers/{name}"

            con.execute(f"""
                CREATE OR REPLACE VIEW gold.{name} AS
                SELECT *
                FROM delta_scan({sql_string(location)})
            """)

            print(f"[OK] gold.{name}")

        for name in GOVERNANCE_TABLES:
            location = f"s3://{BUCKET}/governance/{name}"

            con.execute(f"""
                CREATE OR REPLACE VIEW governance.{name} AS
                SELECT *
                FROM delta_scan({sql_string(location)})
            """)

            print(f"[OK] governance.{name}")

        # Validation sur des donnees reelles.
        cases = con.execute(
            "SELECT COUNT(*) FROM gold.fact_cases"
        ).fetchone()[0]

        if cases != 1_171_145:
            raise RuntimeError(
                f"Nombre inattendu de dossiers : {cases}"
            )

        drugs = con.execute(
            "SELECT COUNT(*) FROM gold.agg_drug_reports"
        ).fetchone()[0]

        print()
        print("[SUCCESS] Vues DuckDB creees")
        print("[CHECK] Dossiers :", cases)
        print("[CHECK] Groupes medicaments :", drugs)
        print("[DATABASE]", DATABASE)

    finally:
        con.close()


if __name__ == "__main__":
    main()
