
"""Fonctions communes aux transformations Gold MediGovern AI."""

import json
import os
from datetime import datetime, timezone
from pathlib import Path

import duckdb
from deltalake import DeltaTable, write_deltalake

from medigovern.ingestion.bronze import delta_storage_options


BUCKET = os.getenv("S3_BUCKET", "lakehouse")
REPORTS = Path("/app/reports")
TMP_DIR = Path("/app/data/duckdb_tmp")


def table_uri(layer, name):
    """Construire le chemin S3 d'une table."""

    return f"s3://{BUCKET}/{layer}/faers/{name}"


def open_table(layer, name, options):
    """Ouvrir une table Delta existante."""

    return DeltaTable(
        table_uri(layer, name),
        storage_options=options,
    )


def build_gold(name, sql, sources, partition_by=None):
    """Executer du SQL DuckDB et ecrire une table Gold.

    sources :
        {"alias_sql": ("silver", "nom_table")}

    Le SQL utilise les alias indiques dans sources.
    """

    options = delta_storage_options()

    destination = table_uri("gold", name)
    report_file = REPORTS / f"gold_{name}.json"

    datasets = {}
    input_versions = {}

    # 1. Ouvrir les sources et relever leurs versions.
    for alias, (layer, table_name) in sources.items():
        table = open_table(
            layer, table_name, options
        )

        datasets[alias] = table.to_pyarrow_dataset()

        input_versions[alias] = {
            "uri": table_uri(layer, table_name),
            "version": table.version(),
        }

    exists = DeltaTable.is_deltatable(
        destination,
        storage_options=options,
    )

    # 2. Eviter de recalculer une table identique.
    if exists and report_file.exists():
        previous = json.loads(
            report_file.read_text(encoding="utf-8")
        )

        current = DeltaTable(
            destination,
            storage_options=options,
        )

        if (
            previous.get("status") == "SUCCESS"
            and previous.get("input_versions")
                == input_versions
            and previous.get("gold_version")
                == current.version()
            and previous.get("rows")
                == current.to_pyarrow_dataset().count_rows()
        ):
            print(f"[SKIP] {name} : deja valide")
            return

    TMP_DIR.mkdir(parents=True, exist_ok=True)

    con = duckdb.connect(database=":memory:")

    try:
        # Le repertoire temporaire est sur le volume
        # de donnees, accessible en ecriture.
        con.execute(
            f"SET temp_directory='{TMP_DIR.as_posix()}'"
        )

        for alias, dataset in datasets.items():
            con.register(alias, dataset)

        # 3. Resultat SQL sous forme de flux Arrow.
        reader = con.sql(sql).to_arrow_reader(
            batch_size=50000
        )

        # 4. Nouvelle table ou remplacement atomique
        # de l'etat logique de cette table Delta.
        write_deltalake(
            destination,
            reader,
            mode="overwrite" if exists else "error",
            schema_mode="overwrite" if exists else None,
            partition_by=partition_by,
            storage_options=options,
            target_file_size=32 * 1024 * 1024,
        )

    finally:
        con.close()

    # 5. Verifier la table reellement ecrite.
    result = DeltaTable(
        destination,
        storage_options=options,
    )

    rows = result.to_pyarrow_dataset().count_rows()

    REPORTS.mkdir(parents=True, exist_ok=True)

    report = {
        "status": "SUCCESS",
        "gold_table": name,
        "gold_uri": destination,
        "gold_version": result.version(),
        "rows": rows,
        "input_versions": input_versions,
        "completed_at_utc": datetime.now(
            timezone.utc
        ).isoformat(),
    }

    temporary = REPORTS / f"gold_{name}.json.tmp"

    temporary.write_text(
        json.dumps(report, indent=2),
        encoding="utf-8",
    )

    temporary.replace(report_file)

    print(
        f"[OK] GOLD {name} : "
        f"{rows:,} lignes | Delta v{result.version()}"
    )
