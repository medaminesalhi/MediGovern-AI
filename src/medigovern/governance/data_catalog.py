
"""Creer le catalogue des tables Bronze et Silver."""

import json
import os
from datetime import datetime, timezone

import pyarrow as pa
from deltalake import DeltaTable, write_deltalake

from medigovern.ingestion.bronze import (
    bronze_uri,
    delta_storage_options,
)
from medigovern.ingestion.landing import FAMILIES

BUCKET = os.getenv("S3_BUCKET", "lakehouse")
URI = f"s3://{BUCKET}/governance/data_catalog"

# Descriptions metier de notre domaine FAERS.
INFO = {
    "DEMO": ("Versions des declarations FDA", "une observation DEMO"),
    "DRUG": ("Medicaments declares", "une ligne medicament"),
    "REAC": ("Reactions declarees", "une ligne reaction"),
    "OUTC": ("Consequences declarees", "une ligne consequence"),
    "INDI": ("Indications declarees", "une ligne indication"),
    "THER": ("Informations de traitement", "une ligne therapie"),
    "RPSR": ("Sources des declarations", "une ligne source"),
}

SCHEMA = pa.schema([
    ("qualified_name", pa.string()),
    ("layer", pa.string()),
    ("family", pa.string()),
    ("description", pa.string()),
    ("grain", pa.string()),
    ("table_uri", pa.string()),
    ("source_uri", pa.string()),
    ("delta_table_id", pa.string()),
    ("delta_version", pa.int64()),
    ("row_count", pa.int64()),
    ("column_count", pa.int32()),
    ("partition_columns_json", pa.string()),
    ("schema_json", pa.string()),
    ("classification_status", pa.string()),
    ("collected_at_utc", pa.string()),
])


def silver_uri(family):
    name = "cases_history" if family == "DEMO" else family.lower()
    return f"s3://{BUCKET}/silver/faers/{name}"


def main():
    options = delta_storage_options()
    now = datetime.now(timezone.utc).isoformat()

    rows = []

    # 7 tables Bronze + 7 tables Silver.
    for layer in ("BRONZE", "SILVER"):
        for family in FAMILIES:
            path = (
                bronze_uri(family)
                if layer == "BRONZE"
                else silver_uri(family)
            )
            source = (
                f"s3://{BUCKET}/landing/faers/"
                if layer == "BRONZE"
                else bronze_uri(family)
            )

            description, grain = INFO[family]
            if layer == "BRONZE":
                description += " - valeurs sources conservees"

            rows.append(
                inspect_table(
                    path, layer, family, source,
                    description, grain, now, options,
                )
            )

    # Huitieme table Silver : derniere version des dossiers.
    rows.append(
        inspect_table(
            f"s3://{BUCKET}/silver/faers/cases_current",
            "SILVER",
            "DEMO_CURRENT",
            silver_uri("DEMO"),
            "Derniere version valide de chaque dossier FDA "
            "(case_sk : cle technique MD5 du caseid)",
            "un caseid",
            now,
            options,
        )
    )

    # Neuvieme table Silver : dimension de reference des OUTC.
    rows.append(
        inspect_table(
            f"s3://{BUCKET}/silver/faers/dim_outcomes",
            "SILVER",
            "DIM_OUTCOMES",
            "Documentation FDA FAERS (codes OUTC)",
            "Libelles des codes de consequence declares",
            "un outcome_code",
            now,
            options,
        )
    )

    exists = DeltaTable.is_deltatable(
        URI, storage_options=options
    )

    # Eviter un nouveau commit si seules les dates
    # de collecte auraient change.
    if exists:
        previous = DeltaTable(
            URI, storage_options=options
        ).to_pyarrow_dataset().to_table().to_pylist()

        def without_timestamp(items):
            return {
                r["qualified_name"]: {
                    k: v for k, v in r.items()
                    if k != "collected_at_utc"
                }
                for r in items
            }

        if without_timestamp(previous) == without_timestamp(rows):
            print("[SKIP] data_catalog inchange")
            return

    write_deltalake(
        URI,
        pa.Table.from_pylist(rows, schema=SCHEMA),
        mode="overwrite",
        schema_mode="overwrite" if exists else None,
        storage_options=options,
    )

    print(f"[OK] data_catalog : {len(rows)} tables")
    for item in rows:
        print(
            item["qualified_name"],
            "| lignes =", item["row_count"],
            "| version =", item["delta_version"],
        )


def inspect_table(path, layer, family, source,
                  description, grain, now, options):
    """Extraire les metadonnees Delta et Arrow."""

    table = DeltaTable(
        path,
        storage_options=options,
    )
    dataset = table.to_pyarrow_dataset()
    metadata = table.metadata()

    columns = [
        {
            "name": field.name,
            "type": str(field.type),
            "nullable": field.nullable,
        }
        for field in dataset.schema
    ]

    return {
        "qualified_name": (
            f"{layer.lower()}.faers.{path.rsplit('/', 1)[1]}"
        ),
        "layer": layer,
        "family": family,
        "description": description,
        "grain": grain,
        "table_uri": path,
        "source_uri": source,
        "delta_table_id": metadata.id,
        "delta_version": table.version(),
        "row_count": dataset.count_rows(),
        "column_count": len(columns),
        "partition_columns_json": json.dumps(
            metadata.partition_columns
        ),
        "schema_json": json.dumps(columns),
        "classification_status": "TO_REVIEW",
        "collected_at_utc": now,
    }


if __name__ == "__main__":
    main()
