
"""Data lineage entre Landing, Bronze et Silver."""

import hashlib
import json
import os
from datetime import datetime, timezone
from pathlib import Path

import pyarrow as pa
import pyarrow.dataset as ds
from deltalake import DeltaTable, write_deltalake

from medigovern.lineage.history import append_snapshot

from medigovern.ingestion.bronze import (
    bronze_uri,
    delta_storage_options,
)
from medigovern.ingestion.landing import (
    FAMILIES,
    QUARTERS,
    landing_key,
)

BUCKET = os.getenv("S3_BUCKET", "lakehouse")
URI = f"s3://{BUCKET}/governance/table_lineage"
REPORTS = Path("/app/reports")

SCHEMA = pa.schema([
    ("edge_id", pa.string()),
    ("quarter", pa.string()),
    ("source_asset", pa.string()),
    ("target_asset", pa.string()),
    ("transformation", pa.string()),
    ("source_delta_version", pa.int64()),
    ("target_delta_version", pa.int64()),
    ("source_sha256", pa.string()),
    ("rules_sha256", pa.string()),
    ("run_id", pa.string()),
    ("evidence_file", pa.string()),
    ("collected_at_utc", pa.string()),
])


def load_report(filename):
    path = REPORTS / filename
    return json.loads(path.read_text(encoding="utf-8"))


def silver_uri(family):
    name = (
        "cases_history"
        if family == "DEMO"
        else family.lower()
    )
    return f"s3://{BUCKET}/silver/faers/{name}"


def add_edge(rows, quarter, source, target, operation,
             source_version=None, target_version=None,
             source_hash=None, rules_hash=None,
             run_id=None, evidence=None):

    identity = f"{quarter}|{source}|{target}"
    edge_id = hashlib.sha256(
        identity.encode("utf-8")
    ).hexdigest()[:24]

    rows.append({
        "edge_id": edge_id,
        "quarter": quarter,
        "source_asset": source,
        "target_asset": target,
        "transformation": operation,
        "source_delta_version": source_version,
        "target_delta_version": target_version,
        "source_sha256": source_hash,
        "rules_sha256": rules_hash,
        "run_id": run_id,
        "evidence_file": evidence,
        "collected_at_utc": None,
    })


def main():
    options = delta_storage_options()
    rows = []

    for family in FAMILIES:
        bronze_path = bronze_uri(family)
        silver_path = silver_uri(family)

        bronze = DeltaTable(
            bronze_path, storage_options=options
        )
        data = bronze.to_pyarrow_dataset()

        for quarter in QUARTERS:
            source = data.head(
                1,
                columns=["_source_sha256"],
                filter=ds.field("_batch_id") == quarter,
            ).to_pylist()

            if not source:
                raise RuntimeError(
                    f"Bronze absent : {family}/{quarter}"
                )

            source_hash = source[0]["_source_sha256"]

            report_name = (
                f"silver_demo_{quarter}.json"
                if family == "DEMO"
                else f"silver_{family.lower()}_{quarter}.json"
            )
            report = load_report(report_name)

            if (
                report["family"] != family
                or report["quarter"] != quarter
            ):
                raise RuntimeError("Rapport Silver incorrect")

            # 1. Fichier original -> table Bronze
            landing = (
                f"s3://{BUCKET}/"
                f"{landing_key(quarter, family).lstrip('/')}"
            )

            add_edge(
                rows, quarter, landing, bronze_path,
                "INGEST_FAERS_ASCII_TO_DELTA",
                source_hash=source_hash,
                evidence="Bronze._source_sha256",
            )

            # 2. Bronze -> Silver, avec versions lues
            add_edge(
                rows, quarter, bronze_path, silver_path,
                "VALIDATE_AND_NORMALIZE",
                source_version=report["bronze_version"],
                target_version=report["silver_version"],
                source_hash=source_hash,
                rules_hash=report["rules_sha256"],
                run_id=f"SILVER:{family}:{quarter}",
                evidence=report_name,
            )

    # 3. Historique -> dossiers courants
    history = silver_uri("DEMO")
    current = (
        f"s3://{BUCKET}/silver/faers/cases_current"
    )

    for quarter in QUARTERS:
        name = f"silver_cases_current_{quarter}.json"
        report = load_report(name)

        if report.get("status") != "SUCCESS":
            raise RuntimeError(f"MERGE incomplet : {quarter}")

        add_edge(
            rows, quarter, history, current,
            "SELECT_LATEST_CASEVERSION_AND_MERGE",
            source_version=report["history_delta_version_read"],
            target_version=report["current_delta_version"],
            source_hash=report.get("source_sha256"),
            rules_hash=report.get("rules_sha256"),
            run_id=f"CURRENT:DEMO:{quarter}",
            evidence=name,
        )

    if len(rows) != 45:
        raise RuntimeError("45 relations attendues")

    now = datetime.now(timezone.utc).isoformat()

    rows.sort(key=lambda row: row["edge_id"])

    exists = DeltaTable.is_deltatable(
        URI, storage_options=options
    )

    if exists:
        previous = DeltaTable(
            URI, storage_options=options
        ).to_pyarrow_dataset().to_table().to_pylist()

        def normalized(values):
            return {
                row["edge_id"]: {
                    k: v for k, v in row.items()
                    if k != "collected_at_utc"
                }
                for row in values
            }

        if normalized(previous) == normalized(rows):
            print("[SKIP] table_lineage inchange")
            return

    for row in rows:
        row["collected_at_utc"] = now

    write_deltalake(
        URI,
        pa.Table.from_pylist(rows, schema=SCHEMA),
        mode="overwrite",
        storage_options=options,
    )

    # Journal permanent : l'instantane est ajoute, jamais ecrase.
    append_snapshot("table_lineage", rows, "edge_id", options)

    table = DeltaTable(
        URI, storage_options=options
    )
    count = table.to_pyarrow_dataset().count_rows()

    if count != len(rows):
        raise RuntimeError("Comptage lineage incorrect")

    print(
        f"[OK] table_lineage : {count} relations "
        f"| Delta v{table.version()}"
    )


if __name__ == "__main__":
    main()
