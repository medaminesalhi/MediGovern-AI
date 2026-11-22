
"""Consolider les executions Silver et MERGE dans Delta."""

import json
import os
from pathlib import Path

import pyarrow as pa
from deltalake import DeltaTable, write_deltalake

from medigovern.ingestion.bronze import delta_storage_options
from medigovern.ingestion.landing import FAMILIES, QUARTERS

BUCKET = os.getenv("S3_BUCKET", "lakehouse")
URI = f"s3://{BUCKET}/governance/batch_runs"
REPORTS = Path("/app/reports")

SCHEMA = pa.schema([
    ("run_id", pa.string()),
    ("stage", pa.string()),
    ("family", pa.string()),
    ("quarter", pa.string()),
    ("status", pa.string()),
    ("source_rows", pa.int64()),
    ("output_rows", pa.int64()),
    ("rejected_rows", pa.int64()),
    ("warning_rows", pa.int64()),
    ("source_delta_version", pa.int64()),
    ("output_delta_version", pa.int64()),
    ("rules_sha256", pa.string()),
    ("source_sha256", pa.string()),
    ("metrics_json", pa.string()),
    ("report_file", pa.string()),
    ("completed_at_utc", pa.string()),
])


def load(name):
    return json.loads(
        (REPORTS / name).read_text(encoding="utf-8")
    )


def main():
    validation = load("silver_validation.json")

    if (
        validation.get("status") != "SUCCESS"
        or len(validation.get("batches", [])) != 21
    ):
        raise RuntimeError("Validation Silver incomplete")

    verified = {
        (r["family"], r["quarter"]): r
        for r in validation["batches"]
    }

    rows = []

    # 21 traitements Bronze -> Silver.
    for family in FAMILIES:
        for quarter in QUARTERS:
            name = (
                f"silver_demo_{quarter}.json"
                if family == "DEMO"
                else f"silver_{family.lower()}_{quarter}.json"
            )
            r = load(name)
            v = verified[(family, quarter)]

            if (
                r["source_rows"] != v["bronze_rows"]
                or r["accepted_rows"] != v["silver_rows"]
                or r["quarantined_rows"] != v["quarantine_rows"]
            ):
                raise RuntimeError(f"Comptages incoherents : {name}")

            rows.append({
                "run_id": f"SILVER:{family}:{quarter}",
                "stage": "BRONZE_TO_SILVER",
                "family": family,
                "quarter": quarter,
                "status": "SUCCESS_VERIFIED",
                "source_rows": r["source_rows"],
                "output_rows": r["accepted_rows"],
                "rejected_rows": r["quarantined_rows"],
                "warning_rows": r["accepted_with_warnings"],
                "source_delta_version": r["bronze_version"],
                "output_delta_version": r["silver_version"],
                "rules_sha256": r["rules_sha256"],
                "source_sha256": r.get("source_sha256"),
                "metrics_json": json.dumps(
                    r["rule_violations"], sort_keys=True
                ),
                "report_file": name,
                "completed_at_utc": (
                    r.get("completed_at_utc")
                    or r.get("generated_at_utc")
                ),
            })

    # Trois operations de construction de cases_current.
    for quarter in QUARTERS:
        name = f"silver_cases_current_{quarter}.json"
        r = load(name)

        if r.get("status") != "SUCCESS":
            raise RuntimeError(f"MERGE non termine : {quarter}")

        rows.append({
            "run_id": f"CURRENT:DEMO:{quarter}",
            "stage": "CASES_CURRENT_MERGE",
            "family": "DEMO",
            "quarter": quarter,
            "status": "SUCCESS",
            "source_rows": r["batch_observations"],
            "output_rows": r["current_rows"],
            "rejected_rows": 0,
            "warning_rows": None,
            "source_delta_version": r["history_delta_version_read"],
            "output_delta_version": r["current_delta_version"],
            "rules_sha256": r.get("rules_sha256"),
            "source_sha256": r.get("source_sha256"),
            "metrics_json": json.dumps(
                r["merge_metrics"], sort_keys=True
            ),
            "report_file": name,
            "completed_at_utc": r.get("completed_at_utc"),
        })

    if len(rows) != 24:
        raise RuntimeError("24 executions attendues")

    options = delta_storage_options()
    exists = DeltaTable.is_deltatable(URI, storage_options=options)

    if exists:
        previous = DeltaTable(
            URI, storage_options=options
        ).to_pyarrow_dataset().to_table().to_pylist()
        if {r["run_id"]: r for r in previous} == {
            r["run_id"]: r for r in rows
        }:
            print("[SKIP] batch_runs inchangee")
            return

    write_deltalake(
        URI,
        pa.Table.from_pylist(rows, schema=SCHEMA),
        mode="overwrite",
        schema_mode="overwrite" if exists else None,
        storage_options=options,
    )

    print(f"[OK] batch_runs : {len(rows)} executions")


if __name__ == "__main__":
    main()
