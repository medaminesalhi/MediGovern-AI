
"""Identifier les anomalies referentielles et creer leur registre Delta."""

import hashlib
import json
import os
from collections import Counter
from pathlib import Path

import duckdb
import pyarrow as pa
from deltalake import DeltaTable, write_deltalake

from medigovern.ingestion.bronze import delta_storage_options

BUCKET = os.getenv("S3_BUCKET", "lakehouse")
URI = f"s3://{BUCKET}/governance/anomalies"
REPORT = Path("/app/reports/silver_validation.json")

FAMILIES = ("DRUG", "REAC", "OUTC", "INDI", "THER", "RPSR")

SCHEMA = pa.schema([
    ("anomaly_id", pa.string()),
    ("rule_id", pa.string()),
    ("family", pa.string()),
    ("quarter", pa.string()),
    ("primaryid", pa.string()),
    ("related_value", pa.string()),
    ("source_file", pa.string()),
    ("source_sha256", pa.string()),
    ("record_sha256", pa.string()),
    ("severity", pa.string()),
    ("status", pa.string()),
    ("review_note", pa.string()),
    ("first_detected_at_utc", pa.string()),
])


def open_silver(family, options):
    name = "cases_history" if family == "DEMO" else family.lower()
    return DeltaTable(
        f"s3://{BUCKET}/silver/faers/{name}",
        storage_options=options,
    ).to_pyarrow_dataset()


def query_rows(sql, **datasets):
    """Connexion DuckDB independante pour chaque controle."""
    con = duckdb.connect(database=":memory:")
    try:
        for name, data in datasets.items():
            con.register(name, data)
        result = con.execute(sql)
        columns = [item[0] for item in result.description]
        return [
            dict(zip(columns, values))
            for values in result.fetchall()
        ]
    finally:
        con.close()


def main():
    validation = json.loads(REPORT.read_text(encoding="utf-8"))
    if validation.get("status") != "SUCCESS":
        raise RuntimeError("Validation Silver non terminee")

    expected = validation["referential_warnings"]
    options = delta_storage_options()

    history = open_silver("DEMO", options)
    drug = open_silver("DRUG", options)

    exists = DeltaTable.is_deltatable(URI, storage_options=options)
    previous = {}

    if exists:
        old_rows = DeltaTable(
            URI, storage_options=options
        ).to_pyarrow_dataset().to_table().to_pylist()
        previous = {r["anomaly_id"]: r for r in old_rows}

    anomalies = []
    occurrences = Counter()

    def add(found, family, rule):
        for record in found:
            # L'empreinte inclut le contenu de la ligne.
            payload = json.dumps(
                {"family": family, "rule": rule, "row": record},
                sort_keys=True, default=str, ensure_ascii=False,
            )
            row_sha = hashlib.sha256(payload.encode()).hexdigest()

            # Distinguer les eventuelles lignes identiques.
            occurrences[row_sha] += 1
            identity = f"{row_sha}:{occurrences[row_sha]}"
            anomaly_id = hashlib.sha256(
                identity.encode()
            ).hexdigest()[:24]

            old = previous.get(anomaly_id, {})

            anomalies.append({
                "anomaly_id": anomaly_id,
                "rule_id": rule,
                "family": family,
                "quarter": str(record.get("_batch_id") or ""),
                "primaryid": str(record.get("primaryid") or ""),
                "related_value": (
                    str(record["related_value"])
                    if record.get("related_value") is not None
                    else None
                ),
                "source_file": record.get("_source_file"),
                "source_sha256": record.get("_source_sha256"),
                "record_sha256": row_sha,
                "severity": "WARNING",
                "status": old.get("status") or "OPEN",
                "review_note": old.get("review_note"),
                "first_detected_at_utc": (
                    old.get("first_detected_at_utc")
                    or validation["checked_at_utc"]
                ),
            })

    # Controle 1 : references sans DEMO.
    for family in FAMILIES:
        relation = open_silver(family, options)

        found = query_rows(
            """
            SELECT r.*, CAST(NULL AS VARCHAR) AS related_value
            FROM relation r
            WHERE NOT EXISTS (
                SELECT 1
                FROM history h
                WHERE h.primaryid = r.primaryid
            )
            ORDER BY r._batch_id, r.primaryid, r._source_file
            """,
            relation=relation, history=history,
        )

        if len(found) != expected[family]:
            raise RuntimeError(
                f"{family}: {len(found)} anomalies, "
                f"{expected[family]} attendues"
            )

        add(found, family, "REF_MISSING_DEMO")

    # Controle 2 : sequences INDI/THER sans DRUG.
    for family, field in (
        ("INDI", "indi_drug_seq_num"),
        ("THER", "dsg_drug_seq_num"),
    ):
        relation = open_silver(family, options)

        found = query_rows(
            f"""
            SELECT r.*, CAST(r.{field} AS VARCHAR) AS related_value
            FROM relation r
            WHERE r.{field} IS NOT NULL
              AND NOT EXISTS (
                SELECT 1 FROM drug d
                WHERE d.primaryid = r.primaryid
                  AND d.drug_seq_num = r.{field}
              )
            ORDER BY r._batch_id, r.primaryid, r._source_file
            """,
            relation=relation, drug=drug,
        )

        if len(found) != expected[f"{family}_drug_seq"]:
            raise RuntimeError(
                f"{family}: nombre de sequences incoherent"
            )

        add(found, family, "REF_MISSING_DRUG_SEQ")

    # Ordre stable pour la comparaison des snapshots.
    anomalies.sort(key=lambda r: r["anomaly_id"])

    if len(anomalies) != sum(expected.values()):
        raise RuntimeError("Reconciliation des anomalies incorrecte")

    if exists and previous == {
        r["anomaly_id"]: r for r in anomalies
    }:
        print("[SKIP] anomalies inchangee")
        return

    write_deltalake(
        URI,
        pa.Table.from_pylist(anomalies, schema=SCHEMA),
        mode="overwrite",
        schema_mode="overwrite" if exists else None,
        storage_options=options,
    )

    print(f"[OK] anomalies : {len(anomalies)} lignes")
    for family in FAMILIES:
        count = sum(r["family"] == family for r in anomalies)
        print(f"  {family}: {count}")


if __name__ == "__main__":
    main()
