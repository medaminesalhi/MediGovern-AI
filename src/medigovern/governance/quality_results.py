
"""Centraliser les resultats de qualite dans une table Delta."""

import json
import os
from pathlib import Path

import pyarrow as pa
import yaml
from deltalake import DeltaTable, write_deltalake

from medigovern.ingestion.bronze import delta_storage_options
from medigovern.ingestion.landing import FAMILIES, QUARTERS

BUCKET = os.getenv("S3_BUCKET", "lakehouse")
URI = f"s3://{BUCKET}/governance/quality_results"
REPORTS = Path("/app/reports")
CONFIG = Path("/app/config/quality_rules")

# Regles utilisees par chaque famille.
REL_RULES = {
    "DRUG": ["MISSING_PRIMARYID", "INVALID_DRUG_SEQ",
             "MISSING_DRUGNAME", "UNKNOWN_DRUG_ROLE"],
    "REAC": ["MISSING_PRIMARYID", "MISSING_REACTION_PT"],
    "OUTC": ["MISSING_PRIMARYID", "MISSING_OUTCOME_CODE",
             "UNKNOWN_OUTCOME_CODE"],
    "INDI": ["MISSING_PRIMARYID", "MISSING_INDICATION",
             "INVALID_INDI_DRUG_SEQ"],
    "THER": ["MISSING_PRIMARYID", "INVALID_THER_DRUG_SEQ",
             "INVALID_OR_PARTIAL_START_DATE",
             "INVALID_OR_PARTIAL_END_DATE", "END_BEFORE_START"],
    "RPSR": ["MISSING_PRIMARYID", "MISSING_RPSR_CODE"],
}

SCHEMA = pa.schema([
    ("metric_id", pa.string()),
    ("family", pa.string()),
    ("period", pa.string()),
    ("scope", pa.string()),
    ("rule_id", pa.string()),
    ("severity", pa.string()),
    ("result", pa.string()),
    ("violations", pa.int64()),
    ("checked_rows", pa.int64()),
    ("violation_pct", pa.float64()),
    ("description", pa.string()),
    ("bronze_version", pa.int64()),
    ("silver_version", pa.int64()),
    ("rules_sha256", pa.string()),
    ("measured_at_utc", pa.string()),
])


def read_json(path):
    return json.loads(path.read_text(encoding="utf-8"))


def read_yaml(name):
    with (CONFIG / name).open(encoding="utf-8") as f:
        return yaml.safe_load(f)


def make_row(family, period, scope, rule_id, severity,
             count, checked, description, report):
    severity = severity.upper()
    return {
        "metric_id": f"{scope}:{family}:{period}:{rule_id}",
        "family": family,
        "period": period,
        "scope": scope,
        "rule_id": rule_id,
        "severity": severity,
        "result": (
            "PASS" if count == 0
            else "FAIL" if severity == "CRITICAL"
            else "WARN"
        ),
        "violations": int(count),
        "checked_rows": checked,
        "violation_pct": (
            round(100 * count / checked, 4)
            if checked else None
        ),
        "description": description,
        "bronze_version": report.get("bronze_version"),
        "silver_version": report.get("silver_version"),
        "rules_sha256": report.get("rules_sha256"),
        "measured_at_utc": (
            report.get("generated_at_utc")
            or report.get("completed_at_utc")
            or report.get("checked_at_utc")
        ),
    }


def main():
    validation = read_json(REPORTS / "silver_validation.json")
    if validation.get("status") != "SUCCESS":
        raise RuntimeError("Validation Silver non terminee")

    common = read_yaml("common.yaml")["rules"]
    demo = read_yaml("demo.yaml")["rules"]
    rel = read_yaml("relations.yaml")["severity"]

    rows = []

    for family in FAMILIES:
        if family == "DEMO":
            rules = [
                (r["id"], r["severity"], r["description"].strip())
                for r in common + demo
            ]
        else:
            rules = [
                (name, rel[name], name.replace("_", " ").lower())
                for name in REL_RULES[family]
            ]

        for quarter in QUARTERS:
            filename = (
                f"silver_demo_{quarter}.json"
                if family == "DEMO"
                else f"silver_{family.lower()}_{quarter}.json"
            )
            report = read_json(REPORTS / filename)

            if (report.get("family"), report.get("quarter")) != (
                family, quarter
            ):
                raise RuntimeError(f"Rapport incorrect : {filename}")

            violations = report["rule_violations"]
            known = {name for name, _, _ in rules}

            if set(violations) - known:
                raise RuntimeError(
                    f"Regles inconnues dans {filename}"
                )

            for name, severity, description in rules:
                rows.append(make_row(
                    family, quarter, "ROW_RULE",
                    name, severity, violations.get(name, 0),
                    report["source_rows"], description, report,
                ))

    # Controles referentiels globaux Q1-Q3.
    refs = validation["referential_warnings"]
    expected = set(REL_RULES) | {
        "INDI_drug_seq", "THER_drug_seq"
    }
    if set(refs) != expected:
        raise RuntimeError("Controles referentiels incomplets")

    for key, count in refs.items():
        family = key.split("_")[0]
        sequence = key.endswith("_drug_seq")
        checked = None if sequence else sum(
            r["silver_rows"] for r in validation["batches"]
            if r["family"] == family
        )
        rows.append(make_row(
            family, "2026Q1-2026Q3", "REFERENTIAL",
            "REF_MISSING_DRUG_SEQ" if sequence else "REF_MISSING_DEMO",
            "WARNING", count, checked,
            "Reference DRUG absente" if sequence
            else "Reference DEMO absente",
            validation,
        ))

    options = delta_storage_options()
    exists = DeltaTable.is_deltatable(URI, storage_options=options)

    if exists:
        previous = DeltaTable(
            URI, storage_options=options
        ).to_pyarrow_dataset().to_table().to_pylist()
        if {r["metric_id"]: r for r in previous} == {
            r["metric_id"]: r for r in rows
        }:
            print("[SKIP] quality_results inchangee")
            return

    write_deltalake(
        URI,
        pa.Table.from_pylist(rows, schema=SCHEMA),
        mode="overwrite",
        schema_mode="overwrite" if exists else None,
        storage_options=options,
    )

    print(f"[OK] quality_results : {len(rows)} metriques")


if __name__ == "__main__":
    main()
