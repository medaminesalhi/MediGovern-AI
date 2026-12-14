
"""Enregistrer les 10 tables Gold dans le catalogue MediGovern."""

import hashlib
import json
import os
from datetime import datetime, timezone
from pathlib import Path

import pyarrow as pa
from deltalake import DeltaTable, write_deltalake

from medigovern.ingestion.bronze import delta_storage_options


BUCKET = os.getenv("S3_BUCKET", "lakehouse")
ROOT = f"s3://{BUCKET}"
REPORTS = Path("/app/reports")

GOLD = (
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
)

INFO = {
    "fact_cases": ("Dossiers courants FAERS", "un caseid"),
    "fact_drugs": ("Mentions de medicaments courants", "une mention DRUG"),
    "fact_reactions": ("Reactions des dossiers courants", "une mention REAC"),
    "fact_outcomes": ("Consequences des dossiers courants", "une mention OUTC"),
    "agg_reporting_trends": (
        "Evolution par date FDA ou lot", "une base temporelle et periode"
    ),
    "agg_demographics": ("Distribution age et sexe", "un groupe age-sexe"),
    "agg_drug_reports": ("Frequence des medicaments et roles", "un nom et role"),
    "agg_reaction_reports": ("Frequence des reactions", "un terme de reaction"),
    "agg_drug_reaction_pairs": (
        "Paires co-declarees, seuil >=5 par defaut",
        "une paire medicament-role-reaction",
    ),
    "agg_outcome_reports": (
        "Frequence des consequences avec libelle FDA (dim_outcomes)",
        "un code OUTC",
    ),
}


def digest(text):
    return hashlib.sha256(text.encode("utf-8")).hexdigest()[:24]


def now_utc():
    return datetime.now(timezone.utc).isoformat()


def load_gold():
    """Refuser les resultats obsoletes avant d'enregistrer leur lineage."""

    options = delta_storage_options()

    check = json.loads(
        (REPORTS / "gold_validation.json").read_text(encoding="utf-8")
    )

    if check.get("status") != "SUCCESS":
        raise RuntimeError("Executer python -m medigovern.gold.verify")

    result = {}

    for name in GOLD:
        uri = f"{ROOT}/gold/faers/{name}"
        dt = DeltaTable(uri, storage_options=options)

        report = json.loads(
            (REPORTS / f"gold_{name}.json").read_text(encoding="utf-8")
        )

        count = dt.to_pyarrow_dataset().count_rows()

        if (
            report.get("status") != "SUCCESS"
            or report.get("gold_version") != dt.version()
            or report.get("rows") != count
        ):
            raise RuntimeError(f"Rapport Gold obsolete : {name}")

        for source in report["input_versions"].values():
            src = DeltaTable(
                source["uri"],
                storage_options=options,
            )

            if src.version() != source["version"]:
                raise RuntimeError(
                    f"Source modifiee pour {name} : reconstruire Gold"
                )

        result[name] = (uri, dt, count, report)

    return result


def reconcile(name, generated, primary_key, gold_predicate):
    """Actualiser uniquement Gold, conserver les anciennes lignes."""

    options = delta_storage_options()
    uri = f"{ROOT}/governance/{name}"

    old_table = DeltaTable(uri, storage_options=options)
    dataset = old_table.to_pyarrow_dataset()
    old = dataset.to_table().to_pylist()

    old_gold = {
        r[primary_key]: r
        for r in old
        if gold_predicate(r)
    }

    for r in generated:
        earlier = old_gold.get(r[primary_key])

        if earlier and all(
            earlier[k] == v
            for k, v in r.items()
            if k != "collected_at_utc"
        ):
            r["collected_at_utc"] = earlier["collected_at_utc"]

    merged = [r for r in old if not gold_predicate(r)] + generated
    index = {r[primary_key]: r for r in merged}

    if len(index) != len(merged):
        raise RuntimeError(f"Cle dupliquee dans {name}")

    if index == {r[primary_key]: r for r in old}:
        print(f"[SKIP] {name} inchange")
        return

    write_deltalake(
        uri,
        pa.Table.from_pylist(merged, schema=dataset.schema),
        mode="overwrite",
        storage_options=options,
    )

    final = DeltaTable(
        uri,
        storage_options=options,
    ).to_pyarrow_dataset().count_rows()

    if final != len(merged):
        raise RuntimeError(f"Comptage final incorrect : {name}")

    print(
        f"[OK] {name} : {final} lignes, "
        f"dont {len(generated)} Gold"
    )


def main():
    gold = load_gold()
    now = now_utc()
    options = delta_storage_options()

    old_catalog = DeltaTable(
        f"{ROOT}/governance/data_catalog",
        storage_options=options,
    )

    previous = {
        r["qualified_name"]: r
        for r in old_catalog.to_pyarrow_dataset().to_table().to_pylist()
    }

    rows = []

    for name, (uri, table, count, report) in gold.items():
        schema = [
            {
                "name": f.name,
                "type": str(f.type),
                "nullable": f.nullable,
            }
            for f in table.to_pyarrow_dataset().schema
        ]

        description, grain = INFO[name]

        row = {
            "qualified_name": f"gold.faers.{name}",
            "layer": "GOLD",
            "family": "FAERS",
            "description": description,
            "grain": grain,
            "table_uri": uri,
            "source_uri": ";".join(
                src["uri"]
                for src in report["input_versions"].values()
            ),
            "delta_table_id": table.metadata().id,
            "delta_version": table.version(),
            "row_count": count,
            "column_count": len(schema),
            "partition_columns_json": json.dumps(
                table.metadata().partition_columns
            ),
            "schema_json": json.dumps(schema),
            "classification_status": "TO_REVIEW",
            "collected_at_utc": now,
        }

        earlier = previous.get(row["qualified_name"])

        if earlier and (
            earlier["delta_table_id"],
            earlier["schema_json"],
        ) == (
            row["delta_table_id"],
            row["schema_json"],
        ):
            row["classification_status"] = (
                earlier["classification_status"]
            )

        rows.append(row)

    reconcile(
        "data_catalog",
        rows,
        "qualified_name",
        lambda r: r["layer"] == "GOLD",
    )


if __name__ == "__main__":
    main()
