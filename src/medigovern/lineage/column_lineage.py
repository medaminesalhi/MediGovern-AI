
"""Data lineage des colonnes transformees dans Silver."""

import hashlib
import json
import os
from datetime import datetime, timezone

import pyarrow as pa
from deltalake import DeltaTable, write_deltalake

from medigovern.lineage.history import append_snapshot

from medigovern.ingestion.bronze import (
    bronze_uri,
    delta_storage_options,
)
from medigovern.ingestion.landing import FAMILIES

BUCKET = os.getenv("S3_BUCKET", "lakehouse")
URI = f"s3://{BUCKET}/governance/column_lineage"

# (colonnes sources, colonne cible, transformation)
MAPPINGS = {
    "DEMO": [
        (["caseversion"], "caseversion_num", "POSITIVE_INTEGER"),
        (["fda_dt"], "fda_date", "YYYYMMDD_TO_DATE"),
        (["event_dt"], "event_date", "OPTIONAL_DATE"),
        (["age", "age_cod"], "age_years", "AGE_TO_YEARS"),
        (["wt", "wt_cod"], "weight_kg", "WEIGHT_TO_KG"),
        (["sex"], "sex_normalized", "TRIM_UPPERCASE"),
    ],
    "DRUG": [
        (["drug_seq"], "drug_seq_num", "POSITIVE_INTEGER"),
        (["drugname"], "drugname_normalized", "TRIM_UPPERCASE"),
        (["role_cod"], "role_normalized", "TRIM_UPPERCASE"),
    ],
    "REAC": [
        (["pt"], "reaction_normalized", "TRIM_UPPERCASE"),
    ],
    "OUTC": [
        (["outc_cod"], "outcome_normalized", "TRIM_UPPERCASE"),
    ],
    "INDI": [
        (["indi_drug_seq"], "indi_drug_seq_num", "POSITIVE_INTEGER"),
        (["indi_pt"], "indication_normalized", "TRIM_UPPERCASE"),
    ],
    "THER": [
        (["dsg_drug_seq"], "dsg_drug_seq_num", "POSITIVE_INTEGER"),
        (["start_dt"], "start_date", "OPTIONAL_DATE"),
        (["end_dt"], "end_date", "OPTIONAL_DATE"),
    ],
    "RPSR": [
        (["rpsr_cod"], "source_code_normalized", "TRIM_UPPERCASE"),
    ],
}

# Champs examines par le moteur de qualite.
RULE_INPUTS = {
    "DEMO": [
        "primaryid", "caseid", "caseversion", "fda_dt",
        "age", "age_cod", "event_dt", "wt", "wt_cod",
    ],
    "DRUG": ["primaryid", "drug_seq", "drugname", "role_cod"],
    "REAC": ["primaryid", "pt"],
    "OUTC": ["primaryid", "outc_cod"],
    "INDI": ["primaryid", "indi_drug_seq", "indi_pt"],
    "THER": ["primaryid", "dsg_drug_seq", "start_dt", "end_dt"],
    "RPSR": ["primaryid", "rpsr_cod"],
}

SCHEMA = pa.schema([
    ("lineage_id", pa.string()),
    ("source_table", pa.string()),
    ("source_columns_json", pa.string()),
    ("target_table", pa.string()),
    ("target_column", pa.string()),
    ("transformation", pa.string()),
    ("source_delta_version", pa.int64()),
    ("target_delta_version", pa.int64()),
    ("collected_at_utc", pa.string()),
])


def silver_uri(family):
    name = "cases_history" if family == "DEMO" else family.lower()
    return f"s3://{BUCKET}/silver/faers/{name}"


def add(rows, src, dst, src_cols, dst_col, operation,
        src_version, dst_version):

    identity = f"{src}|{dst}|{dst_col}|{operation}"
    lineage_id = hashlib.sha256(
        identity.encode("utf-8")
    ).hexdigest()[:24]

    rows.append({
        "lineage_id": lineage_id,
        "source_table": src,
        "source_columns_json": json.dumps(src_cols),
        "target_table": dst,
        "target_column": dst_col,
        "transformation": operation,
        "source_delta_version": src_version,
        "target_delta_version": dst_version,
        "collected_at_utc": None,
    })


def main():
    options = delta_storage_options()
    rows = []

    # Bronze -> Silver : colonnes transforme es.
    for family in FAMILIES:
        src = bronze_uri(family)
        dst = silver_uri(family)

        bronze = DeltaTable(src, storage_options=options)
        silver = DeltaTable(dst, storage_options=options)

        source_columns = set(
            bronze.to_pyarrow_dataset().schema.names
        )
        target_columns = set(
            silver.to_pyarrow_dataset().schema.names
        )

        mappings = list(MAPPINGS[family])

        # La qualite est aussi un resultat derive.
        for target in ("quality_status", "quality_warnings"):
            mappings.append((
                RULE_INPUTS[family],
                target,
                "APPLY_QUALITY_RULES",
            ))

        for inputs, output, operation in mappings:
            missing = set(inputs) - source_columns

            if missing or output not in target_columns:
                raise RuntimeError(
                    f"{family}.{output} : schema incoherent, "
                    f"sources manquantes={sorted(missing)}"
                )

            add(
                rows, src, dst, inputs, output, operation,
                bronze.version(), silver.version(),
            )

    # cases_history -> cases_current :
    # colonnes de la version selectionnee.
    src = silver_uri("DEMO")
    dst = f"s3://{BUCKET}/silver/faers/cases_current"

    history = DeltaTable(src, storage_options=options)
    current = DeltaTable(dst, storage_options=options)

    source_columns = set(
        history.to_pyarrow_dataset().schema.names
    )
    target_columns = (
        current.to_pyarrow_dataset().schema.names
    )

    for column in target_columns:
        # Cle technique calculee a partir du caseid, sans equivalent
        # dans l'historique.
        if column == "case_sk":
            add(
                rows, src, dst, ["caseid"], column,
                "MD5_OF_CAST_CASEID",
                history.version(), current.version(),
            )
            continue

        inputs = list(dict.fromkeys([
            column, "caseid", "caseversion_num"
        ]))

        if not set(inputs).issubset(source_columns):
            raise RuntimeError(
                f"Colonne non tracable : {column}"
            )

        add(
            rows, src, dst, inputs, column,
            "SELECT_LATEST_VERSION_AND_MERGE",
            history.version(), current.version(),
        )

    rows.sort(key=lambda row: row["lineage_id"])

    exists = DeltaTable.is_deltatable(
        URI, storage_options=options
    )

    if exists:
        previous = DeltaTable(
            URI, storage_options=options
        ).to_pyarrow_dataset().to_table().to_pylist()

        def normalized(values):
            return {
                row["lineage_id"]: {
                    key: value for key, value in row.items()
                    if key != "collected_at_utc"
                }
                for row in values
            }

        if normalized(previous) == normalized(rows):
            print("[SKIP] column_lineage inchange")
            return

    now = datetime.now(timezone.utc).isoformat()
    for row in rows:
        row["collected_at_utc"] = now

    write_deltalake(
        URI,
        pa.Table.from_pylist(rows, schema=SCHEMA),
        mode="overwrite",
        storage_options=options,
    )

    # Journal permanent : l'instantane est ajoute, jamais ecrase.
    append_snapshot("column_lineage", rows, "lineage_id", options)

    table = DeltaTable(
        URI, storage_options=options
    )

    print(
        "[OK] column_lineage :",
        table.to_pyarrow_dataset().count_rows(),
        "correspondances",
        "| Delta v" + str(table.version()),
    )


if __name__ == "__main__":
    main()
