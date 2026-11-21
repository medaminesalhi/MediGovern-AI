
"""MediGovern AI - Audit de preparation Silver.

Verifie les 7 tables Bronze et mesure la qualite DEMO.
Aucune table Bronze n'est modifiee.
"""

from __future__ import annotations

import argparse
import json
import os

from datetime import datetime, timezone
from pathlib import Path

import pyarrow.dataset as ds

from deltalake import DeltaTable

from medigovern.ingestion.bronze import (
    delta_storage_options,
)
from medigovern.ingestion.landing import (
    FAMILIES,
    QUARTERS,
)


BUCKET = os.getenv("S3_BUCKET", "lakehouse")

REPORT_DIR = Path(
    os.getenv(
        "MEDIGOVERN_REPORT_DIR",
        "/app/reports",
    )
)

REQUIRED_METADATA = {
    "_batch_id",
    "_source_file",
    "_ingested_at",
}

DEMO_FIELDS = {
    "primaryid",
    "caseid",
    "caseversion",
    "fda_dt",
    "age",
    "age_cod",
    "sex",
    "event_dt",
}


def load_bronze(family: str):
    """Ouvrir une table Delta depuis SeaweedFS."""

    uri = (
        f"s3://{BUCKET}/bronze/faers/"
        f"{family.lower()}"
    )

    table = DeltaTable(
        uri,
        storage_options=delta_storage_options(),
    )

    return table


def inspect_tables(quarter: str):
    """Inventorier les 7 tables Bronze."""

    results = {}
    tables = {}

    for family in FAMILIES:

        table = load_bronze(family)
        dataset = table.to_pyarrow_dataset()

        columns = set(dataset.schema.names)

        missing = REQUIRED_METADATA - columns

        if missing:
            raise ValueError(
                f"{family}: colonnes manquantes "
                f"{sorted(missing)}"
            )

        if "primaryid" not in columns:
            raise ValueError(
                f"{family}: primaryid manquant"
            )

        rows = dataset.count_rows(
            filter=ds.field("_batch_id") == quarter
        )

        if rows == 0:
            raise ValueError(
                f"{family}: aucune ligne "
                f"pour {quarter}"
            )

        results[family] = {
            "delta_version": table.version(),
            "row_count": rows,
            "column_count": len(columns),
            "columns": sorted(columns),
        }

        tables[family] = table

        print(
            f"[OK] {family:5s} "
            f"| lignes={rows:,} "
            f"| version={table.version()}"
        )

    return results, tables


def parse_fda_date(value):
    """Verifier une date au format AAAAMMJJ."""

    from datetime import datetime

    if not value:
        return False

    try:
        datetime.strptime(
            value.strip(),
            "%Y%m%d",
        )
        return True
    except (ValueError, TypeError):
        return False


def profile_demo(table, quarter):
    """Calculer les indicateurs de qualite DEMO."""

    dataset = table.to_pyarrow_dataset()

    absent = DEMO_FIELDS - set(
        dataset.schema.names
    )

    if absent:
        raise ValueError(
            f"DEMO: colonnes manquantes "
            f"{sorted(absent)}"
        )

    counters = {
        "total": 0,
        "missing_primaryid": 0,
        "missing_caseid": 0,
        "invalid_caseversion": 0,
        "invalid_fda_date": 0,
        "duplicate_primaryid": 0,
        "missing_age": 0,
        "missing_event_date": 0,
        "unexpected_sex": 0,
        "inconsistent_age_unit": 0,
    }

    seen_primaryids = set()

    reader = dataset.to_batches(
        columns=sorted(DEMO_FIELDS),
        filter=ds.field("_batch_id") == quarter,
        batch_size=50000,
    )

    for batch in reader:

        for record in batch.to_pylist():

            counters["total"] += 1

            primaryid = (
                record.get("primaryid") or ""
            ).strip()

            caseid = (
                record.get("caseid") or ""
            ).strip()

            caseversion = (
                record.get("caseversion") or ""
            ).strip()

            fda_dt = (
                record.get("fda_dt") or ""
            ).strip()

            sex = (
                record.get("sex") or ""
            ).strip().upper()

            age = (
                record.get("age") or ""
            ).strip()

            age_cod = (
                record.get("age_cod") or ""
            ).strip()

            event_dt = (
                record.get("event_dt") or ""
            ).strip()

            # Regle critique Q01
            if not primaryid:
                counters["missing_primaryid"] += 1

            # Regle critique Q02
            if not caseid:
                counters["missing_caseid"] += 1

            # Regle critique Q03
            if (
                not caseversion.isdigit()
                or int(caseversion) < 1
            ):
                counters["invalid_caseversion"] += 1

            # Regle critique Q04
            if not parse_fda_date(fda_dt):
                counters["invalid_fda_date"] += 1

            # Regle critique Q05
            if primaryid:
                if primaryid in seen_primaryids:
                    counters["duplicate_primaryid"] += 1
                else:
                    seen_primaryids.add(primaryid)

            # Indicateurs informatifs
            if not age:
                counters["missing_age"] += 1

            if not event_dt:
                counters["missing_event_date"] += 1

            if sex not in ("M", "F", "UNK", ""):
                counters["unexpected_sex"] += 1

            if bool(age) != bool(age_cod):
                counters["inconsistent_age_unit"] += 1

    total = counters["total"]

    percentages = {}

    for key, value in counters.items():

        if key == "total":
            continue

        percentages[key] = round(
            value / total * 100, 2
        ) if total else 0.0

    return {
        "counts": counters,
        "percentages": percentages,
        "critical_rules": [
            "missing_primaryid",
            "missing_caseid",
            "invalid_caseversion",
            "invalid_fda_date",
            "duplicate_primaryid",
        ],
        "informational_rules": [
            "missing_age",
            "missing_event_date",
            "unexpected_sex",
            "inconsistent_age_unit",
        ],
    }


def main():

    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--quarter",
        required=True,
        choices=QUARTERS,
    )

    args = parser.parse_args()

    quarter = args.quarter

    print(
        f"\n=== SILVER READINESS {quarter} ==="
    )

    inventory, tables = inspect_tables(
        quarter
    )

    quality = profile_demo(
        tables["DEMO"],
        quarter,
    )

    if (
        quality["counts"]["total"]
        != inventory["DEMO"]["row_count"]
    ):
        raise RuntimeError(
            "Comptage DEMO incoherent"
        )

    report = {
        "batch_id": quarter,
        "checked_at_utc": datetime.now(
            timezone.utc
        ).isoformat(),
        "bronze_inventory": inventory,
        "demo_quality": quality,
    }

    REPORT_DIR.mkdir(
        parents=True,
        exist_ok=True,
    )

    output = (
        REPORT_DIR
        / f"silver_readiness_{quarter}.json"
    )

    output.write_text(
        json.dumps(
            report,
            indent=2,
            ensure_ascii=False,
        ),
        encoding="utf-8",
    )

    print("\n=== QUALITY RESULTS ===")

    print(json.dumps(
        quality["counts"],
        indent=2,
    ))

    print(
        f"\n[REPORT] {output}"
    )

    print(
        "[SUCCESS] Audit Bronze termine."
    )


if __name__ == "__main__":
    main()
