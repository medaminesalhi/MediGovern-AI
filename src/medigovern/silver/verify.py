
"""Validation finale Bronze -> Silver et integrite FAERS."""

from __future__ import annotations

import json
import os
from datetime import datetime, timezone
from pathlib import Path

import duckdb
import pyarrow.dataset as ds
from deltalake import DeltaTable

from medigovern.ingestion.bronze import (
    bronze_uri,
    delta_storage_options,
)
from medigovern.ingestion.landing import FAMILIES, QUARTERS


BUCKET = os.getenv("S3_BUCKET", "lakehouse")

REPORTS = Path(
    os.getenv("MEDIGOVERN_REPORT_DIR", "/app/reports")
)


def uri(family):
    name = (
        "cases_history"
        if family == "DEMO"
        else family.lower()
    )

    return f"s3://{BUCKET}/silver/faers/{name}"


def main():
    options = delta_storage_options()

    summary = {
        "checked_at_utc": datetime.now(
            timezone.utc
        ).isoformat(),
        "batches": [],
        "referential_warnings": {},
    }

    # 1. Verifier les 21 lots source.
    for family in FAMILIES:

        bronze = DeltaTable(
            bronze_uri(family),
            storage_options=options,
        )

        silver = DeltaTable(
            uri(family),
            storage_options=options,
        )

        bronze_data = bronze.to_pyarrow_dataset()
        silver_data = silver.to_pyarrow_dataset()

        for quarter in QUARTERS:

            predicate = (
                ds.field("_batch_id") == quarter
            )

            source_rows = bronze_data.count_rows(
                filter=predicate
            )
            accepted_rows = silver_data.count_rows(
                filter=predicate
            )

            if family == "DEMO":
                report_path = (
                    REPORTS / f"silver_demo_{quarter}.json"
                )
            else:
                report_path = (
                    REPORTS
                    / f"silver_{family.lower()}_{quarter}.json"
                )

            if not report_path.exists():
                raise RuntimeError(
                    f"Rapport manquant : {report_path}"
                )

            report = json.loads(
                report_path.read_text(
                    encoding="utf-8"
                )
            )

            rejected_rows = report[
                "quarantined_rows"
            ]

            if (
                source_rows
                != accepted_rows + rejected_rows
            ):
                raise RuntimeError(
                    f"Reconciliation echouee "
                    f"{family}/{quarter} : "
                    f"{source_rows} != "
                    f"{accepted_rows}+{rejected_rows}"
                )

            quarantine_uri = (
                f"s3://{BUCKET}/governance/"
                f"quarantine/{family.lower()}"
            )

            if DeltaTable.is_deltatable(
                quarantine_uri,
                storage_options=options,
            ):
                quarantine = DeltaTable(
                    quarantine_uri,
                    storage_options=options,
                )

                q_actual = (
                    quarantine.to_pyarrow_dataset()
                    .count_rows(filter=predicate)
                )
            else:
                q_actual = 0

            if q_actual != rejected_rows:
                raise RuntimeError(
                    f"Quarantaine incoherente "
                    f"{family}/{quarter} : "
                    f"{q_actual} != {rejected_rows}"
                )

            summary["batches"].append({
                "family": family,
                "quarter": quarter,
                "bronze_rows": source_rows,
                "silver_rows": accepted_rows,
                "quarantine_rows": rejected_rows,
                "bronze_delta_version": bronze.version(),
                "silver_delta_version": silver.version(),
            })

            print(
                f"[OK] {family}/{quarter} : "
                f"{source_rows:,} = "
                f"{accepted_rows:,} + "
                f"{rejected_rows:,}"
            )

    # 2. Verifier la version courante des dossiers.
    history = DeltaTable(
        uri("DEMO"),
        storage_options=options,
    )

    current = DeltaTable(
        f"s3://{BUCKET}/silver/faers/cases_current",
        storage_options=options,
    )

    con = duckdb.connect()

    con.register(
        "history",
        history.to_pyarrow_dataset(),
    )

    con.register(
        "current_cases",
        current.to_pyarrow_dataset(),
    )

    missing_latest = con.execute(
        """
        WITH latest AS (
            SELECT
                caseid,
                MAX(caseversion_num) AS version
            FROM history
            GROUP BY caseid
        )
        SELECT COUNT(*)
        FROM latest l
        LEFT JOIN current_cases c
            ON l.caseid = c.caseid
        WHERE
            c.caseid IS NULL
            OR c.caseversion_num <> l.version
        """
    ).fetchone()[0]

    duplicate_current = con.execute(
        """
        SELECT
            COUNT(*) - COUNT(DISTINCT caseid)
        FROM current_cases
        """
    ).fetchone()[0]

    if missing_latest or duplicate_current:
        raise RuntimeError(
            "cases_current incorrect : "
            f"obsoletes={missing_latest}, "
            f"doublons={duplicate_current}"
        )

    summary["cases_current"] = {
        "rows": (
            current.to_pyarrow_dataset()
            .count_rows()
        ),
        "delta_version": current.version(),
        "missing_latest": missing_latest,
    }

    print(
        "[OK] cases_current : "
        f"{summary['cases_current']['rows']:,} "
        "dossiers uniques et a jour"
    )

    # 3. Rechercher les references sans DEMO.
    # Signaler ces cas sans supprimer automatiquement.
    for family in (
        f for f in FAMILIES if f != "DEMO"
    ):
        table = DeltaTable(
            uri(family),
            storage_options=options,
        )

        con.register(
            "relation",
            table.to_pyarrow_dataset(),
        )

        orphans = con.execute(
            """
            SELECT COUNT(*)
            FROM relation r
            WHERE NOT EXISTS (
                SELECT 1
                FROM history h
                WHERE h.primaryid = r.primaryid
            )
            """
        ).fetchone()[0]

        summary["referential_warnings"][
            family
        ] = orphans

        print(
            f"[REF] {family} : {orphans:,} "
            "reference(s) sans DEMO dans Silver"
        )

        con.unregister("relation")

    # 4. Verifier les liens INDI/THER vers DRUG.
    con.register(
        "drug",
        DeltaTable(
            uri("DRUG"),
            storage_options=options,
        ).to_pyarrow_dataset(),
    )

    for family, key in (
        ("INDI", "indi_drug_seq_num"),
        ("THER", "dsg_drug_seq_num"),
    ):
        con.register(
            "relation",
            DeltaTable(
                uri(family),
                storage_options=options,
            ).to_pyarrow_dataset(),
        )

        wrong = con.execute(
            f"""
            SELECT COUNT(*)
            FROM relation r
            WHERE
                r.{key} IS NOT NULL
                AND NOT EXISTS (
                    SELECT 1
                    FROM drug d
                    WHERE
                        d.primaryid = r.primaryid
                        AND d.drug_seq_num = r.{key}
                )
            """
        ).fetchone()[0]

        summary["referential_warnings"][
            f"{family}_drug_seq"
        ] = wrong

        print(
            f"[REF] {family} : {wrong:,} "
            "sequence(s) sans DRUG correspondant"
        )

        con.unregister("relation")

    # 5. Rapport global.
    REPORTS.mkdir(
        parents=True,
        exist_ok=True,
    )

    output = REPORTS / "silver_validation.json"

    output.write_text(
        json.dumps(
            summary,
            indent=2,
            ensure_ascii=False,
        ),
        encoding="utf-8",
    )

    print(
        "[SUCCESS] Verification Silver terminee."
    )
    print(f"[REPORT] {output}")


if __name__ == "__main__":
    main()
