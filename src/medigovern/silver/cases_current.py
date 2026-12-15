
"""Construire la derniere version connue de chaque dossier FAERS.

Utilise MERGE Delta Lake.
Executer dans l'ordre : Q1, Q2, Q3.
La table cases_history reste intacte.
"""
from __future__ import annotations
from medigovern.governance.batch_tracking import is_processed, mark_processed

import argparse
import json
import os
from datetime import datetime, timezone
from pathlib import Path

import duckdb
import pyarrow.dataset as ds
from deltalake import DeltaTable, write_deltalake
from deltalake.schema import Field, PrimitiveType

from medigovern.ingestion.bronze import delta_storage_options
from medigovern.ingestion.landing import QUARTERS

BUCKET = os.getenv("S3_BUCKET", "lakehouse")

HISTORY_URI = (
    f"s3://{BUCKET}/silver/faers/cases_history"
)
CURRENT_URI = (
    f"s3://{BUCKET}/silver/faers/cases_current"
)

REPORTS = Path(
    os.getenv("MEDIGOVERN_REPORT_DIR", "/app/reports")
)

# Colonnes necessaires a la representation courante.
# L'historique conserve toutes les autres valeurs FDA.
CASE_SK_SQL = "md5(CAST(caseid AS VARCHAR))"

COLUMNS = (
    "caseid",
    "primaryid",
    "caseversion_num",
    "fda_date",
    "event_date",
    "age_years",
    "weight_kg",
    "sex_normalized",
    "quality_status",
    "quality_warnings",
    "_batch_id",
    "_source_file",
    "_source_sha256",
    "_ingested_at",
    "_rules_sha256",
    "_silver_processed_at",
)


def run(quarter):
    options = delta_storage_options()

    history = DeltaTable(
        HISTORY_URI,
        storage_options=options,
    )

    historical_data = history.to_pyarrow_dataset()

    missing = (
        set(COLUMNS)
        - set(historical_data.schema.names)
    )

    if missing:
        raise RuntimeError(
            "Champs absents de cases_history : "
            f"{sorted(missing)}"
        )

    selector = ds.field("_batch_id") == quarter

    rows_q = historical_data.count_rows(
        filter=selector
    )

    if rows_q == 0:
        raise RuntimeError(
            f"Aucune declaration Silver pour {quarter}"
        )

    source_sha = historical_data.head(
        1,
        columns=["_source_sha256"],
        filter=selector,
    ).column(0)[0].as_py()

    rules_sha = historical_data.head(
        1,
        columns=["_rules_sha256"],
        filter=selector,
    ).column(0)[0].as_py()

    if is_processed("silver:cases_current", quarter, source_sha, rules_sha):
        print(f"[SKIP] cases_current {quarter} deja enregistre (suivi).")
        return

    REPORTS.mkdir(
        parents=True,
        exist_ok=True,
    )

    output = (
        REPORTS
        / f"silver_cases_current_{quarter}.json"
    )

    # Eviter les MERGE inutiles sur un lot deja traite.
    if output.exists():
        report = json.loads(
            output.read_text(encoding="utf-8")
        )

        if (
            report.get("status") == "SUCCESS"
            and report.get("source_sha256") == source_sha
            and report.get("rules_sha256") == rules_sha
        ):
            print(
                f"[SKIP] cases_current {quarter} "
                "deja traite"
            )
            mark_processed(
                "silver:cases_current", quarter, source_sha, rules_sha,
                status="VERIFIED",
            )
            return

    con = duckdb.connect()
    con.register(
        "history",
        historical_data,
    )

    # Verification : une meme version de dossier
    # ne doit pas etre associee a plusieurs primaryid
    # differents sans investigation.
    conflict = con.execute(
        """
        SELECT
            caseid,
            caseversion_num,
            COUNT(DISTINCT primaryid) AS n
        FROM history
        WHERE _batch_id = ?
        GROUP BY caseid, caseversion_num
        HAVING COUNT(DISTINCT primaryid) > 1
        LIMIT 3
        """,
        [quarter],
    ).fetchall()

    if conflict:
        raise RuntimeError(
            f"Conflits caseid/version dans {quarter} : "
            f"{conflict}"
        )

    # Une seule ligne candidate par dossier dans ce lot.
    # Le plus grand caseversion est prioritaire.
    # Les autres criteres assurent un ordre deterministe.
    names = ", ".join(COLUMNS)

    # Cle technique stable : MD5 du caseid (identifiant FDA),
    # utilisee par Gold a la place de la jointure sur caseid texte.
    incoming = con.execute(
        f"""
        SELECT {names}, {CASE_SK_SQL} AS case_sk
        FROM history
        WHERE _batch_id = ?
        QUALIFY ROW_NUMBER() OVER (
            PARTITION BY caseid
            ORDER BY
                caseversion_num DESC,
                fda_date DESC NULLS LAST,
                primaryid DESC
        ) = 1
        """,
        [quarter],
    ).to_arrow_table()

    if incoming.num_rows == 0:
        raise RuntimeError(
            "Selection courante vide"
        )

    # Securite avant MERGE : une ligne par caseid.
    unique_cases = len(
        set(
            incoming.column("caseid").to_pylist()
        )
    )

    if incoming.num_rows != unique_cases:
        raise RuntimeError(
            "La selection contient des caseid repetes"
        )

    exists = DeltaTable.is_deltatable(
        CURRENT_URI,
        storage_options=options,
    )

    if exists:
        # Tables creees avant case_sk : ajouter la colonne puis la
        # renseigner pour les lignes existantes.
        current = DeltaTable(
            CURRENT_URI,
            storage_options=options,
        )
        if "case_sk" not in [
            f.name for f in current.schema().fields
        ]:
            current.alter.add_columns([
                Field(
                    "case_sk",
                    PrimitiveType("string"),
                    nullable=True,
                )
            ])
            current = DeltaTable(
                CURRENT_URI,
                storage_options=options,
            )
            current.update(
                predicate="case_sk IS NULL",
                updates={"case_sk": CASE_SK_SQL},
            )

    if not exists:
        # Premiere execution, normalement Q1.
        write_deltalake(
            CURRENT_URI,
            incoming,
            mode="error",
            storage_options=options,
        )

        metrics = {
            "operation": "CREATE",
            "num_source_rows": incoming.num_rows,
        }

    else:
        current = DeltaTable(
            CURRENT_URI,
            storage_options=options,
        )

        con.register(
            "incoming",
            incoming,
        )
        con.register(
            "existing",
            current.to_pyarrow_dataset(),
        )

        # Eviter le remplacement arbitraire d'une
        # version identique par un primaryid different.
        conflict = con.execute(
            """
            SELECT
                i.caseid,
                i.caseversion_num,
                i.primaryid,
                e.primaryid
            FROM incoming i
            JOIN existing e
                ON i.caseid = e.caseid
            WHERE
                i.caseversion_num = e.caseversion_num
                AND i.primaryid <> e.primaryid
            LIMIT 3
            """
        ).fetchall()

        if conflict:
            raise RuntimeError(
                "Conflits de version entre trimestres : "
                f"{conflict}"
            )

        # MERGE ACID sur la table Delta courante.
        metrics = (
            current.merge(
                source=incoming,
                predicate=(
                    "target.caseid = source.caseid"
                ),
                source_alias="source",
                target_alias="target",
            )
            .when_matched_update_all(
                predicate=(
                    "source.caseversion_num > "
                    "target.caseversion_num"
                )
            )
            .when_not_matched_insert_all()
            .execute()
        )

    updated = DeltaTable(
        CURRENT_URI,
        storage_options=options,
    )

    dataset = updated.to_pyarrow_dataset()
    total = dataset.count_rows()

    if exists:
        con.unregister("existing")
        con.unregister("incoming")

    con.register(
        "result",
        dataset,
    )

    count_unique = con.execute(
        """
        SELECT COUNT(DISTINCT caseid)
        FROM result
        """
    ).fetchone()[0]

    if total != count_unique:
        raise RuntimeError(
            f"cases_current non unique : "
            f"{total} lignes / "
            f"{count_unique} dossiers"
        )

    mark_processed(
        "silver:cases_current", quarter, source_sha, rules_sha,
        rows=total,
    )

    result = {
        "status": "SUCCESS",
        "quarter": quarter,
        "history_delta_version_read": history.version(),
        "source_sha256": source_sha,
        "rules_sha256": rules_sha,
        "batch_observations": rows_q,
        "batch_distinct_cases": incoming.num_rows,
        "current_rows": total,
        "current_delta_version": updated.version(),
        "merge_metrics": metrics,
        "completed_at_utc": datetime.now(
            timezone.utc
        ).isoformat(),
    }

    output.write_text(
        json.dumps(
            result,
            indent=2,
            default=str,
        ),
        encoding="utf-8",
    )

    print(
        f"[OK] cases_current {quarter} : "
        f"{incoming.num_rows:,} dossiers du lot, "
        f"{total:,} dossiers courants, "
        f"Delta v{updated.version()}"
    )

    print("[MERGE]", metrics)
    print("[RAPPORT]", output)


def main():
    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--quarter",
        required=True,
        choices=(*QUARTERS, "ALL"),
    )

    args = parser.parse_args()

    quarters = (
        QUARTERS
        if args.quarter == "ALL"
        else (args.quarter,)
    )

    for quarter in quarters:
        run(quarter)


if __name__ == "__main__":
    main()
