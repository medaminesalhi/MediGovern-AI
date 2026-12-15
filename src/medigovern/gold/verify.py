
"""Validation des dix tables Gold MediGovern AI."""

import json
import os
from datetime import datetime, timezone
from pathlib import Path

import duckdb

from medigovern.gold.common import (
    open_table,
    table_uri,
)
from medigovern.ingestion.bronze import delta_storage_options


FACTS = (
    "fact_cases",
    "fact_drugs",
    "fact_reactions",
    "fact_outcomes",
)

AGGREGATES = (
    "agg_reporting_trends",
    "agg_demographics",
    "agg_drug_reports",
    "agg_reaction_reports",
    "agg_drug_reaction_pairs",
    "agg_outcome_reports",
)

REPORTS = Path(os.getenv("MEDIGOVERN_REPORT_DIR", "/app/reports"))


def scalar(query, **datasets):
    """Executer une requete SQL qui retourne un nombre."""
    con = duckdb.connect(database=":memory:")

    try:
        for alias, data in datasets.items():
            con.register(alias, data)

        result = con.sql(query).fetchall()

        return int(result[0][0] or 0)

    finally:
        con.close()


def main():
    options = delta_storage_options()
    tables = {}
    versions = {}
    counts = {}

    # 1. Verifier les dix tables et leurs rapports.
    for name in FACTS + AGGREGATES:
        table = open_table("gold", name, options)
        dataset = table.to_pyarrow_dataset()

        tables[name] = dataset
        versions[name] = table.version()
        counts[name] = dataset.count_rows()

        path = REPORTS / f"gold_{name}.json"
        report = json.loads(
            path.read_text(encoding="utf-8")
        )

        if (
            report.get("status") != "SUCCESS"
            or report.get("rows") != counts[name]
            or report.get("gold_version") != versions[name]
        ):
            raise RuntimeError(
                f"Rapport Gold incoherent : {name}"
            )

        print(
            f"[OK] {name} : {counts[name]:,} lignes"
        )

    # 2. fact_cases = cases_current.
    current = open_table(
        "silver", "cases_current", options
    ).to_pyarrow_dataset()

    cases = tables["fact_cases"]

    if counts["fact_cases"] != current.count_rows():
        raise RuntimeError(
            "fact_cases ne correspond pas a cases_current"
        )

    duplicate = scalar(
        """
        SELECT COUNT(*) - COUNT(DISTINCT caseid)
        FROM cases
        """,
        cases=cases,
    )

    if duplicate:
        raise RuntimeError(
            f"{duplicate} doublons caseid dans fact_cases"
        )

    print("[OK] fact_cases : un dossier par caseid")

    # 3. Verifier chaque jointure avec la source Silver.
    checks = {
        "fact_drugs": "drug",
        "fact_reactions": "reac",
        "fact_outcomes": "outc",
    }

    for fact_name, silver_name in checks.items():
        relation = open_table(
            "silver", silver_name, options
        ).to_pyarrow_dataset()

        expected = scalar(
            """
            SELECT COUNT(*)
            FROM cases c
            JOIN relation r
              ON c.primaryid = r.primaryid
             AND c._batch_id = r._batch_id
            """,
            cases=current,
            relation=relation,
        )

        actual = counts[fact_name]

        if actual != expected:
            raise RuntimeError(
                f"{fact_name} : "
                f"{actual} lignes, attendu {expected}"
            )

        print(
            f"[OK] {fact_name} : "
            "jointure Silver reconciliee"
        )

    # 4. Les regroupements qui partitionnent les
    # dossiers doivent retrouver le total de cases.
    for time_basis in (
        "FDA_RECEIPT_MONTH",
        "LATEST_SOURCE_BATCH",
    ):
        total = scalar(
            f"""
            SELECT SUM(report_count)
            FROM trends
            WHERE time_basis = '{time_basis}'
            """,
            trends=tables["agg_reporting_trends"],
        )

        if total != counts["fact_cases"]:
            raise RuntimeError(
                f"Tendance {time_basis} incorrecte"
            )

    demographic_total = scalar(
        """
        SELECT SUM(report_count)
        FROM demographics
        """,
        demographics=tables["agg_demographics"],
    )

    if demographic_total != counts["fact_cases"]:
        raise RuntimeError(
            "Total demographique incorrect"
        )

    print("[OK] Tendances et demographie reconciliees")

    # 5. Les sommes de mentions doivent correspondre
    # aux tables de faits, sans DISTINCT.
    checks_aggregates = {
        "agg_drug_reports": "fact_drugs",
        "agg_reaction_reports": "fact_reactions",
        "agg_outcome_reports": "fact_outcomes",
    }

    for aggregate_name, fact_name in checks_aggregates.items():
        total = scalar(
            """
            SELECT SUM(mention_count)
            FROM aggregate
            """,
            aggregate=tables[aggregate_name],
        )

        if total != counts[fact_name]:
            raise RuntimeError(
                f"{aggregate_name} : mentions incorrectes"
            )

        print(f"[OK] {aggregate_name} : mentions coherentes")

    # 6. Aucune paire ne peut etre declaree dans plus
    # de dossiers que le total de dossiers courants.
    bad_pairs = scalar(
        """
        SELECT COUNT(*)
        FROM pairs
        WHERE report_count <= 0
           OR report_count > ?
        """.replace("?", str(counts["fact_cases"])),
        pairs=tables["agg_drug_reaction_pairs"],
    )

    if bad_pairs:
        raise RuntimeError(
            f"{bad_pairs} paires ont un comptage invalide"
        )

    print("[OK] Co-declarations : comptages plausibles")

    # 7. Rapport global.
    report = {
        "status": "SUCCESS",
        "validated_at_utc": datetime.now(
            timezone.utc
        ).isoformat(),
        "fact_cases_unique": True,
        "silver_current_rows": current.count_rows(),
        "gold_counts": counts,
        "gold_versions": versions,
        "gold_tables": {
            name: table_uri("gold", name)
            for name in FACTS + AGGREGATES
        },
    }

    REPORTS.mkdir(parents=True, exist_ok=True)

    destination = REPORTS / "gold_validation.json"
    temporary = REPORTS / "gold_validation.json.tmp"

    temporary.write_text(
        json.dumps(report, indent=2),
        encoding="utf-8",
    )

    temporary.replace(destination)

    print("\n[SUCCESS] Gold V1 valide.")
    print("[REPORT]", destination)


if __name__ == "__main__":
    main()
