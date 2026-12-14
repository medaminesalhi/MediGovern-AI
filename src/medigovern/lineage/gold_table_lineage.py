
"""Etendre le table_lineage a Silver -> Gold et Gold Facts -> Aggregates."""

from medigovern.governance.gold_registry import (
    digest,
    load_gold,
    now_utc,
    reconcile,
)


OPERATIONS = {
    "fact_cases": "SELECT_CURRENT_REPORTS_AND_AGE_GROUP",
    "fact_drugs": "JOIN_CASES_CURRENT_AND_DRUG",
    "fact_reactions": "JOIN_CASES_CURRENT_AND_REAC",
    "fact_outcomes": "JOIN_CASES_CURRENT_AND_OUTC",
    "agg_reporting_trends": "GROUP_BY_FDA_DATE_OR_BATCH",
    "agg_demographics": "GROUP_BY_AGE_AND_SEX",
    "agg_drug_reports": "COUNT_DISTINCT_CASEID_BY_DRUG_ROLE",
    "agg_reaction_reports": "COUNT_DISTINCT_CASEID_BY_REACTION",
    "agg_drug_reaction_pairs": "DEDUPLICATE_AND_COUNT_COOCCURRENCES",
    "agg_outcome_reports": "COUNT_DISTINCT_CASEID_BY_OUTCOME",
}


def main():
    gold = load_gold()
    now = now_utc()
    rows = []

    for name, (target, table, _, report) in gold.items():

        for source in report["input_versions"].values():
            src = source["uri"]
            period = "2026Q1-2026Q3"

            rows.append({
                "edge_id": digest(
                    f"{period}|{src}|{target}"
                ),
                "quarter": period,
                "source_asset": src,
                "target_asset": target,
                "transformation": OPERATIONS[name],
                "source_delta_version": source["version"],
                "target_delta_version": table.version(),
                "source_sha256": None,
                "rules_sha256": None,
                "run_id": None,
                "evidence_file": f"gold_{name}.json",
                "collected_at_utc": now,
            })

    # 15 relations : 14 precedentes + dim_outcomes -> agg_outcome_reports.
    if len(rows) != 15:
        raise RuntimeError(
            f"15 relations Gold attendues, obtenu {len(rows)}"
        )

    reconcile(
        "table_lineage",
        rows,
        "edge_id",
        lambda r: "/gold/faers/" in r["target_asset"],
    )


if __name__ == "__main__":
    main()
