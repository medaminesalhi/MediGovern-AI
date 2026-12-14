
"""Creer les quatre tables de faits Gold FAERS."""

import argparse

from medigovern.gold.common import build_gold


# ==================================================
# 1. FACT CASES
# ==================================================

FACT_CASES = """
SELECT
    c.caseid,
    c.case_sk,
    c.primaryid,
    c.caseversion_num,
    c._batch_id,
    c.fda_date,
    CAST(date_trunc('month', c.fda_date) AS DATE)
        AS fda_month,
    c.event_date,
    c.age_years,

    CASE
        WHEN c.age_years IS NULL THEN 'UNKNOWN'
        WHEN c.age_years < 0
          OR c.age_years > 120 THEN 'OUT_OF_RANGE'
        WHEN c.age_years < 18 THEN '0-17'
        WHEN c.age_years < 45 THEN '18-44'
        WHEN c.age_years < 65 THEN '45-64'
        ELSE '65+'
    END AS age_group,

    COALESCE(
        NULLIF(TRIM(c.sex_normalized), ''),
        'UNKNOWN'
    ) AS sex_code,

    c.weight_kg,
    c.quality_status AS case_quality_status,
    c._source_file AS case_source_file,
    c._source_sha256 AS case_source_sha256,
    c._rules_sha256 AS case_rules_sha256

FROM cases c
"""


# ==================================================
# 2. FACT DRUGS
# ==================================================

FACT_DRUGS = """
SELECT
    c.caseid,
    c.case_sk,
    c.primaryid,
    c.caseversion_num,
    c._batch_id,

    d.drug_seq_num AS drug_seq,
    d.drugname_normalized AS drug_name,
    d.role_normalized AS drug_role,

    d.quality_status AS relation_quality_status,
    d._source_file AS relation_source_file,
    d._source_sha256 AS relation_source_sha256

FROM cases c
INNER JOIN relation d
    ON c.primaryid = d.primaryid
   AND c._batch_id = d._batch_id
"""


# ==================================================
# 3. FACT REACTIONS
# ==================================================

FACT_REACTIONS = """
SELECT
    c.caseid,
    c.case_sk,
    c.primaryid,
    c.caseversion_num,
    c._batch_id,

    r.reaction_normalized AS reaction_name,

    r.quality_status AS relation_quality_status,
    r._source_file AS relation_source_file,
    r._source_sha256 AS relation_source_sha256

FROM cases c
INNER JOIN relation r
    ON c.primaryid = r.primaryid
   AND c._batch_id = r._batch_id
"""


# ==================================================
# 4. FACT OUTCOMES
# ==================================================

FACT_OUTCOMES = """
SELECT
    c.caseid,
    c.case_sk,
    c.primaryid,
    c.caseversion_num,
    c._batch_id,

    o.outcome_normalized AS outcome_code,

    o.quality_status AS relation_quality_status,
    o._source_file AS relation_source_file,
    o._source_sha256 AS relation_source_sha256

FROM cases c
INNER JOIN relation o
    ON c.primaryid = o.primaryid
   AND c._batch_id = o._batch_id
"""


FACTS = {
    "fact_cases": (
        FACT_CASES,
        {"cases": ("silver", "cases_current")},
    ),
    "fact_drugs": (
        FACT_DRUGS,
        {
            "cases": ("silver", "cases_current"),
            "relation": ("silver", "drug"),
        },
    ),
    "fact_reactions": (
        FACT_REACTIONS,
        {
            "cases": ("silver", "cases_current"),
            "relation": ("silver", "reac"),
        },
    ),
    "fact_outcomes": (
        FACT_OUTCOMES,
        {
            "cases": ("silver", "cases_current"),
            "relation": ("silver", "outc"),
        },
    ),
}


# Partition de chaque ligne source : le lot Silver d'origine.
# Un dossier deplace d'un lot a l'autre modifie les deux lots.
FACT_GROUPS = {
    "fact_cases": {"cases": "_batch_id"},
    "fact_drugs": {"cases": "_batch_id", "relation": "_batch_id"},
    "fact_reactions": {"cases": "_batch_id", "relation": "_batch_id"},
    "fact_outcomes": {"cases": "_batch_id", "relation": "_batch_id"},
}


def main():
    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--table",
        choices=(*FACTS.keys(), "ALL"),
        default="ALL",
    )

    args = parser.parse_args()

    names = (
        FACTS.keys()
        if args.table == "ALL"
        else [args.table]
    )

    for name in names:
        sql, sources = FACTS[name]

        print(f"[RUN] {name}", flush=True)

        build_gold(
            name,
            sql,
            sources,
            partition_by=["_batch_id"],
            source_groups=FACT_GROUPS[name],
        )


if __name__ == "__main__":
    main()
