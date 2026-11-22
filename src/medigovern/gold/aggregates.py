
"""Construire les six agregations Gold FAERS."""

import argparse
import os

from medigovern.gold.common import build_gold


# Nombre minimal de dossiers pour afficher une paire.
MIN_PAIR_REPORTS = max(
    1,
    int(os.getenv("MEDIGOVERN_MIN_PAIR_REPORTS", "5")),
)


# ==================================================
# 1. TENDANCES TEMPORELLES
# ==================================================

REPORTING_TRENDS = """
SELECT
    'FDA_RECEIPT_MONTH' AS time_basis,
    COALESCE(strftime(fda_month, '%Y-%m'), 'UNKNOWN')
        AS period,
    COUNT(*) AS report_count,
    COUNT(*) FILTER (
        WHERE case_quality_status = 'WARNING'
    ) AS warning_report_count
FROM cases
GROUP BY 1, 2

UNION ALL

SELECT
    'LATEST_SOURCE_BATCH' AS time_basis,
    _batch_id AS period,
    COUNT(*) AS report_count,
    COUNT(*) FILTER (
        WHERE case_quality_status = 'WARNING'
    ) AS warning_report_count
FROM cases
GROUP BY 1, 2
"""


# ==================================================
# 2. PROFILS DEMOGRAPHIQUES
# ==================================================

DEMOGRAPHICS = """
SELECT
    age_group,
    sex_code,
    COUNT(*) AS report_count,
    COUNT(*) FILTER (
        WHERE case_quality_status = 'WARNING'
    ) AS warning_report_count
FROM cases
GROUP BY age_group, sex_code
"""


# ==================================================
# 3. MEDICAMENTS LES PLUS MENTIONNES
# ==================================================

DRUG_REPORTS = """
SELECT
    COALESCE(drug_name, 'UNKNOWN') AS drug_name,
    COALESCE(drug_role, 'UNKNOWN') AS drug_role,
    COUNT(DISTINCT caseid) AS report_count,
    COUNT(*) AS mention_count
FROM drugs
GROUP BY 1, 2
"""


# ==================================================
# 4. REACTIONS LES PLUS MENTIONNEES
# ==================================================

REACTION_REPORTS = """
SELECT
    COALESCE(reaction_name, 'UNKNOWN') AS reaction_name,
    COUNT(DISTINCT caseid) AS report_count,
    COUNT(*) AS mention_count
FROM reactions
GROUP BY 1
"""


# ==================================================
# 5. CO-DECLARATIONS MEDICAMENT - REACTION
# ==================================================

DRUG_REACTION_PAIRS = f"""
WITH distinct_drugs AS (
    SELECT DISTINCT
        caseid,
        drug_name,
        COALESCE(drug_role, 'UNKNOWN') AS drug_role
    FROM drugs
    WHERE drug_name IS NOT NULL
),
distinct_reactions AS (
    SELECT DISTINCT
        caseid,
        reaction_name
    FROM reactions
    WHERE reaction_name IS NOT NULL
)
SELECT
    d.drug_name,
    d.drug_role,
    r.reaction_name,
    COUNT(*) AS report_count
FROM distinct_drugs d
INNER JOIN distinct_reactions r
    ON d.caseid = r.caseid
GROUP BY
    d.drug_name,
    d.drug_role,
    r.reaction_name
HAVING COUNT(*) >= {MIN_PAIR_REPORTS}
"""


# ==================================================
# 6. CONSEQUENCES RAPPORTEES
# ==================================================

OUTCOME_REPORTS = """
SELECT
    COALESCE(outcome_code, 'UNKNOWN') AS outcome_code,
    COUNT(DISTINCT caseid) AS report_count,
    COUNT(*) AS mention_count
FROM outcomes
GROUP BY 1
"""


AGGREGATES = {
    "agg_reporting_trends": (
        REPORTING_TRENDS,
        {"cases": ("gold", "fact_cases")},
    ),
    "agg_demographics": (
        DEMOGRAPHICS,
        {"cases": ("gold", "fact_cases")},
    ),
    "agg_drug_reports": (
        DRUG_REPORTS,
        {"drugs": ("gold", "fact_drugs")},
    ),
    "agg_reaction_reports": (
        REACTION_REPORTS,
        {"reactions": ("gold", "fact_reactions")},
    ),
    "agg_drug_reaction_pairs": (
        DRUG_REACTION_PAIRS,
        {
            "drugs": ("gold", "fact_drugs"),
            "reactions": ("gold", "fact_reactions"),
        },
    ),
    "agg_outcome_reports": (
        OUTCOME_REPORTS,
        {"outcomes": ("gold", "fact_outcomes")},
    ),
}


def main():
    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--table",
        choices=(*AGGREGATES.keys(), "ALL"),
        default="ALL",
    )

    args = parser.parse_args()

    names = (
        AGGREGATES.keys()
        if args.table == "ALL"
        else [args.table]
    )

    for name in names:
        sql, sources = AGGREGATES[name]

        print(f"[RUN] {name}", flush=True)

        build_gold(name, sql, sources)


if __name__ == "__main__":
    main()
