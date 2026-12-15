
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
    COALESCE(o.outcome_code, 'UNKNOWN') AS outcome_code,
    COALESCE(d.outcome_description, 'Code non reference')
        AS outcome_description,
    COUNT(DISTINCT o.caseid) AS report_count,
    COUNT(*) AS mention_count
FROM outcomes o
LEFT JOIN dim_outcomes d
    ON o.outcome_code = d.outcome_code
GROUP BY 1, 2
"""


# ==================================================
# PARTITIONNEMENT DES AGREGATS
# ==================================================
#
# Chaque agregat est partitionne sur une colonne a faible
# cardinalite. Une modification de dossier ne reecrit que les
# partitions contenant les groupes touches.
#
# Les medicaments, reactions et paires sont repartis dans
# 16 seaux stables (MD5 du libelle). Le seau est calcule en SQL
# et reste identique d'une execution a l'autre.

def _bucket(expr):
    return (
        "LPAD(CAST(("
        f"CAST(('0x' || SUBSTR(md5(CAST({expr} AS VARCHAR)), 1, 8))"
        " AS BIGINT) % 16) AS VARCHAR), 2, '0')"
    )


DRUG_REPORTS_PARTITIONED = f"""
SELECT *, {_bucket("drug_name")} AS drug_bucket
FROM ({DRUG_REPORTS})
"""

REACTION_REPORTS_PARTITIONED = f"""
SELECT *, {_bucket("reaction_name")} AS reaction_bucket
FROM ({REACTION_REPORTS})
"""

DRUG_REACTION_PAIRS_PARTITIONED = f"""
SELECT *, {_bucket("drug_name")} AS drug_bucket
FROM ({DRUG_REACTION_PAIRS})
"""


AGGREGATES = {
    "agg_reporting_trends": (
        REPORTING_TRENDS,
        {"cases": ("gold", "fact_cases")},
        "time_basis",
    ),
    "agg_demographics": (
        DEMOGRAPHICS,
        {"cases": ("gold", "fact_cases")},
        "sex_code",
    ),
    "agg_drug_reports": (
        DRUG_REPORTS_PARTITIONED,
        {"drugs": ("gold", "fact_drugs")},
        "drug_bucket",
    ),
    "agg_reaction_reports": (
        REACTION_REPORTS_PARTITIONED,
        {"reactions": ("gold", "fact_reactions")},
        "reaction_bucket",
    ),
    "agg_drug_reaction_pairs": (
        DRUG_REACTION_PAIRS_PARTITIONED,
        {
            "drugs": ("gold", "fact_drugs"),
            "reactions": ("gold", "fact_reactions"),
        },
        "drug_bucket",
    ),
    "agg_outcome_reports": (
        OUTCOME_REPORTS,
        {
            "outcomes": ("gold", "fact_outcomes"),
            "dim_outcomes": ("silver", "dim_outcomes"),
        },
        "outcome_code",
    ),
}


# Partition de chaque ligne source, alignee sur la partition de l'agregat.
# None : la source ne peut pas etre decoupee, toute modification impose
# le recalcul complet de l'agregat (ex. reactions pour les paires).
AGG_GROUPS = {
    "agg_reporting_trends": {"cases": None},
    "agg_demographics": {"cases": "sex_code"},
    "agg_drug_reports": {
        "drugs": _bucket("COALESCE(drug_name, 'UNKNOWN')"),
    },
    "agg_reaction_reports": {
        "reactions": _bucket("COALESCE(reaction_name, 'UNKNOWN')"),
    },
    "agg_drug_reaction_pairs": {
        "drugs": _bucket("COALESCE(drug_name, 'UNKNOWN')"),
        "reactions": None,
    },
    "agg_outcome_reports": {
        "outcomes": "COALESCE(outcome_code, 'UNKNOWN')",
        "dim_outcomes": None,
    },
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
        sql, sources, partition = AGGREGATES[name]

        print(f"[RUN] {name}", flush=True)

        build_gold(
            name,
            sql,
            sources,
            partition_by=partition,
            source_groups=AGG_GROUPS[name],
        )


if __name__ == "__main__":
    main()
