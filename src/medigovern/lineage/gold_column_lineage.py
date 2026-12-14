
"""Lineage detaille des colonnes des dix tables Gold."""

import json

from deltalake import DeltaTable

from medigovern.ingestion.bronze import delta_storage_options

from medigovern.governance.gold_registry import (
    digest,
    load_gold,
    now_utc,
    reconcile,
)


def definitions():
    """Origines et transformations connues des colonnes Gold."""

    result = {}

    def add(target, output, alias, fields, action="COPY"):
        result.setdefault(target, []).append(
            (output, alias, fields, action)
        )

    # 1. FACT_CASES
    for field in (
        "caseid", "primaryid", "caseversion_num", "_batch_id",
        "fda_date", "event_date", "age_years", "weight_kg",
        "case_sk",
    ):
        add("fact_cases", field, "cases", [field])

    for target, source, action in (
        ("fda_month", "fda_date", "DATE_TRUNC_MONTH"),
        ("age_group", "age_years", "CASE_AGE_BRACKETS"),
        ("sex_code", "sex_normalized", "COALESCE_UNKNOWN"),
        ("case_quality_status", "quality_status", "RENAME"),
        ("case_source_file", "_source_file", "RENAME"),
        ("case_source_sha256", "_source_sha256", "RENAME"),
        ("case_rules_sha256", "_rules_sha256", "RENAME"),
    ):
        add("fact_cases", target, "cases", [source], action)

    # 2. AUTRES TABLES DE FAITS
    relation_fields = {
        "fact_drugs": {
            "drug_seq": "drug_seq_num",
            "drug_name": "drugname_normalized",
            "drug_role": "role_normalized",
        },
        "fact_reactions": {
            "reaction_name": "reaction_normalized",
        },
        "fact_outcomes": {
            "outcome_code": "outcome_normalized",
        },
    }

    for target, fields in relation_fields.items():

        for field in (
            "caseid", "primaryid",
            "caseversion_num", "_batch_id",
            "case_sk",
        ):
            add(target, field, "cases", [field])

        for output, source in {
            **fields,
            "relation_quality_status": "quality_status",
            "relation_source_file": "_source_file",
            "relation_source_sha256": "_source_sha256",
        }.items():
            add(target, output, "relation", [source], "RENAME")

    # 3. TENDANCES
    for output, fields, action in (
        ("time_basis", [], "SQL_CONSTANT_BY_BRANCH"),
        ("period", ["fda_month", "_batch_id"], "PERIOD_BY_BRANCH"),
        ("report_count", ["caseid"], "COUNT_ROWS"),
        (
            "warning_report_count",
            ["case_quality_status"],
            "COUNT_IF_WARNING",
        ),
    ):
        add(
            "agg_reporting_trends",
            output, "cases", fields, action,
        )

    # 4. DEMOGRAPHIE
    for output, fields, action in (
        ("age_group", ["age_group"], "GROUP_BY"),
        ("sex_code", ["sex_code"], "GROUP_BY"),
        ("report_count", ["caseid"], "COUNT_ROWS"),
        (
            "warning_report_count",
            ["case_quality_status"],
            "COUNT_IF_WARNING",
        ),
    ):
        add(
            "agg_demographics",
            output, "cases", fields, action,
        )

    # 5. MEDICAMENTS, REACTIONS ET CONSEQUENCES
    for target, alias, group_fields in (
        ("agg_drug_reports", "drugs", ("drug_name", "drug_role")),
        ("agg_reaction_reports", "reactions", ("reaction_name",)),
        ("agg_outcome_reports", "outcomes", ("outcome_code",)),
    ):

        for field in group_fields:
            add(target, field, alias, [field], "GROUP_BY")

        add(
            target, "report_count", alias,
            ["caseid"], "COUNT_DISTINCT",
        )

        add(
            target, "mention_count", alias,
            ["caseid"], "COUNT_ROWS",
        )

    # 6. CO-DECLARATIONS MEDICAMENT - REACTION
    for field in ("drug_name", "drug_role"):
        add(
            "agg_drug_reaction_pairs",
            field, "drugs", [field], "DISTINCT_GROUP_BY",
        )

    add(
        "agg_drug_reaction_pairs",
        "reaction_name", "reactions",
        ["reaction_name"], "DISTINCT_GROUP_BY",
    )

    add(
        "agg_drug_reaction_pairs",
        "report_count", "drugs",
        ["caseid"], "DISTINCT_JOIN_COUNT_WITH_REACTIONS",
    )

    add(
        "agg_drug_reaction_pairs",
        "report_count", "reactions",
        ["caseid"], "DISTINCT_JOIN_COUNT_WITH_DRUGS",
    )

    # 7. PARTITIONS ET DIMENSION DE REFERENCE
    add(
        "agg_drug_reports",
        "drug_bucket", "drugs", ["drug_name"], "MD5_BUCKET_16",
    )
    add(
        "agg_reaction_reports",
        "reaction_bucket", "reactions", ["reaction_name"],
        "MD5_BUCKET_16",
    )
    add(
        "agg_drug_reaction_pairs",
        "drug_bucket", "drugs", ["drug_name"], "MD5_BUCKET_16",
    )
    add(
        "agg_outcome_reports",
        "outcome_description", "dim_outcomes",
        ["outcome_description"], "LEFT_JOIN_ON_OUTCOME_CODE",
    )

    return result


def main():
    gold = load_gold()
    mapping = definitions()
    now = now_utc()
    options = delta_storage_options()

    rows = []

    for name, (target_uri, target_table, _, report) in gold.items():

        expected = set(
            target_table.to_pyarrow_dataset().schema.names
        )

        provided = {
            output
            for output, _, _, _ in mapping[name]
        }

        if expected != provided:
            raise RuntimeError(
                f"{name}: cible non couverte {expected - provided}"
            )

        sources = report["input_versions"]

        for output, alias, fields, action in mapping[name]:

            source = sources[alias]
            source_uri = source["uri"]

            schema = DeltaTable(
                source_uri,
                storage_options=options,
            ).to_pyarrow_dataset().schema

            missing = set(fields) - set(schema.names)

            if missing:
                raise RuntimeError(
                    f"{name}.{output}: colonnes absentes {missing}"
                )

            rows.append({
                "lineage_id": digest(
                    f"{source_uri}|{target_uri}|{output}|{action}"
                ),
                "source_table": source_uri,
                "source_columns_json": json.dumps(fields),
                "target_table": target_uri,
                "target_column": output,
                "transformation": action,
                "source_delta_version": source["version"],
                "target_delta_version": target_table.version(),
                "collected_at_utc": now,
            })

    # 72 relations : 64 precedentes + case_sk (4 tables), 3 seaux de
    # partition et outcome_description (dimension de reference).
    if len(rows) != 72:
        raise RuntimeError(
            f"72 relations Gold attendues, obtenu {len(rows)}"
        )

    reconcile(
        "column_lineage",
        rows,
        "lineage_id",
        lambda r: "/gold/faers/" in r["target_table"],
    )


if __name__ == "__main__":
    main()
