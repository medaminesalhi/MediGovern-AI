"""Point d'entree unique MediGovern AI.

Usage :
    python -m medigovern.cli --help
    python -m medigovern.cli <commande> [options du module]

Chaque commande delegue au module Python correspondant. Les options
qui suivent la commande sont transmises telles quelles au module.
"""

import importlib
import sys


# Commande -> module, dans l'ordre du pipeline.
COMMANDS = {
    # Landing et Bronze
    "create-bucket": "medigovern.ingestion.create_bucket",
    "landing": "medigovern.ingestion.landing",
    "bronze": "medigovern.ingestion.bronze",
    # Silver
    "audit": "medigovern.silver.audit",
    "demo": "medigovern.silver.demo",
    "relations": "medigovern.silver.relations",
    "cases-current": "medigovern.silver.cases_current",
    "dim-outcomes": "medigovern.silver.dim_outcomes",
    "silver-verify": "medigovern.silver.verify",
    # Governance et lignage
    "quality-results": "medigovern.governance.quality_results",
    "anomalies": "medigovern.governance.anomalies",
    "batch-runs": "medigovern.governance.batch_runs",
    "data-catalog": "medigovern.governance.data_catalog",
    "table-lineage": "medigovern.lineage.table_lineage",
    "column-lineage": "medigovern.lineage.column_lineage",
    # Gold
    "gold-build": "medigovern.gold.build_all",
    "facts": "medigovern.gold.facts",
    "aggregates": "medigovern.gold.aggregates",
    "gold-verify": "medigovern.gold.verify",
    "gold-table-lineage": "medigovern.lineage.gold_table_lineage",
    "gold-column-lineage": "medigovern.lineage.gold_column_lineage",
    "gold-registry": "medigovern.governance.gold_registry",
    # Demonstrations Delta Lake
    "delta-demo": "medigovern.delta_features.demo",
    "schema-evolution": "medigovern.delta_features.bronze_schema_evolution",
    "benchmark-real": "medigovern.delta_features.benchmark_real",
    "data-dictionary": "medigovern.governance.data_dictionary",
}


def print_help():
    print("MediGovern AI - commandes disponibles :\n")
    width = max(len(name) for name in COMMANDS)
    for name, module in COMMANDS.items():
        print(f"  {name:<{width}}  {module}")
    print(
        "\nExemple : python -m medigovern.cli "
        "facts --table ALL"
    )


def main(argv=None):
    argv = list(sys.argv[1:] if argv is None else argv)

    if not argv or argv[0] in ("-h", "--help", "help"):
        print_help()
        return 0

    command, rest = argv[0], argv[1:]

    if command not in COMMANDS:
        print(
            f"Commande inconnue : {command}\n",
            file=sys.stderr,
        )
        print_help()
        return 2

    module = importlib.import_module(COMMANDS[command])

    # Le module lit sys.argv ; on lui passe les options restantes.
    sys.argv = [COMMANDS[command], *rest]
    result = module.main()

    return result if isinstance(result, int) else 0


if __name__ == "__main__":
    sys.exit(main())
