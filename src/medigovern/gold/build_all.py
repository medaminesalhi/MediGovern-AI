"""Construire toutes les tables Gold, dans l'ordre des dependances.

Les faits sont construits avant les agregats. Chaque table est mise a
jour de facon incrementale (voir gold/common.py).
"""

import argparse

from medigovern.gold import aggregates, facts
from medigovern.gold.common import build_gold


def run_all():
    for name, (sql, sources) in facts.FACTS.items():
        build_gold(
            name,
            sql,
            sources,
            partition_by=["_batch_id"],
            source_groups=facts.FACT_GROUPS[name],
        )

    for name, (sql, sources, partition) in aggregates.AGGREGATES.items():
        build_gold(
            name,
            sql,
            sources,
            partition_by=partition,
            source_groups=aggregates.AGG_GROUPS[name],
        )


def main():
    argparse.ArgumentParser(
        description="Mettre a jour toutes les tables Gold"
    ).parse_args()
    run_all()


if __name__ == "__main__":
    main()
