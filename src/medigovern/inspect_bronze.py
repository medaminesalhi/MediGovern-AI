
"""Explorer les tables Bronze FDA dans Delta Lake."""

import argparse

import pyarrow.dataset as ds
from deltalake import DeltaTable

from medigovern.ingestion.bronze import (
    bronze_uri,
    delta_storage_options,
)
from medigovern.ingestion.landing import (
    FAMILIES,
    QUARTERS,
)


IMPORTANT_COLUMNS = [
    "primaryid",
    "caseid",
    "caseversion",
    "drug_seq",
    "drugname",
    "role_cod",
    "pt",
    "outc_cod",
    "indi_pt",
    "start_dt",
    "end_dt",
    "rpsr_cod",
    "age",
    "age_cod",
    "sex",
    "fda_dt",
    "_batch_id",
]


def inspect(quarter, all_columns):
    for family in FAMILIES:

        table = DeltaTable(
            bronze_uri(family),
            storage_options=delta_storage_options(),
        )

        dataset = table.to_pyarrow_dataset()

        if all_columns:
            columns = dataset.schema.names
        else:
            columns = [
                name
                for name in IMPORTANT_COLUMNS
                if name in dataset.schema.names
            ]

        rows = dataset.head(
            3,
            columns=columns,
            filter=ds.field("_batch_id") == quarter,
        ).to_pylist()

        print("\n" + "=" * 60)
        print(f"TABLE : BRONZE_{family}")
        print(f"VERSION DELTA : {table.version()}")
        print(f"TRIMESTRE : {quarter}")
        print("=" * 60)

        for index, row in enumerate(rows, start=1):
            print(f"\n--- Ligne {index} ---")

            for name, value in row.items():
                print(f"{name:20s}: {value}")

        if not rows:
            print("Aucune ligne pour ce trimestre.")


def main():
    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--quarter",
        default="2026Q1",
        choices=QUARTERS,
    )

    parser.add_argument(
        "--all-columns",
        action="store_true",
    )

    args = parser.parse_args()

    inspect(
        quarter=args.quarter,
        all_columns=args.all_columns,
    )


if __name__ == "__main__":
    main()
