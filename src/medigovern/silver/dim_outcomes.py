"""Dimension de reference des codes de consequence FAERS (OUTC).

Table Delta : silver/faers/dim_outcomes
Les libelles reprennent la documentation FDA FAERS des codes OUTC.
Table petite et stable : reecriture complete a chaque execution.
"""

import argparse

import pyarrow as pa
from deltalake import write_deltalake

from medigovern.gold.common import table_uri
from medigovern.ingestion.bronze import delta_storage_options


# Code, libelle, source documentaire.
OUTCOME_CODES = [
    (
        "DE",
        "Death",
        "Deces",
    ),
    (
        "LT",
        "Life-threatening",
        "Mise en jeu du pronostic vital",
    ),
    (
        "HO",
        "Hospitalization - initial or prolonged",
        "Hospitalisation initiale ou prolongee",
    ),
    (
        "DS",
        "Disability or permanent damage",
        "Invalidite ou dommage permanent",
    ),
    (
        "CA",
        "Congenital anomaly",
        "Anomalie congenitale",
    ),
    (
        "RI",
        "Required intervention to prevent permanent impairment/damage",
        "Intervention necessaire pour eviter une atteinte permanente",
    ),
    (
        "OT",
        "Other serious (important medical event)",
        "Autre effet grave (evenement medical important)",
    ),
]

SOURCE_DOCUMENT = (
    "FDA FAERS - codes de consequence (OUTC) "
    "documentes dans les fichiers ASCII trimestriels"
)


def build_table():
    return pa.table(
        {
            "outcome_code": [c[0] for c in OUTCOME_CODES],
            "outcome_description": [c[1] for c in OUTCOME_CODES],
            "outcome_description_fr": [c[2] for c in OUTCOME_CODES],
            "source_document": [SOURCE_DOCUMENT] * len(OUTCOME_CODES),
        }
    )


def main():
    argparse.ArgumentParser(
        description="Ecrire silver/dim_outcomes"
    ).parse_args()

    destination = table_uri("silver", "dim_outcomes")

    write_deltalake(
        destination,
        build_table(),
        mode="overwrite",
        schema_mode="overwrite",
        storage_options=delta_storage_options(),
    )

    print(
        f"[OK] dim_outcomes : {len(OUTCOME_CODES)} codes "
        f"-> {destination}"
    )


if __name__ == "__main__":
    main()
