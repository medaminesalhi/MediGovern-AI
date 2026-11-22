
"""MediGovern AI - Validation finale de la couche Silver.

Controles :
1. Reconciliation des 21 lots Bronze / Silver / Quarantine.
2. Unicite des dossiers dans cases_current.
3. Selection de la derniere caseversion.
4. Provenance des dossiers courants.
5. References des six familles vers DEMO.
6. Relations INDI/THER vers les medicaments DRUG.
7. Generation du rapport silver_validation.json.

Le programme effectue uniquement des lectures Delta.
"""

from __future__ import annotations

import json
import os
from datetime import datetime, timezone
from pathlib import Path

import duckdb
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


# ==================================================
# 1. Configuration
# ==================================================

BUCKET = os.getenv("S3_BUCKET", "lakehouse")

REPORTS = Path(
    os.getenv(
        "MEDIGOVERN_REPORT_DIR",
        "/app/reports",
    )
)


def silver_uri(family):
    """Retourner le chemin S3 de la table Silver."""

    name = (
        "cases_history"
        if family == "DEMO"
        else family.lower()
    )

    return f"s3://{BUCKET}/silver/faers/{name}"


def quarantine_uri(family):
    """Retourner le chemin S3 de la quarantaine."""

    return (
        f"s3://{BUCKET}/governance/"
        f"quarantine/{family.lower()}"
    )


def open_delta(uri, options):
    """Ouvrir une table Delta existante."""

    return DeltaTable(
        uri,
        storage_options=options,
    )


# ==================================================
# 2. Execution SQL DuckDB securisee
# ==================================================

def sql_scalar(query, **datasets):
    """Executer un SQL renvoyant une seule valeur.

    Chaque appel possede sa propre connexion DuckDB.
    Le resultat est entierement consomme avec fetchall().
    La connexion est ensuite fermee.

    Cela evite ResourceInUseException.
    """

    connection = duckdb.connect(
        database=":memory:"
    )

    try:
        for name, dataset in datasets.items():

            connection.register(
                name,
                dataset,
            )

        result = connection.execute(
            query
        ).fetchall()

        if (
            len(result) != 1
            or len(result[0]) != 1
        ):
            raise RuntimeError(
                "La requete SQL ne retourne "
                "pas une valeur unique."
            )

        return int(result[0][0])

    finally:
        connection.close()


# ==================================================
# 3. Reconciliation des lots
# ==================================================

def verify_batches(options, summary):
    """Verifier les 7 familles x 3 trimestres."""

    print("\n=== 1. RECONCILIATION BRONZE/SILVER ===")

    for family in FAMILIES:

        bronze = open_delta(
            bronze_uri(family),
            options,
        )

        silver = open_delta(
            silver_uri(family),
            options,
        )

        bronze_data = bronze.to_pyarrow_dataset()
        silver_data = silver.to_pyarrow_dataset()

        q_uri = quarantine_uri(family)

        quarantine = None

        if DeltaTable.is_deltatable(
            q_uri,
            storage_options=options,
        ):

            quarantine = open_delta(
                q_uri,
                options,
            )

        for quarter in QUARTERS:

            selector = (
                ds.field("_batch_id") == quarter
            )

            source_rows = bronze_data.count_rows(
                filter=selector
            )

            accepted_rows = silver_data.count_rows(
                filter=selector
            )

            if quarantine is not None:

                rejected_rows = (
                    quarantine.to_pyarrow_dataset()
                    .count_rows(filter=selector)
                )

            else:
                rejected_rows = 0

            # Rapport produit par l'ingestion Silver
            if family == "DEMO":

                report_name = (
                    f"silver_demo_{quarter}.json"
                )

            else:

                report_name = (
                    f"silver_{family.lower()}_"
                    f"{quarter}.json"
                )

            report_path = REPORTS / report_name

            if not report_path.exists():
                raise RuntimeError(
                    f"Rapport manquant : {report_path}"
                )

            report = json.loads(
                report_path.read_text(
                    encoding="utf-8"
                )
            )

            # Comparer les comptages reels
            # avec les informations du rapport.
            checks = {
                "source_rows": source_rows,
                "accepted_rows": accepted_rows,
                "quarantined_rows": rejected_rows,
            }

            for field, actual in checks.items():

                expected = report.get(field)

                if expected != actual:

                    raise RuntimeError(
                        f"{family}/{quarter} : "
                        f"{field} incoherent "
                        f"(Delta={actual}, "
                        f"rapport={expected})"
                    )

            if (
                source_rows
                != accepted_rows + rejected_rows
            ):
                raise RuntimeError(
                    f"Reconciliation incorrecte "
                    f"{family}/{quarter}"
                )

            summary["batches"].append({
                "family": family,
                "quarter": quarter,
                "bronze_rows": source_rows,
                "silver_rows": accepted_rows,
                "quarantine_rows": rejected_rows,
                "bronze_delta_version": (
                    bronze.version()
                ),
                "silver_delta_version": (
                    silver.version()
                ),
            })

            print(
                f"[OK] {family}/{quarter} : "
                f"{source_rows:,} = "
                f"{accepted_rows:,} + "
                f"{rejected_rows:,}"
            )


# ==================================================
# 4. Verification de cases_current
# ==================================================

def verify_current(options, summary):
    """Verifier unicite, derniere version et origine."""

    print("\n=== 2. VALIDATION CASES_CURRENT ===")

    history = open_delta(
        silver_uri("DEMO"),
        options,
    )

    current = open_delta(
        f"s3://{BUCKET}/silver/faers/cases_current",
        options,
    )

    history_data = history.to_pyarrow_dataset()
    current_data = current.to_pyarrow_dataset()

    current_rows = current_data.count_rows()

    # A. Detecter les doublons de caseid.
    duplicate_cases = sql_scalar(
        """
        SELECT
            COUNT(*) - COUNT(DISTINCT caseid)
        FROM current_cases
        """,
        current_cases=current_data,
    )

    # B. Verifier que chaque dossier possede
    # la caseversion maximale dans l'historique.
    outdated_cases = sql_scalar(
        """
        WITH latest AS (
            SELECT
                caseid,
                MAX(caseversion_num) AS latest_version
            FROM history
            GROUP BY caseid
        )
        SELECT COUNT(*)
        FROM latest l
        LEFT JOIN current_cases c
            ON c.caseid = l.caseid
        WHERE
            c.caseid IS NULL
            OR c.caseversion_num <> l.latest_version
        """,
        history=history_data,
        current_cases=current_data,
    )

    # C. Verifier que chaque ligne courante
    # correspond a une version de cases_history.
    missing_history = sql_scalar(
        """
        SELECT COUNT(*)
        FROM current_cases c
        WHERE NOT EXISTS (
            SELECT 1
            FROM history h
            WHERE
                h.caseid = c.caseid
                AND h.primaryid = c.primaryid
                AND h.caseversion_num
                    = c.caseversion_num
        )
        """,
        history=history_data,
        current_cases=current_data,
    )

    # D. Detecter d'eventuelles versions
    # contradictoires dans cases_history.
    conflicting_versions = sql_scalar(
        """
        SELECT COUNT(*)
        FROM (
            SELECT
                caseid,
                caseversion_num
            FROM history
            GROUP BY
                caseid,
                caseversion_num
            HAVING COUNT(DISTINCT primaryid) > 1
        ) conflicts
        """,
        history=history_data,
    )

    if (
        duplicate_cases
        or outdated_cases
        or missing_history
        or conflicting_versions
    ):
        raise RuntimeError(
            "Incoherence de gestion des versions : "
            f"doublons={duplicate_cases}, "
            f"obsoletes={outdated_cases}, "
            f"absents_history={missing_history}, "
            f"conflits={conflicting_versions}"
        )

    summary["cases_current"] = {
        "rows": current_rows,
        "delta_version": current.version(),
        "duplicate_caseid": duplicate_cases,
        "outdated_cases": outdated_cases,
        "missing_history": missing_history,
        "conflicting_versions": conflicting_versions,
    }

    print(
        f"[OK] {current_rows:,} dossiers "
        "uniques et a jour"
    )

    print(
        "[OK] Provenance cases_history valide"
    )

    return history_data


# ==================================================
# 5. References vers DEMO
# ==================================================

def verify_references(
    options,
    history_data,
    summary,
):
    """Compter les lignes associees sans DEMO."""

    print("\n=== 3. INTEGRITE REFERENTIELLE ===")

    relations = (
        family
        for family in FAMILIES
        if family != "DEMO"
    )

    for family in relations:

        table = open_delta(
            silver_uri(family),
            options,
        )

        relation_data = (
            table.to_pyarrow_dataset()
        )

        # Nouvelle connexion SQL a chaque appel.
        # Pas de unregister() necessaire.
        orphans = sql_scalar(
            """
            SELECT COUNT(*)
            FROM relation r
            WHERE NOT EXISTS (
                SELECT 1
                FROM history h
                WHERE h.primaryid = r.primaryid
            )
            """,
            relation=relation_data,
            history=history_data,
        )

        summary["referential_warnings"][
            family
        ] = orphans

        print(
            f"[REF] {family} : "
            f"{orphans:,} ligne(s) sans DEMO"
        )


# ==================================================
# 6. Correspondances INDI / THER -> DRUG
# ==================================================

def verify_drug_sequences(options, summary):
    """Controler le lien primaryid + sequence."""

    print("\n=== 4. RELATIONS VERS DRUG ===")

    drug_data = open_delta(
        silver_uri("DRUG"),
        options,
    ).to_pyarrow_dataset()

    checks = (
        ("INDI", "indi_drug_seq_num"),
        ("THER", "dsg_drug_seq_num"),
    )

    for family, field in checks:

        relation_data = open_delta(
            silver_uri(family),
            options,
        ).to_pyarrow_dataset()

        # 'field' provient d'une liste fixe du code,
        # et non d'une valeur saisie par l'utilisateur.
        query = f"""
            SELECT COUNT(*)
            FROM relation r
            WHERE
                r.{field} IS NOT NULL
                AND NOT EXISTS (
                    SELECT 1
                    FROM drug d
                    WHERE
                        d.primaryid = r.primaryid
                        AND d.drug_seq_num = r.{field}
                )
        """

        orphans = sql_scalar(
            query,
            relation=relation_data,
            drug=drug_data,
        )

        summary["referential_warnings"][
            f"{family}_drug_seq"
        ] = orphans

        print(
            f"[REF] {family} -> DRUG : "
            f"{orphans:,} ligne(s) sans correspondance"
        )


# ==================================================
# 7. Rapport global
# ==================================================

def save_report(summary):
    """Enregistrer le rapport sans laisser de JSON partiel."""

    REPORTS.mkdir(
        parents=True,
        exist_ok=True,
    )

    output = REPORTS / "silver_validation.json"

    temporary = REPORTS / "silver_validation.json.tmp"

    temporary.write_text(
        json.dumps(
            summary,
            indent=2,
            ensure_ascii=False,
        ),
        encoding="utf-8",
    )

    temporary.replace(output)

    print("\n[SUCCESS] Validation Silver terminee.")
    print(f"[REPORT] {output}")


# ==================================================
# 8. Programme principal
# ==================================================

def main():
    options = delta_storage_options()

    summary = {
        "status": "SUCCESS",
        "checked_at_utc": datetime.now(
            timezone.utc
        ).isoformat(),
        "batches": [],
        "cases_current": {},
        "referential_warnings": {},
    }

    verify_batches(
        options,
        summary,
    )

    history_data = verify_current(
        options,
        summary,
    )

    verify_references(
        options,
        history_data,
        summary,
    )

    verify_drug_sequences(
        options,
        summary,
    )

    save_report(summary)


if __name__ == "__main__":
    main()
