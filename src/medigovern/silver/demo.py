
"""MediGovern AI - Transformation Silver DEMO.

- Lit la table Bronze Delta.
- Charge les regles YAML.
- Controle les lignes de chaque trimestre.
- Conserve les valeurs sources.
- Ajoute les champs normalises.
- Isole les erreurs critiques.
- Produit un rapport de reconciliation.
"""

from __future__ import annotations
from medigovern.governance.batch_tracking import is_processed, mark_processed

import argparse
import hashlib
import json
import os

from collections import Counter
from datetime import datetime, timezone
from pathlib import Path

import pyarrow as pa
import pyarrow.dataset as ds
import yaml

from deltalake import DeltaTable, write_deltalake

from medigovern.ingestion.bronze import (
    bronze_uri,
    delta_storage_options,
)

from medigovern.ingestion.landing import QUARTERS


# --------------------------------------------------
# 1. Configuration
# --------------------------------------------------

BUCKET = os.getenv("S3_BUCKET", "lakehouse")

RULE_FILES = (
    Path("/app/config/quality_rules/common.yaml"),
    Path("/app/config/quality_rules/demo.yaml"),
)

REPORT_DIR = Path(
    os.getenv("MEDIGOVERN_REPORT_DIR", "/app/reports")
)

SILVER_URI = (
    f"s3://{BUCKET}/silver/faers/cases_history"
)

QUARANTINE_URI = (
    f"s3://{BUCKET}/governance/quarantine/demo"
)


# --------------------------------------------------
# 2. Unites et conversions
# --------------------------------------------------

AGE_FACTORS = {
    "YR": 1.0,
    "MON": 1.0 / 12,
    "WK": 7.0 / 365.25,
    "DY": 1.0 / 365.25,
    "HR": 1.0 / (24.0 * 365.25),
    "DEC": 10.0,
}

WEIGHT_FACTORS = {
    "KG": 1.0,
    "LBS": 0.45359237,
}

SUPPORTED_CHECKS = {
    "required",
    "positive_integer",
    "date_yyyymmdd",
    "unique_in_batch",
    "missing_optional",
    "pair_presence",
    "valid_age_measurement",
    "invalid_optional_date",
    "valid_weight_measurement",
}


def text(value):
    """Convertir une valeur source en texte normalise."""

    return "" if value is None else str(value).strip()


def parse_date(value):
    """Convertir uniquement une date complete AAAAMMJJ."""

    value = text(value)

    if (
        len(value) != 8
        or not value.isascii()
        or not value.isdigit()
    ):
        return None

    try:
        return datetime.strptime(
            value, "%Y%m%d"
        ).date()

    except ValueError:
        return None


def positive_integer(value):
    """Valider un entier positif compatible int32."""

    value = text(value)

    return (
        value.isascii()
        and value.isdigit()
        and 0 < int(value) <= 2147483647
    )


def convert_measure(value, unit, factors):
    """Normaliser une mesure sans inventer sa valeur."""

    value = text(value)
    unit = text(unit).upper()

    if not value or unit not in factors:
        return None

    try:
        numeric = float(value)

    except ValueError:
        return None

    if not (0 <= numeric < float("inf")):
        return None

    return numeric * factors[unit]


# --------------------------------------------------
# 3. Charger les regles YAML
# --------------------------------------------------

def load_rules():
    """Charger les regles communes et DEMO."""

    all_rules = []
    digest = hashlib.sha256()

    for path in RULE_FILES:

        content = path.read_bytes()

        digest.update(content)

        config = yaml.safe_load(content)

        if (
            config.get("family") not in ("ALL", "DEMO")
            or not isinstance(config.get("rules"), list)
        ):
            raise ValueError(
                f"Fichier de regles invalide : {path}"
            )

        all_rules.extend(config["rules"])

    seen = set()

    for rule in all_rules:

        if (
            rule["id"] in seen
            or rule["check"] not in SUPPORTED_CHECKS
        ):
            raise ValueError(
                f"Regle dupliquee ou inconnue : {rule}"
            )

        seen.add(rule["id"])

        allowed = (
            ("critical", "quarantine")
            if rule["severity"] == "critical"
            else ("warning", "keep")
        )

        if (
            rule["severity"],
            rule["action"],
        ) != allowed:

            raise ValueError(
                "Severite/action incoherentes : "
                f"{rule['id']}"
            )

    return all_rules, digest.hexdigest()


# --------------------------------------------------
# 4. Evaluer une regle sur une ligne
# --------------------------------------------------

def rule_fails(rule, row, seen_ids):

    value = text(row.get(rule["field"]))

    check = rule["check"]

    if check == "required":
        return not value

    if check == "positive_integer":
        return not positive_integer(value)

    if check == "date_yyyymmdd":
        return parse_date(value) is None

    if check == "unique_in_batch":
        return bool(value) and value in seen_ids

    if check == "missing_optional":
        return not value

    if check == "pair_presence":

        other = text(
            row.get(rule["other_field"])
        )

        return bool(value) != bool(other)

    if check == "valid_age_measurement":

        other = text(
            row.get(rule["other_field"])
        )

        return (
            bool(value and other)
            and convert_measure(
                value, other, AGE_FACTORS
            ) is None
        )

    if check == "invalid_optional_date":
        return (
            bool(value)
            and parse_date(value) is None
        )

    if check == "valid_weight_measurement":

        other = text(
            row.get(rule["other_field"])
        )

        return (
            bool(value and other)
            and convert_measure(
                value, other, WEIGHT_FACTORS
            ) is None
        )

    raise ValueError(
        f"Controle inconnu : {check}"
    )


# --------------------------------------------------
# 5. Construire le schema Silver
# --------------------------------------------------

def extend_schema(bronze_schema):

    extra = [
        pa.field("caseversion_num", pa.int32()),
        pa.field("fda_date", pa.date32()),
        pa.field("event_date", pa.date32()),
        pa.field("age_years", pa.float64()),
        pa.field("weight_kg", pa.float64()),
        pa.field("sex_normalized", pa.string()),
        pa.field("quality_status", pa.string()),
        pa.field(
            "quality_warnings",
            pa.list_(pa.string()),
        ),
        pa.field("_rules_sha256", pa.string()),
        pa.field(
            "_silver_processed_at",
            pa.timestamp("us", tz="UTC"),
        ),
    ]

    present = set(bronze_schema.names)

    for field in extra:

        if field.name in present:
            raise ValueError(
                "Colonne Silver deja presente "
                f"dans Bronze : {field.name}"
            )

    return pa.schema(
        list(bronze_schema) + extra
    )


# --------------------------------------------------
# 6. Transformer les enregistrements
# --------------------------------------------------

def transform_batches(
    dataset,
    quarter,
    rules,
    fingerprint,
    schema,
    stats,
    rejected,
):
    """Traiter les lignes sans charger toute la table."""

    seen_ids = set()

    processed_at = datetime.now(timezone.utc)

    scanner = dataset.scanner(
        filter=ds.field("_batch_id") == quarter,
        batch_size=10000,
    )

    for batch in scanner.to_batches():

        accepted_rows = []

        for raw in batch.to_pylist():

            stats["source"] += 1

            critical = []
            warnings = []

            # Appliquer toutes les regles YAML
            for rule in rules:

                if rule_fails(
                    rule, raw, seen_ids
                ):

                    stats["rules"][
                        rule["id"]
                    ] += 1

                    if rule["severity"] == "critical":
                        critical.append(rule["id"])
                    else:
                        warnings.append(rule["id"])

            primaryid = text(
                raw.get("primaryid")
            )

            # Une ligne deja invalide ne reserve
            # pas l'identifiant dans Silver.
            if primaryid and not critical:
                seen_ids.add(primaryid)

            # Erreurs critiques -> quarantaine
            if critical:

                stats["rejected"] += 1

                rejected.append({
                    "primaryid": primaryid or None,
                    "_batch_id": quarter,
                    "_source_file": raw.get(
                        "_source_file"
                    ),
                    "_source_sha256": raw.get(
                        "_source_sha256"
                    ),
                    "rule_ids": critical,
                    "raw_record_json": json.dumps(
                        raw,
                        ensure_ascii=False,
                        default=str,
                    ),
                    "_quarantined_at": processed_at,
                })

                continue

            # Ligne admise en Silver
            stats["accepted"] += 1

            if warnings:
                stats["with_warnings"] += 1

            # Conserver toutes les colonnes Bronze
            clean = dict(raw)

            # Ajouter les nouvelles colonnes
            clean.update({
                "caseversion_num": int(
                    text(raw["caseversion"])
                ),
                "fda_date": parse_date(
                    raw["fda_dt"]
                ),
                "event_date": parse_date(
                    raw.get("event_dt")
                ),
                "age_years": convert_measure(
                    raw.get("age"),
                    raw.get("age_cod"),
                    AGE_FACTORS,
                ),
                "weight_kg": convert_measure(
                    raw.get("wt"),
                    raw.get("wt_cod"),
                    WEIGHT_FACTORS,
                ),
                "sex_normalized": (
                    text(raw.get("sex")).upper()
                    or None
                ),
                "quality_status": (
                    "WARNING" if warnings else "VALID"
                ),
                "quality_warnings": warnings,
                "_rules_sha256": fingerprint,
                "_silver_processed_at": processed_at,
            })

            accepted_rows.append(clean)

        if accepted_rows:

            yield pa.RecordBatch.from_pylist(
                accepted_rows,
                schema=schema,
            )


# --------------------------------------------------
# 7. Enregistrer les rejets
# --------------------------------------------------

def write_quarantine(rejected, options):

    if not rejected:

        print(
            "[OK] Quarantaine DEMO : 0 ligne "
            "(aucune nouvelle table a creer)."
        )

        return

    schema = pa.schema([
        pa.field("primaryid", pa.string()),
        pa.field("_batch_id", pa.string()),
        pa.field("_source_file", pa.string()),
        pa.field("_source_sha256", pa.string()),
        pa.field(
            "rule_ids",
            pa.list_(pa.string()),
        ),
        pa.field("raw_record_json", pa.string()),
        pa.field(
            "_quarantined_at",
            pa.timestamp("us", tz="UTC"),
        ),
    ])

    table = pa.Table.from_pylist(
        rejected,
        schema=schema,
    )

    exists = DeltaTable.is_deltatable(
        QUARANTINE_URI,
        storage_options=options,
    )

    write_deltalake(
        QUARANTINE_URI,
        table,
        mode="append" if exists else "error",
        partition_by=(
            None if exists else ["_batch_id"]
        ),
        storage_options=options,
    )

    print(
        f"[OK] {len(rejected):,} "
        "ligne(s) en quarantaine"
    )


# --------------------------------------------------
# 8. Programme principal
# --------------------------------------------------

def main():

    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--quarter",
        choices=QUARTERS,
        required=True,
    )

    args = parser.parse_args()

    quarter = args.quarter

    options = delta_storage_options()

    rules, rule_fingerprint = load_rules()

    # Ouvrir Bronze DEMO
    bronze = DeltaTable(
        bronze_uri("DEMO"),
        storage_options=options,
    )

    dataset = bronze.to_pyarrow_dataset()

    # Verifier la disponibilite des colonnes
    required = {
        rule["field"] for rule in rules
    }

    required |= {
        rule["other_field"]
        for rule in rules
        if "other_field" in rule
    }

    required |= {
        "_batch_id",
        "caseid",
        "caseversion",
        "fda_dt",
        "_source_file",
        "_source_sha256",
    }

    absent = required - set(
        dataset.schema.names
    )

    if absent:
        raise RuntimeError(
            f"Colonnes Bronze absentes : {sorted(absent)}"
        )

    # Compter la source Q1 / Q2 / Q3
    source_rows = dataset.count_rows(
        filter=ds.field("_batch_id") == quarter
    )

    if not source_rows:
        raise RuntimeError(
            f"Aucune ligne Bronze pour {quarter}"
        )

    print(
        f"[BRONZE] DEMO {quarter} : "
        f"{source_rows:,} lignes | "
        f"version={bronze.version()}"
    )

    src_sha = dataset.head(
        1,
        columns=["_source_sha256"],
        filter=(ds.field("_batch_id") == quarter),
    ).column("_source_sha256")[0].as_py()

    if is_processed("silver:demo", quarter, src_sha, rule_fingerprint):
        print(f"[SKIP] Silver DEMO {quarter} deja enregistre (suivi).")
        return

    # Idempotence : ne pas ingerer deux fois
    exists = DeltaTable.is_deltatable(
        SILVER_URI,
        storage_options=options,
    )

    if exists:

        silver = DeltaTable(
            SILVER_URI,
            storage_options=options,
        )

        partition_exists = any(
            p.get("_batch_id") == quarter
            for p in silver.partitions()
        )

        if partition_exists:

            previous = (
                silver.to_pyarrow_dataset()
                .head(
                    1,
                    columns=[
                        "_rules_sha256",
                        "_source_sha256",
                    ],
                    filter=(
                        ds.field("_batch_id") == quarter
                    ),
                )
                .to_pylist()[0]
            )

            source_hash = (
                dataset.head(
                    1,
                    columns=["_source_sha256"],
                    filter=(
                        ds.field("_batch_id") == quarter
                    ),
                )
                .column("_source_sha256")[0]
                .as_py()
            )

            if (
                previous["_rules_sha256"]
                != rule_fingerprint
                or previous["_source_sha256"]
                != source_hash
            ):
                raise RuntimeError(
                    "La source ou les regles ont change : "
                    "retraitement controle requis."
                )

            print(
                f"[SKIP] Silver DEMO {quarter} "
                "deja cree : source et regles identiques."
            )

            mark_processed(
                "silver:demo", quarter, src_sha, rule_fingerprint,
                rows=silver.to_pyarrow_dataset().count_rows(
                    filter=(ds.field("_batch_id") == quarter)
                ), status="VERIFIED",
            )
            return

    # Preparer les sorties
    schema = extend_schema(dataset.schema)

    stats = {
        "source": 0,
        "accepted": 0,
        "rejected": 0,
        "with_warnings": 0,
        "rules": Counter(),
    }

    rejected = []

    reader = pa.RecordBatchReader.from_batches(
        schema,
        transform_batches(
            dataset,
            quarter,
            rules,
            rule_fingerprint,
            schema,
            stats,
            rejected,
        ),
    )

    # Ecrire une nouvelle table ou ajouter un lot
    write_deltalake(
        SILVER_URI,
        reader,
        mode="append" if exists else "error",
        partition_by=(
            None if exists else ["_batch_id"]
        ),
        schema_mode=(
            "merge" if exists else None
        ),
        storage_options=options,
    )

    # Reconciliation source = admis + rejetes
    if (
        stats["source"] != source_rows
        or stats["accepted"] + stats["rejected"]
        != source_rows
    ):
        raise RuntimeError(
            f"Reconciliation invalide : {stats}"
        )

    # Verification dans la vraie table Delta
    silver = DeltaTable(
        SILVER_URI,
        storage_options=options,
    )

    actual = (
        silver.to_pyarrow_dataset()
        .count_rows(
            filter=ds.field("_batch_id") == quarter
        )
    )

    if actual != stats["accepted"]:
        raise RuntimeError(
            "Comptage Silver incorrect : "
            f"{actual} vs {stats['accepted']}"
        )

    # Enregistrer les rejets critiques
    write_quarantine(
        rejected,
        options,
    )

    # Rapport de qualite
    REPORT_DIR.mkdir(
        parents=True,
        exist_ok=True,
    )

    report = {
        "quarter": quarter,
        "family": "DEMO",
        "bronze_version": bronze.version(),
        "silver_version": silver.version(),
        "rules_sha256": rule_fingerprint,
        "source_rows": stats["source"],
        "accepted_rows": stats["accepted"],
        "quarantined_rows": stats["rejected"],
        "accepted_with_warnings": (
            stats["with_warnings"]
        ),
        "rule_violations": dict(
            stats["rules"]
        ),
        "generated_at_utc": datetime.now(
            timezone.utc
        ).isoformat(),
    }

    mark_processed(
        "silver:demo", quarter, src_sha, rule_fingerprint,
        rows=stats["accepted"],
    )

    output = (
        REPORT_DIR / f"silver_demo_{quarter}.json"
    )

    output.write_text(
        json.dumps(
            report,
            indent=2,
            ensure_ascii=False,
        ),
        encoding="utf-8",
    )

    print(
        f"[OK] Silver History : "
        f"{stats['accepted']:,} lignes | "
        f"version={silver.version()}"
    )

    print(
        f"[OK] Quarantaine : "
        f"{stats['rejected']:,} lignes"
    )

    print(
        f"[OK] Avertissements : "
        f"{stats['with_warnings']:,} lignes"
    )

    print(f"[REPORT] {output}")


if __name__ == "__main__":
    main()
