
"""Transformations Silver des six tables FAERS associees a DEMO.

Relance apres incident : repartitionne uniquement le trimestre concerne.
Les commits de Silver et de Quarantine restent independants.
"""
from __future__ import annotations
from medigovern.governance.batch_tracking import is_processed, mark_processed

import argparse
import hashlib
import json
import os
import tempfile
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
from medigovern.ingestion.landing import FAMILIES, QUARTERS

FAMILIES_REL = tuple(f for f in FAMILIES if f != "DEMO")
BUCKET = os.getenv("S3_BUCKET", "lakehouse")
REPORTS = Path(
    os.getenv("MEDIGOVERN_REPORT_DIR", "/app/reports")
)
CONTRACT = Path("/app/config/quality_rules/relations.yaml")

REQUIRED = {
    "DRUG": {"primaryid", "drug_seq", "drugname", "role_cod"},
    "REAC": {"primaryid", "pt"},
    "OUTC": {"primaryid", "outc_cod"},
    "INDI": {"primaryid", "indi_drug_seq", "indi_pt"},
    "THER": {
        "primaryid", "dsg_drug_seq", "start_dt", "end_dt"
    },
    "RPSR": {"primaryid", "rpsr_cod"},
}

EXTRA = {
    "DRUG": [
        ("drug_seq_num", pa.int32()),
        ("drugname_normalized", pa.string()),
        ("role_normalized", pa.string()),
    ],
    "REAC": [
        ("reaction_normalized", pa.string()),
    ],
    "OUTC": [
        ("outcome_normalized", pa.string()),
    ],
    "INDI": [
        ("indi_drug_seq_num", pa.int32()),
        ("indication_normalized", pa.string()),
    ],
    "THER": [
        ("dsg_drug_seq_num", pa.int32()),
        ("start_date", pa.date32()),
        ("end_date", pa.date32()),
    ],
    "RPSR": [
        ("source_code_normalized", pa.string()),
    ],
}

Q_SCHEMA = pa.schema([
    pa.field("_batch_id", pa.string()),
    pa.field("_source_file", pa.string()),
    pa.field("_source_sha256", pa.string()),
    pa.field("primaryid", pa.string()),
    pa.field("rule_ids", pa.list_(pa.string())),
    pa.field("raw_record_json", pa.string()),
    pa.field(
        "_quarantined_at",
        pa.timestamp("us", tz="UTC"),
    ),
])


def norm(value):
    """Normaliser les espaces et la casse."""
    return " ".join(str(value or "").split()).upper()


def posint(value):
    """Convertir un entier positif, sinon NULL."""
    s = str(value or "").strip()

    if s.isascii() and s.isdecimal():
        number = int(s)

        if 0 < number <= 2147483647:
            return number

    return None


def full_date(value):
    """Ne convertir que les dates AAAAMMJJ completes."""
    from datetime import datetime as dt

    s = str(value or "").strip()

    if (
        len(s) != 8
        or not s.isascii()
        or not s.isdecimal()
    ):
        return None

    try:
        return dt.strptime(s, "%Y%m%d").date()
    except ValueError:
        return None


def read_contract():
    """Charger et valider les regles YAML."""
    data = CONTRACT.read_bytes()
    rules = yaml.safe_load(data)
    codes = rules.get("severity", {})

    required_codes = {
        "MISSING_PRIMARYID",
        "INVALID_DRUG_SEQ",
        "MISSING_DRUGNAME",
        "UNKNOWN_DRUG_ROLE",
        "MISSING_REACTION_PT",
        "MISSING_OUTCOME_CODE",
        "UNKNOWN_OUTCOME_CODE",
        "MISSING_INDICATION",
        "INVALID_INDI_DRUG_SEQ",
        "INVALID_THER_DRUG_SEQ",
        "INVALID_OR_PARTIAL_START_DATE",
        "INVALID_OR_PARTIAL_END_DATE",
        "END_BEFORE_START",
        "MISSING_RPSR_CODE",
    }

    if (
        set(codes) != required_codes
        or not all(
            value in ("critical", "warning")
            for value in codes.values()
        )
    ):
        raise ValueError(
            "Contrat relations.yaml : regles manquantes "
            "ou severite invalide"
        )

    if (
        not isinstance(rules.get("drug_roles"), list)
        or not isinstance(rules.get("outcome_codes"), list)
    ):
        raise ValueError(
            "Listes de codes absentes du contrat"
        )

    return rules, hashlib.sha256(data).hexdigest()


def transform(raw, family, contract):
    """Transformer une ligne selon sa famille FDA."""
    clean = dict(raw)
    problems = []

    if not norm(raw.get("primaryid")):
        problems.append("MISSING_PRIMARYID")

    if family == "DRUG":
        seq = posint(raw.get("drug_seq"))
        drug = norm(raw.get("drugname"))
        role = norm(raw.get("role_cod"))

        if seq is None:
            problems.append("INVALID_DRUG_SEQ")

        if not drug:
            problems.append("MISSING_DRUGNAME")

        if role not in contract["drug_roles"]:
            problems.append("UNKNOWN_DRUG_ROLE")

        clean.update(
            drug_seq_num=seq,
            drugname_normalized=drug or None,
            role_normalized=role or None,
        )

    elif family == "REAC":
        pt = norm(raw.get("pt"))

        if not pt:
            problems.append("MISSING_REACTION_PT")

        clean["reaction_normalized"] = pt or None

    elif family == "OUTC":
        code = norm(raw.get("outc_cod"))

        if not code:
            problems.append("MISSING_OUTCOME_CODE")
        elif code not in contract["outcome_codes"]:
            problems.append("UNKNOWN_OUTCOME_CODE")

        clean["outcome_normalized"] = code or None

    elif family == "INDI":
        seq = posint(raw.get("indi_drug_seq"))
        pt = norm(raw.get("indi_pt"))

        if seq is None:
            problems.append("INVALID_INDI_DRUG_SEQ")

        if not pt:
            problems.append("MISSING_INDICATION")

        clean.update(
            indi_drug_seq_num=seq,
            indication_normalized=pt or None,
        )

    elif family == "THER":
        seq = posint(raw.get("dsg_drug_seq"))
        start = full_date(raw.get("start_dt"))
        end = full_date(raw.get("end_dt"))

        if seq is None:
            problems.append("INVALID_THER_DRUG_SEQ")

        if norm(raw.get("start_dt")) and start is None:
            problems.append("INVALID_OR_PARTIAL_START_DATE")

        if norm(raw.get("end_dt")) and end is None:
            problems.append("INVALID_OR_PARTIAL_END_DATE")

        if start and end and end < start:
            problems.append("END_BEFORE_START")

        clean.update(
            dsg_drug_seq_num=seq,
            start_date=start,
            end_date=end,
        )

    elif family == "RPSR":
        code = norm(raw.get("rpsr_cod"))

        if not code:
            problems.append("MISSING_RPSR_CODE")

        clean["source_code_normalized"] = code or None

    errors = [
        code for code in problems
        if contract["severity"][code] == "critical"
    ]

    warnings = [
        code for code in problems
        if contract["severity"][code] == "warning"
    ]

    return clean, errors, warnings


def table_exists(uri, options):
    return DeltaTable.is_deltatable(
        uri,
        storage_options=options,
    )


def partition_count(uri, quarter, options):
    """Compter les lignes d'une partition Delta."""
    if not table_exists(uri, options):
        return 0

    table = DeltaTable(
        uri,
        storage_options=options,
    )

    return table.to_pyarrow_dataset().count_rows(
        filter=ds.field("_batch_id") == quarter
    )


def write_partition(uri, reader, quarter, options):
    """Ecrire ou remplacer uniquement un trimestre."""
    exists = table_exists(uri, options)

    write_deltalake(
        uri,
        reader,
        mode="overwrite" if exists else "error",
        predicate=(
            f"_batch_id = '{quarter}'" if exists else None
        ),
        partition_by=(
            None if exists else ["_batch_id"]
        ),
        schema_mode=None,
        storage_options=options,
        target_file_size=32 * 1024 * 1024,
    )

    return DeltaTable(
        uri,
        storage_options=options,
    ).version()


def run(family, quarter):
    """Traiter une famille et un trimestre."""
    options = delta_storage_options()
    contract, hash_rules = read_contract()

    bronze = DeltaTable(
        bronze_uri(family),
        storage_options=options,
    )
    source = bronze.to_pyarrow_dataset()

    missing = (
        REQUIRED[family]
        | {"_batch_id", "_source_file", "_source_sha256"}
    )
    missing -= set(source.schema.names)

    if missing:
        raise RuntimeError(
            f"{family}: colonnes Bronze manquantes "
            f"{sorted(missing)}"
        )

    filter_q = ds.field("_batch_id") == quarter
    count_source = source.count_rows(filter=filter_q)

    if count_source == 0:
        raise RuntimeError(
            f"Aucune source {family}/{quarter}"
        )

    source_sha = source.head(
        1,
        columns=["_source_sha256"],
        filter=filter_q,
    ).column(0)[0].as_py()

    silver_uri = (
        f"s3://{BUCKET}/silver/faers/{family.lower()}"
    )
    quarantine_uri = (
        f"s3://{BUCKET}/governance/"
        f"quarantine/{family.lower()}"
    )

    REPORTS.mkdir(parents=True, exist_ok=True)

    report_file = (
        REPORTS
        / f"silver_{family.lower()}_{quarter}.json"
    )

    if is_processed(f"silver:{family}", quarter, source_sha, hash_rules):
        print(f"[SKIP] {family}/{quarter} deja enregistre (suivi).")
        return

    # Idempotence : rapport final + comptages exacts.
    if report_file.exists():
        previous = json.loads(
            report_file.read_text(encoding="utf-8")
        )

        if (
            previous.get("status") == "SUCCESS"
            and previous.get("source_sha256") == source_sha
            and previous.get("rules_sha256") == hash_rules
        ):
            silver_count = partition_count(
                silver_uri, quarter, options
            )
            quarantine_count = partition_count(
                quarantine_uri, quarter, options
            )

            if (
                silver_count == previous["accepted_rows"]
                and quarantine_count
                == previous["quarantined_rows"]
            ):
                print(
                    f"[SKIP] {family}/{quarter} "
                    "deja valide"
                )
                mark_processed(
                    f"silver:{family}", quarter, source_sha, hash_rules,
                    rows=silver_count, status="VERIFIED",
                )
                return

    processed_at = datetime.now(timezone.utc)

    extra_fields = [
        pa.field(name, dtype)
        for name, dtype in EXTRA[family]
    ]

    extra_fields += [
        pa.field("quality_status", pa.string()),
        pa.field(
            "quality_warnings",
            pa.list_(pa.string()),
        ),
        pa.field("_rules_sha256", pa.string()),
        pa.field("_bronze_version", pa.int64()),
        pa.field(
            "_silver_processed_at",
            pa.timestamp("us", tz="UTC"),
        ),
    ]

    if (
        set(source.schema.names)
        & {field.name for field in extra_fields}
    ):
        raise ValueError(
            "Conflit avec les colonnes Silver"
        )

    schema = pa.schema(
        list(source.schema) + extra_fields
    )

    stats = Counter()
    violations = Counter()

    # Fichier temporaire pour conserver les rejets
    # sans accumuler tous les rejets en RAM.
    with tempfile.TemporaryDirectory(
        prefix="medigovern_rel_"
    ) as folder:

        quarantine_jsonl = (
            Path(folder) / "rejects.jsonl"
        )

        with quarantine_jsonl.open(
            "w",
            encoding="utf-8",
        ) as output:

            def batches():
                scanner = source.scanner(
                    filter=filter_q,
                    batch_size=5000,
                )

                for batch in scanner.to_batches():
                    accepted = []

                    for raw in batch.to_pylist():
                        stats["source"] += 1

                        clean, errors, warnings = transform(
                            raw,
                            family,
                            contract,
                        )

                        violations.update(
                            errors + warnings
                        )

                        if errors:
                            stats["rejected"] += 1

                            record = {
                                "_batch_id": quarter,
                                "_source_file": raw.get(
                                    "_source_file"
                                ),
                                "_source_sha256": raw.get(
                                    "_source_sha256"
                                ),
                                "primaryid": raw.get(
                                    "primaryid"
                                ),
                                "rule_ids": errors,
                                "raw_record_json": json.dumps(
                                    raw,
                                    default=str,
                                    ensure_ascii=False,
                                ),
                                "_quarantined_at": (
                                    processed_at.isoformat()
                                ),
                            }

                            output.write(
                                json.dumps(
                                    record,
                                    ensure_ascii=False,
                                ) + "\n"
                            )

                            continue

                        stats["accepted"] += 1

                        if warnings:
                            stats["warning_rows"] += 1

                        clean.update(
                            quality_status=(
                                "WARNING" if warnings
                                else "VALID"
                            ),
                            quality_warnings=warnings,
                            _rules_sha256=hash_rules,
                            _bronze_version=bronze.version(),
                            _silver_processed_at=processed_at,
                        )

                        accepted.append(clean)

                    if accepted:
                        yield pa.RecordBatch.from_pylist(
                            accepted,
                            schema=schema,
                        )

            reader = pa.RecordBatchReader.from_batches(
                schema,
                batches(),
            )

            silver_version = write_partition(
                silver_uri,
                reader,
                quarter,
                options,
            )

        # Reconciliation des lignes examinees.
        if (
            stats["source"] != count_source
            or (
                stats["accepted"] + stats["rejected"]
                != count_source
            )
        ):
            raise RuntimeError(
                "Echec de reconciliation du lot"
            )

        # La quarantaine est une table Delta separee.
        if stats["rejected"]:

            def rejected_batches():
                with quarantine_jsonl.open(
                    "r",
                    encoding="utf-8",
                ) as source_file:

                    chunk = []

                    for line in source_file:
                        row = json.loads(line)
                        row["_quarantined_at"] = processed_at
                        chunk.append(row)

                        if len(chunk) == 2000:
                            yield pa.RecordBatch.from_pylist(
                                chunk,
                                schema=Q_SCHEMA,
                            )
                            chunk = []

                    if chunk:
                        yield pa.RecordBatch.from_pylist(
                            chunk,
                            schema=Q_SCHEMA,
                        )

            qreader = pa.RecordBatchReader.from_batches(
                Q_SCHEMA,
                rejected_batches(),
            )

            write_partition(
                quarantine_uri,
                qreader,
                quarter,
                options,
            )

        elif (
            table_exists(quarantine_uri, options)
            and partition_count(
                quarantine_uri, quarter, options
            ) > 0
        ):
            # Retirer d'eventuels anciens rejets Q1/Q2/Q3
            # si le retraitement courant n'en produit plus.
            empty = pa.Table.from_batches(
                [],
                schema=Q_SCHEMA,
            )

            write_partition(
                quarantine_uri,
                empty,
                quarter,
                options,
            )

    actual = partition_count(
        silver_uri, quarter, options
    )
    q_actual = partition_count(
        quarantine_uri, quarter, options
    )

    if (
        actual != stats["accepted"]
        or q_actual != stats["rejected"]
    ):
        raise RuntimeError(
            "Comptage Delta incorrect : "
            f"silver={actual}, quarantine={q_actual}"
        )

    mark_processed(
        f"silver:{family}", quarter, source_sha, hash_rules,
        rows=stats["accepted"],
    )

    report = {
        "status": "SUCCESS",
        "family": family,
        "quarter": quarter,
        "source_sha256": source_sha,
        "rules_sha256": hash_rules,
        "bronze_version": bronze.version(),
        "silver_version": silver_version,
        "source_rows": stats["source"],
        "accepted_rows": stats["accepted"],
        "quarantined_rows": stats["rejected"],
        "accepted_with_warnings": stats["warning_rows"],
        "rule_violations": dict(violations),
        "completed_at_utc": datetime.now(
            timezone.utc
        ).isoformat(),
    }

    report_file.write_text(
        json.dumps(
            report,
            indent=2,
            ensure_ascii=False,
        ),
        encoding="utf-8",
    )

    print(
        f"[OK] {family}/{quarter} : "
        f"source={count_source:,}, "
        f"silver={actual:,}, "
        f"rejets={q_actual:,}, "
        f"alertes={stats['warning_rows']:,}, "
        f"v{silver_version}"
    )


def main():
    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--quarter",
        choices=(*QUARTERS, "ALL"),
        required=True,
    )
    parser.add_argument(
        "--family",
        choices=(*FAMILIES_REL, "ALL"),
        default="ALL",
    )

    args = parser.parse_args()

    quarters = (
        QUARTERS
        if args.quarter == "ALL"
        else (args.quarter,)
    )
    families = (
        FAMILIES_REL
        if args.family == "ALL"
        else (args.family,)
    )

    for quarter in quarters:
        for family in families:
            print(
                f"[RUN] {quarter} / {family}",
                flush=True,
            )
            run(family, quarter)


if __name__ == "__main__":
    main()
