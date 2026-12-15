
"""MediGovern AI - FDA Bronze Zone.

Objectif :
- Lire les fichiers sources depuis Landing S3.
- Verifier leur integrite SHA-256.
- Lire les enregistrements ASCII par petits lots.
- Preserver les champs FDA sous forme de strings.
- Ajouter les metadonnees techniques.
- Ecrire sept tables Delta partitionnees par trimestre.
- Eviter les doubles ingestions.
- Verifier le nombre de lignes apres chaque commit.
"""

from __future__ import annotations
from medigovern.governance.batch_tracking import is_processed, mark_processed

import argparse
import csv
import json
import os
import tempfile

from datetime import datetime, timezone
from pathlib import Path

import pyarrow as pa
import pyarrow.dataset as ds

from deltalake import DeltaTable, write_deltalake

from .landing import (
    BUCKET,
    FAMILIES,
    QUARTERS,
    REPORT_DIR,
    landing_key,
    s3_client,
    sha256_file,
)


# --------------------------------------------------
# 1. Configuration Delta Lake / SeaweedFS
# --------------------------------------------------

def delta_storage_options():
    """Connexion S3 native utilisee par delta-rs."""

    return {
        "AWS_ENDPOINT_URL": os.environ[
            "S3_ENDPOINT_URL"
        ],
        "AWS_ACCESS_KEY_ID": os.environ[
            "AWS_ACCESS_KEY_ID"
        ],
        "AWS_SECRET_ACCESS_KEY": os.environ[
            "AWS_SECRET_ACCESS_KEY"
        ],
        "AWS_REGION": "us-east-1",
        "AWS_ALLOW_HTTP": "true",
        "AWS_VIRTUAL_HOSTED_STYLE_REQUEST": "false",
        "aws_conditional_put": "etag",
    }


def bronze_uri(family: str) -> str:
    """Adresse S3 de la table Bronze."""

    return (
        f"s3://{BUCKET}/bronze/faers/"
        f"{family.lower()}"
    )


# --------------------------------------------------
# 2. Verification des fichiers Landing
# --------------------------------------------------

def landing_info(s3, quarter, family):
    """Verifier un objet source dans Landing."""

    key = landing_key(quarter, family)

    remote = s3.head_object(
        Bucket=BUCKET,
        Key=key,
    )

    checksum = remote.get(
        "Metadata", {}
    ).get("sha256")

    if not checksum or len(checksum) != 64:
        raise ValueError(
            f"SHA-256 absent de Landing : {key}. "
            "Executer landing.py au prealable."
        )

    if remote["ContentLength"] <= 0:
        raise ValueError(
            f"Fichier vide dans Landing : {key}"
        )

    return {
        "quarter": quarter,
        "family": family,
        "key": key,
        "filename": Path(key).name,
        "size_bytes": remote["ContentLength"],
        "sha256": checksum,
    }


# --------------------------------------------------
# 3. Recuperation de la source depuis S3
# --------------------------------------------------

def download_landing(s3, info, target):
    """Telecharger et verifier les octets sources."""

    s3.download_file(
        BUCKET,
        info["key"],
        str(target),
    )

    actual_size = target.stat().st_size
    actual_hash = sha256_file(target)

    if actual_size != info["size_bytes"]:
        raise RuntimeError(
            f"Taille incorrecte : {info['key']}"
        )

    if actual_hash != info["sha256"]:
        raise RuntimeError(
            f"SHA-256 incorrect : {info['key']}"
        )

    print(
        f"[OK] Source S3 verifiee : "
        f"{info['filename']}"
    )


# --------------------------------------------------
# 4. Lecture du schema ASCII FDA
# --------------------------------------------------

def get_source_schema(path):
    """Lire la premiere ligne du fichier TXT."""

    with path.open(
        "r",
        encoding="latin-1",
        newline="",
    ) as stream:

        reader = csv.reader(
            stream,
            delimiter="$",
            quoting=csv.QUOTE_NONE,
        )

        try:
            first_line = next(reader)
        except StopIteration:
            raise ValueError(
                f"Fichier vide : {path}"
            )

    names = [
        value.strip().lstrip("\ufeff").lower()
        for value in first_line
    ]

    if not names or any(not col for col in names):
        raise ValueError("En-tetes vides")

    if len(names) != len(set(names)):
        raise ValueError("Colonnes dupliquees")

    if any(col.startswith("_") for col in names):
        raise ValueError(
            "Conflit avec les colonnes techniques"
        )

    fields = [
        pa.field(name, pa.string())
        for name in names
    ]

    fields.extend([
        pa.field("_batch_id", pa.string()),
        pa.field("_source_file", pa.string()),
        pa.field(
            "_ingested_at",
            pa.timestamp("us", tz="UTC"),
        ),
        pa.field("_source_sha256", pa.string()),
    ])

    return names, pa.schema(fields)


# --------------------------------------------------
# 5. Construction des RecordBatches PyArrow
# --------------------------------------------------

def make_batch(
    buffer, schema, quarter,
    filename, timestamp, checksum
):
    """Convertir un groupe de lignes en RecordBatch."""

    size = len(next(iter(buffer.values())))

    columns = dict(buffer)

    columns["_batch_id"] = [quarter] * size
    columns["_source_file"] = [filename] * size
    columns["_ingested_at"] = [timestamp] * size
    columns["_source_sha256"] = [checksum] * size

    return pa.RecordBatch.from_pydict(
        columns,
        schema=schema,
    )


def iter_batches(
    path, names, schema, info,
    stats, chunk_size=5000
):
    """Lire le TXT progressivement, sans tout charger."""

    csv.field_size_limit(10_000_000)

    ingested_at = datetime.now(timezone.utc)

    buffer = {
        name: [] for name in names
    }

    with path.open(
        "r",
        encoding="latin-1",
        newline="",
    ) as source:

        reader = csv.reader(
            source,
            delimiter="$",
            quoting=csv.QUOTE_NONE,
        )

        # Ignorer l'en-tete (deja lu)
        next(reader)

        for values in reader:

            if not values:
                continue

            if len(values) != len(names):
                raise ValueError(
                    f"{info['filename']} : "
                    f"ligne {reader.line_num}, "
                    f"{len(values)} champs au lieu "
                    f"de {len(names)}"
                )

            for name, value in zip(names, values):
                buffer[name].append(value)

            count = len(buffer[names[0]])

            if count >= chunk_size:

                batch = make_batch(
                    buffer,
                    schema,
                    info["quarter"],
                    info["filename"],
                    ingested_at,
                    info["sha256"],
                )

                stats["rows"] += batch.num_rows
                yield batch

                buffer = {
                    name: [] for name in names
                }

        # Dernier groupe incomplet
        if buffer[names[0]]:

            batch = make_batch(
                buffer,
                schema,
                info["quarter"],
                info["filename"],
                ingested_at,
                info["sha256"],
            )

            stats["rows"] += batch.num_rows
            yield batch


# --------------------------------------------------
# 6. Identification des partitions existantes
# --------------------------------------------------

def existing_table(uri, options):
    """Charger Delta si la table existe."""

    if not DeltaTable.is_deltatable(
        uri,
        storage_options=options,
    ):
        return None

    return DeltaTable(
        uri,
        storage_options=options,
    )


def has_partition(table, quarter):
    """Verifier la presence d'un trimestre."""

    if table is None:
        return False

    return any(
        part.get("_batch_id") == quarter
        for part in table.partitions()
    )


def partition_row_count(table, quarter):
    """Compter les lignes d'un trimestre Delta."""

    dataset = table.to_pyarrow_dataset()

    return dataset.count_rows(
        filter=ds.field("_batch_id") == quarter
    )


# --------------------------------------------------
# 7. Ingestion d'une famille pour un trimestre
# --------------------------------------------------

def ingest_one(s3, info, replace=False):
    """Executer une ingestion transactionnelle Delta."""

    quarter = info["quarter"]
    family = info["family"]

    uri = bronze_uri(family)
    options = delta_storage_options()

    table = existing_table(uri, options)

    # Table de suivi : lot deja enregistre avec la meme source.
    if not replace and is_processed(
        f"bronze:{family}", quarter, info["sha256"]
    ):
        print(f"[SKIP] Bronze {family}/{quarter} deja enregistree (suivi).")
        return {
            "quarter": quarter,
            "family": family,
            "status": "skipped",
            "rows": partition_row_count(table, quarter) if table else 0,
            "delta_version": table.version() if table else None,
            "table_uri": uri,
            "source_sha256": info["sha256"],
        }

    already_loaded = has_partition(
        table, quarter
    )

    if already_loaded and not replace:

        print(
            f"[SKIP] Bronze {family}/{quarter} "
            "deja ingeree."
        )

        mark_processed(
            f"bronze:{family}", quarter, info["sha256"],
            rows=partition_row_count(table, quarter), status="VERIFIED",
        )

        return {
            "quarter": quarter,
            "family": family,
            "status": "skipped",
            "rows": partition_row_count(
                table, quarter
            ),
            "delta_version": table.version(),
            "table_uri": uri,
            "source_sha256": info["sha256"],
        }

    # Un repertoire temporaire est supprime
    # automatiquement a la fin du traitement.
    with tempfile.TemporaryDirectory(
        prefix="medigovern_bronze_"
    ) as temp_dir:

        local_file = (
            Path(temp_dir) / info["filename"]
        )

        # Bronze lit vraiment depuis Landing S3
        download_landing(
            s3, info, local_file
        )

        names, schema = get_source_schema(
            local_file
        )

        stats = {"rows": 0}

        batches = iter_batches(
            local_file,
            names,
            schema,
            info,
            stats,
        )

        reader = pa.RecordBatchReader.from_batches(
            schema,
            batches,
        )

        # Ecriture initiale ou incrementale
        if table is None:
            mode = "error"
            predicate = None

        elif already_loaded and replace:
            mode = "overwrite"
            predicate = (
                f"_batch_id = '{quarter}'"
            )

        else:
            mode = "append"
            predicate = None

        print(
            f"[WRITE] {family}/{quarter} "
            f"| mode={mode}"
        )

        write_deltalake(
            uri,
            reader,
            mode=mode,
            partition_by=(
                ["_batch_id"]
                if table is None else None
            ),
            predicate=predicate,
            schema_mode=(
                "merge" if table is not None
                else None
            ),
            storage_options=options,
            target_file_size=32 * 1024 * 1024,
        )

    # Lire la nouvelle version de la table
    updated = DeltaTable(
        uri,
        storage_options=options,
    )

    actual_rows = partition_row_count(
        updated, quarter
    )

    if actual_rows != stats["rows"]:
        raise RuntimeError(
            f"ERREUR DE COMPTAGE {family}/{quarter} : "
            f"source={stats['rows']}, "
            f"Delta={actual_rows}"
        )

    if actual_rows == 0:
        raise RuntimeError(
            f"Lot vide : {family}/{quarter}"
        )

    print(
        f"[OK] {family}/{quarter} : "
        f"{actual_rows:,} lignes"
    )

    print(
        f"[OK] Version Delta : "
        f"{updated.version()}"
    )

    mark_processed(
        f"bronze:{family}", quarter, info["sha256"], rows=actual_rows,
    )

    return {
        "quarter": quarter,
        "family": family,
        "status": "loaded",
        "rows": actual_rows,
        "delta_version": updated.version(),
        "table_uri": uri,
        "source_sha256": info["sha256"],
    }


# --------------------------------------------------
# 8. Sauvegarde du rapport
# --------------------------------------------------

def save_report(selection, results):
    """Produire un rapport technique Bronze."""

    REPORT_DIR.mkdir(
        parents=True,
        exist_ok=True,
    )

    report = {
        "pipeline": "medigovern_bronze",
        "quarter_selection": selection,
        "generated_at_utc": datetime.now(
            timezone.utc
        ).isoformat(),
        "results": results,
    }

    output = (
        REPORT_DIR
        / f"bronze_{selection}.json"
    )

    output.write_text(
        json.dumps(
            report,
            indent=2,
            ensure_ascii=False,
        ),
        encoding="utf-8",
    )

    print(f"\n[REPORT] {output}")


# --------------------------------------------------
# 9. Programme principal
# --------------------------------------------------

def main():
    parser = argparse.ArgumentParser(
        description="MediGovern - FDA Bronze Delta"
    )

    parser.add_argument(
        "--quarter",
        required=True,
        choices=(*QUARTERS, "ALL"),
    )

    parser.add_argument(
        "--family",
        default="ALL",
        choices=(*FAMILIES, "ALL"),
    )

    parser.add_argument(
        "--replace",
        action="store_true",
        help="Retraiter une partition explicitement",
    )

    args = parser.parse_args()

    # Eviter un remplacement massif accidentel
    if args.replace and (
        args.quarter == "ALL"
        or args.family == "ALL"
    ):
        parser.error(
            "--replace exige un seul trimestre "
            "et une seule famille"
        )

    quarters = (
        QUARTERS
        if args.quarter == "ALL"
        else (args.quarter,)
    )

    families = (
        FAMILIES
        if args.family == "ALL"
        else (args.family,)
    )

    s3 = s3_client()
    s3.head_bucket(Bucket=BUCKET)

    # Verifier toutes les sources Landing
    # avant toute ecriture Delta.
    sources = []

    for quarter in quarters:
        for family in families:
            sources.append(
                landing_info(
                    s3, quarter, family
                )
            )

    print(
        f"\n[INFO] {len(sources)} sources "
        "Landing disponibles."
    )

    results = []

    for number, info in enumerate(
        sources, start=1
    ):

        print(
            f"\n[BRONZE {number}/{len(sources)}] "
            f"{info['quarter']} / "
            f"{info['family']}"
        )

        result = ingest_one(
            s3, info,
            replace=args.replace,
        )

        results.append(result)

        # Sauvegarde progressive apres chaque succes
        save_report(args.quarter, results)

    print(
        "\n[SUCCESS] Ingestion Bronze terminee."
    )


if __name__ == "__main__":
    main()
