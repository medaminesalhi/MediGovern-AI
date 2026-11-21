
"""MediGovern AI - FDA Landing Zone.

Objectif :
- Decouvrir les 7 familles ASCII pour chaque trimestre.
- Exclure les PDF et autres fichiers.
- Calculer SHA-256 pour chaque fichier.
- Copier les TXT originaux dans SeaweedFS S3.
- Refuser tout ecrasement silencieux.
- Produire un rapport d'ingestion JSON.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os

from datetime import datetime, timezone
from pathlib import Path

import boto3

from botocore.config import Config
from botocore.exceptions import ClientError


# --------------------------------------------------
# 1. Configuration
# --------------------------------------------------

QUARTERS = ("2026Q1", "2026Q2", "2026Q3")

FAMILIES = (
    "DEMO",
    "DRUG",
    "REAC",
    "OUTC",
    "INDI",
    "THER",
    "RPSR",
)

DATA_DIR = Path(
    os.getenv("MEDIGOVERN_DATA_DIR", "/app/data")
)

REPORT_DIR = Path(
    os.getenv("MEDIGOVERN_REPORT_DIR", "/app/reports")
)

BUCKET = os.getenv("S3_BUCKET", "lakehouse")


# --------------------------------------------------
# 2. Connexion S3
# --------------------------------------------------

def s3_client():
    """Creer un client Boto3 vers SeaweedFS."""

    return boto3.client(
        "s3",
        endpoint_url=os.environ["S3_ENDPOINT_URL"],
        aws_access_key_id=os.environ[
            "AWS_ACCESS_KEY_ID"
        ],
        aws_secret_access_key=os.environ[
            "AWS_SECRET_ACCESS_KEY"
        ],
        region_name="us-east-1",
        config=Config(
            signature_version="s3v4",
            s3={"addressing_style": "path"},
            retries={"max_attempts": 5},
        ),
    )


# --------------------------------------------------
# 3. Recherche des fichiers locaux
# --------------------------------------------------

def find_source(quarter: str, family: str) -> Path:
    """Trouver un fichier FDA dans un dossier trimestriel."""

    if quarter not in QUARTERS:
        raise ValueError(f"Trimestre invalide : {quarter}")

    if family not in FAMILIES:
        raise ValueError(f"Famille invalide : {family}")

    folder = DATA_DIR / (
        f"faers_ascii_{quarter.lower()}"
    )

    if not folder.is_dir():
        raise FileNotFoundError(
            f"Dossier inexistant : {folder}"
        )

    # Exemple : DEMO26Q1.txt
    expected_name = (
        f"{family}{quarter[2:]}.txt"
    ).lower()

    matches = [
        path
        for path in folder.rglob("*")
        if path.is_file()
        and path.name.lower() == expected_name
    ]

    if len(matches) != 1:
        raise FileNotFoundError(
            f"{quarter}/{family} : attendu "
            f"exactement un {expected_name}, "
            f"trouve {len(matches)} fichier(s)"
        )

    return matches[0]


# --------------------------------------------------
# 4. Empreinte SHA-256
# --------------------------------------------------

def sha256_file(path: Path) -> str:
    """Calculer SHA-256 en lisant par blocs de 1 MiB."""

    digest = hashlib.sha256()

    with path.open("rb") as stream:
        for chunk in iter(
            lambda: stream.read(1024 * 1024),
            b"",
        ):
            digest.update(chunk)

    return digest.hexdigest()


# --------------------------------------------------
# 5. Chemin objet dans SeaweedFS
# --------------------------------------------------

def landing_key(quarter: str, family: str) -> str:
    """Construire une cle S3 stable."""

    filename = (
        f"{family}{quarter[2:]}.txt"
    )

    return (
        f"landing/faers/{quarter}/{filename}"
    )


# --------------------------------------------------
# 6. Inspecter un objet existant
# --------------------------------------------------

def head_object_or_none(s3, bucket, key):
    """Retourner les metadonnees S3, ou None si absent."""

    try:
        return s3.head_object(
            Bucket=bucket,
            Key=key,
        )

    except ClientError as error:
        code = error.response.get(
            "Error", {}
        ).get("Code")

        if code in ("404", "NoSuchKey", "NotFound"):
            return None

        raise


# --------------------------------------------------
# 7. Inventaire avant transfert
# --------------------------------------------------

def build_inventory(quarters, families):
    """Verifier toutes les sources selectionnees."""

    inventory = []

    for quarter in quarters:
        for family in families:

            path = find_source(
                quarter, family
            )

            info = {
                "quarter": quarter,
                "family": family,
                "filename": path.name,
                "local_path": str(path),
                "size_bytes": path.stat().st_size,
                "sha256": sha256_file(path),
                "s3_key": landing_key(
                    quarter, family
                ),
            }

            inventory.append(info)

            size_mib = (
                info["size_bytes"] / (1024 * 1024)
            )

            print(
                f"[FOUND] {quarter} / {family} "
                f"| {size_mib:.2f} MiB"
            )

    print(
        f"\n[INFO] {len(inventory)} "
        "fichiers TXT verifies."
    )

    return inventory


# --------------------------------------------------
# 8. Transfert vers SeaweedFS
# --------------------------------------------------

def upload_one(s3, info):
    """Uploader sans ecraser un objet different."""

    path = Path(info["local_path"])
    key = info["s3_key"]

    existing = head_object_or_none(
        s3, BUCKET, key
    )

    if existing is not None:

        remote_sha = existing.get(
            "Metadata", {}
        ).get("sha256")

        remote_size = existing["ContentLength"]

        if (
            remote_sha != info["sha256"]
            or remote_size != info["size_bytes"]
        ):
            raise RuntimeError(
                f"CONFLIT LANDING : {key}\n"
                "L'objet existe, mais son contenu "
                "ou ses metadonnees different."
            )

        print(
            f"[SKIP] Identique : "
            f"s3://{BUCKET}/{key}"
        )

        return "skipped"

    s3.upload_file(
        Filename=str(path),
        Bucket=BUCKET,
        Key=key,
        ExtraArgs={
            "Metadata": {
                "sha256": info["sha256"]
            }
        },
    )

    remote = s3.head_object(
        Bucket=BUCKET,
        Key=key,
    )

    remote_sha = remote.get(
        "Metadata", {}
    ).get("sha256")

    if (
        remote["ContentLength"] != info["size_bytes"]
        or remote_sha != info["sha256"]
    ):
        raise RuntimeError(
            f"Echec de verification S3 : {key}"
        )

    print(
        f"[OK] s3://{BUCKET}/{key}"
    )

    return "uploaded"


# --------------------------------------------------
# 9. Rapport JSON
# --------------------------------------------------

def save_report(quarter_arg, files, dry_run):
    """Conserver une trace locale de l'execution."""

    REPORT_DIR.mkdir(
        parents=True,
        exist_ok=True,
    )

    report = {
        "pipeline": "medigovern_landing",
        "quarter_selection": quarter_arg,
        "generated_at_utc": datetime.now(
            timezone.utc
        ).isoformat(),
        "dry_run": dry_run,
        "file_count": len(files),
        "files": files,
    }

    output = (
        REPORT_DIR
        / f"landing_{quarter_arg}.json"
    )

    output.write_text(
        json.dumps(
            report,
            indent=2,
            ensure_ascii=False,
        ),
        encoding="utf-8",
    )

    print(f"[REPORT] {output}")


# --------------------------------------------------
# 10. Programme principal
# --------------------------------------------------

def main():
    parser = argparse.ArgumentParser(
        description="MediGovern - FDA Landing Zone"
    )

    parser.add_argument(
        "--quarter",
        required=True,
        choices=(*QUARTERS, "ALL"),
        help="Trimestre ou ALL",
    )

    parser.add_argument(
        "--family",
        default="ALL",
        choices=(*FAMILIES, "ALL"),
        help="Famille de fichiers ou ALL",
    )

    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Inventaire sans upload S3",
    )

    args = parser.parse_args()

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

    print("\n=== MEDIGOVERN LANDING ===")

    # Verification complete avant upload
    files = build_inventory(
        quarters, families
    )

    if args.dry_run:
        for info in files:
            info["status"] = "inventory_only"

        save_report(
            args.quarter, files, True
        )

        print("[DONE] Aucun upload effectue.")
        return

    s3 = s3_client()

    # Verifier que le bucket existe
    s3.head_bucket(Bucket=BUCKET)

    for number, info in enumerate(
        files, start=1
    ):

        print(
            f"\n[LANDING {number}/{len(files)}] "
            f"{info['quarter']} / "
            f"{info['family']}"
        )

        info["status"] = upload_one(
            s3, info
        )

    save_report(
        args.quarter, files, False
    )

    print(
        "\n[SUCCESS] Landing terminee."
    )


if __name__ == "__main__":
    main()
