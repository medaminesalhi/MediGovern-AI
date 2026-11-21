
"""Pipeline complet FDA 2026 : Landing + Bronze."""

import argparse
import json
import os

from datetime import datetime, timezone
from pathlib import Path

from .landing import (
    FAMILIES,
    QUARTERS,
    find_source,
    s3_client,
    sha256,
    stage_file,
)
from .bronze import ingest


REPORT_DIR = Path(
    os.getenv("MEDIGOVERN_REPORT_DIR", "/app/reports")
)


def inventory():
    """Verifier les 21 fichiers avant ingestion."""

    files = []

    for quarter in QUARTERS:
        for family in FAMILIES:

            path = find_source(quarter, family)

            info = {
                "quarter": quarter,
                "family": family,
                "filename": path.name,
                "source_path": str(path),
                "size_bytes": path.stat().st_size,
                "sha256": sha256(path),
            }

            files.append(info)

            size_mb = info["size_bytes"] / (1024 * 1024)

            print(
                f"[FOUND] {quarter} / {family}: "
                f"{size_mb:.2f} MiB"
            )

    REPORT_DIR.mkdir(
        parents=True,
        exist_ok=True,
    )

    manifest = {
        "dataset": "FDA_FAERS_2026",
        "generated_at": datetime.now(
            timezone.utc
        ).isoformat(),
        "file_count": len(files),
        "files": files,
    }

    output = REPORT_DIR / "fda_2026_inventory.json"

    output.write_text(
        json.dumps(
            manifest,
            indent=2,
            ensure_ascii=False,
        ),
        encoding="utf-8",
    )

    print(f"\n[OK] {len(files)} fichiers identifies")
    print(f"[OK] Inventaire : {output}")

    return files


def run_landing(files):
    """Copier tous les fichiers TXT dans SeaweedFS."""

    s3 = s3_client()

    bucket = os.getenv("S3_BUCKET", "lakehouse")
    s3.head_bucket(Bucket=bucket)

    for number, info in enumerate(files, start=1):

        print(
            f"\n[LANDING {number}/{len(files)}] "
            f"{info['quarter']} / {info['family']}"
        )

        stage_file(
            s3,
            Path(info["source_path"]),
            info["quarter"],
        )

    print("\n[SUCCESS] Landing terminee")


def run_bronze(files):
    """Alimenter les sept tables Delta, lot par lot."""

    for number, info in enumerate(files, start=1):

        print(
            f"\n[BRONZE {number}/{len(files)}] "
            f"{info['quarter']} / {info['family']}"
        )

        ingest(
            quarter=info["quarter"],
            family=info["family"],
            replace=False,
        )

    print("\n[SUCCESS] Bronze terminee")


def main():
    parser = argparse.ArgumentParser(
        description="MediGovern FDA ingestion pipeline"
    )

    parser.add_argument(
        "--phase",
        choices=("inventory", "landing", "bronze", "all"),
        required=True,
    )

    args = parser.parse_args()

    # Toujours verifier toutes les sources d'abord.
    files = inventory()

    if args.phase in ("landing", "all"):
        run_landing(files)

    if args.phase in ("bronze", "all"):
        run_bronze(files)

    print(f"\n[DONE] Phase : {args.phase}")


if __name__ == "__main__":
    main()
