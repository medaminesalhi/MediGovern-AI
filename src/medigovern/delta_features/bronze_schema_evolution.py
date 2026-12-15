"""Demonstration Schema Evolution sur la couche Bronze, en trois lots.

- Lecture seule de la table Bronze reelle (bronze/faers/demo).
- Ecritures uniquement sous sandbox/schema_evolution : les donnees FDA
  originales ne sont jamais modifiees.
- reporter_country est presente dans les trois fichiers DEMO reels.
- report_channel n'existe pas dans les fichiers FDA : la colonne est
  SIMULEE a l'arrivee du lot 2026Q3, et ses valeurs sont deterministes
  (derivees du primaryid).

Sorties : versions, schemas par version, NULL pour les anciens lots,
refus sans schema_mode, et section "bronze_schema_evolution" ajoutee a
reports/delta_features_demo.json.

Usage (dans le conteneur) :
    python -m medigovern.delta_features.bronze_schema_evolution \
        --root s3://lakehouse/sandbox/schema_evolution
"""

import argparse
import hashlib
import json
import os
from pathlib import Path

import pyarrow as pa
import pyarrow.dataset as ds
from deltalake import DeltaTable, write_deltalake

from medigovern.gold.common import storage_options

SRC = f"s3://{os.getenv('S3_BUCKET', 'lakehouse')}/bronze/faers/demo"
QUARTERS = ["2026Q1", "2026Q2", "2026Q3"]
CHANNELS = ["MANUFACTURER", "HEALTH_PROFESSIONAL", "CONSUMER"]
SIMULATED_COLUMN = "report_channel"
DEFAULT_REPORT_DIR = os.getenv("MEDIGOVERN_REPORT_DIR", "/app/reports")


def read_batch(quarter, opts):
    dt = DeltaTable(SRC, storage_options=opts)
    return dt.to_pyarrow_dataset().to_table(
        filter=ds.field("_batch_id") == quarter
    )


def simulated_channel(table):
    values = []
    for primaryid in table.column("primaryid").to_pylist():
        digest = hashlib.md5((primaryid or "").encode()).hexdigest()
        values.append(CHANNELS[int(digest[:8], 16) % len(CHANNELS)])
    return pa.array(values, pa.string())


def describe_version(uri, opts, version):
    table = DeltaTable(uri, storage_options=opts, version=version)
    names = table.schema().to_arrow().names
    columns = ["_batch_id"]
    if SIMULATED_COLUMN in names:
        columns.append(SIMULATED_COLUMN)
    data = table.to_pyarrow_table(columns=columns)
    per_batch = {}
    for quarter in sorted(set(data.column("_batch_id").to_pylist())):
        mask = [v == quarter for v in data.column("_batch_id").to_pylist()]
        part = data.filter(pa.array(mask))
        entry = {"lignes": part.num_rows}
        if SIMULATED_COLUMN in names:
            entry["report_channel_null"] = part.column(
                SIMULATED_COLUMN
            ).null_count
        per_batch[quarter] = entry
    return {
        "version": version,
        "nombre_colonnes": len(names),
        "reporter_country_presente": "reporter_country" in names,
        "report_channel_presente": SIMULATED_COLUMN in names,
        "lignes_total": data.num_rows,
        "par_lot": per_batch,
    }


def run(root, report_dir):
    opts = storage_options()
    uri = f"{root.rstrip('/')}/bronze/faers/demo"
    steps = []

    q1 = read_batch(QUARTERS[0], opts)
    write_deltalake(
        uri, q1, mode="error", partition_by=["_batch_id"],
        storage_options=opts,
    )
    steps.append({"etape": "ecriture lot 2026Q1", "resultat": "table creee"})

    q2 = read_batch(QUARTERS[1], opts)
    write_deltalake(
        uri, q2, mode="append", partition_by=["_batch_id"],
        storage_options=opts,
    )
    steps.append({"etape": "ecriture lot 2026Q2", "resultat": "ajout"})

    q3 = read_batch(QUARTERS[2], opts)
    q3_channel = q3.append_column(
        SIMULATED_COLUMN, simulated_channel(q3)
    )
    try:
        write_deltalake(
            uri, q3_channel, mode="append", partition_by=["_batch_id"],
            storage_options=opts,
        )
        refus = None
    except Exception as exc:  # refus attendu : schema incompatible
        refus = {
            "etape": "ecriture lot 2026Q3 avec report_channel, sans schema_mode",
            "exception": type(exc).__name__,
            "message": str(exc)[:300],
        }
    steps.append(refus or {
        "etape": "ecriture lot 2026Q3 avec report_channel, sans schema_mode",
        "resultat": "accepte (inattendu)",
    })

    write_deltalake(
        uri, q3_channel, mode="append", partition_by=["_batch_id"],
        schema_mode="merge", storage_options=opts,
    )
    steps.append({
        "etape": "ecriture lot 2026Q3 avec schema_mode=merge",
        "resultat": "colonne report_channel ajoutee",
    })

    table = DeltaTable(uri, storage_options=opts)
    last = table.version()
    history = [
        {"version": h.get("version"), "operation": h.get("operation")}
        for h in table.history()
    ]
    versions = [describe_version(uri, opts, v) for v in range(last + 1)]

    result = {
        "table": uri,
        "lots": QUARTERS,
        "colonne_simulee": SIMULATED_COLUMN,
        "valeurs_colonne_simulee": "deterministes : CHANNELS[md5(primaryid) mod 3]",
        "etapes": steps,
        "historique": list(reversed(history)),
        "versions": versions,
    }

    report_path = Path(report_dir) / "delta_features_demo.json"
    report = {}
    if report_path.exists():
        report = json.loads(report_path.read_text(encoding="utf-8"))
    report["bronze_schema_evolution"] = result
    report_path.write_text(
        json.dumps(report, ensure_ascii=False, indent=2, default=str),
        encoding="utf-8",
    )
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--root", default="s3://lakehouse/sandbox/schema_evolution")
    parser.add_argument("--report-dir", default=DEFAULT_REPORT_DIR)
    args = parser.parse_args()
    result = run(args.root, args.report_dir)
    for v in result["versions"]:
        print(v["version"], v["nombre_colonnes"], v["report_channel_presente"], v["lignes_total"])
    print("[OK] section bronze_schema_evolution ecrite")


if __name__ == "__main__":
    main()
