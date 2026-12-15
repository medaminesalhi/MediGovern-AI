"""Benchmark Compaction et Z-order sur une copie des donnees FDA reelles.

- La table source (gold/faers/fact_drugs) est lue seule : elle n'est jamais
  modifiee.
- La copie est ecrite dans sandbox/benchmark_real. Elle est fragmentee
  volontairement en petits lots (CHUNK_ROWS lignes par ecriture) pour
  reproduire l'effet des ecritures successives sur un lakehouse.
- Chaque etape verifie le nombre de lignes (aucune perte) et mesure le
  nombre de fichiers et le temps median de deux requetes sur 5 executions.

Sortie : reports/benchmark_real_fact_drugs.json

Usage (dans le conteneur) :
    python -m medigovern.delta_features.benchmark_real
"""

import json
import os
import statistics
import time
from pathlib import Path

import duckdb
import pyarrow as pa
from deltalake import DeltaTable, write_deltalake

from medigovern.gold.common import storage_options

SRC = "s3://lakehouse/gold/faers/fact_drugs"
DST = "s3://lakehouse/sandbox/benchmark_real/fact_drugs"
CHUNK_ROWS = 50_000
TARGET_FILE_BYTES = 64 * 1024 * 1024
RUNS = 5
REPORT_DIR = Path(os.getenv("MEDIGOVERN_REPORT_DIR", "/app/reports"))

QUERIES = {
    "point": "SELECT COUNT(*) AS n FROM t WHERE drug_name = 'DUPIXENT'",
    "agregat": (
        "SELECT drug_role, COUNT(DISTINCT caseid) AS dossiers "
        "FROM t WHERE drug_name = 'DUPIXENT' GROUP BY drug_role"
    ),
}


def jsonable(value):
    if isinstance(value, dict):
        return {k: jsonable(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [jsonable(v) for v in value]
    if isinstance(value, (int, float, str, bool)) or value is None:
        return value
    return str(value)


def copy_fragmented(opts):
    source = DeltaTable(SRC, storage_options=opts)
    dataset = source.to_pyarrow_dataset()
    first = True
    for batch in dataset.to_batches(batch_size=CHUNK_ROWS):
        table = pa.Table.from_batches([batch])
        write_deltalake(
            DST,
            table,
            mode="error" if first else "append",
            partition_by=["_batch_id"],
            storage_options=opts,
        )
        first = False


def measure(opts, label):
    dt = DeltaTable(DST, storage_options=opts)
    dataset = dt.to_pyarrow_dataset()
    con = duckdb.connect()
    con.register("t", dataset)
    result = {
        "etape": label,
        "fichiers": len(dt.file_uris()),
        "version": dt.version(),
        "lignes": con.execute("SELECT COUNT(*) FROM t").fetchone()[0],
        "requetes": {},
    }
    for name, sql in QUERIES.items():
        con.execute(sql).fetchall()  # echauffement
        times = []
        for _ in range(RUNS):
            start = time.perf_counter()
            rows = con.execute(sql).fetchall()
            times.append((time.perf_counter() - start) * 1000)
        result["requetes"][name] = {
            "sql": sql,
            "mediane_ms": round(statistics.median(times), 2),
            "resultat_exemple": jsonable(rows[:3]),
        }
    con.close()
    return result


def main():
    opts = storage_options()
    report = {
        "source": SRC,
        "copie": DST,
        "source_modifiee": False,
        "chunk_rows": CHUNK_ROWS,
        "target_file_bytes": TARGET_FILE_BYTES,
        "executions_par_mesure": RUNS,
        "etapes": [],
    }
    source_rows = DeltaTable(SRC, storage_options=opts).to_pyarrow_dataset().count_rows()
    report["lignes_source"] = source_rows

    copy_fragmented(opts)
    report["etapes"].append(measure(opts, "copie fragmentee"))

    dt = DeltaTable(DST, storage_options=opts)
    compact_metrics = dt.optimize.compact(target_size=TARGET_FILE_BYTES)
    report["compaction_metriques"] = jsonable(compact_metrics)
    report["etapes"].append(measure(opts, "apres compaction"))

    dt = DeltaTable(DST, storage_options=opts)
    zorder_metrics = dt.optimize.z_order(["drug_name"], target_size=TARGET_FILE_BYTES)
    report["zorder_metriques"] = jsonable(zorder_metrics)
    report["etapes"].append(measure(opts, "apres Z-order sur drug_name"))

    for etape in report["etapes"]:
        if etape["lignes"] != source_rows:
            raise SystemExit(f"Perte de lignes a l'etape {etape['etape']}")
    report["verification_lignes"] = "identique a la source a chaque etape"

    (REPORT_DIR / "benchmark_real_fact_drugs.json").write_text(
        json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8"
    )
    for etape in report["etapes"]:
        print(etape["etape"], etape["fichiers"], etape["lignes"],
              {k: v["mediane_ms"] for k, v in etape["requetes"].items()})
    print("[OK] benchmark_real_fact_drugs.json écrit")


if __name__ == "__main__":
    main()
