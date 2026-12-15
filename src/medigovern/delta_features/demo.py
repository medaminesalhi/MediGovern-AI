"""Demonstrations Delta Lake pour MediGovern AI.

Ce module travaille sur une zone bac a sable (sandbox) et ne modifie
jamais les tables Bronze, Silver ou Gold de production.

Couverture :
  1. Schema evolution (avant / apres ajout d'une colonne)
  2. MERGE : lot de corrections Bronze puis fusion Silver
  3. Time travel : lecture d'une ancienne version et comparaison d'un KPI
  4. RGPD DELETE : suppression des dossiers concernes
  5. RGPD VACUUM : suppression physique et registre d'effacement
  6. Contrainte CHECK geree par Delta Lake
  7. Atomicite : insertion invalide annulee, version inchangee
  8. Historique des transactions (DeltaTable.history())
  9. Compaction (optimize.compact)
 10. Z-order (optimize.z_order)
 11. Benchmark avant / apres optimisation

Usage :
    python -m medigovern.cli delta-demo --root s3://lakehouse/sandbox
    python -m medigovern.cli delta-demo --root C:/tmp/sandbox   (local)
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import random
import statistics
import time
from datetime import datetime, timezone
from pathlib import Path

import duckdb
import pyarrow as pa
from deltalake import DeltaTable, write_deltalake

from medigovern.delta_features import rgpd


DEFAULT_ROOT = "s3://lakehouse/sandbox/delta_features"
DEFAULT_REPORT_DIR = Path(
    os.getenv("MEDIGOVERN_REPORT_DIR", "reports")
)
SEED = 42
TARGET_FILE_BYTES = 256 * 1024


# ==================================================
# 0. OUTILS COMMUNS
# ==================================================

class Sandbox:
    """Chemins et options de stockage de la zone bac a sable."""

    def __init__(self, root: str):
        self.root = root.rstrip("/")
        self.is_s3 = self.root.startswith("s3://")
        if self.is_s3:
            from medigovern.ingestion.bronze import (
                delta_storage_options,
            )
            self.options = delta_storage_options()
        else:
            self.options = None

    def uri(self, *parts: str) -> str:
        if self.is_s3:
            return "/".join([self.root, *parts])
        return str(Path(self.root, *parts))


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


def md5(text: str) -> str:
    return hashlib.md5(text.encode("utf-8")).hexdigest()


def synthetic_cases(
    caseids,
    batch_id,
    with_country=False,
    ages=None,
):
    """Dossiers synthetiques de meme forme que Silver cases_current."""

    rng = random.Random(SEED + int(batch_id[-1]))
    n = len(caseids)
    data = {
        "caseid": pa.array(caseids, pa.int64()),
        "primaryid": pa.array(
            [c * 10 for c in caseids], pa.int64()
        ),
        "caseversion_num": pa.array(
            [rng.randint(1, 3) for _ in range(n)], pa.int32()
        ),
        "age_years": pa.array(
            ages
            if ages is not None
            else [
                None if rng.random() < 0.05
                else float(rng.randint(0, 110))
                for _ in range(n)
            ],
            pa.float64(),
        ),
        "sex_normalized": pa.array(
            [rng.choice(["M", "F", "UNK"]) for _ in range(n)],
            pa.string(),
        ),
        "quality_status": pa.array(
            [rng.choice(["OK", "OK", "OK", "WARNING"])
             for _ in range(n)],
            pa.string(),
        ),
        "_batch_id": pa.array([batch_id] * n, pa.string()),
    }
    if with_country:
        data["reporter_country"] = pa.array(
            [rng.choice(["FR", "US", "DE", None]) for _ in range(n)],
            pa.string(),
        )
    return pa.table(data)


def schema_names(uri, options, version=None):
    table = DeltaTable(uri, storage_options=options, version=version)
    return [f.name for f in table.schema().fields]


def count_rows(uri, options, version=None):
    table = DeltaTable(uri, storage_options=options, version=version)
    return table.to_pyarrow_table().num_rows


# ==================================================
# 1. SCHEMA EVOLUTION
# ==================================================

def demo_schema_evolution(sb: Sandbox):
    uri = sb.uri("silver", "cases")

    base = synthetic_cases(list(range(1, 101)), "2026Q1")
    write_deltalake(
        uri, base, mode="overwrite",
        storage_options=sb.options,
    )
    before = schema_names(uri, sb.options)

    new_rows = synthetic_cases(
        list(range(101, 151)), "2026Q3", with_country=True
    )
    write_deltalake(
        uri, new_rows, mode="append",
        schema_mode="merge",
        storage_options=sb.options,
    )
    after = schema_names(uri, sb.options)

    table = DeltaTable(uri, storage_options=sb.options)
    data = table.to_pyarrow_table(columns=["reporter_country"])
    null_country = data.column("reporter_country").null_count

    return {
        "table": uri,
        "columns_before": before,
        "columns_after": after,
        "added_columns": sorted(set(after) - set(before)),
        "rows_before_evolution": 100,
        "rows_total": count_rows(uri, sb.options),
        "rows_with_null_reporter_country": null_country,
        "delta_version": table.version(),
    }


# ==================================================
# 2. MERGE : BRONZE CORRECTIONS -> SILVER
# ==================================================

def demo_merge(sb: Sandbox):
    silver_uri = sb.uri("silver", "cases")
    bronze_uri = sb.uri("bronze", "corrections")

    # Lot de corrections : 10 dossiers modifies + 5 nouveaux.
    existing = synthetic_cases(list(range(1, 11)), "2026Q2",
                               with_country=True)
    existing = existing.set_column(
        existing.schema.get_field_index("quality_status"),
        "quality_status",
        pa.array(["CORRECTED"] * 10, pa.string()),
    )
    existing = existing.set_column(
        existing.schema.get_field_index("caseversion_num"),
        "caseversion_num",
        pa.array([9] * 10, pa.int32()),
    )
    new = synthetic_cases(list(range(201, 206)), "2026Q2",
                          with_country=True)
    corrections = pa.concat_tables([existing, new])

    write_deltalake(
        bronze_uri, corrections, mode="overwrite",
        storage_options=sb.options,
    )

    # Lecture depuis Bronze, puis fusion dans Silver.
    source = DeltaTable(bronze_uri, storage_options=sb.options)
    target = DeltaTable(silver_uri, storage_options=sb.options)
    version_before = target.version()
    rows_before = target.to_pyarrow_table().num_rows

    metrics = (
        target.merge(
            source=source.to_pyarrow_table(),
            predicate="target.caseid = source.caseid",
            source_alias="source",
            target_alias="target",
        )
        .when_matched_update_all()
        .when_not_matched_insert_all()
        .execute()
    )

    target = DeltaTable(silver_uri, storage_options=sb.options)
    return {
        "source_rows": corrections.num_rows,
        "version_before": version_before,
        "version_after": target.version(),
        "rows_before": rows_before,
        "rows_after": target.to_pyarrow_table().num_rows,
        "merge_metrics": {
            k: v for k, v in metrics.items()
            if k.startswith("num_")
        },
    }


# ==================================================
# 3. TIME TRAVEL
# ==================================================

def warning_kpi(uri, options, version=None):
    table = DeltaTable(uri, storage_options=options, version=version)
    data = table.to_pyarrow_table(
        columns=["quality_status"]
    )
    total = data.num_rows
    warnings = sum(
        1 for v in data.column("quality_status").to_pylist()
        if v == "WARNING"
    )
    return {
        "version": table.version(),
        "cases": total,
        "warning_cases": warnings,
        "warning_rate_pct": round(100 * warnings / total, 2)
        if total else 0.0,
    }


def demo_time_travel(sb: Sandbox, version_before_merge: int):
    uri = sb.uri("silver", "cases")
    old = warning_kpi(uri, sb.options, version=version_before_merge)
    current = warning_kpi(uri, sb.options)
    return {
        "kpi": "taux de dossiers en WARNING",
        "previous_version": old,
        "current_version": current,
        "delta_warning_rate_pct": round(
            current["warning_rate_pct"]
            - old["warning_rate_pct"], 2
        ),
    }


# ==================================================
# 6. CONTRAINTE CHECK
# ==================================================

AGE_CONSTRAINT_NAME = "valid_age_range"
AGE_CONSTRAINT_SQL = (
    "age_years IS NULL OR (age_years >= 0 AND age_years <= 120)"
)


def demo_check_constraint(sb: Sandbox):
    uri = sb.uri("silver", "cases")
    table = DeltaTable(uri, storage_options=sb.options)
    table.alter.add_constraint(
        {AGE_CONSTRAINT_NAME: AGE_CONSTRAINT_SQL}
    )
    table = DeltaTable(uri, storage_options=sb.options)
    return {
        "constraint": AGE_CONSTRAINT_NAME,
        "expression": AGE_CONSTRAINT_SQL,
        "delta_version": table.version(),
        "table_config": {
            k: v for k, v in table.metadata().configuration.items()
            if k.startswith("delta.constraints")
        },
    }


# ==================================================
# 7. ATOMICITE
# ==================================================

def demo_atomicity(sb: Sandbox):
    uri = sb.uri("silver", "cases")
    table = DeltaTable(uri, storage_options=sb.options)
    version_before = table.version()
    rows_before = table.to_pyarrow_table().num_rows

    invalid = synthetic_cases(
        [9001, 9002, 9003], "2026Q3",
        with_country=True,
        ages=[30.0, 150.0, 40.0],  # 150 viole la contrainte
    )

    error = None
    try:
        write_deltalake(
            uri, invalid, mode="append",
            storage_options=sb.options,
        )
    except Exception as exc:  # erreur attendue
        error = f"{type(exc).__name__}: {str(exc)[:200]}"

    table = DeltaTable(uri, storage_options=sb.options)
    version_after = table.version()
    rows_after = table.to_pyarrow_table().num_rows

    return {
        "attempted_rows": invalid.num_rows,
        "rejected": error is not None,
        "error": error,
        "version_before": version_before,
        "version_after": version_after,
        "rows_before": rows_before,
        "rows_after": rows_after,
        "rolled_back": (
            error is not None
            and version_before == version_after
            and rows_before == rows_after
        ),
    }


# ==================================================
# 8. HISTORIQUE DES TRANSACTIONS
# ==================================================

def demo_history(sb: Sandbox):
    uri = sb.uri("silver", "cases")
    table = DeltaTable(uri, storage_options=sb.options)
    entries = []
    for item in table.history():
        entries.append({
            "version": item.get("version"),
            "timestamp": item.get("timestamp"),
            "operation": item.get("operation"),
            "metrics": {
                k: v for k, v in
                (item.get("operationMetrics") or {}).items()
                if k in (
                    "num_added_files", "num_removed_files",
                    "num_output_rows", "num_deleted_rows",
                    "num_target_rows_inserted",
                    "num_target_rows_updated",
                )
            },
        })
    return {"table": uri, "entries": entries}


# ==================================================
# 4 et 5. RGPD : DELETE, VACUUM, REGISTRE
# ==================================================

# ==================================================
# 9 a 11. OPTIMISATION ET BENCHMARK
# ==================================================

def _query_timings(uri, options, probe, runs=5):
    """Mesure la duree de deux requetes DuckDB sur la table Delta."""

    point, agg = [], []
    for _ in range(runs):
        dataset = DeltaTable(
            uri, storage_options=options
        ).to_pyarrow_dataset()

        con = duckdb.connect()
        con.register("cases", dataset)

        t0 = time.perf_counter()
        con.execute(
            "SELECT COUNT(*) FROM cases WHERE caseid = ?",
            [probe],
        ).fetchall()
        point.append(time.perf_counter() - t0)

        t0 = time.perf_counter()
        con.execute(
            "SELECT sex_normalized, COUNT(*), AVG(age_years) "
            "FROM cases GROUP BY 1"
        ).fetchall()
        agg.append(time.perf_counter() - t0)
        con.close()

    return {
        "point_lookup_ms_median": round(
            1000 * statistics.median(point), 2),
        "aggregate_ms_median": round(
            1000 * statistics.median(agg), 2),
    }


def demo_optimization(sb: Sandbox, batches=120, rows_per_batch=500):
    uri = sb.uri("compaction", "cases_stream")

    # Dossiers repartis au hasard entre les lots : le min/max de
    # caseid se chevauche d'un fichier a l'autre, donc le saut de
    # fichiers ne sert a rien avant le Z-order.
    rng = random.Random(SEED)
    all_ids = list(range(1, batches * rows_per_batch + 1))
    rng.shuffle(all_ids)

    # Nouvelle table pour que la demonstration soit reproductible.
    for i in range(batches):
        chunk = all_ids[i * rows_per_batch:(i + 1) * rows_per_batch]
        write_deltalake(
            uri,
            synthetic_cases(chunk, "2026Q1"),
            mode="overwrite" if i == 0 else "append",
            storage_options=sb.options,
        )

    probe = all_ids[0]
    table = DeltaTable(uri, storage_options=sb.options)
    files_before = len(table.file_uris())
    rows = table.to_pyarrow_table().num_rows
    bench_before = _query_timings(uri, sb.options, probe)

    # Taille cible : la compaction produit plusieurs fichiers, sinon
    # le Z-order n'a plus de fichiers a reordonner.
    compact_metrics = DeltaTable(
        uri, storage_options=sb.options
    ).optimize.compact(target_size=TARGET_FILE_BYTES)

    table = DeltaTable(uri, storage_options=sb.options)
    files_after_compact = len(table.file_uris())
    bench_after_compact = _query_timings(uri, sb.options, probe)

    zorder_metrics = DeltaTable(
        uri, storage_options=sb.options
    ).optimize.z_order(["caseid"], target_size=TARGET_FILE_BYTES)

    table = DeltaTable(uri, storage_options=sb.options)
    files_after_zorder = len(table.file_uris())
    bench_after_zorder = _query_timings(uri, sb.options, probe)

    return {
        "table": uri,
        "rows": rows,
        "files": {
            "before": files_before,
            "after_compact": files_after_compact,
            "after_z_order": files_after_zorder,
        },
        "benchmark": {
            "before": bench_before,
            "after_compact": bench_after_compact,
            "after_z_order": bench_after_zorder,
        },
        "compact_metrics": {
            k: v for k, v in (compact_metrics or {}).items()
            if k.startswith("num_") or k.startswith("total")
        },
        "z_order_metrics": {
            k: v for k, v in (zorder_metrics or {}).items()
            if k.startswith("num_") or k.startswith("total")
        },
    }


# ==================================================
# ORCHESTRATION
# ==================================================

def run(root: str, report_dir: Path) -> dict:
    sb = Sandbox(root)
    report = {
        "started_at_utc": utc_now(),
        "root": root,
        "demonstrations": {},
    }

    d = report["demonstrations"]

    print("[1/11] Schema evolution", flush=True)
    d["schema_evolution"] = demo_schema_evolution(sb)

    version_before_merge = DeltaTable(
        sb.uri("silver", "cases"), storage_options=sb.options
    ).version()

    print("[2/11] MERGE Bronze -> Silver", flush=True)
    d["merge"] = demo_merge(sb)

    print("[3/11] Time travel", flush=True)
    d["time_travel"] = demo_time_travel(
        sb, version_before_merge
    )

    print("[6/11] Contrainte CHECK", flush=True)
    d["check_constraint"] = demo_check_constraint(sb)

    print("[7/11] Atomicite", flush=True)
    d["atomicity"] = demo_atomicity(sb)
    at = d["atomicity"]
    print(f"  Lignes tentees : {at['attempted_rows']}", flush=True)
    print(f"  Erreur Delta : {at['error'].splitlines()[0]}", flush=True)
    print(f"  rows_before={at['rows_before']} rows_after={at['rows_after']} "
          f"version_before={at['version_before']} "
          f"version_after={at['version_after']} "
          f"rolled_back={at['rolled_back']}", flush=True)

    print("[8/11] Historique des transactions", flush=True)
    d["transaction_history"] = demo_history(sb)
    print("  version  operation          detail", flush=True)
    for e in sorted(d["transaction_history"]["entries"],
                    key=lambda x: x["version"]):
        m = e["metrics"]
        if "num_target_rows_inserted" in m:
            detail = (f"insertions={m['num_target_rows_inserted']} "
                      f"mises_a_jour={m['num_target_rows_updated']}")
        elif "num_added_files" in m:
            detail = f"fichiers_ajoutes={m['num_added_files']}"
        else:
            detail = "-"
        print(f"  {e['version']:<8} {e['operation']:<18} {detail}",
              flush=True)

    print("[4-5/11] RGPD : Landing, Bronze, Quarantaine, Silver, Gold",
          flush=True)
    # Sous-racine dediee : la chaine complete est reconstruite a neuf.
    # Rapports Gold de la sandbox dans un dossier separe : ne jamais
    # ecraser les rapports Gold de production.
    d["rgpd_erasure"] = rgpd.run(
        sb.root + "/rgpd",
        str(Path(report_dir) / "sandbox_rgpd_gold"),
    )

    print("[9-11/11] Compaction, Z-order, benchmark", flush=True)
    d["optimization"] = demo_optimization(sb)

    report["finished_at_utc"] = utc_now()

    report_dir.mkdir(parents=True, exist_ok=True)
    out = report_dir / "delta_features_demo.json"
    out.write_text(
        json.dumps(report, indent=2, default=str),
        encoding="utf-8",
    )
    report["report_file"] = str(out)
    return report


def main(argv=None):
    parser = argparse.ArgumentParser(
        description="Demonstrations Delta Lake MediGovern AI"
    )
    parser.add_argument(
        "--root", default=DEFAULT_ROOT,
        help="Racine de la zone bac a sable (s3:// ou chemin local)",
    )
    parser.add_argument(
        "--report-dir", default=str(DEFAULT_REPORT_DIR),
        type=Path,
    )
    args = parser.parse_args(argv)

    report = run(args.root, Path(args.report_dir))
    print(f"[OK] Rapport : {report['report_file']}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
