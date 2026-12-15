"""Effacement RGPD sur toute la chaine : Landing, Bronze, Quarantaine,
Silver et Gold, dans une zone bac a sable.

Deroulement :
  1. Instantane : version Delta courante de chaque table.
  2. DELETE des dossiers concernes dans Bronze, Quarantaine, Silver.
  3. Landing : reecriture des fichiers TXT sans les lignes concernees
     (fichiers non versionnes : pas d'ancienne version conservee).
  4. Reconstruction incrementale de Gold (partitions affectees seulement).
  5. Preuve 1 : les anciennes versions Delta sont lisibles et contiennent
     encore les dossiers, apres DELETE et avant VACUUM.
  6. VACUUM (retention 0 h) sur chaque table Delta.
  7. Preuve 2 : les anciennes versions ne sont plus lisibles.
  8. Registre d'effacement (Delta, append), avec identifiants hashes.

Ce module ne touche jamais la production : il travaille sous la racine
fournie, qui doit etre un prefixe sandbox.
"""

from __future__ import annotations

import hashlib
import json
import random
from datetime import datetime, timezone
from pathlib import Path

import pyarrow as pa
from deltalake import DeltaTable, write_deltalake

from medigovern.gold import common as gc
from medigovern.gold.build_all import run_all as build_gold_all


SEED = 7
SUBJECT_CASEIDS = [2, 4, 6, 8, 25]
BATCHES = {
    "2026Q1": range(1, 21),
    "2026Q2": range(21, 31),
    "2026Q3": range(31, 41),
}
DRUGS = ["ASPIRIN", "IBUPROFEN", "WARFARIN", "METFORMIN"]
REACTIONS = ["NAUSEA", "RASH", "HEADACHE"]
OUTCOMES = ["HO", "DE", "OT", "DS"]

# Tables Delta de la chaine : (couche, nom).
DELTA_TABLES = [
    ("bronze", "demo"),
    ("quarantine", "demo"),
    ("silver", "cases_current"),
    ("silver", "drug"),
    ("silver", "reac"),
    ("silver", "outc"),
    ("silver", "dim_outcomes"),
    ("gold", "fact_cases"),
    ("gold", "fact_drugs"),
    ("gold", "fact_reactions"),
    ("gold", "fact_outcomes"),
    ("gold", "agg_reporting_trends"),
    ("gold", "agg_demographics"),
    ("gold", "agg_drug_reports"),
    ("gold", "agg_reaction_reports"),
    ("gold", "agg_drug_reaction_pairs"),
    ("gold", "agg_outcome_reports"),
]

# Tables qui contiennent des dossiers identifiables (sans dim_outcomes).
SUBJECT_TABLES = {
    ("bronze", "demo"),
    ("quarantine", "demo"),
    ("silver", "cases_current"),
    ("silver", "drug"),
    ("silver", "reac"),
    ("silver", "outc"),
    ("gold", "fact_cases"),
    ("gold", "fact_drugs"),
    ("gold", "fact_reactions"),
    ("gold", "fact_outcomes"),
}


def _md5(text):
    return hashlib.md5(str(text).encode("utf-8")).hexdigest()


def _sk(caseid):
    return _md5(caseid)


def _uri(layer, name):
    return gc.table_uri(layer, name)


def _options():
    return gc.storage_options()


# ==================================================
# 1. DONNEES SYNTHETIQUES DE LA CHAINE
# ==================================================

def generate():
    """Jeu synthetique coherent : memes colonnes que la production."""

    rng = random.Random(SEED)
    cases = []
    drugs = []
    reacs = []
    outcs = []
    bronze = []
    landing = {}

    for batch, ids in BATCHES.items():
        lines = []
        for caseid in ids:
            primaryid = caseid * 10 + 1
            cases.append({
                "caseid": caseid,
                "primaryid": primaryid,
                "caseversion_num": rng.randint(1, 3),
                "fda_date": datetime(2026, 2, 1).date(),
                "event_date": None,
                "age_years": float(rng.randint(1, 95)),
                "weight_kg": float(rng.randint(40, 110)),
                "sex_normalized": rng.choice(["M", "F", "UNK"]),
                "quality_status": "OK",
                "_batch_id": batch,
                "_source_file": f"DEMO{batch[2:4]}{batch[-2:]}.txt",
                "_source_sha256": _md5(f"src-{batch}"),
                "_rules_sha256": _md5("rules-v1"),
                "case_sk": _sk(caseid),
            })
            drugs.append({
                "primaryid": primaryid,
                "_batch_id": batch,
                "drug_seq_num": 1,
                "drugname_normalized": DRUGS[caseid % len(DRUGS)],
                "role_normalized": "PS",
                "quality_status": "OK",
                "_source_file": f"DRUG{batch[2:4]}{batch[-2:]}.txt",
                "_source_sha256": _md5(f"drug-{batch}"),
            })
            if caseid % 3 == 0:
                drugs.append({
                    "primaryid": primaryid,
                    "_batch_id": batch,
                    "drug_seq_num": 2,
                    "drugname_normalized": DRUGS[(caseid + 1) % 4],
                    "role_normalized": "SS",
                    "quality_status": "OK",
                    "_source_file": f"DRUG{batch[2:4]}{batch[-2:]}.txt",
                    "_source_sha256": _md5(f"drug-{batch}"),
                })
            reacs.append({
                "primaryid": primaryid,
                "_batch_id": batch,
                "reaction_normalized": REACTIONS[caseid % 3],
                "quality_status": "OK",
                "_source_file": f"REAC{batch[2:4]}{batch[-2:]}.txt",
                "_source_sha256": _md5(f"reac-{batch}"),
            })
            if caseid % 2 == 0:
                outcs.append({
                    "primaryid": primaryid,
                    "_batch_id": batch,
                    "outcome_normalized": OUTCOMES[caseid % 4],
                    "quality_status": "OK",
                    "_source_file": f"OUTC{batch[2:4]}{batch[-2:]}.txt",
                    "_source_sha256": _md5(f"outc-{batch}"),
                })
            bronze.append({
                "caseid": caseid,
                "primaryid": primaryid,
                "caseversion_num": 1,
                "_batch_id": batch,
                "_source_file": f"DEMO{batch[2:4]}{batch[-2:]}.txt",
                "_source_sha256": _md5(f"src-{batch}"),
            })
            lines.append(
                f"{primaryid}${caseid}$1${batch}$RAW"
            )
        landing[f"DEMO{batch[2:4]}{batch[-2:]}.txt"] = (
            "\n".join(lines) + "\n"
        )

    quarantine = [
        {
            "caseid": 4,
            "primaryid": 41,
            "_batch_id": "2026Q1",
            "reason": "CRITICAL_RULE_DATE",
        },
        {
            "caseid": 30,
            "primaryid": 301,
            "_batch_id": "2026Q2",
            "reason": "CRITICAL_RULE_AGE",
        },
    ]
    return {
        "cases": cases,
        "drug": drugs,
        "reac": reacs,
        "outc": outcs,
        "bronze": bronze,
        "quarantine": quarantine,
        "landing": landing,
    }


def _table(rows, schema=None):
    return pa.Table.from_pylist(rows, schema=schema)


def _write(layer, name, table, mode="overwrite"):
    write_deltalake(
        _uri(layer, name),
        table,
        mode=mode,
        schema_mode="overwrite" if mode == "overwrite" else None,
        storage_options=_options(),
    )


# ==================================================
# 2. LANDING : FICHIERS TXT
# ==================================================

class LandingStore:
    """Fichiers TXT de Landing : objets S3 ou fichiers locaux."""

    def __init__(self, root):
        self.root = root
        self.is_s3 = root.startswith("s3://")
        if self.is_s3:
            from medigovern.ingestion.landing import s3_client
            self.s3 = s3_client()
            self.bucket = root.split("/")[2]
            self.prefix = root.split("/", 3)[3] + "/landing"
        else:
            self.dir = Path(root) / "landing"
            self.dir.mkdir(parents=True, exist_ok=True)

    def put(self, filename, text):
        if self.is_s3:
            self.s3.put_object(
                Bucket=self.bucket,
                Key=f"{self.prefix}/{filename}",
                Body=text.encode("utf-8"),
            )
        else:
            (self.dir / filename).write_text(text, encoding="utf-8")

    def get(self, filename):
        if self.is_s3:
            obj = self.s3.get_object(
                Bucket=self.bucket,
                Key=f"{self.prefix}/{filename}",
            )
            return obj["Body"].read().decode("utf-8")
        return (self.dir / filename).read_text(encoding="utf-8")

    def list(self):
        if self.is_s3:
            resp = self.s3.list_objects_v2(
                Bucket=self.bucket, Prefix=self.prefix + "/"
            )
            return [
                o["Key"].rsplit("/", 1)[1]
                for o in resp.get("Contents", [])
            ]
        return sorted(p.name for p in self.dir.glob("*.txt"))


def _sha256_text(text):
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def erase_landing(store, subject):
    """Retirer les lignages concernes de chaque TXT Landing."""

    report = []
    for filename in store.list():
        original = store.get(filename)
        kept = []
        removed = 0
        for line in original.splitlines():
            fields = line.split("$")
            if len(fields) > 1 and int(fields[1]) in subject:
                removed += 1
            else:
                kept.append(line)
        new_text = "\n".join(kept) + "\n"
        store.put(filename, new_text)
        report.append({
            "file": filename,
            "lines_removed": removed,
            "sha256_before": _sha256_text(original),
            "sha256_after": _sha256_text(new_text),
            "previous_object_retained": False,
        })
    return report


# ==================================================
# 3. EFFACEMENT DANS LES TABLES DELTA
# ==================================================

def _snapshot_versions():
    versions = {}
    for layer, name in DELTA_TABLES:
        uri = _uri(layer, name)
        if DeltaTable.is_deltatable(uri, storage_options=_options()):
            versions[(layer, name)] = DeltaTable(
                uri, storage_options=_options()
            ).version()
    return versions


def _count_subject(layer, name, subject):
    if (layer, name) not in SUBJECT_TABLES:
        return 0
    table = DeltaTable(_uri(layer, name), storage_options=_options())
    cols = [f.name for f in table.schema().fields]
    if "caseid" in cols:
        data = table.to_pyarrow_table(columns=["caseid"])
        return sum(
            1 for v in data.column("caseid").to_pylist()
            if v in subject
        )
    # Tables relationnelles : rattachees au dossier par primaryid.
    data = table.to_pyarrow_table(columns=["primaryid"])
    primaryids = {s * 10 + 1 for s in subject}
    return sum(
        1 for v in data.column("primaryid").to_pylist()
        if v in primaryids
    )


def _delete_subject(subject):
    """DELETE dans Bronze, Quarantaine et Silver. Retourne les metriques."""

    subject_list = ", ".join(str(s) for s in subject)
    primaryids = ", ".join(str(s * 10 + 1) for s in subject)
    results = {}

    for layer, name, predicate in [
        ("bronze", "demo", f"caseid IN ({subject_list})"),
        ("quarantine", "demo", f"caseid IN ({subject_list})"),
        ("silver", "cases_current", f"caseid IN ({subject_list})"),
        ("silver", "drug", f"primaryid IN ({primaryids})"),
        ("silver", "reac", f"primaryid IN ({primaryids})"),
        ("silver", "outc", f"primaryid IN ({primaryids})"),
    ]:
        table = DeltaTable(_uri(layer, name), storage_options=_options())
        before = table.version()
        metrics = table.delete(predicate=predicate)
        after = DeltaTable(
            _uri(layer, name), storage_options=_options()
        ).version()
        results[f"{layer}/{name}"] = {
            "version_before": before,
            "version_after": after,
            "rows_deleted": int(metrics.get("num_deleted_rows", 0)),
        }
    return results


def _vacuum_all():
    results = {}
    for layer, name in DELTA_TABLES:
        uri = _uri(layer, name)
        if not DeltaTable.is_deltatable(uri, storage_options=_options()):
            continue
        table = DeltaTable(uri, storage_options=_options())
        removed = table.vacuum(
            retention_hours=0,
            dry_run=False,
            enforce_retention_duration=False,
        )
        results[f"{layer}/{name}"] = len(removed)
    return results


def _readable(layer, name, version, subject):
    """Lire une ancienne version ; True si lisible, avec le nombre de
    dossiers concernes encore presents."""

    try:
        table = DeltaTable(
            _uri(layer, name),
            storage_options=_options(),
            version=version,
        )
        data = table.to_pyarrow_table()
    except Exception as exc:
        return False, f"{type(exc).__name__}", None

    cols = data.column_names
    if "caseid" in cols:
        present = sum(
            1 for v in data.column("caseid").to_pylist() if v in subject
        )
    elif "primaryid" in cols:
        pids = {s * 10 + 1 for s in subject}
        present = sum(
            1 for v in data.column("primaryid").to_pylist() if v in pids
        )
    else:
        present = None
    return True, None, present


# ==================================================
# 4. REGISTRE D'EFFACEMENT
# ==================================================

REGISTRY_SCHEMA = pa.schema([
    ("request_id", pa.string()),
    ("requested_at_utc", pa.string()),
    ("layer", pa.string()),
    ("table_name", pa.string()),
    ("version_before", pa.int64()),
    ("version_after_delete", pa.int64()),
    ("rows_deleted", pa.int64()),
    ("readable_after_delete_before_vacuum", pa.bool_()),
    ("subject_rows_in_old_version", pa.int64()),
    ("vacuum_files_removed", pa.int64()),
    ("readable_after_vacuum", pa.bool_()),
    ("subject_count", pa.int64()),
    ("subject_hashes", pa.string()),
    ("legal_basis", pa.string()),
])


def _write_registry(rows):
    table = pa.Table.from_pylist(rows, schema=REGISTRY_SCHEMA)
    # Registre a la racine de la sandbox : <racine>/governance/erasure_log
    uri = f"{gc.LAKE_ROOT}/governance/erasure_log"
    write_deltalake(
        uri,
        table,
        mode="append",
        storage_options=_options(),
    )
    return uri


# ==================================================
# 5. ORCHESTRATION
# ==================================================

def run(root, report_dir, subject=None):
    """Executer l'effacement complet dans la racine donnee."""

    subject = list(subject or SUBJECT_CASEIDS)
    root = root.rstrip("/")
    gc.set_lake_root(root)
    gc.set_report_dir(report_dir)

    request_id = "ERASE-" + datetime.now(timezone.utc).strftime(
        "%Y%m%d%H%M%S"
    )
    subject_hashes = json.dumps(sorted(_md5(s) for s in subject))
    requested = datetime.now(timezone.utc).isoformat()

    out = {
        "request_id": request_id,
        "root": root,
        "subject_count": len(subject),
        "steps": {},
    }

    # --- Donnees de la chaine (idempotent : tables recreees).
    data = generate()
    store = LandingStore(root)
    for filename, text in data["landing"].items():
        store.put(filename, text)

    _write("bronze", "demo", _table(data["bronze"]))
    _write("quarantine", "demo", _table(data["quarantine"]))
    _write("silver", "cases_current", _table(data["cases"]))
    _write("silver", "drug", _table(data["drug"]))
    _write("silver", "reac", _table(data["reac"]))
    _write("silver", "outc", _table(data["outc"]))
    _write("silver", "dim_outcomes", pa.Table.from_pylist([
        {"outcome_code": "DE", "outcome_description": "Death"},
        {"outcome_code": "HO", "outcome_description": "Hospitalization"},
        {"outcome_code": "OT", "outcome_description": "Other serious"},
        {"outcome_code": "DS", "outcome_description": "Disability"},
    ]))
    build_gold_all()

    # --- 1. Instantane avant effacement.
    snapshot = _snapshot_versions()
    out["subject_rows_before"] = {
        f"{l}/{n}": _count_subject(l, n, subject)
        for l, n in SUBJECT_TABLES
    }

    # --- 2. DELETE Bronze, Quarantaine, Silver.
    out["steps"]["delete"] = _delete_subject(subject)

    # --- 3. Landing.
    out["steps"]["landing"] = erase_landing(store, subject)

    # --- 4. Gold recalcule (partitions affectees uniquement).
    build_gold_all()

    # --- 5. Lisibilite des anciennes versions avant VACUUM.
    before_vacuum = {}
    for (layer, name), version in snapshot.items():
        ok, err, present = _readable(layer, name, version, subject)
        current = DeltaTable(
            _uri(layer, name), storage_options=_options()
        ).version()
        before_vacuum[f"{layer}/{name}"] = {
            "version": version,
            "current_version": current,
            # Seule une table modifiee possede une ancienne version
            # distincte de la version courante a prouver.
            "changed_by_erasure": current > version,
            "readable": ok,
            "error": err,
            "subject_rows_in_old_version": present,
        }
    out["steps"]["old_versions_before_vacuum"] = before_vacuum

    # Les dossiers doivent etre absents de la version courante.
    out["subject_rows_after_delete"] = {
        f"{l}/{n}": _count_subject(l, n, subject)
        for l, n in SUBJECT_TABLES
    }

    # --- 6. VACUUM.
    removed = _vacuum_all()
    out["steps"]["vacuum_files_removed"] = removed

    # --- 7. Lisibilite des anciennes versions apres VACUUM.
    after_vacuum = {}
    for (layer, name), version in snapshot.items():
        ok, err, _ = _readable(layer, name, version, subject)
        after_vacuum[f"{layer}/{name}"] = {
            "version": version,
            "readable": ok,
            "error": err,
        }
    out["steps"]["old_versions_after_vacuum"] = after_vacuum

    # --- 8. Registre d'effacement.
    rows = []
    delete_info = out["steps"]["delete"]
    for (layer, name), version in snapshot.items():
        key = f"{layer}/{name}"
        d = delete_info.get(key, {})
        rows.append({
            "request_id": request_id,
            "requested_at_utc": requested,
            "layer": layer,
            "table_name": name,
            "version_before": version,
            "version_after_delete": d.get("version_after"),
            "rows_deleted": d.get("rows_deleted", 0),
            "readable_after_delete_before_vacuum": (
                before_vacuum[key]["readable"]
            ),
            "subject_rows_in_old_version": (
                before_vacuum[key]["subject_rows_in_old_version"]
            ),
            "vacuum_files_removed": removed.get(key, 0),
            "readable_after_vacuum": after_vacuum[key]["readable"],
            "subject_count": len(subject),
            "subject_hashes": subject_hashes,
            "legal_basis": "RGPD art. 17 - effacement",
        })
    out["registry_table"] = _write_registry(rows)
    out["registry_rows"] = len(rows)
    out["landing_files"] = store.list()

    return out
