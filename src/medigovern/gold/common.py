"""Fonctions communes aux transformations Gold MediGovern AI.

Mise a jour incrementale reelle :

1. AVANT le SQL, pour chaque source, une empreinte MD5 est calculee par
   groupe (ex. _batch_id, ou seau MD5 du medicament). Ce passage ne fait
   aucune jointure ni agregation Gold.
2. Les empreintes sont comparees a celles du dernier run (rapport JSON).
   Les groupes modifies donnent les partitions affectees. Un dossier
   deplace de Q1 vers Q3 modifie les deux groupes.
3. Si aucune partition n'est affectee : SKIP, aucune lecture SQL.
4. Sinon le SQL n'est execute que sur les lignes des partitions affectees,
   puis ces partitions sont reecrites par un overwrite Delta a predicat
   (replaceWhere). Une partition devenue vide est effacement reecrite vide.
5. Une source sans groupe (ex. dim_outcomes, ou reactions pour les
   paires) modifiee rend la reconstruction complete necessaire.

Variables d'environnement :
  MEDIGOVERN_LAKE_ROOT  : racine locale de test (sinon S3 SeaweedFS)
"""

import json
import os
from datetime import datetime, timezone
from pathlib import Path

import duckdb
from deltalake import DeltaTable, write_deltalake


BUCKET = os.getenv("S3_BUCKET", "lakehouse")
LAKE_ROOT = os.getenv("MEDIGOVERN_LAKE_ROOT")
REPORTS = Path(
    os.getenv("MEDIGOVERN_REPORT_DIR", "/app/reports")
)
TMP_DIR = Path(
    os.getenv("MEDIGOVERN_DATA_DIR", "/app/data")
) / "duckdb_tmp"


def table_uri(layer, name):
    """Chemin d'une table : S3 SeaweedFS, ou racine locale de test."""

    if LAKE_ROOT:
        return f"{LAKE_ROOT}/{layer}/faers/{name}"
    return f"s3://{BUCKET}/{layer}/faers/{name}"


def storage_options():
    if LAKE_ROOT and not LAKE_ROOT.startswith("s3://"):
        return None
    from medigovern.ingestion.bronze import delta_storage_options

    return delta_storage_options()


def open_table(layer, name, options):
    """Ouvrir une table Delta existante."""

    return DeltaTable(
        table_uri(layer, name),
        storage_options=options,
    )


def _sql_literal(value):
    return "'" + str(value).replace("'", "''") + "'"


def _signatures(con, alias, group_expr):
    """Empreintes d'une source, par groupe, avant tout SQL Gold.

    group_expr None : une seule empreinte, cle '*'.
    """

    if group_expr is None:
        rows = con.execute(
            f"""
            SELECT '*' AS grp,
                   md5(string_agg(h, '|' ORDER BY h)) AS fp
            FROM (
                SELECT md5(to_json(t)::VARCHAR) AS h
                FROM {alias} t
            )
            """
        ).fetchall()
    else:
        rows = con.execute(
            f"""
            SELECT
                CAST(grp AS VARCHAR) AS grp,
                md5(string_agg(h, '|' ORDER BY h)) AS fp
            FROM (
                SELECT
                    {group_expr} AS grp,
                    md5(to_json(t)::VARCHAR) AS h
                FROM {alias} t
            )
            GROUP BY 1
            """
        ).fetchall()

    return {grp: fp for grp, fp in rows}


def _changed_keys(previous, current):
    """Groupes ajoutes, supprimes ou modifies d'une source."""

    return {
        g for g in set(previous) | set(current)
        if previous.get(g) != current.get(g)
    }


def build_gold(
    name,
    sql,
    sources,
    partition_by=None,
    source_groups=None,
):
    """Construire ou mettre a jour une table Gold.

    sources :
        {"alias_sql": ("silver", "nom_table")}

    partition_by : colonne de partition de la table Gold (optionnelle).

    source_groups : {"alias_sql": expression_sql ou None}
        Expression sur les colonnes de la source donnant la partition
        de chaque ligne. None : la source n'est pas decoupable, toute
        modification impose une reconstruction complete.
    """

    if isinstance(partition_by, (list, tuple)):
        if len(partition_by) > 1:
            raise ValueError("Une seule colonne de partition")
        partition_by = partition_by[0] if partition_by else None

    source_groups = source_groups or {}
    options = storage_options()

    destination = table_uri("gold", name)
    report_file = REPORTS / f"gold_{name}.json"

    previous = {}
    if report_file.exists():
        previous = json.loads(
            report_file.read_text(encoding="utf-8")
        )
    previous_ok = previous.get("status") == "SUCCESS"
    previous_sigs = previous.get("source_signatures", {})

    exists = DeltaTable.is_deltatable(
        destination,
        storage_options=options,
    )

    TMP_DIR.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect(database=":memory:")

    try:
        con.execute(
            f"SET temp_directory='{TMP_DIR.as_posix()}'"
        )
        # Le pushdown de filtre vers pyarrow echoue sur certaines
        # colonnes chaine apres DELETE (pyarrow 26 / string_view).
        # Le filtre reste applique par DuckDB apres lecture.
        con.execute("SET disabled_optimizers='filter_pushdown'")

        # Sources enregistrees sous _raw_<alias> ; le SQL Gold
        # reference <alias>, qui est une vue (complete ou restreinte).
        input_versions = {}
        for alias, (layer, table_name) in sources.items():
            table = open_table(layer, table_name, options)
            con.register(
                f"_raw_{alias}",
                table.to_pyarrow_dataset(),
            )
            input_versions[alias] = {
                "uri": table_uri(layer, table_name),
                "version": table.version(),
            }

        # 1. Empreintes des sources AVANT tout SQL Gold.
        current_sigs = {
            alias: _signatures(
                con, f"_raw_{alias}", source_groups.get(alias)
            )
            for alias in sources
        }

        # 2. Mode de mise a jour.
        mode = None
        affected = set()

        if not exists:
            mode = "CREATE"
        elif not previous_ok:
            mode = "FULL_NO_PREVIOUS_RUN"
        else:
            current = DeltaTable(destination, storage_options=options)
            existing_parts = list(
                current.metadata().partition_columns
            )
            wanted_parts = [partition_by] if partition_by else []
            if existing_parts != wanted_parts:
                mode = "FULL_PARTITIONING_CHANGED"
            elif not previous_sigs:
                mode = "FULL_NO_SIGNATURES"
            else:
                for alias in sources:
                    prev = previous_sigs.get(alias)
                    cur = current_sigs[alias]
                    group = source_groups.get(alias)

                    if prev is None:
                        mode = "FULL_NEW_SOURCE"
                        break
                    if group is None or not partition_by:
                        if prev != cur:
                            mode = "FULL_SOURCE_NOT_PARTITIONED"
                            break
                    else:
                        affected |= _changed_keys(prev, cur)

                if mode is None:
                    if not affected:
                        print(
                            f"[SKIP] {name} : aucune partition "
                            "modifiee"
                        )
                        return
                    mode = "PARTITION_REPLACE"

        # 3. SQL Gold. Une mise a jour partielle ne lit que les
        #    lignes des partitions affectees.
        partial = mode == "PARTITION_REPLACE"
        for alias in sources:
            group = source_groups.get(alias)
            if partial and group is not None:
                in_list = ", ".join(
                    _sql_literal(k) for k in sorted(affected)
                )
                con.execute(
                    f"CREATE OR REPLACE VIEW {alias} AS "
                    f"SELECT * FROM _raw_{alias} "
                    f"WHERE CAST(({group}) AS VARCHAR) "
                    f"IN ({in_list})"
                )
            else:
                con.execute(
                    f"CREATE OR REPLACE VIEW {alias} AS "
                    f"SELECT * FROM _raw_{alias}"
                )

        con.execute(f"CREATE OR REPLACE TABLE out AS {sql}")

        # 4. Ecriture.
        reader = con.cursor().sql(
            "SELECT * FROM out"
        ).to_arrow_reader(batch_size=50000)

        if partial:
            in_list = ", ".join(
                _sql_literal(k) for k in sorted(affected)
            )
            # Le predicat couvre toutes les partitions affectees :
            # une partition devenue vide est effacement remplacee
            # par zero ligne.
            write_deltalake(
                destination,
                reader,
                mode="overwrite",
                predicate=f'"{partition_by}" IN ({in_list})',
                storage_options=options,
                target_file_size=32 * 1024 * 1024,
            )
            rewritten = sorted(affected)
        else:
            write_deltalake(
                destination,
                reader,
                mode="overwrite" if exists else "error",
                schema_mode="overwrite" if exists else None,
                partition_by=(
                    [partition_by] if partition_by else None
                ),
                storage_options=options,
                target_file_size=32 * 1024 * 1024,
            )
            rewritten = "ALL"

    finally:
        con.close()

    result = DeltaTable(destination, storage_options=options)
    rows = result.to_pyarrow_dataset().count_rows()

    REPORTS.mkdir(parents=True, exist_ok=True)

    report = {
        "status": "SUCCESS",
        "gold_table": name,
        "gold_uri": destination,
        "gold_version": result.version(),
        "rows": rows,
        "partition_column": partition_by,
        "write_mode": mode,
        "rewritten_partitions": rewritten,
        "source_signatures": current_sigs,
        "input_versions": input_versions,
        "completed_at_utc": datetime.now(
            timezone.utc
        ).isoformat(),
    }

    temporary = REPORTS / f"gold_{name}.json.tmp"
    temporary.write_text(
        json.dumps(report, indent=2),
        encoding="utf-8",
    )
    temporary.replace(report_file)

    count = (
        len(rewritten) if isinstance(rewritten, list) else "ALL"
    )
    print(
        f"[OK] GOLD {name} : {rows:,} lignes | "
        f"Delta v{result.version()} | {mode} | "
        f"partitions reecrites : {count}"
    )


def set_lake_root(root):
    """Changer la racine des tables (zone bac a sable)."""

    global LAKE_ROOT
    LAKE_ROOT = root


def set_report_dir(path):
    """Changer le dossier des rapports Gold."""

    global REPORTS
    REPORTS = Path(path)
