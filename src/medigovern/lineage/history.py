"""Journal permanent du lignage (ajout seul).

Les tables courantes (governance/table_lineage, column_lineage) sont
reecrites a chaque changement, comme avant. Ce module ajoute, a chaque
changement reel, un instantane complet dans un journal qui n'est jamais
ecrase ni supprime :

    governance/lineage_history/<nom>

Une ligne du journal = une relation d'un instantane, stockee en JSON
pour rester valable meme si le schema de lignage evolue.
"""

import json
import os
import uuid
from datetime import datetime, timezone

import pyarrow as pa
from deltalake import write_deltalake


BUCKET = os.getenv("S3_BUCKET", "lakehouse")


JOURNAL_SCHEMA = pa.schema([
    ("lineage_name", pa.string()),
    ("snapshot_id", pa.string()),
    ("snapshot_at_utc", pa.string()),
    ("edge_key", pa.string()),
    ("payload_json", pa.string()),
])


def append_snapshot(name, rows, key_field, options):
    """Ajouter un instantane complet du lignage `name` au journal."""

    if not rows:
        return None

    snapshot_id = uuid.uuid4().hex
    taken_at = datetime.now(timezone.utc).isoformat()

    table = pa.Table.from_pylist(
        [
            {
                "lineage_name": name,
                "snapshot_id": snapshot_id,
                "snapshot_at_utc": taken_at,
                "edge_key": str(row[key_field]),
                "payload_json": json.dumps(
                    row, ensure_ascii=False, default=str
                ),
            }
            for row in rows
        ],
        schema=JOURNAL_SCHEMA,
    )

    write_deltalake(
        f"s3://{BUCKET}/governance/lineage_history/{name}",
        table,
        mode="append",
        storage_options=options,
    )

    return snapshot_id
