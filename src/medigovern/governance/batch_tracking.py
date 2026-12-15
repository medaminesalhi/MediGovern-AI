"""Table de suivi des lots traites : governance/processed_batches.

Chaque traitement (Bronze ou Silver) enregistre le lot qu'il a traite, avec
les empreintes de la source et des regles. Avant de traiter un lot, le
pipeline consulte cette table : un lot deja vu avec les memes empreintes est
ignore. Une source ou des regles modifiees donnent de nouvelles empreintes,
donc le lot est retraite.

Le pipeline est ainsi rejouable sans doublon.
"""

import os
from datetime import datetime, timezone

import pyarrow as pa
import pyarrow.dataset as ds
from deltalake import DeltaTable, write_deltalake

from medigovern.gold.common import storage_options

URI = f"s3://{os.getenv('S3_BUCKET', 'lakehouse')}/governance/processed_batches"

SCHEMA = pa.schema([
    ("step", pa.string()),
    ("batch_id", pa.string()),
    ("source_sha256", pa.string()),
    ("rules_sha256", pa.string()),
    ("rows", pa.int64()),
    ("status", pa.string()),
    ("processed_at_utc", pa.string()),
])


def _table():
    if not DeltaTable.is_deltatable(URI, storage_options=storage_options()):
        return None
    return DeltaTable(URI, storage_options=storage_options())


def is_processed(step, batch_id, source_sha256, rules_sha256=None):
    """Vrai si le lot est deja enregistre avec les memes empreintes."""
    table = _table()
    if table is None:
        return False
    rows = table.to_pyarrow_dataset().to_table(
        filter=(ds.field("step") == step)
        & (ds.field("batch_id") == batch_id)
        & (ds.field("source_sha256") == source_sha256)
    ).to_pylist()
    return any(
        row["rules_sha256"] == rules_sha256 for row in rows
    )


def mark_processed(step, batch_id, source_sha256, rules_sha256=None, rows=0, status="SUCCESS"):
    """Enregistrer un lot traite (ou ignore car deja traite)."""
    record = pa.Table.from_pylist([{
        "step": step,
        "batch_id": batch_id,
        "source_sha256": source_sha256,
        "rules_sha256": rules_sha256,
        "rows": int(rows or 0),
        "status": status,
        "processed_at_utc": datetime.now(timezone.utc).isoformat(),
    }], schema=SCHEMA)
    write_deltalake(
        URI,
        record,
        mode="append",
        storage_options=storage_options(),
    )
