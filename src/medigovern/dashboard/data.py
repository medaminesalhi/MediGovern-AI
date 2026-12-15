
"""Lecture des tables Gold et Governance depuis SeaweedFS."""

import os

import duckdb
import streamlit as st
from deltalake import DeltaTable

from medigovern.ingestion.bronze import delta_storage_options


BUCKET = os.getenv("S3_BUCKET", "lakehouse")


def uri(layer, name):
    if layer == "gold":
        return f"s3://{BUCKET}/gold/faers/{name}"

    if layer == "governance":
        return f"s3://{BUCKET}/governance/{name}"

    raise ValueError(f"Couche non autorisee : {layer}")


@st.cache_resource(ttl=300, show_spinner=False)
def dataset(layer, name):
    """Ouvrir une table Delta, avec cache de 5 minutes."""

    table = DeltaTable(
        uri(layer, name),
        storage_options=delta_storage_options(),
    )

    return table.to_pyarrow_dataset()


@st.cache_data(ttl=300, show_spinner=False)
def count_rows(layer, name):
    """Compter les lignes d'une table Delta."""

    return dataset(layer, name).count_rows()


@st.cache_data(ttl=300, show_spinner=False)
def query(layer, name, sql, params=()):
    """Executer une requete SQL sur une table Delta.

    La table est accessible dans SQL sous le nom 'data'.
    Les parametres sont transmis a DuckDB separement.
    """

    con = duckdb.connect(database=":memory:")

    try:
        # Meme precaution que Gold : pas de pushdown vers pyarrow.
        con.execute("SET disabled_optimizers='filter_pushdown'")
        con.register("data", dataset(layer, name))

        return con.execute(
            sql,
            list(params),
        ).df()

    finally:
        con.close()
