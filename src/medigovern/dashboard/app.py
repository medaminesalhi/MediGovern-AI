
"""MediGovern AI - Dashboard Gold et Data Governance."""

import streamlit as st

from medigovern.dashboard.data import (
    count_rows,
    query,
)


st.set_page_config(
    page_title="MediGovern AI",
    page_icon="💊",
    layout="wide",
)

st.title("💊 MediGovern AI")
st.caption(
    "FDA FAERS 2026 Q1–Q3 | Gold Analytics & Data Governance"
)

PAGES = [
    "Vue d'ensemble",
    "Médicaments",
    "Réactions",
    "Co-déclarations",
    "Démographie",
    "Conséquences",
    "Gouvernance",
]

OUTCOMES = {
    "DE": "Décès rapporté",
    "LT": "Menace vitale",
    "HO": "Hospitalisation",
    "DS": "Incapacité",
    "CA": "Anomalie congénitale",
    "RI": "Intervention préventive",
    "OT": "Autre conséquence grave",
}


def gold(name, sql, params=()):
    return query("gold", name, sql, params)


def governance(name, sql, params=()):
    return query("governance", name, sql, params)


def bar(df, category, value="report_count"):
    if df.empty:
        st.info("Aucune donnée pour ce filtre.")
    else:
        st.bar_chart(
            df,
            x=category,
            y=value,
            horizontal=True,
        )


with st.sidebar:
    st.header("Navigation")

    page = st.radio(
        "Choisir une section",
        PAGES,
        label_visibility="collapsed",
    )

    st.divider()

    if st.button("🔄 Actualiser les données"):
        st.cache_data.clear()
        st.cache_resource.clear()
        st.rerun()

    st.caption("Source : tables Delta Lake / SeaweedFS")
    st.caption("Interface locale en lecture seule")


# ==================================================
# 1. VUE D'ENSEMBLE
# ==================================================

if page == "Vue d'ensemble":

    st.subheader("Vue d'ensemble du Lakehouse")

    c1, c2, c3, c4 = st.columns(4)

    c1.metric(
        "Dossiers courants",
        f"{count_rows('gold', 'fact_cases'):,}",
    )
    c2.metric(
        "Mentions de médicaments",
        f"{count_rows('gold', 'fact_drugs'):,}",
    )
    c3.metric(
        "Mentions de réactions",
        f"{count_rows('gold', 'fact_reactions'):,}",
    )
    c4.metric(
        "Anomalies référentielles",
        count_rows("governance", "anomalies"),
    )

    st.divider()

    left, right = st.columns(2)

    with left:
        st.subheader("Réception FDA par mois")

        trends = gold(
            "agg_reporting_trends",
            """
            SELECT period, report_count
            FROM data
            WHERE time_basis = 'FDA_RECEIPT_MONTH'
              AND period <> 'UNKNOWN'
            ORDER BY period
            """,
        )

        st.line_chart(
            trends,
            x="period",
            y="report_count",
        )

    with right:
        st.subheader("Version retenue par lot source")

        batches = gold(
            "agg_reporting_trends",
            """
            SELECT period, report_count
            FROM data
            WHERE time_basis = 'LATEST_SOURCE_BATCH'
            ORDER BY period
            """,
        )

        st.bar_chart(
            batches,
            x="period",
            y="report_count",
        )

    left, right = st.columns(2)

    with left:
        st.subheader("Top 10 médicaments — PS")

        drugs = gold(
            "agg_drug_reports",
            """
            SELECT drug_name, report_count
            FROM data
            WHERE drug_role = 'PS'
              AND drug_name <> 'UNKNOWN'
            ORDER BY report_count DESC
            LIMIT 10
            """,
        )
        bar(drugs, "drug_name")

    with right:
        st.subheader("Top 10 réactions")

        reactions = gold(
            "agg_reaction_reports",
            """
            SELECT reaction_name, report_count
            FROM data
            WHERE reaction_name <> 'UNKNOWN'
            ORDER BY report_count DESC
            LIMIT 10
            """,
        )
        bar(reactions, "reaction_name")


# ==================================================
# 2. MEDICAMENTS
# ==================================================

elif page == "Médicaments":

    st.subheader("Analyse des médicaments déclarés")

    role = st.selectbox(
        "Rôle du médicament",
        ["PS", "SS", "C", "I", "UNKNOWN"],
    )

    top_n = st.slider(
        "Nombre de médicaments",
        min_value=10,
        max_value=50,
        value=20,
        step=10,
    )

    drugs = gold(
        "agg_drug_reports",
        """
        SELECT drug_name, report_count, mention_count
        FROM data
        WHERE drug_role = ?
          AND drug_name <> 'UNKNOWN'
        ORDER BY report_count DESC
        LIMIT ?
        """,
        (role, top_n),
    )

    bar(drugs, "drug_name")
    st.dataframe(drugs, use_container_width=True, hide_index=True)

    st.info(
        "report_count = dossiers distincts ; "
        "mention_count = mentions de médicaments."
    )


# ==================================================
# 3. REACTIONS
# ==================================================

elif page == "Réactions":

    st.subheader("Réactions indésirables déclarées")

    top_n = st.slider(
        "Nombre de réactions",
        10, 50, 20, 10,
    )

    reactions = gold(
        "agg_reaction_reports",
        """
        SELECT reaction_name, report_count, mention_count
        FROM data
        WHERE reaction_name <> 'UNKNOWN'
        ORDER BY report_count DESC
        LIMIT ?
        """,
        (top_n,),
    )

    bar(reactions, "reaction_name")
    st.dataframe(
        reactions,
        use_container_width=True,
        hide_index=True,
    )


# ==================================================
# 4. CO-DECLARATIONS
# ==================================================

elif page == "Co-déclarations":

    st.subheader("Associations médicament–réaction")

    role = st.selectbox(
        "Rôle",
        ["PS", "SS", "C", "I"],
    )

    choices = gold(
        "agg_drug_reports",
        """
        SELECT drug_name, SUM(report_count) AS total
        FROM data
        WHERE drug_role = ?
          AND drug_name <> 'UNKNOWN'
        GROUP BY drug_name
        ORDER BY total DESC
        LIMIT 200
        """,
        (role,),
    )

    if choices.empty:
        st.info("Aucun médicament disponible pour ce rôle.")

    else:
        drug_name = st.selectbox(
            "Choisir un médicament",
            choices["drug_name"].tolist(),
        )

        pairs = gold(
            "agg_drug_reaction_pairs",
            """
            SELECT reaction_name, report_count
            FROM data
            WHERE drug_name = ?
              AND drug_role = ?
            ORDER BY report_count DESC
            LIMIT 25
            """,
            (drug_name, role),
        )

        bar(pairs, "reaction_name")
        st.dataframe(
            pairs,
            use_container_width=True,
            hide_index=True,
        )

    st.warning(
        "Ces associations représentent des "
        "co-déclarations dans FAERS. "
        "Elles ne démontrent pas une causalité."
    )


# ==================================================
# 5. DEMOGRAPHIE
# ==================================================

elif page == "Démographie":

    st.subheader("Profil des dossiers courants")

    demo = gold(
        "agg_demographics",
        """
        SELECT age_group, sex_code, report_count
        FROM data
        ORDER BY age_group, sex_code
        """,
    )

    st.bar_chart(
        demo,
        x="age_group",
        y="report_count",
        color="sex_code",
    )

    st.dataframe(
        demo,
        use_container_width=True,
        hide_index=True,
    )


# ==================================================
# 6. CONSEQUENCES
# ==================================================

elif page == "Conséquences":

    st.subheader("Conséquences rapportées")

    outcomes = gold(
        "agg_outcome_reports",
        """
        SELECT outcome_code, report_count, mention_count
        FROM data
        ORDER BY report_count DESC
        """,
    )

    outcomes["description"] = (
        outcomes["outcome_code"]
        .map(OUTCOMES)
        .fillna(outcomes["outcome_code"])
    )

    bar(outcomes, "description")

    st.dataframe(
        outcomes,
        use_container_width=True,
        hide_index=True,
    )

    st.caption(
        "Un même dossier peut mentionner "
        "plusieurs catégories de conséquences."
    )


# ==================================================
# 7. DATA GOVERNANCE
# ==================================================

elif page == "Gouvernance":

    st.subheader("Data Governance")

    qtab, atab, ctab, ltab = st.tabs([
        "Qualité",
        "Anomalies",
        "Catalogue",
        "Lineage",
    ])

    with qtab:
        family = st.selectbox(
            "Famille FAERS",
            ["DEMO", "DRUG", "REAC", "OUTC",
             "INDI", "THER", "RPSR"],
        )

        quality = governance(
            "quality_results",
            """
            SELECT period, rule_id, severity,
                   result, violations, violation_pct
            FROM data
            WHERE family = ?
            ORDER BY violations DESC
            """,
            (family,),
        )

        st.dataframe(
            quality,
            use_container_width=True,
            hide_index=True,
        )

    with atab:
        anomalies = governance(
            "anomalies",
            """
            SELECT family, quarter, primaryid,
                   rule_id, status
            FROM data
            ORDER BY family, quarter
            """,
        )

        st.metric("Anomalies enregistrées", len(anomalies))
        st.dataframe(
            anomalies,
            use_container_width=True,
            hide_index=True,
        )

    with ctab:
        catalog = governance(
            "data_catalog",
            """
            SELECT qualified_name, layer,
                   row_count, delta_version,
                   classification_status
            FROM data
            ORDER BY layer, qualified_name
            """,
        )

        st.dataframe(
            catalog,
            use_container_width=True,
            hide_index=True,
        )

        st.caption(
            "Le catalogue inclut actuellement "
            "les 15 tables Bronze et Silver. "
            "L'intégration Gold reste à faire."
        )

    with ltab:
        lineage = governance(
            "table_lineage",
            """
            SELECT quarter, source_asset,
                   target_asset, transformation
            FROM data
            ORDER BY quarter, source_asset
            """,
        )

        st.metric(
            "Relations de lineage",
            len(lineage),
        )

        st.dataframe(
            lineage,
            use_container_width=True,
            hide_index=True,
        )


st.divider()

st.caption(
    "MediGovern AI — Analytics descriptifs des "
    "déclarations FDA FAERS. Les données ne "
    "permettent pas à elles seules de démontrer "
    "un lien de causalité clinique."
)
