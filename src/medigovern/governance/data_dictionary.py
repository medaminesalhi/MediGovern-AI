"""Dictionnaire de donnees : noms, types et descriptions metier.

Le dictionnaire couvre les colonnes utilisees par la couche Gold et les
colonnes Silver qui l'alimentent. Les types sont lus dans les tables Delta
reelles ; les descriptions sont definies ici, une par nom de colonne.

Sorties :
- reports/data_dictionary.json (export complet)
- reports/Dictionnaire_des_donnees.md (version lisible)

Usage (dans le conteneur) :
    python -m medigovern.governance.data_dictionary
"""

import json
import os
from pathlib import Path

from deltalake import DeltaTable

from medigovern.gold.common import storage_options

LAKE = "s3://lakehouse"
REPORT_DIR = Path(os.getenv("MEDIGOVERN_REPORT_DIR", "/app/reports"))

GOLD = [
    "gold/faers/fact_cases",
    "gold/faers/fact_drugs",
    "gold/faers/fact_reactions",
    "gold/faers/fact_outcomes",
    "gold/faers/agg_reporting_trends",
    "gold/faers/agg_demographics",
    "gold/faers/agg_drug_reports",
    "gold/faers/agg_reaction_reports",
    "gold/faers/agg_drug_reaction_pairs",
    "gold/faers/agg_outcome_reports",
]

# Colonnes Silver lues par les requetes Gold (liste explicite).
SILVER_USED = {
    "silver/faers/cases_current": [
        "caseid", "primaryid", "caseversion_num", "case_sk", "fda_date",
        "event_date", "age_years", "weight_kg", "sex_normalized",
        "quality_status", "_batch_id", "_source_file", "_source_sha256",
        "_rules_sha256",
    ],
    "silver/faers/drug": [
        "primaryid", "caseid", "drug_seq_num", "drugname_normalized",
        "role_normalized", "quality_status", "_batch_id", "_source_file",
        "_source_sha256",
    ],
    "silver/faers/reac": [
        "primaryid", "caseid", "reaction_normalized", "quality_status",
        "_batch_id", "_source_file", "_source_sha256",
    ],
    "silver/faers/outc": [
        "primaryid", "caseid", "outcome_normalized", "quality_status",
        "_batch_id", "_source_file", "_source_sha256",
    ],
    "silver/faers/dim_outcomes": [
        "outcome_code", "outcome_description", "outcome_description_fr",
        "source_document",
    ],
}

DESCRIPTIONS = {
    "caseid": "Identifiant du dossier FAERS, commun à toutes ses versions.",
    "primaryid": "Identifiant de la version du rapport FAERS (dossier et version).",
    "caseversion_num": "Numéro de version du dossier.",
    "case_sk": "Clé technique du dossier : MD5 de caseid, stable entre exécutions.",
    "fda_date": "Date de réception du rapport par la FDA.",
    "fda_month": "Mois de réception FDA (fda_date tronquée au mois).",
    "event_date": "Date de survenue de l'événement indésirable, si renseignée.",
    "age_years": "Âge du patient en années, normalisé.",
    "age_group": "Tranche d'âge dérivée de age_years (ex. 0-17, 18-44).",
    "sex_normalized": "Sexe normalisé : F, M ou UNKNOWN.",
    "sex_code": "Sexe normalisé : F, M ou UNKNOWN.",
    "weight_kg": "Poids du patient en kilogrammes, normalisé.",
    "quality_status": "Statut qualité de la ligne : VALID ou WARNING (avertissement non bloquant).",
    "case_quality_status": "Statut qualité du dossier : VALID ou WARNING.",
    "relation_quality_status": "Statut qualité de la ligne liée (médicament, réaction ou issue) : VALID ou WARNING.",
    "_batch_id": "Lot d'ingestion (trimestre source, ex. 2026Q1) ; clé de partition.",
    "_source_file": "Nom du fichier FDA d'origine.",
    "case_source_file": "Fichier FDA d'origine du dossier.",
    "relation_source_file": "Fichier FDA d'origine de la ligne liée.",
    "_source_sha256": "Empreinte SHA-256 du fichier source.",
    "case_source_sha256": "Empreinte SHA-256 du fichier source du dossier.",
    "relation_source_sha256": "Empreinte SHA-256 du fichier source de la ligne liée.",
    "_rules_sha256": "Empreinte des règles qualité appliquées.",
    "case_rules_sha256": "Empreinte des règles qualité appliquées au dossier.",
    "drug_seq_num": "Numéro de séquence du médicament dans le dossier.",
    "drug_seq": "Numéro de séquence du médicament dans le dossier.",
    "drugname_normalized": "Nom du médicament normalisé, en majuscules.",
    "drug_name": "Nom du médicament normalisé, en majuscules.",
    "role_normalized": "Rôle du médicament : PS (suspect principal), SS (suspect secondaire), C (concomitant), I (interagissant), UNKNOWN.",
    "drug_role": "Rôle du médicament : PS, SS, C, I ou UNKNOWN.",
    "reaction_normalized": "Terme de réaction indésirable (MedDRA, terme préféré).",
    "reaction_name": "Terme de réaction indésirable (MedDRA, terme préféré).",
    "outcome_normalized": "Code d'issue grave FDA : DE, LT, HO, DS, CA, RI ou OT.",
    "outcome_code": "Code d'issue grave FDA : DE, LT, HO, DS, CA, RI ou OT.",
    "outcome_description": "Libellé anglais de l'issue, selon la référence FDA.",
    "outcome_description_fr": "Libellé français de l'issue.",
    "source_document": "Document de référence des codes d'issue.",
    "time_basis": "Base temporelle de l'agrégat : FDA_RECEIPT_MONTH (mois de réception) ou LATEST_SOURCE_BATCH (lot).",
    "period": "Période de l'agrégat : mois AAAA-MM ou lot.",
    "report_count": "Nombre de dossiers distincts.",
    "mention_count": "Nombre de mentions (lignes) dans les relations.",
    "warning_report_count": "Nombre de dossiers avec avertissement.",
    "drug_bucket": "Seau de hachage (00 à 15) du nom de médicament, utilisé pour le partitionnement.",
    "reaction_bucket": "Seau de hachage (00 à 15) du terme de réaction, utilisé pour le partitionnement.",
}


def describe(table_path, columns=None):
    opts = storage_options()
    dt = DeltaTable(f"{LAKE}/{table_path}", storage_options=opts)
    rows = []
    for field in dt.schema().to_arrow():
        if columns is not None and field.name not in columns:
            continue
        rows.append({
            "table": table_path.replace("/", ".").replace("faers.", ""),
            "colonne": field.name,
            "type": str(field.type),
            "description": DESCRIPTIONS.get(field.name, ""),
        })
    return rows


def build():
    entries = []
    for table in GOLD:
        entries += [dict(e, couche="Gold") for e in describe(table)]
    for table, cols in SILVER_USED.items():
        entries += [dict(e, couche="Silver") for e in describe(table, cols)]
    missing = [e["colonne"] for e in entries if not e["description"]]
    return entries, sorted(set(missing))


def to_markdown(entries):
    lines = [
        "# Dictionnaire des données utilisées",
        "",
        "Colonnes de la couche Gold et des colonnes Silver qui l'alimentent.",
        "Types lus dans les tables Delta réelles ; descriptions métier.",
        "",
    ]
    for couche in ("Gold", "Silver"):
        lines += [f"## {couche}", "", "| Table | Colonne | Type | Description |", "| --- | --- | --- | --- |"]
        for e in entries:
            if e["couche"] == couche:
                lines.append(f"| {e['table']} | {e['colonne']} | {e['type']} | {e['description']} |")
        lines.append("")
    return "\n".join(lines)


def main():
    entries, missing = build()
    if missing:
        raise SystemExit(f"Descriptions manquantes : {missing}")
    REPORT_DIR.mkdir(parents=True, exist_ok=True)
    (REPORT_DIR / "data_dictionary.json").write_text(
        json.dumps(entries, ensure_ascii=False, indent=1), encoding="utf-8"
    )
    (REPORT_DIR / "Dictionnaire_des_donnees.md").write_text(
        to_markdown(entries), encoding="utf-8"
    )
    print(f"[OK] {len(entries)} colonnes documentées")


if __name__ == "__main__":
    main()
