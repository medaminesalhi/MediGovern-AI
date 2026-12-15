# Dictionnaire des données utilisées

Colonnes de la couche Gold et des colonnes Silver qui l'alimentent.
Types lus dans les tables Delta réelles ; descriptions métier.

## Gold

| Table | Colonne | Type | Description |
| --- | --- | --- | --- |
| gold.fact_cases | caseid | arro3.core.DataType<Utf8>
 | Identifiant du dossier FAERS, commun à toutes ses versions. |
| gold.fact_cases | case_sk | arro3.core.DataType<Utf8>
 | Clé technique du dossier : MD5 de caseid, stable entre exécutions. |
| gold.fact_cases | primaryid | arro3.core.DataType<Utf8>
 | Identifiant de la version du rapport FAERS (dossier et version). |
| gold.fact_cases | caseversion_num | arro3.core.DataType<Int32>
 | Numéro de version du dossier. |
| gold.fact_cases | _batch_id | arro3.core.DataType<Utf8>
 | Lot d'ingestion (trimestre source, ex. 2026Q1) ; clé de partition. |
| gold.fact_cases | fda_date | arro3.core.DataType<Date32>
 | Date de réception du rapport par la FDA. |
| gold.fact_cases | fda_month | arro3.core.DataType<Date32>
 | Mois de réception FDA (fda_date tronquée au mois). |
| gold.fact_cases | event_date | arro3.core.DataType<Date32>
 | Date de survenue de l'événement indésirable, si renseignée. |
| gold.fact_cases | age_years | arro3.core.DataType<Float64>
 | Âge du patient en années, normalisé. |
| gold.fact_cases | age_group | arro3.core.DataType<Utf8>
 | Tranche d'âge dérivée de age_years (ex. 0-17, 18-44). |
| gold.fact_cases | sex_code | arro3.core.DataType<Utf8>
 | Sexe normalisé : F, M ou UNKNOWN. |
| gold.fact_cases | weight_kg | arro3.core.DataType<Float64>
 | Poids du patient en kilogrammes, normalisé. |
| gold.fact_cases | case_quality_status | arro3.core.DataType<Utf8>
 | Statut qualité du dossier : VALID ou WARNING. |
| gold.fact_cases | case_source_file | arro3.core.DataType<Utf8>
 | Fichier FDA d'origine du dossier. |
| gold.fact_cases | case_source_sha256 | arro3.core.DataType<Utf8>
 | Empreinte SHA-256 du fichier source du dossier. |
| gold.fact_cases | case_rules_sha256 | arro3.core.DataType<Utf8>
 | Empreinte des règles qualité appliquées au dossier. |
| gold.fact_drugs | caseid | arro3.core.DataType<Utf8>
 | Identifiant du dossier FAERS, commun à toutes ses versions. |
| gold.fact_drugs | case_sk | arro3.core.DataType<Utf8>
 | Clé technique du dossier : MD5 de caseid, stable entre exécutions. |
| gold.fact_drugs | primaryid | arro3.core.DataType<Utf8>
 | Identifiant de la version du rapport FAERS (dossier et version). |
| gold.fact_drugs | caseversion_num | arro3.core.DataType<Int32>
 | Numéro de version du dossier. |
| gold.fact_drugs | _batch_id | arro3.core.DataType<Utf8>
 | Lot d'ingestion (trimestre source, ex. 2026Q1) ; clé de partition. |
| gold.fact_drugs | drug_seq | arro3.core.DataType<Int32>
 | Numéro de séquence du médicament dans le dossier. |
| gold.fact_drugs | drug_name | arro3.core.DataType<Utf8>
 | Nom du médicament normalisé, en majuscules. |
| gold.fact_drugs | drug_role | arro3.core.DataType<Utf8>
 | Rôle du médicament : PS, SS, C, I ou UNKNOWN. |
| gold.fact_drugs | relation_quality_status | arro3.core.DataType<Utf8>
 | Statut qualité de la ligne liée (médicament, réaction ou issue) : VALID ou WARNING. |
| gold.fact_drugs | relation_source_file | arro3.core.DataType<Utf8>
 | Fichier FDA d'origine de la ligne liée. |
| gold.fact_drugs | relation_source_sha256 | arro3.core.DataType<Utf8>
 | Empreinte SHA-256 du fichier source de la ligne liée. |
| gold.fact_reactions | caseid | arro3.core.DataType<Utf8>
 | Identifiant du dossier FAERS, commun à toutes ses versions. |
| gold.fact_reactions | case_sk | arro3.core.DataType<Utf8>
 | Clé technique du dossier : MD5 de caseid, stable entre exécutions. |
| gold.fact_reactions | primaryid | arro3.core.DataType<Utf8>
 | Identifiant de la version du rapport FAERS (dossier et version). |
| gold.fact_reactions | caseversion_num | arro3.core.DataType<Int32>
 | Numéro de version du dossier. |
| gold.fact_reactions | _batch_id | arro3.core.DataType<Utf8>
 | Lot d'ingestion (trimestre source, ex. 2026Q1) ; clé de partition. |
| gold.fact_reactions | reaction_name | arro3.core.DataType<Utf8>
 | Terme de réaction indésirable (MedDRA, terme préféré). |
| gold.fact_reactions | relation_quality_status | arro3.core.DataType<Utf8>
 | Statut qualité de la ligne liée (médicament, réaction ou issue) : VALID ou WARNING. |
| gold.fact_reactions | relation_source_file | arro3.core.DataType<Utf8>
 | Fichier FDA d'origine de la ligne liée. |
| gold.fact_reactions | relation_source_sha256 | arro3.core.DataType<Utf8>
 | Empreinte SHA-256 du fichier source de la ligne liée. |
| gold.fact_outcomes | caseid | arro3.core.DataType<Utf8>
 | Identifiant du dossier FAERS, commun à toutes ses versions. |
| gold.fact_outcomes | case_sk | arro3.core.DataType<Utf8>
 | Clé technique du dossier : MD5 de caseid, stable entre exécutions. |
| gold.fact_outcomes | primaryid | arro3.core.DataType<Utf8>
 | Identifiant de la version du rapport FAERS (dossier et version). |
| gold.fact_outcomes | caseversion_num | arro3.core.DataType<Int32>
 | Numéro de version du dossier. |
| gold.fact_outcomes | _batch_id | arro3.core.DataType<Utf8>
 | Lot d'ingestion (trimestre source, ex. 2026Q1) ; clé de partition. |
| gold.fact_outcomes | outcome_code | arro3.core.DataType<Utf8>
 | Code d'issue grave FDA : DE, LT, HO, DS, CA, RI ou OT. |
| gold.fact_outcomes | relation_quality_status | arro3.core.DataType<Utf8>
 | Statut qualité de la ligne liée (médicament, réaction ou issue) : VALID ou WARNING. |
| gold.fact_outcomes | relation_source_file | arro3.core.DataType<Utf8>
 | Fichier FDA d'origine de la ligne liée. |
| gold.fact_outcomes | relation_source_sha256 | arro3.core.DataType<Utf8>
 | Empreinte SHA-256 du fichier source de la ligne liée. |
| gold.agg_reporting_trends | time_basis | arro3.core.DataType<Utf8>
 | Base temporelle de l'agrégat : FDA_RECEIPT_MONTH (mois de réception) ou LATEST_SOURCE_BATCH (lot). |
| gold.agg_reporting_trends | period | arro3.core.DataType<Utf8>
 | Période de l'agrégat : mois AAAA-MM ou lot. |
| gold.agg_reporting_trends | report_count | arro3.core.DataType<Int64>
 | Nombre de dossiers distincts. |
| gold.agg_reporting_trends | warning_report_count | arro3.core.DataType<Int64>
 | Nombre de dossiers avec avertissement. |
| gold.agg_demographics | age_group | arro3.core.DataType<Utf8>
 | Tranche d'âge dérivée de age_years (ex. 0-17, 18-44). |
| gold.agg_demographics | sex_code | arro3.core.DataType<Utf8>
 | Sexe normalisé : F, M ou UNKNOWN. |
| gold.agg_demographics | report_count | arro3.core.DataType<Int64>
 | Nombre de dossiers distincts. |
| gold.agg_demographics | warning_report_count | arro3.core.DataType<Int64>
 | Nombre de dossiers avec avertissement. |
| gold.agg_drug_reports | drug_name | arro3.core.DataType<Utf8>
 | Nom du médicament normalisé, en majuscules. |
| gold.agg_drug_reports | drug_role | arro3.core.DataType<Utf8>
 | Rôle du médicament : PS, SS, C, I ou UNKNOWN. |
| gold.agg_drug_reports | report_count | arro3.core.DataType<Int64>
 | Nombre de dossiers distincts. |
| gold.agg_drug_reports | mention_count | arro3.core.DataType<Int64>
 | Nombre de mentions (lignes) dans les relations. |
| gold.agg_drug_reports | drug_bucket | arro3.core.DataType<Utf8>
 | Seau de hachage (00 à 15) du nom de médicament, utilisé pour le partitionnement. |
| gold.agg_reaction_reports | reaction_name | arro3.core.DataType<Utf8>
 | Terme de réaction indésirable (MedDRA, terme préféré). |
| gold.agg_reaction_reports | report_count | arro3.core.DataType<Int64>
 | Nombre de dossiers distincts. |
| gold.agg_reaction_reports | mention_count | arro3.core.DataType<Int64>
 | Nombre de mentions (lignes) dans les relations. |
| gold.agg_reaction_reports | reaction_bucket | arro3.core.DataType<Utf8>
 | Seau de hachage (00 à 15) du terme de réaction, utilisé pour le partitionnement. |
| gold.agg_drug_reaction_pairs | drug_name | arro3.core.DataType<Utf8>
 | Nom du médicament normalisé, en majuscules. |
| gold.agg_drug_reaction_pairs | drug_role | arro3.core.DataType<Utf8>
 | Rôle du médicament : PS, SS, C, I ou UNKNOWN. |
| gold.agg_drug_reaction_pairs | reaction_name | arro3.core.DataType<Utf8>
 | Terme de réaction indésirable (MedDRA, terme préféré). |
| gold.agg_drug_reaction_pairs | report_count | arro3.core.DataType<Int64>
 | Nombre de dossiers distincts. |
| gold.agg_drug_reaction_pairs | drug_bucket | arro3.core.DataType<Utf8>
 | Seau de hachage (00 à 15) du nom de médicament, utilisé pour le partitionnement. |
| gold.agg_outcome_reports | outcome_code | arro3.core.DataType<Utf8>
 | Code d'issue grave FDA : DE, LT, HO, DS, CA, RI ou OT. |
| gold.agg_outcome_reports | outcome_description | arro3.core.DataType<Utf8>
 | Libellé anglais de l'issue, selon la référence FDA. |
| gold.agg_outcome_reports | report_count | arro3.core.DataType<Int64>
 | Nombre de dossiers distincts. |
| gold.agg_outcome_reports | mention_count | arro3.core.DataType<Int64>
 | Nombre de mentions (lignes) dans les relations. |

## Silver

| Table | Colonne | Type | Description |
| --- | --- | --- | --- |
| silver.cases_current | caseid | arro3.core.DataType<Utf8>
 | Identifiant du dossier FAERS, commun à toutes ses versions. |
| silver.cases_current | primaryid | arro3.core.DataType<Utf8>
 | Identifiant de la version du rapport FAERS (dossier et version). |
| silver.cases_current | caseversion_num | arro3.core.DataType<Int32>
 | Numéro de version du dossier. |
| silver.cases_current | fda_date | arro3.core.DataType<Date32>
 | Date de réception du rapport par la FDA. |
| silver.cases_current | event_date | arro3.core.DataType<Date32>
 | Date de survenue de l'événement indésirable, si renseignée. |
| silver.cases_current | age_years | arro3.core.DataType<Float64>
 | Âge du patient en années, normalisé. |
| silver.cases_current | weight_kg | arro3.core.DataType<Float64>
 | Poids du patient en kilogrammes, normalisé. |
| silver.cases_current | sex_normalized | arro3.core.DataType<Utf8>
 | Sexe normalisé : F, M ou UNKNOWN. |
| silver.cases_current | quality_status | arro3.core.DataType<Utf8>
 | Statut qualité de la ligne : VALID ou WARNING (avertissement non bloquant). |
| silver.cases_current | _batch_id | arro3.core.DataType<Utf8>
 | Lot d'ingestion (trimestre source, ex. 2026Q1) ; clé de partition. |
| silver.cases_current | _source_file | arro3.core.DataType<Utf8>
 | Nom du fichier FDA d'origine. |
| silver.cases_current | _source_sha256 | arro3.core.DataType<Utf8>
 | Empreinte SHA-256 du fichier source. |
| silver.cases_current | _rules_sha256 | arro3.core.DataType<Utf8>
 | Empreinte des règles qualité appliquées. |
| silver.cases_current | case_sk | arro3.core.DataType<Utf8>
 | Clé technique du dossier : MD5 de caseid, stable entre exécutions. |
| silver.drug | primaryid | arro3.core.DataType<Utf8>
 | Identifiant de la version du rapport FAERS (dossier et version). |
| silver.drug | caseid | arro3.core.DataType<Utf8>
 | Identifiant du dossier FAERS, commun à toutes ses versions. |
| silver.drug | _batch_id | arro3.core.DataType<Utf8>
 | Lot d'ingestion (trimestre source, ex. 2026Q1) ; clé de partition. |
| silver.drug | _source_file | arro3.core.DataType<Utf8>
 | Nom du fichier FDA d'origine. |
| silver.drug | _source_sha256 | arro3.core.DataType<Utf8>
 | Empreinte SHA-256 du fichier source. |
| silver.drug | drug_seq_num | arro3.core.DataType<Int32>
 | Numéro de séquence du médicament dans le dossier. |
| silver.drug | drugname_normalized | arro3.core.DataType<Utf8>
 | Nom du médicament normalisé, en majuscules. |
| silver.drug | role_normalized | arro3.core.DataType<Utf8>
 | Rôle du médicament : PS (suspect principal), SS (suspect secondaire), C (concomitant), I (interagissant), UNKNOWN. |
| silver.drug | quality_status | arro3.core.DataType<Utf8>
 | Statut qualité de la ligne : VALID ou WARNING (avertissement non bloquant). |
| silver.reac | primaryid | arro3.core.DataType<Utf8>
 | Identifiant de la version du rapport FAERS (dossier et version). |
| silver.reac | caseid | arro3.core.DataType<Utf8>
 | Identifiant du dossier FAERS, commun à toutes ses versions. |
| silver.reac | _batch_id | arro3.core.DataType<Utf8>
 | Lot d'ingestion (trimestre source, ex. 2026Q1) ; clé de partition. |
| silver.reac | _source_file | arro3.core.DataType<Utf8>
 | Nom du fichier FDA d'origine. |
| silver.reac | _source_sha256 | arro3.core.DataType<Utf8>
 | Empreinte SHA-256 du fichier source. |
| silver.reac | reaction_normalized | arro3.core.DataType<Utf8>
 | Terme de réaction indésirable (MedDRA, terme préféré). |
| silver.reac | quality_status | arro3.core.DataType<Utf8>
 | Statut qualité de la ligne : VALID ou WARNING (avertissement non bloquant). |
| silver.outc | primaryid | arro3.core.DataType<Utf8>
 | Identifiant de la version du rapport FAERS (dossier et version). |
| silver.outc | caseid | arro3.core.DataType<Utf8>
 | Identifiant du dossier FAERS, commun à toutes ses versions. |
| silver.outc | _batch_id | arro3.core.DataType<Utf8>
 | Lot d'ingestion (trimestre source, ex. 2026Q1) ; clé de partition. |
| silver.outc | _source_file | arro3.core.DataType<Utf8>
 | Nom du fichier FDA d'origine. |
| silver.outc | _source_sha256 | arro3.core.DataType<Utf8>
 | Empreinte SHA-256 du fichier source. |
| silver.outc | outcome_normalized | arro3.core.DataType<Utf8>
 | Code d'issue grave FDA : DE, LT, HO, DS, CA, RI ou OT. |
| silver.outc | quality_status | arro3.core.DataType<Utf8>
 | Statut qualité de la ligne : VALID ou WARNING (avertissement non bloquant). |
| silver.dim_outcomes | outcome_code | arro3.core.DataType<Utf8>
 | Code d'issue grave FDA : DE, LT, HO, DS, CA, RI ou OT. |
| silver.dim_outcomes | outcome_description | arro3.core.DataType<Utf8>
 | Libellé anglais de l'issue, selon la référence FDA. |
| silver.dim_outcomes | outcome_description_fr | arro3.core.DataType<Utf8>
 | Libellé français de l'issue. |
| silver.dim_outcomes | source_document | arro3.core.DataType<Utf8>
 | Document de référence des codes d'issue. |
