<p align="center">
  <img src="docs/images/banner.svg" alt="MediGovern AI — Pharmacovigilance Data Lakehouse" width="100%" />
</p>

<p align="center">
  <strong>Pipeline de données pour les déclarations d'effets indésirables FDA (FAERS), avec contrôle qualité et historique des modifications.</strong>
</p>

<p align="center">
  <img alt="Python 3.12" src="https://img.shields.io/badge/Python-3.12-3776AB?style=flat-square&logo=python&logoColor=white" />
  <img alt="Delta Lake" src="https://img.shields.io/badge/Delta%20Lake-1.6.6-00ADD4?style=flat-square" />
  <img alt="DuckDB" src="https://img.shields.io/badge/DuckDB-2.0.0-FFF000?style=flat-square&logo=duckdb&logoColor=black" />
  <img alt="Docker" src="https://img.shields.io/badge/Docker-Compose-2496ED?style=flat-square&logo=docker&logoColor=white" />
  <img alt="Streamlit" src="https://img.shields.io/badge/Streamlit-Dashboard-FF4B4B?style=flat-square&logo=streamlit&logoColor=white" />
  <img alt="SeaweedFS" src="https://img.shields.io/badge/SeaweedFS-S3-0F766E?style=flat-square" />
</p>

<p align="center">
  <a href="#architecture">Architecture</a> · <a href="#modèle-de-données">Modèle de données</a> · <a href="#pipeline">Pipeline</a> · <a href="#gouvernance">Gouvernance</a> · <a href="#démonstrations-lakehouse">Démonstrations</a> · <a href="#installation-et-exécution">Installation</a> · <a href="#fonctionnalités-implémentées">Fonctionnalités</a>
</p>

---

**Réalisé par** Mohamed Amine Salhi et Oussema Zghal — projet I3, *Data Lakehouse*.

## Vue d'ensemble

**MediGovern AI** traite les extraits trimestriels publics de la FDA (FAERS) et produit des tables **Delta Lake** versionnées, de Landing à Gold, selon une architecture **Medallion** (Landing → Bronze → Silver → Gold). Le projet tourne en local, dans des conteneurs Docker.

Les fichiers source sont hétérogènes, des rapports sont dupliqués ou révisés, des enregistrements sont incomplets et les références ne concordent pas toujours. Le pipeline applique des règles de qualité configurables, isole les rejets critiques en quarantaine, historise les dossiers, trace le lignage, permet l'effacement au titre du RGPD et alimente un tableau de bord.

### Résultats mesurés (2026T1 à 2026T3)

| Mesure | Valeur |
| --- | ---: |
| Fichiers source traités | 21 (3 trimestres × 7 familles) |
| Lignes Bronze = lignes Silver (réconciliation) | 15 561 530 |
| Dossiers courants (`cases_current`) | 1 171 145 |
| Dossiers courants en WARNING | 761 423 (65,0 %) |
| Rejet critique (quarantaine) | 0,0 % sur ce jeu |
| Tables Gold construites | 10 (4 faits, 6 agrégats) |
| Métriques de qualité enregistrées | 101 |

Ces chiffres proviennent des rapports générés par le pipeline dans `reports/` et sont reproductibles avec le guide d'installation.

## Architecture

```mermaid
flowchart LR
    FDA["Extraits FDA FAERS<br/>(TXT, 2026Q1-Q3)"] --> L["Landing<br/>fichiers TXT originaux<br/>+ SHA-256"]
    L --> B["Bronze<br/>Delta, partitionné par lot"]
    B --> S["Silver<br/>règles qualité, historique,<br/>case_sk, dim_outcomes"]
    S --> Q["Quarantaine<br/>rejets critiques"]
    S --> G["Gold<br/>4 faits + 6 agrégats<br/>incrémental par partition"]
    G --> D["Dashboard Streamlit<br/>lecture DuckDB"]
    B -. métadonnées .-> GOV["Gouvernance<br/>qualité, anomalies, catalogue,<br/>lignage, journal"]
    S -. rapports .-> GOV
    G -. registre Gold .-> GOV
    GOV --> D
    S -. démo RGPD .-> SB["Sandbox<br/>sandbox/delta_features"]
```

| Couche | Rôle | Stockage (SeaweedFS, S3) |
| --- | --- | --- |
| **Landing** | Découvre les fichiers, calcule le SHA-256, dépose les TXT d'origine | `s3://lakehouse/landing/faers/<trimestre>/` |
| **Bronze** | Vérifie l'intégrité, parse par lots, conserve les champs FDA bruts et les métadonnées techniques | `s3://lakehouse/bronze/faers/<famille>` |
| **Silver** | Normalise, applique les règles, isole les erreurs critiques, tient l'historique des dossiers | `s3://lakehouse/silver/faers/<table>` |
| **Gold** | Construit faits et agrégats analytiques en SQL DuckDB | `s3://lakehouse/gold/faers/<table>` |
| **Gouvernance** | Trace résultats qualité, anomalies, preuves d'exécution, catalogue et lignage | `s3://lakehouse/governance/<table>` |
| **Service** | Expose Gold et gouvernance en lecture seule | Streamlit, port 8501 |

Le stockage persistant passe par SeaweedFS (API S3). Delta Lake gère les versions et les transactions ; PyArrow fait le pont avec DuckDB ; Docker Compose lance les services.

## Modèle de données

Les tables Silver sont reliées par `primaryid` (un rapport FAERS peut contenir plusieurs médicaments, réactions ou issues). Le dossier courant `cases_current` est identifié par `caseid` et porte une clé technique `case_sk` (MD5 de `caseid`), propagée jusqu'à Gold.

```mermaid
erDiagram
    CASES_CURRENT {
        string caseid PK
        string case_sk "MD5(caseid)"
        string primaryid
        int caseversion_num
        date fda_date
        int age_years
    }
    DRUG {
        string primaryid FK
        int drug_seq
        string drugname_normalized
        string role_normalized
    }
    REAC {
        string primaryid FK
        string reaction_normalized
    }
    OUTC {
        string primaryid FK
        string outcome_normalized
    }
    DIM_OUTCOMES {
        string outcome_code PK
        string outcome_description
    }
    CASES_CURRENT ||--o{ DRUG : "primaryid"
    CASES_CURRENT ||--o{ REAC : "primaryid"
    CASES_CURRENT ||--o{ OUTC : "primaryid"
    OUTC }o--|| DIM_OUTCOMES : "outcome_code"
```

### Tables Gold

| Table | Granularité | Partition | Source |
| --- | --- | --- | --- |
| `fact_cases` | 1 dossier courant | `_batch_id` | `cases_current` |
| `fact_drugs` | 1 médicament déclaré | `_batch_id` | `cases_current` × `drug` |
| `fact_reactions` | 1 réaction déclarée | `_batch_id` | `cases_current` × `reac` |
| `fact_outcomes` | 1 issue déclarée | `_batch_id` | `cases_current` × `outc` |
| `agg_reporting_trends` | mois de réception FDA, lot | `time_basis` | `fact_cases` |
| `agg_demographics` | tranche d'âge × sexe | `sex_code` | `fact_cases` |
| `agg_drug_reports` | médicament × rôle | `drug_bucket` (16 seaux) | `fact_drugs` |
| `agg_reaction_reports` | réaction | `reaction_bucket` (16 seaux) | `fact_reactions` |
| `agg_drug_reaction_pairs` | médicament × réaction (≥ 5 dossiers) | `drug_bucket` (16 seaux) | `fact_drugs` × `fact_reactions` |
| `agg_outcome_reports` | code d'issue + libellé | `outcome_code` | `fact_outcomes` × `dim_outcomes` |

```mermaid
erDiagram
    FACT_CASES ||--o{ FACT_DRUGS : "case_sk"
    FACT_CASES ||--o{ FACT_REACTIONS : "case_sk"
    FACT_CASES ||--o{ FACT_OUTCOMES : "case_sk"
    FACT_CASES ||--o{ AGG_DEMOGRAPHICS : "agrège"
    FACT_DRUGS ||--o{ AGG_DRUG_REPORTS : "agrège"
    FACT_REACTIONS ||--o{ AGG_REACTION_REPORTS : "agrège"
    FACT_DRUGS ||--o{ AGG_DRUG_REACTION_PAIRS : "agrège"
    FACT_REACTIONS ||--o{ AGG_DRUG_REACTION_PAIRS : "agrège"
    FACT_OUTCOMES ||--o{ AGG_OUTCOME_REPORTS : "agrège"
    DIM_OUTCOMES ||--o{ AGG_OUTCOME_REPORTS : "libellé"
```

## Pipeline

### Qualité : décision à chaque enregistrement

Les règles sont décrites dans [`config/quality_rules/`](config/quality_rules/) : identifiants, dates, unités et règles propres à chaque relation.

```mermaid
flowchart TD
    R["Enregistrement Bronze"] --> C{"Règle critique<br/>en échec ?"}
    C -- oui --> QU["Quarantaine<br/>avec raison de rejet"]
    C -- non --> W{"Avertissement<br/>présent ?"}
    W -- oui --> SW["Silver<br/>statut WARNING"]
    W -- non --> SO["Silver<br/>statut VALID"]
    SW --> V["Vérification : réconciliation,<br/>références, séquences"]
    SO --> V
```

Les avertissements restent visibles dans Silver ; seuls les rejets critiques vont en quarantaine. Sur 2026T1-T3, les avertissements les plus fréquents sont la date d'événement manquante (711 181 dossiers) et l'âge manquant (459 615).

### Versions des dossiers

`cases_history` conserve chaque version acceptée. `cases_current` est alimenté par un **MERGE Delta** qui garde la dernière version valide de chaque `caseid` (sur 2026T3 : 378 144 insertions et 43 259 mises à jour).

### Gold incrémental

Gold ne recalcule que ce qui a changé. Avant d'exécuter le SQL, une **signature MD5 par partition** est calculée sur les sources. Seules les partitions dont la signature change sont recalculées et réécrites.

```text
$ python -m medigovern.gold.build_all   (2e exécution, aucune source modifiée)

[SKIP] fact_cases : aucune partition modifiee
[SKIP] fact_drugs : aucune partition modifiee
[SKIP] fact_reactions : aucune partition modifiee
[SKIP] fact_outcomes : aucune partition modifiee
[SKIP] agg_reporting_trends : aucune partition modifiee
[SKIP] agg_demographics : aucune partition modifiee
[SKIP] agg_drug_reports : aucune partition modifiee
[SKIP] agg_reaction_reports : aucune partition modifiee
[SKIP] agg_drug_reaction_pairs : aucune partition modifiee
[SKIP] agg_outcome_reports : aucune partition modifiee
```

```mermaid
sequenceDiagram
    participant G as build_gold
    participant S as Sources Delta
    participant R as reports/gold_*.json
    participant T as Table Gold
    G->>S: signature MD5 par partition (avant SQL)
    S-->>G: signatures courantes
    G->>R: signatures précédentes
    alt création, premier lancement, partitionnement modifié ou nouvelle source
        G->>T: reconstruction complète
    else partitions modifiées
        G->>G: SQL sur les seules partitions touchées
        G->>T: overwrite avec predicate replaceWhere
    else aucune partition modifiée
        G-->>G: SKIP, le SQL n'est pas exécuté
    end
    G->>R: nouvelles signatures et versions
```

Un dossier qui passe d'une partition à une autre entraîne la réécriture de l'ancienne et de la nouvelle partition. Une partition devenue vide est supprimée.

## Gouvernance

La gouvernance est produite par le pipeline lui-même : chaque exécution écrit ses contrôles et son lignage.

| Actif | Contenu |
| --- | --- |
| `quality_results` | Résultats par règle : gravité, nombre et pourcentage de violations |
| `anomalies` | Anomalies référentielles enregistrées |
| `batch_runs` | Preuves d'exécution des lots Silver et du MERGE |
| `processed_batches` | Suivi des lots déjà traités (étape, lot, SHA-256 de la source et des règles) : une relance ignore les lots inchangés |
| Dictionnaire (export local) | Les 112 colonnes Gold et Silver utilisées, dans `reports/Dictionnaire_des_donnees.md` (copie dans `deliverables/`) |
| `data_catalog` | Schéma, granularité, nombre de lignes et version Delta de chaque table Bronze, Silver et Gold |
| `table_lineage` | Arêtes de provenance Landing → Bronze → Silver → Gold |
| `column_lineage` | Correspondances de colonnes et transformations |
| `lineage_history/<table>` | Journal versionné : un instantané par exécution |
| `erasure_log` | Registre RGPD (identifiants haschés uniquement, voir ci-dessous) |
| `quarantine/` | Enregistrements rejetés par une règle critique |

Le catalogue couvre les tables Silver, Bronze et Gold (`gold_registry`) ; le lignage couvre aussi Gold (`gold_table_lineage`, `gold_column_lineage`).

### Effacement RGPD

```mermaid
flowchart LR
    REQ["Demande d'effacement<br/>caseids du sujet"] --> DEL["DELETE Delta<br/>Bronze, Quarantaine,<br/>Silver, Gold"]
    REQ --> LAND["Landing :<br/>lignes du sujet retirées<br/>des TXT"]
    DEL --> GOLD["Gold recalculé<br/>sur les partitions touchées"]
    DEL --> V1["Versions anciennes<br/>lisibles avant VACUUM"]
    V1 --> VAC["VACUUM<br/>retention 0 h"]
    VAC --> V2["Versions anciennes<br/>illisibles après VACUUM"]
    DEL --> REG["governance/erasure_log<br/>MD5 des caseids"]
```

La démonstration (sandbox uniquement) montre que les données du sujet ne sont plus lisibles dans les tables actives ni dans les versions anciennes après VACUUM. Le registre conserve la trace de l'effacement sans conserver l'identifiant en clair.

## Démonstrations Lakehouse

Exécutées sur `s3://lakehouse/sandbox/delta_features`, jamais sur les tables de production.

| Fonctionnalité | Résultat mesuré |
| --- | --- |
| Évolution de schéma (Bronze, 3 lots) | Copie sandbox de la table réelle : `report_channel` simulée à 2026Q3 ; refus sans `schema_mode` (30 contre 29 colonnes) ; NULL pour 2026Q1 et 2026Q2 (819 683 lignes) |
| MERGE | 15 sources → 10 mises à jour, 5 insertions ; version 1 → 2 |
| Time travel | Avertissements 27,33 % (v1) → 22,58 % (v2) |
| CHECK `valid_age_range` | Ajouté en v3 ; 1 ligne rejetée, v3 inchangée après rollback |
| Historique | `DeltaTable.history()` : WRITE, MERGE, ADD CONSTRAINT |
| RGPD multi-couches | 0 ligne du sujet après DELETE ; 17 tables suivies, 15 illisibles après VACUUM (les 2 autres ne contiennent aucune donnée du sujet) |
| Compaction / Z-order (copie des données réelles, `gold/faers/fact_drugs`) | 90 fichiers → 3 ; recherche ponctuelle 464 ms → 158 ms (compaction) → 117 ms (Z-order) ; lignes identiques à chaque étape |

![Benchmark : temps de requête avant et après compaction et Z-order](docs/images/benchmark_compaction.png)

## Tableau de bord

Le tableau de bord Streamlit lit les tables Gold et Gouvernance via DuckDB, avec un cache de cinq minutes.

![Tableau de bord : vue d'ensemble du Lakehouse](docs/images/dashboard_vue_ensemble.png)

| Vue | Contenu |
| --- | --- |
| Vue d'ensemble | Volumes, tendances, classements |
| Médicaments | Médicaments déclarés comme suspects |
| Réactions | Réactions les plus fréquentes |
| Co-déclarations | Paires médicament-réaction |
| Démographie | Âge et sexe |
| Issues | Conséquences graves déclarées |
| Gouvernance | Qualité, anomalies, catalogue, lignage |

> **Interprétation :** les déclarations FAERS servent à l'exploration descriptive. Un nombre de déclarations n'est pas un taux d'incidence, et une co-déclaration ne prouve pas une causalité.

## Données source

Source : [extraits trimestriels FDA FAERS](https://fis.fda.gov/extensions/FPD-QDE-FAERS/FPD-QDE-FAERS.html), trimestres 2026Q1 à 2026Q3. Les fichiers ne sont pas inclus dans le dépôt. La licence et les conditions d'usage doivent être vérifiées sur le site de la FDA.

| Famille | Contenu |
| --- | --- |
| `DEMO` | Identification du dossier, démographie |
| `DRUG` | Médicaments déclarés et rôles |
| `REAC` | Réactions indésirables |
| `OUTC` | Issues graves |
| `INDI` | Indications |
| `THER` | Dates de thérapie |
| `RPSR` | Sources du rapport |

## Stack technique

| Technologie | Rôle |
| --- | --- |
| Python 3.12 | Exécution du pipeline (image Docker) |
| SeaweedFS 4.48 | Stockage objet compatible S3 |
| Delta Lake / delta-rs 1.6.6 | Tables transactionnelles et versions |
| DuckDB 2.0.0 | Analyse SQL en processus |
| PyArrow 26.0.1 | Traitement colonnaire |
| Boto3 | Accès à l'API S3 |
| PyYAML | Configuration des règles qualité |
| Streamlit | Tableau de bord |
| Docker Compose | Infrastructure locale reproductible |

## Installation et exécution

Le guide pas à pas (Windows, Linux, macOS, commandes vérifiées, problèmes fréquents) est dans [`deliverables/Guide_Installation.pdf`](deliverables/Guide_Installation.pdf).

Prérequis : Docker Desktop (ou Docker Engine avec Compose v2) et Python 3.12 (installation dans le guide, section 2).

Résumé :

```bash
cp .env.example .env                       # puis remplacer le secret S3
docker compose --env-file .env -f docker/compose.yaml up -d seaweedfs
docker compose --env-file .env -f docker/compose.yaml --profile tools build app
# créer le bucket lakehouse, extraire les archives FDA dans data/, puis :
mg medigovern.ingestion.create_bucket
mg medigovern.ingestion.landing --quarter ALL
mg medigovern.ingestion.bronze --quarter ALL

# Silver, trimestre par trimestre
for q in 2026Q1 2026Q2 2026Q3; do
  mg medigovern.silver.audit --quarter $q
  mg medigovern.silver.demo --quarter $q
  mg medigovern.silver.relations --quarter $q --family ALL
  mg medigovern.silver.cases_current --quarter $q
done
mg medigovern.silver.verify
mg medigovern.silver.dim_outcomes

# Gouvernance et lignage Silver
mg medigovern.governance.quality_results
mg medigovern.governance.anomalies
mg medigovern.governance.batch_runs
mg medigovern.governance.data_catalog
mg medigovern.lineage.table_lineage
mg medigovern.lineage.column_lineage

# Gold (incrémental : le second lancement affiche [SKIP])
mg medigovern.gold.build_all
mg medigovern.gold.verify
mg medigovern.governance.gold_registry
mg medigovern.lineage.gold_table_lineage
mg medigovern.lineage.gold_column_lineage
```

`mg` est une fonction shell qui appelle `docker compose ... run --rm app python -m "$@"`. Le CLI central liste toutes les commandes : `python -m medigovern.cli --help`.

Le tableau de bord se lance avec la commande décrite dans le guide, section 10, puis s'ouvre sur **http://localhost:8501**.

## Structure du dépôt

```text
MediGovern-AI/
├── config/quality_rules/        # règles communes, DEMO et relations
├── deliverables/                # guide d'installation, présentation, script vidéo
├── docker/                      # Dockerfile et Compose
├── docs/images/                 # schémas du README
├── src/medigovern/
│   ├── ingestion/               # Landing et Bronze
│   ├── silver/                  # normalisation, versions, vérification, dim_outcomes
│   ├── gold/                    # faits, agrégats, construction incrémentale
│   ├── governance/              # qualité, anomalies, catalogue, registre Gold
│   ├── lineage/                 # lignage table et colonne, journal
│   ├── delta_features/          # démonstrations Delta et RGPD
│   ├── dashboard/               # application Streamlit
│   └── cli.py                   # point d'entrée unique
├── data/                        # données locales (ignoré par Git)
├── reports/                     # rapports d'exécution (ignoré par Git)
├── .env.example
├── requirements.txt
└── README.md
```

## Sécurité et usage responsable

- Les secrets vivent dans `.env`, jamais dans le dépôt. Les données, les rapports et le `.env` sont ignorés par Git.
- SeaweedFS et le tableau de bord ne sont accessibles que depuis la machine locale (`127.0.0.1`).
- Les démonstrations RGPD et Delta n'écrivent que sous `sandbox/`.
- Le tableau de bord n'est pas un outil d'aide à la décision clinique.

## Fonctionnalités implémentées

| Périmètre |
| --- |
| Infrastructure locale, Landing, Bronze, Silver, quarantaine, versions de dossiers |
| Gold incrémental, agrégats, tableau de bord |
| Qualité, audit, catalogue et lignage table/colonne, y compris Gold |
| Démonstrations Delta et RGPD (sandbox) |

## Licence

Projet académique réalisé dans le cadre de l'I3 — Data Lakehouse. Le code est fourni pour usage académique. Les données FAERS restent soumises aux conditions d'utilisation de la FDA.

## Contexte académique

Projet réalisé dans le cadre de l'**I3 — Data Lakehouse**, par Mohamed Amine Salhi et Oussema Zghal.

---

<p align="center"><strong>MediGovern AI</strong></p>
