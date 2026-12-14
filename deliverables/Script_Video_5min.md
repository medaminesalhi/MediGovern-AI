# Script de la video de demonstration (5 minutes maximum)

Written for: les etudiants qui enregistrent la video. Les temps sont en minutes:secondes.

| Temps | Duree | Contenu a montrer | Ce qu'il faut dire |
|---|---|---|---|
| 0:00 - 0:20 | 20 s | Titre de la diapositive 1 | Nom du projet, equipe, sujet : pharmacovigilance FAERS 2026Q1-Q3. |
| 0:20 - 0:50 | 30 s | Diapositives 2 et 3 (objectifs, architecture) | Probleme : declarations brutes non exploitables. Solution : Landing, Bronze, Silver, Gold, gouvernance. |
| 0:50 - 2:10 | 80 s | Terminal : commandes `mg medigovern.ingestion.bronze` puis `mg medigovern.gold.build_all` (second lancement en SKIP) ; rapport `reports/silver_validation.json` | Montrer le lancement du pipeline sur donnees reelles, les volumes (15,56 M lignes, reconciliation 15 561 530 = 15 561 530), et le SKIP du second lancement (aucun changement). |
| 2:10 - 3:10 | 60 s | Diapositives 9 a 11 (scenarios 1 a 3) | Lire une question metier et le resultat : medicaments suspects, reactions, tendance mensuelle. Dire la limite : declaration n'est pas frequence. |
| 3:10 - 4:10 | 60 s | Terminal : `mg medigovern.delta_features.demo --root s3://lakehouse/sandbox/delta_features` ; diapositives 15 et 16 | Montrer MERGE, time travel, CHECK, puis RGPD : lignes avant/apres, lecture avant VACUUM et erreur apres VACUUM. Preciser que seule la zone sandbox/ est modifiee. |
| 4:10 - 4:45 | 35 s | Diapositive 18 (gouvernance) et dashboard Streamlit (http://localhost:8501) | Catalogue, lignage, registre d'effacement ; une requete du dashboard affichee. |
| 4:45 - 5:00 | 15 s | Diapositive 20 (conclusion) | Resultats principaux et points restants (modification reelle d'un lot, quarantaine sur donnees reelles, verification visuelle du dashboard). |

## Consignes

- Le temps total ne doit pas depasser 5:00. Repetition de la mesure: relire le script en chronometrant.
- Une seule prise de l'ecran terminal : preparer les commandes a l'avance (sans les taper en direct).
- Ne pas montrer le fichier `.env` ni la valeur du secret S3.
- Les chiffres cites doivent etre ceux de `reports/` ou de la diapositive correspondante.
- La video elle-meme n'est pas generee par l'assistant : elle doit etre enregistree par l'equipe (fichier attendu : Demonstration_MediGovern.mp4).
