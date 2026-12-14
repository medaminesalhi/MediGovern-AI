# Script de la vidéo de démonstration (5 minutes maximum)

Fichier attendu : Demonstration_MediGovern.mp4. Les numéros de diapositives correspondent à MediGovern_AI_Presentation_v2.pptx.

| Temps | Affichage | Texte à dire |
|---|---|---|
| 0:00 - 0:20 | Diapositive 1 (titre, noms, sujet) | « MediGovern AI, réalisé par Mohamed Amine Salhi et Oussema Zghal. Pipeline d'analyse des déclarations d'effets indésirables de la FDA, trimestres 2026T1 à T3. » |
| 0:20 - 0:50 | Diapositive 2 (contexte et questions métier) | Le problème : des déclarations dupliquées et révisées, difficiles à exploiter. Lire deux ou trois questions métier. |
| 0:50 - 2:10 | Terminal : `mg medigovern.gold.build_all` (second lancement, sortie `[SKIP]`), puis `reports/silver_validation.json` | Le 3ᵉ trimestre est traité : 15 561 530 lignes Bronze, autant en Silver, aucune perte. Au second lancement, aucune partition n'est modifiée : les tables Gold sont ignorées. |
| 2:10 - 3:10 | Diapositive 8 (S1 : médicaments suspects) | « Quels médicaments sont le plus souvent déclarés comme suspects ? DUPIXENT arrive en tête avec 114 413 dossiers, près de quatre fois le second. » |
| 3:10 - 4:10 | Diapositive 14 (S7 : time travel), puis diapositive 16 (MERGE et démonstrations Lakehouse) | « Une mise à jour fusionne 15 lignes : 10 modifiées, 5 ajoutées. Le taux d'avertissement passe de 27,33 % à 22,58 %, et la version précédente reste consultable. » |
| 4:10 - 4:45 | Diapositive 18 (gouvernance), puis tableau de bord, vue Gouvernance (http://localhost:8501) | Catalogue de 26 tables, 101 métriques de qualité, lignage table et colonne. |
| 4:45 - 5:00 | Diapositive 5 (source FAERS et URL FDA) | « Données publiques de la FDA, trimestres 2026T1 à T3, téléchargées depuis le site officiel. » |

## Consignes

- Enregistrer en une seule prise, avec un chronomètre. Le total ne doit pas dépasser 5:00.
- Ne pas lancer la démonstration Delta en direct : la montrer à partir de `reports/delta_features_demo.json`, enregistré à l'avance.
- Préparer les commandes à l'avance.
- Ne pas afficher le fichier `.env` ni le secret S3.
