# ITicket AI — Analyse intelligente des tickets informatiques

Plateforme décisionnelle Big Data de bout en bout (EMSI Casablanca · Processus Décisionnel Big Data · 2026-2027) :
acquisition du jeu d'incidents UCI #498 (licence CC BY 4.0), traitement distribué **batch et temps réel** (architecture **Lambda**),
Lakehouse **Delta Lake** Bronze/Silver/Gold, qualité **Great Expectations**, modèles **Spark MLlib** suivis dans
**MLflow**, orchestration **Airflow**, restitution **Streamlit** + supervision **Prometheus/Grafana**, gouvernance
**OpenMetadata**.

Trinôme : Yassine Benkassou · Aymen Abouzya · Ayoub Fariat — realisation basee sur le cahier des charges V2.0.

---

## Architecture

```mermaid
flowchart LR
  subgraph Sources
    K[UCI CSV<br/>Incident Management #498]:::src
    APP[Streamlit<br/>clients · techniciens]:::src --> PG[(PostgreSQL)]
  end
  PG -- WAL --> DBZ[Debezium<br/>Kafka Connect] --> KF[(Kafka)]
  subgraph Batch["Chemin batch (Airflow)"]
    K --> BB[Bronze batch] --> CB[Candidats Silver<br/>Cleaning.scala]
  end
  subgraph Speed["Chemin streaming (service continu)"]
    KF --> BS[Bronze stream<br/>Q1] --> CS[Candidats Silver<br/>Q2 · Cleaning.scala]
  end
  CB & CS --> GX{Great Expectations}
  GX -- conformes --> ST[Stage admis] --> SV[(Silver<br/>events · current)]
  GX -- rejets --> Q[(Quarantaine)]
  SV --> ML[MLlib + MLflow<br/>promotion conditionnelle]
  SV --> G[(Gold<br/>étoile · cube · KPI)]
  ML -- champion --> PR[Prédictions] --> PG
  G --> PG
  PG --> APP
  classDef src fill:#eef,stroke:#88a
```

Une seule implémentation des règles de nettoyage (`common/Cleaning.scala`) sert les deux chemins. La couche Gold
réconcilie batch et streaming sur la clé métier `(source, incident_id)` : **un ticket n'est jamais compté deux fois**.
Détails et choix : [`docs/architecture.md`](docs/architecture.md).

## Démarrage rapide

Prérequis : Docker + Docker Compose v2, **12 à 16 Go de RAM** (OpenMetadata en plus : ~6 Go), 4 cœurs conseillés.
Sous Windows, utiliser le [guide PowerShell Lite](docs/demarrage_windows_lite.md) ; les commandes `make` ci-dessous
concernent les environnements Linux/macOS.

```bash
make init                      # crée .env et infra/debezium/secrets.properties (à éditer : mots de passe)
make up                        # construit les images (compilation Scala + tests) et démarre la plateforme
make batch                     # DAG complet : UCI → Bronze → GX → Silver → MLlib/MLflow → Gold → KPI
make smoke                     # recette automatique de bout en bout (CDC, Kafka, Delta, prédiction, doublons)
```

| Service | URL |
|---|---|
| Application Streamlit (métier) | http://localhost:8501 |
| Airflow | http://localhost:8088 |
| MLflow | http://localhost:5000 |
| Grafana (supervision technique) | http://localhost:3000 |
| Prometheus | http://localhost:9090 |
| Spark Master / Streaming UI | http://localhost:8080 · http://localhost:4040 |
| Kafka Connect (état Debezium) | http://localhost:8083/connectors/iticket-postgres-cdc/status |
| OpenMetadata (`make governance-up`) | http://localhost:8585 |

Le compte administrateur Streamlit est créé au premier démarrage avec `APP_ADMIN_EMAIL` / `APP_ADMIN_PASSWORD`.
Les comptes client s'inscrivent sur l'écran de connexion ; les comptes techniciens se créent depuis **Administration**.
L'administrateur peut activer/désactiver un compte et lui attribuer un nouveau mot de passe depuis ce même écran.

## Démonstration en direct (de l'ingestion au dashboard)

1. **Batch** : `make batch`, suivre le DAG dans Airflow ; ouvrir les Data Docs GX (`make quality-docs`) et le
   rapport avant/après dans Streamlit → *Qualité & modèles*.
2. **MLflow** : comparer les runs, voir la décision de promotion (tag `decision`) et l'alias `champion`.
3. **Streaming** : se connecter en client, créer un ticket → en quelques secondes il passe en *Classifié* avec une
   priorité proposée, un score de confiance et la version du modèle (Debezium → Kafka → Spark → GX → prédiction).
4. **Validation humaine** : en technicien, corriger la priorité → la correction prime sur la prédiction et alimente
   le KPI « corrections / prédictions revues ».
5. **Fiabilité** : `docker compose restart spark-streaming` pendant des créations → aucun doublon en Gold
   (checkpoints + MERGE idempotent).
6. **Grafana** : débit Kafka, retard consommateur, latence des micro-lots, taux de rejet GX, état des jobs.
7. **Charge** : `make load-test` (latence bout en bout p50/p95 mesurée, tickets marqués simulés).

## Structure du dépôt

```
spark-jobs/        Jobs Scala (sbt) : batch/ streaming/ ml/ gold/ common/ + tests ScalaTest
quality/           Great Expectations (validation, quarantaine, rejeu) — Python
airflow/dags/      DAG batch, réentraînement conditionnel, surveillance du streaming
mlops/             Suivi MLflow + registre + promotion/rollback ; image du serveur MLflow
app/               Application Streamlit (RBAC client / technicien / admin)
infra/             PostgreSQL (schéma, rôles), Debezium, Spark, Airflow, Prometheus, Grafana, OpenMetadata
monitoring/        Exporter Prometheus maison (Debezium, fraîcheur, disponibilité)
scripts/           Acquisition UCI, jeux simulés, recette bout en bout (smoke_test.sh), charge, benchmark
data/reference/    Mapping des catégories (vide tant que non validé : aucune correspondance inventée)
docs/              Architecture, RGPD, recette, fiche de proposition, contribution individuelle
tests/             Tests Python (pytest)
```

## Conformité au cahier des charges

| Volet imposé | Réalisation |
|---|---|
| Ingestion en flux | Debezium (pgoutput, publication `iticket_pub`) + Kafka Connect → Spark Structured Streaming |
| Lakehouse et qualité | Delta Lake Bronze/Silver/Gold + quarantaine ; Great Expectations (batch et micro-lots), Data Docs |
| Analytics et ML | Modèle en étoile, `CUBE`/`ROLLUP` Spark SQL, KPI ; MLlib (régression logistique, Random Forest), baseline, F1 macro |
| MLOps | DAG Airflow (retries, notifications), MLflow (runs, registre, alias `champion`, rollback) |
| Restitution | Streamlit (formulaires, file triée, correction, admin, Plotly) + Grafana distinct (métriques en direct) |
| Gouvernance | OpenMetadata (PostgreSQL + tables Delta + lineage via API), RBAC, bcrypt, pseudonymisation, RGPD |
| Architecture | Lambda + Medallion ; réconciliation idempotente ; reprise par checkpoints |

## Resultats de validation sur donnees reelles

Environnement de validation : Windows 10, Docker Desktop,
WSL2, Spark 3.5.3, Airflow 2.10.3 et configuration Lite.

### Pipeline batch

- Dataset UCI #498 : 141 712 evenements.
- Lot historique du premier run : `kaggle-fd184bbfd623` (identifiant conservé par Airflow ; les nouveaux lots ont le préfixe `uci-`).
- Great Expectations : 141 707 lignes admises et 5 rejetees.
- Conformite : 99,9965 %.
- DAG Airflow : 18 taches sur 18 executees avec succes.
- Duree du batch : 20 minutes et 58 secondes.
- Gold : 24 918 tickets consolides lors du batch valide.

### Machine Learning

- Risque SLA common : F1 macro = 0,4867.
- Baseline SLA : F1 macro = 0,4270.
- Risque SLA full (Random Forest) : F1 macro = 0,5619.
- Couverture SLA full : 75,42 %.
- Champion full enregistre dans MLflow, non servi en production.
- Priorite : maintien de la regle metier.

### Streaming et fiabilite

- CDC PostgreSQL, Debezium et Kafka testes.
- Trois requetes Spark Structured Streaming detectees.
- Classification et publication de predictions testees.
- Reprise par checkpoints et correction de l'idempotence GX testees.
- Aucun doublon detecte lors des controles effectues.

### Monitoring

- Prometheus, Grafana et exporters operationnels.
- cAdvisor 0.56.2 compatible avec Docker 29.
- Metriques Great Expectations et Airflow collectees.
- Six scenarios de declenchement des alertes testes avec promtool.
- Echec volontaire Airflow et retour automatique a zero valides.
- Fonctions du Watchdog Lite testees avec succes.

### Points restant a valider

- Deploiement reel OpenMetadata et lineage.
- Campagne complete des tests de charge.
- DAG de reentrainement et Watchdog planifie.
- Mesure precise du retard consommateur Kafka.
- Recette finale exhaustive des roles et scenarios RGPD.
- Validation du mapping des categories.

La configuration Lite permet une execution par phases sur une
machine disposant de 8 Go de RAM. Les services batch et streaming
ne doivent pas etre demarres simultanement sans verifier les
ressources disponibles.

## Limites connues (à discuter dans le rapport)

- Le jeu UCI n'a **pas de texte libre** : le classifieur NLP de catégorie est conditionnel (`ITICKET_NLP_CORPUS`).
  En attendant, la catégorie des tickets de l'application est **proposée par mots-clés** (`CategoryRules.scala`,
  règle explicable avec score de confiance), toujours validée par le technicien.
- Le modèle **servi** est entraîné uniquement sur les variables présentes à la fois dans UCI et dans les tickets
  de l'application (`--features common`) ; un second run `--features full` (toutes les variables historiques) sert
  de comparaison dans MLflow (`iticket-sla-risk-full`) et n'est pas servi.
- Dans ce jeu, la priorité est presque entièrement déterminée par impact × urgence : le modèle de priorité n'est
  promu que s'il bat la règle ; sinon la **règle métier** s'applique et la vraie cible ML est le **risque SLA**.
- Les catégories historiques sont anonymisées (`Category N`) : elles restent `NON_MAPPE` tant que le mapping n'est
  pas validé dans `data/reference/category_mapping.csv`.
- Les SLA P1–P4 sont des **propositions** ; pour UCI, le respect SLA vient du champ historique `made_sla`.
- Ressources locales : un seul worker Spark ; la latence et le débit doivent être mesurés et documentés.

## Installation Windows - 8 Go de RAM

Consulter le [guide de demarrage Windows Lite](docs/demarrage_windows_lite.md)
pour construire les images et executer les services par phases.

