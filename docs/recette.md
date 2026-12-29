# Plan de recette (cahier des charges §11)

| Test | Procédure | Critère de réussite |
|---|---|---|
| Ingestion batch | `make batch` ; consulter `data/raw/*.manifest.json` | Lot `uci-<sha12>` traçable (fichier, empreinte, lignes) dans Bronze |
| Ingestion CDC | Créer puis modifier un ticket dans Streamlit ; `kafka-console-consumer --topic iticket.public.tickets` | Événements `c` puis `u` visibles dans Kafka et dans `bronze/cdc_events` |
| Lakehouse | Lister `/lakehouse/{bronze,silver,gold}` | Trois couches Delta présentes (`_delta_log`) |
| GX — rejet | Exporter un lot (`python -m quality.replay_quarantine export`), mettre `priority=P9` sur une ligne, la réinjecter (`import`) | Ligne en `quarantine/rejected` avec le motif `PRIORITE_HORS_DOMAINE` ; run visible dans les Data Docs |
| Rapport avant/après | Streamlit → *Qualité & modèles* | Lignes, doublons exacts, taux de nulls, erreurs de type, rejets, conformité **mesurés** |
| Lambda — double chemin | Ticket créé pendant l'exécution du DAG | Présent une seule fois dans `fact_tickets` |
| Relance / doublon | `docker compose restart spark-streaming` ; republier un message Kafka | Aucun double comptage Gold (`require(dup == 0)` dans GoldBuild) |
| ML | MLflow → expérience `iticket-sla-risk` | Évalué sur test indépendant, comparé au baseline, décision tracée |
| SQL / cube | `SELECT * FROM gold.cube_tickets WHERE niveau_agregation = 15` | Total général = nombre de tickets consolidés |
| MLOps | Airflow → `iticket_batch_pipeline` | DAG vert ; échec simulé → métrique `iticket_airflow_task_failed` |
| BI | Streamlit *Tableau de bord* ; Grafana *ITicket AI — Supervision technique* | KPI Gold + métriques en direct |
| Gouvernance | `make governance-up` ; OpenMetadata | Catalogue PostgreSQL + Delta, lineage Bronze → Silver → Gold |
| Accès par rôle | Client ouvrant la file technicien | « Accès refusé pour ce rôle » |
| RGPD | Effacement d'un compte de test ; export anonymisé | Données remplacées ; export sans texte libre ni identifiant en clair |
| Charge | `make load-test` | Latence p50/p95 mesurée et reportée dans le rapport |

Tests automatisés : `make test` (pytest : GX, règles, MLOps, DAG) et `make test-scala` (ScalaTest : nettoyage,
règle de priorité, anonymisation, enveloppes Debezium).
