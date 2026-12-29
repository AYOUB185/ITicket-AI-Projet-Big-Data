# Fiche de proposition — ITicket AI (une page, à faire valider avant développement)

**Trinôme** : Yassine Benkassou · Aymen Abouzya · Ayoub Fariat — **Encadrant** : à compléter

**Problématique** — Comment exploiter le Big Data et le Machine Learning pour prioriser les incidents
informatiques, réduire les retards de prise en charge et améliorer le pilotage du support ?

**Données** — Historique réel : UCI #498 *Incident Management Process Enriched Event Log*, anonymisé depuis
ServiceNow ; 141 712 événements / 24 918 incidents. Licence CC BY 4.0, attribution à Amaral, Fantinato et Peres
(2018), DOI 10.24432/C57S4H. Flux : tickets créés dans l'application
Streamlit, capturés par CDC (Debezium). Jeux simulés séparés pour les tests de charge.

**Architecture** — Lambda (batch UCI + flux CDC) et Medallion Delta Lake (Bronze/Silver/Gold), réconciliation
idempotente en Gold.

**Technologies** — Scala/Spark 3.5 (batch, Structured Streaming, SQL, MLlib), Kafka + Debezium, Delta Lake,
Great Expectations, MLflow, Airflow, PostgreSQL, Streamlit (équivalent Superset proposé), Prometheus/Grafana,
OpenMetadata, Docker Compose.

**Cible ML** — Risque de dépassement de SLA à l'ouverture (binaire) ; priorité P1–P4 comparée à la règle
impact × urgence (promue seulement si elle la bat) ; catégorie NLP conditionnelle à un corpus réel annoté.
Métrique principale : F1 macro (objectif indicatif ≥ 0,85, à confirmer), rappel des incidents critiques.

**Livrables** — Dépôt Git (README, docker-compose, scripts), rapport 15–20 p., support 10–15 diapositives,
démonstration en direct, fiches de contribution individuelle.

**Points à valider** — sujet distinct des autres groupes ; répartition des rôles ; licence et disponibilité du
jeu ; cible ML et taxonomie ; SLA proposés ; équivalence Streamlit/Superset ; ressources locales ; calendrier
(la date de remise du 13/12/2026 étant passée, confirmer un report).
