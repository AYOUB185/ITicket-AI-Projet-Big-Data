# Guide de demarrage Windows - ITicket AI Lite

## Prerequis

- Docker Desktop avec WSL2
- Docker Compose v2
- PowerShell
- Git
- Connexion Internet pour construire les images
- 8 Go de RAM minimum pour une execution par phases

## 1. Configuration initiale

Depuis la racine du projet :

```powershell
Copy-Item .env.example .env
Copy-Item infra/debezium/secrets.properties.example infra/debezium/secrets.properties
```

Sur une installation existante, conserver les fichiers deja configures :
ne pas les remplacer.

Dans `.env`, remplacer toutes les valeurs `change_me_*` par des mots de passe uniques, notamment
`POSTGRES_PASSWORD`, `DEBEZIUM_PASSWORD`, `APP_ADMIN_PASSWORD` et `AIRFLOW_ADMIN_PASSWORD`.
Les secrets PostgreSQL et Debezium doivent correspondre aux valeurs de `infra/debezium/secrets.properties`.
Le DAG télécharge automatiquement le jeu officiel UCI #498 dans `data/raw/` au premier lancement batch.
Pour une installation hors ligne, déposer `incident_event_log.csv` dans ce dossier avant de lancer le DAG.

Le DAG `iticket_gold_refresh` recalcule et publie les tables Gold toutes les 15 minutes,
sans relancer l'entraînement ML du pipeline batch complet. Il doit être actif dans Airflow
pour maintenir les indicateurs Gold à jour.

## 2. Charger la configuration Lite

```powershell
. .\scripts\compose-lite.ps1

docker compose @afmon config --quiet
docker compose @mon config --quiet
```

## 3. Construction des images

Pour une installation neuve uniquement, construire Spark avant Airflow :

```powershell
docker compose @afmon build spark-master
docker compose @afmon build airflow
docker compose @afmon build gx-validator
docker compose @afmon build mlflow
docker compose @afmon build app
docker compose @afmon build iticket-exporter
```

Attendre la reussite de chaque construction.

## 4. Phase batch

```powershell
docker compose @afmon up -d postgres
docker compose @afmon ps postgres
```

Attendre que PostgreSQL soit healthy.

```powershell
docker compose @afmon up -d --no-build --no-deps pushgateway statsd-exporter mlflow
docker compose @afmon up -d --no-build --no-deps airflow
```

Ouvrir http://localhost:8088 et activer le DAG iticket_batch_pipeline.
Verifier si une execution planifiee a deja ete creee avant de declencher
une execution manuelle.

Attendre le resultat success avant de passer a la phase streaming.

## 5. Phase streaming

Arreter les services batch pour liberer la memoire :

```powershell
docker compose @afmon stop airflow mlflow
docker compose @mon up -d --no-build --no-deps kafka
```

Attendre Kafka healthy, puis demarrer Debezium :

```powershell
docker compose @mon up -d --no-build --no-deps connect
```

Sur une installation neuve, executer le service d'initialisation
du connecteur apres que Kafka Connect soit disponible :

```powershell
docker compose @mon up -d --no-deps connect-init
docker compose @mon logs connect-init
```

Verifier le connecteur sur :
http://localhost:8083/connectors/iticket-postgres-cdc/status

Puis demarrer le traitement et l'application :

```powershell
docker compose @mon up -d --no-build --no-deps spark-streaming gx-validator
docker compose @mon up -d --no-build --no-deps app
```

Application : http://localhost:8501

## 6. Monitoring

Demarrer les services progressivement :

```powershell
docker compose @mon up -d --no-build --no-deps pushgateway prometheus grafana
docker compose @mon up -d --no-build --no-deps kafka-exporter postgres-exporter
docker compose @mon up -d --no-build --no-deps iticket-exporter node-exporter
docker compose @mon up -d --no-build --no-deps cadvisor statsd-exporter
```

- Grafana : http://localhost:3000
- Prometheus : http://localhost:9090
- Spark Streaming : http://localhost:4040

## 7. Verification et arret

```powershell
docker compose @mon ps
docker stats --no-stream
```

Pour arreter les services sans supprimer les donnees :

```powershell
docker compose @mon stop
```

Ne jamais utiliser docker compose down -v si les donnees doivent
etre conservees.

## Limitations

La configuration Lite a ete validee par phases sur une installation
locale Windows. Une reconstruction exhaustive depuis un clone vierge
reste a verifier, notamment les permissions du volume Lakehouse
et l'initialisation du connecteur Debezium.

OpenMetadata necessite des ressources supplementaires et ne doit
pas etre demarre en meme temps que tous les services Lite.
