# ITicket AI — commandes usuelles
COMPOSE = docker compose
GOV     = -f docker-compose.yml -f infra/openmetadata/docker-compose.governance.yml

.PHONY: init up down logs ps batch retrain smoke sim-data load-test test test-scala governance-up quality-docs clean

init:            ## Prépare les fichiers de configuration locaux (secrets hors Git)
	@test -f .env || cp .env.example .env
	@test -f infra/debezium/secrets.properties || cp infra/debezium/secrets.properties.example infra/debezium/secrets.properties
	@echo "Éditez .env et infra/debezium/secrets.properties (mots de passe identiques), puis : make up"

up: init         ## Construit et démarre toute la plateforme
	$(COMPOSE) up -d --build
	@echo "Streamlit http://localhost:8501 · Airflow http://localhost:8088 · MLflow http://localhost:5000 · Grafana http://localhost:3000"

down:            ## Arrête (les volumes sont conservés)
	$(COMPOSE) down

ps:
	$(COMPOSE) ps

logs:            ## Journaux du chemin streaming
	$(COMPOSE) logs -f --tail=100 spark-streaming gx-validator connect

batch:           ## Déclenche le DAG batch complet (Kaggle -> Gold)
	$(COMPOSE) exec airflow airflow dags unpause iticket_batch_pipeline
	$(COMPOSE) exec airflow airflow dags trigger iticket_batch_pipeline

smoke:           ## Recette automatique de bout en bout (après make up)
	./scripts/smoke_test.sh

retrain:
	$(COMPOSE) exec airflow airflow dags trigger iticket_retrain

sim-data:        ## Jeux de test simulés (séparés des données réelles)
	python3 scripts/generate_test_events.py --incidents 21500  --out data/test_events/sim_100k.csv
	python3 scripts/generate_test_events.py --incidents 215000 --out data/test_events/sim_1m.csv

load-test:       ## Test de charge du flux CDC + latence bout en bout
	$(COMPOSE) exec airflow sh -c 'python /opt/iticket/scripts/load_test.py \
	  --dsn "postgresql://$$ITICKET_PG_USER:$$ITICKET_PG_PASSWORD@postgres:5432/iticket" --tickets 300 --rate 10'

test:            ## Tests Python (GX, règles métier, MLOps, DAG)
	python3 -m pytest -q tests

test-scala:      ## Tests Scala (nécessite sbt)
	cd spark-jobs && sbt test

governance-up:   ## OpenMetadata + ingestion du catalogue et du lineage
	$(COMPOSE) $(GOV) up -d

quality-docs:    ## Copie locale des Data Docs Great Expectations
	$(COMPOSE) cp gx-validator:/lakehouse/quality/gx_project/gx/uncommitted/data_docs/local_site ./gx-data-docs
	@echo "Ouvrir gx-data-docs/index.html"

clean:           ## ⚠️ Supprime aussi les volumes (Lakehouse, Kafka, PostgreSQL)
	$(COMPOSE) down -v
