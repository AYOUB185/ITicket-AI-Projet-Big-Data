#!/bin/sh
# Crée ou met à jour (idempotent) le connecteur Debezium une fois Kafka Connect prêt.
# PUT /connectors/<nom>/config crée le connecteur s'il n'existe pas.
set -e
URL="http://connect:8083"
NAME="iticket-postgres-cdc"
echo "Attente de Kafka Connect..."
until curl -sf "$URL/connectors" > /dev/null; do sleep 5; done
curl -sf -X PUT -H "Content-Type: application/json" \
     --data @/cfg/connector-config.json "$URL/connectors/$NAME/config"
echo
sleep 5
curl -s "$URL/connectors/$NAME/status"
echo
