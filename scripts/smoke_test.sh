#!/usr/bin/env bash
# =====================================================================
# Recette automatique APRÈS `make up` : vérifie la chaîne réelle de bout en bout
# (PostgreSQL -> Debezium -> Kafka -> Spark Streaming -> GX -> Delta -> prédiction -> Gold).
# Usage : ./scripts/smoke_test.sh        (≈ 2 à 3 minutes)
# =====================================================================
set -uo pipefail
cd "$(dirname "$0")/.."
set -a; source .env; set +a
DC="docker compose"
PASS=0; FAIL=0
ok()   { echo "  ✅ $1"; PASS=$((PASS+1)); }
ko()   { echo "  ❌ $1"; FAIL=$((FAIL+1)); }
psqlq(){ $DC exec -T postgres psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -tAc "$1"; }

echo "1. Services HTTP"
for s in "Streamlit http://localhost:8501/_stcore/health" "Airflow http://localhost:8088/health" \
         "MLflow http://localhost:5000/health" "Grafana http://localhost:3000/api/health" \
         "Prometheus http://localhost:9090/-/ready" "Spark http://localhost:8080" "KafkaConnect http://localhost:8083"; do
  set -- $s
  curl -sf -o /dev/null --max-time 5 "$2" && ok "$1 répond" || ko "$1 ne répond pas ($2)"
done

echo "2. CDC Debezium"
st=$(curl -s http://localhost:8083/connectors/iticket-postgres-cdc/status)
echo "$st" | grep -q '"state":"RUNNING"' && ok "connecteur RUNNING" || ko "connecteur non RUNNING : $st"
psqlq "SELECT count(*) FROM pg_replication_slots WHERE slot_name='iticket_slot' AND active" | grep -q 1 \
  && ok "slot de réplication actif" || ko "slot iticket_slot inactif"

echo "3. Création d'un ticket de test (marqué simulé)"
psqlq "INSERT INTO app_users(email, full_name, password_hash, role) VALUES ('smoke@test.local','Smoke test','x','client') ON CONFLICT (email) DO NOTHING" >/dev/null
TID=$(psqlq "INSERT INTO tickets(client_id,title,description,impact,urgency,is_simulated,status)
             SELECT id,'[SMOKE] VPN déconnecté','Le VPN coupe la connexion internet',2,1,TRUE,'EN_ATTENTE_CLASSIFICATION'
             FROM app_users WHERE email='smoke@test.local' RETURNING id" | head -1 | tr -d '[:space:]')
[ -n "$TID" ] && ok "ticket #$TID créé" || { ko "insertion impossible"; exit 1; }

echo "4. Message dans Kafka"
sleep 5
$DC exec -T kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 \
   --topic iticket.public.tickets --from-beginning --timeout-ms 15000 2>/dev/null | grep -q "SMOKE" \
  && ok "événement CDC présent dans le topic iticket.public.tickets" || ko "aucun événement CDC dans Kafka"

echo "5. Prédiction de bout en bout (max 180 s)"
T0=$(date +%s); GOT=0
while [ $(( $(date +%s) - T0 )) -lt 180 ]; do
  n=$(psqlq "SELECT count(*) FROM ticket_predictions WHERE ticket_id=$TID" | tr -d '[:space:]')
  [ "${n:-0}" -gt 0 ] && { GOT=1; break; }; sleep 5
done
if [ $GOT = 1 ]; then
  ok "prédiction reçue en $(( $(date +%s) - T0 )) s (latence bout en bout, à reporter)"
  psqlq "SELECT model_name||' v'||model_version||' -> '||coalesce(predicted_priority, predicted_category, round(predicted_sla_risk::numeric,2)::text)
         FROM ticket_predictions WHERE ticket_id=$TID" | sed 's/^/     /'
  psqlq "SELECT status FROM tickets WHERE id=$TID" | grep -q CLASSIFIE && ok "ticket passé au statut CLASSIFIE" || ko "statut non mis à jour"
else
  ko "pas de prédiction : voir 'make logs' (spark-streaming, gx-validator, connect)"
fi

echo "6. Lakehouse Delta"
for t in bronze/cdc_events silver/_candidates silver/ticket_events silver/tickets_current gold/fact_tickets; do
  $DC exec -T spark-master test -d "/lakehouse/$t/_delta_log" && ok "table Delta $t" || ko "table Delta $t absente"
done

echo "7. Réconciliation Gold : aucun ticket compté deux fois"
res=$($DC exec -T spark-master /opt/spark/bin/spark-sql --master local[1] -S -e \
  "SELECT count(*) - count(DISTINCT ticket_key) FROM delta.\`/lakehouse/gold/fact_tickets\`" 2>/dev/null | tail -1 | tr -d '[:space:]')
[ "$res" = "0" ] && ok "0 doublon dans gold/fact_tickets" || ko "doublons ou lecture impossible : '$res'"

echo "8. Rejeu idempotent (redémarrage du streaming)"
before=$($DC exec -T spark-master /opt/spark/bin/spark-sql --master local[1] -S -e \
  "SELECT count(*) FROM delta.\`/lakehouse/silver/ticket_events\` WHERE source='STREAMLIT'" 2>/dev/null | tail -1 | tr -d '[:space:]')
$DC restart spark-streaming >/dev/null 2>&1; sleep 60
after=$($DC exec -T spark-master /opt/spark/bin/spark-sql --master local[1] -S -e \
  "SELECT count(*) FROM delta.\`/lakehouse/silver/ticket_events\` WHERE source='STREAMLIT'" 2>/dev/null | tail -1 | tr -d '[:space:]')
[ -n "$before" ] && [ "$before" = "$after" ] && ok "Silver inchangé après redémarrage ($after événements)" \
  || ko "Silver a changé après redémarrage ($before -> $after) ou lecture impossible"

echo "9. Nettoyage du ticket de test"
psqlq "DELETE FROM tickets WHERE id=$TID" >/dev/null && ok "ticket #$TID supprimé (le DELETE passe aussi par le CDC)"

echo; echo "Résultat : $PASS réussis, $FAIL échoués"
[ $FAIL -eq 0 ]
