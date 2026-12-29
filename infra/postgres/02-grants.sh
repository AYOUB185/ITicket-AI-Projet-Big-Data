#!/bin/bash
# Droits minimaux par rôle (exécuté après 01-schema.sql).
set -euo pipefail
psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" <<-EOSQL
  GRANT CONNECT ON DATABASE ${POSTGRES_DB} TO ${DEBEZIUM_USER}, ${READER_USER};
  GRANT USAGE ON SCHEMA public TO ${DEBEZIUM_USER};
  GRANT SELECT ON public.tickets, public.ticket_events TO ${DEBEZIUM_USER};

  GRANT USAGE ON SCHEMA public, gold TO ${READER_USER};
  GRANT SELECT ON public.ref_category, public.ref_priority TO ${READER_USER};
  ALTER DEFAULT PRIVILEGES IN SCHEMA gold GRANT SELECT ON TABLES TO ${READER_USER};
EOSQL
