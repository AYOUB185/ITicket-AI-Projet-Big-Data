-- =====================================================================
-- ITicket AI — schéma opérationnel (source du flux CDC)
-- =====================================================================

-- ---------------------------------------------------------------- Référentiels
CREATE TABLE ref_category (
    code        TEXT PRIMARY KEY,
    label       TEXT NOT NULL
);
INSERT INTO ref_category VALUES
  ('MATERIEL','Matériel'), ('LOGICIEL','Logiciel'), ('SYSTEME','Système'),
  ('RESEAU','Réseau'), ('SECURITE','Sécurité'), ('COMPTES_ACCES','Comptes et accès'),
  ('AUTRE','Autre');

CREATE TABLE ref_priority (
    code         TEXT PRIMARY KEY,           -- P1..P4
    label        TEXT NOT NULL,
    sla_minutes  INTEGER NOT NULL            -- objectif PROPOSÉ (à valider), pas un engagement
);
INSERT INTO ref_priority VALUES
  ('P1','Critique',15), ('P2','Urgent',60), ('P3','Normal',480), ('P4','Faible',2880);

-- ---------------------------------------------------------------- Utilisateurs (RBAC)
CREATE TABLE app_users (
    id            BIGSERIAL PRIMARY KEY,
    email         TEXT NOT NULL UNIQUE,
    full_name     TEXT NOT NULL,
    password_hash TEXT NOT NULL,                 -- bcrypt, jamais en clair
    role          TEXT NOT NULL CHECK (role IN ('client','technicien','admin')),
    team          TEXT,
    active        BOOLEAN NOT NULL DEFAULT TRUE,
    created_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    erased_at     TIMESTAMPTZ                    -- RGPD : effacement / anonymisation
);

-- ---------------------------------------------------------------- Tickets (table publiée CDC)
CREATE TABLE tickets (
    id                 BIGSERIAL PRIMARY KEY,
    client_id          BIGINT NOT NULL REFERENCES app_users(id),
    title              TEXT NOT NULL CHECK (length(title) BETWEEN 3 AND 200),
    description        TEXT NOT NULL,
    declared_category  TEXT REFERENCES ref_category(code),
    impact             SMALLINT NOT NULL CHECK (impact BETWEEN 1 AND 3),   -- 1 = élevé
    urgency            SMALLINT NOT NULL CHECK (urgency BETWEEN 1 AND 3),  -- 1 = élevée
    declared_critical  BOOLEAN NOT NULL DEFAULT FALSE,
    rule_priority      TEXT REFERENCES ref_priority(code),   -- règle impact × urgence
    status             TEXT NOT NULL DEFAULT 'CREE' CHECK (status IN
                       ('CREE','EN_ATTENTE_CLASSIFICATION','CLASSIFIE','AFFECTE',
                        'EN_COURS','RESOLU','FERME','REOUVERT')),
    -- Valeurs validées par le technicien : PRIORITAIRES sur les prédictions
    category_validated TEXT REFERENCES ref_category(code),
    priority_validated TEXT REFERENCES ref_priority(code),
    validated_by       BIGINT REFERENCES app_users(id),
    validated_at       TIMESTAMPTZ,
    assigned_to        BIGINT REFERENCES app_users(id),
    assignment_group   TEXT,
    resolution_note    TEXT,
    reopen_count       INTEGER NOT NULL DEFAULT 0,
    is_simulated       BOOLEAN NOT NULL DEFAULT FALSE,   -- jeux de test séparés des données réelles
    created_at         TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at         TIMESTAMPTZ NOT NULL DEFAULT now(),
    resolved_at        TIMESTAMPTZ,
    closed_at          TIMESTAMPTZ,
    row_version        BIGINT NOT NULL DEFAULT 1
);
CREATE INDEX ix_tickets_status   ON tickets(status);
CREATE INDEX ix_tickets_client   ON tickets(client_id);
CREATE INDEX ix_tickets_assigned ON tickets(assigned_to);
-- Valeurs "before" complètes dans les UPDATE/DELETE Debezium
ALTER TABLE tickets REPLICA IDENTITY FULL;

-- Historique des interventions (audit des corrections) — publié CDC
CREATE TABLE ticket_events (
    id          BIGSERIAL PRIMARY KEY,
    ticket_id   BIGINT NOT NULL REFERENCES tickets(id) ON DELETE CASCADE,
    actor_id    BIGINT REFERENCES app_users(id),
    event_type  TEXT NOT NULL,     -- CREATION, VALIDATION, CORRECTION, AFFECTATION, STATUT, COMMENTAIRE
    old_value   TEXT,
    new_value   TEXT,
    comment     TEXT,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX ix_events_ticket ON ticket_events(ticket_id);

-- ---------------------------------------------------------------- Prédictions
-- Table SÉPARÉE et NON publiée : écrite par Spark, elle ne redéclenche pas le CDC (pas de boucle).
CREATE TABLE ticket_predictions (
    ticket_id            BIGINT NOT NULL REFERENCES tickets(id) ON DELETE CASCADE,
    model_name           TEXT NOT NULL,
    model_version        TEXT NOT NULL,
    predicted_priority   TEXT,
    predicted_sla_risk   DOUBLE PRECISION,
    predicted_category   TEXT,
    confidence           DOUBLE PRECISION,
    low_confidence       BOOLEAN NOT NULL DEFAULT FALSE,
    source_row_version   BIGINT,
    predicted_at         TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (ticket_id, model_name)
);

-- ---------------------------------------------------------------- Triggers
CREATE OR REPLACE FUNCTION trg_tickets_before() RETURNS trigger AS $$
BEGIN
  -- Règle métier impact × urgence (matrice ITIL 3x3 -> P1..P4)
  NEW.rule_priority := CASE NEW.impact + NEW.urgency
                         WHEN 2 THEN 'P1' WHEN 3 THEN 'P2' WHEN 4 THEN 'P3' ELSE 'P4' END;
  IF NEW.declared_critical THEN NEW.rule_priority := 'P1'; END IF;
  IF TG_OP = 'UPDATE' THEN
    NEW.updated_at  := now();
    NEW.row_version := OLD.row_version + 1;
    IF NEW.status = 'REOUVERT' AND OLD.status <> 'REOUVERT' THEN
      NEW.reopen_count := OLD.reopen_count + 1;
      NEW.resolved_at  := NULL;
      NEW.closed_at    := NULL;
    END IF;
    IF NEW.status = 'RESOLU' AND OLD.status <> 'RESOLU' THEN NEW.resolved_at := now(); END IF;
    IF NEW.status = 'FERME'  AND OLD.status <> 'FERME'  THEN NEW.closed_at   := now(); END IF;
  END IF;
  RETURN NEW;
END $$ LANGUAGE plpgsql;

CREATE TRIGGER tickets_before BEFORE INSERT OR UPDATE ON tickets
  FOR EACH ROW EXECUTE FUNCTION trg_tickets_before();


-- ---------------------------------------------------------------- File de traitement (lecture app)
-- Priorité effective : validation humaine > prédiction > règle. Lit les tables opérationnelles :
-- un incident déclaré critique reste visible même si le pipeline Big Data est indisponible.
CREATE VIEW v_ticket_queue AS
SELECT t.*,
       pp.predicted_priority, pp.confidence AS priority_confidence, pp.model_name AS priority_model,
       pp.model_version AS priority_model_version, pp.low_confidence AS priority_low_confidence,
       pp.predicted_at,
       ps.predicted_sla_risk, ps.model_version AS sla_model_version, ps.low_confidence AS sla_low_confidence,
       pc.predicted_category, pc.confidence AS category_confidence, pc.low_confidence AS category_low_confidence,
       COALESCE(t.priority_validated, pp.predicted_priority, t.rule_priority) AS priority_effective,
       CASE WHEN t.priority_validated IS NOT NULL THEN 'VALIDEE'
            WHEN pp.predicted_priority IS NOT NULL THEN 'PREDITE' ELSE 'REGLE' END AS priority_origin,
       COALESCE(t.category_validated, t.declared_category, pc.predicted_category) AS category_effective,
       c.full_name AS client_name, a.full_name AS assignee_name,
       rp.sla_minutes,
       EXTRACT(EPOCH FROM (now() - t.created_at)) / 60.0 AS age_minutes
FROM tickets t
LEFT JOIN LATERAL (SELECT * FROM ticket_predictions p WHERE p.ticket_id = t.id
                   AND p.predicted_priority IS NOT NULL ORDER BY p.predicted_at DESC LIMIT 1) pp ON TRUE
LEFT JOIN LATERAL (SELECT * FROM ticket_predictions p WHERE p.ticket_id = t.id
                   AND p.model_name = 'iticket-sla-risk' ORDER BY p.predicted_at DESC LIMIT 1) ps ON TRUE
LEFT JOIN LATERAL (SELECT * FROM ticket_predictions p WHERE p.ticket_id = t.id
                   AND p.predicted_category IS NOT NULL ORDER BY p.predicted_at DESC LIMIT 1) pc ON TRUE
LEFT JOIN app_users c ON c.id = t.client_id
LEFT JOIN app_users a ON a.id = t.assigned_to
LEFT JOIN ref_priority rp ON rp.code = COALESCE(t.priority_validated, pp.predicted_priority, t.rule_priority);

-- ---------------------------------------------------------------- Gold publié (lecture Streamlit/Grafana)
CREATE SCHEMA IF NOT EXISTS gold;
-- Les tables gold.* sont (ré)écrites par Spark (JDBC, overwrite + truncate).

-- ---------------------------------------------------------------- Droits
CREATE PUBLICATION iticket_pub FOR TABLE public.tickets, public.ticket_events;
-- Les GRANT par rôle sont dans 02-grants.sh (noms de rôles issus du .env).
