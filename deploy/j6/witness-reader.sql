-- Run as the fixture database administrator after applying migration 000059.
-- Provision LOGIN authentication separately via a mounted Secret.
BEGIN;
CREATE ROLE j6_witness NOLOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE
    NOINHERIT NOREPLICATION NOBYPASSRLS;
ALTER ROLE j6_witness SET default_transaction_read_only = on;
ALTER ROLE j6_witness SET statement_timeout = '2s';
GRANT USAGE ON SCHEMA engine TO j6_witness;
GRANT SELECT ON engine.workflow_executions, engine.node_instances,
    engine.activity_attempts, engine.outbox, engine.outbox_publications,
    engine.transition_history, engine.j6_claim_witnesses
    TO j6_witness;
COMMIT;
