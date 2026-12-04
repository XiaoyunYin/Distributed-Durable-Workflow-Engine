BEGIN;

-- Apply with all lease-bearing writers stopped. An old binary can ignore the
-- nonce while a new owner holds a lease, so it must stay disconnected.
ALTER TABLE engine.partition_leases ADD COLUMN lease_nonce uuid;
ALTER TABLE engine.scheduler_wakeups ADD COLUMN claim_nonce uuid;
ALTER TABLE engine.lease_acquisitions ADD COLUMN lease_nonce uuid;
ALTER TABLE engine.k4_audit_queue ADD COLUMN lease_nonce uuid;
ALTER TABLE engine.k4_audit ADD COLUMN lease_nonce uuid;

UPDATE engine.partition_leases
SET owner_id = NULL, lease_nonce = NULL, lease_expires_at = NULL, updated_at = clock_timestamp()
WHERE owner_id IS NOT NULL;

UPDATE engine.scheduler_wakeups
SET state = CASE WHEN state = 'CLAIMED' THEN 'PENDING' ELSE state END,
    claim_owner = NULL, claim_epoch = NULL, claim_nonce = NULL, claim_expires_at = NULL
WHERE state = 'CLAIMED' OR claim_owner IS NOT NULL OR claim_epoch IS NOT NULL OR claim_expires_at IS NOT NULL;

ALTER TABLE engine.partition_leases ADD CONSTRAINT partition_lease_nonce_presence
    CHECK ((owner_id IS NULL) = (lease_nonce IS NULL));

ALTER TABLE engine.scheduler_wakeups ADD CONSTRAINT scheduler_wakeup_claim_identity
    CHECK (CASE WHEN state = 'CLAIMED' THEN
        claim_owner IS NOT NULL AND claim_epoch IS NOT NULL AND claim_epoch > 0
        AND claim_nonce IS NOT NULL AND claim_expires_at IS NOT NULL
    ELSE claim_owner IS NULL AND claim_epoch IS NULL AND claim_nonce IS NULL AND claim_expires_at IS NULL END);

CREATE OR REPLACE FUNCTION engine.k4_flush_audit() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    PERFORM pg_advisory_xact_lock(530004, 1);
    INSERT INTO engine.k4_audit
        (at, kind, partition_id, owner_id, epoch, session_id, pod_uid,
         container_id, transaction_id, transition_id, claim_identity, finalized_at, lease_nonce)
    VALUES (NEW.at, NEW.kind, NEW.partition_id, NEW.owner_id, NEW.epoch,
            NEW.session_id, NEW.pod_uid, NEW.container_id, NEW.transaction_id,
            NEW.transition_id, NEW.claim_identity, clock_timestamp(), NEW.lease_nonce);
    DELETE FROM engine.k4_audit_queue WHERE id = NEW.id;
    RETURN NULL;
END $$;

CREATE OR REPLACE FUNCTION engine.k4_history_audit() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    INSERT INTO engine.k4_audit_queue
        (at, kind, partition_id, owner_id, epoch, session_id, pod_uid,
         container_id, transition_id, lease_nonce)
    SELECT NEW.created_at, 'history', w.partition_id,
           CASE WHEN NEW.scheduler_epoch IS NULL THEN ''
                ELSE COALESCE(current_setting('durable.k4_owner', true), '') END,
           COALESCE(NEW.scheduler_epoch, 0),
           current_setting('durable.k4_session'), current_setting('durable.k4_pod_uid'),
           current_setting('durable.k4_container_id'), NEW.transition_id,
           CASE WHEN NEW.scheduler_epoch IS NOT NULL
                THEN NULLIF(current_setting('durable.k4_lease_nonce', true), '')::uuid END
    FROM engine.workflow_executions w WHERE w.workflow_id = NEW.workflow_id;
    RETURN NULL;
END $$;

-- Historical audit rows keep their original identity and schema marker.
CREATE OR REPLACE VIEW engine.k4_lease_audit AS
SELECT CASE WHEN lease_nonce IS NULL THEN 'dur053.k4-lease-audit.v1'::text
            ELSE 'dur053.k4-lease-audit.v2'::text END AS schema,
       event_order AS "order", at, kind, partition_id AS partition, owner_id AS owner,
       epoch, session_id AS session, transaction_id AS "transaction", lease_nonce
FROM engine.k4_audit WHERE kind IN ('acquire', 'release');
CREATE OR REPLACE VIEW engine.k4_history_order AS
SELECT transition_id, event_order AS "order", at, partition_id AS partition,
       owner_id AS owner, epoch, session_id AS session, transaction_id AS "transaction", lease_nonce
FROM engine.k4_audit WHERE kind = 'history';

-- The optional capture profile may be installed before or after this cutover.
CREATE FUNCTION engine.k6_capture_lease_nonce() RETURNS trigger
LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
BEGIN
    IF NEW.subject IN ('engine.partition_leases', 'engine.lease_acquisitions') THEN
        SELECT COALESCE(after_image->>'lease_nonce', before_image->>'lease_nonce')::uuid
        INTO NEW.lease_nonce FROM engine.k6_write_capture WHERE event_order = NEW.event_order;
    ELSE
        NEW.lease_nonce := NULLIF(current_setting('durable.k4_lease_nonce', true), '')::uuid;
    END IF;
    RETURN NEW;
END $$;

CREATE FUNCTION engine.k6_install_lease_nonce_capture() RETURNS void
LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    spec record;
BEGIN
    IF to_regclass('engine.k6_owner_write_transactions') IS NULL THEN
        RETURN;
    END IF;
    ALTER TABLE engine.k6_owner_write_transactions ADD COLUMN IF NOT EXISTS lease_nonce uuid;
    CREATE OR REPLACE TRIGGER k6_owner_lease_nonce BEFORE INSERT ON engine.k6_owner_write_transactions
        FOR EACH ROW WHEN (NEW.lease_nonce IS NULL) EXECUTE FUNCTION engine.k6_capture_lease_nonce();
    FOR spec IN SELECT * FROM (VALUES
        ('engine.partition_leases', 'partition_id', 'owner_id epoch lease_expires_at updated_at lease_nonce'),
        ('engine.lease_acquisitions', 'acquisition_id', 'owner_id epoch lease_nonce'),
        ('engine.scheduler_wakeups', 'wakeup_id', 'event_id state claim_owner claim_epoch claim_nonce')
    ) AS t(subject, keys, fields) LOOP
        EXECUTE format('CREATE OR REPLACE TRIGGER k6_capture_row AFTER INSERT OR UPDATE OR DELETE ON %s
            FOR EACH ROW WHEN (current_setting(''durable.k4_campaign'', true) = ''on''
                AND current_setting(''durable.k6_capture'', true) = ''on'')
            EXECUTE FUNCTION engine.k6_capture_row(%L, %L)', spec.subject, spec.keys, spec.fields);
    END LOOP;
END $$;
REVOKE ALL ON FUNCTION engine.k6_install_lease_nonce_capture() FROM PUBLIC;
SELECT engine.k6_install_lease_nonce_capture();

INSERT INTO engine.schema_migrations (version) VALUES (27);
COMMIT;
