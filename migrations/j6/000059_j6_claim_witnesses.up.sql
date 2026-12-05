BEGIN;

CREATE TABLE engine.j6_claim_witnesses (
    workflow_id text NOT NULL CHECK (workflow_id <> ''),
    node_id text NOT NULL CHECK (node_id <> ''),
    iteration integer NOT NULL CHECK (iteration >= 0),
    attempt_number bigint NOT NULL CHECK (attempt_number > 0),
    claim_request_id text NOT NULL UNIQUE CHECK (claim_request_id <> ''),
    claim_token_sha256 bytea NOT NULL CHECK (octet_length(claim_token_sha256) = 32),
    worker_id text NOT NULL CHECK (worker_id <> ''),
    lower_bound timestamptz NOT NULL,
    PRIMARY KEY (workflow_id, node_id, iteration, attempt_number)
);

CREATE FUNCTION engine.j6_reject_claim_witness_rewrite()
RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'J6 claim witnesses are immutable' USING ERRCODE = '55000';
END;
$$;

CREATE TRIGGER j6_claim_witnesses_are_immutable
    BEFORE UPDATE OR DELETE OR TRUNCATE ON engine.j6_claim_witnesses
    FOR EACH STATEMENT EXECUTE FUNCTION engine.j6_reject_claim_witness_rewrite();

INSERT INTO engine.schema_migrations (version) VALUES (59);
COMMIT;
