BEGIN;
DROP TABLE engine.j6_claim_witnesses;
DROP FUNCTION engine.j6_reject_claim_witness_rewrite();
DELETE FROM engine.schema_migrations WHERE version = 59;
COMMIT;
