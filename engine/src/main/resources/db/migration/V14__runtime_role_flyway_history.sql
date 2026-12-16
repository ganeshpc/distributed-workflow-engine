-- Phase 22: workflow_runtime may read and write rows the migrator creates.
-- It must not own Flyway's history table. Default privileges are set by the
-- database bootstrap before Flyway runs (db/engine-privileges.sql), because
-- CREATE ROLE is the bootstrap superuser's job and those privileges have to
-- exist before tables are created. This migration only revokes the grant
-- those defaults leave on flyway_schema_history.
--
-- Tests that never create workflow_runtime skip the revoke. A laptop volume
-- created before this phase should be dropped (docker compose down -v).

DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'workflow_runtime') THEN
        EXECUTE 'REVOKE ALL PRIVILEGES ON TABLE flyway_schema_history FROM workflow_runtime';
    END IF;
END
$$;
