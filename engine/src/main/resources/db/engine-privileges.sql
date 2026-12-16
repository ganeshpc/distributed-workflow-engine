-- Phase 22 privileges for the engine database.
--
-- Run as the bootstrap superuser after workflow_migrator and workflow_runtime
-- exist. Compose mounts this file into docker-entrypoint-initdb.d. The
-- privilege test runs the same file. Do not add a second copy.
--
-- ALTER DEFAULT PRIVILEGES applies to objects workflow_migrator creates after
-- this script, including tables from later Flyway versions. It does not grant
-- CREATE or DROP to workflow_runtime.

REVOKE CREATE ON SCHEMA public FROM PUBLIC;

GRANT USAGE, CREATE ON SCHEMA public TO workflow_migrator;
GRANT USAGE ON SCHEMA public TO workflow_runtime;

ALTER DEFAULT PRIVILEGES FOR ROLE workflow_migrator IN SCHEMA public
    GRANT SELECT, INSERT, UPDATE, DELETE ON TABLES TO workflow_runtime;

ALTER DEFAULT PRIVILEGES FOR ROLE workflow_migrator IN SCHEMA public
    GRANT USAGE, SELECT, UPDATE ON SEQUENCES TO workflow_runtime;

ALTER DEFAULT PRIVILEGES FOR ROLE workflow_migrator IN SCHEMA public
    GRANT EXECUTE ON FUNCTIONS TO workflow_runtime;
