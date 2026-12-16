-- Phase 22 privileges for the worker database.
--
-- Run as the bootstrap superuser after worker_migrator and worker_runtime
-- exist. Compose mounts this file into docker-entrypoint-initdb.d. The
-- worker privilege test runs the same file. Do not add a second copy.
-- This file is not a Flyway migration. Later worker migrations run as
-- worker_migrator and inherit these grants.

REVOKE CREATE ON SCHEMA public FROM PUBLIC;

GRANT USAGE, CREATE ON SCHEMA public TO worker_migrator;
GRANT USAGE ON SCHEMA public TO worker_runtime;

ALTER DEFAULT PRIVILEGES FOR ROLE worker_migrator IN SCHEMA public
    GRANT SELECT, INSERT, UPDATE, DELETE ON TABLES TO worker_runtime;

ALTER DEFAULT PRIVILEGES FOR ROLE worker_migrator IN SCHEMA public
    GRANT USAGE, SELECT, UPDATE ON SEQUENCES TO worker_runtime;

ALTER DEFAULT PRIVILEGES FOR ROLE worker_migrator IN SCHEMA public
    GRANT EXECUTE ON FUNCTIONS TO worker_runtime;
