#!/bin/sh
# Creates the engine database roles on first Postgres init.
# Local demo passwords come from the Compose environment. The bootstrap
# superuser (POSTGRES_USER) is not an application credential.
set -eu

case ${ENGINE_MIGRATOR_PASSWORD} in
  *\'*) echo "ENGINE_MIGRATOR_PASSWORD must not contain a single quote" >&2; exit 1 ;;
esac
case ${ENGINE_RUNTIME_PASSWORD} in
  *\'*) echo "ENGINE_RUNTIME_PASSWORD must not contain a single quote" >&2; exit 1 ;;
esac
case ${POSTGRES_DB} in
  *[!A-Za-z0-9_]*) echo "POSTGRES_DB must be a plain identifier" >&2; exit 1 ;;
esac

psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" <<EOF
CREATE ROLE workflow_migrator LOGIN PASSWORD '${ENGINE_MIGRATOR_PASSWORD}';
CREATE ROLE workflow_runtime LOGIN PASSWORD '${ENGINE_RUNTIME_PASSWORD}';
REVOKE CONNECT ON DATABASE ${POSTGRES_DB} FROM PUBLIC;
GRANT CONNECT ON DATABASE ${POSTGRES_DB} TO workflow_migrator, workflow_runtime;
EOF
