#!/bin/bash
set -euo pipefail

# Initialize PostgreSQL with multiple databases
psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" <<-EOSQL
    CREATE DATABASE artio_dr;
    GRANT ALL PRIVILEGES ON DATABASE artio_dr TO hive;
EOSQL