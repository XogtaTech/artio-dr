#!/usr/bin/env bash
#
# Provisions the two Hive Metastores. Run once before starting them.
#
# Two things here are not obvious:
#
# 1. Postgres 15 negotiates SCRAM-SHA-256, and the JDBC driver shipped in
#    apache/hive 3.1.3 predates SCRAM support — the metastore dies with
#    "authentication type 10 is not supported". The user is switched to md5.
#
# 2. `schematool -initSchema` intermittently core-dumps the JVM under amd64
#    emulation on Apple Silicon (apache/hive publishes no arm64 image). It is
#    run once for the DR metastore and the resulting schema is cloned into the
#    primary database, which is deterministic and far quicker. The compose file
#    then sets IS_RESUME=true so neither container re-runs it.
#
#    Cloning carries the source's DBS rows, so the primary's warehouse root is
#    repointed afterwards — otherwise the primary metastore hands out
#    hdfs://dr-nn paths and every table lands on the wrong cluster.
set -euo pipefail

PG=artio-test-pg
psql() { docker exec "$PG" psql -U hive "$@"; }

echo "==> Postgres auth: SCRAM -> md5 for the Hive JDBC driver"
docker exec "$PG" bash -c "sed -i 's/scram-sha-256/md5/g' /var/lib/postgresql/data/pg_hba.conf"
psql -d postgres -qc "SET password_encryption='md5'; ALTER USER hive WITH PASSWORD 'hive123';"
psql -d postgres -qc "SELECT pg_reload_conf();" > /dev/null

echo "==> creating metastore databases"
for db in metastore_primary metastore_dr; do
  psql -d postgres -qc "CREATE DATABASE $db;" 2>/dev/null || echo "    $db exists"
done

have_schema() {
  [ "$(psql -tAd "$1" -c "SELECT count(*) FROM information_schema.tables WHERE table_schema='public';" 2>/dev/null || echo 0)" -gt 50 ]
}

if have_schema metastore_dr; then
  echo "==> DR schema already present"
else
  echo "==> initialising the DR schema from Hive's own SQL (no JVM)"
  # schematool is not used. It fails here twice over: it connects as the
  # Derby default user APP unless the JDO credentials are passed, and Postgres
  # then offers SCRAM for that unknown role whatever pg_hba says; and once
  # that is fixed the JVM core-dumps under amd64 emulation. Hive ships the
  # schema as plain SQL, which psql applies in seconds and deterministically.
  tmp=$(mktemp -d)
  cid=$(docker create --entrypoint /bin/true apache/hive:3.1.3)
  docker cp "$cid:/opt/hive/scripts/metastore/upgrade/postgres/." "$tmp" >/dev/null
  docker rm -f "$cid" >/dev/null
  docker cp "$tmp" "$PG":/tmp/pgschema >/dev/null
  rm -rf "$tmp"
  docker exec -w /tmp/pgschema "$PG" \
    psql -U hive -d metastore_dr -q -v ON_ERROR_STOP=1 -f hive-schema-3.1.0.postgres.sql \
    || { echo "    schema apply failed"; exit 1; }
fi

if have_schema metastore_primary; then
  echo "==> primary schema already present"
else
  echo "==> cloning the schema into metastore_primary"
  docker exec "$PG" bash -c 'pg_dump -U hive -d metastore_dr | psql -q -U hive -d metastore_primary'
fi

echo "==> repointing the primary warehouse root away from the cloned dr-nn value"
psql -d metastore_primary -qc "UPDATE \"DBS\" SET \"DB_LOCATION_URI\" = replace(\"DB_LOCATION_URI\", 'dr-nn', 'primary-nn');"

echo "==> done. Roots:"
printf "    primary: "; psql -tAd metastore_primary -c 'SELECT "DB_LOCATION_URI" FROM "DBS" LIMIT 1;'
printf "    dr     : "; psql -tAd metastore_dr      -c 'SELECT "DB_LOCATION_URI" FROM "DBS" LIMIT 1;'
echo
echo "Start them with:  docker compose --profile hms up -d primary-hms dr-hms"
