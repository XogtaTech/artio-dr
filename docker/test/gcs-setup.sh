#!/usr/bin/env bash
#
# Prepares the GCS profile: creates the bucket and seeds the ZooKeeper watermark
# the Go daemon needs before it will start.
#
# Neither is done by the daemon, for the same reasons as ADLS: a DR service
# account usually cannot create buckets, so a missing bucket must be an error
# rather than silent provisioning; and the daemon refuses to start on an
# uninitialised watermark rather than replicating from transaction zero.
#
# The emulator ignores credentials, so the bucket is created with a plain POST.
# Against real GCS this step is done by whoever owns the project.
#
#   ./gcs-setup.sh
set -euo pipefail

GCS=${GCS:-http://127.0.0.1:4443}
ZK=artio-test-zk
PRIMARY=artio-test-primary-nn

# A daemon started before this script ran will have halted on the uninitialised
# watermark — correct behaviour, but it does not retry, so restart whatever is
# already up. Harmless when nothing is running.
restart_daemons() {
  local restarted=""
  for name in "$@"; do
    if [ -n "$(docker ps -q -f name="^${name}$")" ]; then
      docker restart "$name" >/dev/null && restarted="$restarted $name"
    fi
  done
  if [ -n "$restarted" ]; then
    echo "Restarted:$restarted"
  fi
}

echo "Bucket:"
code=$(curl -s -o /dev/null -w '%{http_code}' -X POST "$GCS/storage/v1/b?project=artio-test" \
  -H 'Content-Type: application/json' -d '{"name":"artio-dr"}')
case "$code" in
  200|409) echo "  artio-dr ready (HTTP $code)" ;;
  *)       echo "  creating artio-dr failed: HTTP $code"; exit 1 ;;
esac

echo "Watermark:"
TXID=$(docker exec "$PRIMARY" bash -c \
  'curl -s "http://localhost:9870/jmx?qry=Hadoop:service=NameNode,name=NameNodeInfo"' 2>/dev/null \
  | python3 -c 'import sys,json; print(json.loads(json.load(sys.stdin)["beans"][0]["JournalTransactionInfo"])["LastAppliedOrWrittenTxId"])')
docker exec "$ZK" bash -c "
  zookeeper-shell localhost:2181 create /artio/dr-gcs '' >/dev/null 2>&1
  zookeeper-shell localhost:2181 create /artio/dr-gcs/watermarks \
    '{\"lastHdfsTxId\":$TXID,\"lastHmsEventId\":0,\"updatedAt\":\"1970-01-01T00:00:00Z\"}'
" 2>&1 | grep -qi created \
  && echo "  seeded /artio/dr-gcs at txId $TXID" \
  || echo "  /artio/dr-gcs already seeded"

restart_daemons artio-test-drd-gcs

echo
echo "Ready. Start the daemon with:"
echo "  docker compose -f docker/test/docker-compose.yml --profile gcs up -d"
