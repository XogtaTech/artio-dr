#!/usr/bin/env bash
#
# Prepares the ADLS profile: creates the blob containers and seeds the
# ZooKeeper watermarks the Go daemon needs before it will start.
#
# Both steps are deliberately NOT done by the daemon:
#
#   - The sink never creates a container. A DR service principal usually has no
#     right to, so a missing container must be an error rather than a silent
#     provisioning step that masks a misconfigured target.
#   - The daemon refuses to start on an uninitialised watermark rather than
#     silently replicating from transaction zero. In production the Java tier
#     seeds it after the bulk load; here we seed it from the primary's current
#     transaction id, so replication starts from now.
#
# Container creation signs a real Shared Key request rather than shelling out to
# the Azure CLI, which would be a 700MB image for one PUT.
#
#   ./adls-setup.sh
set -euo pipefail

AZURITE=${AZURITE:-http://127.0.0.1:10000}
ACCOUNT=devstoreaccount1
# Azurite's published development key. Authenticates nothing but the emulator.
KEY='Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw=='
ZK=artio-test-zk
PRIMARY=artio-test-primary-nn

create_container() {
  python3 - "$AZURITE" "$ACCOUNT" "$KEY" "$1" <<'PY'
import base64, hmac, sys, urllib.request, urllib.error
from email.utils import formatdate
from hashlib import sha256

endpoint, account, key, container = sys.argv[1:5]
path = f"/{account}/{container}"
url  = f"{endpoint}{path}?restype=container"
date = formatdate(usegmt=True)
version = "2021-08-06"

# Shared Key: fixed field order, blank Content-Length for an empty body, the
# x-ms-* headers sorted, then the account name plus the request's URI path.
string_to_sign = "\n".join([
    "PUT", "", "", "", "", "", "", "", "", "", "", "",
    f"x-ms-date:{date}",
    f"x-ms-version:{version}",
    f"/{account}{path}",
    "restype:container",
])
signature = base64.b64encode(
    hmac.new(base64.b64decode(key), string_to_sign.encode(), sha256).digest()
).decode()

# Content-Type is set explicitly and empty: with a body present urllib
# otherwise inserts application/x-www-form-urlencoded, which is not in the
# string above and so invalidates the signature.
request = urllib.request.Request(url, method="PUT", data=b"", headers={
    "x-ms-date": date,
    "x-ms-version": version,
    "Content-Type": "",
    "Content-Length": "0",
    "Authorization": f"SharedKey {account}:{signature}",
})
try:
    urllib.request.urlopen(request)
    print(f"  created {container}")
except urllib.error.HTTPError as err:
    if err.code == 409:
        print(f"  {container} already exists")
    else:
        sys.exit(f"  creating {container} failed: {err.code} {err.read().decode()[:200]}")
PY
}

seed_watermark() {
  local namespace=$1 txid=$2
  docker exec "$ZK" bash -c "
    zookeeper-shell localhost:2181 create $namespace '' >/dev/null 2>&1
    zookeeper-shell localhost:2181 create $namespace/watermarks \
      '{\"lastHdfsTxId\":$txid,\"lastHmsEventId\":0,\"updatedAt\":\"1970-01-01T00:00:00Z\"}'
  " 2>&1 | grep -qi created \
    && echo "  seeded $namespace at txId $txid" \
    || echo "  $namespace already seeded"
}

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

echo "Containers:"
create_container artio-dr
create_container artio-dr-worm

echo "Watermarks:"
TXID=$(docker exec "$PRIMARY" bash -c \
  'curl -s "http://localhost:9870/jmx?qry=Hadoop:service=NameNode,name=NameNodeInfo"' 2>/dev/null \
  | python3 -c 'import sys,json; print(json.loads(json.load(sys.stdin)["beans"][0]["JournalTransactionInfo"])["LastAppliedOrWrittenTxId"])')
seed_watermark /artio/dr-adls      "$TXID"
seed_watermark /artio/dr-adls-worm "$TXID"

restart_daemons artio-test-drd-adls artio-test-drd-worm

restart_daemons artio-test-drd-adls artio-test-drd-worm

echo
echo "Ready. Start the daemons with:"
echo "  docker compose -f docker/test/docker-compose.yml --profile adls up -d"
