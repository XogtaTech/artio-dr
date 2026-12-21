#!/usr/bin/env bash
set -euo pipefail

# Resolve the repository root from this script's own location rather than the
# caller's working directory. The Dockerfile COPYs module-prefixed paths
# (artio-drd/go.mod), so the build context has to be the repository root while
# the --file path has to carry that same prefix; getting either wrong fails
# with a COPY error that reads like a missing source file.
root="$(cd "$(dirname "${BASH_SOURCE[0]}")/../../.." && pwd)"

# No argument: Hive 4.2.1 on Hadoop 3.4.3. "cdp-floor": the Hadoop 3.1 and
# Hive 3.1 of Cloudera Base on premises 7.3.1 SP3 (Hadoop 3.1.1, Hive
# 3.1.3000), as Apache's Hadoop 3.1.4 and Hive 3.1.3 on Java 17, at the
# privacy protection Cloudera clusters run (hadoop.rpc.protection and dfs.data.transfer.protection),
# with the Java daemon JAR's clients checked alongside the Go client.
case "${1:-}" in
  "")
    image="artio-dr-secure-hadoop:hive4.2-hadoop3.4.3"
    dockerfile="$root/artio-drd/integration/secure-hadoop/Dockerfile"
    ;;
  cdp-floor)
    image="artio-dr-secure-hadoop:cdp-floor-hive3.1.3-hadoop3.1.4"
    dockerfile="$root/artio-drd/integration/secure-hadoop/cdp-floor/Dockerfile"
    ARTIO_QOP=${ARTIO_QOP:-privacy}
    ;;
  *)
    echo "usage: $0 [cdp-floor]" >&2
    exit 2
    ;;
esac

# ARTIO_M2_DIR names a directory that carries Maven's local repository for the
# build between runs (CI restores and keeps it with actions/cache): it is
# loaded into the build's Maven cache first and the cache saved back after.
if [ -n "${ARTIO_M2_DIR:-}" ]; then
  "$root/ci/m2-cache.sh" load "$ARTIO_M2_DIR"
fi

docker build \
  --file "$dockerfile" \
  --tag "$image" \
  "$root"

if [ -n "${ARTIO_M2_DIR:-}" ]; then
  "$root/ci/m2-cache.sh" save "$ARTIO_M2_DIR"
fi

# ARTIO_KEEP_IMAGE=1 keeps the image for another run; by default it goes.
if [ -z "${ARTIO_KEEP_IMAGE:-}" ]; then
  trap 'docker image rm "$image" >/dev/null 2>&1 || true' EXIT
fi

# ARTIO_WIRE_DUMP interposes the wire-dump proxy between the Go client and the
# metastore; off by default so the acceptance path holds no debugging process.
# ARTIO_QOP picks hadoop.rpc.protection; ARTIO_DATA_QOP overrides
# dfs.data.transfer.protection alone, so a fault can be attributed to the RPC
# or the block-transfer negotiation rather than to "SASL".
docker run --rm \
  ${ARTIO_QOP:+--env ARTIO_QOP="$ARTIO_QOP"} \
  ${ARTIO_DATA_QOP:+--env ARTIO_DATA_QOP="$ARTIO_DATA_QOP"} \
  ${ARTIO_WIRE_DUMP:+--env ARTIO_WIRE_DUMP="$ARTIO_WIRE_DUMP"} \
  "$image"
