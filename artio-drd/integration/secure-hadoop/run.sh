#!/usr/bin/env bash
set -euo pipefail

# Resolve the repository root from this script's own location rather than the
# caller's working directory. The Dockerfile COPYs module-prefixed paths
# (artio-drd/go.mod), so the build context has to be the repository root while
# the --file path has to carry that same prefix; getting either wrong fails
# with a COPY error that reads like a missing source file.
root="$(cd "$(dirname "${BASH_SOURCE[0]}")/../../.." && pwd)"

image="artio-dr-secure-hadoop:hive4.2-hadoop3.4.3"

docker build \
  --file "$root/artio-drd/integration/secure-hadoop/Dockerfile" \
  --tag "$image" \
  "$root"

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
