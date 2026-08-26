#!/usr/bin/env bash
# Creates tables and partitions in a loop, one row per partition.
set -u
N=${1:-8}
HMSFLOW=${HMSFLOW:-/tmp/hmsflow}
for i in $(seq 1 "$N"); do
  tbl="orders_$i"
  dts="2026-09-0$((i % 9 + 1)),2026-10-0$((i % 9 + 1))"
  out=$("$HMSFLOW" -hms localhost:9083 -timeout 3m -table "$tbl" -partitions "$dts" 2>&1)
  if echo "$out" | grep -q "^hmsflow:"; then
    echo "[$i] $tbl FAILED: $(echo "$out" | tail -1)"
    continue
  fi
  # One row per partition, written where the metastore says the partition lives.
  docker exec artio-test-primary-nn bash -c "
    for dt in \$(echo '$dts' | tr ',' ' '); do
      p=/warehouse/sales.db/$tbl/dt=\$dt
      hdfs dfs -mkdir -p \$p 2>/dev/null
      echo '$i,row-$i,10.0' | hdfs dfs -put -f - \$p/data.csv 2>/dev/null
    done" >/dev/null 2>&1
  echo "[$i] $tbl created with partitions $dts + 1 row each"
done
