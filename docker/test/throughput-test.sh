#!/usr/bin/env bash
#
# Real-volume throughput and sync test.
#
# Two phases, because they stress different things:
#   A  large files  — raw byte throughput through the copy engine
#   B  many small files — per-file overhead: task dispatch, NN round-trips
#
# NOTE: the counters below are emitted by the JAVA tier. artio-drd (Go), which
# is the primary replication path, currently exposes only phase/watermark
# metrics — no bytes_transferred, copy_tasks, batches or batch_duration. So when
# the Go tier is the one replicating, every rate here reads 0 while the
# integrity check still passes. That is a metrics gap, not a replication
# failure.
#
# Throughput is measured from the daemon's own counters over the dispatch time
# it reports, NOT from wall clock. Wall clock includes the 5-minute delay window,
# which is a batching choice rather than a property of the copy path, and would
# understate throughput by an order of magnitude.
#
# Sync is verified with `hdfs dfs -checksum` over every file on both clusters —
# an exact MD5-of-MD5-of-CRC comparison that reads stored block checksums rather
# than the data, so it stays cheap at multi-GB volumes.
set -uo pipefail

P=artio-test-primary-nn
D=artio-test-dr-nn
PROM=http://localhost:9091
ROOT=/warehouse/vol.db/bulk
FLOOR_GB=${FLOOR_GB:-4}

BIG_COUNT=${BIG_COUNT:-24};   BIG_MB=${BIG_MB:-128}
SMALL_COUNT=${SMALL_COUNT:-3000}; SMALL_KB=${SMALL_KB:-32}
SYNC_TIMEOUT=${SYNC_TIMEOUT:-900}

prun() { docker exec -e HADOOP_ROOT_LOGGER=ERROR,console "$P" bash -c "$1" 2>/dev/null; }
drun() { docker exec -e HADOOP_ROOT_LOGGER=ERROR,console "$D" bash -c "$1" 2>/dev/null; }

q() { # q <promql> -> scalar, or 0
  curl -s -m 20 --get "$PROM/api/v1/query" --data-urlencode "query=$1" \
  | python3 -c "
import json,sys
r=json.load(sys.stdin)['data']['result']
print(r[0]['value'][1] if r else 0)"
}

count_at() { local who=$1 p=$2; $who "hdfs dfs -ls $p 2>/dev/null" | grep -c '^-'; }

human() { python3 -c "
b=float('${1:-0}')
for u in ['B','KiB','MiB','GiB']:
    if b<1024: print(f'{b:.1f} {u}'); break
    b/=1024
else: print(f'{b:.1f} TiB')"; }

guard() {
  local avail; avail=$(docker exec "$P" hdfs dfsadmin -report 2>/dev/null | grep -m1 '^DFS Remaining:' | awk '{print $3}')
  if [ "${avail:-0}" -lt $((FLOOR_GB*1024*1024*1024)) ]; then
    echo "ABORT: DFS Remaining $(human "$avail") below ${FLOOR_GB}GB floor"; exit 2
  fi
}

# run_phase <label> <dir> <expected-files> <generator-shell>
run_phase() {
  local label=$1 dir=$2 want=$3 gen=$4
  echo
  echo "═══ $label"
  guard

  local b0 t0 n0 d0
  b0=$(q 'artio_dr_bytes_transferred_total{sink="dr-cluster"}')
  t0=$(q 'artio_dr_copy_tasks_total{status="OK"}')
  n0=$(q 'artio_dr_batches_total{status="OK"}')
  d0=$(q 'artio_dr_batch_duration_seconds_sum')

  local w0 w1
  w0=$(date +%s)
  prun "$gen" >/dev/null
  w1=$(date +%s)
  local src; src=$(prun "hdfs dfs -du -s $dir" | grep -vE 'WARN|INFO' | awk '/^[0-9]+[ \t]+[0-9]+[ \t]+\//{print $1}')
  echo "  wrote $(count_at prun "$dir") files, $(human "$src") to primary in $((w1-w0))s"

  local n=0
  until [ "$(count_at drun "$dir")" = "$want" ] || [ $n -ge "$SYNC_TIMEOUT" ]; do
    sleep 10; n=$((n+10))
  done
  local have; have=$(count_at drun "$dir")
  echo "  DR reached $have/$want files ${n}s after the write completed"
  [ "$have" = "$want" ] || { echo "  INCOMPLETE — stopping phase"; return 1; }

  # Let the final scrape land so counters include the last batch.
  sleep 15
  local b1 t1 n1 d1
  b1=$(q 'artio_dr_bytes_transferred_total{sink="dr-cluster"}')
  t1=$(q 'artio_dr_copy_tasks_total{status="OK"}')
  n1=$(q 'artio_dr_batches_total{status="OK"}')
  d1=$(q 'artio_dr_batch_duration_seconds_sum')

  python3 - "$b0" "$b1" "$t0" "$t1" "$n0" "$n1" "$d0" "$d1" "$((w1-w0))" "$n" <<'PY'
import sys
b0,b1,t0,t1,n0,n1,d0,d1,wsec,sync = map(float, sys.argv[1:11])
by, tasks, batches, dur = b1-b0, t1-t0, n1-n0, d1-d0
def h(x):
    for u in ['B','KiB','MiB','GiB']:
        if x < 1024: return f"{x:.1f} {u}"
        x /= 1024
    return f"{x:.1f} TiB"
print(f"  batches={batches:.0f}  copy tasks={tasks:.0f}  bytes={h(by)}")
print(f"  dispatch time (daemon-reported) = {dur:.2f}s")
if dur > 0:
    print(f"  replication throughput = {h(by/dur)}/s")
    print(f"  copy rate              = {tasks/dur:.1f} files/s")
if tasks > 0:
    print(f"  per-file cost          = {dur/tasks*1000:.1f} ms")
print(f"  end-to-end sync         = {sync:.0f}s after write (includes the 5-min window)")
PY

  echo "  verifying every file byte-for-byte…"
  local a b
  a=$(prun "hdfs dfs -checksum '$dir/*'" | grep '^/warehouse' | sort)
  b=$(drun "hdfs dfs -checksum '$dir/*'" | grep '^/warehouse' | sort)
  if [ -n "$a" ] && [ "$a" = "$b" ]; then
    echo "  INTEGRITY OK — $(printf '%s' "$a" | grep -c .) files identical on both clusters"
  else
    echo "  INTEGRITY FAILED"
    diff <(printf '%s\n' "$a") <(printf '%s\n' "$b") | head -5
    return 1
  fi
}

echo "Real-volume test — large-file throughput and small-file rate"
prun "hdfs dfs -rm -r -skipTrash $ROOT" >/dev/null 2>&1

run_phase "Phase A — ${BIG_COUNT} x ${BIG_MB}MB (bulk throughput)" "$ROOT/big" "$BIG_COUNT" "
set -e
hdfs dfs -mkdir -p $ROOT/big
rm -rf /tmp/big && mkdir -p /tmp/big
# One shared random body keeps generation off the critical path; a unique 1MB
# head per file makes every path's content distinct, so the checksum comparison
# would catch content landing at the wrong path.
head -c $(( (BIG_MB-1) * 1024 * 1024 )) /dev/urandom > /tmp/big/.body
for i in \$(seq -w 1 $BIG_COUNT); do
  { head -c 1048576 /dev/urandom; cat /tmp/big/.body; } > /tmp/big/b\$i.dat
done
rm -f /tmp/big/.body
hdfs dfs -put /tmp/big/*.dat $ROOT/big/
rm -rf /tmp/big
"
A_RC=$?

run_phase "Phase B — ${SMALL_COUNT} x ${SMALL_KB}KB (small-file rate)" "$ROOT/small" "$SMALL_COUNT" "
set -e
hdfs dfs -mkdir -p $ROOT/small
rm -rf /tmp/small && mkdir -p /tmp/small
python3 -c \"
import os
for i in range($SMALL_COUNT):
    open('/tmp/small/s%05d.dat' % i,'wb').write(os.urandom($SMALL_KB*1024))
\"
hdfs dfs -put /tmp/small/*.dat $ROOT/small/
rm -rf /tmp/small
"
B_RC=$?

echo
echo "═══ Cleanup"
prun "hdfs dfs -rm -r -skipTrash $ROOT" >/dev/null 2>&1
echo "  waiting out the delay window so deletes reach DR…"
sleep 400
echo "  primary DFS used: $(docker exec $P hdfs dfsadmin -report 2>/dev/null | grep -m1 '^DFS Used:' | awk '{print $3}' | xargs -I{} python3 -c "print(f'{int(\"{}\")/1048576:.1f} MiB')")"
echo "  dr      DFS used: $(docker exec $D hdfs dfsadmin -report 2>/dev/null | grep -m1 '^DFS Used:' | awk '{print $3}' | xargs -I{} python3 -c "print(f'{int(\"{}\")/1048576:.1f} MiB')")"

echo
[ "$A_RC" = 0 ] && [ "$B_RC" = 0 ] && echo "RESULT: both phases passed" || echo "RESULT: a phase failed"
[ "$A_RC" = 0 ] && [ "$B_RC" = 0 ]
