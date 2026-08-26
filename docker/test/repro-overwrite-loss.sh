#!/usr/bin/env bash
#
# Minimal reproduction: overwriting an existing file can silently delete it on DR.
#
# An overwrite is not one operation in the HDFS edit log. `hdfs dfs -put -f`
# (and Hive INSERT OVERWRITE, and Spark .mode("overwrite")) emit:
#
#     OP_DELETE      <path>                    ← clobbered target removed
#     OP_RENAME_OLD  <path>._COPYING_ → <path> ← new file renamed into place
#
# The daemon translates these into a DELETE task and a COPY task on the same DR
# path, in the same batch. CopyPartitionExecutor then submits every task in a
# partition to a thread pool, so the two run concurrently and the DELETE can
# land after the COPY. The file is copied, then deleted. Both operations
# succeed, so the batch is recorded (OK) and nothing is logged — the loss is
# silent, and permanent until a full reseed.
#
# The delay buffer orders events by txId within a path group; that ordering is
# discarded at execution.
#
#   ./repro-overwrite-loss.sh [FILES] [PASSES]
set -uo pipefail

FILES=${1:-40}
PASSES=${2:-3}
# A table directory, not the database root. The delay buffer groups by
# `db.<first segment after .db/>`, so files sitting directly under repro.db
# would each get their own path group and each dispatch as a one-task batch —
# defeating the batching the delay window exists to produce. Under a table dir
# they share the group `repro.tbl` and batch together, as a real warehouse does.
DIR=/warehouse/repro.db/tbl
P=artio-test-primary-nn
D=artio-test-dr-nn
# Must exceed the delay window (5 min) so every batch has flushed.
SETTLE=${SETTLE:-420}

prun() { docker exec -e HADOOP_ROOT_LOGGER=ERROR,console "$P" bash -c "$1" 2>/dev/null; }
drun() { docker exec -e HADOOP_ROOT_LOGGER=ERROR,console "$D" bash -c "$1" 2>/dev/null; }
names() { $1 "hdfs dfs -ls $DIR 2>/dev/null" | grep '^-' | awk '{print $NF}' | xargs -n1 basename 2>/dev/null | sort; }

echo "Repro: $FILES files, $PASSES overwrite passes"

# Baselines: the daemon's log is cumulative across its whole lifetime, so only
# the delta over this run says anything about this run.
FAIL0=$(docker logs artio-test-daemon 2>&1 | grep -c 'execute failed')
BAD0=$(docker logs artio-test-daemon 2>&1 | grep 'Dispatched batch' | grep -vc '(OK)')

prun "hdfs dfs -rm -r -skipTrash $DIR" >/dev/null 2>&1
prun "rm -rf /tmp/repro && mkdir -p /tmp/repro && python3 -c \"
import os
for i in range($FILES):
    open('/tmp/repro/g%03d.dat' % i,'wb').write(os.urandom(64*1024))
\" && hdfs dfs -mkdir -p $DIR && hdfs dfs -put /tmp/repro/* $DIR/" >/dev/null

# Let the initial create settle so the overwrite is unambiguously the trigger.
echo "  waiting for initial create to replicate..."
for _ in $(seq 1 200); do
  [ "$(names drun | grep -c .)" = "$FILES" ] && break
  sleep 3
done
echo "  after create:    primary $(names prun | grep -c .)  dr $(names drun | grep -c .)"

for p in $(seq 1 "$PASSES"); do
  prun "python3 -c \"
import os
for i in range($FILES):
    open('/tmp/repro/g%03d.dat' % i,'wb').write(os.urandom(64*1024))
\" && hdfs dfs -put -f /tmp/repro/* $DIR/" >/dev/null
  echo "  overwrite pass $p done"
done

echo "  settling ${SETTLE}s (no further writes)..."
sleep "$SETTLE"

A=$(names prun); B=$(names drun)
NA=$(echo "$A" | grep -c .); NB=$(echo "$B" | grep -c .)
LOST=$(comm -23 <(echo "$A") <(echo "$B"))
NLOST=$(echo "$LOST" | grep -c .)

echo
echo "  primary: $NA files"
echo "  dr     : $NB files"
if [ "$NLOST" -gt 0 ]; then
  echo "  LOST ON DR ($NLOST): $(echo "$LOST" | tr '\n' ' ')"
else
  echo "  no files lost this run"
fi

echo
FAIL1=$(docker logs artio-test-daemon 2>&1 | grep -c 'execute failed')
BAD1=$(docker logs artio-test-daemon 2>&1 | grep 'Dispatched batch' | grep -vc '(OK)')
echo "  copy failures during this run: $((FAIL1-FAIL0))"
echo "  non-OK batches during this run: $((BAD1-BAD0))"

prun "hdfs dfs -rm -r -skipTrash $DIR" >/dev/null 2>&1
prun "rm -rf /tmp/repro" >/dev/null 2>&1

[ "$NLOST" = "0" ]
