#!/usr/bin/env bash
#
# Volume / churn test: repeated create → modify → append → rename → delete
# cycles against the primary cluster, verifying the DR cluster converges after
# each phase.
#
# Space discipline is the point of the round structure. Both DataNodes sit on
# the same physical disk and every byte written to primary is replicated to DR,
# so the real budget is half of DFS Remaining. Each round therefore deletes its
# own working set before the next begins, and the test aborts if free space
# drops below FLOOR_GB. Peak usage is one round's working set on each cluster,
# not the cumulative total — so total churn can far exceed available disk.
#
#   ./volume-test.sh [ROUNDS] [FILES_PER_ROUND] [FILE_SIZE_KB]
#
# Defaults: 5 rounds × 250 files × 400 KB  =  100 MB per round per cluster,
#                                             ~1 GB of total churn.
set -uo pipefail

ROUNDS=${1:-5}
FILES=${2:-250}
SIZE_KB=${3:-400}
FLOOR_GB=${FLOOR_GB:-3}
# Sized for the 5-minute delay window in artio-dr.yaml.
CONVERGE_TIMEOUT=${CONVERGE_TIMEOUT:-600}

P=artio-test-primary-nn
D=artio-test-dr-nn
ROOT=/warehouse/vol.db

PASS=0; FAIL=0
GREEN=$'\033[32m'; RED=$'\033[31m'; DIM=$'\033[2m'; OFF=$'\033[0m'

# HADOOP_ROOT_LOGGER does not suppress the native-library warning, which goes to
# stdout and would corrupt any captured output — so every capture filters to the
# lines it actually wants rather than trusting the stream to be clean.
prun() { docker exec -e HADOOP_ROOT_LOGGER=ERROR,console "$P" bash -c "$1" 2>/dev/null; }
drun() { docker exec -e HADOOP_ROOT_LOGGER=ERROR,console "$D" bash -c "$1" 2>/dev/null; }

check() {
  if [ "$2" = "0" ]; then printf "    ${GREEN}PASS${OFF}  %s\n" "$1"; PASS=$((PASS+1))
  else                    printf "    ${RED}FAIL${OFF}  %s\n" "$1"; FAIL=$((FAIL+1)); fi
}

# DFS bytes used, per cluster.
dfs_used()  { docker exec "$1" hdfs dfsadmin -report 2>/dev/null | grep -m1 '^DFS Used:' | awk '{print $3}'; }
dfs_avail() { docker exec "$1" hdfs dfsadmin -report 2>/dev/null | grep -m1 '^DFS Remaining:' | awk '{print $3}'; }
mib() { awk -v b="${1:-0}" 'BEGIN{printf "%.1f", b/1048576}'; }

# File count under an HDFS directory, 0 if absent.
count_at() {
  local who=$1 path=$2
  local n
  n=$($who "hdfs dfs -ls '$path' 2>/dev/null | grep -c '^-'")
  echo "${n:-0}"
}

# Block until DR's file count under $1 equals $2, or CONVERGE_TIMEOUT elapses.
# Echoes elapsed seconds; returns non-zero on timeout.
await_count() {
  local path=$1 want=$2 n=0 have
  while :; do
    have=$(count_at drun "$path")
    [ "$have" = "$want" ] && { echo "$n"; return 0; }
    [ "$n" -ge "$CONVERGE_TIMEOUT" ] && { echo "$n (stalled at $have/$want)"; return 1; }
    sleep 2; n=$((n+2))
  done
}

# Per-file checksums under a directory, sorted, one "path<TAB>algo<TAB>digest"
# per line. Comparable across clusters because both run identical block size and
# bytes-per-checksum.
checksums() {
  local who=$1 path=$2
  $who "hdfs dfs -checksum '$path/*' 2>/dev/null" | grep '^/warehouse' | sort
}

# Poll until DR's checksums under $path match primary's, or the timeout expires.
# Polling rather than sleeping a fixed interval is what separates "replication is
# still in flight" from "DR has permanently diverged" — a fixed sleep reports the
# former as the latter and hides the difference that actually matters.
compare_content() {
  local path=$1 label=$2 n=0
  local a b
  while :; do
    a=$(checksums prun "$path"); b=$(checksums drun "$path")
    if [ -n "$a" ] && [ "$a" = "$b" ]; then
      check "$label (${n}s)" 0
      return 0
    fi
    if [ "$n" -ge "$CONVERGE_TIMEOUT" ]; then
      check "$label — DIVERGED after ${n}s" 1
      printf "      ${DIM}primary %s files, dr %s files${OFF}\n" \
        "$(printf '%s' "$a" | grep -c .)" "$(printf '%s' "$b" | grep -c .)"
      # Name the paths that differ; a content mismatch on a path present in both
      # is the serious case (stale data), a missing path merely incomplete.
      diff <(printf '%s\n' "$a") <(printf '%s\n' "$b") \
        | grep '^[<>]' | head -6 | sed "s/^/      ${DIM}/;s/$/${OFF}/"
      return 1
    fi
    sleep 3; n=$((n+3))
  done
}

guard_space() {
  local avail; avail=$(dfs_avail "$P")
  local floor=$((FLOOR_GB * 1024 * 1024 * 1024))
  if [ "${avail:-0}" -lt "$floor" ]; then
    printf "\n${RED}ABORT${OFF}  DFS Remaining %s MiB is below the %s GB floor.\n" \
      "$(mib "$avail")" "$FLOOR_GB"
    exit 2
  fi
}

echo "═══ Volume test: $ROUNDS rounds × $FILES files × ${SIZE_KB} KB"
echo "    working set per round: $(awk -v f=$FILES -v k=$SIZE_KB 'BEGIN{printf "%.0f", f*k/1024}') MiB per cluster"
echo "    total churn:           $(awk -v r=$ROUNDS -v f=$FILES -v k=$SIZE_KB 'BEGIN{printf "%.0f", r*f*k/1024}') MiB"
echo "    space floor:           ${FLOOR_GB} GB"

BASE_P=$(dfs_used "$P"); BASE_D=$(dfs_used "$D")
echo "    baseline DFS used:     primary $(mib "$BASE_P") MiB / dr $(mib "$BASE_D") MiB"

prun "hdfs dfs -mkdir -p $ROOT" >/dev/null

for R in $(seq 1 "$ROUNDS"); do
  DIR="$ROOT/round-$R"
  printf "\n─── Round %s/%s  %s\n" "$R" "$ROUNDS" "$DIR"
  guard_space

  # ---- CREATE -------------------------------------------------------------
  prun "rm -rf /tmp/gen && mkdir -p /tmp/gen && python3 -c \"
import os
for i in range($FILES):
    open('/tmp/gen/f%04d.dat' % i,'wb').write(os.urandom($SIZE_KB*1024))
\" && hdfs dfs -mkdir -p $DIR && hdfs dfs -put /tmp/gen/* $DIR/" >/dev/null
  T=$(await_count "$DIR" "$FILES"); RC=$?
  check "create: $FILES files replicated (${T}s)" $RC
  compare_content "$DIR" "create: content identical on both clusters"

  # Overwrite and append both go through the delete-then-rename path that
  # repro-overwrite-loss.sh demonstrates is lossy. CHURN_ONLY=1 skips them so
  # space reclamation can be measured without that defect masking the result.
  if [ "${CHURN_ONLY:-0}" != "1" ]; then
    # ---- MODIFY (overwrite in place) ---------------------------------------
    HALF=$((FILES / 2))
    prun "rm -rf /tmp/mod && mkdir -p /tmp/mod && python3 -c \"
  import os
  for i in range($HALF):
      open('/tmp/mod/f%04d.dat' % i,'wb').write(os.urandom($SIZE_KB*1024))
  \" && hdfs dfs -put -f /tmp/mod/* $DIR/" >/dev/null
    compare_content "$DIR" "modify: $HALF overwritten files match on DR (no stale content)"

    # ---- APPEND -------------------------------------------------------------
    # Exercises the APPEND→CLOSE event path, which overwrite does not produce.
    # Kept to a handful of files: appendToFile is one JVM per file.
    prun "head -c 4096 /dev/urandom > /tmp/app.bin
  for i in 0 1 2 3 4; do
    hdfs dfs -appendToFile /tmp/app.bin \$(printf '$DIR/f%04d.dat' \$i)
  done" >/dev/null
    compare_content "$DIR" "append: 5 appended files match on DR"
  fi

  # ---- RENAME within scope ------------------------------------------------
  prun "hdfs dfs -mkdir -p $DIR/moved
for i in 10 11 12 13 14; do
  hdfs dfs -mv \$(printf '$DIR/f%04d.dat' \$i) $DIR/moved/
done" >/dev/null
  T=$(await_count "$DIR/moved" 5); RC=$?
  check "rename: 5 files moved within scope, present on DR (${T}s)" $RC
  compare_content "$DIR/moved" "rename: moved files' content intact on DR"

  # ---- RENAME out of scope (should delete on DR) --------------------------
  prun "hdfs dfs -mkdir -p /tmp/evicted
for i in 20 21; do
  hdfs dfs -mv \$(printf '$DIR/f%04d.dat' \$i) /tmp/evicted/
done" >/dev/null
  sleep $((CONVERGE_TIMEOUT/2))
  GONE=$(drun "hdfs dfs -ls '$DIR/f0020.dat' 2>&1 | grep -c 'No such file'")
  rc=0; [ "${GONE:-0}" = "1" ] || rc=1
  check "rename out of scope: file removed from DR" "$rc"

  # ---- DELETE the round's working set ------------------------------------
  prun "hdfs dfs -rm -r -skipTrash $DIR" >/dev/null
  prun "hdfs dfs -rm -r -skipTrash /tmp/evicted" >/dev/null
  T=$(await_count "$DIR" 0); RC=$?
  check "delete: working set removed from DR (${T}s)" $RC

  # ---- Space accounting ---------------------------------------------------
  # Block invalidation is asynchronous; let the DataNodes report settled usage.
  sleep 10
  UP=$(dfs_used "$P"); UD=$(dfs_used "$D")
  printf "    ${DIM}dfs used after round: primary %s MiB / dr %s MiB  (free %s MiB)${OFF}\n" \
    "$(mib "$UP")" "$(mib "$UD")" "$(mib "$(dfs_avail "$P")")"
  prun "rm -rf /tmp/gen /tmp/mod /tmp/app.bin" >/dev/null
done

# ---- Final reconciliation -------------------------------------------------
printf "\n─── Final state\n"
prun "hdfs dfs -rm -r -skipTrash $ROOT" >/dev/null 2>&1
sleep 15

LEFT=$(drun "hdfs dfs -ls -R $ROOT 2>&1 | grep -c '^-'")
rc=0; [ "${LEFT:-0}" = "0" ] || rc=1
check "no orphaned files left under $ROOT on DR" "$rc"

HEALTH=$(docker exec artio-test-daemon curl -s -m 10 http://localhost:8080/health)
echo "$HEALTH" | grep -q '"healthy":true'
check "daemon still healthy after $ROUNDS rounds" $?
printf "    ${DIM}%s${OFF}\n" "$HEALTH"

sleep 10
END_P=$(dfs_used "$P"); END_D=$(dfs_used "$D")
printf "    ${DIM}dfs used: primary %s → %s MiB, dr %s → %s MiB${OFF}\n" \
  "$(mib "$BASE_P")" "$(mib "$END_P")" "$(mib "$BASE_D")" "$(mib "$END_D")"

# Space must return to roughly baseline. A 32 MiB tolerance absorbs edit-log
# growth on both NameNodes plus any block deletion still in flight.
TOL=$((32 * 1024 * 1024))
[ "$((END_P - BASE_P))" -lt "$TOL" ] && [ "$((END_D - BASE_D))" -lt "$TOL" ]
check "space reclaimed on both clusters (within 32 MiB of baseline)" $?

printf "\n═══ RESULT: %d passed, %d failed\n" "$PASS" "$FAIL"
[ "$FAIL" = "0" ]
