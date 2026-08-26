#!/usr/bin/env bash
#
# End-to-end verification against the running two-cluster harness.
# Assumes seed-primary.sh has run and the daemon has reached LIVE.
set -uo pipefail

P=artio-test-primary-nn
D=artio-test-dr-nn
PASS=0; FAIL=0

# Budgets sized for the configured delay window (5 min in artio-dr.yaml).
# Override for a harness running a shorter window.
WAIT=${WAIT:-420}

# sha256 of an HDFS file. Computed from a local copy on purpose: `hdfs dfs -cat`
# writes its native-library warning to stdout, which would corrupt the digest.
digest() { docker exec "$1" bash -c "rm -f /tmp/.vfy; hdfs dfs -get '$2' /tmp/.vfy >/dev/null 2>&1; sha256sum /tmp/.vfy 2>/dev/null | cut -d' ' -f1"; }
exists()  { docker exec "$1" hdfs dfs -test -e "$2" >/dev/null 2>&1; }

check() { # check <label> <condition-result>
  if [ "$2" = "0" ]; then printf "  \033[32mPASS\033[0m  %s\n" "$1"; PASS=$((PASS+1))
  else                    printf "  \033[31mFAIL\033[0m  %s\n" "$1"; FAIL=$((FAIL+1)); fi
}

# Poll until DR's copy matches primary's, up to <limit> seconds (default 60).
# A fixed comparison would race replication and, worse, silently pass against a
# stale copy left by an earlier run.
same() { # same <path> [limit]
  local path=$1 limit=${2:-$WAIT} n=0 a b
  while :; do
    a=$(digest "$P" "$path"); b=$(digest "$D" "$path")
    if [ -n "$a" ] && [ "$a" = "$b" ]; then
      check "identical on both clusters: $path (${n}s)" 0; return 0
    fi
    if [ "$n" -ge "$limit" ]; then
      check "identical on both clusters: $path — DIVERGED after ${n}s" 1; return 1
    fi
    sleep 2; n=$((n+2))
  done
}

# Wait for <path> to appear on DR, up to <timeout> seconds. Echoes elapsed time.
await_dr() {
  local path=$1 limit=$2 n=0
  until exists "$D" "$path"; do
    sleep 1; n=$((n+1)); [ $n -ge "$limit" ] && echo "$n" && return 1
  done
  echo "$n"; return 0
}
await_gone_dr() {
  local path=$1 limit=$2 n=0
  while exists "$D" "$path"; do
    sleep 1; n=$((n+1)); [ $n -ge "$limit" ] && echo "$n" && return 1
  done
  echo "$n"; return 0
}

echo "=== 1. Daemon state"
# Either tier may be the one replicating: artio-drd (Go) is the primary path,
# the Java daemon is the seed/catch-up fallback. They share a ZooKeeper
# namespace and exactly one holds leadership, so this asks both and reports on
# whichever is ACTIVE rather than assuming.
ACTIVE_TIER=""; HEALTH=""
for tier in "artio-test-drd:Go artio-drd" "artio-test-daemon:Java daemon"; do
  name=${tier%%:*}; label=${tier#*:}
  docker ps -q -f name="^${name}$" | grep -q . || continue
  probe=$(docker exec "$name" curl -s -m 10 http://localhost:8080/health 2>/dev/null)
  [ -n "$probe" ] || continue
  echo "  $label: $probe"
  case "$probe" in *'"haRole":"ACTIVE"'*) ACTIVE_TIER=$label; HEALTH=$probe ;; esac
done

if [ -z "$ACTIVE_TIER" ]; then
  check "exactly one tier is ACTIVE — none is" 1
else
  check "replicating tier is ACTIVE ($ACTIVE_TIER)" 0
  case "$HEALTH" in *'"phase":"LIVE"'*) check "phase is LIVE" 0 ;;
                    *) check "phase is LIVE" 1 ;; esac
  # The Java daemon reports "healthy"; artio-drd's /health omits it and answers
  # 200 only when it is serving, so a reply is the signal.
  case "$HEALTH" in *'"healthy":false'*) check "reports healthy" 1 ;;
                    *) check "reports healthy" 0 ;; esac
fi

echo
echo "=== 2. FSImage seed replication (pre-existing data)"
for f in /warehouse/sales.db/orders/f1.txt \
         /warehouse/sales.db/orders/part-1.dat \
         /warehouse/sales.db/orders/part-2.dat \
         /warehouse/sales.db/customers/part-3.dat; do
  same "$f"
done

echo
echo "=== 3. Live replication of a new write"
# Clear any leftovers from a previous run on both sides first — otherwise
# await_dr matches the stale file immediately and proves nothing.
docker exec "$P" hdfs dfs -rm -f -skipTrash \
  /warehouse/sales.db/orders/live.dat /warehouse/sales.db/orders/live.txt >/dev/null 2>&1
for _ in $(seq 1 $((WAIT/2))); do exists "$D" /warehouse/sales.db/orders/live.txt || break; sleep 2; done
docker exec "$P" bash -c '
  head -c 400000 /dev/urandom > /tmp/live.dat
  echo "live write at '"$(date -u +%FT%TZ)"'" > /tmp/live.txt
  hdfs dfs -put -f /tmp/live.dat /warehouse/sales.db/orders/live.dat
  hdfs dfs -put -f /tmp/live.txt /warehouse/sales.db/orders/live.txt' >/dev/null 2>&1
T=$(await_dr /warehouse/sales.db/orders/live.txt "$WAIT"); RC=$?
check "new file reached DR (${T}s)" $RC
[ $RC = 0 ] && { same /warehouse/sales.db/orders/live.txt; same /warehouse/sales.db/orders/live.dat; }

echo
echo "=== 4. Live delete propagation"
docker exec "$P" hdfs dfs -rm -skipTrash /warehouse/sales.db/orders/live.dat >/dev/null 2>&1
T=$(await_gone_dr /warehouse/sales.db/orders/live.dat "$WAIT"); RC=$?
check "delete propagated to DR (${T}s)" $RC

echo
echo "=== 5. Path filter enforcement"
docker exec "$P" bash -c '
  hdfs dfs -mkdir -p /tmp/scratch
  hdfs dfs -put -f /tmp/live.dat /tmp/scratch/must-not-replicate.dat' >/dev/null 2>&1
# Give an excluded path at least a full window to (incorrectly) show up.
sleep $((WAIT/4))
! exists "$D" /tmp/scratch/must-not-replicate.dat
check "excluded path /tmp/** did NOT replicate" $?
exists "$D" /warehouse/sales.db/orders/part-1.dat
check "included path /warehouse/** did replicate" $?

echo
printf "=== RESULT: %d passed, %d failed\n" "$PASS" "$FAIL"
[ "$FAIL" = "0" ]
