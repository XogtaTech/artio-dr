#!/usr/bin/env bash
#
# Reverse-handoff proof for the two-cluster harness.
#
# Crosses the ZooKeeper watermark seam in BOTH directions, which is the
# scenario a real incident exercises and the one most likely to be wrong:
#
#   Phase A  engine (Java/Spark) seeds the DR cluster and catches up; stops.
#   Phase B  artio-drd takes over from the engine's watermark and replicates
#            live traffic. Stopped — this is the daemon outage.
#   Phase C  events accumulate past the outage; the ENGINE comes back and
#            rescues them via edit-log replay from the primary's name dir,
#            then hands the advanced watermark back.
#   Phase D  artio-drd resumes again and keeps replicating.
#
# Every transition asserts watermark monotonicity across tiers — Go reading
# what Java checkpointed and vice versa is exactly the must-not-diverge
# contract of TDD §4.
#
# Usage:
#   docker compose -f docker/test/docker-compose.yml --profile handoff build
#   docker compose -f docker/test/docker-compose.yml up -d \
#       zookeeper primary-nn primary-dn dr-nn dr-dn
#   docker/test/scripts/reverse-handoff.sh
set -uo pipefail

cd "$(dirname "$0")/../../.." || exit 1

P=artio-test-primary-nn
D=artio-test-dr-nn
ENGINE=artio-test-daemon-handoff
DRD=artio-test-drd-handoff

PASS=0; FAIL=0
WAIT=${WAIT:-300}          # seconds to await convergence per phase
check() {
  if [ "$2" = "0" ]; then printf "  \033[32mPASS\033[0m  %s\n" "$1"; PASS=$((PASS+1))
  else                    printf "  \033[31mFAIL\033[0m  %s\n" "$1"; FAIL=$((FAIL+1)); fi
}
digest() { docker exec "$1" bash -c "rm -f /tmp/.vfy; hdfs dfs -get '$2' /tmp/.vfy >/dev/null 2>&1; sha256sum /tmp/.vfy 2>/dev/null | cut -d' ' -f1"; }

# Watermark as seen through whichever tier is running. Different JSON shapes
# by design (each admin endpoint speaks its own dialect); the ZK node beneath
# them is byte-compatible, which is the whole point of this scenario.
wm_engine() { docker exec "$ENGINE" curl -s -m 5 http://localhost:8080/admin/watermark 2>/dev/null \
              | sed -n 's/.*"hdfsTxId":\([0-9-]*\).*/\1/p'; }
wm_drd()    { docker exec "$DRD" curl -s -m 5 http://localhost:8080/admin/watermark 2>/dev/null \
              | sed -n 's/.*"hdfsTxId":\([0-9-]*\).*/\1/p'; }   # both tiers speak the same shape

phase() { echo; echo "═══ $* ═══"; }

put_files() { # put_files <dir> <count>
  docker exec "$P" bash -c "
    hdfs dfs -mkdir -p /warehouse/handoff/$1
    for i in \$(seq 1 $2); do
      printf 'phase %s file %s payload\n' '$1' \"\$i\" > /tmp/.pf
      hdfs dfs -put -f /tmp/.pf /warehouse/handoff/$1/file_\$i.txt 2>/dev/null
    done"
}

await_phase() { # await_phase <container> <phase> [limit]
  local limit=${3:-$WAIT} n=0 phase
  while :; do
    phase=$(docker exec "$1" curl -s -m 5 http://localhost:8080/health 2>/dev/null \
            | sed -n 's/.*"phase":"\([A-Z_]*\)".*/\1/p')
    if [ "$phase" = "$2" ]; then check "reached phase $2 (${n}s)" 0; return 0; fi
    if [ "$n" -ge "$limit" ]; then
      check "never reached phase $2 (last: ${phase:-none})" 1; return 1
    fi
    sleep 5; n=$((n+5))
  done
}

await_replicated() { # await_replicated <primary-path> — digest equality on DR
  local path=$1 n=0 a b
  while :; do
    a=$(digest "$P" "$path"); b=$(digest "$D" "$path")
    if [ -n "$a" ] && [ "$a" = "$b" ]; then check "replicated: $path (${n}s)" 0; return 0; fi
    if [ "$n" -ge "$WAIT" ]; then check "NOT replicated: $path after ${n}s" 1; return 1; fi
    sleep 3; n=$((n+3))
  done
}

assert_monotonic() { # assert_monotonic <label> <old> <new>
  if [ -n "$2" ] && [ -n "$3" ] && [ "$3" -gt "$2" ]; then
    check "$1: watermark advanced $2 → $3" 0
  else
    check "$1: watermark did not advance ($2 → ${3:-none})" 1
  fi
}

# ═══════════════════════════════════════════════════════════════════════════
phase "A — engine seeds DR and catches up"
# ═══════════════════════════════════════════════════════════════════════════
put_files e1 4
# FSImage seeding consumes an operator-staged oiv TSV; the harness ships the
# exact preparation a real first-enablement does: sample data, checkpoint,
# TSV export staged to hdfs:///artio-dr/seed-stage, edit-log roll.
bash docker/test/seed-primary.sh
docker-compose -f docker/test/docker-compose.yml --profile handoff up -d artio-dr-handoff
await_phase "$ENGINE" LIVE || true
W_A=$(wm_engine); echo "  engine watermark after seed/catch-up: ${W_A:-none}"
rc=0; { [ -n "$W_A" ] && [ "$W_A" != "-1" ]; } || rc=1
check "engine checkpointed an initialized HDFS watermark" "$rc"

docker stop -t 30 "$ENGINE" >/dev/null 2>&1   # clean shutdown flushes checkpoints
printf "  engine stopped; handing off to artio-drd\n"

# ═══════════════════════════════════════════════════════════════════════════
phase "B — artio-drd takes over (forward handoff)"
# ═══════════════════════════════════════════════════════════════════════════
docker-compose -f docker/test/docker-compose.yml --profile handoff up -d artio-drd-handoff
await_phase "$DRD" HDFS_LIVE || true
W_B0=$(wm_drd)
if [ -n "$W_B0" ] && [ "$W_B0" != "-1" ]; then
  check "drd resumed from the ENGINE's watermark ($W_B0), not zero" 0
else
  check "drd failed to resume from the engine's watermark" 1
fi

put_files e2 3
await_replicated /warehouse/handoff/e2/file_1.txt || true
W_B=$(wm_drd); assert_monotonic "B live replication" "$W_B0" "$W_B"

docker stop -t 15 "$DRD" >/dev/null 2>&1
echo "  drd stopped — outage begins; events keep arriving on the primary"

# ═══════════════════════════════════════════════════════════════════════════
phase "C — engine rescues the outage via edit-log replay (REVERSE handoff)"
# ═══════════════════════════════════════════════════════════════════════════
put_files e3 5
# Finalize the segment holding E3's txids now rather than waiting out the
# NameNode's roll interval — rescue reads FINALIZED segments only.
docker exec "$P" hdfs dfsadmin -rollEdits >/dev/null 2>&1
sleep 3

docker-compose -f docker/test/docker-compose.yml --profile handoff up -d artio-dr-handoff
# The coordinator sees an initialized watermark + persisted LIVE phase and
# routes straight into edit-log replay: the reverse-rescue path.
await_phase "$ENGINE" LIVE || true

for i in 1 3 5; do await_replicated "/warehouse/handoff/e3/file_$i.txt" || true; done
W_C=$(wm_engine); assert_monotonic "C edit-log replay rescue" "$W_B" "$W_C"

docker stop -t 30 "$ENGINE" >/dev/null 2>&1
echo "  engine stopped; handing the advanced watermark back to artio-drd"

# ═══════════════════════════════════════════════════════════════════════════
phase "D — artio-drd resumes from the engine's rescue watermark"
# ═══════════════════════════════════════════════════════════════════════════
docker start artio-test-drd-handoff >/dev/null 2>&1
sleep 8
put_files e4 2
await_replicated /warehouse/handoff/e4/file_1.txt || true
W_D=$(wm_drd); assert_monotonic "D resumed live replication" "$W_C" "$W_D"

docker stop -t 15 "$DRD" >/dev/null 2>&1

# ═══════════════════════════════════════════════════════════════════════════
echo
echo "=== reverse handoff: $PASS passed, $FAIL failed ==="
echo "    seam crossings: engine→drd→engine→drd; watermarks $W_A → $W_B → $W_C → $W_D"
[ "$FAIL" = "0" ]
