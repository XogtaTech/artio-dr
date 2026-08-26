#!/usr/bin/env bash
#
# Prepares the primary cluster for a first daemon start:
#
#   1. writes sample data under /warehouse (replicated) and /tmp (filtered out)
#   2. checkpoints the namespace so the fsimage reflects that data
#   3. exports the fsimage as the Delimited TSV the FSImageSeedingStrategy reads
#      and stages it at hdfs:///artio-dr/seed-stage/fsimage_<txid>.tsv
#   4. rolls the edit log
#
# Step 4 matters. Seeding lands the watermark at the fsimage's txId, and
# EditLogReplayStrategy then asks the edit-log source for finalized segments
# above that watermark. A checkpoint finalizes every segment up to the txId and
# leaves the NameNode writing into a fresh in-progress segment, which a
# finalized-segment manifest cannot see — so without a roll the manifest comes
# back empty and the strategy reads that as retention exhaustion and escalates
# to DistCp rescue. Rolling produces a finalized segment above the watermark and
# the chain completes into LIVE.
set -euo pipefail

NN=artio-test-primary-nn
run() { docker exec "$NN" bash -c "$1"; }

echo "==> Writing sample data to primary"
run '
set -e
head -c 200000 /dev/urandom > /tmp/part-1.dat
head -c 200000 /dev/urandom > /tmp/part-2.dat
head -c 200000 /dev/urandom > /tmp/part-3.dat
echo "seeded before daemon start" > /tmp/f1.txt

hdfs dfs -mkdir -p /warehouse/sales.db/orders /warehouse/sales.db/customers /tmp/scratch
hdfs dfs -put -f /tmp/f1.txt    /warehouse/sales.db/orders/f1.txt
hdfs dfs -put -f /tmp/part-1.dat /warehouse/sales.db/orders/part-1.dat
hdfs dfs -put -f /tmp/part-2.dat /warehouse/sales.db/orders/part-2.dat
hdfs dfs -put -f /tmp/part-3.dat /warehouse/sales.db/customers/part-3.dat
hdfs dfs -put -f /tmp/part-1.dat /tmp/scratch/excluded.dat
' 2>/dev/null

echo "==> Checkpointing namespace"
run '
set -e
hdfs dfsadmin -safemode enter
hdfs dfsadmin -saveNamespace
hdfs dfsadmin -safemode leave
' > /dev/null 2>&1

echo "==> Exporting fsimage to Delimited TSV and staging it"
run '
set -e
IMG=$(ls -1 /hadoop/dfs/name/current/fsimage_* | grep -v md5 | sort | tail -1)
TXID=$(basename "$IMG" | sed "s/fsimage_//")
hdfs oiv -i "$IMG" -o /tmp/fsimage.tsv -p Delimited -delimiter "|"
hdfs dfs -mkdir -p /artio-dr/seed-stage
hdfs dfs -rm -f -skipTrash "/artio-dr/seed-stage/*.tsv" || true
hdfs dfs -put -f /tmp/fsimage.tsv "/artio-dr/seed-stage/fsimage_${TXID}.tsv"
echo "staged fsimage_${TXID}.tsv"
' 2>/dev/null | tail -1

echo "==> Rolling edit log so replay has a finalized segment above the watermark"
run 'hdfs dfsadmin -rollEdits' 2>/dev/null | tail -1

echo "==> Primary is ready. Finalized edit segments:"
run 'ls -1 /hadoop/dfs/name/current/ | grep "^edits_" | tail -5'
