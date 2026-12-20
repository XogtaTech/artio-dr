#!/bin/sh
# Both metastore acceptance runs, in one command:
#
#   1. artio-dr-core/integration/hms-compat/run.sh: the Java daemon replays
#      real notifications between Apache's Hive 3.1.3 and 4.2.1 images, plain
#      and Kerberos, and into Glue (moto). CI runs this one.
#   2. artio-drd/integration/secure-hadoop/run.sh: the Go daemon against a
#      kerberized Hive 4.2.1 metastore, MiniKMS and a Kerberized MiniDFS.
#
#   ci/hms-acceptance.sh
#
# Needs Docker and a JDK 17+. Each run removes the containers, networks and
# volumes it starts; the compatibility run also removes its KDC image.
set -eu

root=$(CDPATH='' cd -- "$(dirname -- "$0")/.." && pwd)

echo "== metastore compatibility (Java daemon)"
"$root/artio-dr-core/integration/hms-compat/run.sh"

echo "== kerberized HMS and HDFS acceptance (Go daemon)"
"$root/artio-drd/integration/secure-hadoop/run.sh"
