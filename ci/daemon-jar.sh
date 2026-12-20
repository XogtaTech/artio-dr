#!/bin/sh
# The daemon JAR carries none of the test fixtures' dependencies.
#
#   ci/daemon-jar.sh artio-dr-core/target/artio-dr-core-<version>-all.jar
#
# The secure-cluster fixtures (artio-drd/integration/secure-hadoop, and its
# cdp-floor variant at Cloudera 7.3.1 SP3's Hadoop 3.1 and Hive 3.1) stand in
# for a cluster: a KDC, a KMS, MiniDFS and a kerberized metastore with its
# embedded database. Their libraries are there to emulate the cluster and must
# never reach the shaded JAR the platform ships. Two checks:
#
#   1. no class from a library only the fixtures use (the embedded database,
#      Bouncy Castle, MiniKdc, MiniDFS, the KMS server, HCatalog, the
#      metastore server, Mockito, the fixture's own classes);
#   2. no Hadoop or Hive artifact at the release the cdp-floor fixture pins
#      (its POM properties), nor its libthrift or protobuf-java: the daemon's
#      own clients are Hadoop 3.4 and Hive 4.1.
#
# The release workflow (XogtaTech/artio, platform-release.yml) runs this on
# the JAR it publishes.
set -eu

jar=${1:?usage: ci/daemon-jar.sh <daemon JAR>}
root=$(CDPATH='' cd -- "$(dirname -- "$0")/.." && pwd)
floor="$root/artio-drd/integration/secure-hadoop/cdp-floor"

work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
unzip -Z1 "$jar" > "$work/entries"

bad=0

# 1. Classes of test-only libraries, by package (a shaded library need not
# keep its META-INF/maven entry).
for prefix in \
	org/apache/derby/ \
	org/bouncycastle/ \
	org/apache/hadoop/minikdc/ \
	org/apache/hadoop/hdfs/MiniDFSCluster \
	org/apache/hadoop/crypto/key/kms/server/ \
	org/apache/hive/hcatalog/ \
	org/apache/hadoop/hive/metastore/HiveMetaStore.class \
	org/mockito/ \
	com/xogtatech/artio/acceptance/; do
	n=$(awk -v p="$prefix" 'index($0, p) == 1 { n++ } END { print n + 0 }' "$work/entries")
	if [ "$n" -gt 0 ]; then
		echo "daemon JAR: $n entries under $prefix (test-only)"
		bad=$((bad + 1))
	fi
done

# 2. Artifacts at the fixture's floor releases, from the JAR's Maven entries.
prop() { sed -n "s:.*<$1>\(.*\)</$1>.*:\1:p" "$2" | sed -n 1p; }
hadoop=$(prop hadoop.version "$floor/pom.xml")
hive=$(prop hive.version "$floor/hms-server/pom.xml")
[ -n "$hadoop" ] && [ -n "$hive" ] || { echo "no hadoop.version or hive.version in $floor"; exit 1; }

grep '^META-INF/maven/.*/pom.properties$' "$work/entries" > "$work/poms" || true
while read -r entry; do
	unzip -p "$jar" "$entry" | tr -d '\r' |
		awk -F= '/^groupId=/ { g = $2 } /^artifactId=/ { a = $2 } /^version=/ { v = $2 } END { print g ":" a ":" v }'
done < "$work/poms" | sort -u > "$work/gavs"

awk -F: -v hadoop="$hadoop" -v hive="$hive" '
	($1 == "org.apache.hadoop" && $3 == hadoop) ||
	($1 ~ /^org\.apache\.hive/ && $3 == hive) ||
	($1 == "org.apache.thrift" && $2 == "libthrift" && $3 == "0.9.3") ||
	($1 == "com.google.protobuf" && $2 == "protobuf-java" && $3 == "2.5.0") { print }
' "$work/gavs" > "$work/floor"
if [ -s "$work/floor" ]; then
	echo "daemon JAR: artifacts at the cdp-floor fixture's releases (Hadoop $hadoop, Hive $hive):"
	sed 's/^/  /' "$work/floor"
	bad=$((bad + 1))
fi

if [ "$bad" -gt 0 ]; then
	echo "FAIL: $(basename "$jar") carries test-fixture dependencies"
	exit 1
fi
echo "ok: $(basename "$jar") ($(wc -l < "$work/gavs" | tr -d ' ') Maven artifacts) carries no test-fixture dependency"
