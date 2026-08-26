#!/usr/bin/env bash
# Runs Hive DDL against the primary metastore from a THROWAWAY container.
#
# Not inside artio-test-primary-hms: a second JVM in that emulated container
# reliably core-dumps the metastore itself.
#
#   ./hive-ddl.sh "CREATE TABLE ..."
set -euo pipefail
SQL=${1:?usage: hive-ddl.sh "<sql>"}
NET=${NET:-artio-test_artio-test-net}

docker run --rm --network "$NET" -i apache/hive:3.1.3 bash -c "
mkdir -p /tmp/hc
cat > /tmp/hc/hive-site.xml <<'XML'
<configuration>
  <property><name>hive.metastore.uris</name><value>thrift://primary-hms:9083</value></property>
  <property><name>fs.defaultFS</name><value>hdfs://primary-nn:8020</value></property>
  <property><name>hive.metastore.warehouse.dir</name><value>hdfs://primary-nn:8020/warehouse</value></property>
</configuration>
XML
HIVE_CONF_DIR=/tmp/hc /opt/hive/bin/hive -e \"$SQL\"
" 2>&1 | grep -viE '^SLF4J|Hive Session|^$'
