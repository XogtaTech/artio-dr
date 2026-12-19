#!/usr/bin/env bash
# Metastore compatibility run: DR's daemon JAR replays real notifications
# between Hive releases, over plain Thrift and Kerberos (SASL/GSSAPI), and
# into Glue (moto).
#
# Every metastore is Apache's own image (apache/hive:<release>), configured
# only through hive-site.xml and core-site.xml; no manifest of this
# repository depends on those releases. Per release it starts a plain source,
# a plain target and a kerberized target, plus one MIT KDC and moto, all on a
# private Docker network; ReplayCheck.java drives the matrix and prints one
# REPLAY line per source/target pair and one READ line per kerberized
# metastore. Everything it starts is removed on exit, the KDC image included.
#
#   HIVE_RELEASES="3.1.3 4.2.1" artio-dr-core/integration/hms-compat/run.sh
#
# Needs Docker and a JDK 17+ (javac). Builds the daemon JAR if it is missing.
set -euo pipefail

here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
root="$(cd "$here/../../.." && pwd)"
releases=${HIVE_RELEASES:-"3.1.3 4.2.1"}
moto_image=${MOTO_IMAGE:-motoserver/moto:5.1.4}
jre_image=${JRE_IMAGE:-eclipse-temurin:17-jre}
realm=ARTIO.TEST
run="artio-dr-hmscompat-$$"
kdc_image="$run-kdc:local"
stage="$(mktemp -d)"

cleanup() {
    status=$?
    if [ "$status" -ne 0 ]; then
        for c in $(docker ps -a --filter "label=$run" --format '{{.Names}}'); do
            echo "== logs: $c (last 40 lines)"
            docker logs --tail 40 "$c" 2>&1 || true
        done
    fi
    for c in $(docker ps -aq --filter "label=$run"); do docker rm -f "$c" >/dev/null 2>&1 || true; done
    docker network rm "$run" >/dev/null 2>&1 || true
    docker volume rm "$run" >/dev/null 2>&1 || true
    docker image rm "$kdc_image" >/dev/null 2>&1 || true
    for i in "${hive_images[@]}"; do docker image rm "$i" >/dev/null 2>&1 || true; done
    rm -rf "$stage"
    exit "$status"
}
trap cleanup EXIT

jar=$(ls "$root"/artio-dr-core/target/artio-dr-core-*-all.jar 2>/dev/null | head -1 || true)
if [ -z "$jar" ]; then
    (cd "$root" && mvn -B -ntp -q -DskipTests package -pl artio-dr-core -am)
    jar=$(ls "$root"/artio-dr-core/target/artio-dr-core-*-all.jar | head -1)
fi
mkdir -p "$stage/check/classes" "$stage/conf"
cp "$jar" "$stage/check/dr.jar"
"${JAVA_HOME:+$JAVA_HOME/bin/}javac" --release 17 -nowarn -d "$stage/check/classes" -cp "$jar" "$here/ReplayCheck.java"

tags=()
principals="client=client"
for v in $releases; do
    t=$(echo "$v" | tr -d .)
    tags+=("$t=$v")
    principals="$principals hms${t}k=hive/hms${t}k"
done

property() { printf '  <property><name>%s</name><value>%s</value></property>\n' "$1" "$2"; }
for v in $releases; do
    t=$(echo "$v" | tr -d .)
    for kind in "" d k; do
        name="hms$t$kind"
        mkdir -p "$stage/conf/$name"
        {
            echo '<configuration>'
            property hive.metastore.warehouse.dir file:///tmp/artio/warehouse
            property hive.metastore.transactional.event.listeners org.apache.hive.hcatalog.listener.DbNotificationListener
            property hive.metastore.event.db.notification.api.auth false
            if [ "$kind" = k ]; then
                property hive.metastore.sasl.enabled true
                property hive.metastore.kerberos.keytab.file "/shared/$name.keytab"
                property hive.metastore.kerberos.principal "hive/$name@$realm"
            fi
            echo '</configuration>'
        } > "$stage/conf/$name/hive-site.xml"
        {
            echo '<configuration>'
            if [ "$kind" = k ]; then
                property hadoop.security.authentication kerberos
                property hadoop.security.authorization true
            fi
            echo '</configuration>'
        } > "$stage/conf/$name/core-site.xml"
    done
done

docker build -q -t "$kdc_image" -f "$here/Dockerfile.kdc" "$here" >/dev/null

# Every metastore runs on Java 17, as Cloudera runs Hive 3.1 and as Artio
# supports. Apache's Hive 3.1 images ship Java 8, so for those the run
# puts Java 17 under the same Hive install, with the module flags Hive 3.1
# and Hadoop 3.1 need on it; Hive 4 images already run a newer Java.
hive_image() { # release -> image
    case "$1" in
    3.*) echo "$run-hive$1-jdk17:local" ;;
    *) echo "apache/hive:$1" ;;
    esac
}
hive_images=()
opens="--add-opens=java.base/java.lang=ALL-UNNAMED --add-opens=java.base/java.lang.reflect=ALL-UNNAMED --add-opens=java.base/java.lang.invoke=ALL-UNNAMED --add-opens=java.base/java.io=ALL-UNNAMED --add-opens=java.base/java.net=ALL-UNNAMED --add-opens=java.base/java.nio=ALL-UNNAMED --add-opens=java.base/java.util=ALL-UNNAMED --add-opens=java.base/java.util.concurrent=ALL-UNNAMED --add-opens=java.base/java.util.concurrent.atomic=ALL-UNNAMED --add-opens=java.base/java.util.regex=ALL-UNNAMED --add-opens=java.base/java.text=ALL-UNNAMED --add-opens=java.base/sun.nio.ch=ALL-UNNAMED --add-opens=java.base/sun.nio.cs=ALL-UNNAMED --add-opens=java.base/sun.security.action=ALL-UNNAMED --add-opens=java.base/sun.util.calendar=ALL-UNNAMED --add-opens=java.base/jdk.internal.loader=ALL-UNNAMED --add-opens=java.security.jgss/sun.security.krb5=ALL-UNNAMED --add-exports=java.security.jgss/sun.security.krb5=ALL-UNNAMED --add-opens=java.sql/java.sql=ALL-UNNAMED"
for v in $releases; do
    case "$v" in 3.*) ;; *) continue ;; esac
    # Apache publishes the Hive 3.1 images for amd64 only; the JDK must match.
    docker build -q --platform linux/amd64 -t "$(hive_image "$v")" - >/dev/null <<DOCKERFILE
FROM eclipse-temurin:17-jre AS jdk
FROM apache/hive:$v
COPY --from=jdk /opt/java/openjdk /opt/jdk17
ENV JAVA_HOME=/opt/jdk17 PATH=/opt/jdk17/bin:\$PATH JDK_JAVA_OPTIONS="$opens"
DOCKERFILE
    hive_images+=("$(hive_image "$v")")
done
docker network create --label "$run" "$run" >/dev/null
docker volume create --label "$run" "$run" >/dev/null

docker run -d --name "$run-kdc" --label "$run" --network "$run" --network-alias kdc --hostname kdc \
    -v "$run:/shared" -e REALM="$realm" -e PRINCIPALS="$principals" "$kdc_image" >/dev/null
until docker exec "$run-kdc" test -f /shared/kdc.ready; do
    docker ps -q --filter "name=^$run-kdc$" | grep -q . || { echo "KDC exited"; exit 1; }
    sleep 1
done
docker cp "$stage/conf" "$run-kdc:/shared/conf"
docker exec "$run-kdc" chmod -R a+rX /shared/conf

docker run -d --name "$run-moto" --label "$run" --network "$run" --network-alias moto "$moto_image" >/dev/null

for v in $releases; do
    t=$(echo "$v" | tr -d .)
    for kind in "" d k; do
        name="hms$t$kind"
        docker run -d --name "$run-$name" --label "$run" --network "$run" --network-alias "$name" --hostname "$name" \
            -v "$run:/shared:ro" -e SERVICE_NAME=metastore -e HIVE_CUSTOM_CONF_DIR="/shared/conf/$name" \
            -e SERVICE_OPTS="-Xmx512m -Djava.security.krb5.conf=/shared/krb5.conf" \
            "$(hive_image "$v")" >/dev/null
    done
done

# Each metastore initialises its Derby schema, then listens on 9083.
deadline=$((SECONDS + ${HMS_START_TIMEOUT:-600}))
for v in $releases; do
    t=$(echo "$v" | tr -d .)
    for kind in "" d k; do
        name="hms$t$kind"
        until docker exec "$run-$name" bash -c 'exec 3<>/dev/tcp/127.0.0.1/9083' 2>/dev/null; do
            docker ps -q --filter "name=^$run-$name$" | grep -q . || { echo "$name (apache/hive:$v) exited"; exit 1; }
            [ "$SECONDS" -lt "$deadline" ] || { echo "$name (apache/hive:$v) did not listen on 9083"; exit 1; }
            sleep 2
        done
        echo "metastore $name (apache/hive:$v) is up on $(docker exec "$run-$name" java -version 2>&1 | grep -v JDK_JAVA_OPTIONS | sed -n 1p)"
    done
done

docker create --name "$run-check" --label "$run" --network "$run" -v "$run:/shared:ro" "$jre_image" \
    java -Djava.security.krb5.conf=/shared/krb5.conf -cp /check/classes:/check/dr.jar \
    com.xogtatech.artio.dr.sink.ReplayCheck "$realm" /shared/client.keytab http://moto:5000 "${tags[@]}" >/dev/null
docker cp "$stage/check" "$run-check:/check"
docker start -a "$run-check" 2>&1 | tee "$stage/check.log" | grep -E '^(source|REPLAY|READ|HMS_COMPAT|Exception|Caused by|java\.|\s+at com\.xogtatech)'
grep -q '^HMS_COMPAT=PASS' "$stage/check.log"

# Iceberg 1.5.2 tables on the Hive 3.1 metastore (the releases of Cloudera
# Base on premises 7.3.1 SP3). Iceberg writes lake.events through HiveCatalog on the source
# metastore, from one container (the primary site's filesystem). DR's copy
# is the table's directory, byte for byte, into another container (the DR
# site's filesystem, same path); DR's metastore path replays the source's
# events into the DR metastore; Iceberg 1.5.2 then reads every row there.
case " $releases " in *" 3.1.3 "*) ;; *) exit 0 ;; esac
hive3="$(hive_image 3.1.3)"
mkdir -p "$stage/ice/classes" "$stage/lib"
mvn -B -ntp -q dependency:copy -Dartifact=org.apache.iceberg:iceberg-hive-runtime:1.5.2 -DoutputDirectory="$stage/ice"
mvn -B -ntp -q dependency:copy -Dartifact=org.apache.hadoop:hadoop-common:3.1.4 -DoutputDirectory="$stage/lib"
"${JAVA_HOME:+$JAVA_HOME/bin/}javac" --release 17 -nowarn -d "$stage/ice/classes" \
    -cp "$stage/ice/iceberg-hive-runtime-1.5.2.jar:$stage/lib/hadoop-common-3.1.4.jar" "$here/iceberg/IcebergTableCheck.java"
"${JAVA_HOME:+$JAVA_HOME/bin/}javac" --release 17 -nowarn -d "$stage/check/classes" -cp "$stage/check/dr.jar" \
    "$here/iceberg/IcebergReplay.java"
ice_cp="/ice/classes:/ice/iceberg-hive-runtime-1.5.2.jar:/opt/hive/lib/*:/opt/hadoop/share/hadoop/common/*:/opt/hadoop/share/hadoop/common/lib/*:/opt/hadoop/share/hadoop/hdfs/*:/opt/hadoop/share/hadoop/mapreduce/*"
iceberg() { # name, args...
    local name=$1; shift
    docker create --name "$run-$name" --label "$run" --network "$run" --entrypoint java "$hive3" \
        -cp "$ice_cp" com.xogtatech.artio.dr.compat.IcebergTableCheck "$@" >/dev/null
    docker cp "$stage/ice" "$run-$name:/ice"
}
iceberg ice-primary write thrift://hms313:9083 file:/tmp/ice
docker start -a "$run-ice-primary" 2>&1 | tee "$stage/ice-primary.log" | grep -E '^ICEBERG|Exception|Caused by'
grep -q '^ICEBERG_WRITE' "$stage/ice-primary.log"
docker cp "$run-ice-primary:/tmp/ice" "$stage/ice-copy"
echo "copied the table directory to the DR site: $(find "$stage/ice-copy" -type f | wc -l | tr -d ' ') files" \
     "($(find "$stage/ice-copy" -name '*.parquet' | wc -l | tr -d ' ') Parquet data files," \
     "$(find "$stage/ice-copy" -name '*.metadata.json' | wc -l | tr -d ' ') metadata versions)"
docker rm -f "$run-ice-primary" >/dev/null

docker create --name "$run-ice-replay" --label "$run" --network "$run" "$jre_image" \
    java -cp /check/classes:/check/dr.jar com.xogtatech.artio.dr.sink.IcebergReplay \
    thrift://hms313:9083 thrift://hms313d:9083 0 file:/tmp/ice file:/tmp/ice >/dev/null
docker cp "$stage/check" "$run-ice-replay:/check"
docker start -a "$run-ice-replay" 2>&1 | tee "$stage/ice-replay.log" | grep -E '^ICEBERG|Exception|Caused by|AssertionError'
grep -q '^ICEBERG_REPLAY=PASS' "$stage/ice-replay.log"

iceberg ice-dr read thrift://hms313d:9083 150 11175
docker cp "$stage/ice-copy" "$run-ice-dr:/tmp/ice"
docker start -a "$run-ice-dr" 2>&1 | tee "$stage/ice-dr.log" | grep -E '^ICEBERG|Exception|Caused by|AssertionError'
grep -q '^ICEBERG_READ=PASS' "$stage/ice-dr.log"
echo "ICEBERG_COMPAT=PASS iceberg 1.5.2 on hive 3.1.3: written on the primary, replicated, read on DR"
