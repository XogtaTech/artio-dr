#!/usr/bin/env bash
# Spark compatibility run: the daemon dispatches copy work to a real Spark
# standalone cluster, per Spark release and executor Java release.
#
# The driver is the daemon's own JVM (Java 17, the daemon JAR, the Spark
# release's jars), as on an edge node in client mode. The master and worker
# run that Spark release's distribution (Apache's apache/spark images) on the
# executor Java under test, so the executors are separate JVMs on Java 8, 11
# or 17. SparkDispatchCheck.java sends CopyTasks through the copy engine and
# checks every file arrived byte-identical. Everything it starts or builds is
# removed on exit.
#
#   SPARK_MATRIX="3.3.2:8 3.5.10:17" artio-dr-spark/integration/spark-compat/run.sh
#
# Each entry is <spark release>:<executor Java>. The default covers Cloudera
# CDP 7.1.9's Spark 3.3.2 on each JDK CDP supports, and Spark 3.5 (CDP 7.1.9
# SP2 CHF7 and later) on 8 and 17. Needs Docker and a JDK 17+ (javac); builds
# the JARs if they are missing.
set -euo pipefail

here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
root="$(cd "$here/../../.." && pwd)"
matrix=${SPARK_MATRIX:-"3.3.2:8 3.3.2:11 3.3.2:17 3.5.10:8 3.5.10:17"}
run="artio-dr-sparkcompat-$$"
stage="$(mktemp -d)"
images=()

cleanup() {
    status=$?
    if [ "$status" -ne 0 ]; then
        for c in $(docker ps -a --filter "label=$run" --format '{{.Names}}'); do
            echo "== logs: $c (last 60 lines)"
            docker logs --tail 60 "$c" 2>&1 || true
        done
    fi
    for c in $(docker ps -aq --filter "label=$run"); do docker rm -f "$c" >/dev/null 2>&1 || true; done
    docker network rm "$run" >/dev/null 2>&1 || true
    docker volume rm "$run" >/dev/null 2>&1 || true
    for i in "${images[@]}"; do docker image rm "$i" >/dev/null 2>&1 || true; done
    rm -rf "$stage"
    exit "$status"
}
trap cleanup EXIT

# The Spark distribution of each release: Apache's own images.
spark_image() {
    case "$1" in
    3.3.*) echo "apache/spark:v$1" ;;
    *) echo "apache/spark:$1-scala2.12-java17-ubuntu" ;;
    esac
}

core=$(ls "$root"/artio-dr-core/target/artio-dr-core-*-all.jar 2>/dev/null | sed -n 1p || true)
engine=$(ls "$root"/artio-dr-spark/target/artio-dr-spark-*-all.jar 2>/dev/null | sed -n 1p || true)
if [ -z "$core" ] || [ -z "$engine" ]; then
    (cd "$root" && mvn -B -ntp -q -DskipTests package -pl artio-dr-core,artio-dr-spark -am)
    core=$(ls "$root"/artio-dr-core/target/artio-dr-core-*-all.jar | sed -n 1p)
    engine=$(ls "$root"/artio-dr-spark/target/artio-dr-spark-*-all.jar | sed -n 1p)
fi

# The engine JAR must load on the oldest executor Java: class file 52 (Java 8).
# (Whole-input readers after each pipe: under pipefail, a reader that stops
# early, like head or od -N, can fail the run on the writer's SIGPIPE.)
classfile_major() {
    unzip -p "$engine" "$1" > "$stage/probe.class"
    od -An -tu1 -j7 -N1 "$stage/probe.class" | tr -d ' '
}
major=$(classfile_major com/xogtatech/artio/dr/spark/CopyPartitionExecutor.class)
common=$(classfile_major com/xogtatech/artio/dr/common/CopyTask.class)
[ "$major" = 52 ] && [ "$common" = 52 ] || { echo "copy engine class files are $major/$common, not 52 (Java 8)"; exit 1; }
echo "copy engine JAR: class file 52 (Java 8) for artio-dr-spark and artio-dr-common"

docker network create --label "$run" "$run" >/dev/null
docker volume create --label "$run" "$run" >/dev/null
mkdir -p "$stage/check/classes"
cp "$core" "$stage/check/dr.jar"
cp "$engine" "$stage/check/engine.jar"

# Spark's own module flags for a Java 17 driver (what spark-submit adds).
opens="--add-opens=java.base/java.lang=ALL-UNNAMED --add-opens=java.base/java.lang.invoke=ALL-UNNAMED
--add-opens=java.base/java.lang.reflect=ALL-UNNAMED --add-opens=java.base/java.io=ALL-UNNAMED
--add-opens=java.base/java.net=ALL-UNNAMED --add-opens=java.base/java.nio=ALL-UNNAMED
--add-opens=java.base/java.util=ALL-UNNAMED --add-opens=java.base/java.util.concurrent=ALL-UNNAMED
--add-opens=java.base/java.util.concurrent.atomic=ALL-UNNAMED --add-opens=java.base/sun.nio.ch=ALL-UNNAMED
--add-opens=java.base/sun.nio.cs=ALL-UNNAMED --add-opens=java.base/sun.security.action=ALL-UNNAMED
--add-opens=java.base/sun.util.calendar=ALL-UNNAMED"

passes=0
for entry in $matrix; do
    spark=${entry%%:*}
    jdk=${entry#*:}
    src_image=$(spark_image "$spark")
    cluster_image="$run-spark$spark-jdk$jdk:local"
    driver_image="$run-driver$spark:local"
    docker build -q -t "$cluster_image" - >/dev/null <<DOCKERFILE
FROM $src_image AS spark
FROM eclipse-temurin:$jdk-jre
COPY --from=spark /opt/spark /opt/spark
ENV SPARK_HOME=/opt/spark SPARK_NO_DAEMONIZE=1
DOCKERFILE
    images+=("$cluster_image")
    # The daemon's JVM: Java 17 and the release's Spark jars. Spark's Hadoop
    # client jars are dropped: the daemon JAR carries its own Hadoop client.
    docker build -q -t "$driver_image" - >/dev/null <<DOCKERFILE
FROM $src_image AS spark
FROM eclipse-temurin:17-jre
COPY --from=spark /opt/spark/jars /opt/spark/jars
RUN rm -f /opt/spark/jars/hadoop-client-api-*.jar /opt/spark/jars/hadoop-client-runtime-*.jar
DOCKERFILE
    images+=("$driver_image")
    if [ ! -f "$stage/check/classes/.built" ]; then
        docker create --name "$run-javac" --label "$run" "$driver_image" true >/dev/null
        docker cp "$run-javac:/opt/spark/jars" "$stage/sparkjars"
        docker rm -f "$run-javac" >/dev/null
        "${JAVA_HOME:+$JAVA_HOME/bin/}javac" --release 17 -nowarn -d "$stage/check/classes" \
            -cp "$stage/check/dr.jar:$stage/sparkjars/*" "$here/SparkDispatchCheck.java"
        touch "$stage/check/classes/.built"
        rm -rf "$stage/sparkjars"
    fi

    tag="s$(echo "$spark" | tr -d .)j$jdk"
    docker run -d --name "$run-$tag-master" --label "$run" --network "$run" --network-alias master \
        --hostname master "$cluster_image" /opt/spark/bin/spark-class org.apache.spark.deploy.master.Master \
        --host master --port 7077 --webui-port 8080 >/dev/null
    docker run -d --name "$run-$tag-worker" --label "$run" --network "$run" --network-alias worker \
        --hostname worker -v "$run:/data" "$cluster_image" /opt/spark/bin/spark-class \
        org.apache.spark.deploy.worker.Worker --cores 2 --memory 2g spark://master:7077 >/dev/null
    until docker logs "$run-$tag-worker" 2>&1 | grep 'Successfully registered with master' >/dev/null; do
        docker ps -q --filter "name=^$run-$tag-worker$" | grep . >/dev/null || { echo "worker exited"; exit 1; }
        sleep 1
    done
    executor_java=$(docker exec "$run-$tag-worker" java -version 2>&1 | sed -n 1p)

    docker create --name "$run-$tag-driver" --label "$run" --network "$run" --network-alias driver \
        --hostname driver -v "$run:/data" "$driver_image" \
        sh -c "rm -rf /data/src /data/dst && exec java $(echo $opens) -cp '/check/classes:/check/dr.jar:/check/engine.jar:/opt/spark/jars/*' \
            com.xogtatech.artio.dr.dispatch.SparkDispatchCheck spark://master:7077 /check/engine.jar $spark" >/dev/null
    docker cp "$stage/check" "$run-$tag-driver:/check"
    if ! docker start -a "$run-$tag-driver" > "$stage/$tag.log" 2>&1; then
        grep -vE '^\s*$' "$stage/$tag.log" | tail -60
        docker exec "$run-$tag-worker" sh -c 'tail -40 /opt/spark/work/*/*/stderr' 2>/dev/null || true
        echo "SPARK_COMPAT=FAIL spark=$spark executor-java=$jdk"
        exit 1
    fi
    launch=$(docker logs "$run-$tag-worker" 2>&1 | grep 'Launch command' | sed -n 1p | grep -oE '"[^"]*/bin/java"' || true)
    line=$(grep '^SPARK_COMPAT=PASS' "$stage/$tag.log")
    echo "$line executor: $executor_java via $launch"
    passes=$((passes + 1))
    for c in master worker driver; do docker rm -f "$run-$tag-$c" >/dev/null; done
    docker run --rm -v "$run:/data" "$cluster_image" sh -c 'rm -rf /data/*' >/dev/null
done
echo "SPARK_COMPAT_ALL=PASS combinations=$passes"
