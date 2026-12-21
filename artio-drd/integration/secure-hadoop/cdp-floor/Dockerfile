# The secure acceptance run at the Hadoop 3.1 and Hive 3.1 of Cloudera Base on
# premises 7.3.1 SP3: Hadoop 3.1.4 (NameNode, DataNode, KMS, KDC) and a
# kerberized Hive 3.1.3 metastore, on Java 17 as Cloudera runs them; against
# them, artio-drd's Go client and the Java daemon JAR's clients (Hadoop 3.4.3,
# Hive 4.1 metastore client), also on Java 17. Built from the repository root
# by ../run.sh cdp-floor.
FROM golang:1.26.12-bookworm AS go-builder

WORKDIR /src/artio-drd
COPY artio-drd/go.mod artio-drd/go.sum ./
COPY artio-drd/vendor ./vendor
COPY artio-drd/internal ./internal
COPY artio-drd/cmd ./cmd
COPY artio-drd/integration/secure-hadoop/cmd/acceptance ./cmd/acceptance
RUN CGO_ENABLED=0 go build -mod=vendor -o /out/secure-hadoop-acceptance ./cmd/acceptance

# The daemon JAR, built from this checkout, and the client check against it.
FROM maven:3.9.9-eclipse-temurin-17 AS daemon

WORKDIR /dr
# Maven fetches from Maven Central here. Its local repository is the BuildKit
# cache "artio-m2", shared by every Maven stage (named file locks keep the
# concurrent stages apart) and carried between CI runs by ci/m2-cache.sh. The
# resolver retries 429 and 5xx answers, waiting as Retry-After asks: Maven
# reads MAVEN_ARGS, and an ARG is in the environment of the stage's RUNs only.
ARG MAVEN_ARGS="-Daether.connector.http.retryHandler.count=5 -Daether.connector.http.retryHandler.interval=10000 -Daether.connector.http.retryHandler.serviceUnavailable=429,502,503,504 -Daether.syncContext.named.factory=file-lock -Daether.syncContext.named.nameMapper=file-gav"
COPY pom.xml ./
COPY artio-dr-common ./artio-dr-common
COPY artio-dr-core/pom.xml ./artio-dr-core/pom.xml
COPY artio-dr-core/src ./artio-dr-core/src
COPY artio-dr-spark/pom.xml ./artio-dr-spark/pom.xml
COPY artio-dr-spark/src ./artio-dr-spark/src
RUN --mount=type=cache,id=artio-m2,target=/root/.m2/repository mvn -B -ntp -q -DskipTests package -pl artio-dr-core -am \
 && cp artio-dr-core/target/artio-dr-core-*-all.jar /dr/dr.jar
COPY artio-drd/integration/secure-hadoop/cdp-floor/dr-client/DrClientCheck.java /dr/check/
RUN mkdir -p /dr/classes && javac --release 17 -nowarn -d /dr/classes -cp /dr/dr.jar /dr/check/DrClientCheck.java

# Kerberized Hive 3.1.3 metastore on Hadoop 3.1.4, its own classpath.
FROM maven:3.9.9-eclipse-temurin-17 AS hms-server

WORKDIR /hms-server
ARG MAVEN_ARGS="-Daether.connector.http.retryHandler.count=5 -Daether.connector.http.retryHandler.interval=10000 -Daether.connector.http.retryHandler.serviceUnavailable=429,502,503,504 -Daether.syncContext.named.factory=file-lock -Daether.syncContext.named.nameMapper=file-gav"
COPY artio-drd/integration/secure-hadoop/cdp-floor/hms-server/pom.xml ./pom.xml
COPY artio-drd/integration/secure-hadoop/cdp-floor/hms-server/src ./src
RUN --mount=type=cache,id=artio-m2,target=/root/.m2/repository mvn -B -ntp -q -DskipTests package dependency:copy-dependencies

# MiniKdc, MiniKMS and MiniDFS from Hadoop 3.1.4.
FROM maven:3.9.9-eclipse-temurin-17 AS fixture
# checkov:skip=CKV_DOCKER_2: test fixture only; a one-shot acceptance run (run.sh) whose exit status is the result, not a long-running service.
# checkov:skip=CKV_DOCKER_3: test fixture only; MiniKdc, MiniDFS and the KMS write under root-owned build directories inside this throwaway container, which is never shipped.

WORKDIR /fixture
ARG MAVEN_ARGS="-Daether.connector.http.retryHandler.count=5 -Daether.connector.http.retryHandler.interval=10000 -Daether.connector.http.retryHandler.serviceUnavailable=429,502,503,504 -Daether.syncContext.named.factory=file-lock -Daether.syncContext.named.nameMapper=file-gav"
COPY artio-drd/integration/secure-hadoop/src ./src
COPY artio-drd/integration/secure-hadoop/cdp-floor/pom.xml ./cdp-floor/pom.xml
COPY artio-drd/integration/secure-hadoop/cdp-floor/backport ./cdp-floor/backport
WORKDIR /fixture/cdp-floor
RUN --mount=type=cache,id=artio-m2,target=/root/.m2/repository mvn -B -ntp -q -DskipTests package dependency:copy-dependencies
WORKDIR /fixture

COPY --from=hms-server /hms-server/target /hms-server/target
COPY --from=daemon /dr/dr.jar /opt/dr/dr.jar
COPY --from=daemon /dr/classes /opt/dr/classes
RUN mkdir -p /opt/dr/conf
COPY --from=go-builder /out/secure-hadoop-acceptance /opt/artio/secure-hadoop-acceptance
COPY artio-drd/integration/secure-hadoop/entrypoint.sh /opt/artio/entrypoint.sh

ENV FIXTURE_CP=/fixture/cdp-floor/target/classes:/fixture/cdp-floor/target/dependency/*
ENV HMS_SERVER_CLASSPATH=/hms-server/target/classes:/hms-server/target/dependency/*
ENV HMS_SERVER_MAIN=com.xogtatech.artio.acceptance.KerberizedHms3Server
ENV DR_JAVA=/opt/java/openjdk/bin/java
ENV DR_CLIENT_CLASSPATH=/opt/dr/conf:/opt/dr/classes:/opt/dr/dr.jar
# Hadoop 3.1 and Hive 3.1 reach into the JDK's internals; on Java 17 they
# need what Cloudera's Java 17 support adds to every daemon's JVM. Every JVM
# in the container picks these up (the fixture and the metastore it forks).
ENV JDK_JAVA_OPTIONS="--add-opens=java.base/java.lang=ALL-UNNAMED --add-opens=java.base/java.lang.reflect=ALL-UNNAMED --add-opens=java.base/java.lang.invoke=ALL-UNNAMED --add-opens=java.base/java.io=ALL-UNNAMED --add-opens=java.base/java.net=ALL-UNNAMED --add-opens=java.base/java.nio=ALL-UNNAMED --add-opens=java.base/java.util=ALL-UNNAMED --add-opens=java.base/java.util.concurrent=ALL-UNNAMED --add-opens=java.base/java.util.concurrent.atomic=ALL-UNNAMED --add-opens=java.base/java.util.regex=ALL-UNNAMED --add-opens=java.base/java.text=ALL-UNNAMED --add-opens=java.base/sun.nio.ch=ALL-UNNAMED --add-opens=java.base/sun.nio.cs=ALL-UNNAMED --add-opens=java.base/sun.security.action=ALL-UNNAMED --add-opens=java.base/sun.util.calendar=ALL-UNNAMED --add-opens=java.base/jdk.internal.loader=ALL-UNNAMED --add-opens=java.security.jgss/sun.security.krb5=ALL-UNNAMED --add-exports=java.security.jgss/sun.security.krb5=ALL-UNNAMED --add-opens=java.sql/java.sql=ALL-UNNAMED"
# nosemgrep: dockerfile.security.missing-user-entrypoint.missing-user-entrypoint -- test fixture only; a throwaway acceptance container, never shipped (see the checkov skips above).
ENTRYPOINT ["/bin/bash", "/opt/artio/entrypoint.sh"]
