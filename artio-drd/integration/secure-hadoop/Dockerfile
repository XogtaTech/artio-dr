FROM golang:1.26.12-bookworm AS go-builder

WORKDIR /src/artio-drd
COPY artio-drd/go.mod artio-drd/go.sum ./
COPY artio-drd/vendor ./vendor
COPY artio-drd/internal ./internal
COPY artio-drd/cmd ./cmd
COPY artio-drd/integration/secure-hadoop/cmd/acceptance ./cmd/acceptance
RUN CGO_ENABLED=0 go build -mod=vendor \
    -o /out/secure-hadoop-acceptance \
    ./cmd/acceptance

# Kerberized Hive Metastore — Hive 4.2 on Hadoop 3.4, on a deliberately
# ISOLATED classpath (its own JVM, forked by the fixture). Built and run on
# Java 21, which Hive 4.2 and Derby's fixed releases need.
FROM maven:3.9.9-eclipse-temurin-21 AS hms-server

WORKDIR /hms-server
# Maven fetches from Maven Central here. Its local repository is the BuildKit
# cache "artio-m2", shared by every Maven stage (named file locks keep the
# concurrent stages apart) and carried between CI runs by ci/m2-cache.sh. The
# resolver retries 429 and 5xx answers, waiting as Retry-After asks: Maven
# reads MAVEN_ARGS, and an ARG is in the environment of the stage's RUNs only.
ARG MAVEN_ARGS="-Daether.connector.http.retryHandler.count=5 -Daether.connector.http.retryHandler.interval=10000 -Daether.connector.http.retryHandler.serviceUnavailable=429,502,503,504 -Daether.syncContext.named.factory=file-lock -Daether.syncContext.named.nameMapper=file-gav"
COPY artio-drd/integration/secure-hadoop/hms-server/pom.xml ./pom.xml
COPY artio-drd/integration/secure-hadoop/hms-server/src ./src
RUN --mount=type=cache,id=artio-m2,target=/root/.m2/repository mvn -B -DskipTests package dependency:copy-dependencies

# MiniDFS/KMS fixture — Hadoop 3.4.3 classpath
FROM maven:3.9.9-eclipse-temurin-17 AS fixture
# checkov:skip=CKV_DOCKER_2: test fixture only; a one-shot acceptance run (run.sh) whose exit status is the result, not a long-running service.
# checkov:skip=CKV_DOCKER_3: test fixture only; MiniKdc, MiniDFS and the KMS write under root-owned build directories inside this throwaway container, which is never shipped.

WORKDIR /fixture
ARG MAVEN_ARGS="-Daether.connector.http.retryHandler.count=5 -Daether.connector.http.retryHandler.interval=10000 -Daether.connector.http.retryHandler.serviceUnavailable=429,502,503,504 -Daether.syncContext.named.factory=file-lock -Daether.syncContext.named.nameMapper=file-gav"
COPY artio-drd/integration/secure-hadoop/pom.xml ./pom.xml
COPY artio-drd/integration/secure-hadoop/src ./src
RUN --mount=type=cache,id=artio-m2,target=/root/.m2/repository mvn -B -DskipTests package dependency:copy-dependencies

COPY --from=hms-server /hms-server/target /hms-server/target
COPY --from=hms-server /opt/java/openjdk /opt/jdk21
ENV HMS_JAVA=/opt/jdk21/bin/java

COPY --from=go-builder /out/secure-hadoop-acceptance /opt/artio/secure-hadoop-acceptance

COPY artio-drd/integration/secure-hadoop/entrypoint.sh /opt/artio/entrypoint.sh
ENV FIXTURE_CP=/fixture/target/classes:/fixture/target/dependency/*
ENV HMS_SERVER_CLASSPATH=/hms-server/target/classes:/hms-server/target/dependency/*
# Java 17, the only Java Artio supports; Hadoop needs these module flags on it
# (as Cloudera adds them on its Java 17 clusters). Every JVM here reads them.
ENV JDK_JAVA_OPTIONS="--add-opens=java.base/java.lang=ALL-UNNAMED --add-opens=java.base/java.lang.reflect=ALL-UNNAMED --add-opens=java.base/java.lang.invoke=ALL-UNNAMED --add-opens=java.base/java.io=ALL-UNNAMED --add-opens=java.base/java.net=ALL-UNNAMED --add-opens=java.base/java.nio=ALL-UNNAMED --add-opens=java.base/java.util=ALL-UNNAMED --add-opens=java.base/java.util.concurrent=ALL-UNNAMED --add-opens=java.base/java.util.concurrent.atomic=ALL-UNNAMED --add-opens=java.base/java.util.regex=ALL-UNNAMED --add-opens=java.base/java.text=ALL-UNNAMED --add-opens=java.base/sun.nio.ch=ALL-UNNAMED --add-opens=java.base/sun.nio.cs=ALL-UNNAMED --add-opens=java.base/sun.security.action=ALL-UNNAMED --add-opens=java.base/sun.util.calendar=ALL-UNNAMED --add-opens=java.base/jdk.internal.loader=ALL-UNNAMED --add-opens=java.security.jgss/sun.security.krb5=ALL-UNNAMED --add-exports=java.security.jgss/sun.security.krb5=ALL-UNNAMED --add-opens=java.sql/java.sql=ALL-UNNAMED"
# nosemgrep: dockerfile.security.missing-user-entrypoint.missing-user-entrypoint -- test fixture only; a throwaway acceptance container, never shipped (see the checkov skips above).
ENTRYPOINT ["/bin/bash", "/opt/artio/entrypoint.sh"]
