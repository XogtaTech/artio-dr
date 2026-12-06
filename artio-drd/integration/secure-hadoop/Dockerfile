FROM golang:1.26.11-bookworm AS go-builder

WORKDIR /src/artio-drd
COPY artio-drd/go.mod artio-drd/go.sum ./
COPY artio-drd/vendor ./vendor
COPY artio-drd/internal ./internal
COPY artio-drd/cmd ./cmd
COPY artio-drd/integration/secure-hadoop/cmd/acceptance ./cmd/acceptance
RUN CGO_ENABLED=0 go build -mod=vendor \
    -o /out/secure-hadoop-acceptance \
    ./cmd/acceptance

# MiniDFS/KMS fixture — Hadoop 3.4.1 classpath
FROM maven:3.9.9-eclipse-temurin-11 AS fixture

WORKDIR /fixture
COPY artio-drd/integration/secure-hadoop/pom.xml ./pom.xml
COPY artio-drd/integration/secure-hadoop/src ./src
RUN mvn -B -DskipTests package dependency:copy-dependencies

# Kerberized Hive Metastore — deliberately ISOLATED classpath: Hive 3.1.3 and
# Hadoop 3.4.1 cannot share a JVM's guava/protobuf.
WORKDIR /hms-server
COPY artio-drd/integration/secure-hadoop/hms-server/pom.xml ./pom.xml
COPY artio-drd/integration/secure-hadoop/hms-server/src ./src
RUN mvn -B -DskipTests package dependency:copy-dependencies

COPY --from=go-builder /out/secure-hadoop-acceptance /opt/artio/secure-hadoop-acceptance

COPY artio-drd/integration/secure-hadoop/entrypoint.sh /opt/artio/entrypoint.sh
ENV FIXTURE_CP=/fixture/target/classes:/fixture/target/dependency/*
ENV HMS_SERVER_CLASSPATH=/hms-server/target/classes:/hms-server/target/dependency/*
ENTRYPOINT ["/bin/bash", "/opt/artio/entrypoint.sh"]
