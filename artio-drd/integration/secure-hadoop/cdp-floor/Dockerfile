# The secure acceptance run at Cloudera CDP 7.1.9's floor: Hadoop 3.1.4
# (NameNode, DataNode, KMS, KDC) and a kerberized Hive 3.1.3 metastore, on
# Java 8; against them, artio-drd's Go client and the Java daemon JAR's
# clients (Hadoop 3.4.3, Hive 4.1 metastore client) on Java 17, the daemon's
# own JVM. Built from the repository root by ../run.sh cdp-7.1.9.
FROM golang:1.26.11-bookworm AS go-builder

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
COPY pom.xml ./
COPY artio-dr-common ./artio-dr-common
COPY artio-dr-core/pom.xml ./artio-dr-core/pom.xml
COPY artio-dr-core/src ./artio-dr-core/src
COPY artio-dr-spark/pom.xml ./artio-dr-spark/pom.xml
COPY artio-dr-spark/src ./artio-dr-spark/src
RUN mvn -B -ntp -q -DskipTests package -pl artio-dr-core -am \
 && cp artio-dr-core/target/artio-dr-core-*-all.jar /dr/dr.jar
COPY artio-drd/integration/secure-hadoop/cdp-floor/dr-client/DrClientCheck.java /dr/check/
RUN mkdir -p /dr/classes && javac --release 17 -nowarn -d /dr/classes -cp /dr/dr.jar /dr/check/DrClientCheck.java

# Kerberized Hive 3.1.3 metastore on Hadoop 3.1.4, its own classpath, Java 8.
FROM maven:3.9.9-eclipse-temurin-8 AS hms-server

WORKDIR /hms-server
COPY artio-drd/integration/secure-hadoop/cdp-floor/hms-server/pom.xml ./pom.xml
COPY artio-drd/integration/secure-hadoop/cdp-floor/hms-server/src ./src
RUN mvn -B -ntp -q -DskipTests package dependency:copy-dependencies

# MiniKdc, MiniKMS and MiniDFS from Hadoop 3.1.4, Java 8.
FROM maven:3.9.9-eclipse-temurin-8 AS fixture

WORKDIR /fixture
COPY artio-drd/integration/secure-hadoop/src ./src
COPY artio-drd/integration/secure-hadoop/cdp-floor/pom.xml ./cdp-floor/pom.xml
RUN cd cdp-floor && mvn -B -ntp -q -DskipTests package dependency:copy-dependencies

COPY --from=hms-server /hms-server/target /hms-server/target
COPY --from=daemon /opt/java/openjdk /opt/jdk17
COPY --from=daemon /dr/dr.jar /opt/dr/dr.jar
COPY --from=daemon /dr/classes /opt/dr/classes
RUN mkdir -p /opt/dr/conf
COPY --from=go-builder /out/secure-hadoop-acceptance /opt/artio/secure-hadoop-acceptance
COPY artio-drd/integration/secure-hadoop/entrypoint.sh /opt/artio/entrypoint.sh

ENV FIXTURE_CP=/fixture/cdp-floor/target/classes:/fixture/cdp-floor/target/dependency/*
ENV HMS_SERVER_CLASSPATH=/hms-server/target/classes:/hms-server/target/dependency/*
ENV HMS_SERVER_MAIN=com.xogtatech.artio.acceptance.KerberizedHms3Server
ENV DR_JAVA=/opt/jdk17/bin/java
ENV DR_CLIENT_CLASSPATH=/opt/dr/conf:/opt/dr/classes:/opt/dr/dr.jar
ENTRYPOINT ["/bin/bash", "/opt/artio/entrypoint.sh"]
