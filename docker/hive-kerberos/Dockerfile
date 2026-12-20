# Custom Hive image with Kerberos client, on Java 17 (Apache's Hive 3.1 image
# ships Java 8; Cloudera runs Hive 3.1 on Java 17).
# The JDK stage is pinned to amd64 so that the JDK copied from it matches the
# Hive image below.
# hadolint ignore=DL3029
FROM --platform=linux/amd64 eclipse-temurin:17-jre AS jdk
# The platform is pinned on purpose: Apache's hive:3.1.3 image is amd64 only.
# hadolint ignore=DL3029
FROM --platform=linux/amd64 apache/hive:3.1.3
# checkov:skip=CKV_DOCKER_2: test fixture only; the compose cluster's metastore services define their healthchecks in docker-compose.yml.
# checkov:skip=CKV_DOCKER_3: test fixture only; apache/hive's entrypoint and the compose services set the runtime user, and the apt step below needs root.
SHELL ["/bin/bash", "-o", "pipefail", "-c"]
COPY --from=jdk /opt/java/openjdk /opt/jdk17
ENV JAVA_HOME=/opt/jdk17 PATH=/opt/jdk17/bin:$PATH
# Java 17, the only Java Artio supports; Hadoop needs these module flags on it
# (as Cloudera adds them on its Java 17 clusters). Every JVM here reads them.
ENV JDK_JAVA_OPTIONS="--add-opens=java.base/java.lang=ALL-UNNAMED --add-opens=java.base/java.lang.reflect=ALL-UNNAMED --add-opens=java.base/java.lang.invoke=ALL-UNNAMED --add-opens=java.base/java.io=ALL-UNNAMED --add-opens=java.base/java.net=ALL-UNNAMED --add-opens=java.base/java.nio=ALL-UNNAMED --add-opens=java.base/java.util=ALL-UNNAMED --add-opens=java.base/java.util.concurrent=ALL-UNNAMED --add-opens=java.base/java.util.concurrent.atomic=ALL-UNNAMED --add-opens=java.base/java.util.regex=ALL-UNNAMED --add-opens=java.base/java.text=ALL-UNNAMED --add-opens=java.base/sun.nio.ch=ALL-UNNAMED --add-opens=java.base/sun.nio.cs=ALL-UNNAMED --add-opens=java.base/sun.security.action=ALL-UNNAMED --add-opens=java.base/sun.util.calendar=ALL-UNNAMED --add-opens=java.base/jdk.internal.loader=ALL-UNNAMED --add-opens=java.security.jgss/sun.security.krb5=ALL-UNNAMED --add-exports=java.security.jgss/sun.security.krb5=ALL-UNNAMED --add-opens=java.sql/java.sql=ALL-UNNAMED"

ENV KRB5_CONFIG=/etc/krb5.conf
ENV DEBIAN_FRONTEND=noninteractive

# Install Kerberos client tools
# Unpinned on purpose: the image takes the distribution's current security
# updates at each build rather than freezing package versions.
# hadolint ignore=DL3008
RUN apt-get update -qq && \
    apt-get install -y -qq --no-install-recommends krb5-user krb5-config 2>&1 | grep -v '^Setting up' && \
    rm -rf /var/lib/apt/lists/*

# Copy krb5.conf
COPY krb5.conf /etc/krb5.conf