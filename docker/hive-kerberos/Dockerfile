# Custom Hive image with Kerberos client, on Java 17 (Apache's Hive 3.1 image
# ships Java 8; Cloudera runs Hive 3.1 on Java 17).
FROM --platform=linux/amd64 eclipse-temurin:17-jre AS jdk
FROM --platform=linux/amd64 apache/hive:3.1.3
COPY --from=jdk /opt/java/openjdk /opt/jdk17
ENV JAVA_HOME=/opt/jdk17 PATH=/opt/jdk17/bin:$PATH
# Java 17, the only Java Artio supports; Hadoop needs these module flags on it
# (as Cloudera adds them on its Java 17 clusters). Every JVM here reads them.
ENV JDK_JAVA_OPTIONS="--add-opens=java.base/java.lang=ALL-UNNAMED --add-opens=java.base/java.lang.reflect=ALL-UNNAMED --add-opens=java.base/java.lang.invoke=ALL-UNNAMED --add-opens=java.base/java.io=ALL-UNNAMED --add-opens=java.base/java.net=ALL-UNNAMED --add-opens=java.base/java.nio=ALL-UNNAMED --add-opens=java.base/java.util=ALL-UNNAMED --add-opens=java.base/java.util.concurrent=ALL-UNNAMED --add-opens=java.base/java.util.concurrent.atomic=ALL-UNNAMED --add-opens=java.base/java.util.regex=ALL-UNNAMED --add-opens=java.base/java.text=ALL-UNNAMED --add-opens=java.base/sun.nio.ch=ALL-UNNAMED --add-opens=java.base/sun.nio.cs=ALL-UNNAMED --add-opens=java.base/sun.security.action=ALL-UNNAMED --add-opens=java.base/sun.util.calendar=ALL-UNNAMED --add-opens=java.base/jdk.internal.loader=ALL-UNNAMED --add-opens=java.security.jgss/sun.security.krb5=ALL-UNNAMED --add-exports=java.security.jgss/sun.security.krb5=ALL-UNNAMED --add-opens=java.sql/java.sql=ALL-UNNAMED"

ENV KRB5_CONFIG=/etc/krb5.conf
ENV DEBIAN_FRONTEND=noninteractive

# Install Kerberos client tools
RUN apt-get update -qq && \
    apt-get install -y -qq krb5-user krb5-config 2>&1 | grep -v '^Setting up' && \
    rm -rf /var/lib/apt/lists/*

# Copy krb5.conf
COPY krb5.conf /etc/krb5.conf