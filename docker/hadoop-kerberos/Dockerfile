# Custom Hadoop image with Kerberos client pre-installed
# Use Ubuntu 22.04 as base (working repos) and install Hadoop manually
# The platform is pinned on purpose: JAVA_HOME below is the amd64 OpenJDK path.
# hadolint ignore=DL3029
FROM --platform=linux/amd64 ubuntu:22.04
# checkov:skip=CKV_DOCKER_2: test fixture only; a base for the compose cluster's NameNode and DataNode services, each of which defines its own healthcheck in docker-compose.yml.
SHELL ["/bin/bash", "-o", "pipefail", "-c"]

ENV KRB5_CONFIG=/etc/krb5.conf
ENV DEBIAN_FRONTEND=noninteractive
ENV HADOOP_VERSION=3.3.6
ENV HADOOP_HOME=/opt/hadoop
ENV PATH=$PATH:$HADOOP_HOME/bin:$HADOOP_HOME/sbin
ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64
# Java 17, the only Java Artio supports; Hadoop needs these module flags on it
# (as Cloudera adds them on its Java 17 clusters). Every JVM here reads them.
ENV JDK_JAVA_OPTIONS="--add-opens=java.base/java.lang=ALL-UNNAMED --add-opens=java.base/java.lang.reflect=ALL-UNNAMED --add-opens=java.base/java.lang.invoke=ALL-UNNAMED --add-opens=java.base/java.io=ALL-UNNAMED --add-opens=java.base/java.net=ALL-UNNAMED --add-opens=java.base/java.nio=ALL-UNNAMED --add-opens=java.base/java.util=ALL-UNNAMED --add-opens=java.base/java.util.concurrent=ALL-UNNAMED --add-opens=java.base/java.util.concurrent.atomic=ALL-UNNAMED --add-opens=java.base/java.util.regex=ALL-UNNAMED --add-opens=java.base/java.text=ALL-UNNAMED --add-opens=java.base/sun.nio.ch=ALL-UNNAMED --add-opens=java.base/sun.nio.cs=ALL-UNNAMED --add-opens=java.base/sun.security.action=ALL-UNNAMED --add-opens=java.base/sun.util.calendar=ALL-UNNAMED --add-opens=java.base/jdk.internal.loader=ALL-UNNAMED --add-opens=java.security.jgss/sun.security.krb5=ALL-UNNAMED --add-exports=java.security.jgss/sun.security.krb5=ALL-UNNAMED --add-opens=java.sql/java.sql=ALL-UNNAMED"

# Install dependencies
# Unpinned on purpose: the image takes the distribution's current security
# updates at each build rather than freezing package versions.
# hadolint ignore=DL3008
RUN apt-get update -qq && \
    apt-get install -y -qq --no-install-recommends openjdk-17-jre-headless krb5-user krb5-config wget gnupg2 2>&1 | grep -v '^Setting up' && \
    rm -rf /var/lib/apt/lists/*

# Download and install Hadoop
RUN wget -q https://archive.apache.org/dist/hadoop/common/hadoop-${HADOOP_VERSION}/hadoop-${HADOOP_VERSION}.tar.gz && \
    tar -xzf hadoop-${HADOOP_VERSION}.tar.gz -C /opt && \
    mv /opt/hadoop-${HADOOP_VERSION} $HADOOP_HOME && \
    rm hadoop-${HADOOP_VERSION}.tar.gz

# Create hadoop user
RUN groupadd -r -g 10002 hadoop && useradd -r -u 10002 -g hadoop -d $HADOOP_HOME -s /bin/bash hadoop

# Copy krb5.conf
COPY krb5.conf /etc/krb5.conf

# Set up Hadoop config directory
RUN mkdir -p $HADOOP_HOME/etc/hadoop && chown -R hadoop:hadoop $HADOOP_HOME

USER 10002:10002
WORKDIR $HADOOP_HOME