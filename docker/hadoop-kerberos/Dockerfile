# Custom Hadoop image with Kerberos client pre-installed
# Use Ubuntu 22.04 as base (working repos) and install Hadoop manually
FROM --platform=linux/amd64 ubuntu:22.04

ENV KRB5_CONFIG=/etc/krb5.conf
ENV DEBIAN_FRONTEND=noninteractive
ENV HADOOP_VERSION=3.3.6
ENV HADOOP_HOME=/opt/hadoop
ENV PATH=$PATH:$HADOOP_HOME/bin:$HADOOP_HOME/sbin

# Install dependencies
RUN apt-get update -qq && \
    apt-get install -y -qq openjdk-11-jre-headless krb5-user krb5-config wget gnupg2 2>&1 | grep -v '^Setting up' && \
    rm -rf /var/lib/apt/lists/*

# Download and install Hadoop
RUN wget -q https://archive.apache.org/dist/hadoop/common/hadoop-${HADOOP_VERSION}/hadoop-${HADOOP_VERSION}.tar.gz && \
    tar -xzf hadoop-${HADOOP_VERSION}.tar.gz -C /opt && \
    mv /opt/hadoop-${HADOOP_VERSION} $HADOOP_HOME && \
    rm hadoop-${HADOOP_VERSION}.tar.gz

# Create hadoop user
RUN groupadd -r hadoop && useradd -r -g hadoop -d $HADOOP_HOME -s /bin/bash hadoop

# Copy krb5.conf
COPY krb5.conf /etc/krb5.conf

# Set up Hadoop config directory
RUN mkdir -p $HADOOP_HOME/etc/hadoop && chown -R hadoop:hadoop $HADOOP_HOME

USER hadoop
WORKDIR $HADOOP_HOME