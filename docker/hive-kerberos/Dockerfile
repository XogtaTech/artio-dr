# Custom Hive image with Kerberos client
FROM apache/hive:3.1.3

ENV KRB5_CONFIG=/etc/krb5.conf
ENV DEBIAN_FRONTEND=noninteractive

# Install Kerberos client tools
RUN apt-get update -qq && \
    apt-get install -y -qq krb5-user krb5-config 2>&1 | grep -v '^Setting up' && \
    rm -rf /var/lib/apt/lists/*

# Copy krb5.conf
COPY krb5.conf /etc/krb5.conf