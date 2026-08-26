# Custom KDC image with proper krb5-config handling
FROM ubuntu:22.04

ENV DEBIAN_FRONTEND=noninteractive
ENV KRB5_CONFIG=/etc/krb5.conf

# Pre-seed debconf to avoid interactive prompts
RUN echo 'krb5-config krb5-config/default_realm string EXAMPLE.COM' | debconf-set-selections && \
    echo 'krb5-config krb5-config/kerberos_servers string kdc' | debconf-set-selections && \
    echo 'krb5-config krb5-config/admin_server string kdc' | debconf-set-selections && \
    echo 'krb5-config krb5-config/read_conf boolean true' | debconf-set-selections

# Install packages - the key is to remove the problematic postinst file first
RUN apt-get update -qq && \
    apt-get install -y -qq debconf-utils && \
    echo 'krb5-config krb5-config/default_realm string EXAMPLE.COM' | debconf-set-selections && \
    echo 'krb5-config krb5-config/kerberos_servers string kdc' | debconf-set-selections && \
    echo 'krb5-config krb5-config/admin_server string kdc' | debconf-set-selections && \
    echo 'krb5-config krb5-config/read_conf boolean true' | debconf-set-selections && \
    # Remove the problematic postinst file that causes the rename error
    rm -f /var/lib/dpkg/info/krb5-config.postinst && \
    apt-get install -y -qq krb5-kdc krb5-admin-server krb5-user 2>&1 | grep -v '^Setting up' || \
    (apt-get install -f -y -qq 2>&1 | grep -v '^Setting up')

# Create KDC configuration
RUN mkdir -p /var/log/krb5kdc /var/log/kadmind /etc/krb5kdc && \
    echo '[kdc]' > /etc/krb5kdc/kdc.conf && \
    echo '    realm = EXAMPLE.COM' >> /etc/krb5kdc/kdc.conf && \
    echo '    kdc = kdc:88' >> /etc/krb5kdc/kdc.conf && \
    echo '    admin_server = kdc:749' >> /etc/krb5kdc/kdc.conf && \
    echo 'EXAMPLE.COM' > /etc/krb5kdc/realms && \
    kdb5_util create -s -P 'artio123' -r EXAMPLE.COM && \
    echo '*/admin@EXAMPLE.COM *' > /etc/krb5kdc/kadm5.acl

# Copy krb5.conf
COPY krb5.conf /etc/krb5.conf

# Expose ports
EXPOSE 88 749 464

# Start KDC and admin server
CMD krb5kdc && kadmind -nofork