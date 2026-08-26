#!/bin/bash
set -euo pipefail

# Install Kerberos client tools based on OS
if command -v apt-get &> /dev/null; then
    apt-get update -qq && \
    DEBIAN_FRONTEND=noninteractive apt-get install -y -qq krb5-user krb5-config 2>&1 | grep -v '^Setting up' && \
    rm -rf /var/lib/apt/lists/*
elif command -v yum &> /dev/null; then
    yum install -y -q krb5-workstation krb5-libs 2>&1 | grep -v '^Setting up' && \
    yum clean all
elif command -v dnf &> /dev/null; then
    dnf install -y -q krb5-workstation krb5-libs 2>&1 | grep -v '^Setting up' && \
    dnf clean all
else
    echo "ERROR: No supported package manager found"
    exit 1
fi

# Copy krb5.conf if not already present
if [ -f /scripts/krb5.conf ] && [ ! -f /etc/krb5.conf ]; then
    cp /scripts/krb5.conf /etc/krb5.conf
fi