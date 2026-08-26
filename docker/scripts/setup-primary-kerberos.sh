#!/bin/bash
set -euo pipefail

# Primary cluster Kerberos setup
echo "Setting up Kerberos for PRIMARY cluster..."

# Create principals and keytabs
kadmin.local -q "addprinc -randkey hdfs/primary-nn@EXAMPLE.COM"
kadmin.local -q "addprinc -randkey hdfs/primary-dn@EXAMPLE.COM"
kadmin.local -q "addprinc -randkey hdfs/primary-jn@EXAMPLE.COM"
kadmin.local -q "addprinc -randkey HTTP/primary-nn@EXAMPLE.COM"
kadmin.local -q "addprinc -randkey HTTP/primary-kms@EXAMPLE.COM"
kadmin.local -q "addprinc -randkey hive/primary-hms@EXAMPLE.COM"
kadmin.local -q "addprinc -randkey artio-dr/primary-nn@EXAMPLE.COM"

# Create keytab directory
mkdir -p /etc/security/keytabs

# Export keytabs
kadmin.local -q "xst -k /etc/security/keytabs/hdfs.service.keytab hdfs/primary-nn@EXAMPLE.COM hdfs/primary-dn@EXAMPLE.COM hdfs/primary-jn@EXAMPLE.COM"
kadmin.local -q "xst -k /etc/security/keytabs/spnego.service.keytab HTTP/primary-nn@EXAMPLE.COM HTTP/primary-kms@EXAMPLE.COM"
kadmin.local -q "xst -k /etc/security/keytabs/hive.service.keytab hive/primary-hms@EXAMPLE.COM"
kadmin.local -q "xst -k /etc/security/keytabs/artio-dr.service.keytab artio-dr/primary-nn@EXAMPLE.COM"

# Set permissions
chmod 600 /etc/security/keytabs/*.keytab
chown hdfs:hadoop /etc/security/keytabs/hdfs.service.keytab 2>/dev/null || true
chown hive:hive /etc/security/keytabs/hive.service.keytab 2>/dev/null || true
chown artio-dr:artio-dr /etc/security/keytabs/artio-dr.service.keytab 2>/dev/null || true

echo "Primary cluster Kerberos setup complete"