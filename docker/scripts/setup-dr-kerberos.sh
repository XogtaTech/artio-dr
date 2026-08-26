#!/bin/bash
set -euo pipefail

# DR cluster Kerberos setup
echo "Setting up Kerberos for DR cluster..."

# Create principals and keytabs
kadmin.local -q "addprinc -randkey hdfs/dr-nn@EXAMPLE.COM"
kadmin.local -q "addprinc -randkey hdfs/dr-dn@EXAMPLE.COM"
kadmin.local -q "addprinc -randkey hdfs/dr-jn@EXAMPLE.COM"
kadmin.local -q "addprinc -randkey HTTP/dr-nn@EXAMPLE.COM"
kadmin.local -q "addprinc -randkey HTTP/dr-kms@EXAMPLE.COM"
kadmin.local -q "addprinc -randkey hive/dr-hms@EXAMPLE.COM"
kadmin.local -q "addprinc -randkey artio-dr/dr-nn@EXAMPLE.COM"

# Create keytab directory
mkdir -p /etc/security/keytabs

# Export keytabs
kadmin.local -q "xst -k /etc/security/keytabs/hdfs.service.keytab hdfs/dr-nn@EXAMPLE.COM hdfs/dr-dn@EXAMPLE.COM hdfs/dr-jn@EXAMPLE.COM"
kadmin.local -q "xst -k /etc/security/keytabs/spnego.service.keytab HTTP/dr-nn@EXAMPLE.COM HTTP/dr-kms@EXAMPLE.COM"
kadmin.local -q "xst -k /etc/security/keytabs/hive.service.keytab hive/dr-hms@EXAMPLE.COM"
kadmin.local -q "xst -k /etc/security/keytabs/artio-dr.service.keytab artio-dr/dr-nn@EXAMPLE.COM"

# Set permissions
chmod 600 /etc/security/keytabs/*.keytab
chown hdfs:hadoop /etc/security/keytabs/hdfs.service.keytab 2>/dev/null || true
chown hive:hive /etc/security/keytabs/hive.service.keytab 2>/dev/null || true
chown artio-dr:artio-dr /etc/security/keytabs/artio-dr.service.keytab 2>/dev/null || true

echo "DR cluster Kerberos setup complete"