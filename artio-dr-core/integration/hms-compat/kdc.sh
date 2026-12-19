#!/bin/sh
# Creates realm $REALM, a keytab per principal in $PRINCIPALS (name=principal
# pairs), and a krb5.conf naming this container as the KDC, all in /shared;
# then serves the realm. /shared/kdc.ready marks the files complete.
set -eu
cat > /etc/krb5.conf <<CONF
[libdefaults]
    default_realm = $REALM
    dns_lookup_realm = false
    dns_lookup_kdc = false
    dns_canonicalize_hostname = false
    rdns = false
    udp_preference_limit = 1
    forwardable = true
    default_tkt_enctypes = aes256-cts-hmac-sha1-96 aes128-cts-hmac-sha1-96
    default_tgs_enctypes = aes256-cts-hmac-sha1-96 aes128-cts-hmac-sha1-96
    permitted_enctypes = aes256-cts-hmac-sha1-96 aes128-cts-hmac-sha1-96
[realms]
    $REALM = {
        kdc = $(hostname):88
    }
CONF
mkdir -p /etc/krb5kdc
cat > /etc/krb5kdc/kdc.conf <<CONF
[kdcdefaults]
    kdc_ports = 88
    kdc_tcp_ports = 88
[realms]
    $REALM = {
        supported_enctypes = aes256-cts-hmac-sha1-96:normal aes128-cts-hmac-sha1-96:normal
    }
CONF
kdb5_util create -s -r "$REALM" -P "$(head -c 24 /dev/urandom | od -An -tx1 | tr -d ' \n')" >/dev/null
for pair in $PRINCIPALS; do
    name=${pair%%=*}
    principal=${pair#*=}@$REALM
    kadmin.local -q "addprinc -randkey $principal" >/dev/null
    kadmin.local -q "ktadd -k /shared/$name.keytab $principal" >/dev/null
done
chmod 644 /shared/*.keytab
cp /etc/krb5.conf /shared/krb5.conf
touch /shared/kdc.ready
echo "KDC_READY $REALM"
exec krb5kdc -n
