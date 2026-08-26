/*
 * Copyright 2026 xogtatech.com
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 */
package com.xogtatech.artio.dr.security;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.util.List;
import java.util.ListIterator;
import java.util.Map;

/**
 * Resolves {@code vault:<path>#<field>} placeholders in the parsed YAML
 * configuration tree, in place, before any component is constructed.
 *
 * <p>One mechanism covers every credential in the file — S3 keys, ABFS
 * OAuth client secrets, GCS keyfiles, Glue access keys, the audit DB
 * password — so no secret ever lives in {@code artio-dr.yaml} itself:
 *
 * <pre>
 *   copy:
 *     hadoop.fs.s3a.access.key: vault:secret/data/artio-dr/s3-backup#access_key
 *     hadoop.fs.s3a.secret.key: vault:secret/data/artio-dr/s3-backup#secret_key
 *   audit:
 *     jdbcPassword: vault:secret/data/artio-dr/audit-db#password
 * </pre>
 *
 * <p>Resolution happens on the CONTROL PLANE at config-load time. Resolved
 * values flow to executors inside sink Hadoop configurations exactly as
 * literal values would — enable {@code spark.io.encryption.enabled} and
 * RPC encryption on clusters where executor traffic needs protection in
 * transit.
 *
 * <p>Failure is fatal by design: a placeholder that cannot be resolved
 * (Vault down, path missing, field missing) aborts daemon startup with a
 * message naming the YAML location. A replication daemon limping along
 * with an unresolved credential would fail later and less legibly.
 *
 * <p>The {@code vault:} config block itself is skipped during the walk —
 * bootstrap material (role_id/secret_id file paths) is not resolvable
 * through the thing it bootstraps.
 */
public final class VaultSecretResolver {

    private static final Logger log = LoggerFactory.getLogger(VaultSecretResolver.class);
    private static final String PREFIX = "vault:";

    private final VaultClient client;
    private int resolvedCount = 0;

    public VaultSecretResolver(VaultClient client) {
        this.client = client;
    }

    /** Resolve all placeholders under {@code root}, mutating in place. */
    @SuppressWarnings("unchecked")
    public void resolveTree(Map<String, Object> root) throws IOException {
        walkMap(root, "");
        log.info("Vault resolution complete: {} placeholder(s) resolved", resolvedCount);
    }

    @SuppressWarnings({"unchecked", "rawtypes"})
    private void walkMap(Map map, String where) throws IOException {
        for (Object keyObj : map.keySet().toArray()) {
            String key = String.valueOf(keyObj);
            if (where.isEmpty() && "vault".equals(key)) continue;   // bootstrap block
            Object v = map.get(keyObj);
            String here = where.isEmpty() ? key : where + "." + key;
            if (v instanceof String s && s.startsWith(PREFIX)) {
                map.put(keyObj, resolveOne(s, here));
            } else if (v instanceof Map<?, ?> m) {
                walkMap(m, here);
            } else if (v instanceof List<?> l) {
                walkList(l, here);
            }
        }
    }

    @SuppressWarnings({"unchecked", "rawtypes"})
    private void walkList(List list, String where) throws IOException {
        ListIterator it = list.listIterator();
        int i = 0;
        while (it.hasNext()) {
            Object v = it.next();
            String here = where + "[" + i + "]";
            if (v instanceof String s && s.startsWith(PREFIX)) {
                it.set(resolveOne(s, here));
            } else if (v instanceof Map<?, ?> m) {
                walkMap(m, here);
            } else if (v instanceof List<?> l) {
                walkList(l, here);
            }
            i++;
        }
    }

    private String resolveOne(String placeholder, String where) throws IOException {
        String spec = placeholder.substring(PREFIX.length());
        int hash = spec.lastIndexOf('#');
        if (hash <= 0 || hash == spec.length() - 1) {
            throw new IOException("Malformed Vault placeholder at " + where +
                    ": expected vault:<path>#<field>, got '" + placeholder + "'");
        }
        String path  = spec.substring(0, hash);
        String field = spec.substring(hash + 1);
        try {
            String value = client.readField(path, field);
            resolvedCount++;
            // Never log the value; log the resolution site + path only.
            log.info("Resolved Vault secret for {} <- {}#{}", where, path, field);
            return value;
        } catch (RuntimeException e) {
            throw new IOException("Vault resolution failed at " + where +
                    " (" + path + "#" + field + "): " + e.getMessage(), e);
        }
    }
}
