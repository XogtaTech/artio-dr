/*
 * Copyright 2026 xogtatech.com
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 */
package com.xogtatech.artio.dr.audit;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.net.URI;
import java.sql.Connection;

/**
 * One-call factory that:
 * <ol>
 *     <li>Loads the JDBC driver (from HMS's classpath OR operator-supplied JARs)
 *     <li>Constructs the {@link ConnectionHolder}
 *     <li>Detects the database dialect from connection metadata
 *     <li>Runs {@link SchemaValidator} (fails loud with actionable message)
 *     <li>Constructs the {@link FailureSpillWriter} if spill is enabled
 *     <li>Constructs and returns a started {@link JdbcAuditWriter}
 * </ol>
 *
 * <p>If {@link AuditConfig#enabled} is false, returns a {@link NoOpAuditWriter}
 * without touching the database at all.
 */
public final class AuditSubsystem {

    private static final Logger log = LoggerFactory.getLogger(AuditSubsystem.class);

    private AuditSubsystem() {}

    public static AuditWriter build(AuditConfig config, URI nameNodeUri) throws Exception {
        if (!config.enabled) {
            log.info("Audit subsystem disabled via config — using NoOpAuditWriter");
            return new NoOpAuditWriter();
        }

        log.info("Initializing audit subsystem (mode={}, jdbcUrl={}, schema={})",
                 config.mode, config.jdbcUrl, config.schema);

        JdbcDriverLoader driverLoader = new JdbcDriverLoader(
                config.jdbcUrl,
                config.username,
                config.password,
                config.driverClassName,
                config.mode == AuditConfig.Mode.SEPARATE ? config.driverClasspath : null,
                config.extraProperties);

        ConnectionHolder connections = new ConnectionHolder(
                driverLoader, config.poolSize, config.borrowTimeoutMs);

        // Detect dialect from a connection — then release it
        DatabaseDialect dialect;
        Connection c = connections.borrow();
        try {
            dialect = DatabaseDialect.detect(c);
        } finally {
            connections.returnConnection(c);
        }

        log.info("Detected database dialect: {}", dialect);

        // Validate schema — fail loud if absent/mismatched
        new SchemaValidator(connections, dialect, config.schema).validate();

        FailureSpillWriter spillWriter = null;
        if (config.spillEnabled && config.spillDir != null) {
            spillWriter = new FailureSpillWriter(nameNodeUri, config.spillDir);
            log.info("Failure spill enabled (dir={}, inlineThreshold={})",
                     config.spillDir, config.inlineFailureThreshold);
        }

        return new JdbcAuditWriter(
                connections,
                dialect,
                config.schema,
                spillWriter,
                config.inlineFailureThreshold,
                config.queueCapacity,
                config.flushMaxRows,
                config.flushIntervalMs);
    }
}
