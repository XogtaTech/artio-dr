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

import java.util.Collections;
import java.util.List;
import java.util.Properties;

/**
 * Operator-provided configuration for the audit subsystem.
 *
 * <p>Two driver-loading modes:
 * <ul>
 *     <li>{@link Mode#SHARED_WITH_HMS} — driver already on daemon classpath
 *         because HMS's driver is present; {@code driverClasspath} ignored
 *     <li>{@link Mode#SEPARATE} — operator supplies {@code driverClasspath}
 *         with paths to driver JAR(s); daemon loads them via URLClassLoader
 * </ul>
 */
public final class AuditConfig {

    public enum Mode { SHARED_WITH_HMS, SEPARATE }

    public final boolean       enabled;
    public final Mode          mode;
    public final String        jdbcUrl;
    public final String        username;
    public final String        password;
    public final String        driverClassName;     // null = infer from URL
    public final List<String>  driverClasspath;     // empty in SHARED mode
    public final Properties    extraProperties;
    public final String        schema;              // e.g. "artio_dr"
    public final int           poolSize;
    public final long          borrowTimeoutMs;
    public final int           queueCapacity;
    public final int           flushMaxRows;
    public final long          flushIntervalMs;
    public final int           inlineFailureThreshold;
    public final boolean       spillEnabled;
    public final String        spillDir;

    public AuditConfig(
            boolean      enabled,
            Mode         mode,
            String       jdbcUrl,
            String       username,
            String       password,
            String       driverClassName,
            List<String> driverClasspath,
            Properties   extraProperties,
            String       schema,
            int          poolSize,
            long         borrowTimeoutMs,
            int          queueCapacity,
            int          flushMaxRows,
            long         flushIntervalMs,
            int          inlineFailureThreshold,
            boolean      spillEnabled,
            String       spillDir) {
        this.enabled                = enabled;
        this.mode                   = mode;
        this.jdbcUrl                = jdbcUrl;
        this.username               = username;
        this.password               = password;
        this.driverClassName        = driverClassName;
        this.driverClasspath        = driverClasspath == null ? Collections.emptyList() : List.copyOf(driverClasspath);
        this.extraProperties        = extraProperties == null ? new Properties() : extraProperties;
        this.schema                 = schema;
        this.poolSize               = poolSize;
        this.borrowTimeoutMs        = borrowTimeoutMs;
        this.queueCapacity          = queueCapacity;
        this.flushMaxRows           = flushMaxRows;
        this.flushIntervalMs        = flushIntervalMs;
        this.inlineFailureThreshold = inlineFailureThreshold;
        this.spillEnabled           = spillEnabled;
        this.spillDir               = spillDir;
    }

    public static AuditConfig disabled() {
        return new AuditConfig(false, Mode.SHARED_WITH_HMS,
                null, null, null, null, Collections.emptyList(), new Properties(),
                "artio_dr", 2, 5000L, 100000, 1000, 1000L, 50, false, null);
    }
}
