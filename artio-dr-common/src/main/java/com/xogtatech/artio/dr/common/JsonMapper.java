/*
 * Copyright 2026 xogtatech.com
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 */
package com.xogtatech.artio.dr.common;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;

/**
 * Shared Jackson configuration for all Artio DR JSON serialization.
 *
 * <p>Single {@link ObjectMapper} instance reused across the daemon and Spark modules.
 * Configured with:
 * <ul>
 *     <li>JSR-310 support for {@link java.time.Instant}
 *     <li>Instants serialized as ISO-8601 strings (not epoch numbers) for readability
 *     <li>Pretty-printing disabled (compact writes to ZooKeeper and HDFS)
 * </ul>
 */
public final class JsonMapper {

    private static final ObjectMapper INSTANCE = buildMapper();

    private JsonMapper() {}

    public static ObjectMapper instance() {
        return INSTANCE;
    }

    private static ObjectMapper buildMapper() {
        ObjectMapper m = new ObjectMapper();
        m.registerModule(new JavaTimeModule());
        m.disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS);
        m.disable(SerializationFeature.INDENT_OUTPUT);
        return m;
    }
}
