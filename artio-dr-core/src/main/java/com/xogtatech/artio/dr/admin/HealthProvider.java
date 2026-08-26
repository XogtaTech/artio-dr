/*
 * Copyright 2026 xogtatech.com
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 */
package com.xogtatech.artio.dr.admin;

/**
 * Decouples the admin HTTP server from the daemon lifecycle so that health status
 * can be assembled from multiple sources (state store, leader elector, clock) at
 * request time without the admin server having direct references to each component.
 *
 * <p>The daemon lifecycle provides the implementation at startup.
 */
@FunctionalInterface
public interface HealthProvider {

    HealthCheck snapshot();
}
