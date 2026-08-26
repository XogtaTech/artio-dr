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
 * Callback invoked by the admin HTTP server when an operator requests a planned
 * resignation via {@code POST /admin/resign}.
 *
 * <p>The implementation (typically the daemon lifecycle) is responsible for:
 * <ul>
 *     <li>Draining any in-flight work (bounded drain window)
 *     <li>Releasing the ZK leader lock
 *     <li>Allowing the passive node to promote
 * </ul>
 *
 * <p>Resignation is a no-op on the passive node.
 */
@FunctionalInterface
public interface ResignHandler {

    void resign() throws Exception;
}
