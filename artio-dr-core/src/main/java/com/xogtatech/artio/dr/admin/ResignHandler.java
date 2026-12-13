// Copyright 2026 Xogta Technologies Limited
// SPDX-License-Identifier: BUSL-1.1
// Licensed under the Business Source License 1.1; see LICENSE at the repository root.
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
