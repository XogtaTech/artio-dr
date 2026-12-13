// Copyright 2026 Xogta Technologies Limited
// SPDX-License-Identifier: BUSL-1.1
// Licensed under the Business Source License 1.1; see LICENSE at the repository root.
package com.xogtatech.artio.dr.daemon;

/**
 * Thrown when daemon configuration fails validation at load time.
 *
 * <p>Artio DR fails fast on configuration problems rather than silently defaulting.
 * A misconfigured DR daemon is worse than a daemon that refuses to start — the
 * former silently diverges from primary; the latter alerts the operator immediately.
 */
public class ConfigValidationException extends RuntimeException {

    public ConfigValidationException(String message) {
        super(message);
    }

    public ConfigValidationException(String message, Throwable cause) {
        super(message, cause);
    }
}
