/*
 * Copyright 2026 xogtatech.com
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 */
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
