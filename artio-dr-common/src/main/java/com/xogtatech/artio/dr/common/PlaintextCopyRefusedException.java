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

/**
 * A copy refused because its source is in an HDFS encryption zone on the
 * primary and its DR path is in none (or in one with an unexpected key), so
 * the copy would land as plaintext. Thrown on an executor, it fails that one
 * file's copy task; the completion's error message starts with this class's
 * simple name, which is how the driver counts refusals.
 */
public final class PlaintextCopyRefusedException extends java.io.IOException {

    private static final long serialVersionUID = 1L;

    public PlaintextCopyRefusedException(String message) {
        super(message);
    }

    /** True when a completion's error message records one of these refusals. */
    public static boolean isRefusal(String errorMessage) {
        return errorMessage != null
                && errorMessage.startsWith(PlaintextCopyRefusedException.class.getSimpleName());
    }
}
