// Copyright 2026 Xogta Technologies Limited
// SPDX-License-Identifier: BUSL-1.1
// Licensed under the Business Source License 1.1; see LICENSE at the repository root.
package com.xogtatech.artio.dr.common;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Objects;

/**
 * Unmodifiable list copies whose serialized form every JDK from 8 reads.
 *
 * <p>These classes travel to Spark executors by Java serialization, and an
 * executor may run Java 8 (Cloudera CDP 7.1.9's floor). {@code List.copyOf}
 * returns a Java 9+ collection whose serialized form ({@code
 * java.util.CollSer}) a Java 8 executor cannot resolve; {@link
 * Collections#unmodifiableList} serializes as a class Java 8 has.
 */
final class ImmutableLists {
    private ImmutableLists() {
    }

    /** An unmodifiable copy; empty for null. Null elements are refused, as List.copyOf does. */
    static <T> List<T> copyOf(List<? extends T> source) {
        if (source == null || source.isEmpty()) {
            return Collections.emptyList();
        }
        List<T> copy = new ArrayList<>(source.size());
        for (T element : source) {
            copy.add(Objects.requireNonNull(element, "list element"));
        }
        return Collections.unmodifiableList(copy);
    }
}
