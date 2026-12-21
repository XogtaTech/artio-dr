// Copyright 2026 Xogta Technologies Limited
// SPDX-License-Identifier: BUSL-1.1
// Licensed under the Business Source License 1.1; see LICENSE at the repository root.
package com.xogtatech.artio.dr.daemon;

import java.util.ArrayList;
import java.util.Collection;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.function.BiConsumer;

/**
 * A YAML mapping that remembers which of its keys the config parser read, so
 * a key nobody read — a misspelt {@code acidAction}, say — is refused with
 * its path rather than silently ignored. An ignored setting is a setting
 * silently left at its default.
 *
 * <p>A mapping the parser iterates (an option bag handed on whole, such as a
 * sink's {@code copy:} block or {@code spark.conf}) counts as entirely read:
 * its keys are its consumer's to judge.
 */
final class StrictConfigMap extends LinkedHashMap<String, Object> {

    private static final long serialVersionUID = 1L;

    private final transient Set<String> read = new HashSet<>();
    private transient boolean iterated;

    private StrictConfigMap() {
        super();
    }

    /** Wraps a parsed YAML tree; maps become tracking maps, lists are copied. */
    static Object wrap(Object node) {
        if (node instanceof Map<?, ?> map) {
            StrictConfigMap wrapped = new StrictConfigMap();
            for (Map.Entry<?, ?> entry : map.entrySet()) {
                wrapped.putRaw(String.valueOf(entry.getKey()), wrap(entry.getValue()));
            }
            return wrapped;
        }
        if (node instanceof List<?> list) {
            List<Object> copy = new ArrayList<>(list.size());
            for (Object item : list) {
                copy.add(wrap(item));
            }
            return copy;
        }
        return node;
    }

    private void putRaw(String key, Object value) {
        super.put(key, value);
    }

    /** Marks keys as read, for a block parsed before the tree was wrapped. */
    void markRead(String... keys) {
        read.addAll(List.of(keys));
    }

    /**
     * Marks keys as known without parsing them — for a block switched off,
     * whose settings are documented but unused. A key outside the list is
     * still refused; what lies under a listed key is not inspected.
     */
    static void known(Object node, String... keys) {
        if (node instanceof StrictConfigMap map) {
            map.read.addAll(List.of(keys));
            for (String key : keys) {
                if (map.rawGet(key) instanceof StrictConfigMap child) {
                    child.iterated = true;
                }
            }
        }
    }

    private Object rawGet(String key) {
        return super.get(key);
    }

    /**
     * Throws when any mapping in the tree holds a key the parser never read,
     * naming every such key by its path.
     */
    static void refuseUnknown(Object root) {
        Set<String> unknown = new TreeSet<>();
        collect(root, "", unknown);
        if (!unknown.isEmpty()) {
            throw new ConfigValidationException("Unknown key(s) in the daemon config, refused rather than "
                    + "ignored (a misspelling leaves the setting at its default): " + String.join(", ", unknown));
        }
    }

    private static void collect(Object node, String path, Set<String> unknown) {
        if (node instanceof StrictConfigMap map) {
            if (map.iterated) {
                return;
            }
            for (Map.Entry<String, Object> entry : map.rawEntries()) {
                String child = path.isEmpty() ? entry.getKey() : path + "." + entry.getKey();
                if (!map.read.contains(entry.getKey())) {
                    unknown.add(child);
                } else {
                    collect(entry.getValue(), child, unknown);
                }
            }
        } else if (node instanceof List<?> list) {
            for (int i = 0; i < list.size(); i++) {
                collect(list.get(i), path + "[" + i + "]", unknown);
            }
        }
    }

    private Set<Map.Entry<String, Object>> rawEntries() {
        return super.entrySet();
    }

    @Override
    public Object get(Object key) {
        read.add(String.valueOf(key));
        return super.get(key);
    }

    @Override
    public Object getOrDefault(Object key, Object defaultValue) {
        read.add(String.valueOf(key));
        return super.getOrDefault(key, defaultValue);
    }

    @Override
    public boolean containsKey(Object key) {
        read.add(String.valueOf(key));
        return super.containsKey(key);
    }

    @Override
    public Set<Map.Entry<String, Object>> entrySet() {
        iterated = true;
        return super.entrySet();
    }

    @Override
    public Set<String> keySet() {
        iterated = true;
        return super.keySet();
    }

    @Override
    public Collection<Object> values() {
        iterated = true;
        return super.values();
    }

    @Override
    public void forEach(BiConsumer<? super String, ? super Object> action) {
        iterated = true;
        super.forEach(action);
    }
}
