/*
 * Copyright 2026 xogtatech.com
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 */
package com.xogtatech.artio.dr.state;

import com.xogtatech.artio.dr.daemon.DaemonConfig;
import org.apache.curator.framework.CuratorFramework;
import org.apache.curator.framework.CuratorFrameworkFactory;
import org.apache.curator.retry.ExponentialBackoffRetry;

/**
 * Factory for the Curator client used by all ZK-interacting components.
 *
 * <p>A single {@link CuratorFramework} instance should be shared across the daemon
 * lifetime — do not create one per component. Ownership is held by
 * {@code DaemonLifecycle}.
 *
 * <p>Retry policy: exponential backoff starting at 1 second, up to 5 retries or
 * 30 seconds total elapsed time. More aggressive retry can mask real ZK problems;
 * less aggressive retry can cause unnecessary failovers during transient blips.
 */
public final class CuratorFactory {

    private CuratorFactory() {}

    public static CuratorFramework create(DaemonConfig config) {
        return CuratorFrameworkFactory.builder()
                .connectString(config.getZkConnect())
                .namespace(stripLeading(config.getZkNamespace()))
                .sessionTimeoutMs(config.getZkSessionTimeoutMs())
                .connectionTimeoutMs(config.getZkConnectionTimeoutMs())
                .retryPolicy(new ExponentialBackoffRetry(1_000, 5, 30_000))
                .build();
    }

    /** Curator namespaces must not include a leading slash. */
    private static String stripLeading(String namespace) {
        return namespace.startsWith("/") ? namespace.substring(1) : namespace;
    }
}
