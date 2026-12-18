// Copyright 2026 Xogta Technologies Limited
// SPDX-License-Identifier: BUSL-1.1
// Licensed under the Business Source License 1.1; see LICENSE at the repository root.
package com.xogtatech.artio.dr.daemon;

import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.LoggerContext;
import ch.qos.logback.classic.joran.JoranConfigurator;
import ch.qos.logback.core.Appender;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.classic.util.LogbackMDCAdapter;
import ch.qos.logback.core.status.Status;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.File;
import java.net.URL;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The daemon's logback.xml, as shipped. A conditional logback no longer
 * understands leaves the root logger with no appender, and the daemon then
 * runs silently: no error, no output. These tests load the real file into a
 * fresh context and check what the root logger writes to.
 */
class LogbackConfigTest {

    @TempDir
    File logDir;

    @Test
    void consoleOnlyWithoutALogDirectory() throws Exception {
        LoggerContext ctx = configure(null);
        assertThat(rootAppenders(ctx)).containsExactly("CONSOLE");
        assertThat(warnings(ctx)).isEmpty();
        ctx.stop();
    }

    @Test
    void consoleAndFileWithALogDirectory() throws Exception {
        LoggerContext ctx = configure(logDir.getAbsolutePath());
        assertThat(rootAppenders(ctx)).containsExactlyInAnyOrder("CONSOLE", "FILE");
        assertThat(warnings(ctx)).isEmpty();
        ctx.getLogger("com.xogtatech.artio.dr.Test").info("reached the file");
        ctx.stop();
        assertThat(new File(logDir, "artio-dr.log")).content().contains("reached the file");
    }

    private static LoggerContext configure(String logDir) throws Exception {
        LoggerContext ctx = new LoggerContext();
        ctx.setMDCAdapter(new LogbackMDCAdapter());
        if (logDir != null) ctx.putProperty("artio.dr.log.dir", logDir);
        JoranConfigurator jc = new JoranConfigurator();
        jc.setContext(ctx);
        URL config = LogbackConfigTest.class.getClassLoader().getResource("logback.xml");
        assertThat(config).isNotNull();
        jc.doConfigure(config);
        return ctx;
    }

    private static List<String> rootAppenders(LoggerContext ctx) {
        List<String> names = new ArrayList<>();
        Logger root = ctx.getLogger(Logger.ROOT_LOGGER_NAME);
        for (Iterator<Appender<ILoggingEvent>> it = root.iteratorForAppenders(); it.hasNext(); ) {
            names.add(it.next().getName());
        }
        return names;
    }

    /** WARN and ERROR statuses; the watch-list notes for a config read from a JAR are expected. */
    private static List<String> warnings(LoggerContext ctx) {
        List<String> out = new ArrayList<>();
        for (Status s : ctx.getStatusManager().getCopyOfStatusList()) {
            if (s.getLevel() >= Status.WARN
                    && !s.getMessage().contains("watchable")
                    && !s.getMessage().contains("reachable as a URL")) {
                out.add(s.getMessage());
            }
        }
        return out;
    }
}
