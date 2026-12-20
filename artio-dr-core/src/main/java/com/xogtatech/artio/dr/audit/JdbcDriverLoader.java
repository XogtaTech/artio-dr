// Copyright 2026 Xogta Technologies Limited
// SPDX-License-Identifier: BUSL-1.1
// Licensed under the Business Source License 1.1; see LICENSE at the repository root.
package com.xogtatech.artio.dr.audit;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.File;
import java.net.URL;
import java.net.URLClassLoader;
import java.sql.Connection;
import java.sql.Driver;
import java.sql.DriverManager;
import java.util.List;
import java.util.Objects;
import java.util.Properties;

/**
 * Loads JDBC drivers from operator-supplied JAR paths and constructs connections.
 *
 * <p>Two loading modes:
 * <ul>
 *     <li><b>SHARED_WITH_HMS:</b> driver is already on the daemon's classpath
 *         because HMS is also running on this host. The configured
 *         {@code driverClasspath} list is ignored; we call
 *         {@code Class.forName(driverClassName)} against the standard classpath.
 *     <li><b>SEPARATE:</b> operator supplies a list of JAR file paths. We create
 *         a {@link URLClassLoader} rooted at those JARs, instantiate the driver
 *         from that loader, and register a wrapping {@link DriverShim} with
 *         {@link DriverManager}. The shim is necessary because
 *         {@code DriverManager} refuses drivers loaded from a non-system
 *         classloader as a sanity check — a wrapping Driver class owned by the
 *         system classloader sidesteps that safely.
 * </ul>
 *
 * <p>Thread safety: {@link #connect()} is safe to call concurrently; internal
 * initialization happens at construction time.
 */
public final class JdbcDriverLoader {

    private static final Logger log = LoggerFactory.getLogger(JdbcDriverLoader.class);

    private final String     jdbcUrl;
    private final String     username;
    private final String     password;
    private final Properties extraProperties;
    private final Driver     driver;

    /**
     * @param driverClassName null when driver is on the daemon classpath (SHARED_WITH_HMS mode)
     * @param driverJarPaths  non-empty for SEPARATE mode; ignored for SHARED_WITH_HMS
     */
    public JdbcDriverLoader(
            String        jdbcUrl,
            String        username,
            String        password,
            String        driverClassName,
            List<String>  driverJarPaths,
            Properties    extraProperties) throws Exception {
        this.jdbcUrl         = Objects.requireNonNull(jdbcUrl);
        this.username        = username;
        this.password        = password;
        this.extraProperties = extraProperties == null ? new Properties() : extraProperties;

        if (driverClassName == null) {
            // Infer from URL for common cases
            driverClassName = inferDriverClass(jdbcUrl);
        }
        Objects.requireNonNull(driverClassName, "driver class name could not be determined");

        if (driverJarPaths == null || driverJarPaths.isEmpty()) {
            // SHARED mode — driver already on classpath
            log.info("Loading JDBC driver {} from system classpath (SHARED_WITH_HMS mode)", driverClassName);
            Class<?> clazz = Class.forName(driverClassName); // nosemgrep: java.lang.security.audit.unsafe-reflection.unsafe-reflection -- the JDBC driver class is operator configuration, loaded the way the Hive metastore loads its driver
            this.driver = (Driver) clazz.getDeclaredConstructor().newInstance();
            // Already registered via Driver's static initializer; no shim needed.
        } else {
            // SEPARATE mode — load from operator-supplied JARs
            URL[] urls = new URL[driverJarPaths.size()];
            for (int i = 0; i < driverJarPaths.size(); i++) {
                File jar = new File(driverJarPaths.get(i));
                if (!jar.exists() || !jar.isFile()) {
                    throw new IllegalStateException("Driver JAR not found: " + driverJarPaths.get(i));
                }
                urls[i] = jar.toURI().toURL();
            }
            URLClassLoader cl = new URLClassLoader(urls, getClass().getClassLoader());
            log.info("Loading JDBC driver {} from operator-supplied classpath: {}",
                     driverClassName, driverJarPaths);
            Class<?> clazz = Class.forName(driverClassName, true, cl); // nosemgrep: java.lang.security.audit.unsafe-reflection.unsafe-reflection -- the JDBC driver class is operator configuration, loaded the way the Hive metastore loads its driver
            Driver inner = (Driver) clazz.getDeclaredConstructor().newInstance();
            this.driver = new DriverShim(inner);
            DriverManager.registerDriver(this.driver);
        }
    }

    public Connection connect() throws Exception {
        Properties p = new Properties();
        p.putAll(extraProperties);
        if (username != null) p.setProperty("user",     username);
        if (password != null) p.setProperty("password", password);
        Connection c = driver.connect(jdbcUrl, p);
        if (c == null) {
            throw new IllegalStateException("Driver did not accept URL: " + jdbcUrl);
        }
        return c;
    }

    public String getJdbcUrl() { return jdbcUrl; }

    // ── Driver class inference from URL ────────────────────────────────────

    private static String inferDriverClass(String url) {
        if (url.startsWith("jdbc:postgresql:")) return "org.postgresql.Driver";
        if (url.startsWith("jdbc:mysql:"))      return "com.mysql.cj.jdbc.Driver";
        if (url.startsWith("jdbc:oracle:"))     return "oracle.jdbc.OracleDriver";
        if (url.startsWith("jdbc:sqlserver:"))  return "com.microsoft.sqlserver.jdbc.SQLServerDriver";
        if (url.startsWith("jdbc:mariadb:"))    return "org.mariadb.jdbc.Driver";
        if (url.startsWith("jdbc:h2:"))         return "org.h2.Driver";
        return null;
    }

    // ── Shim for cross-classloader driver delegation ───────────────────────

    /**
     * Wraps a driver instantiated from a non-system classloader so that
     * {@link DriverManager} accepts it. DriverManager rejects drivers from
     * foreign classloaders as a security measure — this shim is loaded by
     * the system classloader and simply delegates everything through.
     */
    static final class DriverShim implements Driver {
        private final Driver delegate;
        DriverShim(Driver delegate) { this.delegate = delegate; }

        @Override public Connection connect(String url, Properties info) throws java.sql.SQLException {
            return delegate.connect(url, info);
        }
        @Override public boolean acceptsURL(String url) throws java.sql.SQLException {
            return delegate.acceptsURL(url);
        }
        @Override public java.sql.DriverPropertyInfo[] getPropertyInfo(String url, Properties info) throws java.sql.SQLException {
            return delegate.getPropertyInfo(url, info);
        }
        @Override public int getMajorVersion() { return delegate.getMajorVersion(); }
        @Override public int getMinorVersion() { return delegate.getMinorVersion(); }
        @Override public boolean jdbcCompliant() { return delegate.jdbcCompliant(); }
        @Override public java.util.logging.Logger getParentLogger() throws java.sql.SQLFeatureNotSupportedException {
            return delegate.getParentLogger();
        }
    }
}
