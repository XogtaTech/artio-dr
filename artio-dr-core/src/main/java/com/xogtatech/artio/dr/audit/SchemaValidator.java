/*
 * Copyright 2026 xogtatech.com
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 */
package com.xogtatech.artio.dr.audit;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

/**
 * Validates the audit schema on daemon boot. Refuses to start if:
 * <ul>
 *     <li>The schema does not exist (operator forgot to run DDL)
 *     <li>Required tables are missing (incomplete DDL run)
 *     <li>Schema version in {@code schema_version} table does not match expected version
 * </ul>
 *
 * <p>Fail-closed on boot beats silent INSERT failures during operation. The
 * error message is actionable — it names the exact missing tables and the
 * DDL file to run.
 */
public final class SchemaValidator {

    private static final Logger log = LoggerFactory.getLogger(SchemaValidator.class);

    public static final int EXPECTED_SCHEMA_VERSION = 1;

    private static final List<String> EXPECTED_TABLES = Arrays.asList(
            "batches",
            "acid_excluded",
            "failover_events",
            "catchup_runs",
            "schema_version");

    public static final class ValidationException extends Exception {
        public ValidationException(String message) { super(message); }
    }

    private final ConnectionHolder  connections;
    private final DatabaseDialect   dialect;
    private final String            schemaName;

    public SchemaValidator(ConnectionHolder connections, DatabaseDialect dialect, String schemaName) {
        this.connections = connections;
        this.dialect     = dialect;
        this.schemaName  = schemaName;
    }

    /**
     * Runs all validation checks. Throws with an actionable message on any
     * failure. Logs success if validation passes.
     */
    public void validate() throws Exception {
        Connection c = connections.borrow();
        try {
            List<String> missing = new ArrayList<>();
            String tableExistsSql = dialect.tableExistsQuery();
            for (String table : EXPECTED_TABLES) {
                try (PreparedStatement ps = c.prepareStatement(tableExistsSql)) {
                    // For Postgres/MySQL/SQL Server the schema lookup is lowercase
                    // For Oracle it's uppercase — dialect knows
                    ps.setString(1, dialect == DatabaseDialect.ORACLE ? schemaName.toUpperCase() : schemaName);
                    ps.setString(2, dialect == DatabaseDialect.ORACLE ? table.toUpperCase() : table);
                    try (ResultSet rs = ps.executeQuery()) {
                        if (rs.next() && rs.getInt(1) == 0) missing.add(table);
                    }
                }
            }
            if (!missing.isEmpty()) {
                throw new ValidationException(
                        "Audit schema validation failed.\n" +
                        "  DBMS:             " + dialect + "\n" +
                        "  Schema expected:  " + schemaName + "\n" +
                        "  Missing tables:   " + missing + "\n" +
                        "\n" +
                        "Run the DDL for your database from artio-dr-deploy/schema/<dbms>/001-initial.sql\n" +
                        "and re-start the daemon.");
            }

            int actualVersion;
            try (Statement s = c.createStatement();
                 ResultSet rs = s.executeQuery(dialect.schemaVersionQuery(schemaName))) {
                if (!rs.next()) {
                    throw new ValidationException(
                            "Audit schema_version table is empty — DDL was not fully applied.\n" +
                            "Re-run artio-dr-deploy/schema/<dbms>/001-initial.sql");
                }
                actualVersion = rs.getInt(1);
            }
            if (actualVersion != EXPECTED_SCHEMA_VERSION) {
                throw new ValidationException(
                        "Audit schema version mismatch.\n" +
                        "  Daemon expects:   v" + EXPECTED_SCHEMA_VERSION + "\n" +
                        "  Database has:     v" + actualVersion + "\n" +
                        "Apply the matching migration script from artio-dr-deploy/schema/<dbms>/");
            }

            log.info("Audit schema validation passed (schema={}, version={}, dialect={})",
                     schemaName, actualVersion, dialect);
        } finally {
            connections.returnConnection(c);
        }
    }
}
