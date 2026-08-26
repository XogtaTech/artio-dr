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

import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.SQLException;

/**
 * Detected database dialect. Used to:
 * <ul>
 *     <li>Build the correctly-qualified table name for INSERTs
 *     <li>Report the DBMS product in logs and metrics labels
 *     <li>Choose the schema-verification query appropriate for the DB
 * </ul>
 *
 * <p>INSERTs themselves are ANSI-standard SQL with {@code ?} positional
 * parameters — those are dialect-neutral. The only surface where dialects
 * differ for Artio DR is table qualification and schema verification.
 */
public enum DatabaseDialect {

    POSTGRES("PostgreSQL") {
        @Override public String qualify(String schema, String table) {
            return "\"" + schema + "\".\"" + table + "\"";
        }
        @Override public String schemaVersionQuery(String schema) {
            return "SELECT MAX(version) FROM \"" + schema + "\".\"schema_version\"";
        }
        @Override public String tableExistsQuery() {
            return "SELECT COUNT(*) FROM information_schema.tables " +
                   "WHERE table_schema = ? AND table_name = ?";
        }
    },

    MYSQL("MySQL") {
        @Override public String qualify(String schema, String table) {
            return "`" + schema + "`.`" + table + "`";
        }
        @Override public String schemaVersionQuery(String schema) {
            return "SELECT MAX(version) FROM `" + schema + "`.`schema_version`";
        }
        @Override public String tableExistsQuery() {
            return "SELECT COUNT(*) FROM information_schema.tables " +
                   "WHERE table_schema = ? AND table_name = ?";
        }
    },

    ORACLE("Oracle") {
        @Override public String qualify(String schema, String table) {
            // Oracle schema == user; use unquoted identifiers (uppercase by Oracle default)
            return schema.toUpperCase() + "." + table.toUpperCase();
        }
        @Override public String schemaVersionQuery(String schema) {
            return "SELECT MAX(version) FROM " + schema.toUpperCase() + ".schema_version";
        }
        @Override public String tableExistsQuery() {
            return "SELECT COUNT(*) FROM all_tables WHERE owner = ? AND table_name = ?";
        }
    },

    SQL_SERVER("Microsoft SQL Server") {
        @Override public String qualify(String schema, String table) {
            return "[" + schema + "].[" + table + "]";
        }
        @Override public String schemaVersionQuery(String schema) {
            return "SELECT MAX(version) FROM [" + schema + "].[schema_version]";
        }
        @Override public String tableExistsQuery() {
            return "SELECT COUNT(*) FROM information_schema.tables " +
                   "WHERE table_schema = ? AND table_name = ?";
        }
    };

    private final String productNameSubstring;

    DatabaseDialect(String productNameSubstring) {
        this.productNameSubstring = productNameSubstring;
    }

    /**
     * Quotes a column name the same way {@link #qualify} quotes tables, so an
     * INSERT's column list resolves against exactly the objects the audit DDL
     * created. Unquoted columns fold to uppercase on some engines (H2, Oracle
     * tooling) while the DDL creates lowercase — a mismatch that surfaces as
     * "column not found" on the first flush.
     */
    public String column(String name) {
        switch (this) {
            case POSTGRES:    return "\"" + name + "\"";
            case MYSQL:       return "`" + name + "`";
            case ORACLE:      return name.toUpperCase();
            case SQL_SERVER:  return "[" + name + "]";
            default:          return name;
        }
    }

    /**
     * Detects dialect from live connection metadata. Matches by product name
     * substring — robust to minor version strings and vendor variants (MariaDB
     * reports "MySQL" in its product name; Amazon RDS reports the underlying
     * engine name).
     *
     * @throws IllegalStateException if the product cannot be matched
     */
    public static DatabaseDialect detect(Connection conn) throws SQLException {
        DatabaseMetaData md = conn.getMetaData();
        String product = md.getDatabaseProductName();
        for (DatabaseDialect d : values()) {
            if (product != null && product.toLowerCase().contains(d.productNameSubstring.toLowerCase())) {
                return d;
            }
        }
        throw new IllegalStateException("Unsupported database product: " + product +
                ". Artio DR supports PostgreSQL, MySQL, Oracle, and SQL Server.");
    }

    public abstract String qualify(String schema, String table);
    public abstract String schemaVersionQuery(String schema);
    public abstract String tableExistsQuery();
}
