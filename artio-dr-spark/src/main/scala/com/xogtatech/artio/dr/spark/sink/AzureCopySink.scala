/*
 * Copyright 2026 xogtatech.com
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 */
package com.xogtatech.artio.dr.spark.sink

/**
 * Copies to Azure Data Lake Storage Gen2.
 *
 * Uses the Azure Blob File System (`abfss://`) via the `hadoop-azure` module.
 * ADLS Gen2 is the hierarchical-namespace flavor of Azure Blob Storage and is
 * the recommended target for big-data workloads — it supports directories,
 * atomic rename, and POSIX-style ACLs natively.
 *
 * Required config keys:
 *   - `container`      — ADLS container (file system) name
 *   - `account`        — storage account name, e.g. `mycorp` (the full endpoint
 *                        becomes `mycorp.dfs.core.windows.net`)
 *   - `sourcePrefix`   — source NameNode URI to strip
 *
 * Optional:
 *   - `prefix`         — key prefix inside the container
 *   - `authType`       — `oauth` (default), `sharedKey`, or `msi` (managed identity)
 *   - For OAuth (recommended):
 *       - `tenantId`       → `fs.azure.account.oauth2.client.endpoint`
 *       - `clientId`       → `fs.azure.account.oauth2.client.id`
 *       - `clientSecret`   → `fs.azure.account.oauth2.client.secret`
 *   - For SharedKey (dev only):
 *       - `accountKey` → `fs.azure.account.key.<account>.dfs.core.windows.net`
 *
 * Example:
 * {{{
 *   - name: adls-cold-backup
 *     copy:
 *       kind:         ADLS
 *       container:    artio-backup
 *       account:      mycorp
 *       prefix:       primary-prod/
 *       sourcePrefix: hdfs://primary-nn:8020
 *       authType:     msi
 * }}}
 */
final class AzureCopySink(
    name:     String,
    resolver: TargetPathResolver,
    hadoop:   Map[String, String]
) extends AbstractFileSystemSink(name, resolver, hadoop) {
  override val kind: String = "ADLS"
}

object AzureCopySink {

  def fromOptions(name: String, options: Map[String, String]): AzureCopySink = {
    val container    = options.getOrElse("container",
      sys.error(s"ADLS sink '$name' requires 'container' option"))
    val account      = options.getOrElse("account",
      sys.error(s"ADLS sink '$name' requires 'account' option"))
    val sourcePrefix = options.getOrElse("sourcePrefix",
      sys.error(s"ADLS sink '$name' requires 'sourcePrefix' option"))
    val prefix       = options.getOrElse("prefix", "")

    val cleanPrefix = prefix.stripPrefix("/").stripSuffix("/")
    val base = s"abfss://$container@$account.dfs.core.windows.net"
    val targetBase = if (cleanPrefix.isEmpty) base else s"$base/$cleanPrefix"

    val resolver = TargetPathResolver(sourcePrefix, targetBase)

    val hadoop = scala.collection.mutable.Map[String, String]()
    val endpoint = s"$account.dfs.core.windows.net"

    options.getOrElse("authType", "oauth").toLowerCase match {
      case "oauth" =>
        hadoop(s"fs.azure.account.auth.type.$endpoint") = "OAuth"
        hadoop(s"fs.azure.account.oauth.provider.type.$endpoint") =
          "org.apache.hadoop.fs.azurebfs.oauth2.ClientCredsTokenProvider"
        options.get("tenantId").foreach(t =>
          hadoop(s"fs.azure.account.oauth2.client.endpoint.$endpoint") =
            s"https://login.microsoftonline.com/$t/oauth2/token")
        options.get("clientId").foreach(id =>
          hadoop(s"fs.azure.account.oauth2.client.id.$endpoint") = id)
        options.get("clientSecret").foreach(s =>
          hadoop(s"fs.azure.account.oauth2.client.secret.$endpoint") = s)

      case "msi" =>
        hadoop(s"fs.azure.account.auth.type.$endpoint") = "Custom"
        hadoop(s"fs.azure.account.oauth.provider.type.$endpoint") =
          "org.apache.hadoop.fs.azurebfs.oauth2.MsiTokenProvider"

      case "sharedkey" =>
        hadoop(s"fs.azure.account.auth.type.$endpoint") = "SharedKey"
        options.get("accountKey").foreach(k =>
          hadoop(s"fs.azure.account.key.$endpoint") = k)

      case other =>
        sys.error(s"Unknown Azure authType '$other' for sink '$name'")
    }

    options.foreach {
      case (k, v) if k.startsWith("hadoop.") => hadoop(k.drop("hadoop.".length)) = v
      case _ => ()
    }

    new AzureCopySink(name, resolver, hadoop.toMap)
  }
}
