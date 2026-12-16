/*
 * Copyright (C) 2026 ScyllaDB
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package com.scylladb.chronon

import com.datastax.oss.driver.api.core.CqlSession
import com.datastax.oss.driver.api.core.cql.SimpleStatement
import org.slf4j.LoggerFactory

import java.time.Duration

/** The keyspace and the seven tables of docs/data-model.md, section "Schema".
  *
  * `batch` is a reserved word in CQL. All statements quote the table name as
  * `"batch"`. The table name does not change. */
object Schema {
  private val logger = LoggerFactory.getLogger(getClass)

  val Metadata      = "metadata"
  val Batch         = "\"batch\""
  val BatchRegistry = "batch_registry"
  val Streaming     = "streaming"
  val Tiles         = "tiles"
  val Stats         = "stats"
  val StatsBuckets  = "stats_buckets"

  /** Table names as they appear in system_schema. */
  val AllTables: Seq[String] =
    Seq("metadata", "batch", "batch_registry", "streaming", "tiles", "stats", "stats_buckets")

  def createKeyspace(c: ScyllaDBConfig): String = {
    val rf = c.replication.map { case (dc, n) => s"'$dc': $n" }.mkString(", ")
    s"CREATE KEYSPACE IF NOT EXISTS ${c.keyspace} WITH replication = {'class': 'NetworkTopologyStrategy', $rf}"
  }

  def createTables(c: ScyllaDBConfig): Seq[String] = {
    val ks = c.keyspace
    Seq(
      s"""CREATE TABLE IF NOT EXISTS $ks.$Metadata (
         |  dataset     text,
         |  key_bytes   blob,
         |  ts_millis   bigint,
         |  value_bytes blob,
         |  PRIMARY KEY ((dataset, key_bytes))
         |) WITH compaction = {'class': 'IncrementalCompactionStrategy'}""".stripMargin,
      s"""CREATE TABLE IF NOT EXISTS $ks.$Batch (
         |  dataset     text,
         |  upload_id   bigint,
         |  key_bytes   blob,
         |  ts_millis   bigint,
         |  value_bytes blob,
         |  PRIMARY KEY ((dataset, upload_id, key_bytes))
         |) WITH default_time_to_live = ${c.ttlBatchSeconds}
         |  AND compaction = {'class': 'IncrementalCompactionStrategy'}""".stripMargin,
      s"""CREATE TABLE IF NOT EXISTS $ks.$BatchRegistry (
         |  dataset           text PRIMARY KEY,
         |  upload_id         bigint,
         |  serving_info_ts   bigint,
         |  serving_info      blob
         |) WITH compaction = {'class': 'IncrementalCompactionStrategy'}""".stripMargin,
      s"""CREATE TABLE IF NOT EXISTS $ks.$Streaming (
         |  dataset      text,
         |  key_bytes    blob,
         |  day_bucket   int,
         |  ts_millis    bigint,
         |  value_digest blob,
         |  value_bytes  blob,
         |  PRIMARY KEY ((dataset, key_bytes, day_bucket), ts_millis, value_digest)
         |) WITH CLUSTERING ORDER BY (ts_millis ASC, value_digest ASC)
         |  AND default_time_to_live = ${c.ttlStreamingSeconds}
         |  AND compaction = {'class': 'TimeWindowCompactionStrategy',
         |                    'compaction_window_unit': 'DAYS',
         |                    'compaction_window_size': 1}
         |  AND tombstone_gc = {'mode': 'immediate'}""".stripMargin,
      s"""CREATE TABLE IF NOT EXISTS $ks.$Tiles (
         |  dataset     text,
         |  key_bytes   blob,
         |  day_bucket  int,
         |  tile_start  bigint,
         |  ts_millis   bigint,
         |  value_bytes blob,
         |  PRIMARY KEY ((dataset, key_bytes, day_bucket), tile_start)
         |) WITH CLUSTERING ORDER BY (tile_start ASC)
         |  AND default_time_to_live = ${c.ttlStreamingSeconds}
         |  AND compaction = {'class': 'IncrementalCompactionStrategy'}""".stripMargin,
      s"""CREATE TABLE IF NOT EXISTS $ks.$Stats (
         |  dataset      text,
         |  key_bytes    blob,
         |  month_bucket int,
         |  ts_millis    bigint,
         |  value_bytes  blob,
         |  PRIMARY KEY ((dataset, key_bytes, month_bucket), ts_millis)
         |) WITH CLUSTERING ORDER BY (ts_millis ASC)
         |  AND compaction = {'class': 'IncrementalCompactionStrategy'}""".stripMargin,
      s"""CREATE TABLE IF NOT EXISTS $ks.$StatsBuckets (
         |  dataset      text,
         |  key_bytes    blob,
         |  month_bucket int,
         |  PRIMARY KEY ((dataset, key_bytes), month_bucket)
         |) WITH compaction = {'class': 'IncrementalCompactionStrategy'}""".stripMargin
    )
  }

  /** Creates or checks the schema. Runs DDL only when `autoCreate` is true. */
  def ensure(session: CqlSession, c: ScyllaDBConfig): Unit = {
    if (c.autoCreate) {
      // A schema change is slow, even with IF NOT EXISTS. Run DDL only for missing objects.
      val keyspaceExists = session
        .execute(SimpleStatement.newInstance(
          "SELECT keyspace_name FROM system_schema.keyspaces WHERE keyspace_name = ?", c.keyspace))
        .one() != null
      val existing = if (keyspaceExists) tableNames(session, c) else Set.empty[String]
      val ddl = (if (keyspaceExists) Nil else Seq(createKeyspace(c))) ++
        AllTables.zip(createTables(c)).collect { case (t, stmt) if !existing.contains(t) => stmt }
      ddl.foreach { stmt =>
        session.execute(SimpleStatement.newInstance(stmt).setTimeout(Duration.ofSeconds(60)))
      }
      if (ddl.nonEmpty && !session.checkSchemaAgreement())
        logger.warn(s"Schema agreement not reached after creating keyspace ${c.keyspace}")
    }
    checkTables(session, c)
    checkTtls(session, c)
  }

  private def tableNames(session: CqlSession, c: ScyllaDBConfig): Set[String] =
    rows(session.execute(SimpleStatement.newInstance(
      "SELECT table_name FROM system_schema.tables WHERE keyspace_name = ?", c.keyspace)))
      .map(_.getString("table_name")).toSet

  private def checkTables(session: CqlSession, c: ScyllaDBConfig): Unit = {
    val existing = tableNames(session, c)
    val missing  = AllTables.filterNot(existing.contains)
    if (missing.nonEmpty)
      throw new IllegalStateException(
        s"Keyspace ${c.keyspace} has no table ${missing.mkString(", ")}. " +
          s"Set ${ScyllaDBConfig.AutoCreateKey}=true or create the tables from docs/data-model.md.")
  }

  private def rows(rs: com.datastax.oss.driver.api.core.cql.ResultSet): Vector[com.datastax.oss.driver.api.core.cql.Row] = {
    val out = Vector.newBuilder[com.datastax.oss.driver.api.core.cql.Row]
    rs.forEach(r => { out += r; () })
    out.result()
  }

  private def checkTtls(session: CqlSession, c: ScyllaDBConfig): Unit = {
    val expected = Map("batch" -> c.ttlBatchSeconds, "streaming" -> c.ttlStreamingSeconds, "tiles" -> c.ttlStreamingSeconds)
    val rs = session.execute(
      SimpleStatement.newInstance(
        "SELECT table_name, default_time_to_live FROM system_schema.tables WHERE keyspace_name = ?", c.keyspace))
    rows(rs).foreach { row =>
      val table = row.getString("table_name")
      expected.get(table).foreach { want =>
        val have = row.getInt("default_time_to_live")
        if (have != want)
          logger.warn(
            s"Table ${c.keyspace}.$table has default_time_to_live $have, but the config asks for $want. " +
              "The table keeps its value. Use ALTER TABLE to change it.")
      }
    }
  }
}
