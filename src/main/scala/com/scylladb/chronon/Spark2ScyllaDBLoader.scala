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

import ai.chronon.api.{Constants, PartitionSpec}
import ai.chronon.online.KVStore.PutRequest
import org.apache.spark.sql.functions.{col, lit}
import org.apache.spark.sql.{DataFrame, Row, SparkSession}
import org.slf4j.LoggerFactory

import java.nio.charset.StandardCharsets.UTF_8
import java.util.concurrent.Semaphore
import java.util.concurrent.atomic.{AtomicLong, AtomicReference}
import java.util.function.BiConsumer
import scala.util.{Failure, Success}

/** Bulk upload of a Chronon `_upload` table into ScyllaDB.
  *
  * `ScyllaDBKVStore.bulkPut` and the `main` method use the same code. The
  * steps are in docs/data-model.md, section "Bulk upload":
  *
  *  1. Write all rows of a batch dataset under a new upload id (the start time in milliseconds).
  *  1. Cap the requests in flight in each executor (`scylladb.bulk.max-in-flight`).
  *  1. If a task has failed writes, fail the task. Spark retries it. The writes are idempotent.
  *  1. After all tasks succeed, write the `batch_registry` row: upload id and serving info in one INSERT.
  *
  * If the upload fails before step 4, readers keep the current upload.
  * Stats datasets have no upload id. Their rows go through the normal write path.
  */
object Spark2ScyllaDBLoader {
  private val logger = LoggerFactory.getLogger(getClass)

  final case class LoadSummary(dataset: String,
                               uploadId: Option[Long],
                               rowsRead: Long,
                               rowsWritten: Long,
                               rowsDropped: Long,
                               switched: Boolean)

  val PartitionColumnConfKey = "spark.chronon.partition.column"
  val PartitionFormatConfKey = "spark.chronon.partition.format"
  val DefaultPartitionColumn = "ds"
  val DefaultPartitionFormat = "yyyy-MM-dd"

  /** `<gb>_upload` to `<GB>_BATCH`. Stats upload tables go to the stats datasets. */
  def datasetForTable(tableName: String): String = {
    val upper = tableName.toUpperCase
    if (upper.endsWith("_LOGGED_DAILY_STATS_UPLOAD")) Constants.LogStatsBatchDataset
    else if (upper.endsWith("_DAILY_STATS_UPLOAD")) Constants.StatsBatchDataset
    else if (upper.endsWith("_CONSISTENCY_UPLOAD")) Constants.ConsistencyMetricsDataset
    else {
      val base = tableName.substring(tableName.lastIndexOf('.') + 1).toUpperCase.stripSuffix("_UPLOAD")
      s"${base}_BATCH"
    }
  }

  /** Entry point of `KVStore.bulkPut`. `partition = null` loads all rows. */
  def bulkPut(table: String, dataset: String, partition: String, userConf: Map[String, String]): Unit = {
    val spark = SparkSession.getActiveSession.getOrElse(SparkSession.builder().getOrCreate())
    upload(spark, table, Option(dataset), Option(partition), userConf)
  }

  def upload(spark: SparkSession,
             tableName: String,
             dataset: Option[String],
             partition: Option[String],
             userConf: Map[String, String],
             allowEmpty: Boolean = false): LoadSummary = {
    val config = ScyllaDBConfig.fromUserConf(userConf)
    val target = dataset.getOrElse(datasetForTable(tableName))
    if (!target.endsWith(DataModel.BatchSuffix))
      throw new IllegalArgumentException(s"The loader writes _BATCH datasets only. Got: $target")

    val partitionColumn = spark.conf.get(PartitionColumnConfKey, DefaultPartitionColumn)
    val spec            = PartitionSpec(format = spark.conf.get(PartitionFormatConfKey, DefaultPartitionFormat), spanMillis = DataModel.DayMillis)

    val source = spark.table(tableName)
    Seq("key_bytes", "value_bytes").foreach { c =>
      if (!source.columns.contains(c))
        throw new IllegalArgumentException(s"Table $tableName has no column $c. Columns: ${source.columns.mkString(", ")}")
    }
    val hasPartitionColumn = source.columns.contains(partitionColumn)
    val filtered = partition match {
      case Some(p) =>
        if (!hasPartitionColumn)
          throw new IllegalArgumentException(s"Table $tableName has no partition column $partitionColumn ($PartitionColumnConfKey)")
        source.filter(col(partitionColumn) === lit(p))
      case None => source
    }
    val tsColumn = filtered.columns.find(_.equalsIgnoreCase("ts"))
    if (tsColumn.isEmpty && partition.isEmpty && !hasPartitionColumn)
      throw new IllegalArgumentException(s"Table $tableName has no ts column and no partition column $partitionColumn")

    // Fixed shape: key_bytes, value_bytes, ts (nullable), ds (nullable).
    val shaped: DataFrame = filtered.select(
      col("key_bytes"),
      col("value_bytes"),
      tsColumn.map(c => col(c).cast("long")).getOrElse(lit(null).cast("long")).as("__ts"),
      (if (hasPartitionColumn) col(partitionColumn).cast("string") else lit(null).cast("string")).as("__ds")
    )
    val defaultTs: Option[Long] = partition.map(p => spec.epochMillis(p) + spec.spanMillis)

    DataModel.classify(target, Array.emptyByteArray) match {
      case DataModel.StatsKind => putUpload(spark, shaped, tableName, target, spec, defaultTs, config, allowEmpty)
      case _                   => batchUpload(spark, shaped, tableName, target, spec, defaultTs, config, allowEmpty)
    }
  }

  private def tsOf(row: Row, spec: PartitionSpec, defaultTs: Option[Long]): Long =
    if (!row.isNullAt(2)) row.getLong(2)
    else defaultTs.getOrElse(spec.epochMillis(row.getString(3)) + spec.spanMillis)

  private def batchUpload(spark: SparkSession,
                          shaped: DataFrame,
                          tableName: String,
                          target: String,
                          spec: PartitionSpec,
                          defaultTs: Option[Long],
                          config: ScyllaDBConfig,
                          allowEmpty: Boolean): LoadSummary = {
    val uploadId  = System.currentTimeMillis()
    val isServing = col("key_bytes") === lit(Constants.GroupByServingInfoKey.getBytes(UTF_8))

    val servingRows = shaped.filter(isServing).collect()
    if (servingRows.isEmpty)
      throw new IllegalStateException(
        s"Table $tableName has no ${Constants.GroupByServingInfoKey} row. The loader does not write and does not switch $target.")
    val serving       = servingRows.maxBy(r => tsOf(r, spec, defaultTs))
    val servingInfo   = serving.getAs[Array[Byte]](1)
    val servingInfoTs = tsOf(serving, spec, defaultTs)

    val rowsRead    = spark.sparkContext.longAccumulator("rowsRead")
    val rowsWritten = spark.sparkContext.longAccumulator("rowsWritten")
    val rowsDropped = spark.sparkContext.longAccumulator("rowsDropped")
    val userConf    = config.userConf
    val maxInFlight = config.bulkMaxInFlight

    logger.info(s"Upload $uploadId of $target from $tableName: start. max-in-flight=$maxInFlight")
    shaped.filter(!isServing || col("key_bytes").isNull).foreachPartition { (rows: Iterator[Row]) =>
      val store = ScyllaDBKVStore(userConf)
      writeCapped(rows, maxInFlight, rowsRead, rowsWritten, rowsDropped) { row =>
        store.insertBatchRow(target, uploadId, row.getAs[Array[Byte]](0), row.getAs[Array[Byte]](1), tsOf(row, spec, defaultTs))
      }
    }

    checkEmpty(rowsRead.value, tableName, allowEmpty)
    ScyllaDBKVStore(config).switchUpload(target, uploadId, servingInfoTs, servingInfo)
    val summary = LoadSummary(target, Some(uploadId), rowsRead.value, rowsWritten.value, rowsDropped.value, switched = true)
    logger.info(
      s"Upload ${summary.uploadId.get} of $target from $tableName: switched. " +
        s"read=${summary.rowsRead} written=${summary.rowsWritten} dropped=${summary.rowsDropped}")
    summary
  }

  private def putUpload(spark: SparkSession,
                        shaped: DataFrame,
                        tableName: String,
                        target: String,
                        spec: PartitionSpec,
                        defaultTs: Option[Long],
                        config: ScyllaDBConfig,
                        allowEmpty: Boolean): LoadSummary = {
    val rowsRead    = spark.sparkContext.longAccumulator("rowsRead")
    val rowsWritten = spark.sparkContext.longAccumulator("rowsWritten")
    val rowsDropped = spark.sparkContext.longAccumulator("rowsDropped")
    val userConf    = config.userConf
    val maxInFlight = config.bulkMaxInFlight

    shaped.foreachPartition { (rows: Iterator[Row]) =>
      val store = ScyllaDBKVStore(userConf)
      writeCapped(rows, maxInFlight, rowsRead, rowsWritten, rowsDropped) { row =>
        val req = PutRequest(row.getAs[Array[Byte]](0), row.getAs[Array[Byte]](1), target, Some(tsOf(row, spec, defaultTs)))
        val f   = new java.util.concurrent.CompletableFuture[Unit]()
        store.put(req).onComplete {
          case Success(true)  => f.complete(())
          case Success(false) => f.completeExceptionally(new RuntimeException(s"Write failed for dataset $target"))
          case Failure(e)     => f.completeExceptionally(e)
        }(store.executionContext)
        f
      }
    }
    checkEmpty(rowsRead.value, tableName, allowEmpty)
    val summary = LoadSummary(target, None, rowsRead.value, rowsWritten.value, rowsDropped.value, switched = false)
    logger.info(s"Load of $target from $tableName: read=${summary.rowsRead} written=${summary.rowsWritten} dropped=${summary.rowsDropped}")
    summary
  }

  private def checkEmpty(rowsRead: Long, tableName: String, allowEmpty: Boolean): Unit =
    if (rowsRead == 0 && !allowEmpty)
      throw new IllegalStateException(s"Selected zero rows from $tableName. Set allowEmpty (--allow-empty) to load an empty upload.")

  /** Runs `write` for each row with at most `maxInFlight` requests in flight.
    * Fails the task if a write failed. */
  private def writeCapped[T](rows: Iterator[Row],
                             maxInFlight: Int,
                             rowsRead: org.apache.spark.util.LongAccumulator,
                             rowsWritten: org.apache.spark.util.LongAccumulator,
                             rowsDropped: org.apache.spark.util.LongAccumulator)(
      write: Row => java.util.concurrent.CompletionStage[T]): Unit = {
    val inFlight   = new Semaphore(maxInFlight)
    val ok         = new AtomicLong()
    val failed     = new AtomicLong()
    val firstError = new AtomicReference[Throwable]()
    var read       = 0L
    var dropped    = 0L
    val done = new BiConsumer[T, Throwable] {
      override def accept(v: T, e: Throwable): Unit = {
        if (e == null) ok.incrementAndGet()
        else {
          failed.incrementAndGet()
          firstError.compareAndSet(null, e)
        }
        inFlight.release()
      }
    }
    rows.foreach { row =>
      read += 1
      if (row.isNullAt(0) || row.isNullAt(1)) dropped += 1
      else {
        inFlight.acquire()
        try write(row).whenComplete(done)
        catch { case e: Throwable => done.accept(null.asInstanceOf[T], e) }
      }
    }
    inFlight.acquire(maxInFlight)
    inFlight.release(maxInFlight)
    rowsRead.add(read)
    rowsDropped.add(dropped)
    rowsWritten.add(ok.get())
    if (failed.get() > 0)
      throw new RuntimeException(s"${failed.get()} of $read rows failed in this task", Futures.unwrap(firstError.get()))
  }

  /** `spark-submit --class com.scylladb.chronon.Spark2ScyllaDBLoader <assembly jar>
    *   --table-name <db.table> [--end-ds <ds>] [--dataset <NAME_BATCH>] [--allow-empty] -Zscylladb.contact-points=... -Zscylladb.local-dc=...` */
  def main(args: Array[String]): Unit = {
    // The driver threads are not daemon threads. Close the sessions, or the JVM does not exit.
    val ok =
      try { run(args); true }
      catch {
        case e: Throwable =>
          logger.error(s"Load failed: ${e.getClass.getName}: ${e.getMessage}", e)
          false
      } finally {
        ScyllaDBSessionHolder.clear()
        SparkSession.getActiveSession.foreach(_.stop())
      }
    if (!ok) sys.exit(1)
  }

  /** Parses the arguments of [[main]] and runs the load. Does not close the sessions. */
  def run(args: Array[String]): LoadSummary = {
    var table: Option[String]   = None
    var endDs: Option[String]   = None
    var dataset: Option[String] = None
    var allowEmpty              = false
    var userConf                = Map.empty[String, String]
    var rest                    = args.toList
    def usage(msg: String) = throw new IllegalArgumentException(
      s"$msg. Usage: --table-name T [--end-ds DS] [--dataset NAME_BATCH] [--allow-empty] -Zkey=value ...")
    while (rest.nonEmpty) {
      rest match {
        case "--table-name" :: v :: tail => table = Some(v); rest = tail
        case "--end-ds" :: v :: tail     => endDs = Some(v); rest = tail
        case "--dataset" :: v :: tail    => dataset = Some(v); rest = tail
        case "--allow-empty" :: tail     => allowEmpty = true; rest = tail
        case z :: tail if z.startsWith("-Z") && z.contains("=") =>
          val kv = z.drop(2)
          val i  = kv.indexOf('=')
          userConf += kv.substring(0, i) -> kv.substring(i + 1)
          rest = tail
        case other :: _ => usage(s"Unknown argument $other")
        case Nil        =>
      }
    }
    val spark = SparkSession.builder().appName("Spark2ScyllaDBLoader").getOrCreate()
    upload(spark, table.getOrElse(usage("Missing --table-name")), dataset, endDs, userConf, allowEmpty)
  }
}
