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

import ai.chronon.aggregator.windowing.ResolutionUtils
import ai.chronon.api.{Extensions, GroupByServingInfo, ThriftJsonCodec}
import ai.chronon.online.KVStore
import ai.chronon.online.KVStore.{GetRequest, GetResponse, PutRequest, TimedValue}
import com.datastax.oss.driver.api.core.CqlSession
import com.datastax.oss.driver.api.core.cql.{AsyncResultSet, BoundStatement, PreparedStatement, Row, SimpleStatement}

import java.nio.ByteBuffer
import java.nio.charset.StandardCharsets.UTF_8
import java.util.concurrent.{CompletionStage, ConcurrentHashMap}
import scala.collection.mutable.ArrayBuffer
import scala.concurrent.Future
import scala.util.{Failure, Success, Try}

/** ScyllaDB implementation of the Chronon `KVStore` trait.
  *
  * Seven shared tables hold all datasets. The design is in docs/data-model.md.
  * Use [[ScyllaDBKVStore.apply]] to get the store: it gives one store and one
  * session for each JVM and config. */
class ScyllaDBKVStore private[chronon] (val config: ScyllaDBConfig, private[chronon] val session: CqlSession) extends KVStore {
  import DataModel._
  import ScyllaDBKVStore._

  private val ks = config.keyspace

  private def prep(cql: String): PreparedStatement =
    session.prepare(SimpleStatement.newInstance(cql).setIdempotent(true))

  // metadata
  private val insMetadata = prep(s"INSERT INTO $ks.${Schema.Metadata} (dataset, key_bytes, ts_millis, value_bytes) VALUES (?, ?, ?, ?)")
  private val selMetadata = prep(s"SELECT ts_millis, value_bytes FROM $ks.${Schema.Metadata} WHERE dataset = ? AND key_bytes = ?")
  // batch_registry
  private val insRegistry =
    prep(s"INSERT INTO $ks.${Schema.BatchRegistry} (dataset, upload_id, serving_info_ts, serving_info) VALUES (?, ?, ?, ?)")
  private val updServingInfo =
    prep(s"UPDATE $ks.${Schema.BatchRegistry} SET serving_info_ts = ?, serving_info = ? WHERE dataset = ?")
  private val selServingInfo = prep(s"SELECT serving_info_ts, serving_info FROM $ks.${Schema.BatchRegistry} WHERE dataset = ?")
  private val selUploadId    = prep(s"SELECT upload_id FROM $ks.${Schema.BatchRegistry} WHERE dataset = ?")
  // batch
  private val insBatch =
    prep(s"INSERT INTO $ks.${Schema.Batch} (dataset, upload_id, key_bytes, ts_millis, value_bytes) VALUES (?, ?, ?, ?, ?)")
  private val selBatch =
    prep(s"SELECT ts_millis, value_bytes FROM $ks.${Schema.Batch} WHERE dataset = ? AND upload_id = ? AND key_bytes = ?")
  // streaming
  private val insStreaming = prep(
    s"INSERT INTO $ks.${Schema.Streaming} (dataset, key_bytes, day_bucket, ts_millis, value_digest, value_bytes) VALUES (?, ?, ?, ?, ?, ?)")
  private val selStreamingFrom = prep(
    s"SELECT ts_millis, value_bytes FROM $ks.${Schema.Streaming} WHERE dataset = ? AND key_bytes = ? AND day_bucket = ? AND ts_millis >= ?")
  private val selStreamingDay =
    prep(s"SELECT ts_millis, value_bytes FROM $ks.${Schema.Streaming} WHERE dataset = ? AND key_bytes = ? AND day_bucket = ?")
  // tiles
  private val insTile = prep(
    s"INSERT INTO $ks.${Schema.Tiles} (dataset, key_bytes, day_bucket, tile_start, ts_millis, value_bytes) VALUES (?, ?, ?, ?, ?, ?)")
  private val selTilesFrom = prep(
    s"SELECT ts_millis, value_bytes FROM $ks.${Schema.Tiles} WHERE dataset = ? AND key_bytes = ? AND day_bucket = ? AND tile_start >= ?")
  // stats and stats_buckets
  private val insStats =
    prep(s"INSERT INTO $ks.${Schema.Stats} (dataset, key_bytes, month_bucket, ts_millis, value_bytes) VALUES (?, ?, ?, ?, ?)")
  private val insStatsBucket =
    prep(s"INSERT INTO $ks.${Schema.StatsBuckets} (dataset, key_bytes, month_bucket) VALUES (?, ?, ?)")
  private val selStatsBucketsFrom =
    prep(s"SELECT month_bucket FROM $ks.${Schema.StatsBuckets} WHERE dataset = ? AND key_bytes = ? AND month_bucket >= ?")
  private val selStatsBucketsAll =
    prep(s"SELECT month_bucket FROM $ks.${Schema.StatsBuckets} WHERE dataset = ? AND key_bytes = ?")
  private val selStats = prep(
    s"SELECT ts_millis, value_bytes FROM $ks.${Schema.Stats} WHERE dataset = ? AND key_bytes = ? AND month_bucket = ? AND ts_millis >= ?")

  private val uploadIdCache = new ConcurrentHashMap[String, Cached[Option[Long]]]()
  private val tilingCache   = new ConcurrentHashMap[String, Cached[Tiling]]()
  private val statsBuckets  = ConcurrentHashMap.newKeySet[String]()

  // ---------------------------------------------------------------- KVStore

  /** The schema is shared by all datasets. The store creates it when it
    * starts (see [[Schema.ensure]]). This method does no work for each
    * dataset and does not remove data. */
  override def create(dataset: String): Unit =
    logger.info(s"create($dataset): all datasets share the tables in keyspace $ks. No action.")

  override def multiGet(requests: collection.Seq[GetRequest]): Future[collection.Seq[GetResponse]] =
    Future.sequence(requests.toVector.map(getOne))

  override def multiPut(requests: collection.Seq[PutRequest]): Future[collection.Seq[Boolean]] =
    Future.sequence(requests.toVector.map(putOne))

  override def bulkPut(sourceOfflineTable: String, destinationOnlineDataSet: String, partition: String): Unit =
    Spark2ScyllaDBLoader.bulkPut(sourceOfflineTable, destinationOnlineDataSet, partition, config.userConf)

  /** Closes the session of this config and removes the store from the JVM cache. */
  def close(): Unit = {
    stores.remove(config, this)
    ScyllaDBSessionHolder.close(config)
  }

  // ---------------------------------------------------------------- reads

  private def getOne(req: GetRequest): Future[GetResponse] = {
    val values: Future[Try[Seq[TimedValue]]] = Futures.safely {
      classify(req.dataset, req.keyBytes) match {
        case MetadataKind =>
          readPoint(read(selMetadata, req.dataset, bb(req.keyBytes)), "ts_millis", "value_bytes", req)
        case BatchRegistryKind =>
          readPoint(read(selServingInfo, req.dataset), "serving_info_ts", "serving_info", req)
        case BatchKind =>
          uploadIdFor(req.dataset).flatMap {
            case None =>
              Future.successful(Failure(new NoSuchElementException(
                s"No batch upload for dataset ${req.dataset}: no row in batch_registry")))
            case Some(id) =>
              readPoint(read(selBatch, req.dataset, Long.box(id), bb(req.keyBytes)), "ts_millis", "value_bytes", req)
          }
        case StreamingKind =>
          tilingFor(req.dataset).flatMap {
            case Untiled         => readStreaming(req)
            case Tiled(size)     => readTiles(req, size)
            case Unusable(cause) => Future.successful(Failure(new IllegalStateException(cause)))
          }
        case StatsKind => readStats(req)
      }
    }
    values.recover { case e => Failure(e) }.map(v => GetResponse(req, v))
  }

  private def readPoint(stmt: BoundStatement, tsCol: String, valueCol: String, req: GetRequest): Future[Try[Seq[TimedValue]]] =
    fetchAll(stmt).map { rows =>
      val values = rows.filterNot(_.isNull(valueCol)).map(r => TimedValue(bytes(r, valueCol), r.getLong(tsCol)))
      if (values.isEmpty)
        Failure(new NoSuchElementException(s"No value for key in dataset ${req.dataset}"))
      else
        Success(req.afterTsMillis.fold(values)(after => values.filter(_.millis >= after)))
    }

  /** The day buckets to read: from the day of `fromMillis` to today, limited to the TTL. */
  private def days(fromMillis: Option[Long]): Range = {
    val today  = dayBucket(System.currentTimeMillis())
    val oldest = today - config.streamingTtlDays
    val first  = math.max(fromMillis.map(dayBucket).getOrElse(oldest), oldest)
    first to today
  }

  private def readStreaming(req: GetRequest): Future[Try[Seq[TimedValue]]] = {
    val key      = bb(req.keyBytes)
    val afterDay = req.afterTsMillis.map(dayBucket)
    val queries = days(req.afterTsMillis).map { d =>
      if (afterDay.contains(d)) read(selStreamingFrom, req.dataset, key, Int.box(d), Long.box(req.afterTsMillis.get))
      else read(selStreamingDay, req.dataset, key, Int.box(d))
    }
    Future.sequence(queries.toVector.map(fetchAll)).map(pages => Success(pages.flatten.map(timedValue)))
  }

  private def readTiles(req: GetRequest, tileSize: Long): Future[Try[Seq[TimedValue]]] = {
    val key       = bb(req.keyBytes)
    val fromTile  = req.afterTsMillis.map(tileStart(_, tileSize))
    val afterDay  = fromTile.map(dayBucket)
    val queries = days(fromTile).map { d =>
      val lower = if (afterDay.contains(d)) fromTile.get else Long.MinValue
      read(selTilesFrom, req.dataset, key, Int.box(d), Long.box(lower))
    }
    Future.sequence(queries.toVector.map(fetchAll)).map(pages => Success(pages.flatten.map(timedValue)))
  }

  private def readStats(req: GetRequest): Future[Try[Seq[TimedValue]]] = {
    val key = bb(req.keyBytes)
    val bucketsStmt = req.afterTsMillis match {
      case Some(after) => read(selStatsBucketsFrom, req.dataset, key, Int.box(monthBucket(after)))
      case None        => read(selStatsBucketsAll, req.dataset, key)
    }
    val lower = Long.box(req.afterTsMillis.getOrElse(Long.MinValue))
    fetchAll(bucketsStmt).flatMap { rows =>
      val months = rows.map(_.getInt("month_bucket"))
      Future
        .sequence(months.map(m => fetchAll(read(selStats, req.dataset, key, Int.box(m), lower))))
        .map(pages => Success(pages.flatten.map(timedValue)))
    }
  }

  // ---------------------------------------------------------------- writes

  private def putOne(p: PutRequest): Future[Boolean] =
    Futures
      .safely(write(p))
      .map(_ => true)
      .recover {
        case e =>
          logger.error(s"Write failed for dataset ${p.dataset}: ${e.getClass.getName}: ${e.getMessage}")
          false
      }

  private def write(p: PutRequest): Future[Unit] = {
    val ts    = p.tsMillis.getOrElse(System.currentTimeMillis())
    val key   = bb(p.keyBytes)
    val value = bb(p.valueBytes)
    classify(p.dataset, p.keyBytes) match {
      case MetadataKind =>
        exec(writeStmt(insMetadata, p.dataset, key, Long.box(ts), value))
      case BatchRegistryKind =>
        exec(writeStmt(updServingInfo, Long.box(ts), value, p.dataset)).map(_ => invalidate(p.dataset))
      case BatchKind =>
        uploadIdFor(p.dataset).flatMap { id =>
          exec(writeStmt(insBatch, p.dataset, Long.box(id.getOrElse(0L)), key, Long.box(ts), value))
        }
      case StreamingKind =>
        tilingFor(p.dataset).flatMap {
          case Untiled =>
            val digest = bb(valueDigest(p.valueBytes))
            exec(writeStmt(insStreaming, p.dataset, key, Int.box(dayBucket(ts)), Long.box(ts), digest, value))
          case Tiled(size) =>
            val start = tileStart(ts, size)
            exec(writeStmt(insTile, p.dataset, key, Int.box(dayBucket(start)), Long.box(start), Long.box(ts), value))
          case Unusable(cause) =>
            Future.failed(new IllegalStateException(cause))
        }
      case StatsKind =>
        val month     = monthBucket(ts)
        val bucketKey = s"${p.dataset}|${hex(p.keyBytes)}|$month"
        val bucket =
          if (statsBuckets.contains(bucketKey)) Future.unit
          else
            exec(writeStmt(insStatsBucket, p.dataset, key, Int.box(month))).map { _ =>
              if (statsBuckets.size() > MaxStatsBuckets) statsBuckets.clear()
              statsBuckets.add(bucketKey)
              ()
            }
        val entry = exec(writeStmt(insStats, p.dataset, key, Int.box(month), Long.box(ts), value))
        bucket.zip(entry).map(_ => ())
    }
  }

  // ---------------------------------------------------------------- bulk upload support

  /** Writes one row of a bulk upload. The caller caps the requests in flight. */
  private[chronon] def insertBatchRow(dataset: String,
                                      uploadId: Long,
                                      keyBytes: Array[Byte],
                                      valueBytes: Array[Byte],
                                      tsMillis: Long): CompletionStage[AsyncResultSet] =
    session.executeAsync(writeStmt(insBatch, dataset, Long.box(uploadId), bb(keyBytes), Long.box(tsMillis), bb(valueBytes)))

  /** Makes `uploadId` the current upload of `dataset`, with its serving info, in one INSERT. */
  private[chronon] def switchUpload(dataset: String, uploadId: Long, servingInfoTs: Long, servingInfo: Array[Byte]): Unit = {
    session.execute(writeStmt(insRegistry, dataset, Long.box(uploadId), Long.box(servingInfoTs), bb(servingInfo)))
    // Stores in this JVM see the switch now. Other JVMs see it when their cache expires.
    stores.values().forEach(s => s.invalidate(dataset))
  }

  /** The current upload id of a batch dataset, read now (no cache). */
  def currentUploadId(dataset: String): Option[Long] = {
    val row = session.execute(read(selUploadId, dataset)).one()
    Option(row).map(r => if (r.isNull("upload_id")) 0L else r.getLong("upload_id"))
  }

  // ---------------------------------------------------------------- registry cache

  private def cached[T](cache: ConcurrentHashMap[String, Cached[T]], key: String)(load: => Future[T]): Future[T] = {
    if (config.registryCacheMillis <= 0) return load
    val now     = System.currentTimeMillis()
    val current = cache.get(key)
    if (current != null && current.expiresAt > now) current.value
    else {
      val entry = Cached(now + config.registryCacheMillis, Futures.safely(load))
      cache.put(key, entry)
      entry.value.failed.foreach(_ => cache.remove(key, entry))
      entry.value
    }
  }

  /** None: the dataset has no registry row. A row with no upload id (serving
    * info written by multiPut only) gives upload id 0. */
  private def uploadIdFor(dataset: String): Future[Option[Long]] =
    cached(uploadIdCache, dataset) {
      fetchAll(read(selUploadId, dataset)).map(_.headOption.map(r => if (r.isNull("upload_id")) 0L else r.getLong("upload_id")))
    }

  private def tilingFor(streamingDataset: String): Future[Tiling] =
    cached(tilingCache, streamingDataset) {
      val batchDataset = batchDatasetFor(streamingDataset)
      fetchAll(read(selServingInfo, batchDataset)).map { rows =>
        rows.headOption.filterNot(_.isNull("serving_info")) match {
          case None    => Unusable(s"No group_by_serving_info in batch_registry for $batchDataset. Upload the GroupBy first.")
          case Some(r) => tilingOf(new String(bytes(r, "serving_info"), UTF_8), batchDataset)
        }
      }
    }

  private[chronon] def invalidate(batchDataset: String): Unit = {
    uploadIdCache.remove(batchDataset)
    tilingCache.remove(batchDataset.stripSuffix(BatchSuffix) + StreamingSuffix)
  }

  // ---------------------------------------------------------------- driver helpers

  private def read(ps: PreparedStatement, values: AnyRef*): BoundStatement =
    ps.bind(values: _*).setConsistencyLevel(config.readConsistency).setIdempotent(true)

  private def writeStmt(ps: PreparedStatement, values: AnyRef*): BoundStatement =
    ps.bind(values: _*).setConsistencyLevel(config.writeConsistency).setIdempotent(true)

  private def exec(stmt: BoundStatement): Future[Unit] =
    Futures.toScala(session.executeAsync(stmt)).map(_ => ())

  /** Reads all pages of a result. */
  private def fetchAll(stmt: BoundStatement): Future[Vector[Row]] = {
    def loop(stage: CompletionStage[AsyncResultSet], acc: ArrayBuffer[Row]): Future[Vector[Row]] =
      Futures.toScala(stage).flatMap { rs =>
        rs.currentPage().forEach(r => { acc += r; () })
        if (rs.hasMorePages) loop(rs.fetchNextPage(), acc) else Future.successful(acc.toVector)
      }
    loop(session.executeAsync(stmt), ArrayBuffer.empty[Row])
  }
}

object ScyllaDBKVStore {
  private val stores = new ConcurrentHashMap[ScyllaDBConfig, ScyllaDBKVStore]()

  /** The store for this `userConf`. One instance for each JVM and config. */
  def apply(userConf: Map[String, String]): ScyllaDBKVStore = apply(ScyllaDBConfig.fromUserConf(userConf))

  def apply(config: ScyllaDBConfig): ScyllaDBKVStore =
    stores.computeIfAbsent(config, (c: ScyllaDBConfig) => new ScyllaDBKVStore(c, ScyllaDBSessionHolder.get(c)))

  private val MaxStatsBuckets = 100000

  private final case class Cached[T](expiresAt: Long, value: Future[T])

  private[chronon] sealed trait Tiling
  private[chronon] case object Untiled                   extends Tiling
  private[chronon] final case class Tiled(size: Long)    extends Tiling
  private[chronon] final case class Unusable(cause: String) extends Tiling

  /** Rule 3 of "Dataset routing" and section "Tile size". */
  private[chronon] def tilingOf(servingInfoJson: String, batchDataset: String): Tiling =
    Try(ThriftJsonCodec.fromJsonStr[GroupByServingInfo](servingInfoJson, false, classOf[GroupByServingInfo])) match {
      case Failure(e) => Unusable(s"Cannot parse group_by_serving_info of $batchDataset: ${e.getMessage}")
      case Success(info) =>
        val groupBy = info.getGroupBy
        if (groupBy == null) Unusable(s"group_by_serving_info of $batchDataset has no GroupBy")
        else if (!new Extensions.GroupByOps(groupBy).isTilingEnabled) Untiled
        else
          ResolutionUtils.getSmallestWindowResolutionInMillis(groupBy) match {
            case Some(size) => Tiled(size)
            case None       => Unusable(s"GroupBy of $batchDataset has tiling on, but no windows")
          }
    }

  private def bb(bytes: Array[Byte]): ByteBuffer = if (bytes == null) null else ByteBuffer.wrap(bytes)

  private def bytes(row: Row, col: String): Array[Byte] = {
    val buf = row.getByteBuffer(col)
    val out = new Array[Byte](buf.remaining())
    buf.duplicate().get(out)
    out
  }

  private def timedValue(row: Row): TimedValue = TimedValue(bytes(row, "value_bytes"), row.getLong("ts_millis"))

  private def hex(bytes: Array[Byte]): String = bytes.map(b => f"${b & 0xff}%02x").mkString
}
