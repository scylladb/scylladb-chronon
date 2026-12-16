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

import ai.chronon.api.Constants

import java.nio.charset.StandardCharsets.UTF_8
import java.security.MessageDigest
import java.time.{Instant, ZoneOffset}

/** Routing rules and key functions of docs/data-model.md. */
object DataModel {
  val DayMillis: Long = 86400000L

  val StatsDatasets: Set[String] =
    Set(Constants.StatsBatchDataset, Constants.LogStatsBatchDataset, Constants.ConsistencyMetricsDataset)

  val StreamingSuffix = "_STREAMING"
  val BatchSuffix     = "_BATCH"

  sealed trait Kind
  case object MetadataKind      extends Kind
  case object StatsKind         extends Kind
  /** A `_STREAMING` dataset. The serving info decides `tiles` or `streaming`. */
  case object StreamingKind     extends Kind
  case object BatchRegistryKind extends Kind
  case object BatchKind         extends Kind

  /** Rules 1, 2 and 4 to 7 of "Dataset routing". Rule 3 needs the serving info. */
  def classify(dataset: String, keyBytes: Array[Byte]): Kind = {
    if (StatsDatasets.contains(dataset)) {
      val key = new String(keyBytes, UTF_8)
      if (key.endsWith(Constants.TimedKvRDDKeySchemaKey) || key.endsWith(Constants.TimedKvRDDValueSchemaKey)) MetadataKind
      else StatsKind
    } else if (dataset.endsWith(StreamingSuffix)) {
      StreamingKind
    } else if (dataset.endsWith(BatchSuffix)) {
      if (isServingInfoKey(keyBytes)) BatchRegistryKind else BatchKind
    } else {
      MetadataKind
    }
  }

  private val ServingInfoKeyBytes = Constants.GroupByServingInfoKey.getBytes(UTF_8)

  def isServingInfoKey(keyBytes: Array[Byte]): Boolean =
    keyBytes != null && java.util.Arrays.equals(keyBytes, ServingInfoKeyBytes)

  /** `<NAME>_STREAMING` to `<NAME>_BATCH`. */
  def batchDatasetFor(streamingDataset: String): String =
    streamingDataset.stripSuffix(StreamingSuffix) + BatchSuffix

  def dayBucket(tsMillis: Long): Int = Math.floorDiv(tsMillis, DayMillis).toInt

  def tileStart(tsMillis: Long, tileSizeMillis: Long): Long =
    Math.floorDiv(tsMillis, tileSizeMillis) * tileSizeMillis

  /** `(year - 1970) * 12 + (month - 1)`, from the UTC date. */
  def monthBucket(tsMillis: Long): Int = {
    val d = Instant.ofEpochMilli(tsMillis).atZone(ZoneOffset.UTC)
    (d.getYear - 1970) * 12 + (d.getMonthValue - 1)
  }

  def valueDigest(valueBytes: Array[Byte]): Array[Byte] =
    MessageDigest.getInstance("MD5").digest(valueBytes)
}
