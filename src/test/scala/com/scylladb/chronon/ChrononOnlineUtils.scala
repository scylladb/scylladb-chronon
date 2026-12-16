/*
 *    Copyright (C) 2023 The Chronon Authors.
 *
 *    Licensed under the Apache License, Version 2.0 (the "License");
 *    you may not use this file except in compliance with the License.
 *    You may obtain a copy of the License at
 *
 *        http://www.apache.org/licenses/LICENSE-2.0
 *
 *    Unless required by applicable law or agreed to in writing, software
 *    distributed under the License is distributed on an "AS IS" BASIS,
 *    WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 *    See the License for the specific language governing permissions and
 *    limitations under the License.
 */

// Adapted from airbnb/chronon v0.0.115, spark/src/test/scala/ai/chronon/spark/test/:
// MockApi.scala (MockDecoder), InMemoryStream.scala and OnlineUtils.scala (putStreaming).
// The Chronon test classes are not published.
// Changes: the decoder takes GroupByServingInfoParsed (the ScyllaDBApi decoder contract);
// tiles use real tile boundaries and are written on every event, as the Flink job does.
package com.scylladb.chronon

import ai.chronon.aggregator.windowing.ResolutionUtils
import ai.chronon.api
import ai.chronon.api.Constants
import ai.chronon.api.Extensions.{GroupByOps, SourceOps}
import ai.chronon.online.serde.{AvroConversions, SparkConversions}
import ai.chronon.online.{Api, GroupByServingInfoParsed, KVStore, Mutation, StreamDecoder, TileCodec}
import ai.chronon.spark.GenericRowHandler
import ai.chronon.spark.streaming.GroupBy
import org.apache.avro.generic.{GenericData, GenericRecord}
import org.apache.avro.io.{DecoderFactory, EncoderFactory}
import org.apache.avro.specific.{SpecificDatumReader, SpecificDatumWriter}
import org.apache.spark.sql.execution.streaming.MemoryStream
import org.apache.spark.sql.streaming.Trigger
import org.apache.spark.sql.{DataFrame, Row, SparkSession}

import java.io.ByteArrayOutputStream
import scala.concurrent.Await
import scala.concurrent.duration._

/** Decodes the Avro events that [[ChrononOnlineUtils.putStreaming]] writes. From Chronon's MockDecoder. */
class AvroStreamDecoder(info: GroupByServingInfoParsed) extends StreamDecoder {
  private val inputSchema: api.StructType = info.streamChrononSchema

  override def decode(bytes: Array[Byte]): Mutation = {
    val avroSchema = AvroConversions.fromChrononSchema(inputSchema)
    val reader     = new SpecificDatumReader[GenericRecord](avroSchema)
    val record     = reader.read(null, DecoderFactory.get().binaryDecoder(bytes, null))
    val row: Array[Any] = schema.fields.map { f =>
      AvroConversions.toChrononRow(record.get(f.name), f.fieldType).asInstanceOf[AnyRef]
    }
    val reversalIndex = schema.indexWhere(_.name == Constants.ReversalColumn)
    if (reversalIndex >= 0 && row(reversalIndex).asInstanceOf[Boolean]) Mutation(schema, row, null)
    else Mutation(schema, null, row)
  }

  override def schema: api.StructType = inputSchema
}

object ChrononOnlineUtils {

  private def encode(schema: org.apache.avro.Schema)(row: Row): Array[Byte] = {
    val record = new GenericData.Record(schema)
    row.schema.fieldNames.foreach(name => record.put(name, row.getAs[AnyRef](name)))
    val out     = new ByteArrayOutputStream()
    val encoder = EncoderFactory.get().binaryEncoder(out, null)
    new SpecificDatumWriter[GenericRecord](schema).write(record, encoder)
    encoder.flush()
    out.toByteArray
  }

  /** The events of partitions `>= ds`, without the partition column. */
  private def events(session: SparkSession, groupByConf: api.GroupBy, ds: String): DataFrame =
    session.sql(s"SELECT * FROM ${groupByConf.streamingSource.get.table} WHERE ds >= '$ds'").drop("ds")

  /** Untiled events GroupBy: runs Chronon's Spark streaming job once over an in-memory stream.
    * The job writes through `onlineImpl.genKvStore` (OnlineUtils.putStreaming, dropDsOnWrite = true). */
  def putStreaming(session: SparkSession, groupByConf: api.GroupBy, onlineImpl: Api, ds: String): Unit = {
    val input      = events(session, groupByConf, ds)
    val schema     = api.StructType.from("input", SparkConversions.toChrononSchema(input.schema))
    val avroSchema = AvroConversions.fromChrononSchema(schema)
    import session.implicits._
    implicit val sqlContext: org.apache.spark.sql.SQLContext = session.sqlContext
    val stream = MemoryStream[Array[Byte]]
    stream.addData(input.collect().map(encode(avroSchema)).toSeq)
    new GroupBy(stream.toDF(), session, groupByConf, onlineImpl)
      .buildDataStream()
      .trigger(Trigger.AvailableNow())
      .start()
      .awaitTermination()
  }

  /** Tiled events GroupBy. Groups events by key and tile (the smallest window resolution, as the
    * Flink job does) and writes the tile IR after each event, with the event time as `tsMillis`.
    * Returns the number of tiles. */
  def putTiles(session: SparkSession, groupByConf: api.GroupBy, info: GroupByServingInfoParsed, kvStore: KVStore, ds: String): Int = {
    val input      = events(session, groupByConf, ds)
    val schema     = SparkConversions.toChrononSchema(input.schema).toSeq
    val keyIndex   = input.schema.fieldIndex(groupByConf.keyColumns.get(0))
    val tsIndex    = input.schema.fieldIndex(Constants.TimeColumn)
    val tileSize   = ResolutionUtils.getSmallestWindowResolutionInMillis(groupByConf).get
    val keyToBytes = AvroConversions.encodeBytes(info.keyChrononSchema, GenericRowHandler.func)
    val codec      = new TileCodec(groupByConf, schema)
    val tiles      = input.collect().groupBy(r => (r.get(keyIndex), Math.floorDiv(r.getLong(tsIndex), tileSize)))
    tiles.values.foreach { rows =>
      val aggregator = TileCodec.buildRowAggregator(groupByConf, schema)
      val ir         = aggregator.init
      rows.sortBy(_.getLong(tsIndex)).foreach { row =>
        aggregator.update(ir, SparkConversions.toChrononRow(row, tsIndex))
        val put = KVStore.PutRequest(keyToBytes(Array(row.get(keyIndex))), codec.makeTileIr(ir, isComplete = false),
          groupByConf.streamingDataset, Some(row.getLong(tsIndex)))
        // One write at a time: the last write of a tile holds all its events.
        require(Await.result(kvStore.put(put), 30.seconds), s"Tile write failed for ${groupByConf.streamingDataset}")
      }
    }
    tiles.size
  }
}
