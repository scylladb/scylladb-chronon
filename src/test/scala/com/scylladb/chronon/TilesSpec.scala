package com.scylladb.chronon

import ai.chronon.api.{Constants, GroupByServingInfo, PartitionSpec, ThriftJsonCodec}
import ai.chronon.online.GroupByServingInfoParsed
import ai.chronon.online.KVStore.{GetRequest, PutRequest}
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.nio.ByteBuffer

/** Tiled GroupBys. The serving info is a real GroupByServingInfo with
  * `enable_tiling` and a 1 hour window, so the tile size is 5 minutes. */
class TilesSpec extends AnyFlatSpec with Matchers with ScyllaDBSuite {
  import DataModel._

  private val TileSize = 5 * 60000L

  "the serving info" should "turn tiling on in Chronon's own parser" in {
    val json   = ServingInfos.json("team.tiled_gb", tiling = true)
    val info   = ThriftJsonCodec.fromJsonStr[GroupByServingInfo](json, true, classOf[GroupByServingInfo])
    val parsed = new GroupByServingInfoParsed(info, PartitionSpec("yyyy-MM-dd", DayMillis))
    parsed.isTilingEnabled shouldBe true
  }

  "tiles" should "keep one row for each tile and return tiles in ascending order" in {
    val st   = store()
    val name = unique("TILED")
    await(st.put(PutRequest(b(Constants.GroupByServingInfoKey), b(ServingInfos.json(name, tiling = true)), s"${name}_BATCH"))) shouldBe true
    val dataset   = s"${name}_STREAMING"
    val today     = dayBucket(System.currentTimeMillis())
    val todayMs   = today.toLong * DayMillis
    val yesterday = todayMs - DayMillis
    val t0        = todayMs + 10 * 60000 // tile [00:10, 00:15)

    // The Flink tiled job writes the full IR of a tile on every event.
    val writes = Seq(
      "ir-y"  -> (yesterday + 23 * 3600000L + 1000),
      "ir-1a" -> (t0 + 1000),
      "ir-1b" -> (t0 + 2000),
      "ir-1c" -> (t0 + 3000),
      "ir-2"  -> (t0 + TileSize + 1000)
    )
    writes.foreach { case (v, ts) => await(st.put(PutRequest(b("user1"), b(v), dataset, Some(ts)))) shouldBe true }

    val all = await(st.multiGet(Seq(GetRequest(b("user1"), dataset, Some(yesterday))))).head.values.get
    all.map(v => s(v.bytes) -> v.millis) shouldBe Seq("ir-y" -> writes.head._2, "ir-1c" -> (t0 + 3000), "ir-2" -> (t0 + TileSize + 1000))

    // The filter is on tile_start, not on ts_millis.
    val fromTile2 = await(st.multiGet(Seq(GetRequest(b("user1"), dataset, Some(t0 + TileSize + 10))))).head.values.get
    fromTile2.map(v => s(v.bytes)) shouldBe Seq("ir-2")

    val key = ByteBuffer.wrap(b("user1"))
    count(st, "SELECT tile_start FROM chronon_test.tiles WHERE dataset = ? AND key_bytes = ? AND day_bucket = ?", dataset, key, Int.box(today)) shouldBe 2
    count(st, "SELECT tile_start FROM chronon_test.tiles WHERE dataset = ? AND key_bytes = ? AND day_bucket = ? AND tile_start = ?",
      dataset, key, Int.box(today), Long.box(t0)) shouldBe 1
    count(st, "SELECT ts_millis FROM chronon_test.streaming WHERE dataset = ? AND key_bytes = ? AND day_bucket = ?", dataset, key, Int.box(today)) shouldBe 0
  }

  it should "keep the last write when an older IR arrives late (documented limit)" in {
    val st   = store()
    val name = unique("TILED")
    await(st.put(PutRequest(b(Constants.GroupByServingInfoKey), b(ServingInfos.json(name, tiling = true)), s"${name}_BATCH"))) shouldBe true
    val dataset = s"${name}_STREAMING"
    val t0      = dayBucket(System.currentTimeMillis()).toLong * DayMillis
    await(st.put(PutRequest(b("u"), b("ir-new"), dataset, Some(t0 + 2000))))
    await(st.put(PutRequest(b("u"), b("ir-old"), dataset, Some(t0 + 1000)))) // unorderedWait in Flink
    val v = await(st.multiGet(Seq(GetRequest(b("u"), dataset, Some(t0))))).head.values.get
    v.map(x => s(x.bytes) -> x.millis) shouldBe Seq("ir-old" -> (t0 + 1000))
  }

  it should "reject a write when tiling is on but the GroupBy has no windows" in {
    val st   = store()
    val name = unique("TILED")
    await(st.put(PutRequest(b(Constants.GroupByServingInfoKey), b(ServingInfos.json(name, tiling = true, windows = Nil)), s"${name}_BATCH")))
    await(st.multiPut(Seq(PutRequest(b("u"), b("ir"), s"${name}_STREAMING", Some(1L))))) shouldBe Seq(false)
  }
}
