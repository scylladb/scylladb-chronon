package com.scylladb.chronon

import ai.chronon.api.Constants
import ai.chronon.online.KVStore.{GetRequest, PutRequest}
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.nio.ByteBuffer
import java.time.Instant

/** Stats datasets: month buckets and schema keys. */
class StatsSpec extends AnyFlatSpec with Matchers with ScyllaDBSuite {

  private def ms(iso: String): Long = Instant.parse(iso).toEpochMilli

  "stats" should "read across month buckets, with and without afterTsMillis" in {
    val st      = store()
    val dataset = Constants.StatsBatchDataset
    val join    = unique("team/join.v1")
    val entries = Seq(
      "oct-15" -> ms("2026-10-15T00:00:00Z"),
      "nov-10" -> ms("2026-11-10T00:00:00Z"),
      "nov-20" -> ms("2026-11-20T00:00:00Z"),
      "dec-05" -> ms("2026-12-05T00:00:00Z")
    )
    await(st.multiPut(scala.util.Random.shuffle(entries).map { case (v, ts) => PutRequest(b(join), b(v), dataset, Some(ts)) })) should
      contain only true

    val all = await(st.multiGet(Seq(GetRequest(b(join), dataset, None)))).head.values.get
    all.map(v => s(v.bytes)) shouldBe Seq("oct-15", "nov-10", "nov-20", "dec-05")

    val fromMid = await(st.multiGet(Seq(GetRequest(b(join), dataset, Some(ms("2026-11-15T00:00:00Z")))))).head.values.get
    fromMid.map(v => s(v.bytes)) shouldBe Seq("nov-20", "dec-05")

    count(st, "SELECT month_bucket FROM chronon_test.stats_buckets WHERE dataset = ? AND key_bytes = ?", dataset, ByteBuffer.wrap(b(join))) shouldBe 3
    await(st.multiGet(Seq(GetRequest(b(unique("none")), dataset, None)))).head.values.get shouldBe empty
  }

  it should "store the schema keys as one metadata row" in {
    val st  = store()
    val key = unique("team/join.v1") + Constants.TimedKvRDDKeySchemaKey
    await(st.put(PutRequest(b(key), b("""{"type":"record"}"""), Constants.LogStatsBatchDataset, Some(1L)))) shouldBe true
    await(st.put(PutRequest(b(key), b("""{"type":"record","v":2}"""), Constants.LogStatsBatchDataset, Some(2L)))) shouldBe true
    st.getString(key, Constants.LogStatsBatchDataset, 10000).get shouldBe """{"type":"record","v":2}"""
    count(st, "SELECT ts_millis FROM chronon_test.metadata WHERE dataset = ? AND key_bytes = ?",
      Constants.LogStatsBatchDataset, ByteBuffer.wrap(b(key))) shouldBe 1
  }
}
