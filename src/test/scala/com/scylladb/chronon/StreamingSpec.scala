package com.scylladb.chronon

import ai.chronon.api.Constants
import ai.chronon.online.KVStore.{GetRequest, PutRequest}
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.nio.ByteBuffer

/** Untiled streaming datasets: day buckets, order, mutations and retries. */
class StreamingSpec extends AnyFlatSpec with Matchers with ScyllaDBSuite {
  import DataModel._

  private def setup(): (ScyllaDBKVStore, String) = {
    val st   = store()
    val name = unique("EVT")
    await(st.put(PutRequest(b(Constants.GroupByServingInfoKey), b(ServingInfos.json(name, tiling = false)), s"${name}_BATCH", Some(1L)))) shouldBe true
    (st, s"${name}_STREAMING")
  }

  "streaming" should "read an afterTsMillis range across two day buckets in ascending order" in {
    val (st, dataset) = setup()
    val today     = dayBucket(System.currentTimeMillis())
    val yesterday = (today - 1).toLong * DayMillis
    val todayMs   = today.toLong * DayMillis
    val after     = yesterday + 30 * 60000

    val rows = Seq(
      "y-before" -> (yesterday + 1000),       // before afterTsMillis: not returned
      "y-after"  -> (yesterday + 3600000),
      "y-late"   -> (yesterday + DayMillis - 1),
      "t-1"      -> (todayMs + 1000),
      "t-0"      -> (todayMs + 10)
    )
    // Write in random order.
    await(st.multiPut(scala.util.Random.shuffle(rows).map { case (v, ts) => PutRequest(b("user1"), b(v), dataset, Some(ts)) })) should
      contain only true

    val resp = await(st.multiGet(Seq(GetRequest(b("user1"), dataset, Some(after))))).head
    resp.values.get.map(v => s(v.bytes)) shouldBe Seq("y-after", "y-late", "t-0", "t-1")
    val millis = resp.values.get.map(_.millis)
    millis shouldBe millis.sorted

    // The rows are in two partitions.
    val key = ByteBuffer.wrap(b("user1"))
    val sel = "SELECT ts_millis FROM chronon_test.streaming WHERE dataset = ? AND key_bytes = ? AND day_bucket = ?"
    count(st, sel, dataset, key, Int.box(today - 1)) shouldBe 3
    count(st, sel, dataset, key, Int.box(today)) shouldBe 2

    // afterTsMillis None reads all days that the TTL covers.
    await(st.multiGet(Seq(GetRequest(b("user1"), dataset)))).head.values.get should have size 5
    // No rows gives Success(empty).
    await(st.multiGet(Seq(GetRequest(b("nobody"), dataset, Some(after))))).head.values.get shouldBe empty
  }

  it should "keep both rows of a mutation with the same ts and not duplicate a retry" in {
    val (st, dataset) = setup()
    val ts     = System.currentTimeMillis() - 1000
    val before = PutRequest(b("user2"), b("before:amount=10"), dataset, Some(ts))
    val after  = PutRequest(b("user2"), b("after:amount=12"), dataset, Some(ts))
    await(st.multiPut(Seq(before, after))) shouldBe Seq(true, true)
    // Idempotent retries: same key, ts and value.
    await(st.multiPut(Seq(before, after, before))) shouldBe Seq(true, true, true)

    val values = await(st.multiGet(Seq(GetRequest(b("user2"), dataset, Some(ts - 1))))).head.values.get
    values.map(v => s(v.bytes)).toSet shouldBe Set("before:amount=10", "after:amount=12")
    values should have size 2
    values.map(_.millis).distinct shouldBe Seq(ts)
  }

  it should "read all pages of a large partition" in {
    val (st, dataset) = setup()
    val base = dayBucket(System.currentTimeMillis()).toLong * DayMillis
    val n    = 12000 // more than two driver pages of 5000 rows
    (1 to n).grouped(1000).foreach { g =>
      await(st.multiPut(g.map(i => PutRequest(b("hot"), b(s"v$i"), dataset, Some(base + i))))) should contain only true
    }
    val values = await(st.multiGet(Seq(GetRequest(b("hot"), dataset, Some(base))))).head.values.get
    values should have size n
    values.map(_.millis) shouldBe (1 to n).map(base + _)
  }
}
