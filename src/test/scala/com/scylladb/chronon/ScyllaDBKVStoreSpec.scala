package com.scylladb.chronon

import ai.chronon.api.Constants
import ai.chronon.online.KVStore.{GetRequest, PutRequest}
import ai.chronon.online.StringArrayConverter
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import scala.util.{Failure, Success}

/** Metadata, batch point reads, response order and write failures. */
class ScyllaDBKVStoreSpec extends AnyFlatSpec with Matchers with ScyllaDBSuite {

  "The store" should "create the keyspace and the seven tables at start" in {
    val st = store()
    val tables = count(st, "SELECT table_name FROM system_schema.tables WHERE keyspace_name = ?", "chronon_test")
    tables shouldBe 7
    // Same userConf gives the same store and the same session.
    store() should be theSameInstanceAs st
    st.create("ANY_DATASET") // no work, no exception
  }

  "metadata" should "support put, getString and getStringArray" in {
    val st      = store()
    val key     = s"joins/${unique("team")}.join.v1"
    val dataset = Constants.ChrononMetadataKey
    await(st.multiPut(Seq(PutRequest(b(key), b("""{"v":1}"""), dataset, Some(1000L))))) shouldBe Seq(true)
    st.getString(key, dataset, 10000).get shouldBe """{"v":1}"""

    // A second put replaces the value: one row for each key.
    await(st.put(PutRequest(b(key), b("""{"v":2}"""), dataset)))
    st.getString(key, dataset, 10000).get shouldBe """{"v":2}"""
    count(st, "SELECT ts_millis FROM chronon_test.metadata WHERE dataset = ? AND key_bytes = ?", dataset, java.nio.ByteBuffer.wrap(b(key))) shouldBe 1

    val teamKey = s"joins/${unique("team")}"
    val names   = Seq("joins/team/a.v1", "joins/team/b.v1")
    await(st.put(PutRequest(b(teamKey), StringArrayConverter.stringsToBytes(names), "CHRONON_ENTITY_BY_TEAM")))
    st.getStringArray(teamKey, "CHRONON_ENTITY_BY_TEAM", 10000).get shouldBe names
  }

  it should "return Failure(NoSuchElementException) for a missing key" in {
    val resp = await(store().multiGet(Seq(GetRequest(b(unique("missing")), Constants.ChrononMetadataKey)))).head
    resp.values shouldBe a[Failure[_]]
    resp.values.failed.get shouldBe a[NoSuchElementException]
    store().getString(unique("missing"), Constants.ChrononMetadataKey, 10000) shouldBe a[Failure[_]]
  }

  "batch" should "return Failure(NoSuchElementException) when the dataset has no registry row" in {
    val dataset = unique("NOREG") + "_BATCH"
    val resp    = await(store().multiGet(Seq(GetRequest(b("user1"), dataset)))).head
    resp.values.failed.get shouldBe a[NoSuchElementException]
    store().getString(Constants.GroupByServingInfoKey, dataset, 10000) shouldBe a[Failure[_]]
  }

  it should "serve rows written by multiPut with serving info and upload id 0" in {
    val st      = store()
    val dataset = unique("MP") + "_BATCH"
    val ts      = 1765929600000L
    await(st.multiPut(Seq(
      PutRequest(b(Constants.GroupByServingInfoKey), b("info-1"), dataset, Some(ts)),
      PutRequest(b("user1"), b("v1"), dataset, Some(ts))
    ))) shouldBe Seq(true, true)
    st.currentUploadId(dataset) shouldBe Some(0L)
    val resp = await(st.multiGet(Seq(GetRequest(b("user1"), dataset)))).head
    resp.values.get.map(v => s(v.bytes) -> v.millis) shouldBe Seq("v1" -> ts)
    st.getString(Constants.GroupByServingInfoKey, dataset, 10000).get shouldBe "info-1"
    // afterTsMillis filters in the client.
    await(st.multiGet(Seq(GetRequest(b("user1"), dataset, Some(ts + 1))))).head.values shouldBe Success(Seq.empty)
  }

  "multiGet" should "return responses in request order with the same GetRequest instances" in {
    val st      = store()
    val dataset = unique("ORDER") + "_BATCH"
    await(st.multiPut(Seq(PutRequest(b(Constants.GroupByServingInfoKey), b("info"), dataset, Some(1L)))))
    await(st.multiPut((1 to 20).map(i => PutRequest(b(s"k$i"), b(s"v$i"), dataset, Some(i.toLong)))))
    val requests: Seq[GetRequest] =
      (20 to 1 by -1).map(i => GetRequest(b(s"k$i"), dataset)) ++
        Seq(GetRequest(b("absent"), dataset), GetRequest(b("absent"), Constants.ChrononMetadataKey))
    val responses = await(st.multiGet(requests))
    responses should have size requests.size
    responses.zip(requests).foreach { case (resp, req) => resp.request should be theSameInstanceAs req }
    responses.take(20).map(r => s(r.values.get.head.bytes)) shouldBe (20 to 1 by -1).map(i => s"v$i")
    responses.drop(20).foreach(_.values.failed.get shouldBe a[NoSuchElementException])
  }

  "multiPut" should "return false without failing the Future when the session is closed" in {
    val conf = baseConf + (ScyllaDBConfig.ApplicationNameKey -> "closed-store-test")
    val st   = ScyllaDBKVStore(conf)
    val key  = unique("k")
    await(st.multiPut(Seq(PutRequest(b(key), b("v"), Constants.ChrononMetadataKey)))) shouldBe Seq(true)
    st.close()
    val result = await(st.multiPut(Seq(
      PutRequest(b(key), b("v2"), Constants.ChrononMetadataKey),
      PutRequest(b(key), b("v3"), unique("X") + "_BATCH")
    )))
    result shouldBe Seq(false, false)
    // multiGet reports the failure for each request, not as a failed Future.
    val reads = await(st.multiGet(Seq(GetRequest(b(key), Constants.ChrononMetadataKey))))
    reads.head.values shouldBe a[Failure[_]]
    // The JVM cache opens a new store for the same config.
    val reopened = ScyllaDBKVStore(conf)
    reopened should not be theSameInstanceAs(st)
    reopened.getString(key, Constants.ChrononMetadataKey, 10000).get shouldBe "v"
    reopened.close()
  }

  it should "return false for a streaming write when the GroupBy has no serving info" in {
    val dataset = unique("NOINFO") + "_STREAMING"
    await(store().multiPut(Seq(PutRequest(b("user1"), b("v"), dataset, Some(1L))))) shouldBe Seq(false)
  }

  "The store" should "fail at start when auto-create is off and the keyspace has no tables" in {
    val e = the[IllegalStateException] thrownBy ScyllaDBKVStore(
      baseConf ++ Map(ScyllaDBConfig.KeyspaceKey -> "no_such_keyspace", ScyllaDBConfig.AutoCreateKey -> "false"))
    e.getMessage should include("metadata")
  }
}
