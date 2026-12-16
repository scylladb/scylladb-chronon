package com.scylladb.chronon

import ai.chronon.api.{Constants, TimeUnit, Window}
import ai.chronon.online.KVStore.{GetRequest, GetResponse, PutRequest}
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.nio.charset.StandardCharsets.UTF_8

/** Unit tests. No ScyllaDB needed. */
class DataModelSpec extends AnyFlatSpec with Matchers {
  import DataModel._

  private def k(s: String) = s.getBytes(UTF_8)

  "classify" should "apply the routing rules in order" in {
    classify(Constants.StatsBatchDataset, k("join/a__keySchema")) shouldBe MetadataKind
    classify(Constants.LogStatsBatchDataset, k("join/a__valueSchema")) shouldBe MetadataKind
    classify(Constants.StatsBatchDataset, k("join/a")) shouldBe StatsKind
    classify(Constants.ConsistencyMetricsDataset, k("join/a")) shouldBe StatsKind
    classify("TEAM_GB_STREAMING", k("x")) shouldBe StreamingKind
    classify("TEAM_GB_BATCH", k(Constants.GroupByServingInfoKey)) shouldBe BatchRegistryKind
    classify("TEAM_GB_BATCH", k("x")) shouldBe BatchKind
    classify(Constants.ChrononMetadataKey, k("joins/a")) shouldBe MetadataKind
    classify("CHRONON_ENTITY_BY_TEAM", k("joins/team")) shouldBe MetadataKind
  }

  "buckets" should "use UTC days and months" in {
    dayBucket(1765843200000L) shouldBe 20438 // 2025-12-16T00:00Z
    dayBucket(1765843199999L) shouldBe 20437
    dayBucket(-1L) shouldBe -1
    monthBucket(1765843200000L) shouldBe (2025 - 1970) * 12 + 11
    monthBucket(0L) shouldBe 0
    tileStart(1765843200000L + 7 * 60000 + 1, 300000L) shouldBe 1765843200000L + 5 * 60000
    batchDatasetFor("TEAM_GB_STREAMING") shouldBe "TEAM_GB_BATCH"
  }

  "valueDigest" should "be 16 bytes and differ for different values" in {
    valueDigest(k("a")) should have length 16
    valueDigest(k("a")).toSeq shouldBe valueDigest(k("a")).toSeq
    valueDigest(k("a")).toSeq should not be valueDigest(k("b")).toSeq
  }

  "tilingOf" should "read enable_tiling and the smallest window resolution" in {
    ScyllaDBKVStore.tilingOf(ServingInfos.json("t.gb", tiling = false), "T_GB_BATCH") shouldBe ScyllaDBKVStore.Untiled
    ScyllaDBKVStore.tilingOf(ServingInfos.json("t.gb", tiling = true), "T_GB_BATCH") shouldBe ScyllaDBKVStore.Tiled(300000L)
    ScyllaDBKVStore.tilingOf(
      ServingInfos.json("t.gb", tiling = true, windows = Seq(new Window(7, TimeUnit.DAYS))), "T_GB_BATCH") shouldBe
      ScyllaDBKVStore.Tiled(3600000L)
    ScyllaDBKVStore.tilingOf(ServingInfos.json("t.gb", tiling = true, windows = Nil), "T_GB_BATCH") shouldBe a[ScyllaDBKVStore.Unusable]
    ScyllaDBKVStore.tilingOf("not json", "T_GB_BATCH") shouldBe a[ScyllaDBKVStore.Unusable]
  }

  "ScyllaDBConfig" should "apply defaults and reject bad values" in {
    val c = ScyllaDBConfig.fromUserConf(Map(ScyllaDBConfig.ContactPointsKey -> "h1, h2:19042", ScyllaDBConfig.LocalDcKey -> "dc1"))
    c.contactPoints.map(a => a.getHostString -> a.getPort) shouldBe Seq("h1" -> 9042, "h2" -> 19042)
    c.keyspace shouldBe "chronon"
    c.replication shouldBe Seq("dc1" -> 3)
    c.readConsistency.name() shouldBe "LOCAL_QUORUM"
    c.writeConsistency.name() shouldBe "LOCAL_QUORUM"
    c.ttlBatchSeconds shouldBe 432000
    c.ttlStreamingSeconds shouldBe 432000
    c.streamingTtlDays shouldBe 5
    c.autoCreate shouldBe true

    val base = Map(ScyllaDBConfig.ContactPointsKey -> "h1", ScyllaDBConfig.LocalDcKey -> "dc1")
    an[IllegalArgumentException] should be thrownBy ScyllaDBConfig.fromUserConf(Map(ScyllaDBConfig.LocalDcKey -> "dc1"))
    an[IllegalArgumentException] should be thrownBy ScyllaDBConfig.fromUserConf(Map(ScyllaDBConfig.ContactPointsKey -> "h1"))
    an[IllegalArgumentException] should be thrownBy ScyllaDBConfig.fromUserConf(base + (ScyllaDBConfig.UsernameKey -> "u"))
    an[IllegalArgumentException] should be thrownBy ScyllaDBConfig.fromUserConf(base + (ScyllaDBConfig.ReplicationKey -> "dc1"))
    an[IllegalArgumentException] should be thrownBy ScyllaDBConfig.fromUserConf(base + (ScyllaDBConfig.ReadConsistencyKey -> "MOST"))
    an[IllegalArgumentException] should be thrownBy ScyllaDBConfig.fromUserConf(base + (ScyllaDBConfig.KeyspaceKey -> "bad-name"))
    ScyllaDBConfig.fromUserConf(base + (ScyllaDBConfig.ReplicationKey -> "dc1:3, dc2:2")).replication shouldBe Seq("dc1" -> 3, "dc2" -> 2)
  }

  it should "read a PEM trust store, as ScyllaDB Cloud gives it" in {
    val pem = new java.io.File(getClass.getResource("/test-ca.pem").toURI).getPath
    val c = ScyllaDBConfig.fromUserConf(Map(
      ScyllaDBConfig.ContactPointsKey  -> "h1",
      ScyllaDBConfig.LocalDcKey        -> "dc1",
      ScyllaDBConfig.TlsEnabledKey     -> "true",
      ScyllaDBConfig.TruststorePathKey -> pem
    ))
    ScyllaDBSessionHolder.sslContext(c).getProtocol shouldBe "TLS"
  }

  it should "use a 9000 ms request timeout by default" in {
    ScyllaDBConfig.fromUserConf(Map(ScyllaDBConfig.ContactPointsKey -> "h1", ScyllaDBConfig.LocalDcKey -> "dc1"))
      .requestTimeoutMillis shouldBe 9000L
  }

  it should "hide passwords in toString" in {
    val c = ScyllaDBConfig.fromUserConf(Map(
      ScyllaDBConfig.ContactPointsKey      -> "h1",
      ScyllaDBConfig.LocalDcKey            -> "dc1",
      ScyllaDBConfig.UsernameKey           -> "user1",
      ScyllaDBConfig.PasswordKey           -> "secret-pw",
      ScyllaDBConfig.TruststorePasswordKey -> "secret-ts",
      ScyllaDBConfig.KeystorePasswordKey   -> "secret-ks"
    ))
    val text = c.toString
    text should startWith("ScyllaDBConfig(")
    text should not include "secret"
    text should include("user1")
    text should include(s"${ScyllaDBConfig.PasswordKey} -> ${ScyllaDBConfig.Redacted}")
    c.password shouldBe Some("secret-pw")
    c shouldBe ScyllaDBConfig.fromUserConf(c.userConf)
  }

  "Spark2ScyllaDBLoader.datasetForTable" should "map upload tables to datasets" in {
    Spark2ScyllaDBLoader.datasetForTable("db.team_gb_v1_upload") shouldBe "TEAM_GB_V1_BATCH"
    Spark2ScyllaDBLoader.datasetForTable("db.team_join_daily_stats_upload") shouldBe Constants.StatsBatchDataset
    Spark2ScyllaDBLoader.datasetForTable("db.team_join_logged_daily_stats_upload") shouldBe Constants.LogStatsBatchDataset
    Spark2ScyllaDBLoader.datasetForTable("db.team_join_consistency_upload") shouldBe Constants.ConsistencyMetricsDataset
  }

  "Schema" should "quote the batch table in DDL" in {
    val c = ScyllaDBConfig.fromUserConf(Map(ScyllaDBConfig.ContactPointsKey -> "h1", ScyllaDBConfig.LocalDcKey -> "dc1"))
    Schema.createTables(c).count(_.contains("chronon.\"batch\" (")) shouldBe 1
    Schema.createKeyspace(c) should include("'dc1': 3")
  }

  "GetResponse.latest" should "pick the newest version" in {
    val r = GetRequest(k("a"), "X")
    GetResponse(r, scala.util.Success(Seq(KVTestValues.tv("a", 1), KVTestValues.tv("b", 2)))).latest.get.millis shouldBe 2
    PutRequest(k("a"), k("b"), "X").tsMillis shouldBe None
  }
}

object KVTestValues {
  def tv(v: String, ts: Long) = ai.chronon.online.KVStore.TimedValue(v.getBytes(UTF_8), ts)
}
