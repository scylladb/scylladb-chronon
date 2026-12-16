package com.scylladb.chronon

import ai.chronon.api.{Constants, PartitionSpec}
import ai.chronon.online.KVStore.GetRequest
import org.apache.spark.sql.SparkSession
import org.scalatest.BeforeAndAfterAll
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.nio.ByteBuffer
import java.nio.file.Files

/** Bulk upload with upload ids and the batch_registry switch. Spark runs in local[2]. */
class LoaderSpec extends AnyFlatSpec with Matchers with ScyllaDBSuite with BeforeAndAfterAll {

  private val spec = PartitionSpec("yyyy-MM-dd", DataModel.DayMillis)
  private val name = unique("team_gb_v1").toLowerCase
  private val table   = s"loader_test.${name}_upload"
  private val dataset = s"${name.toUpperCase}_BATCH"

  lazy val spark: SparkSession = SparkSession
    .builder()
    .master("local[2]")
    .appName("LoaderSpec")
    .config("spark.sql.warehouse.dir", Files.createTempDirectory("spark-warehouse").toString)
    .config("spark.ui.enabled", "false")
    .config("spark.sql.shuffle.partitions", "2")
    .getOrCreate()

  override def afterAll(): Unit = {
    spark.stop()
    super.afterAll()
  }

  /** Writes one partition of the upload table: rows plus the serving info row. */
  private def writePartition(ds: String, rows: Seq[(String, String)], servingInfo: String, partitions: Int = 2): Unit = {
    import spark.implicits._
    spark.sql("CREATE DATABASE IF NOT EXISTS loader_test")
    val data = (rows :+ (Constants.GroupByServingInfoKey -> servingInfo)).map { case (k, v) => (k, v, ds) }
    data
      .toDF("k", "v", "ds")
      .selectExpr("CAST(k AS BINARY) AS key_bytes", "CAST(v AS BINARY) AS value_bytes", "ds")
      .repartition(partitions)
      .write
      .mode("append")
      .partitionBy("ds")
      .saveAsTable(table)
  }

  private def read(st: ScyllaDBKVStore, key: String) =
    await(st.multiGet(Seq(GetRequest(b(key), dataset)))).head.values

  "bulk upload" should "fail reads before the first upload" in {
    read(store(), "user1").failed.get shouldBe a[NoSuchElementException]
  }

  it should "write rows under a new upload id and switch the registry last" in {
    val ds = "2026-12-14"
    writePartition(ds, (1 to 50).map(i => s"user$i" -> s"v1-$i"), "info-1")
    val summary = Spark2ScyllaDBLoader.upload(spark, table, None, Some(ds), baseConf)
    summary.dataset shouldBe dataset
    summary.rowsRead shouldBe 50
    summary.rowsWritten shouldBe 50
    summary.switched shouldBe true

    val st = store()
    st.currentUploadId(dataset) shouldBe summary.uploadId
    val v = read(st, "user1").get
    v.map(x => s(x.bytes) -> x.millis) shouldBe Seq("v1-1" -> (spec.epochMillis(ds) + DataModel.DayMillis))
    st.getString(Constants.GroupByServingInfoKey, dataset, 10000).get shouldBe "info-1"
  }

  it should "replace the upload: keys missing in the new upload are not visible" in {
    val ds = "2026-12-15"
    // user50 is not in the second upload.
    writePartition(ds, (1 to 49).map(i => s"user$i" -> s"v2-$i"), "info-2")
    val st     = store()
    val before = st.currentUploadId(dataset).get
    val summary = Spark2ScyllaDBLoader.upload(spark, table, None, Some(ds), baseConf + (ScyllaDBConfig.BulkMaxInFlightKey -> "4"))
    summary.uploadId.get should be > before
    st.currentUploadId(dataset) shouldBe summary.uploadId

    read(st, "user1").get.map(x => s(x.bytes) -> x.millis) shouldBe Seq("v2-1" -> (spec.epochMillis(ds) + DataModel.DayMillis))
    read(st, "user50").failed.get shouldBe a[NoSuchElementException]
    st.getString(Constants.GroupByServingInfoKey, dataset, 10000).get shouldBe "info-2"
    // The rows of the old upload stay until their TTL ends.
    count(st, "SELECT ts_millis FROM chronon_test.\"batch\" WHERE dataset = ? AND upload_id = ? AND key_bytes = ?",
      dataset, Long.box(before), ByteBuffer.wrap(b("user50"))) shouldBe 1
  }

  it should "keep the current upload when the upload fails before the switch" in {
    val st      = store()
    val current = st.currentUploadId(dataset).get
    // A view that fails in the middle of the write: Spark evaluates the UDF on executors.
    spark.udf.register("fail_on_user7", (k: Array[Byte], v: Array[Byte]) => {
      if (new String(k, "UTF-8") == "user7") throw new RuntimeException("injected failure")
      v
    })
    spark.sql(
      s"CREATE OR REPLACE TEMP VIEW failing_upload AS " +
        s"SELECT key_bytes, fail_on_user7(key_bytes, CAST(concat('v3-', CAST(key_bytes AS STRING)) AS BINARY)) AS value_bytes, ds " +
        s"FROM $table WHERE ds = '2026-12-15'")
    val e = intercept[Exception] {
      Spark2ScyllaDBLoader.upload(spark, "failing_upload", Some(dataset), Some("2026-12-15"), baseConf)
    }
    Iterator.iterate[Throwable](e)(_.getCause).takeWhile(_ != null).map(_.getMessage).mkString(" ") should include("injected failure")

    st.currentUploadId(dataset) shouldBe Some(current)
    read(st, "user1").get.map(x => s(x.bytes)) shouldBe Seq("v2-1")
    read(st, "user50").failed.get shouldBe a[NoSuchElementException]
  }

  it should "refuse an upload without a serving info row and keep the current upload" in {
    import spark.implicits._
    val st      = store()
    val current = st.currentUploadId(dataset)
    Seq(("user1", "x", "2026-12-16")).toDF("k", "v", "ds")
      .selectExpr("CAST(k AS BINARY) AS key_bytes", "CAST(v AS BINARY) AS value_bytes", "ds")
      .createOrReplaceTempView("no_serving_info")
    an[IllegalStateException] should be thrownBy
      Spark2ScyllaDBLoader.upload(spark, "no_serving_info", Some(dataset), Some("2026-12-16"), baseConf)
    st.currentUploadId(dataset) shouldBe current
  }

  "the registry cache" should "show a switch to another JVM only after the cache time" in {
    val cacheMs = 3000L
    // A store outside the JVM cache, with its own session, acts as another JVM.
    val otherConf = ScyllaDBConfig.fromUserConf(baseConf ++ Map(
      ScyllaDBConfig.ApplicationNameKey -> "other-jvm",
      ScyllaDBConfig.RegistryCacheKey   -> cacheMs.toString))
    val other = new ScyllaDBKVStore(otherConf, ScyllaDBSessionHolder.build(otherConf))
    read(other, "user1").get.map(x => s(x.bytes)) shouldBe Seq("v2-1") // caches the current upload id

    val ds = "2026-12-16"
    writePartition(ds, (1 to 49).map(i => s"user$i" -> s"v4-$i"), "info-4")
    val switchedAt = System.currentTimeMillis()
    store().bulkPut(table, dataset, ds) // KVStore.bulkPut uses the same loader
    read(store(), "user1").get.map(x => s(x.bytes)) shouldBe Seq("v4-1")

    if (System.currentTimeMillis() - switchedAt < cacheMs - 500)
      read(other, "user1").get.map(x => s(x.bytes)) shouldBe Seq("v2-1")
    Thread.sleep(cacheMs + 100)
    read(other, "user1").get.map(x => s(x.bytes)) shouldBe Seq("v4-1")
    other.session.close()
  }

  "Spark2ScyllaDBLoader.main" should "load a stats upload table through the CLI" in {
    import spark.implicits._
    val join = unique("team/join.v1")
    Seq((join, "stats-1", 1765843200000L, "2025-12-15"), (join, "stats-2", 1765929600000L, "2025-12-16"))
      .toDF("k", "v", "ts", "ds")
      .selectExpr("CAST(k AS BINARY) AS key_bytes", "CAST(v AS BINARY) AS value_bytes", "ts", "ds")
      .createOrReplaceTempView("team_join_daily_stats_upload")
    val args = Array("--table-name", "team_join_daily_stats_upload") ++
      baseConf.map { case (k, v) => s"-Z$k=$v" }
    Spark2ScyllaDBLoader.main(args)
    spark.sparkContext.isStopped shouldBe false
    val values = await(store().multiGet(Seq(GetRequest(b(join), Constants.StatsBatchDataset, None)))).head.values.get
    values.map(v => s(v.bytes)) shouldBe Seq("stats-1", "stats-2")
  }
}
