package com.scylladb.chronon

import ai.chronon.api
import ai.chronon.api.Extensions.{GroupByOps, MetadataOps}
import ai.chronon.api.{Accuracy, Builders, Constants, Operation, TimeUnit, Window}
import ai.chronon.online.Fetcher.{Request, Response}
import ai.chronon.online.MetadataStore
import ai.chronon.online.serde.SparkConversions
import ai.chronon.spark.Extensions._
import ai.chronon.spark.catalog.TableUtils
import ai.chronon.spark.{Comparison, GroupByUpload, Join, SparkSessionBuilder}
import com.datastax.oss.driver.api.core.cql.SimpleStatement
import org.apache.spark.sql.{DataFrame, Row, SparkSession}
import org.scalatest.BeforeAndAfterAll
import org.scalatest.concurrent.Eventually
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.nio.file.Files
import java.util.TimeZone
import scala.concurrent.duration._

/** Chronon end to end on ScyllaDB, modeled on Chronon's FetcherTest.compareTemporalFetch (v0.0.115).
  *
  * Offline: Chronon computes a Join and the GroupBy uploads in a local SparkSession.
  * Online: `KVStore.bulkPut` loads the uploads, Chronon's Spark streaming job writes the untiled
  * GroupBy, tile IRs are written for the tiled GroupBy, and `MetadataStore` writes the Join conf.
  * The Fetcher of [[ScyllaDBApi]] must return the offline values. */
class FetcherE2ESpec extends AnyFlatSpec with Matchers with ScyllaDBSuite with BeforeAndAfterAll with Eventually {
  TimeZone.setDefault(TimeZone.getTimeZone("UTC"))

  private val namespace = "fetcher_e2e"
  private val ratings   = s"$namespace.listing_ratings"
  private val queries   = s"$namespace.listing_queries"

  lazy val spark: SparkSession = SparkSessionBuilder.build(
    "FetcherE2ESpec", local = true, localWarehouseLocation = Some(Files.createTempDirectory("chronon-e2e").toString))
  lazy val tableUtils: TableUtils = TableUtils(spark)

  private lazy val conf      = baseConf + (ScyllaDBApi.StreamDecoderClassKey -> classOf[AvroStreamDecoder].getName)
  private lazy val onlineApi = new ScyllaDBApi(conf)
  private lazy val kvStore   = onlineApi.genKvStore.asInstanceOf[ScyllaDBKVStore]
  private lazy val fetcher   = onlineApi.buildFetcher()

  private lazy val spec  = tableUtils.partitionSpec
  private lazy val today = spec.at(System.currentTimeMillis())
  private def day(offset: Int): String = spec.at(spec.epochMillis(today) - offset * DataModel.DayMillis)
  private def at(ds: String, hour: Int, minute: Int): Long = spec.epochMillis(ds) + hour * 3600000L + minute * 60000L

  private def groupBy(name: String, tiled: Boolean): api.GroupBy = Builders.GroupBy(
    sources = Seq(Builders.Source.events(
      query = Builders.Query(selects = Builders.Selects("listing_id", "ts", "rating"), startPartition = day(3)),
      table = ratings,
      topic = "listing_ratings_topic")),
    keyColumns = Seq("listing_id"),
    aggregations = Seq(
      Builders.Aggregation(Operation.SUM, "rating"),
      Builders.Aggregation(Operation.AVERAGE, "rating", Seq(new Window(2, TimeUnit.DAYS))),
      Builders.Aggregation(Operation.COUNT, "rating", Seq(new Window(1, TimeUnit.DAYS)))
    ),
    accuracy = Accuracy.TEMPORAL,
    metaData = Builders.MetaData(name = s"scylladb_e2e.$name", namespace = namespace, team = "scylladb",
      customJson = if (tiled) """{"enable_tiling": true}""" else null)
  )

  private lazy val untiled = groupBy("listing_ratings_untiled", tiled = false)
  private lazy val tiled   = groupBy("listing_ratings_tiled", tiled = true)

  private def join(version: String): api.Join = Builders.Join(
    left = Builders.Source.events(
      query = Builders.Query(selects = Builders.Selects("listing_id", "ts"), startPartition = today),
      table = queries),
    joinParts = Seq(Builders.JoinPart(groupBy = untiled), Builders.JoinPart(groupBy = tiled)),
    metaData = Builders.MetaData(name = s"scylladb_e2e.listing_join_$version", namespace = namespace, team = "scylladb")
  )

  /** Today's events come after the batch end and go through the streaming path. */
  private lazy val todayEvents = Seq(
    (1L, at(today, 1, 10), 6), (1L, at(today, 1, 40), 1), (2L, at(today, 2, 15), 9),
    (1L, at(today, 3, 5), 8), (2L, at(today, 3, 20), 4))

  private def writeRatings(rows: Seq[(Long, Long, Int)]): Unit = {
    import spark.implicits._
    rows.map { case (id, ts, rating) => (id, ts, rating, spec.at(ts)) }
      .toDF("listing_id", "ts", "rating", "ds")
      .save(ratings)
  }

  override def beforeAll(): Unit = {
    super.beforeAll()
    import spark.implicits._
    tableUtils.createDatabase(namespace)
    writeRatings(Seq(
      (1L, at(day(3), 12, 0), 3), (2L, at(day(3), 12, 0), 7),
      (1L, at(day(2), 5, 0), 4), (2L, at(day(2), 23, 0), 1),
      (1L, at(day(1), 1, 0), 5), (2L, at(day(1), 1, 0), 2), (1L, at(day(1), 18, 30), 2)
    ) ++ todayEvents)
    // Query times are on tile boundaries or after all events of a tile: a stored tile is complete.
    Seq((1L, at(today, 2, 0)), (2L, at(today, 2, 0)), (1L, at(today, 4, 0)), (2L, at(today, 4, 0)),
        (3L, at(today, 4, 0)), (1L, at(today, 6, 0)), (2L, at(today, 23, 0)))
      .map { case (id, ts) => (id, ts, today) }
      .toDF("listing_id", "ts", "ds")
      .save(queries)
  }

  override def afterAll(): Unit = {
    spark.stop()
    super.afterAll()
  }

  /** Chronon's OnlineUtils.serve: upload until yesterday, bulkPut. */
  private def upload(gb: api.GroupBy): Unit = {
    GroupByUpload.run(gb, spec.before(today), Some(tableUtils))
    kvStore.bulkPut(gb.metaData.uploadTable, gb.batchDataset, null)
  }

  /** Offline join values of today. */
  private def offline(joinConf: api.Join): DataFrame = {
    val table = s"$namespace.expected_${joinConf.metaData.cleanName}"
    new Join(joinConf, today, tableUtils).computeJoin().save(table)
    tableUtils.sql(s"SELECT * FROM $table WHERE ds = '$today'")
  }

  private def requests(joinConf: api.Join, expected: DataFrame): Seq[Request] =
    expected.select("listing_id", "ts").collect().toSeq.map { r =>
      Request(joinConf.metaData.nameToFilePath, Map("listing_id" -> Long.box(r.getLong(0))), Some(r.getLong(1)))
    }

  /** Fetches the join and compares it with Chronon's Comparison.sideBySide, as FetcherTest does. */
  private def fetchAndCompare(joinConf: api.Join, expected: DataFrame): Seq[Response] = {
    val reqs      = requests(joinConf, expected)
    val responses = await(fetcher.fetchJoin(reqs))
    responses.foreach { r =>
      withClue(s"${r.request}: ") {
        r.values.isSuccess shouldBe true
        r.values.get.keys.filter(_.endsWith("_exception")) shouldBe empty
      }
    }
    val columns    = expected.schema.fieldNames
    val rowSchema  = api.StructType.from("record", SparkConversions.toChrononSchema(expected.schema))
    val onlineRows = responses.map { r =>
      val all = r.request.keys ++ r.values.get ++ Map("ds" -> today, "ts" -> Long.box(r.request.atMillis.get))
      SparkConversions.toSparkRow(columns.map(all.get(_).orNull), rowSchema).asInstanceOf[Row]
    }
    val online = spark.createDataFrame(spark.sparkContext.parallelize(onlineRows.toList), expected.schema)
    val diff   = Comparison.sideBySide(online, expected, List("listing_id", "ds", "ts"), aName = "online", bName = "offline")
    if (diff.count() > 0) diff.show(truncate = false)
    online.count() shouldBe expected.count()
    diff.count() shouldBe 0
    responses.toSeq
  }

  /** MetadataStore.putJoinConf does not wait for its write. */
  private def putJoinConf(joinConf: api.Join): Unit = {
    new MetadataStore(kvStore, timeoutMillis = 10000).putJoinConf(joinConf)
    eventually(timeout(10.seconds), interval(100.millis)) {
      kvStore.getString(s"joins/${joinConf.metaData.nameToFilePath}", Constants.ChrononMetadataKey, 10000).isSuccess shouldBe true
    }
  }

  private def streamingRows(dataset: String, table: String): Long =
    kvStore.session.execute(SimpleStatement.newInstance(
      s"SELECT COUNT(*) FROM chronon_test.$table WHERE dataset = ? ALLOW FILTERING", dataset)).one().getLong(0)

  private var firstJoin: Seq[Response] = Seq.empty

  "the Chronon Fetcher" should "serve a Join with batch uploads, streaming events and tiles that match the offline Join" in {
    val joinConf = join("v1")
    val expected = offline(joinConf)
    // Sanity: the offline result has batch and streaming values.
    expected.filter("scylladb_e2e_listing_ratings_untiled_rating_sum IS NOT NULL").count() should be > 0L

    upload(untiled)
    upload(tiled)
    ChrononOnlineUtils.putStreaming(spark, untiled, onlineApi, today)
    // The Spark streaming writer does not wait for its writes.
    eventually(timeout(30.seconds), interval(200.millis)) {
      streamingRows(untiled.streamingDataset, "streaming") shouldBe todayEvents.size
    }
    val tiles = ChrononOnlineUtils.putTiles(spark, tiled, fetcher.getGroupByServingInfo(tiled.metaData.name).get, kvStore, today)
    streamingRows(tiled.streamingDataset, "tiles") shouldBe tiles
    streamingRows(tiled.streamingDataset, "streaming") shouldBe 0

    putJoinConf(joinConf)
    firstJoin = fetchAndCompare(joinConf, expected)
  }

  it should "return the same values from fetchGroupBys as from fetchJoin" in {
    firstJoin should not be empty
    Seq(untiled, tiled).foreach { gb =>
      val prefix = gb.metaData.cleanName + "_"
      val gbResponses = await(fetcher.fetchGroupBys(firstJoin.map(r => Request(gb.metaData.name, r.request.keys, r.request.atMillis))))
      gbResponses.zip(firstJoin).foreach { case (g, j) =>
        val fromGroupBy = Option(g.values.get).getOrElse(Map.empty[String, AnyRef]).filter(_._2 != null)
        val fromJoin = j.values.get.collect { case (k, v) if k.startsWith(prefix) && v != null => k.stripPrefix(prefix) -> v }
        withClue(s"${g.request}: ") { fromGroupBy shouldBe fromJoin }
      }
    }
  }

  it should "serve the new upload after a second bulk upload" in {
    val before = Seq(untiled, tiled).map(gb => kvStore.currentUploadId(gb.batchDataset).get)
    // Late events for yesterday. Listing 3 had no data before.
    writeRatings(Seq((1L, at(day(1), 1, 0), 5), (2L, at(day(1), 1, 0), 2), (1L, at(day(1), 18, 30), 2),
                     (1L, at(day(1), 20, 0), 10), (3L, at(day(1), 22, 0), 5)))
    upload(untiled)
    upload(tiled)
    Seq(untiled, tiled).map(gb => kvStore.currentUploadId(gb.batchDataset).get).zip(before).foreach {
      case (after, old) => after should be > old
    }

    // A new Join name makes Chronon compute the offline Join again. The Fetcher is the same instance.
    val joinConf = join("v2")
    val expected = offline(joinConf)
    putJoinConf(joinConf)
    val second = fetchAndCompare(joinConf, expected)

    def sumOf(rs: Seq[Response], id: Long): Option[AnyRef] =
      rs.find(r => r.request.keys("listing_id") == Long.box(id) && r.request.atMillis.contains(at(today, 4, 0)))
        .flatMap(r => Option(r.values.get.getOrElse("scylladb_e2e_listing_ratings_untiled_rating_sum", null)))
    sumOf(firstJoin, 3L) shouldBe None
    sumOf(second, 3L) shouldBe Some(Long.box(5L))
    sumOf(second, 1L) should not be sumOf(firstJoin, 1L)
  }
}
