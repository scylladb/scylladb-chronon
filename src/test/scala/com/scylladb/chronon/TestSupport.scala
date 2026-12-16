package com.scylladb.chronon

import ai.chronon.api.{Builders, GroupByServingInfo, Operation, ThriftJsonCodec, TimeUnit, Window}
import com.datastax.oss.driver.api.core.cql.SimpleStatement
import org.scalatest.Suite
import org.testcontainers.containers.GenericContainer
import org.testcontainers.containers.wait.strategy.Wait
import org.testcontainers.utility.DockerImageName

import java.nio.charset.StandardCharsets.UTF_8
import java.time.Duration
import java.util.UUID
import scala.concurrent.duration._
import scala.concurrent.{Await, Future}

/** One ScyllaDB container for each test JVM. Testcontainers removes it when the JVM stops. */
object ScyllaDBTestNode {
  val Image: String = sys.env.getOrElse("SCYLLADB_IMAGE", "scylladb/scylla:2026.4.2")

  lazy val container: GenericContainer[_] = {
    val c = new GenericContainer(DockerImageName.parse(Image))
    c.withExposedPorts(9042)
    c.withCommand("--smp", "1", "--memory", "1G", "--overprovisioned", "1", "--developer-mode", "1")
    c.waitingFor(Wait.forLogMessage(".*initialization completed.*", 1).withStartupTimeout(Duration.ofMinutes(3)))
    c.start()
    c
  }

  def contactPoint: String = s"${container.getHost}:${container.getMappedPort(9042)}"
}

trait ScyllaDBSuite { this: Suite =>
  val timeout: FiniteDuration = 30.seconds

  def baseConf: Map[String, String] = Map(
    ScyllaDBConfig.ContactPointsKey -> ScyllaDBTestNode.contactPoint,
    ScyllaDBConfig.LocalDcKey       -> "datacenter1",
    ScyllaDBConfig.ReplicationKey   -> "datacenter1:1",
    ScyllaDBConfig.KeyspaceKey      -> "chronon_test"
  )

  def store(extra: (String, String)*): ScyllaDBKVStore = ScyllaDBKVStore(baseConf ++ extra)

  def await[T](f: Future[T]): T = Await.result(f, timeout)

  def unique(prefix: String): String = s"${prefix}_${UUID.randomUUID().toString.replace("-", "").take(10)}".toUpperCase

  def b(s: String): Array[Byte] = s.getBytes(UTF_8)
  def s(bytes: Array[Byte]): String = new String(bytes, UTF_8)

  /** Rows in one table that match a full partition key. */
  def count(st: ScyllaDBKVStore, cql: String, values: AnyRef*): Long =
    st.session.execute(SimpleStatement.newInstance(cql, values: _*)).all().size().toLong
}

object ServingInfos {

  /** A real GroupByServingInfo JSON. `tiling` sets `enable_tiling` in the custom JSON. */
  def json(name: String, tiling: Boolean, windows: Seq[Window] = Seq(new Window(1, TimeUnit.HOURS))): String = {
    val groupBy = Builders.GroupBy(
      metaData = Builders.MetaData(name = name, customJson = if (tiling) """{"enable_tiling": true}""" else null),
      keyColumns = Seq("user"),
      aggregations = Seq(Builders.Aggregation(Operation.COUNT, "value", windows = if (windows.isEmpty) null else windows))
    )
    val info = new GroupByServingInfo()
    info.setGroupBy(groupBy)
    info.setBatchEndDate("2026-12-15")
    ThriftJsonCodec.toJsonStr(info)
  }
}
