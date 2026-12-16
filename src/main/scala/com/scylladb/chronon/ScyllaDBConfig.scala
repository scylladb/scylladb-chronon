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

import com.datastax.oss.driver.api.core.ConsistencyLevel
import com.datastax.oss.driver.api.core.DefaultConsistencyLevel

import java.net.InetSocketAddress

/** Settings of the store. Chronon passes them as `userConf` (`-Zkey=value`).
  * See docs/data-model.md, section "Configuration through userConf". */
final case class ScyllaDBConfig(
    contactPoints: Seq[InetSocketAddress],
    localDc: String,
    keyspace: String,
    username: Option[String],
    password: Option[String],
    tlsEnabled: Boolean,
    truststorePath: Option[String],
    truststorePassword: Option[String],
    keystorePath: Option[String],
    keystorePassword: Option[String],
    hostnameValidation: Boolean,
    readConsistency: ConsistencyLevel,
    writeConsistency: ConsistencyLevel,
    replication: Seq[(String, Int)],
    autoCreate: Boolean,
    ttlBatchSeconds: Int,
    ttlStreamingSeconds: Int,
    registryCacheMillis: Long,
    requestTimeoutMillis: Long,
    bulkMaxInFlight: Int,
    applicationName: String,
    driverConfigFile: Option[String],
    userConf: Map[String, String]
) {

  /** Number of days that the streaming TTL covers, rounded up. */
  def streamingTtlDays: Int = math.ceil(ttlStreamingSeconds / 86400.0).toInt

  /** Hides the passwords, also in `userConf`. */
  override def toString: String = {
    val hidden = Some(ScyllaDBConfig.Redacted)
    scala.runtime.ScalaRunTime._toString(copy(
      password = password.flatMap(_ => hidden),
      truststorePassword = truststorePassword.flatMap(_ => hidden),
      keystorePassword = keystorePassword.flatMap(_ => hidden),
      userConf = userConf.map {
        case (k, _) if k.toLowerCase.contains("password") => k -> ScyllaDBConfig.Redacted
        case kv                                           => kv
      }
    ))
  }
}

object ScyllaDBConfig {
  val ContactPointsKey      = "scylladb.contact-points"
  val LocalDcKey            = "scylladb.local-dc"
  val KeyspaceKey           = "scylladb.keyspace"
  val UsernameKey           = "scylladb.username"
  val PasswordKey           = "scylladb.password"
  val TlsEnabledKey         = "scylladb.tls.enabled"
  val TruststorePathKey     = "scylladb.tls.truststore.path"
  val TruststorePasswordKey = "scylladb.tls.truststore.password"
  val KeystorePathKey       = "scylladb.tls.keystore.path"
  val KeystorePasswordKey   = "scylladb.tls.keystore.password"
  val HostnameValidationKey = "scylladb.tls.hostname-validation"
  val ReadConsistencyKey    = "scylladb.consistency.read"
  val WriteConsistencyKey   = "scylladb.consistency.write"
  val ReplicationKey        = "scylladb.replication"
  val AutoCreateKey         = "scylladb.schema.auto-create"
  val TtlBatchKey           = "scylladb.ttl.batch.seconds"
  val RegistryCacheKey      = "scylladb.batch.registry-cache-ms"
  val TtlStreamingKey       = "scylladb.ttl.streaming.seconds"
  val RequestTimeoutKey     = "scylladb.request.timeout.millis"
  val BulkMaxInFlightKey    = "scylladb.bulk.max-in-flight"
  val ApplicationNameKey    = "scylladb.application.name"
  val DriverConfigFileKey   = "scylladb.driver.config-file"

  val DefaultKeyspace          = "chronon"
  val DefaultPort              = 9042
  val DefaultReplicationFactor = 3
  val DefaultTtlSeconds        = 432000
  val DefaultRegistryCacheMs   = 30000L
  val DefaultBulkMaxInFlight   = 256
  /** Lower than the Chronon fetcher timeout (10000 ms), so the store reports the error. */
  val DefaultRequestTimeoutMs  = 9000L
  val DefaultApplicationName   = "scylladb-chronon"

  /** Replaces passwords in [[ScyllaDBConfig.toString]]. */
  val Redacted = "***"

  private val Identifier = "[a-zA-Z][a-zA-Z0-9_]{0,47}".r

  def fromUserConf(conf: Map[String, String]): ScyllaDBConfig = {
    def opt(key: String): Option[String] = conf.get(key).map(_.trim).filter(_.nonEmpty)
    def req(key: String): String =
      opt(key).getOrElse(throw new IllegalArgumentException(s"Missing required config key: $key"))
    def bool(key: String, default: Boolean): Boolean = opt(key) match {
      case None                                   => default
      case Some(v) if v.equalsIgnoreCase("true")  => true
      case Some(v) if v.equalsIgnoreCase("false") => false
      case Some(v)                                => throw new IllegalArgumentException(s"Config key $key: '$v' is not true or false")
    }
    def long(key: String, default: Long, min: Long): Long = opt(key) match {
      case None => default
      case Some(v) =>
        val n = try v.toLong
        catch { case _: NumberFormatException => throw new IllegalArgumentException(s"Config key $key: '$v' is not a number") }
        if (n < min) throw new IllegalArgumentException(s"Config key $key: $n is less than $min")
        n
    }
    def cl(key: String): ConsistencyLevel = opt(key) match {
      case None => DefaultConsistencyLevel.LOCAL_QUORUM
      case Some(v) =>
        try DefaultConsistencyLevel.valueOf(v.toUpperCase)
        catch { case _: IllegalArgumentException => throw new IllegalArgumentException(s"Config key $key: '$v' is not a consistency level") }
    }

    val contactPoints = parseContactPoints(req(ContactPointsKey))
    val localDc       = req(LocalDcKey)
    val keyspace      = opt(KeyspaceKey).getOrElse(DefaultKeyspace)
    if (!Identifier.pattern.matcher(keyspace).matches())
      throw new IllegalArgumentException(s"Config key $KeyspaceKey: '$keyspace' is not a valid keyspace name")

    val username = opt(UsernameKey)
    val password = opt(PasswordKey)
    if (username.isDefined != password.isDefined)
      throw new IllegalArgumentException(s"Set both $UsernameKey and $PasswordKey, or neither")

    val replication = opt(ReplicationKey) match {
      case None    => Seq(localDc -> DefaultReplicationFactor)
      case Some(v) => parseReplication(v)
    }

    ScyllaDBConfig(
      contactPoints = contactPoints,
      localDc = localDc,
      keyspace = keyspace.toLowerCase,
      username = username,
      password = password,
      tlsEnabled = bool(TlsEnabledKey, default = false),
      truststorePath = opt(TruststorePathKey),
      truststorePassword = opt(TruststorePasswordKey),
      keystorePath = opt(KeystorePathKey),
      keystorePassword = opt(KeystorePasswordKey),
      hostnameValidation = bool(HostnameValidationKey, default = true),
      readConsistency = cl(ReadConsistencyKey),
      writeConsistency = cl(WriteConsistencyKey),
      replication = replication,
      autoCreate = bool(AutoCreateKey, default = true),
      ttlBatchSeconds = long(TtlBatchKey, DefaultTtlSeconds, 1).toInt,
      ttlStreamingSeconds = long(TtlStreamingKey, DefaultTtlSeconds, 1).toInt,
      registryCacheMillis = long(RegistryCacheKey, DefaultRegistryCacheMs, 0),
      requestTimeoutMillis = long(RequestTimeoutKey, DefaultRequestTimeoutMs, 1),
      bulkMaxInFlight = long(BulkMaxInFlightKey, DefaultBulkMaxInFlight, 1).toInt,
      applicationName = opt(ApplicationNameKey).getOrElse(DefaultApplicationName),
      driverConfigFile = opt(DriverConfigFileKey),
      userConf = conf
    )
  }

  def parseContactPoints(value: String): Seq[InetSocketAddress] = {
    val points = value.split(",").map(_.trim).filter(_.nonEmpty).toSeq
    if (points.isEmpty) throw new IllegalArgumentException(s"Config key $ContactPointsKey is empty")
    points.map { p =>
      val idx = p.lastIndexOf(':')
      if (idx > 0 && !p.substring(0, idx).contains(":")) {
        val port = try p.substring(idx + 1).toInt
        catch { case _: NumberFormatException => throw new IllegalArgumentException(s"Config key $ContactPointsKey: bad port in '$p'") }
        InetSocketAddress.createUnresolved(p.substring(0, idx), port)
      } else {
        InetSocketAddress.createUnresolved(p, DefaultPort)
      }
    }
  }

  def parseReplication(value: String): Seq[(String, Int)] = {
    val pairs = value.split(",").map(_.trim).filter(_.nonEmpty).toSeq.map { pair =>
      pair.split(":") match {
        case Array(dc, rf) if dc.trim.nonEmpty && rf.trim.forall(_.isDigit) && rf.trim.nonEmpty && rf.trim.toInt > 0 =>
          dc.trim -> rf.trim.toInt
        case _ => throw new IllegalArgumentException(s"Config key $ReplicationKey: '$pair' is not DC:RF")
      }
    }
    if (pairs.isEmpty) throw new IllegalArgumentException(s"Config key $ReplicationKey is empty")
    pairs
  }
}
