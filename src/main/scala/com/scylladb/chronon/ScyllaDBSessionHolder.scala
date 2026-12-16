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

import com.datastax.oss.driver.api.core.CqlSession
import com.datastax.oss.driver.api.core.config.{DefaultDriverOption, DriverConfigLoader}
import com.datastax.oss.driver.api.core.ssl.ProgrammaticSslEngineFactory

import java.io.{File, FileInputStream}
import java.security.KeyStore
import java.time.Duration
import java.util.concurrent.ConcurrentHashMap
import javax.net.ssl.{KeyManagerFactory, SSLContext, TrustManagerFactory}

/** One `CqlSession` for each JVM and config. Spark streaming calls
  * `genKvStore` in each `ForeachWriter.open`, so the session must be shared. */
object ScyllaDBSessionHolder {
  private val sessions = new ConcurrentHashMap[ScyllaDBConfig, CqlSession]()

  def get(config: ScyllaDBConfig): CqlSession =
    sessions.computeIfAbsent(config, (c: ScyllaDBConfig) => {
      val session = build(c)
      try Schema.ensure(session, c)
      catch {
        case e: Throwable =>
          session.close()
          throw e
      }
      session
    })

  /** Closes and forgets the session of this config. */
  def close(config: ScyllaDBConfig): Unit = {
    val s = sessions.remove(config)
    if (s != null) s.close()
  }

  /** Closes all sessions. For tests. */
  def clear(): Unit = {
    val it = sessions.keySet().iterator()
    while (it.hasNext) close(it.next())
  }

  private[chronon] def build(c: ScyllaDBConfig): CqlSession = {
    val programmatic = {
      val b = DriverConfigLoader
        .programmaticBuilder()
        .withBoolean(DefaultDriverOption.REQUEST_DEFAULT_IDEMPOTENCE, true)
        .withString(DefaultDriverOption.REQUEST_CONSISTENCY, c.readConsistency.name())
      c.requestTimeoutMillis.foreach(ms => b.withDuration(DefaultDriverOption.REQUEST_TIMEOUT, Duration.ofMillis(ms)))
      b.build()
    }
    val loader = c.driverConfigFile match {
      case Some(path) => DriverConfigLoader.compose(programmatic, DriverConfigLoader.fromFile(new File(path)))
      case None       => programmatic
    }

    val builder = CqlSession
      .builder()
      .withConfigLoader(loader)
      .withLocalDatacenter(c.localDc)
      .withApplicationName(c.applicationName)
      .withApplicationVersion(BuildInfo.Version)
    c.contactPoints.foreach(builder.addContactPoint)
    for (u <- c.username; p <- c.password) builder.withAuthCredentials(u, p)
    if (c.tlsEnabled)
      builder.withSslEngineFactory(new ProgrammaticSslEngineFactory(sslContext(c), null, c.hostnameValidation))
    builder.build()
  }

  private def sslContext(c: ScyllaDBConfig): SSLContext = {
    def load(path: String, password: Option[String]): KeyStore = {
      val ks = KeyStore.getInstance(if (path.endsWith(".p12") || path.endsWith(".pfx")) "PKCS12" else "JKS")
      val in = new FileInputStream(path)
      try ks.load(in, password.map(_.toCharArray).orNull)
      finally in.close()
      ks
    }
    val tms = c.truststorePath.map { p =>
      val tmf = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm)
      tmf.init(load(p, c.truststorePassword))
      tmf.getTrustManagers
    }
    val kms = c.keystorePath.map { p =>
      val kmf = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm)
      kmf.init(load(p, c.keystorePassword), c.keystorePassword.map(_.toCharArray).orNull)
      kmf.getKeyManagers
    }
    val ctx = SSLContext.getInstance("TLS")
    ctx.init(kms.orNull, tms.orNull, null)
    ctx
  }
}

object BuildInfo {
  val Version: String = Option(getClass.getPackage.getImplementationVersion).getOrElse("dev")
}
