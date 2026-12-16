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

import ai.chronon.online.{Api, ExternalSourceRegistry, GroupByServingInfoParsed, KVStore, LoggableResponse, StreamDecoder}

import scala.util.control.NonFatal

/** Chronon `Api` for ScyllaDB. Set `api.impl` (or `--online-class`) to this class.
  *
  * Chronon builds it with the `userConf` map (`-Zkey=value`). The constructor
  * checks the config. The store connects on the first call to [[genKvStore]].
  * All instances with the same `userConf` share one store and one session in the JVM. */
class ScyllaDBApi(userConf: Map[String, String]) extends Api(userConf) {

  // Fail fast on a bad config.
  ScyllaDBConfig.fromUserConf(userConf)
  userConf.get(ScyllaDBApi.StreamDecoderClassKey).foreach(ScyllaDBApi.decoderClass)

  override def genKvStore: KVStore = ScyllaDBKVStore(userConf)

  @transient private lazy val registry = new ExternalSourceRegistry()
  override def externalRegistry: ExternalSourceRegistry = registry

  override def streamDecoder(info: GroupByServingInfoParsed): StreamDecoder = {
    val className = userConf.getOrElse(
      ScyllaDBApi.StreamDecoderClassKey,
      throw new IllegalArgumentException(s"Missing config key ${ScyllaDBApi.StreamDecoderClassKey}"))
    ScyllaDBApi
      .decoderClass(className)
      .getConstructor(classOf[GroupByServingInfoParsed])
      .newInstance(info)
      .asInstanceOf[StreamDecoder]
  }

  /** The store does not keep response logs. Override this method to send them to a log table. */
  override def logResponse(resp: LoggableResponse): Unit = ()
}

object ScyllaDBApi {
  val StreamDecoderClassKey = "chronon.stream.decoder.class"

  private def decoderClass(className: String): Class[_] = {
    val cls =
      try Class.forName(className)
      catch {
        case NonFatal(e) => throw new IllegalArgumentException(s"$StreamDecoderClassKey: class $className not found", e)
      }
    if (!classOf[StreamDecoder].isAssignableFrom(cls))
      throw new IllegalArgumentException(s"$StreamDecoderClassKey: $className is not a StreamDecoder")
    try cls.getConstructor(classOf[GroupByServingInfoParsed])
    catch {
      case NonFatal(e) =>
        throw new IllegalArgumentException(s"$StreamDecoderClassKey: $className has no (GroupByServingInfoParsed) constructor", e)
    }
    cls
  }
}
