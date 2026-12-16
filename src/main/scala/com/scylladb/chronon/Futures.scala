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

import java.util.concurrent.{CompletionException, CompletionStage, ExecutionException}
import java.util.function.BiConsumer
import scala.concurrent.{Future, Promise}
import scala.util.control.NonFatal

/** Completes a Scala `Future` from a driver `CompletionStage` with a `Promise`.
  * Needs no scala-java8-compat on 2.12 and no scala.jdk on 2.13. */
private[chronon] object Futures {

  def toScala[T](stage: CompletionStage[T]): Future[T] = {
    val p = Promise[T]()
    stage.whenComplete(new BiConsumer[T, Throwable] {
      override def accept(v: T, e: Throwable): Unit =
        if (e != null) p.failure(unwrap(e)) else p.success(v)
    })
    p.future
  }

  /** Runs `f`. A synchronous exception becomes a failed `Future`. */
  def safely[T](f: => Future[T]): Future[T] =
    try f
    catch { case NonFatal(e) => Future.failed(e) }

  def unwrap(e: Throwable): Throwable = e match {
    case c: CompletionException if c.getCause != null => unwrap(c.getCause)
    case c: ExecutionException if c.getCause != null  => unwrap(c.getCause)
    case other                                        => other
  }
}
