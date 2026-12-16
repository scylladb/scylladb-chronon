/*
 *    Copyright (C) 2023 The Chronon Authors.
 *
 *    Licensed under the Apache License, Version 2.0 (the "License");
 *    you may not use this file except in compliance with the License.
 *    You may obtain a copy of the License at
 *
 *        http://www.apache.org/licenses/LICENSE-2.0
 *
 *    Unless required by applicable law or agreed to in writing, software
 *    distributed under the License is distributed on an "AS IS" BASIS,
 *    WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 *    See the License for the specific language governing permissions and
 *    limitations under the License.
 */

// Source: airbnb/chronon v0.0.115, spark/src/main/35plus/ai/chronon/spark/EncoderUtil.scala.
// The published spark_uber jar has the Spark 3.1/3.2 variant, which calls RowEncoder.apply.
// Spark 3.5 removed that method. Test classes come first on the classpath, so this copy replaces it.
package ai.chronon.spark

import org.apache.spark.sql.types.StructType
import org.apache.spark.sql.{Encoder, Encoders, Row}

object EncoderUtil {

  def apply(structType: StructType): Encoder[Row] = Encoders.row(structType)

}
