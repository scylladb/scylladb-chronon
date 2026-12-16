package com.scylladb.chronon

import ai.chronon.api.Constants
import ai.chronon.online.KVStore.PutRequest
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

class ScyllaDBApiSpec extends AnyFlatSpec with Matchers with ScyllaDBSuite {

  "ScyllaDBApi" should "give one cached store for each userConf" in {
    val a = new ScyllaDBApi(baseConf)
    val b2 = new ScyllaDBApi(baseConf)
    a.genKvStore should be theSameInstanceAs a.genKvStore
    a.genKvStore should be theSameInstanceAs b2.genKvStore
    val key = unique("joins/api")
    await(a.genKvStore.put(PutRequest(b(key), b("conf"), Constants.ChrononMetadataKey))) shouldBe true
    b2.genKvStore.getString(key, Constants.ChrononMetadataKey, 10000).get shouldBe "conf"
    a.externalRegistry should not be null
  }

  it should "reject a bad config in the constructor" in {
    an[IllegalArgumentException] should be thrownBy new ScyllaDBApi(Map.empty)
    an[IllegalArgumentException] should be thrownBy new ScyllaDBApi(baseConf - ScyllaDBConfig.UsernameKey + (ScyllaDBConfig.PasswordKey -> "p"))
    an[IllegalArgumentException] should be thrownBy new ScyllaDBApi(baseConf + (ScyllaDBApi.StreamDecoderClassKey -> "no.such.Decoder"))
    an[IllegalArgumentException] should be thrownBy new ScyllaDBApi(baseConf + (ScyllaDBApi.StreamDecoderClassKey -> "java.lang.String"))
  }
}
