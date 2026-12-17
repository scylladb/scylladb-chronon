import sbt._

object Dependencies {
  val chrononVersion = "0.0.115"
  val sparkVersion   = "3.5.3"

  val chrononApi     = "ai.chronon"        %% "api"                    % chrononVersion
  val chrononOnline  = "ai.chronon"        %% "online"                 % chrononVersion
  val sparkSql       = "org.apache.spark"  %% "spark-sql"              % sparkVersion
  val sparkHive      = "org.apache.spark"  %% "spark-hive"             % sparkVersion
  val chrononSpark   = "ai.chronon"        %% "spark_uber"             % chrononVersion
  val scyllaDriver   = "com.scylladb"       % "java-driver-core-shaded" % "4.19.4.1"
  val slf4j          = "org.slf4j"          % "slf4j-api"              % "1.7.36"
  val scalatest      = "org.scalatest"     %% "scalatest"              % "3.2.19"
  val testcontainers = "org.testcontainers" % "testcontainers"         % "2.0.5"
  val logback        = "ch.qos.logback"     % "logback-classic"        % "1.2.13"
}
