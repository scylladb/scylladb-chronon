import Dependencies._

ThisBuild / scalaVersion := "2.12.18"
ThisBuild / version      := "0.1.0-SNAPSHOT"
ThisBuild / organization := "com.scylladb"
ThisBuild / description  := "ScyllaDB online store (KVStore) for Chronon"
ThisBuild / homepage     := Some(url("https://github.com/zseta/scylladb-chronon"))
ThisBuild / licenses     := Seq("Apache-2.0" -> url("https://www.apache.org/licenses/LICENSE-2.0"))

val jdk17Opens = Seq(
  "--add-opens=java.base/java.lang=ALL-UNNAMED",
  "--add-opens=java.base/java.lang.invoke=ALL-UNNAMED",
  "--add-opens=java.base/java.lang.reflect=ALL-UNNAMED",
  "--add-opens=java.base/java.io=ALL-UNNAMED",
  "--add-opens=java.base/java.net=ALL-UNNAMED",
  "--add-opens=java.base/java.nio=ALL-UNNAMED",
  "--add-opens=java.base/java.util=ALL-UNNAMED",
  "--add-opens=java.base/java.util.concurrent=ALL-UNNAMED",
  "--add-opens=java.base/java.util.concurrent.atomic=ALL-UNNAMED",
  "--add-opens=java.base/sun.nio.ch=ALL-UNNAMED",
  "--add-opens=java.base/sun.nio.cs=ALL-UNNAMED",
  "--add-opens=java.base/sun.security.action=ALL-UNNAMED",
  "--add-opens=java.base/sun.util.calendar=ALL-UNNAMED"
)

lazy val root = (project in file("."))
  .settings(
    name := "scylladb-chronon",
    crossScalaVersions := Seq("2.12.18", "2.13.12"),
    javacOptions ++= Seq("--release", "17"),
    scalacOptions ++= Seq("-deprecation", "-feature", "-release", "17"),
    libraryDependencies ++= Seq(
      scyllaDriver,
      chrononApi     % "provided",
      chrononOnline  % "provided",
      sparkSql       % "provided",
      slf4j          % "provided",
      scalatest      % Test,
      // End-to-end test: Chronon offline jobs and the Fetcher. online_unshaded is not on Maven Central; `online` has the same classes.
      chrononSpark   % Test exclude ("ai.chronon", s"online_unshaded_${scalaBinaryVersion.value}"),
      sparkHive      % Test,
      testcontainers % Test,
      logback        % Test
    ),
    // avro-mapred declares a hadoop2 classifier that is not on Maven Central.
    excludeDependencies += ExclusionRule("org.apache.avro", "avro-mapred"),
    Test / fork := true,
    Test / parallelExecution := false,
    Test / javaOptions ++= jdk17Opens ++ Seq("-Xmx2g"),
    Test / envVars ++= sys.env.get("SCYLLADB_IMAGE").map("SCYLLADB_IMAGE" -> _).toMap,
    // The assembly jar is the --online-jar for Chronon. The host gives Scala, Chronon and Spark.
    assembly / mainClass := Some("com.scylladb.chronon.Spark2ScyllaDBLoader"),
    assembly / test := {},
    assembly / assemblyPackageScala / assembleArtifact := false,
    assembly / assemblyMergeStrategy := {
      case PathList("META-INF", "versions", _, "module-info.class") => MergeStrategy.discard
      case "module-info.class"                                    => MergeStrategy.discard
      case PathList("META-INF", "io.netty.versions.properties")   => MergeStrategy.first
      case x =>
        val old = (assembly / assemblyMergeStrategy).value
        old(x)
    }
  )
