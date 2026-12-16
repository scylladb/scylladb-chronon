# ScyllaDB online store for Chronon

This is a ScyllaDB `KVStore` for [Chronon](https://github.com/airbnb/chronon) 0.0.115. Chronon writes features to ScyllaDB and serves them from ScyllaDB.

Status: pre-release. It is not on Maven Central yet.

## Quickstart

Run the Chronon quickstart with ScyllaDB in Docker:

```bash
cd quickstart
docker compose up -d --build --wait
./demo.sh
docker compose down -v
```

`demo.sh` compiles the sample features, backfills them, loads them into ScyllaDB and fetches them over HTTP. See [quickstart/README.md](quickstart/README.md).

## Requirements

- Java 17
- Chronon 0.0.115, Scala 2.12 or 2.13
- Spark 3.5 for the bulk upload. The quickstart uses Spark 3.5.3.
- ScyllaDB or ScyllaDB Cloud

## Install

Chronon loads the store from an assembly jar (`--online-jar`). The jar has the store and the ScyllaDB Java driver. It does not have Scala, Chronon or Spark.

Build the assembly jar from source:

```bash
sbt +assembly
# target/scala-2.12/scylladb-chronon-assembly-0.1.0-SNAPSHOT.jar
# target/scala-2.13/scylladb-chronon-assembly-0.1.0-SNAPSHOT.jar
```

After the release on Maven Central, use these coordinates for the library:

```scala
// sbt
libraryDependencies += "com.scylladb" %% "scylladb-chronon" % "<version>"
```

```xml
<!-- Maven. Use scylladb-chronon_2.13 for Scala 2.13. -->
<dependency>
  <groupId>com.scylladb</groupId>
  <artifactId>scylladb-chronon_2.12</artifactId>
  <version>VERSION</version>
</dependency>
```

Give Chronon these two values:

| Chronon setting | Value |
|---|---|
| `--online-jar`, `CHRONON_ONLINE_JAR`, `online.jar` | Path to the assembly jar |
| `--online-class`, `CHRONON_ONLINE_CLASS`, `online.class` | `com.scylladb.chronon.ScyllaDBApi` |

## Configure

Chronon gives the store its settings as `-Zkey=value` arguments. For `run.py`, put them in `CHRONON_ONLINE_ARGS`. For the Chronon feature service, put them in `online.api.props` without `-Z`.

The main keys:

| Key | Default | Description |
|---|---|---|
| `scylladb.contact-points` | Required | Comma-separated `host` or `host:port`. The default port is 9042. |
| `scylladb.local-dc` | Required | Local data center, for example `AWS_US_EAST_1` on ScyllaDB Cloud. |
| `scylladb.replication` | `<local-dc>:3` | `DC:RF` pairs for `CREATE KEYSPACE`. |
| `scylladb.username`, `scylladb.password` | None | Set both or neither. |
| `scylladb.tls.enabled` | `false` | Use TLS. |
| `scylladb.tls.truststore.path` | JVM default | CA certificates: PEM (`.pem`, `.crt`), PKCS12 (`.p12`, `.pfx`) or JKS. |
| `scylladb.request.timeout.millis` | `9000` | Request timeout. Keep it below the Chronon fetch timeout (10000 ms). |
| `scylladb.schema.auto-create` | `true` | Create the keyspace and the tables if they do not exist. |

All keys are in [docs/data-model.md](docs/data-model.md#configuration-through-userconf).

The store creates the keyspace and the tables at the first connection. Each new JVM runs these statements again. On the quickstart node this takes about 7 s. After the first start, set `scylladb.schema.auto-create=false` to skip them.

### Local ScyllaDB

```bash
-Zscylladb.contact-points=localhost:9042
-Zscylladb.local-dc=datacenter1
-Zscylladb.replication=datacenter1:1
```

### ScyllaDB Cloud

1. On the **Connect** page of your cluster, get the node addresses, the data center name and the password.
2. On the **Cluster Details** page, select **Download CA public key**. This gives a PEM file, for example `scylladb_cluster_ca.pem`.
3. Use port 9142 for TLS:

   ```bash
   -Zscylladb.contact-points=node-0.aws-us-east-1.<cluster-id>.clusters.scylla.cloud:9142,node-1.aws-us-east-1.<cluster-id>.clusters.scylla.cloud:9142
   -Zscylladb.local-dc=AWS_US_EAST_1
   -Zscylladb.username=scylla
   -Zscylladb.password=<password>
   -Zscylladb.tls.enabled=true
   -Zscylladb.tls.truststore.path=/path/to/scylladb_cluster_ca.pem
   ```

Security notes:

- Other users on the host can see `-Z` arguments with `ps`.
- The Chronon feature service shows `online.api.props`, with the password, at `GET /config`. Do not make the service port public.

## Bulk upload

Chronon has no mode that loads an `_upload` table into the online store. `run.py --mode upload` only writes the table. Use `Spark2ScyllaDBLoader` to load it:

```bash
spark-submit \
  --driver-java-options -Ddatastax-java-driver.advanced.netty.daemon=true \
  --jars spark_uber_2.12-0.0.115-assembly.jar \
  --class com.scylladb.chronon.Spark2ScyllaDBLoader \
  scylladb-chronon-assembly-0.1.0-SNAPSHOT.jar \
  --table-name default.quickstart_purchases_v1_upload \
  --end-ds 2023-12-01 \
  -Zscylladb.contact-points=localhost:9042 \
  -Zscylladb.local-dc=datacenter1
```

- `--jars` gives Spark the Chronon classes. Use the Chronon `spark_uber` jar from Maven Central.
- The `-D` option makes the driver threads daemon threads. Without it, `spark-submit` does not exit after the load.
- `--table-name` is the `_upload` table. The loader writes it to the dataset `<NAME>_BATCH`, for example `QUICKSTART_PURCHASES_V1_BATCH`. To use a different dataset, set `--dataset`.
- `--end-ds` selects one partition. Without it, the loader reads all rows. The partition column is `ds` and the format is `yyyy-MM-dd`. To change them, set `spark.chronon.partition.column` and `spark.chronon.partition.format`.
- If the loader reads zero rows, it fails. To load an empty upload, set `--allow-empty`.

The loader writes all rows under a new upload id. Then it writes one row to `batch_registry`. This row makes the new upload current. If the loader fails before this row, readers keep the old upload.

## Limits

- Push mode (`multiPutWithNotification`) is not supported.
- The store does not keep response logs. `logResponse` does nothing.
- Tiled GroupBys: Flink writes tiles out of order. The last write of a closed tile can hold an older IR.
- If batch uploads stop for longer than `scylladb.ttl.batch.seconds`, the batch rows expire. Alert when an upload is older than half the TTL.

## Data model

The tables, the queries and the design decisions are in [docs/data-model.md](docs/data-model.md).

## Build and test

```bash
sbt +test       # Needs Docker. The tests start ScyllaDB with Testcontainers.
sbt +assembly
```

## License

Apache License 2.0. See [LICENSE](LICENSE).
