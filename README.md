# ScyllaDB online store for Chronon

A ScyllaDB implementation of the [Chronon](https://github.com/airbnb/chronon) `KVStore`. Chronon uses it to serve features online with low latency.

Status: pre-release. Not on Maven Central yet.

## What it does

- Stores batch, streaming, tiled streaming, metadata and stats datasets in seven shared tables. No DDL for each dataset.
- Switches batch uploads atomically. Readers see one complete upload, never a mix of two.
- Reads streaming rows with range queries on a clustering column. No `ALLOW FILTERING`, no secondary indexes.
- Uses the ScyllaDB Java driver with shard-aware routing.

The schema and the query patterns are in [docs/data-model.md](docs/data-model.md).

## Requirements

- Java 17
- Scala 2.12 or 2.13
- Chronon 0.0.115
- Spark 3.5 for the bulk upload
- ScyllaDB or ScyllaDB Cloud

## Build

```bash
sbt +test       # Needs Docker. The tests start ScyllaDB with Testcontainers.
sbt +assembly   # Writes target/scala-2.1x/scylladb-chronon-assembly-<version>.jar
```

The assembly jar is the `--online-jar` for Chronon. The host gives Scala, Chronon and Spark.

## Quickstart

1. Start ScyllaDB:

   ```bash
   docker compose up -d
   ```

2. Run Chronon with the ScyllaDB `Api`:

   ```bash
   run.py --mode metadata-upload \
     --online-jar scylladb-chronon-assembly-0.1.0-SNAPSHOT.jar \
     --online-class com.scylladb.chronon.ScyllaDBApi \
     -Zscylladb.contact-points=localhost:9042 \
     -Zscylladb.local-dc=datacenter1 \
     -Zscylladb.replication=datacenter1:1 \
     --conf production/joins/team/team.join.v1
   ```

The store creates the keyspace and the tables when it starts.

## Configuration

Chronon passes `-Zkey=value` arguments to the store. The main keys:

| Key | Default | Description |
|---|---|---|
| `scylladb.contact-points` | required | Comma-separated `host` or `host:port`. Port default: 9042. |
| `scylladb.local-dc` | required | Local data center. On ScyllaDB Cloud, for example `AWS_US_EAST_1`. |
| `scylladb.keyspace` | `chronon` | Keyspace for all tables. |
| `scylladb.username`, `scylladb.password` | none | Set both or neither. |
| `scylladb.tls.enabled` | `false` | Use TLS. ScyllaDB Cloud uses port 9142. |
| `scylladb.replication` | `<local-dc>:3` | `DC:RF` pairs for `CREATE KEYSPACE`. |
| `scylladb.consistency.read`, `scylladb.consistency.write` | `LOCAL_QUORUM` | Consistency levels. |
| `scylladb.ttl.batch.seconds`, `scylladb.ttl.streaming.seconds` | `432000` | Table TTLs (5 days). |
| `scylladb.batch.registry-cache-ms` | `30000` | Time that a JVM caches the current upload of a dataset. |
| `scylladb.bulk.max-in-flight` | `256` | Requests in flight for each Spark executor during a bulk upload. |
| `chronon.stream.decoder.class` | none | `StreamDecoder` class. Required for streaming jobs. |

All keys are in [docs/data-model.md](docs/data-model.md#configuration-through-userconf).

## Bulk upload

Chronon has no mode that loads the `_upload` table into the online store. Run the loader with `spark-submit`:

```bash
spark-submit --class com.scylladb.chronon.Spark2ScyllaDBLoader \
  scylladb-chronon-assembly-0.1.0-SNAPSHOT.jar \
  --table-name team.team_gb_v1_upload \
  --end-ds 2026-12-15 \
  -Zscylladb.contact-points=localhost:9042 \
  -Zscylladb.local-dc=datacenter1
```

The loader writes all rows under a new upload id. Then it writes one row to `batch_registry`. This row makes the new upload current. If the loader fails, readers keep the old upload.

## Limits

- Push mode (`multiPutWithNotification`) is not supported.
- Tiled GroupBys: Flink writes tiles out of order. The last write of a closed tile can hold an older IR. The Zipline stores have the same behavior.
- If batch uploads stop for longer than `scylladb.ttl.batch.seconds`, the batch rows expire. Alert when an upload is older than half the TTL.

## License

Apache License 2.0. See [LICENSE](LICENSE).
