# ScyllaDB data model for Chronon

This document describes how the ScyllaDB store keeps Chronon data. The code in `src/main/scala` follows it.

Terms in this document:

- **store**: the ScyllaDB implementation of the Chronon `KVStore` trait.
- **dataset**: the `dataset` string in a Chronon `GetRequest` or `PutRequest`.
- **version**: one `TimedValue` (bytes and milliseconds) of a key in a dataset.
- **bulk upload**: the `bulkPut` operation.
- **upload id**: the id of one bulk upload of one batch dataset. The loader sets it to the upload start time in milliseconds.
- **current upload**: the upload id that `batch_registry` points to for a batch dataset.

## Sources

All references use these pinned versions.

| Short name | Source | Version |
|---|---|---|
| `C/` | `https://github.com/airbnb/chronon/blob/fa6f56842464c7218f13247fda1813d7be894808/` | `main` at `fa6f568`, 2026-12-08 |
| `A/` | `https://github.com/aerospike/aerospike-chronon/blob/74573a41b5bd67be7698cb1c87b937df154a04a8/` | `main` at `74573a4`, 2026-12-07 |
| `Z/` | `https://github.com/sardine-ai/zipline-chronon/blob/27db077a255efc9a36a072870144ff0e5a3a087b/` | `main` at `27db077`, 2026-09-10 |
| `F/` | `https://github.com/feast-dev/feast/blob/0390528881c5445678e3f2eb461eaf82f16cbb82/` | `master` at `0390528`, 2026-12-09 |
| `J/` | `https://github.com/scylladb/java-driver/blob/5ad96fe066042953f025ae7b36384eabc3e5278f/` | tag `4.19.4.0` |
| `S/` | `https://github.com/scylladb/agent-skills/blob/d69fa66c72ec5e540abadb54fda0691272a7832e/` | `main` at `d69fa66` |
| docs | `https://docs.scylladb.com/manual/stable/` and `https://cloud.docs.scylladb.com/stable/` | read 2026-12-10 |
| Maven | `https://repo1.maven.org/maven2/` | read 2026-12-10 |

Frequent Chronon files:

| Short name | Path under `C/` |
|---|---|
| `Api.scala` | `online/src/main/scala/ai/chronon/online/Api.scala` |
| `FetcherBase.scala` | `online/src/main/scala/ai/chronon/online/FetcherBase.scala` |
| `InMemoryKvStore.scala` | `spark/src/test/scala/ai/chronon/spark/test/InMemoryKvStore.scala` |
| `AvroCodecFn.scala` | `flink/src/main/scala/ai/chronon/flink/AvroCodecFn.scala` |

`InMemoryKvStore` is the test store that Chronon's own tests use. I use it as the reference for semantics that the trait does not document.

## The KVStore contract

### Types

| Type | Fields | Source |
|---|---|---|
| `GetRequest` | `keyBytes: Array[Byte]`, `dataset: String`, `afterTsMillis: Option[Long] = None` | `Api.scala#L36` |
| `TimedValue` | `bytes: Array[Byte]`, `millis: Long` | `Api.scala#L37` |
| `GetResponse` | `request: GetRequest`, `values: Try[Seq[TimedValue]]`. `latest` returns `maxBy(_.millis)`. | `Api.scala#L38-L40` |
| `PutRequest` | `keyBytes`, `valueBytes`, `dataset`, `tsMillis: Option[Long] = None` | `Api.scala#L41` |

### Operations

| Operation | Abstract | Semantics | Source |
|---|---|---|---|
| `create(dataset): Unit` | yes | Creates a dataset. Chronon production code never calls it. Only tests call it. `InMemoryKvStore` replaces the dataset with an empty one. | `Api.scala#L50`, `InMemoryKvStore.scala#L137-L139` |
| `multiGet(Seq[GetRequest]): Future[Seq[GetResponse]]` | yes | Returns one response for each request. See the read rules below. | `Api.scala#L52` |
| `multiPut(Seq[PutRequest]): Future[Seq[Boolean]]` | yes | Returns one `Boolean` for each request, in request order. If `tsMillis` is `None`, `InMemoryKvStore` uses the current time. | `Api.scala#L54`, `InMemoryKvStore.scala#L83-L97` |
| `bulkPut(sourceOfflineTable, destinationOnlineDataSet, partition): Unit` | yes | Loads one partition of an offline table into a dataset. The docs say it is optional. Chronon calls it only in tests. | `Api.scala#L56`, `C/docs/source/setup/Online_Integration.md#L52` |
| `put(PutRequest): Future[Boolean]` | no | Calls `multiPut(Seq(request))`. | `Api.scala#L58` |
| `get(GetRequest): Future[GetResponse]` | no | Calls `multiGet(Seq(request))`. Logs a hint on `NoSuchElementException`. | `Api.scala#L100-L109` |
| `getString`, `getStringArray` | no | Blocking read with a timeout. Returns the bytes of `latest`. Used for metadata. | `Api.scala#L75-L99` |
| `multiPutWithNotification(Seq[PutRequest], topic)` | no | Push mode. Added in `c02149b` (2026-03-11). The default throws `UnsupportedOperationException`. | `Api.scala#L64-L72` |
| `createKeyBytes` | no | Encodes keys with the GroupBy key codec. The store does not override it. | `Api.scala#L112-L116` |

Chronon has no `upload-to-kv` mode. The `upload` mode only writes the offline `_upload` table (`C/api/py/ai/chronon/repo/run.py#L35`). Each store integration ships its own loader. Examples: `Spark2MongoLoader` (`C/quickstart/mongo-online-impl/.../Spark2MongoLoader.scala`) and `Spark2AerospikeLoader` (`A/src/main/scala/com/aerospike/chronon/Spark2AerospikeLoader.scala`).

### Read rules for multiGet

1. If `afterTsMillis` is set, return every version with `ts >= afterTsMillis`. Sources: `InMemoryKvStore.scala#L60`, `C/docs/source/setup/Online_Integration.md#L21`.
2. If `afterTsMillis` is `None`, `InMemoryKvStore` returns all versions. Callers use `latest` (`Api.scala#L96`, `C/online/src/main/scala/ai/chronon/online/FetcherCache.scala#L207-L214`). A store can return only the newest version.
3. Return versions in ascending `ts` order. `InMemoryKvStore` sorts them and says real stores return time-ordered results (`InMemoryKvStore.scala#L61-L64`).
4. Return each `GetResponse` with the same `GetRequest` instance. `FetcherBase` puts responses in a map keyed by request (`FetcherBase.scala#L548`). `GetRequest` holds an `Array[Byte]`, so equality is by reference.
5. Report a failure for one request as `GetResponse(request, Failure(e))`. A failed `Future` fails all requests in the call (`FetcherBase.scala#L478-L491`).
6. A failed batch read gives "no batch data". A failed streaming read gives "no streaming rows" (`FetcherBase.scala#L569-L586`).
7. `getString` calls `latest.get` outside a `Try` (`Api.scala#L96`). `Success(Seq.empty)` makes it throw `UnsupportedOperationException: empty.maxBy`. For a point read with no row, return `Failure(NoSuchElementException)`. The Mongo store does this (`C/quickstart/mongo-online-impl/src/main/scala/ai/chronon/quickstart/online/MongoKvStore.scala#L27`).

### Write rules for multiPut

1. Return `false` for a failed write. Do not fail the `Future`.
2. Chronon writers do not retry `false`. Flink logs the error and drops the row (`C/flink/src/main/scala/ai/chronon/flink/AsyncKVStoreWriter.scala#L101-L118`). Spark streaming counts a failure metric (`C/spark/src/main/scala/ai/chronon/spark/streaming/DataWriter.scala`). Driver retries are the only retries.

### Async model

- The trait creates a thread pool for each instance: `implicit val executionContext = FlexibleExecutionContext.buildExecutionContext()` (`Api.scala#L48`). Each pool has 20 core threads, 1000 maximum threads and a queue of 1000 (`C/online/src/main/scala/ai/chronon/online/FlexibleExecutionContext.scala`).
- Spark streaming calls `genKvStore` in each `ForeachWriter.open` (`DataWriter.scala#L41`). Thus `genKvStore` must return one cached store. The store must share one driver session in each JVM.
- The default `Api` timeout is 10000 ms (`Api.scala#L221`).
- Complete the Scala `Future` from the driver `CompletionStage` with a `Promise`. Do not block a thread for each request.

## Datasets that Chronon writes and reads

| Dataset | Name | Writer | Key bytes | Value bytes | `ts` | Read pattern |
|---|---|---|---|---|---|---|
| Batch | `<NAME>_BATCH` (`C/api/src/main/scala/ai/chronon/api/Extensions.scala#L510`) | Loader from the `<output_table>_upload` table (`Extensions.scala#L120`) | Avro-encoded GroupBy keys | Avro batch IR or final values | Batch end: `epochMillis(ds) + span` | Point read, newest version |
| GroupBy serving info | Row `group_by_serving_info` in `<NAME>_BATCH` | Same upload table (`C/spark/src/main/scala/ai/chronon/spark/GroupByUpload.scala#L256-L277`) | UTF-8 `group_by_serving_info` | Thrift JSON | Same as batch | `getString` |
| Streaming, untiled | `<NAME>_STREAMING` (`Extensions.scala#L511`) | Spark streaming (`C/spark/src/main/scala/ai/chronon/spark/streaming/GroupBy.scala#L196`), chained joins (`.../streaming/JoinSourceRunner.scala#L257`), Flink untiled (`AvroCodecFn.scala#L112-L116`) | Avro keys | Avro aggregation inputs. Entities add `ts` and `is_before`. | Event `ts`, or `mutation_ts` for entities | Range read, `afterTsMillis` = batch end (`FetcherBase.scala#L432-L439`) |
| Streaming, tiled | `<NAME>_STREAMING` | Flink tiled job (`AvroCodecFn.scala#L127-L169`) | Avro keys, no tile start | Tile IR and `isComplete` flag (`C/online/src/main/scala/ai/chronon/online/TileCodec.scala#L70-L74`) | Time of the newest event in the tile | Range read, `afterTsMillis` = batch end |
| Metadata | `ZIPLINE_METADATA` (`C/api/src/main/scala/ai/chronon/api/Constants.scala#L43`) | `metadata-upload` (`C/online/src/main/scala/ai/chronon/online/MetadataStore.scala#L254-L280`) | UTF-8 path, for example `joins/team/team.join.v1` | Thrift JSON | Current time | `getString` |
| Team index | `CHRONON_ENTITY_BY_TEAM` (`C/online/src/main/scala/ai/chronon/online/MetadataEndPoint.scala#L21`) | `metadata-upload` | UTF-8, for example `joins/team` | Base64 strings joined with commas (`Api.scala#L119-L131`) | Current time | `getStringArray` |
| Stats | `CHRONON_STATS_BATCH`, `CHRONON_LOG_STATS_BATCH`, `CHRONON_CONSISTENCY_METRICS_STATS_BATCH` (`Constants.scala#L45-L47`) | Loader from `*_daily_stats_upload`, `*_logged_daily_stats_upload`, `*_consistency_upload` | Avro join name | Avro stats IR | `ts` column of the upload table (`C/spark/src/main/scala/ai/chronon/spark/KvRdd.scala#L110-L150`) | Range read, `afterTsMillis` = request `startTs` or `None` (`C/online/src/main/scala/ai/chronon/online/Fetcher.scala#L755-L770`) |
| Stats schemas | Keys `<join>__keySchema`, `<join>__valueSchema` in the stats datasets (`Constants.scala#L54-L55`, `KvRdd.scala#L140-L150`) | Same loader | UTF-8 | Avro schema JSON | Upload time | `getString` (`MetadataStore.scala#L200-L205`) |
| Logs | None | `Api.logResponse` hook (`Api.scala#L232-L244`) | Not a dataset | Not a dataset | Not a dataset | Not read through `KVStore` |

Facts that affect the data model:

- The batch `ts` must be `epochMillis(ds) + span`. `GroupByUpload` sets `batchEndDate = after(endDs)` (`GroupByUpload.scala#L197`). The fetcher computes `batchEndTsMillis = epochMillis(batchEndDate)` (`C/online/src/main/scala/ai/chronon/online/GroupByServingInfoParsed.scala#L38`). `InMemoryKvStore`, the Zipline Bigtable loader and `Spark2AerospikeLoader` use the same value. The Mongo loader uses `ds` midnight (`Spark2MongoLoader.scala#L28`). That is one day early.
- The fetcher serves batch data as of the `ts` of the newest batch version. This supports an upload rollback to an older `ds` (`FetcherCache.scala#L207-L214`, commit `2287e54`, 2026-11-11). The rollback test assumes "replace" semantics for a bulk upload (`C/spark/src/test/scala/ai/chronon/spark/test/FetcherTest.scala#L646`).
- An entity mutation writes a before row and an after row. Both rows have the same key and the same `mutation_ts` (`streaming/GroupBy.scala#L130-L133`). A store that keeps one version for each `(key, ts)` loses one of the two rows.
- The fetcher aggregates every streaming row that it gets. It does not remove duplicates (`C/aggregator/src/main/scala/ai/chronon/aggregator/windowing/SawtoothOnlineAggregator.scala#L82-L124`).
- The Flink tiled job writes the full IR of a tile on every event (`C/flink/src/main/scala/ai/chronon/flink/window/Trigger.scala#L10-L17`, `C/docs/source/setup/Flink.md#L39`). The fetcher merges every tile that it gets (`SawtoothOnlineAggregator.scala#L128-L153`). The store must keep one row for each tile, or features count events more than once.
- The tile size is the smallest window resolution of the GroupBy (`C/flink/src/main/scala/ai/chronon/flink/FlinkJob.scala#L139-L170`, `C/aggregator/src/main/scala/ai/chronon/aggregator/windowing/Resolution.scala#L66-L78`). The resolutions are 5 minutes, 1 hour and 1 day.
- The Flink writer uses `AsyncDataStream.unorderedWait` (`AsyncKVStoreWriter.scala#L32`). Two writes for the same tile can complete in any order.

## Requirements from the Chronon docs

`C/docs/source/setup/Online_Integration.md` (last change `b57184b`, 2024-08-14):

- Implement `create`, `multiGet`, `multiPut` and, if needed, `bulkPut`.
- "`afterTsMillis` implies that this is a range scan of all values with `timestamp` >= to the specified one. This can be implemented efficiently, if `timestamp` can be a secondary key." (line 21)
- Pass store settings through `userConf`. `run.py` converts `-Zkey=value` arguments to `userConf` entries.

`C/docs/source/Tiled_Architecture.md` (last change `efdb0db`, 2025-02-03), line 58:

> Organizations that don't have access to a datastore with range query capabilities, such as Cassandra. Tiling allows efficient retrieval of aggregated data without the need for complex range queries.

Analysis:

- The sentence has two readings. "Cassandra" is an example of a store with range queries, or of a store without them. The issue reads it as "Cassandra has no range query support".
- CQL supports range relations on clustering columns in one partition: `WHERE pk = ? AND ts >= ? AND ts < ?` (docs `cql/dml/select.md`, section "The WHERE clause").
- CQL does not support non-equality relations on the partition key, except on `token()`. Token order is not key order (same section).
- Chronon needs a range on `ts` for one key. ScyllaDB supports this with a clustering column. The second reading is wrong for ScyllaDB.
- Action: propose a wording fix in issue 9 of the parent plan.

`C/.claude/commands/dev/integrate.md` (last change `0fa77c2`, 2026-01-26):

- Lists Redis, Cassandra and DynamoDB as recommended stores (lines 30-32).
- Points to `online/src/main/scala/ai/chronon/online/KVStore.scala` (line 5). That file does not exist. The trait is in `Api.scala`.

## How other stores model the data

| Store | Layout | `afterTsMillis` | TTL | Bulk upload | Tiles |
|---|---|---|---|---|---|
| MongoDB quickstart (`C/quickstart/mongo-online-impl/`) | One collection for each dataset | Ignored. Returns one document with `ts` = current time (`MongoKvStore.scala#L25-L33`). | None | `bulkPut = ???` (`MongoKvStore.scala#L54`). Separate `Spark2MongoLoader` overwrites the collection (`Spark2MongoLoader.scala#L39`). | No |
| Aerospike (`A/`) | Sets `GROUPBY_BATCH`, `GROUPBY_STREAMING`, one set for each metadata dataset. Record key `DATASET#keyBytes`, plus `#dayTs#segment` for streaming and stats. Map bin `ts -> value` (`A/README.md#L9-L38`). | Server-side map key range filter (`A/README.md#L47-L55`) | `aerospike.ttl.seconds` default 432000 (5 days). Batch keeps 2 versions. Stats never expire (`A/README.md#L66`, `#L84`, `#L380-L392`). | `Spark2AerospikeLoader`: `foreachPartition` and `multiPut` from executors. `ts` = end of the `ds` day. | Not supported. Same over-count reason as above (`A/README.md#L437-L444`). |
| Zipline DynamoDB (`Z/cloud_aws/`) | One table for each dataset. Streaming partition key `key#dayTs#tileSize`, sort key tile start (`DynamoDBKVStoreImpl.scala#L292-L301`, `#L719`). | `Query` with sort key `BETWEEN start AND end` (`#L763`) | `ttl` attribute, 5 days (`#L705`) | `ImportTable` from S3 Ion files into a new table for each upload. A registry row points to the current table. Tables older than 30 days are dropped (`#L340-L470`, `#L708`). | Yes. Tile key comes in the request. |
| Zipline Bigtable (`Z/cloud_gcp/`) | Shared tables. Row key `dataset#key`, plus `#dayTs#tileSize` for tiles. Cell timestamp = `ts` (`BigTableKVStoreImpl.scala#L30-L50`). | Cell timestamp range filter (`#L160-L172`) | GC rule: 5 days or 10000 cells (`#L61-L69`) | Spark Bigtable connector with cell timestamp `endDs + span` (`Spark2BigTableLoader.scala#L87`, `#L114-L115`), or BigQuery `EXPORT DATA` | Yes. Tile key comes in the request. |

Zipline uses a changed trait. `GetRequest` has `startTsMillis` and `endTsMillis` (`Z/online/src/main/scala/ai/chronon/online/Api.scala#L43-L44`). Tiled writes carry a Thrift `TileKey` with the tile start. The Zipline stores do not work with `airbnb/chronon` without changes.

Aerospike notes that apply to ScyllaDB:

- Aerospike stores one version for each `(key, ts)`. Distinct events in the same millisecond collapse (`A/README.md`, section "Streaming segments"). This loses mutation before and after rows.
- Aerospike writes `group_by_serving_info` with no expiry, so a stalled upload does not make every fetch fail (`A/README.md`, section "Operations requirements").
- Aerospike does not support push mode (same section).
- Aerospike measured stats entries of about 10 KiB to about 559 KiB, and up to 24 entries per join per day (`A/README.md#L382-L426`).

## Conventions from the Feast ScyllaDB store

From `F/sdk/python/feast/infra/online_stores/scylladb_online_store/scylladb.py`:

- Creates the keyspace if it does not exist, with `NetworkTopologyStrategy` and replication factor 3 (lines 358-359).
- Uses `LOCAL_QUORUM` and a token-aware, DC-aware load balancing policy (lines 319-336).
- Prepares each statement once and caches it (line 382).
- Uses one table for each feature view (lines 74, 366). Sets TTL with `USING TTL ?` (line 88).
- Requires username and password together, or neither.
- Config keys: `hosts`, `port`, `keyspace`, `username`, `password`, `local_dc`, `request_timeout` (`F/docs/reference/online-stores/scylladb.md`).

This design keeps the Feast defaults for replication, consistency, routing and prepared statements. It does not use one table for each dataset. See the next section.

## Schema

### Design decisions

1. **Use a fixed set of shared tables.** Put `dataset` in the partition key. Do not create a table for each dataset.
   - Chronon has up to two datasets for each GroupBy. ScyllaDB supports "low thousands" of tables for each keyspace (docs `reference/limits.md`).
   - Chronon production code never calls `create`. A shared schema needs no DDL in the write path.
   - The Zipline Bigtable store and the Aerospike store also use shared tables.
2. **Use `blob` for keys and values.** Chronon gives raw bytes. Do not convert them to text. The key length limit is 65533 bytes (docs `reference/limits.md`).
3. **Use `bigint` milliseconds for time.** `TimedValue.millis` is a `Long`. No conversion is necessary.
4. **Bucket streaming rows by day.** A day bucket keeps partitions bounded. A read from batch end to now touches one or two partitions. DynamoDB, Bigtable and Aerospike stores use day buckets.
5. **Keep both rows of a mutation.** Add `value_digest` (MD5 of the value bytes) as the last clustering column. A retry writes the same row again. Distinct values with the same `ts` stay separate.
6. **Keep one row for each tile.** Use the tile start as the clustering key. Each new IR for a tile replaces the old one.
7. **Use one TTL for each table.** Set it with `default_time_to_live`. TWCS needs one TTL for each table (docs `architecture/compaction/compaction-strategies.md`, section TWCS).
8. **Do not use `USING TIMESTAMP`.** The latest write wins. A rollback upload is written later, so it replaces newer batch rows.
9. **Do not use secondary indexes or materialized views.** All reads use the full partition key.
10. **Switch batch uploads atomically.** Each bulk upload writes its rows under a new upload id. Then one write to `batch_registry` makes the upload current. Readers see one complete upload, never a mix of two. Zipline gets the same result with a new DynamoDB table for each upload (`Z/cloud_aws/.../DynamoDBKVStoreImpl.scala#L337-L406`). A table for each upload does not fit ScyllaDB: each table uses resources on each node, and each `CREATE TABLE` is a schema change. Here the upload id is in the partition key, so the number of tables stays fixed.

### Keyspace

```cql
CREATE KEYSPACE IF NOT EXISTS chronon
  WITH replication = {'class': 'NetworkTopologyStrategy', 'AWS_US_EAST_1': 3};
```

- `NetworkTopologyStrategy` with replication factor 3 follows the Feast store (`scylladb.py#L358-L359`).
- The data center names come from `scylladb.replication`. ScyllaDB Cloud shows the DC name on the connect page (`https://cloud.docs.scylladb.com/stable/cloud-setup/connect-to-cluster.md`).
- Do not set the `tablets` option. New keyspaces use tablets by default (docs `architecture/tablets.md`, "Enabling Tablets"). The tablets limits apply to materialized views and secondary indexes. This design uses neither.

### Table `metadata`

```cql
CREATE TABLE IF NOT EXISTS chronon.metadata (
  dataset     text,
  key_bytes   blob,
  ts_millis   bigint,
  value_bytes blob,
  PRIMARY KEY ((dataset, key_bytes))
) WITH compaction = {'class': 'IncrementalCompactionStrategy'};
```

- Holds `ZIPLINE_METADATA`, `CHRONON_ENTITY_BY_TEAM`, stats schema keys and unknown datasets.
- One row for each key. Chronon reads only the newest version of these keys.
- No TTL. Metadata must not expire.
- ICS is the default strategy and fits "read-mostly, with many updates" (docs `architecture/compaction/compaction-strategies.md`, "Compaction Strategy Matrix").

### Table `batch`

```cql
CREATE TABLE IF NOT EXISTS chronon."batch" (
  dataset     text,
  upload_id   bigint,
  key_bytes   blob,
  ts_millis   bigint,
  value_bytes blob,
  PRIMARY KEY ((dataset, upload_id, key_bytes))
) WITH default_time_to_live = 432000
  AND compaction = {'class': 'IncrementalCompactionStrategy'};
```

- Holds the feature rows of all `<NAME>_BATCH` datasets. The `group_by_serving_info` row goes to `batch_registry`.
- `BATCH` is a reserved CQL word. Quote the table name in each statement: `chronon."batch"`. Checked on ScyllaDB 2026.4.2: without quotes, `cqlsh` gives `SyntaxException`.
- One row for each key and upload. A new upload writes new rows and does not overwrite the rows of the current upload.
- `default_time_to_live` comes from `scylladb.ttl.batch.seconds`. The default 432000 (5 days) follows Aerospike (`A/README.md#L66`) and Zipline (`Z/cloud_aws/.../DynamoDBKVStoreImpl.scala#L705`).
- The TTL removes old uploads. No job deletes rows and the store runs no DDL.
- Storage cost: the disk holds about `TTL / upload interval` uploads of each dataset, plus one. With daily uploads and a 5-day TTL, that is about 6 uploads. See open question 3.
- Risk: if uploads stop for longer than the TTL, the rows of the current upload expire. Then batch reads return no data. Aerospike and Zipline have the same risk. Document it, and alert when an upload is older than half the TTL.
- ICS fits: rows are written once and expire with the TTL.

### Table `batch_registry`

```cql
CREATE TABLE IF NOT EXISTS chronon.batch_registry (
  dataset           text PRIMARY KEY,
  upload_id         bigint,
  serving_info_ts   bigint,
  serving_info      blob
) WITH compaction = {'class': 'IncrementalCompactionStrategy'};
```

- One row for each batch dataset. It names the current upload and holds the `group_by_serving_info` value.
- The loader writes this row last, in one `INSERT`. A write to one row is atomic, so the upload id and the serving info change together.
- No TTL. The row must not expire, even if uploads stop.
- Readers cache the row for `scylladb.batch.registry-cache-ms`. After a switch, a JVM can read the old upload until its cache expires. The old rows still exist until their TTL ends, so reads do not fail.
- A rollback to an older `ds` is a new upload with a new upload id. The fetcher then uses the older `ts` (`FetcherCache.scala#L207-L214`).

### Table `streaming`

```cql
CREATE TABLE IF NOT EXISTS chronon.streaming (
  dataset      text,
  key_bytes    blob,
  day_bucket   int,
  ts_millis    bigint,
  value_digest blob,
  value_bytes  blob,
  PRIMARY KEY ((dataset, key_bytes, day_bucket), ts_millis, value_digest)
) WITH CLUSTERING ORDER BY (ts_millis ASC, value_digest ASC)
  AND default_time_to_live = 432000
  AND compaction = {'class': 'TimeWindowCompactionStrategy',
                    'compaction_window_unit': 'DAYS',
                    'compaction_window_size': 1}
  AND tombstone_gc = {'mode': 'immediate'};
```

- Holds untiled `<NAME>_STREAMING` datasets: events and mutations.
- `day_bucket = floorDiv(ts_millis, 86400000)`, in UTC.
- `ts_millis ASC` gives the ascending order that Chronon expects. A range read starts at `afterTsMillis` and reads forward.
- `value_digest` is 16 bytes. It keeps the before and after rows of a mutation.
- TTL from `scylladb.ttl.streaming.seconds`. The TTL must cover the time from batch end to now.
- TWCS fits: rows are append-only, one TTL, no `DELETE`, no `USING TIMESTAMP` (`S/skills/scylladb-data-modeling/references/compaction-strategies.md`, section TWCS).
- 5 days of TTL with 1-day windows gives 5 windows. The limit is 50 (`twcs_max_window_count`, same file).
- `tombstone_gc = {'mode': 'immediate'}` lets expired SSTables drop without repair. The table gets no `DELETE` (same file).

### Table `tiles`

```cql
CREATE TABLE IF NOT EXISTS chronon.tiles (
  dataset     text,
  key_bytes   blob,
  day_bucket  int,
  tile_start  bigint,
  ts_millis   bigint,
  value_bytes blob,
  PRIMARY KEY ((dataset, key_bytes, day_bucket), tile_start)
) WITH CLUSTERING ORDER BY (tile_start ASC)
  AND default_time_to_live = 432000
  AND compaction = {'class': 'IncrementalCompactionStrategy'};
```

- Holds `<NAME>_STREAMING` datasets of GroupBys that have tiling on.
- `tile_start = floorDiv(ts_millis, tileSize) * tileSize`. `day_bucket = floorDiv(tile_start, 86400000)`.
- The store gets `tileSize` from the GroupBy, with the same function as the Flink job. See "Tile size" below.
- `ts_millis` is the time of the newest event in the tile. The store returns it as `TimedValue.millis`.
- ICS, not TWCS: each event overwrites the tile row. TWCS needs data with no overwrites (`compaction-strategies.md`, section TWCS).

### Tables `stats` and `stats_buckets`

```cql
CREATE TABLE IF NOT EXISTS chronon.stats (
  dataset      text,
  key_bytes    blob,
  month_bucket int,
  ts_millis    bigint,
  value_bytes  blob,
  PRIMARY KEY ((dataset, key_bytes, month_bucket), ts_millis)
) WITH CLUSTERING ORDER BY (ts_millis ASC)
  AND compaction = {'class': 'IncrementalCompactionStrategy'};

CREATE TABLE IF NOT EXISTS chronon.stats_buckets (
  dataset      text,
  key_bytes    blob,
  month_bucket int,
  PRIMARY KEY ((dataset, key_bytes), month_bucket)
) WITH compaction = {'class': 'IncrementalCompactionStrategy'};
```

- Holds the three stats datasets, except the schema keys.
- `month_bucket = (year - 1970) * 12 + (month - 1)`, from the UTC date of `ts_millis`.
- Month buckets keep partitions small. Aerospike measured up to 4.9 GB for each join, dataset and year (`A/README.md#L423-L426`). The ScyllaDB large partition warning starts at 1000 MB (docs `troubleshooting/large-partition-table.md`).
- `stats_buckets` lists the months that have data. A read without `afterTsMillis` needs the first month. Aerospike uses a "first day" marker for the same purpose.
- No TTL. Chronon reads the full history when `startTs` is `None` (`Fetcher.scala#L761`).
- TWCS does not fit: the data has no TTL.

### Dataset routing

Apply the first rule that matches:

| Order | Rule | Table |
|---|---|---|
| 1 | Dataset is a stats dataset, and the UTF-8 key ends with `__keySchema` or `__valueSchema` | `metadata` |
| 2 | Dataset is a stats dataset | `stats` |
| 3 | Name ends with `_STREAMING` and the GroupBy has tiling on | `tiles` |
| 4 | Name ends with `_STREAMING` | `streaming` |
| 5 | Name ends with `_BATCH`, and the UTF-8 key is `group_by_serving_info` | `batch_registry` |
| 6 | Name ends with `_BATCH` | `batch` |
| 7 | Any other name | `metadata` |

Rule 1 keeps schema keys as one row. Aerospike detects the same suffixes (`A/docs/AerospikeDataModel.md`, `isStatsSchemaKey`).

### Tile size

The tiled `PutRequest` has no tile start (`AvroCodecFn.scala#L151-L169`). The store finds the tile size as follows:

1. Change the `_STREAMING` suffix to `_BATCH`. Both names come from the same GroupBy name (`Extensions.scala#L510-L511`).
2. Read `group_by_serving_info` of that batch dataset from `batch_registry`. Cache it like `MetadataStore` does.
3. If `isTilingEnabled` is false, use the `streaming` table (`GroupByServingInfoParsed.scala#L118`).
4. If it is true, use `ResolutionUtils.getSmallestWindowResolutionInMillis(groupBy)`. `FlinkJob` uses the same call (`FlinkJob.scala#L139`).
5. If the serving info is missing, return `false` for the write and log an error. Do not guess.

## Operations

All statements are prepared once when the store starts. The driver computes the routing key from the bound partition key values. This gives token-aware and shard-aware routing (`S/skills/scylladb-cloud-setup/references/driver-configuration.md`, "Shard-Aware and Tablet-Aware Routing"). Mark every statement idempotent. The driver default is not idempotent (`J/core/src/main/resources/reference.conf#L151`).

### Query patterns by table

"Serving path" means the feature fetch of an online request. The other reads run at startup, in metadata calls or in stats calls.

Key check (reviewed 2026-12-16): every `SELECT` gives the full partition key. A range filter is only on the first clustering column. No query needs `ALLOW FILTERING`. The schema has no secondary indexes and no materialized views. The store never scans a table: the upstream `KVStore` trait has no `list` operation. The store never uses `IN` on the partition key.

#### `metadata`

| Pattern | Who | Statement | Calls | Serving path |
|---|---|---|---|---|
| Write a metadata key | `metadata-upload`, stats loader (schema keys) | `INSERT INTO chronon.metadata (dataset, key_bytes, ts_millis, value_bytes) VALUES (?, ?, ?, ?)` | 1 for each key | No |
| Read a metadata key | `MetadataStore` through `getString` and `getStringArray`. The client caches the result. | `SELECT ts_millis, value_bytes FROM chronon.metadata WHERE dataset = ? AND key_bytes = ?` | 1 for each key, on a cache miss | No |

#### `batch_registry`

| Pattern | Who | Statement | Calls | Serving path |
|---|---|---|---|---|
| Switch to a new upload | Loader, as its last step | `INSERT INTO chronon.batch_registry (dataset, upload_id, serving_info_ts, serving_info) VALUES (?, ?, ?, ?)` | 1 for each upload | No |
| Write serving info only | `multiPut` of the key `group_by_serving_info`, outside the loader | `UPDATE chronon.batch_registry SET serving_info_ts = ?, serving_info = ? WHERE dataset = ?` | 1 | No |
| Read serving info | Fetcher, through `getString` on `group_by_serving_info`. The client caches the result. | `SELECT serving_info_ts, serving_info FROM chronon.batch_registry WHERE dataset = ?` | 1, on a cache miss | No |
| Read the current upload id | Store, before a `batch` read or write | `SELECT upload_id FROM chronon.batch_registry WHERE dataset = ?` | 1 for each dataset, on a cache miss | Yes, on a cache miss |

#### `batch`

| Pattern | Who | Statement | Calls | Serving path |
|---|---|---|---|---|
| Bulk write of one upload | Loader, from Spark executors | `INSERT INTO chronon."batch" (dataset, upload_id, key_bytes, ts_millis, value_bytes) VALUES (?, ?, ?, ?, ?)`, with a new `upload_id` | 1 for each row | No, but it adds load during the upload |
| Single write | `multiPut` outside the loader (tests, small tools) | Same statement, with the current upload id. If the dataset has no registry row, use `upload_id = 0`. | 1 for each request | No |
| Point read | Fetcher, for each GroupBy key in a request | `SELECT ts_millis, value_bytes FROM chronon."batch" WHERE dataset = ? AND upload_id = ? AND key_bytes = ?` | 1 for each key | Yes |

#### `streaming`

| Pattern | Who | Statement | Calls | Serving path |
|---|---|---|---|---|
| Append an event or mutation | Spark streaming, Flink untiled, chained joins | `INSERT INTO chronon.streaming (dataset, key_bytes, day_bucket, ts_millis, value_digest, value_bytes) VALUES (?, ?, ?, ?, ?, ?)` | 1 for each event. A mutation writes 2 rows. | No, but this is the main write load |
| Range read from batch end to now | Fetcher, for each GroupBy key in a request | `SELECT ts_millis, value_bytes FROM chronon.streaming WHERE dataset = ? AND key_bytes = ? AND day_bucket = ? AND ts_millis >= ?` | 1 for each day from `day(afterTsMillis)` to `day(now)`, usually 1 or 2 | Yes |

- Bind `ts_millis >= ?` only for the first day. For the next days, leave out the filter and read the full partition.

#### `tiles`

| Pattern | Who | Statement | Calls | Serving path |
|---|---|---|---|---|
| Overwrite a tile | Flink tiled job, on every event | `INSERT INTO chronon.tiles (dataset, key_bytes, day_bucket, tile_start, ts_millis, value_bytes) VALUES (?, ?, ?, ?, ?, ?)` | 1 for each event | No, but this is the main write load |
| Range read of tiles from batch end to now | Fetcher, for each GroupBy key in a request | `SELECT ts_millis, value_bytes FROM chronon.tiles WHERE dataset = ? AND key_bytes = ? AND day_bucket = ? AND tile_start >= ?` | 1 for each day from `day(afterTsMillis)` to `day(now)`, usually 1 or 2 | Yes |

- Filter on `tile_start`, with the value `floorDiv(afterTsMillis, tileSize) * tileSize`. Do not filter on `ts_millis`: it is a regular column, and a filter on it needs `ALLOW FILTERING`.

#### `stats` and `stats_buckets`

| Pattern | Who | Statement | Calls | Serving path |
|---|---|---|---|---|
| Write a stats entry | Stats loader | `INSERT INTO chronon.stats (dataset, key_bytes, month_bucket, ts_millis, value_bytes) VALUES (?, ?, ?, ?, ?)` | 1 for each entry | No |
| Record a month | Stats loader, once for each key and month in each JVM | `INSERT INTO chronon.stats_buckets (dataset, key_bytes, month_bucket) VALUES (?, ?, ?)` | 1 for each new month | No |
| Find the months to read | `Fetcher.fetchStats` | `SELECT month_bucket FROM chronon.stats_buckets WHERE dataset = ? AND key_bytes = ? AND month_bucket >= ?`. Leave out the month filter when `startTs` is `None`. | 1 | No |
| Read the entries of one month | `Fetcher.fetchStats` | `SELECT ts_millis, value_bytes FROM chronon.stats WHERE dataset = ? AND key_bytes = ? AND month_bucket = ? AND ts_millis >= ?` | 1 for each month | No |

#### One feature fetch

For a join with N GroupBys, one request reads:

- `batch`: N point reads.
- `streaming` or `tiles`: N range reads, or 2N when the range crosses midnight UTC.
- `batch_registry`: 0 reads when the cache is warm.

The store sends all reads of one call in parallel.

### create

- Run once in each JVM: `CREATE KEYSPACE IF NOT EXISTS`, then `CREATE TABLE IF NOT EXISTS` for the seven tables.
- Then call `session.checkSchemaAgreement()`.
- If `scylladb.schema.auto-create` is false, check that the tables exist. Throw an error that names the missing table.
- Do no work for each dataset. All datasets share the tables.
- Also run this step when the store starts. Chronon production code does not call `create`.

### multiGet

For each request, find the table with the routing rules. Then run the read statements in "Query patterns by table" with `session.executeAsync`. Run all statements of one call in parallel.

Rules:

- `metadata`, `batch` and `batch_registry`: no row gives `Failure(NoSuchElementException)`. If `afterTsMillis` is set, remove versions with a smaller `ts` in the client.
- `streaming`, `tiles` and `stats`: no row gives `Success(Seq.empty)`.
- `batch`: get the current upload id from the registry cache first. If the dataset has no registry row, return `Failure(NoSuchElementException)`.
- If `afterTsMillis` is `None` on `streaming` or `tiles`, read the days that the TTL covers. Chronon always sets it for these reads (`FetcherBase.scala#L437-L439`).
- Limit the day list to the TTL in days, plus one. Older rows have expired. Aerospike uses the same limit (`aerospike.streaming.maxLookbackDays`).
- `tiles`: bind `tile_start >= floorDiv(afterTsMillis, tileSize) * tileSize`.
- Join the results of the day or month queries in ascending order.
- Read all pages. Call `AsyncResultSet.fetchNextPage()` while `hasMorePages()` is true. The default page size is 5000 rows (`J/core/src/main/resources/reference.conf#L135`).
- Do not use `IN` on the partition key. Do not use multi-partition batches. Each partition gets its own routed query (`S/skills/scylladb-data-modeling/references/antipattern-multi-partition-batch.md`).
- Set consistency from `scylladb.consistency.read`.
- Return `GetResponse(originalRequest, values)` in request order.

### multiPut

One write for each request, with `session.executeAsync`. If `tsMillis` is `None`, use the current time. The write statements are in "Query patterns by table".

Rules:

- Write the `stats_buckets` row once for each key and month in each JVM. Keep a small cache of written buckets.
- Map a driver exception to `false`. Log the dataset and the error class.
- Set consistency from `scylladb.consistency.write`.
- All writes are upserts on a deterministic primary key. Retries are safe. Thus the statements are idempotent.

### put, get, getString, getStringArray

Use the trait defaults. They call `multiPut` and `multiGet`.

### multiPutWithNotification

Do not override it in the first release. The trait default throws `UnsupportedOperationException`. See "Requirements that ScyllaDB cannot meet".

### bulkPut

See the next section. `bulkPut` and the standalone loader use the same code.

## Bulk upload

### Options

| Criterion | Spark Cassandra Connector | ScyllaDB Java driver from Spark executors |
|---|---|---|
| Artifact | `com.datastax.spark:spark-cassandra-connector_2.12` and `_2.13`, latest 3.5.1, published 2024-06-25 (Maven). The ScyllaDB fork `com.scylladb:spark-scylladb-connector_2.12` is 4.0.0, published 2024-08-30 (Maven). | `com.scylladb:java-driver-core-shaded` 4.19.4.0, published 2026-11-02 (Maven) |
| Maintainer statement | The ScyllaDB fork says: "customized Scylla migrator dependency ... not official spark connector, use upstream" (GitHub description of `scylladb/spark-scylladb-connector`) | ScyllaDB Cloud recommends Java driver 4.x (`https://cloud.docs.scylladb.com/stable/cloud-setup/connect-to-cluster.md`, "Java: Version") |
| Driver inside | `org.apache.cassandra:java-driver-core-shaded` 4.18.1 (connector POM) | ScyllaDB driver |
| Shard-aware routing | No. The agent skills say to use ScyllaDB drivers for shard-aware routing (`S/skills/scylladb-cloud-setup/references/driver-configuration.md`). | Yes |
| Classpath | Both drivers put classes in `com.datastax.oss.driver` (checked in the 4.18.1 jar and in `J/core/src/main/java/com/datastax/oss/driver`). Both in one JVM need relocation. | One driver |
| Key layout code | Second copy. The loader must compute `day_bucket`, `value_digest`, the target table and TTL rules in Spark columns. | Same code as `multiPut` |
| Throughput controls | Built in (batching, concurrency, throttling) | The store must cap in-flight requests |
| Precedent | Mongo loader uses the Mongo Spark connector | Aerospike loader uses `multiPut` in `foreachPartition` |

### Recommendation

Use the ScyllaDB Java driver from Spark executors.

Reasons:

- One driver gives shard-aware routing and no class conflict.
- One code path for the key layout. The bulk upload and `multiPut` cannot drift apart.
- The upstream connector has had no release since 2024-06-25 (Maven).

### Steps

1. On the Spark driver, read the source table. Filter on the partition column. Use `spark.chronon.partition.column` and `spark.chronon.partition.format`, like Aerospike (`A/README.md`, "Adoption").
2. If `partition` is `null`, read all rows. `InMemoryKvStore` does this (`InMemoryKvStore.scala#L113-L120`).
3. Set the upload id to the current time in milliseconds.
4. Select `key_bytes`, `value_bytes` and `ts`. If the table has no `ts` column, use `epochMillis(ds) + span`.
5. Remove the `group_by_serving_info` row from the data set. Keep its value for step 10.
6. In `foreachPartition`, get the JVM session from the session holder. Run the prepared `batch` `INSERT` with the new upload id and `executeAsync`.
7. Cap the in-flight requests in each executor with a semaphore. The cap comes from `scylladb.bulk.max-in-flight`.
8. Count failed rows with a Spark accumulator. If a task has failures, fail the task. Spark retries it. The writes are idempotent.
9. If a task fails after all retries, stop. Do not write `batch_registry`. Readers keep the current upload. The rows of the failed upload expire with the TTL.
10. After all tasks succeed, write the `batch_registry` row from the Spark driver: the new upload id and the serving info, in one `INSERT`.
11. Log one summary line: upload id, rows read, rows written, rows dropped.

Step 10 is the switch. Readers see the new upload and its serving info at the same time, and only after all rows exist.

Ship a `main` class `Spark2ScyllaDBLoader` with the same code, for `spark-submit`. Chronon has no mode that calls `bulkPut`.

## Driver

| Item | Value | Source |
|---|---|---|
| Maven coordinates | `com.scylladb:java-driver-core-shaded:4.19.4.0` | Maven `com/scylladb/java-driver-core-shaded/maven-metadata.xml` |
| Why the shaded artifact | It shades Netty and Jackson. Spark and Flink bring their own Netty. | `J/manual/core/shaded_jar/README.md` |
| Unshaded artifact | `com.scylladb:java-driver-core:4.19.4.0`. Netty 4.1.138.Final. | Maven `java-driver-core` and `java-driver-parent` POMs |
| Session | One `CqlSession` for each JVM and config. A shard-aware driver opens one connection for each shard on each node. | `S/skills/scylladb-cloud-setup/references/driver-configuration.md` |
| Application name | `withApplicationName` and `withApplicationVersion`. Value to agree, see [scylladb/agentic-growth#37](https://github.com/scylladb/agentic-growth/issues/37). | `J/core/src/main/resources/reference.conf#L259-L283` |
| Shard awareness | `advanced.connection.advanced-shard-awareness.enabled = true` by default | `reference.conf#L507-L533` |
| Default consistency | `LOCAL_ONE`. The store sets `LOCAL_QUORUM`. | `reference.conf#L123` |
| Default request timeout | 11 seconds. The Chronon `Api` timeout is 10 seconds. Set the driver timeout lower. | `reference.conf#L116`, `Api.scala#L221` |
| Default idempotence | `false`. The store marks each statement idempotent. | `reference.conf#L151` |
| ScyllaDB Cloud TLS port | 9142 | `https://cloud.docs.scylladb.com/stable/security/client-to-node-encryption.md` |

Session sketch:

```scala
CqlSession.builder()
  .addContactPoints(contactPoints)
  .withLocalDatacenter(conf("scylladb.local-dc"))
  .withAuthCredentials(user, password)      // only if both are set
  .withSslContext(sslContext)               // only if TLS is on
  .withKeyspace(keyspace)
  .withApplicationName(applicationName)
  .withApplicationVersion(storeVersion)
  .withConfigLoader(loader)                 // consistency, timeout, optional file
  .build()
```

## Configuration through userConf

Chronon passes `-Zkey=value` arguments to the `Api` constructor (`C/docs/source/setup/Online_Integration.md`, last paragraph).

| Key | Required | Default | Description |
|---|---|---|---|
| `scylladb.contact-points` | yes | none | Comma-separated `host` or `host:port`. The port default is 9042. |
| `scylladb.local-dc` | yes | none | Local data center name. On ScyllaDB Cloud, for example `AWS_US_EAST_1`. |
| `scylladb.keyspace` | no | `chronon` | Keyspace for all tables. |
| `scylladb.username`, `scylladb.password` | no | none | Set both or neither. The store rejects one without the other. |
| `scylladb.tls.enabled` | no | `false` | Use TLS. |
| `scylladb.tls.truststore.path`, `scylladb.tls.truststore.password` | no | JVM default | Trust store for the server certificate. |
| `scylladb.tls.keystore.path`, `scylladb.tls.keystore.password` | no | none | Client certificate for mutual TLS. |
| `scylladb.tls.hostname-validation` | no | `true` | Check the server host name. |
| `scylladb.consistency.read` | no | `LOCAL_QUORUM` | Read consistency. |
| `scylladb.consistency.write` | no | `LOCAL_QUORUM` | Write consistency for `multiPut` and bulk upload. |
| `scylladb.replication` | no | `<local-dc>:3` | `DC:RF` pairs, comma-separated, for `CREATE KEYSPACE`. |
| `scylladb.schema.auto-create` | no | `true` | Create the keyspace and tables if they do not exist. |
| `scylladb.ttl.batch.seconds` | no | `432000` | `default_time_to_live` of `batch`. |
| `scylladb.batch.registry-cache-ms` | no | `30000` | Time that a JVM caches a `batch_registry` row. |
| `scylladb.ttl.streaming.seconds` | no | `432000` | `default_time_to_live` of `streaming` and `tiles`. |
| `scylladb.request.timeout.millis` | no | driver default | Request timeout. Set it below the Chronon fetcher timeout. |
| `scylladb.bulk.max-in-flight` | no | `256` | In-flight request cap for each executor during bulk upload. |
| `scylladb.application.name` | no | `scylladb-chronon` | Driver application name. |
| `scylladb.driver.config-file` | no | none | Path to a driver `application.conf` for other driver options. |
| `chronon.stream.decoder.class` | for streaming | none | `StreamDecoder` class. Aerospike uses the same key (`A/README.md#L89`). |

TTL values are table properties. A change in `userConf` does not change an existing table. The store compares them at start and logs a warning. Use `ALTER TABLE` to change them.

## Language and build

- **Language:** Scala. Chronon and Aerospike use Scala.
- **Build tool:** sbt 1.9.x with `sbt-assembly`. Aerospike uses sbt 1.9.7 and `sbt-assembly` 1.1.0 (`A/project/build.properties`, `A/project/plugins.sbt`).
- **Scala versions:** cross-build 2.12.18 and 2.13.12, like Aerospike (`A/build.sbt`, `crossScalaVersions`). Chronon publishes 2.11, 2.12 and 2.13 (`C/build.sbt#L9-L11`, `#L90`). Spark 3 has no 2.11 build, so skip 2.11.
- **Chronon dependency:** `ai.chronon %% api` and `ai.chronon %% online` 0.0.115, scope `provided`. 0.0.115 is the newest version on Maven Central, published 2026-09-23 (Maven `ai/chronon/online_2.12`).
- **Spark dependency:** `spark-sql` 3.5.3, scope `provided`. Chronon and Aerospike use 3.5.3 (`C/build.sbt#L15`, `A/project/Dependencies.scala`).
- **Java:** 17. The `ai.chronon` 0.0.115 jars need Java 17 (`A/README.md`, "Testing").
- **Collections:** the trait uses `scala.collection.Seq` (`Api.scala#L27`). Override with `collection.Seq` so that one source compiles on 2.12 and 2.13. `InMemoryKvStore` does this.
- **Futures:** write a small `CompletionStage` to `Promise` adapter. Then the code needs no `scala-java8-compat` on 2.12 and no `scala.jdk` on 2.13.
- **Artifacts:** a library jar and an assembly jar for `--online-jar`, for each Scala version. Aerospike publishes the same two artifacts (`A/README.md`, "Releasing").

## Requirements that ScyllaDB cannot meet

| Requirement | Why ScyllaDB cannot meet it | Workaround |
|---|---|---|
| Atomic replace of a dataset on bulk upload. `InMemoryKvStore` drops the dataset first (`FetcherTest.scala#L646`). | No atomic write to many partitions. `TRUNCATE` of a shared table removes all datasets. | Write each upload under a new upload id. Switch to it with one write to `batch_registry`. Keys that the new upload does not have are not visible after the switch. See "Table `batch_registry`". |
| Range scan over keys in key order, as in Bigtable or the Zipline `list` operation. | CQL orders partitions by token, not by key (docs `cql/dml/select.md`). | Not needed. The `airbnb/chronon` trait has no `list`. Day and month buckets give bounded reads. |
| Push mode: write and notify in one call (`multiPutWithNotification`). | ScyllaDB has no write-and-publish operation. | First release: keep the trait default, which throws. Later: publish to the topic after the write succeeds. Another option is CDC with the ScyllaDB CDC Source Connector. It is asynchronous. |
| Tile identity in the write request. | Not a ScyllaDB limit. The upstream `PutRequest` has no tile start (`AvroCodecFn.scala#L151-L169`). | Get the tile size from the GroupBy serving info. See "Tile size". |
| Order of writes for one tile. | Not a ScyllaDB limit. Flink writes with `unorderedWait` (`AsyncKVStoreWriter.scala#L32`). The latest write wins, even if it holds an older IR. | The next event for the tile writes a new IR. The last write of a closed tile can stay old. The Zipline stores have the same behavior. See open question 1. |
| Large stats values. Aerospike measured entries up to about 559 KiB (`A/README.md#L423`). | Rows of hundreds of kilobytes have good latency. Rows of megabytes have mediocre latency. Blobs under 1 MB are recommended (docs `reference/limits.md`). | Accept it. Stats reads are not in the feature serving path. Turn on driver LZ4 compression if needed. |
| A different TTL for each GroupBy. | TWCS needs one TTL for each table (docs `architecture/compaction/compaction-strategies.md`). | One TTL for each table type. Use a second keyspace for a second TTL. |

## Open questions

Each question has a recommended answer.

1. **Support tiled GroupBys in the first release?** Recommended: yes, with the tile size from the serving info. Document the write order limit. Aerospike does not support tiles (`A/README.md#L437`). If the tests fail, reject tiled writes with `false` and an error log.
2. **Batch replace semantics.** Decided: upload ids and `batch_registry` (atomic switch). Overwrite in place showed a mix of two uploads during an upload.
3. **Default TTLs?** Recommended: 432000 seconds for `batch`, `streaming` and `tiles`. No TTL for `metadata`, `stats` and `batch_registry`. A shorter batch TTL keeps fewer uploads on disk, but rows expire sooner if uploads stop. Document the trade-off and make the TTL a setting.
4. **Month buckets for stats?** Recommended: yes. The extra `stats_buckets` read is not in the feature serving path.
5. **Where does the code live?** This depends on issue 1 of the parent plan. Chronon builds with sbt and Bazel (`C/BUILD.bazel`, `C/WORKSPACE`). Recommended: an external sbt repo, like Aerospike.
6. **Driver application name?** Recommended: `scylladb-chronon`, and the store version as application version. Decide in [scylladb/agentic-growth#37](https://github.com/scylladb/agentic-growth/issues/37).
7. **Relocate `com.datastax.oss.driver` in the assembly jar?** It prevents a conflict with a Cassandra driver on the host. Recommended: test it in issue 4. Start with the shaded driver and no relocation.
8. **Implement push mode?** Recommended: no, not in the first release.
9. **Add a log table for `Api.logResponse`?** The Mongo quickstart writes logs to a collection. Recommended: only in the quickstart example, not in the store.
10. **Which Chronon version to compile against?** `main` has `0.0.117-SNAPSHOT` (`C/version.sbt`). 0.0.116 has a release commit (`9a14748`, 2026-11-11) but no tag and no Maven artifact. Recommended: compile against 0.0.115. Run the integration tests against `main` too.
11. **Read consistency.** `LOCAL_ONE` gives lower read latency. `LOCAL_QUORUM` gives read-your-writes with `LOCAL_QUORUM` writes. Recommended: `LOCAL_QUORUM`, like Feast. Measure both in issue 4.
12. **Registry cache time (`scylladb.batch.registry-cache-ms`)?** A longer time gives fewer registry reads. A shorter time makes a switch visible sooner. Recommended: measure in issue 4. Zipline also caches its registry (`TTLCache`, `DynamoDBKVStoreImpl.scala#L52-L60`).
13. **Bulk upload in-flight cap.** Recommended: measure in issue 4 on Docker and on ScyllaDB Cloud. Watch the serving latency during the upload.

## Upstream changes since 2026-11-25

`airbnb/chronon` commits from 2026-11-25 to 2026-12-10:

| Commit | Date | Change | Effect on the store |
|---|---|---|---|
| `cf2809b` | 2026-12-03 | TLS and mTLS for Kafka clients in GroupBy streaming | None |
| `52d7361` | 2026-12-04 | Chained streaming stores the row time of entity mutations in the value | None. The store keeps bytes as they are. Confirms that `ts` is the mutation time. |
| `7dd01fc` | 2026-12-04 | Test fix at UTC midnight | None |
| `190ed32`, `4682bd0`, `fa6f568` | 2026-12-08 | Aggregator fixes | None |

- The `KVStore` trait did not change. The last change to `Api.scala` is `c02149b` (2026-03-11).
- No new store and no new doc that lists stores. `integrate.md` and `.claude/CLAUDE.md` last changed in `0fa77c2` (2026-01-26).
- No PRs or issues about stores were opened in this period (`gh pr list` and `gh issue list` with `created:>=2026-11-25`).
- Release: the newest tag is `v0.0.115`. The newest Maven Central version is 0.0.115. The GitHub "Releases" page shows `v0.0.101` (2025-07-10) as the latest release.
- Contributing guide (`C/CONTRIBUTING.md`): open PRs from a fork. Use component tags in the PR title, for example `[Online]`. Larger features need a CHIP and a `[DISCUSS]` issue.
- Community: Slack workspace link in `C/README.md#L444`. GitHub Discussions is on. The newest discussion is from 2026-07-10.
- Related: `aerospike/aerospike-chronon` merged TLS and authentication on 2026-12-07 (`74573a4`). Version 0.0.2 is on Maven Central as `com.aerospike:aerospike-chronon_2.12` (2026-11-03).
