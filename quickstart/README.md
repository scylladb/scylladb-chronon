# Quickstart: Chronon with ScyllaDB

This quickstart runs the [Chronon quickstart](https://chronon.ai/getting_started/Tutorial.html) with ScyllaDB as the online store, in place of MongoDB. It uses Chronon 0.0.115 and the sample data, GroupBys and Joins from the Chronon repository.

## Requirements

- Docker with Docker Compose v2.
- About 4 GB of free memory.
- Free host ports 9000 and 4040.
- Internet access for the first build. The build downloads about 2 GB of images and jars.

## Run it

```bash
cd quickstart
docker compose up -d --build --wait   # Build the images and start the containers.
./demo.sh                             # Run all Chronon steps and fetch features.
docker compose down -v                # Stop and remove the containers.
```

The first build takes some minutes. Then `docker compose up` takes about 30 s and `demo.sh` takes about 2 minutes.

## Containers

| Service | Image | What it does |
|---|---|---|
| `scylladb` | `scylladb/scylla:2026.4.2` | The online store. One node in developer mode, 1 CPU, 1 GB of memory. Data center: `datacenter1`. |
| `chronon` | Built from `Dockerfile`, target `chronon` | Spark 3.5.3 and Java 17, the `chronon-ai` Python package (`compile.py`, `run.py`), the Chronon driver jars, the sample repo in `/srv/chronon` and the store jar. At start, it loads the sample CSV files into Hive tables. |
| `feature-service` | Built from `Dockerfile`, target `feature-service` | The Chronon HTTP feature service (`ai.chronon:service_2.12:0.0.115`) with the store jar. It reads features from ScyllaDB. Port 9000. |

The `jar` stage of the `Dockerfile` builds the store jar from the source in this repository with sbt. You do not need Java or sbt on the host.

Chronon 0.0.115 publishes its Spark jars for Spark 3.1. The store needs Java 17, and Spark 3.1 does not support Java 17. Thus the quickstart runs Chronon on Spark 3.5.3. The quickstart steps work on this setup. Other Chronon jobs were not tested on it.

## What `demo.sh` does

1. Compiles `joins/quickstart/training_set.py` and its GroupBys to Thrift JSON in `production/`.
2. Backfills the join `quickstart/training_set.v2` with Spark. This is the training data. The script shows 3 rows for user 5.
3. Uploads the GroupBy `quickstart/purchases.v1`. `run.py --mode upload` writes the table `default.quickstart_purchases_v1_upload`. Then `Spark2ScyllaDBLoader` writes that table to ScyllaDB.
4. Does step 3 for the GroupBy `quickstart/returns.v1`.
5. Uploads the join metadata to ScyllaDB with `run.py --mode metadata-upload`.
6. Fetches the join for users 5 and 7 from the feature service with `curl`.
7. Fetches the GroupBy `quickstart/purchases.v1` for user 5.
8. Shows the rows in ScyllaDB with `cqlsh`.

Output of step 6, shortened:

```json
{
  "results": [
    {
      "status": "Success",
      "entityKeys": { "user_id": "5" },
      "features": {
        "quickstart_purchases_v1_purchase_price_count_30d": 5,
        "quickstart_purchases_v1_purchase_price_sum_14d": 145,
        "quickstart_purchases_v1_purchase_price_sum_30d": 1253,
        "quickstart_purchases_v1_purchase_price_last10": [76, 69, 367, 466, 275],
        "quickstart_returns_v1_refund_amt_sum_30d": 1269,
        "quickstart_returns_v1_refund_amt_last2": [178, 115],
        ...
      }
    },
    ...
  ]
}
```

The backfill in step 2 gives the same values for user 5: `purchase_sum_14d` 145 and `refund_sum_30d` 1269. The online values come from ScyllaDB. The offline values come from Spark.

Some features are `null`. The sample data ends on 2023-12-01. A 3-day window has no events for these users.

## Run the steps by hand

Open a shell in the `chronon` container:

```bash
docker compose exec chronon bash
```

The container sets these environment variables:

| Variable | Value |
|---|---|
| `CHRONON_ONLINE_JAR` | `/opt/chronon/jars/scylladb-chronon-assembly.jar` |
| `CHRONON_ONLINE_CLASS` | `com.scylladb.chronon.ScyllaDBApi` |
| `CHRONON_ONLINE_ARGS` | `-Zscylladb.contact-points=scylladb:9042 -Zscylladb.local-dc=datacenter1 -Zscylladb.replication=datacenter1:1` |
| `CHRONON_DRIVER_JAR` | `/opt/chronon/jars/spark_uber.jar`, for Spark jobs |
| `CHRONON_EMBEDDED_JAR` | `/opt/chronon/jars/spark_embedded.jar`, for `metadata-upload` and `fetch` |

`run.py` reads `CHRONON_ONLINE_JAR`, `CHRONON_ONLINE_CLASS` and `CHRONON_ONLINE_ARGS`. You do not have to type them.

Run these commands in the container:

```bash
# Compile.
compile.py --conf=joins/quickstart/training_set.py --yes

# Backfill the training data and look at it.
run.py --mode backfill --conf production/joins/quickstart/training_set.v2 --ds 2023-12-01
spark-sql -e "SELECT * FROM default.quickstart_training_set_v2 LIMIT 5"

# Compute the upload table of a GroupBy, then load it into ScyllaDB.
run.py --mode upload --conf production/group_bys/quickstart/purchases.v1 --ds 2023-12-01
spark-submit \
  --driver-java-options -Ddatastax-java-driver.advanced.netty.daemon=true \
  --jars $CHRONON_DRIVER_JAR \
  --class com.scylladb.chronon.Spark2ScyllaDBLoader $CHRONON_ONLINE_JAR \
  --table-name default.quickstart_purchases_v1_upload --end-ds 2023-12-01 \
  $CHRONON_ONLINE_ARGS

# Do the same for quickstart/returns.v1. Then upload the join metadata.
run.py --mode metadata-upload --conf production/joins/quickstart/training_set.v2 --chronon-jar $CHRONON_EMBEDDED_JAR

# Fetch with the Chronon CLI. This starts a JVM, so it takes about 10 s.
run.py --mode fetch --type join --name quickstart/training_set.v2 -k '{"user_id":"5"}' --chronon-jar $CHRONON_EMBEDDED_JAR
```

Notes:

- Spark does not have the Chronon classes. Give the Chronon jar to the loader with `--jars`.
- The `-D` option makes the driver threads daemon threads. Without it, `spark-submit` does not exit after the load.
- `metadata-upload` and `fetch` do not use `spark-submit`. They need the Chronon jar that includes Spark: `--chronon-jar $CHRONON_EMBEDDED_JAR`.

Fetch from the feature service on the host:

```bash
curl -X POST 'http://localhost:9000/v1/features/join/quickstart%2Ftraining_set.v2' \
  -H 'Content-Type: application/json' -d '[{"user_id": "5"}, {"user_id": "7"}]'
curl -X POST 'http://localhost:9000/v1/features/groupby/quickstart%2Fpurchases.v1' \
  -H 'Content-Type: application/json' -d '[{"user_id": "5"}]'
```

The service also has `GET /ping` and `GET /config`. The feature service configuration is in `conf/feature-service.json`.

## Look at the data in ScyllaDB

```bash
docker compose exec scylladb cqlsh
```

```sql
DESCRIBE KEYSPACE chronon;
SELECT dataset, upload_id, serving_info_ts FROM chronon.batch_registry;
SELECT dataset, upload_id, key_bytes, ts_millis FROM chronon."batch" LIMIT 5;
SELECT dataset, blobAsText(key_bytes) AS key, ts_millis FROM chronon.metadata;
```

- `batch_registry` has one row for each GroupBy. The row points to the current upload.
- `"batch"` has the feature rows. Keys and values are Avro bytes. Quote the table name: `BATCH` is a CQL keyword.
- `metadata` has the join configuration that `metadata-upload` wrote.

The schema is in [docs/data-model.md](../docs/data-model.md).

## User interfaces

There is no Chronon UI and no ScyllaDB UI in this quickstart.

- The feature service is an HTTP JSON API on port 9000. It has no web pages.
- The Spark UI is on http://localhost:4040 only while a Spark job runs in the `chronon` container. It stops when the job stops.
- `cqlsh` and `spark-sql` are command-line tools.

## Streaming

This quickstart does not run streaming jobs. The Chronon quickstart also does not run them. A streaming job needs a Kafka producer and a `StreamDecoder` for the event format. The quickstart has neither.

The GroupBy `quickstart/returns.v1` has a Kafka topic. Thus each fetch also reads its `_STREAMING` dataset from the `streaming` table. That table is empty, so the fetch uses the batch values only.

## Troubleshooting

- Each step of `demo.sh` writes a log file to `/tmp/quickstart-logs/` in the `chronon` container. Read one with `docker compose exec chronon cat /tmp/quickstart-logs/backfill.log`.
- The feature service logs `PortUnreachableException` for port 8125. The service sends StatsD metrics, and the quickstart has no StatsD server. You can ignore these warnings.
- At start, the feature service logs `Thread blocked` warnings. The store connects to ScyllaDB and checks the schema on the Vert.x event loop. The warnings stop when the service starts.
- The service caches the current upload of each GroupBy for 30 s (`scylladb.batch.registry-cache-ms`). After a new load, the service can return the old upload for up to 30 s.
