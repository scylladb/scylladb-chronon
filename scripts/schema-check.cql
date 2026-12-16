-- Runs every CREATE and every query pattern from docs/data-model.md.
-- Single-node Docker: data center "datacenter1", replication factor 1.
-- Run: docker exec -i <container> cqlsh < scripts/schema-check.cql
-- A statement that needs ALLOW FILTERING fails with InvalidRequest.
-- "batch" is a reserved CQL word. Quote the table name in each statement.

CREATE KEYSPACE IF NOT EXISTS chronon
  WITH replication = {'class': 'NetworkTopologyStrategy', 'datacenter1': 1};

CREATE TABLE IF NOT EXISTS chronon.metadata (
  dataset     text,
  key_bytes   blob,
  ts_millis   bigint,
  value_bytes blob,
  PRIMARY KEY ((dataset, key_bytes))
) WITH compaction = {'class': 'IncrementalCompactionStrategy'};

CREATE TABLE IF NOT EXISTS chronon."batch" (
  dataset     text,
  upload_id   bigint,
  key_bytes   blob,
  ts_millis   bigint,
  value_bytes blob,
  PRIMARY KEY ((dataset, upload_id, key_bytes))
) WITH default_time_to_live = 432000
  AND compaction = {'class': 'IncrementalCompactionStrategy'};

CREATE TABLE IF NOT EXISTS chronon.batch_registry (
  dataset           text PRIMARY KEY,
  upload_id         bigint,
  serving_info_ts   bigint,
  serving_info      blob
) WITH compaction = {'class': 'IncrementalCompactionStrategy'};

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

-- metadata
INSERT INTO chronon.metadata (dataset, key_bytes, ts_millis, value_bytes) VALUES ('ZIPLINE_METADATA', 0x6a6f696e73, 1765843200000, 0x7b7d);
SELECT ts_millis, value_bytes FROM chronon.metadata WHERE dataset = 'ZIPLINE_METADATA' AND key_bytes = 0x6a6f696e73;

-- batch_registry
INSERT INTO chronon.batch_registry (dataset, upload_id, serving_info_ts, serving_info) VALUES ('GB_BATCH', 1765843200000, 1765929600000, 0x7b7d);
UPDATE chronon.batch_registry SET serving_info_ts = 1765929600000, serving_info = 0x7b7d WHERE dataset = 'GB_BATCH';
SELECT serving_info_ts, serving_info FROM chronon.batch_registry WHERE dataset = 'GB_BATCH';
SELECT upload_id FROM chronon.batch_registry WHERE dataset = 'GB_BATCH';

-- batch
INSERT INTO chronon."batch" (dataset, upload_id, key_bytes, ts_millis, value_bytes) VALUES ('GB_BATCH', 1765843200000, 0x01, 1765929600000, 0x02);
SELECT ts_millis, value_bytes FROM chronon."batch" WHERE dataset = 'GB_BATCH' AND upload_id = 1765843200000 AND key_bytes = 0x01;

-- streaming
INSERT INTO chronon.streaming (dataset, key_bytes, day_bucket, ts_millis, value_digest, value_bytes) VALUES ('GB_STREAMING', 0x01, 20438, 1765843200001, 0x00112233445566778899aabbccddeeff, 0x02);
SELECT ts_millis, value_bytes FROM chronon.streaming WHERE dataset = 'GB_STREAMING' AND key_bytes = 0x01 AND day_bucket = 20438 AND ts_millis >= 1765843200000;
SELECT ts_millis, value_bytes FROM chronon.streaming WHERE dataset = 'GB_STREAMING' AND key_bytes = 0x01 AND day_bucket = 20438;

-- tiles
INSERT INTO chronon.tiles (dataset, key_bytes, day_bucket, tile_start, ts_millis, value_bytes) VALUES ('GB_STREAMING', 0x01, 20438, 1765843200000, 1765843200001, 0x02);
SELECT ts_millis, value_bytes FROM chronon.tiles WHERE dataset = 'GB_STREAMING' AND key_bytes = 0x01 AND day_bucket = 20438 AND tile_start >= 1765843200000;

-- stats and stats_buckets
INSERT INTO chronon.stats (dataset, key_bytes, month_bucket, ts_millis, value_bytes) VALUES ('CHRONON_STATS_BATCH', 0x01, 671, 1765843200000, 0x02);
INSERT INTO chronon.stats_buckets (dataset, key_bytes, month_bucket) VALUES ('CHRONON_STATS_BATCH', 0x01, 671);
SELECT month_bucket FROM chronon.stats_buckets WHERE dataset = 'CHRONON_STATS_BATCH' AND key_bytes = 0x01 AND month_bucket >= 671;
SELECT month_bucket FROM chronon.stats_buckets WHERE dataset = 'CHRONON_STATS_BATCH' AND key_bytes = 0x01;
SELECT ts_millis, value_bytes FROM chronon.stats WHERE dataset = 'CHRONON_STATS_BATCH' AND key_bytes = 0x01 AND month_bucket = 671 AND ts_millis >= 1765843200000;
