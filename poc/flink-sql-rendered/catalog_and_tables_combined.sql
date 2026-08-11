-- ==== 01_create_catalog.sql ====
-- Registers Polaris as a Flink catalog speaking the Iceberg REST protocol.
-- Safe to re-run (Flink SQL client just errors "catalog already exists" if so).

CREATE CATALOG polaris_catalog WITH (
  'type'                = 'iceberg',
  'catalog-type'        = 'rest',
  'uri'                 = 'http://polaris:8181/api/catalog',
  'credential'          = 'root:changeme',            -- POLARIS_PRINCIPAL_CLIENT_ID:SECRET, see .env
  -- Both explicit only to silence warnings (Iceberg REST client otherwise
  -- infers/defaults these and warns the auto-behavior will be removed later,
  -- see apache/iceberg#10537 and java-tools/IcebergCatalogFactory.java).
  'rest.auth.type'      = 'oauth2',
  'oauth2-server-uri'   = 'http://polaris:8181/api/catalog/v1/oauth/tokens',
  'warehouse'           = 'poc_catalog',               -- POLARIS_CATALOG_NAME
  'scope'               = 'PRINCIPAL_ROLE:ALL',
  'io-impl'             = 'org.apache.iceberg.aws.s3.S3FileIO',
  's3.endpoint'         = 'http://minio:9000',
  's3.path-style-access'= 'true',
  'client.region'       = 'us-east-1'
);

USE CATALOG polaris_catalog;
CREATE DATABASE IF NOT EXISTS hesabimstb COMMENT 'tenant: hesabimstb (PoC)';
USE hesabimstb;

-- ==== 02_create_tables.sql ====
-- Iceberg table DDL for the hesabimstb tenant.
-- Column selection mirrors benchmark/SPEC.md §10.4's manifest.json (promoted
-- prf.* keys + a JSON catch-all for the long tail) rather than inventing a
-- new schema from scratch.

USE CATALOG polaris_catalog;
USE hesabimstb;

CREATE TABLE IF NOT EXISTS users (
  user_id       STRING,
  cdt           TIMESTAMP(3),
  udt           TIMESTAMP(3),
  slot          BIGINT,
  exid          STRING,
  ld            STRING,
  prf_rgn       STRING,          -- promoted: prf.rgn (81.7% coverage per SPEC.md)
  prf_po        STRING,          -- promoted: prf.po
  prf_pe        BIGINT,          -- promoted: prf.pe
  prf_extra     STRING,          -- remaining prf.* keys, raw JSON
  email         STRING,
  msisdn        STRING,
  wp_number     STRING,
  source_captured_at TIMESTAMP(3),  -- envelope capturedAt, for freshness-lag measurement
  -- Partition key: slot % USERS_SLOT_PARTITION_COUNT. Materialized as a real
  -- column because Flink SQL cannot express a partition TRANSFORM at all (see
  -- the `events` note at the bottom of this file), so `bucket(N, slot)` hidden
  -- partitioning isn't available here.
  --
  -- Computed in 04_cdc_ingest_users.sql and BootstrapIceberg.cleanUserDoc(),
  -- both from USERS_SLOT_PARTITION_COUNT in .env -- deliberately ONE source of
  -- truth, because if the cold load and the CDC job ever disagreed on N the same
  -- user would land in two different buckets, the upsert key
  -- (user_id, slot_bucket) would stop matching, and the table would silently
  -- accumulate DUPLICATE rows rather than upserting.
  -- BIGINT, NOT INT, and this is load-bearing rather than stylistic.
  --
  -- A 32-bit partition column that is also part of the equality-delete key
  -- makes the table UNREADABLE by DuckDB:
  --     INTERNAL Error: Expected vector of type INT32, but found vector of
  --                     type INT64        (in ApplyEqualityDeletes)
  -- DuckDB reconstructs an identity-partition column's value as a 64-bit
  -- constant from metadata while reading the delete file's copy at the
  -- column's declared width, so a declared int32 mismatches and the whole
  -- database handle is invalidated.
  --
  -- Proved, not inferred: scripts/probe_bucket_partition.sh builds two
  -- otherwise-identical 6-row upsert tables differing only in this type. INT
  -- crashes; BIGINT returns count_star() = 6. Do not narrow this back.
  slot_bucket   BIGINT,
  -- (user_id, slot_bucket), not just (user_id): Flink's Iceberg sink requires
  -- every partition column to be part of the equality/primary-key fields when
  -- write.upsert.enabled=true -- identical constraint to `installations`'
  -- (iid, plt) below, and identically safe to widen here, because `slot` is
  -- assigned once per user and never reused (slots are strictly incremental),
  -- so a given user_id's slot_bucket is immutable. Widening the key therefore
  -- doesn't change what counts as "the same row".
  PRIMARY KEY (user_id, slot_bucket) NOT ENFORCED
) PARTITIONED BY (slot_bucket) WITH (
  'format-version'        = '2',
  'write.upsert.enabled'  = 'true',
  'write.target-file-size-bytes' = '536870912',   -- 512 MB -- bumped from 128 MB;
                                                    -- this is a target for compaction's
                                                    -- output, not a cap on streaming
                                                    -- checkpoint writes (those stay
                                                    -- small regardless -- see the
                                                    -- distribution-mode note below and
                                                    -- ARCHITECTURE.md's "Known limitations")
  'write.parquet.compression-codec' = 'snappy',
  -- Now partitioned, so this matters here for exactly the reason it matters on
  -- `installations`: without it (the unqualified default is effectively 'none')
  -- each checkpoint fans out into one small file per writer subtask per
  -- partition. That is documented as "the number one cause of small file
  -- problems", and it is what made `installations` fragment ~9x worse than
  -- `users` at a comparable row count before it was set there.
  'write.distribution-mode' = 'hash',
  -- Records the N that this table's data was actually bucketed with, so that
  -- changing USERS_SLOT_PARTITION_COUNT without a re-bootstrap fails loudly
  -- instead of silently duplicating rows -- run.py's verify_users_partitioned()
  -- compares .env against this. Substituted by run.py from the same .env value
  -- BootstrapIceberg and 04_cdc_ingest_users.sql use.
  'netmera.users.slot-partition-count' = '6',
  --
  -- Matches EnsureEventsTable.java's `events` table (Java-created, not this
  -- file) -- frequent 60s-interval commits pile up metadata.json versions
  -- fast; without this, metadata bloat accumulates independently of data-file
  -- compaction and nothing currently cleans it up.
  'write.metadata.delete-after-commit.enabled' = 'true',
  'write.metadata.previous-versions-max' = '100'
);

-- Why `users` is partitioned by slot % N, and why N=6
-- ---------------------------------------------------
-- It was unpartitioned, which made it a single compaction unit covering the
-- whole table: no way to shrink a commit's scope, and every equality delete
-- applied to every older data file in the table. Partitioning shrinks both.
--
-- N = ceil(user_count / 15,000,000), because ~15M rows is about one 512MB target
-- file at the observed ~39 compressed bytes/row. 77M users -> 6 partitions of
-- ~12.8M rows / ~500MB each, comfortably inside compaction's 384MB..921MB
-- "leave alone" band, so partitions can actually converge. Below ~15M users set
-- N=1: a lone partition under the size floor has nothing to merge with, so
-- compaction leaves it alone instead of rewriting it forever.
--
-- MODULO, not a range (truncate/floor). This was arrived at the hard way. `slot`
-- is not a dense 1..N user ordinal -- measured over 400k sampled documents it is
-- always present, never null, never negative, but ranges 1,038..633,397,712,
-- i.e. sparse across ~633M values for ~77M users and skewed ~27x between the
-- lightest and heaviest fixed-width range. Two attempts at a range width (4M,
-- then 15M) were both wrong because they reasoned from slot's *description*
-- ("incremental, never reused") rather than its measured distribution, and each
-- put every partition below the 384MB floor where nothing converges. Because
-- slot is incremental, slot % N distributes users perfectly evenly regardless of
-- sparsity or skew, and needs no per-tenant measurement at all.
--
-- The trade accepted: every partition stays equally hot (a range scheme would
-- let older partitions quiet down), and changing N re-buckets every existing
-- user. Judged worth it -- re-partitioning is ~8.5min of rewrite at the measured
-- ~150k rows/sec and N only moves every 15M new users, while the locality a
-- range buys is thin anyway (newest range ~31% of updates, others ~14% each, so
-- nothing truly goes quiet either way).
--
-- `slot` is immutable -- it never appears in the CDC stream's updatedFields
-- across 250k user events -- which is what makes it safe inside the upsert key.
--
-- CHANGING N REQUIRES A FULL RE-BOOTSTRAP. It is recorded below as a table
-- property, and run.py refuses to start if .env disagrees with it, because the
-- failure mode is silent row duplication rather than an error.
--
-- NOT `bucket(N, slot)`: hashing deliberately destroys the locality that makes
-- the first two properties above work. And not `truncate(slot, N)` hidden
-- partitioning either -- that is what this *should* be, but Flink SQL has no
-- partition-transform syntax (see the `events` note at the bottom of this
-- file), so the range id is materialized as the real INT column `slot_bucket`
-- and identity-partitioned. Side benefit: the value then appears in file paths
-- as `slot_bucket=3/`, which is what makes scripts/dirtiness.sql work.

CREATE TABLE IF NOT EXISTS installations (
  iid           STRING,
  user_id       STRING,
  cdt           TIMESTAMP(3),
  udt           TIMESTAMP(3),
  tkn           STRING,
  -- BIGINT, not TINYINT, for the same reason `users.slot_bucket` is BIGINT:
  -- TINYINT maps to Iceberg int32, and a 32-bit partition column that is also
  -- in the equality-delete key makes the table unreadable by DuckDB
  -- ("Expected vector of type INT32, but found vector of type INT64" inside
  -- ApplyEqualityDeletes). That is why every DuckDB scan of `installations`
  -- has failed for the entire life of this PoC, including the users-join query
  -- -- it was never a join problem. Widening is lossless: the observed domain
  -- is 9 small platform codes, and the extra bytes vanish under encoding.
  plt           BIGINT,           -- platform: partition key. NOT the 0/1/2/-1 assumed in SPEC.md --
                                   -- real traffic shows at least 9 distinct values (1,2,5,6,7,10,12,13,14),
                                   -- confirmed against user_events.json. Iceberg partitioning doesn't
                                   -- require a fixed enum, so no DDL change needed -- just don't assume
                                   -- 3-4 partitions when reasoning about file/partition counts.
  is_installed  BOOLEAN,
  is_registered BOOLEAN,
  la            BIGINT,           -- NOTE: SPEC.md manifest flags this as "string, pending confirmation";
                                   -- observed as int in the live change stream -- see ARCHITECTURE.md §6
  dm            STRING,
  mnf           STRING,
  carrier       STRING,           -- fullDocument.op (mobile carrier) -- NOT the CDC envelope's op field, see gotcha in ARCHITECTURE.md §6
  ov            STRING,
  av            STRING,
  source_captured_at TIMESTAMP(3),
  -- (iid, plt), not just (iid): Flink's Iceberg sink requires every
  -- partition column to be part of the equality/primary-key fields when
  -- write.upsert.enabled=true -- otherwise an upsert's delete-then-insert
  -- can't find the old row if it ever lived in a different partition value
  -- (org.apache.iceberg.flink.sink.FlinkSink.Builder's own Javadoc: "the
  -- partition fields should be a subset of equality fields, otherwise the
  -- old row that located in partition-A could not be deleted by the new
  -- row that located in partition-B"). Confirmed against the real
  -- FlinkSink/IcebergSink source: `PRIMARY KEY (iid) NOT ENFORCED` alone
  -- threw "In UPSERT mode, source column 'plt' of partition field
  -- '...plt: identity...', should be included in equality fields" the
  -- first time 05_cdc_ingest_installations.sql actually ran. Safe to widen
  -- here: `plt` is fixed at install time for a given `iid` in this domain
  -- (an installation doesn't change platform), so this doesn't change what
  -- counts as "the same row", only satisfies the connector's constraint.
  PRIMARY KEY (iid, plt) NOT ENFORCED
) PARTITIONED BY (plt) WITH (
  'format-version'        = '2',
  'write.upsert.enabled'  = 'true',
  'write.target-file-size-bytes' = '536870912',   -- 512 MB, same as `users` above
  'write.parquet.compression-codec' = 'snappy',
  -- Missing this is almost certainly *why* this table fragmented ~9x worse
  -- than `users` at a similar row count (13,661 files vs. 1,525, confirmed
  -- via iceberg_metadata() -- see project history): "write.distribution-mode
  -- = none on partitioned tables is the number one cause of small file
  -- problems" (unqualified default without this set is effectively 'none').
  -- Hash-distributes Flink's parallel writer subtasks by the partition key
  -- (plt) so each checkpoint doesn't fan out into one small file per
  -- subtask per partition. `events` (EnsureEventsTable.java, Java-created,
  -- also partitioned) already sets this -- this table just never matched
  -- it since it's created through this file instead.
  'write.distribution-mode' = 'hash',
  'write.metadata.delete-after-commit.enabled' = 'true',
  'write.metadata.previous-versions-max' = '100'
);

-- Events: append-only (one row per SDK event occurrence, no update/delete
-- semantics -- unlike users/installations there's nothing to upsert here).
--
-- NOT created here. Partitioning strategy -- see ARCHITECTURE.md §2a for
-- full history -- needs (day(ts), ecode) hidden partitioning, which Flink's
-- Iceberg DDL cannot express: there's no partition-transform syntax
-- (`days(ts)` is not a real Flink function; it only ever worked in Iceberg's
-- own PARTITIONED BY parser, e.g. Spark SQL) and no computed-column support
-- for Iceberg tables at all ("Iceberg supports hidden partitioning but Flink
-- doesn't support partitioning by a function on columns" --
-- iceberg.apache.org/docs/latest/flink-ddl/#partitioned-by). `users` (no
-- partitioning) and `installations` (identity partition on the real column
-- `plt`) don't hit this; `events` is the only table that needs a transform.
--
-- Created instead by java-tools' EnsureEventsTable (run via the
-- `ensure-events-table` one-off service in docker-compose.yml, see run.py's
-- register_catalog_and_tables()) directly through Iceberg's core Java API,
-- which has no such limitation. Flink's 06_ingest_events.sql then INSERTs
-- into it completely normally -- an engine doesn't need to have created a
-- table to write into it.

