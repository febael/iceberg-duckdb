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

USE CATALOG polaris_catalog;
USE hesabimstb;
DROP TABLE IF EXISTS probe_bigint;

CREATE TABLE probe_bigint (
  user_id     STRING,
  slot        BIGINT,
  email       STRING,
  slot_bucket BIGINT,
  PRIMARY KEY (user_id, slot_bucket) NOT ENFORCED
) PARTITIONED BY (slot_bucket) WITH (
  'format-version' = '2',
  'write.upsert.enabled' = 'true',
  'write.distribution-mode' = 'hash'
);

SET 'execution.runtime-mode' = 'streaming';
SET 'execution.checkpointing.interval' = '5s';
SET 'pipeline.name' = 'probe-bigint';

INSERT INTO probe_bigint
  VALUES ('u1',1,'a@x.com',CAST(MOD(1,6) AS BIGINT)),('u2',2,'b@x.com',CAST(MOD(2,6) AS BIGINT)),
         ('u3',3,'c@x.com',CAST(MOD(3,6) AS BIGINT)),('u4',4,'d@x.com',CAST(MOD(4,6) AS BIGINT)),
         ('u5',5,'e@x.com',CAST(MOD(5,6) AS BIGINT)),('u6',6,'f@x.com',CAST(MOD(6,6) AS BIGINT));
