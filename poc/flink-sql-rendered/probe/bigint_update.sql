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
SET 'execution.runtime-mode' = 'streaming';
SET 'execution.checkpointing.interval' = '5s';
SET 'pipeline.name' = 'probe-bigint-update';

INSERT INTO probe_bigint
  VALUES ('u1',1,'CHANGED1@x.com',CAST(MOD(1,6) AS BIGINT)),
         ('u2',2,'CHANGED2@x.com',CAST(MOD(2,6) AS BIGINT)),
         ('u3',3,'CHANGED3@x.com',CAST(MOD(3,6) AS BIGINT));
