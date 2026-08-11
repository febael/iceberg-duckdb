#!/usr/bin/env python3
"""Bring up just the catalog side of the PoC stack (MinIO + Postgres + Polaris
+ the catalog entity), reusing run.py's own verified setup functions rather
than reimplementing the OAuth/Management-API dance.

Deliberately does NOT start Flink or the replay producers: verifying
compactorV2's Iceberg sync and its `oneshot-s3` mode needs a real catalog with
real tables, not a 2h15m CDC replay.
"""
import importlib.util
import sys

spec = importlib.util.spec_from_file_location("runpoc", "run.py")
poc = importlib.util.module_from_spec(spec)
spec.loader.exec_module(poc)

poc.run_polaris_bootstrap()
poc.compose("up", "-d", "polaris")
poc.wait_for_tcp("localhost", 8181, 90, "Polaris")

cfg = poc.load_env_file()
poc.ensure_polaris_catalog(cfg)
poc.ensure_metrics_grant(cfg)

print("CATALOG_READY",
      cfg.get("POLARIS_CATALOG_NAME", "poc_catalog"),
      cfg.get("TENANT_APP_KEY", "hesabimstb"))
