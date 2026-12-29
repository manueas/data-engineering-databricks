# Databricks notebook source
"""00 - Preflight & Ops bootstrap: catalog, schemas, UC Volume, Secrets, and HTTPS checks."""

import sys
from pathlib import Path

_REPO_ROOT = Path.cwd() if (Path.cwd() / "src").exists() else Path.cwd().parent
if str(_REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(_REPO_ROOT))

# COMMAND ----------

from notebooks._common import (  # noqa: E402
    build_runtime_context,
    get_dbutils,
    get_spark,
    register_common_widgets,
    set_task_value,
)
from src.core.http_client import ResilientHTTPClient  # noqa: E402
from src.core.logger import get_logger  # noqa: E402
from src.extractors.base import find_latest_valid_snapshot  # noqa: E402

spark = get_spark()
dbutils = globals().get("dbutils") or get_dbutils(spark)
register_common_widgets(dbutils)
settings, obs, ops_writer = build_runtime_context(_REPO_ROOT, dbutils=dbutils, spark=spark)
logger = get_logger("notebook.00_preflight_ops", run_id=settings.run_id)

# COMMAND ----------

if settings.catalog != "workspace":
    spark.sql(
        f"CREATE CATALOG IF NOT EXISTS {settings.catalog} "
        "COMMENT 'Gov-BR Financas Publicas e Macro Lakehouse'"
    )

for schema_name in (
    settings.schema_landing,
    settings.schema_bronze,
    settings.schema_silver,
    settings.schema_gold,
    settings.schema_gold_staging,
    settings.schema_ops,
):
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {settings.catalog}.{schema_name}")

volume_fqn = f"{settings.catalog}.{settings.schema_landing}.{settings.landing_volume}"
spark.sql(f"CREATE VOLUME IF NOT EXISTS {volume_fqn}")

# COMMAND ----------

missing_secrets = [
    entity
    for entity in settings.entities
    if settings.api_configs[entity].auth_type != "none" and not settings.api_configs[entity].api_key
]
if missing_secrets:
    raise RuntimeError(f"Missing required API secrets for entities: {missing_secrets}")

http_client = ResilientHTTPClient()
landing_root = Path(settings.landing_base_path())
for entity in settings.entities:
    cfg = settings.api_configs[entity]
    with obs.track_step("preflight", entity):
        ok = http_client.preflight_check(cfg.base_url, timeout=min(cfg.timeout_seconds[0], 10.0))
        if not ok:
            has_snapshot = find_latest_valid_snapshot(landing_root / entity) is not None
            if cfg.allow_stale_fallback and has_snapshot:
                logger.warning(
                    f"HTTPS preflight failed for {entity}; stale fallback enabled",
                    extra={"entity": entity, "base_url": cfg.base_url},
                )
            else:
                raise RuntimeError(f"HTTPS preflight failed for {entity} ({cfg.base_url})")

ops_writer.write_layer_step_metrics([m.to_dict() for m in obs.steps])
set_task_value(dbutils, "run_id", settings.run_id)
set_task_value(dbutils, "catalog", settings.catalog)
logger.info("Preflight completed successfully", extra={"catalog": settings.catalog})
