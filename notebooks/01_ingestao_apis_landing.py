# Databricks notebook source
"""01 - Landing ingestion: extract 6 government APIs into UC Volume JSON + _manifest.json."""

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
from src.extractors.registry import build_extractor  # noqa: E402

spark = get_spark()
dbutils = globals().get("dbutils") or get_dbutils(spark)
register_common_widgets(dbutils)
settings, obs, ops_writer = build_runtime_context(_REPO_ROOT, dbutils=dbutils, spark=spark)
logger = get_logger("notebook.01_ingestao_apis_landing", run_id=settings.run_id)

# COMMAND ----------

from collections import defaultdict  # noqa: E402
from concurrent.futures import ThreadPoolExecutor, as_completed  # noqa: E402
from datetime import UTC, datetime  # noqa: E402

http_client = ResilientHTTPClient()
entities_by_domain: dict[str, list[str]] = defaultdict(list)
for entity in settings.entities:
    entities_by_domain[settings.api_configs[entity].domain].append(entity)


def _ingest_domain(domain_entities: list[str]) -> tuple[list, list[dict]]:
    domain_results = []
    domain_telemetry = []
    for entity in domain_entities:
        extractor = build_extractor(entity, settings, http_client)
        with obs.track_step("landing", entity) as tracker:
            result = extractor.run()
            tracker.rows_out = result.record_count
            domain_results.append(result)
            if result.telemetry:
                unmapped = result.telemetry.get("unmapped_status_codes") or []
                domain_telemetry.append(
                    {
                        "run_id": settings.run_id,
                        "entity": entity,
                        "is_stale_fallback": result.is_stale_fallback,
                        "pages_fetched": result.pages_fetched,
                        "record_count": result.record_count,
                        "recorded_at_utc": datetime.now(UTC).isoformat(),
                        **result.telemetry,
                        "unmapped_status_codes": ",".join(str(c) for c in unmapped),
                    }
                )
    return domain_results, domain_telemetry


results = []
telemetry_rows = []
with ThreadPoolExecutor(max_workers=max(1, min(3, len(entities_by_domain)))) as executor:
    futures = [executor.submit(_ingest_domain, ents) for ents in entities_by_domain.values()]
    for future in as_completed(futures):
        dom_res, dom_tel = future.result()
        results.extend(dom_res)
        telemetry_rows.extend(dom_tel)

ops_writer.write_layer_step_metrics([m.to_dict() for m in obs.steps])
ops_writer.write_api_call_telemetry(telemetry_rows)
set_task_value(dbutils, "landing_entities", [r.entity for r in results])
set_task_value(dbutils, "landing_total_records", sum(r.record_count for r in results))
logger.info("Landing ingestion completed", extra={"entities": len(results)})
