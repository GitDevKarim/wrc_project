"""Dagster definitions: monthly-partitioned scrape -> transform pipeline.

Dagster's asset model fits this pipeline naturally: "scraped documents for
month M" and "transformed documents for month M" are data artifacts with a
dependency between them, not just tasks in a sequence. Monthly partitioning
via MonthlyPartitionsDefinition gives per-month materialization tracking,
retries, and backfills natively — a failed month is a visibly red cell in
the UI, re-runnable with one click, instead of a date range reconstructed
from logs.

The assets are thin wrappers. The scrape asset invokes Scrapy as a
SUBPROCESS on purpose: Twisted's reactor cannot be restarted within one
process, so an in-process CrawlerProcess would crash the second partition
materialized by the same worker. A subprocess gives each partition a fresh
reactor, plus clean isolation of exit status.

Run the UI:      dagster dev -f orchestration/definitions.py
Materialize one: dagster asset materialize -f orchestration/definitions.py \
                     --select scraped_documents --partition 2024-01-01
"""
import json
import os
import subprocess
import sys
from datetime import date, datetime, timezone
from pathlib import Path

from dagster import (
    AssetExecutionContext,
    Definitions,
    MaterializeResult,
    MetadataValue,
    MonthlyPartitionsDefinition,
    asset,
)

PROJECT_ROOT = Path(__file__).resolve().parents[1]

# Earliest data on the site: Equality Tribunal decisions since 1996.
monthly_partitions = MonthlyPartitionsDefinition(
    start_date=os.environ.get("WRC_PARTITIONS_START", "1996-01-01"),
)


def _next_month(d: date) -> date:
    return date(d.year + (d.month == 12), d.month % 12 + 1, 1)



def _extract_run_summary(log_output: str) -> dict | None:
    """Pull the spider's run_summary JSON event out of its log stream."""
    for line in reversed(log_output.splitlines()):
        if '"event": "run_summary"' in line:
            try:
                return json.loads(line[line.index("{"):])
            except (ValueError, json.JSONDecodeError):
                return None
    return None


@asset(partitions_def=monthly_partitions, group_name="wrc")
def scraped_documents(context: AssetExecutionContext) -> MaterializeResult:
    """One month of WRC decisions: files in the landing zone + metadata in Mongo.

    The partition key (e.g. "2024-01-01") is a label; this wrapper derives
    the actual [start, end) range from it and passes both to the spider,
    which stays orchestration-agnostic.
    """
    start = date.fromisoformat(context.partition_key)
    end = _next_month(start)

    # One JSON log file per run: the durable, auditable record of the crawl
    # (every listing_found / download_failed / run_summary event). The path
    # is attached to the materialization metadata below.
    log_dir = PROJECT_ROOT / "logs"
    log_dir.mkdir(exist_ok=True)
    timestamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    log_file = log_dir / f"scrape_{context.partition_key}_{timestamp}.jsonl"

    cmd = [
        sys.executable, "-m", "scrapy", "crawl", "wrc",
        "-a", f"start_date={start.isoformat()}",
        "-a", f"end_date={end.isoformat()}",
        "-a", f"partition_date={context.partition_key}",
        "-s", f"LOG_FILE={log_file}",
    ]
    # Optional restriction to specific bodies (comma-separated env var) —
    # mainly for development/testing; production scrapes all four.
    bodies = os.environ.get("WRC_BODIES")
    if bodies:
        cmd += ["-a", f"bodies={bodies}"]

    context.log.info("Running: %s", " ".join(cmd))
    result = subprocess.run(
        cmd, cwd=PROJECT_ROOT, capture_output=True, text=True, encoding="utf-8"
    )
    if result.returncode != 0:
        context.log.error(result.stderr[-4000:])
        raise RuntimeError(
            f"Scrapy crawl failed for partition {context.partition_key} "
            f"(exit {result.returncode})"
        )

    # The spider's JSON run_summary (from the run's log file) becomes
    # Dagster metadata: per-partition scraped/skipped/failed counts in the UI.
    log_text = log_file.read_text(encoding="utf-8") if log_file.exists() else ""
    summary = _extract_run_summary(log_text)
    metadata = {"log_file": str(log_file)}
    if summary and "totals" in summary:
        metadata.update(summary["totals"])
        # Per-body breakdown (found/scraped/skipped/failed each) as a JSON
        # metadata entry — expandable in the materialization details.
        metadata["by_body"] = MetadataValue.json(summary.get("bodies") or {})
        for entry in (summary.get("bodies") or {}).values():
            for failure in entry.get("failures", []):
                context.log.warning("Failed download: %s (%s)", failure["url"], failure["error"])
    context.log.info("Scrape complete for %s: %s", context.partition_key, metadata)
    return MaterializeResult(metadata=metadata)


@asset(partitions_def=monthly_partitions, group_name="wrc", deps=[scraped_documents])
def transformed_documents(context: AssetExecutionContext) -> MaterializeResult:
    """One month of cleaned documents in the processed zone (see transform/).

    Depends on scraped_documents with partition-precise mapping: March's
    transform runs only after March's scrape has materialized.
    """
    from transform.runner import run_transformation

    start = date.fromisoformat(context.partition_key)
    end = _next_month(start)
    stats = run_transformation(start_date=start.isoformat(), end_date=end.isoformat())
    context.log.info("Transformation complete for %s: %s", context.partition_key, stats)
    return MaterializeResult(metadata=stats)


defs = Definitions(assets=[scraped_documents, transformed_documents])
