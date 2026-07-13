# WRC Scraping Pipeline

Scrapy-based pipeline that scrapes decisions and determinations from
[Workplace Relations](https://www.workplacerelations.ie/en/search/),
metadata into MongoDB, documents into MinIO object storage, orchestrated
with Dagster on monthly partitions, with an idempotent rerun model and
structured JSON logging. Design rationale: [ARCHITECTURE.md](ARCHITECTURE.md).

```
wrc_scraper/         Scrapy project: spider, item pipelines, settings, JSON logging
transform/           landing zone -> processed zone transformation (plain Python)
orchestration/       Dagster assets + monthly partitions
docker-compose.yml   MongoDB + MinIO
requirements.txt     pinned dependencies (Python 3.12)
```

## Prerequisites

- Docker (with Compose)
- Python 3.12 (a virtualenv is created below; [uv](https://docs.astral.sh/uv/) works too if preferred)

## Setup

```bash
# 1. Configuration, copy the template and fill in values (any local secrets work)
cp .env.example .env          # Windows: copy .env.example .env

# 2. Storage containers (MongoDB :27017, MinIO :9000 API / :9001 console)
docker compose up -d

# 3. Python environment (activate it, then everything below is platform-neutral)
python -m venv .venv
source .venv/bin/activate     # Windows: .venv\Scripts\activate
pip install -r requirements.txt
```

Buckets, collections, and indexes are created automatically on first run,
no manual initialization.

## Running

### Via Dagster (recommended)

```bash
dagster dev -f orchestration/definitions.py     # UI at http://localhost:3000
```

In the UI: **Assets** → select `scraped_documents` + `transformed_documents`
→ **Materialize** → pick a partition (e.g. `2024-01-01` = January 2024).
The scrape runs first, the transformation follows automatically (dependency
handling). Materialization metadata shows per-run counts
(`found / scraped / skipped_unchanged / failed`, per-body breakdown under
`by_body`) and the path to the run's JSON log file.

Backfills: select a partition *range* in the UI and materialize, each month
is tracked independently.

> `dagster dev` uses ephemeral run storage; set `DAGSTER_HOME` to persist
> run history across restarts.

### Via CLI (no orchestrator)

```bash
# Scrape one partition (dates ISO, end date exclusive)
scrapy crawl wrc -a start_date=2024-01-01 -a end_date=2024-02-01
# optional extra arg to restrict bodies: -a bodies=labour_court,workplace_relations_commission

# Transform that range (landing zone -> processed zone)
python -m transform.runner 2024-01-01 2024-02-01
```

## Verifying results

- **MongoDB** (`mongodb://<user>:<pass>@localhost:27017/?authSource=admin`,
  e.g. in Compass): database `wrc_data`, collections `landing_metadata` and
  `processed_metadata`, both keyed by a unique index on `slug`.
- **MinIO console** at <http://localhost:9001>: bucket `landing-zone`
  (raw files, keyed `body/partition_date/slug.ext`) and `processed-zone`
  (transformed files, flat `slug.ext`).
- **JSON logs** in `logs/scrape_<partition>_<timestamp>.jsonl` for
  Dagster-launched runs (CLI runs log to the console): one JSON event per
  line, `listing_found`, `download_failed` (URL + error), and a final
  `run_summary` with found/scraped/skipped/failed totals per body.

Idempotency check: materialize the same partition twice, the second run
reports everything as `skipped_unchanged`, re-uploads nothing, and creates
no duplicate records.

## Metadata schema (landing zone)

| Field | Meaning |
|---|---|
| `identifier` | case number(s) from the listing heading, e.g. `ADJ-00048909`, `UD1501/2008`. The site's "title" element contains the identifier, there is no separate title field, so none is stored. |
| `ref_no` | decision reference. **Not unique**: old EAT decisions share one ref across several documents, it is the only field grouping them. |
| `slug` | URL basename, unique per document, the dedup/upsert key. |
| `description` | parties, e.g. `Muzammal Abbas v Royal Thai Cuisine Limited` |
| `published_date` | decision date (ISO) |
| `doc_url` | the decision page |
| `body` | one of the four bodies (employment_appeals_tribunal, equality_tribunal, labour_court, workplace_relations_commission) |
| `partition_date` | partition the record was scraped under (ISO, first of month) |
| `file_type` / `file_hash` / `blob_path` | document format, SHA-256 fingerprint, object-storage path. Most records are `html` (the decision page); pre-2012 EAT case pages embed a PDF of the original sealed decision, which is downloaded as-is per the task's PDF rule, hence `pdf` records in older ranges. |
| `is_update` | false = first sighting, true = known document whose content changed |
| `scraped_at` | UTC timestamp |

Processed records additionally carry `transformed_at` and point at the
processed bucket with a recomputed hash.

## Configuration

Everything is environment-driven via `.env` (see `.env.example` for the
full annotated list): connection strings, bucket/collection names,
concurrency and AutoThrottle bounds, retry attempts, partition start. Useful toggles: `JSON_LOGGING=false` for human-readable console logs
during development; `WRC_BODIES=labour_court` to restrict a Dagster-launched
scrape to specific bodies; `LOG_LEVEL=DEBUG` when debugging.
