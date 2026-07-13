"""Scrapy settings for the wrc_scraper project.

Every tunable value is sourced from environment variables (loaded from .env if
present) with sensible local-dev defaults — no hardcoded connection strings or
scraping parameters. See .env.example for the full list.
"""
import os

from dotenv import load_dotenv

load_dotenv()

BOT_NAME = "wrc_scraper"

SPIDER_MODULES = ["wrc_scraper.spiders"]
NEWSPIDER_MODULE = "wrc_scraper.spiders"

ADDONS = {}

# The decision pages live under lowercase /en/cases/..., which robots.txt does
# not disallow (its entries are the capitalized legacy paths, and robots
# matching is case-sensitive) — so the crawl is compliant with this enabled.
ROBOTSTXT_OBEY = True

# Asyncio reactor: required for asyncio-native clients (Motor, aioboto3) used
# in the item pipelines. Default since Scrapy 2.13, pinned explicitly anyway.
TWISTED_REACTOR = "twisted.internet.asyncioreactor.AsyncioSelectorReactor"

# --- Target site ---
WRC_BASE_URL = os.environ.get("WRC_BASE_URL", "https://www.workplacerelations.ie")

# --- Structured logging ---
# JSON_LOGGING=true renders every log line as a JSON object (requirement 10).
# Set false for human-readable console output during development.
JSON_LOGGING = os.environ.get("JSON_LOGGING", "true").lower() == "true"
# INFO by default: DEBUG adds a line per request/DB roundtrip and drowns the
# structured events. Override via env when actually debugging.
LOG_LEVEL = os.environ.get("LOG_LEVEL", "INFO")
# NOTE: third-party logger silencing lives in the spider's spider_opened
# hook (_install_json_logging), not here — Scrapy's configure_logging resets
# logger levels AFTER this module is imported, wiping anything set earlier.
# Scrapy's default LogFormatter dumps the whole item (raw bytes included)
# for every DropItem; ours logs the drop reason only.
LOG_FORMATTER = "wrc_scraper.structured_logs.QuietDropLogFormatter"

# --- Concurrency and throttling (see ARCHITECTURE.md) ---
CONCURRENT_REQUESTS_PER_DOMAIN = int(os.environ.get("CONCURRENT_REQUESTS_PER_DOMAIN", 8))
DOWNLOAD_DELAY = float(os.environ.get("DOWNLOAD_DELAY", 0.5))

AUTOTHROTTLE_ENABLED = os.environ.get("AUTOTHROTTLE_ENABLED", "true").lower() == "true"
AUTOTHROTTLE_START_DELAY = float(os.environ.get("AUTOTHROTTLE_START_DELAY", 1.0))
AUTOTHROTTLE_MAX_DELAY = float(os.environ.get("AUTOTHROTTLE_MAX_DELAY", 60.0))
AUTOTHROTTLE_TARGET_CONCURRENCY = float(os.environ.get("AUTOTHROTTLE_TARGET_CONCURRENCY", 1.0))

# Scrapy does not validate this itself: a DOWNLOAD_DELAY floor above the
# AUTOTHROTTLE_MAX_DELAY ceiling silently pins the delay and disables
# AutoThrottle's adaptiveness. Fail fast at startup instead.
assert DOWNLOAD_DELAY <= AUTOTHROTTLE_MAX_DELAY, (
    f"DOWNLOAD_DELAY ({DOWNLOAD_DELAY}) must not exceed "
    f"AUTOTHROTTLE_MAX_DELAY ({AUTOTHROTTLE_MAX_DELAY})"
)

# --- Retry ---
RETRY_TIMES = int(os.environ.get("RETRY_TIMES", 3))

# --- MongoDB ---
MONGO_URI = os.environ.get("MONGO_URI", "mongodb://localhost:27017")
MONGO_DATABASE = os.environ.get("MONGO_DATABASE", "wrc_data")
MONGO_LANDING_COLLECTION = os.environ.get("MONGO_LANDING_COLLECTION", "landing_metadata")

# --- MinIO / S3 ---
MINIO_ENDPOINT = os.environ.get("MINIO_ENDPOINT", "http://localhost:9000")
MINIO_ACCESS_KEY = os.environ.get("MINIO_ACCESS_KEY")
MINIO_SECRET_KEY = os.environ.get("MINIO_SECRET_KEY")
MINIO_LANDING_BUCKET = os.environ.get("MINIO_LANDING_BUCKET", "landing-zone")

# Item pipelines, lowest number runs first: hash → (dedup → storage → mongo
# as they are implemented).
ITEM_PIPELINES = {
    "wrc_scraper.pipelines.HashPipeline": 100,
    "wrc_scraper.pipelines.DedupPipeline": 200,
    "wrc_scraper.pipelines.StoragePipeline": 300,
    "wrc_scraper.pipelines.MongoPipeline": 400,
}

FEED_EXPORT_ENCODING = "utf-8"
