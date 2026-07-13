"""Landing zone -> processed zone transformation (task "Transformation script").

Plain Python — knows nothing about Scrapy or Dagster, so it can run from the
CLI, tests, or the Dagster asset alike:

    python -m transform.runner 2010-01-01 2010-02-01

Per record in the date range:
- pdf/doc files are copied through untouched (task rule i).
- html files are reduced to the decision content: the site's `div.content`
  container (verified as the real content element on live pages), with
  script/style tags and HTML comments removed (comments carry a volatile
  server render-timing value — see wrc_scraper/pipelines.py).
- every file is renamed to `slug.ext` — the identifier in the site's own
  URL-safe encoding. The literal `identifier.ext` is impossible for part of
  the corpus: old EAT identifiers contain slashes ("UD1501/2008"), which are
  path separators in object keys (see ARCHITECTURE.md).
- new hash computed, metadata written to a NEW collection pointing at the
  NEW bucket. The landing zone is never modified (task tip).

Config comes from the same environment variables as the scraper (.env).
Async for the same reason as the item pipelines: the work is a loop of
independent network calls (Mongo reads, object downloads/uploads), so
overlapping the I/O waits is the difference between minutes and hours at
1000x volume. A bounded semaphore keeps concurrency polite.
"""
import asyncio
import hashlib
import logging
import os
from datetime import datetime, timezone

import aioboto3
import motor.motor_asyncio
from bs4 import BeautifulSoup, Comment
from dotenv import load_dotenv

load_dotenv()

logger = logging.getLogger("wrc.transform")

MONGO_URI = os.environ.get("MONGO_URI", "mongodb://localhost:27017")
MONGO_DATABASE = os.environ.get("MONGO_DATABASE", "wrc_data")
LANDING_COLLECTION = os.environ.get("MONGO_LANDING_COLLECTION", "landing_metadata")
PROCESSED_COLLECTION = os.environ.get("MONGO_PROCESSED_COLLECTION", "processed_metadata")
MINIO_ENDPOINT = os.environ.get("MINIO_ENDPOINT", "http://localhost:9000")
MINIO_ACCESS_KEY = os.environ.get("MINIO_ACCESS_KEY")
MINIO_SECRET_KEY = os.environ.get("MINIO_SECRET_KEY")
PROCESSED_BUCKET = os.environ.get("MINIO_PROCESSED_BUCKET", "processed-zone")
TRANSFORM_CONCURRENCY = int(os.environ.get("TRANSFORM_CONCURRENCY", 8))


def clean_html(raw: bytes) -> tuple[bytes, bool]:
    """Reduce a landing-zone page to its decision content.

    Returns (cleaned bytes, content_div_found). If div.content is missing —
    never observed live, but pages change — we fall back to the stripped
    full page rather than losing the record, and report it via the flag.
    """
    soup = BeautifulSoup(raw, "html.parser")
    content = soup.find("div", class_="content")
    found = content is not None
    root = content if found else (soup.body or soup)

    for tag in root(["script", "style", "nav", "header", "footer", "iframe"]):
        tag.decompose()
    for comment in root.find_all(string=lambda t: isinstance(t, Comment)):
        comment.extract()

    title = soup.title.get_text(strip=True) if soup.title else ""
    html = (
        "<!DOCTYPE html>\n<html><head><meta charset=\"utf-8\">"
        f"<title>{title}</title></head><body>{root}</body></html>"
    )
    return html.encode("utf-8"), found


class TransformationRunner:
    def __init__(self):
        self.stats = {
            "records": 0,
            "copied_files": 0,
            "cleaned_html": 0,
            "content_div_missing": 0,
            "missing_blobs": 0,
        }

    async def run(self, start_date: str, end_date: str) -> dict:
        mongo = motor.motor_asyncio.AsyncIOMotorClient(MONGO_URI)
        db = mongo[MONGO_DATABASE]
        landing = db[LANDING_COLLECTION]
        processed = db[PROCESSED_COLLECTION]
        await processed.create_index("slug", unique=True)

        session = aioboto3.Session()
        async with session.client(
            "s3",
            endpoint_url=MINIO_ENDPOINT,
            aws_access_key_id=MINIO_ACCESS_KEY,
            aws_secret_access_key=MINIO_SECRET_KEY,
        ) as s3:
            try:
                await s3.create_bucket(Bucket=PROCESSED_BUCKET)
            except (
                s3.exceptions.BucketAlreadyOwnedByYou,
                s3.exceptions.BucketAlreadyExists,
            ):
                pass

            semaphore = asyncio.Semaphore(TRANSFORM_CONCURRENCY)
            tasks = []
            cursor = landing.find(
                {"partition_date": {"$gte": start_date, "$lt": end_date}}
            )
            async for record in cursor:
                tasks.append(self._process(record, s3, processed, semaphore))
            self.stats["records"] = len(tasks)
            await asyncio.gather(*tasks)

        mongo.close()
        logger.info("Transformation done: %s", self.stats)
        return self.stats

    async def _process(self, record, s3, processed, semaphore):
        async with semaphore:
            bucket, _, key = record["blob_path"].partition("/")
            try:
                obj = await s3.get_object(Bucket=bucket, Key=key)
                content = await obj["Body"].read()
            except s3.exceptions.NoSuchKey:
                logger.error("Blob missing for %s: %s", record["slug"], record["blob_path"])
                self.stats["missing_blobs"] += 1
                return

            if record["file_type"] == "html":
                content, div_found = clean_html(content)
                self.stats["cleaned_html"] += 1
                if not div_found:
                    logger.warning("div.content missing on %s — stored stripped full page", record["slug"])
                    self.stats["content_div_missing"] += 1
            else:
                self.stats["copied_files"] += 1  # pdf/doc: no transformation

            new_key = f"{record['slug']}.{record['file_type']}"
            await s3.put_object(Bucket=PROCESSED_BUCKET, Key=new_key, Body=content)

            new_record = {**record}
            new_record.pop("_id", None)  # let the new collection assign its own
            new_record.update(
                file_hash=hashlib.sha256(content).hexdigest(),
                blob_path=f"{PROCESSED_BUCKET}/{new_key}",
                transformed_at=datetime.now(timezone.utc).isoformat(),
            )
            await processed.update_one(
                {"slug": record["slug"]}, {"$set": new_record}, upsert=True
            )


def run_transformation(start_date: str, end_date: str) -> dict:
    """Sync entry point (used by the Dagster asset and the CLI)."""
    return asyncio.run(TransformationRunner().run(start_date, end_date))


if __name__ == "__main__":
    import sys

    logging.basicConfig(level=logging.INFO)
    if len(sys.argv) != 3:
        sys.exit("usage: python -m transform.runner <start_date> <end_date>  (ISO dates, end exclusive)")
    print(run_transformation(sys.argv[1], sys.argv[2]))
