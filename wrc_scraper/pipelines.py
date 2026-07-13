"""Item pipelines: Hash -> Dedup -> Storage -> Mongo (chained by priority).

Each stage does one job (single responsibility): HashPipeline fingerprints
content, DedupPipeline decides whether the item should continue, the storage
and Mongo stages persist it. Stages use Scrapy >= 2.17 signatures
(process_item without the deprecated spider argument).
"""
import hashlib
import re

import aioboto3
import motor.motor_asyncio
from itemadapter import ItemAdapter
from scrapy import signals
from scrapy.exceptions import DropItem
from scrapy.utils.defer import deferred_from_coro


# HTML comments are volatile on this site: every fresh render embeds
# <!-- Elapsed time: 0.2656306 --> (verified by double-fetching the same
# page: identical bytes except this comment). Hashing raw bytes would make
# every rerun see every HTML document as "changed", silently defeating the
# skip-unchanged requirement — so the fingerprint is computed over a
# comment-stripped form. Comments are non-rendered by definition, so no
# decision content can affect or be affected by this.
HTML_COMMENT_RE = re.compile(rb"<!--.*?-->", re.DOTALL)


class HashPipeline:
    """Compute the SHA-256 fingerprint of the downloaded document.

    The hash answers "has this document's content changed since we last saw
    it?" — the second half of the idempotency design (the slug answers "have
    we seen this document before?"). SHA-256: stdlib, negligible cost next to
    network I/O, and the boring defensible default (see ARCHITECTURE.md).

    For HTML documents the fingerprint is computed over a normalized form
    with HTML comments stripped (see HTML_COMMENT_RE above) — the stored
    landing-zone file remains the exact raw bytes. PDFs/DOCs hash raw.
    """

    def process_item(self, item):
        adapter = ItemAdapter(item)
        content = adapter.get("file_content")
        if not content:
            # A record without bytes can't be stored or hashed; drop loudly.
            # DropItem short-circuits the chain — later stages never see it —
            # and fires the item_dropped signal (picked up by run stats).
            raise DropItem(f"No file content for {adapter.get('slug')} ({adapter.get('doc_url')})")
        hashable = content
        if adapter.get("file_type") == "html":
            hashable = HTML_COMMENT_RE.sub(b"", content)
        adapter["file_hash"] = hashlib.sha256(hashable).hexdigest()
        return item


class DedupPipeline:
    """Decide whether this item continues to the storage stages.

    Two-level idempotency check against the landing collection:
    - slug not found            -> new document, continue (is_update=False)
    - slug found, same hash     -> unchanged, DropItem (no wasted writes)
    - slug found, hash differs  -> genuine content change, continue
                                   (is_update=True)

    Keyed on `slug`, not `identifier`: the slug (URL basename) is unique by
    construction — one URL is one document — while identifier uniqueness is
    only empirical (looks unique in our samples, unverifiable short of
    scraping all ~62k records; and the related ref_no is provably shared
    across old EAT multi-case documents). Primary keys get the structural
    guarantee, not the observed pattern. A unique index on slug enforces
    this at the database level and makes the lookup an index hit.
    """

    def __init__(self, mongo_uri: str, mongo_db: str, collection_name: str):
        self.mongo_uri = mongo_uri
        self.mongo_db = mongo_db
        self.collection_name = collection_name

    @classmethod
    def from_crawler(cls, crawler):
        s = crawler.settings
        return cls(
            mongo_uri=s.get("MONGO_URI"),
            mongo_db=s.get("MONGO_DATABASE"),
            collection_name=s.get("MONGO_LANDING_COLLECTION"),
        )

    def open_spider(self):
        self.client = motor.motor_asyncio.AsyncIOMotorClient(self.mongo_uri)
        self.collection = self.client[self.mongo_db][self.collection_name]
        # Motor calls are awaitable only, so the index is ensured lazily on
        # the first process_item rather than in this sync lifecycle hook.
        self._index_ensured = False

    def close_spider(self):
        self.client.close()

    async def process_item(self, item):
        if not self._index_ensured:
            await self.collection.create_index("slug", unique=True)
            self._index_ensured = True

        adapter = ItemAdapter(item)
        existing = await self.collection.find_one(
            {"slug": adapter["slug"]}, {"file_hash": 1}
        )
        if existing and existing.get("file_hash") == adapter["file_hash"]:
            raise DropItem(f"Unchanged document, skipping: {adapter['slug']}")
        adapter["is_update"] = existing is not None
        return item


class StoragePipeline:
    """Upload the document bytes to object storage (MinIO, S3-compatible).

    Runs BEFORE MongoPipeline on purpose: write the data first, the pointer
    last. If the run dies between the two stages we leave an orphan file
    (healed by the next run's overwrite of the same deterministic key), never
    a metadata record pointing at a file that doesn't exist — that ghost
    would survive reruns forever, because the hash comparison would keep
    skipping the "unchanged" record (see ARCHITECTURE.md).

    One S3 client for the whole crawl. aioboto3 clients are async context
    managers and Scrapy's open/close_spider hooks are sync, so the client is
    entered lazily on the first item and exited via the spider_closed signal
    (whose handlers Scrapy awaits, unlike close_spider's return value).
    """

    def __init__(self, endpoint_url, access_key, secret_key, bucket):
        self.endpoint_url = endpoint_url
        self.access_key = access_key
        self.secret_key = secret_key
        self.bucket = bucket
        self._client_cm = None
        self._s3 = None

    @classmethod
    def from_crawler(cls, crawler):
        s = crawler.settings
        pipeline = cls(
            endpoint_url=s.get("MINIO_ENDPOINT"),
            access_key=s.get("MINIO_ACCESS_KEY"),
            secret_key=s.get("MINIO_SECRET_KEY"),
            bucket=s.get("MINIO_LANDING_BUCKET"),
        )
        crawler.signals.connect(pipeline._spider_closed, signal=signals.spider_closed)
        return pipeline

    def open_spider(self):
        self.session = aioboto3.Session()

    def _spider_closed(self):
        if self._client_cm is not None:
            return deferred_from_coro(self._client_cm.__aexit__(None, None, None))

    async def _get_client(self):
        if self._s3 is None:
            self._client_cm = self.session.client(
                "s3",
                endpoint_url=self.endpoint_url,
                aws_access_key_id=self.access_key,
                aws_secret_access_key=self.secret_key,
            )
            self._s3 = await self._client_cm.__aenter__()
            # Ensure the landing bucket exists (idempotent, once per crawl).
            try:
                await self._s3.create_bucket(Bucket=self.bucket)
            except (
                self._s3.exceptions.BucketAlreadyOwnedByYou,
                self._s3.exceptions.BucketAlreadyExists,
            ):
                pass
        return self._s3

    async def process_item(self, item):
        adapter = ItemAdapter(item)
        s3 = await self._get_client()
        key = (
            f"{adapter['body']}/{adapter['partition_date']}/"
            f"{adapter['slug']}.{adapter['file_type']}"
        )
        await s3.put_object(Bucket=self.bucket, Key=key, Body=adapter["file_content"])
        adapter["blob_path"] = f"{self.bucket}/{key}"
        return item


class MongoPipeline:
    """Upsert the metadata record — the commit point of the whole chain.

    Runs LAST: only after the file is durably in object storage does the
    record that points at it get written (data first, pointer last). The
    upsert key is the slug (unique index, created by DedupPipeline); reruns
    update in place instead of duplicating.

    The raw document bytes are deliberately NOT stored here: file_content is
    stripped before the write. The bytes live in object storage (that's what
    it's for); duplicating them into Mongo would bloat every record and risk
    the 16MB document cap on large PDFs. Mongo stores the pointer
    (blob_path) and the fingerprint (file_hash).
    """

    def __init__(self, mongo_uri: str, mongo_db: str, collection_name: str):
        self.mongo_uri = mongo_uri
        self.mongo_db = mongo_db
        self.collection_name = collection_name

    @classmethod
    def from_crawler(cls, crawler):
        s = crawler.settings
        return cls(
            mongo_uri=s.get("MONGO_URI"),
            mongo_db=s.get("MONGO_DATABASE"),
            collection_name=s.get("MONGO_LANDING_COLLECTION"),
        )

    def open_spider(self):
        self.client = motor.motor_asyncio.AsyncIOMotorClient(self.mongo_uri)
        self.collection = self.client[self.mongo_db][self.collection_name]

    def close_spider(self):
        self.client.close()

    async def process_item(self, item):
        record = ItemAdapter(item).asdict()
        record.pop("file_content", None)  # bytes belong in object storage only
        await self.collection.update_one(
            {"slug": record["slug"]},
            {"$set": record},
            upsert=True,
        )
        return item
