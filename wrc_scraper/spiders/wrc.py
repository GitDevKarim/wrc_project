"""Spider for the WRC Decisions and Determinations database.

The site's advanced-search form is ASP.NET WebForms, but its results pager
exposes the same search as plain GET query params, verified to work without
any ViewState/session:

    /en/search/?decisions=1&from=DD/MM/YYYY&to=DD/MM/YYYY&body=ID&pageNumber=N

Notes from live inspection (see ARCHITECTURE.md):
- `to` is INCLUSIVE, so a partition [start_date, end_date) queries to=end_date-1day.
- 10 results per page; total count in "Shows X to Y of Z results" (div.searchhead).
- Ref numbers (span.refNO) are not unique — old EAT multi-case decisions
  share one ref across several documents. Identifiers (h2.title case
  numbers) look unique but only empirically; the URL slug is the
  per-document unique key by construction.
- Equality Tribunal identifiers carry trailing whitespace — always .strip().
"""
import logging
import math
import re
from datetime import date, datetime, timedelta, timezone
from urllib.parse import urlparse

import scrapy
from scrapy import signals
from scrapy.spidermiddlewares.httperror import HttpError

from wrc_scraper.items import WRCDocumentItem
from wrc_scraper.structured_logs import JSONLogFormatter

# Site-internal ids for the Body search filter, mapped from checkbox values
# on the advanced-search form.
BODY_IDS = {
    "employment_appeals_tribunal": 2,
    "equality_tribunal": 1,
    "labour_court": 3,
    "workplace_relations_commission": 15376,
}

RESULTS_PER_PAGE = 10  # fixed by the site's pager

RESULTS_COUNTER_RE = re.compile(r"Shows\s+\d+\s+to\s+\d+\s+of\s+(\d+)\s+results")

# Decision files embedded inside case pages (observed: /en/eat_import/... PDFs
# linked as "Download" on pre-2012 Employment Appeals Tribunal pages).
FILE_EXT_RE = re.compile(r"\.(pdf|docx?|rtf)(?:\?|$)", re.IGNORECASE)

# File links that are site chrome, present on every page — never the decision
# document itself (cookie policy PDF, search guide PDF).
CHROME_PATHS_RE = re.compile(r"privacy-policy|publications_forms", re.IGNORECASE)


class WRCSpider(scrapy.Spider):
    name = "wrc"
    # Offsite safety net: never follow a link away from the WRC site, even if
    # a decision's text links external documents.
    allowed_domains = ["workplacerelations.ie"]

    def __init__(
        self,
        start_date: str | None = None,
        end_date: str | None = None,
        bodies: str | None = None,
        partition_date: str | None = None,
        *args,
        **kwargs,
    ):
        super().__init__(*args, **kwargs)
        if not start_date or not end_date:
            raise ValueError("start_date and end_date are required, format YYYY-MM-DD")
        self.start_date = date.fromisoformat(start_date)
        self.end_date = date.fromisoformat(end_date)  # exclusive upper bound
        if self.start_date >= self.end_date:
            raise ValueError("start_date must be before end_date")
        self.partition_date = partition_date or start_date

        requested = bodies.split(",") if bodies else list(BODY_IDS)
        unknown = set(requested) - set(BODY_IDS)
        if unknown:
            raise ValueError(f"Unknown bodies: {unknown}. Valid: {sorted(BODY_IDS)}")
        self.bodies = {name: BODY_IDS[name] for name in requested}

        # Per-(body) accounting for the run summary (requirement 10):
        # found vs successfully scraped vs skipped-unchanged vs failed.
        # One crawl covers one partition, so the partition key is implicit.
        self.run_stats = {
            name: {"found": 0, "scraped": 0, "skipped_unchanged": 0, "failed": []}
            for name in self.bodies
        }

    @classmethod
    def from_crawler(cls, crawler, *args, **kwargs):
        spider = super().from_crawler(crawler, *args, **kwargs)
        if crawler.settings.getbool("JSON_LOGGING"):
            # Swap the root handlers' formatter so every subsequent line
            # (ours and Scrapy's) renders as JSON. Done on spider_opened, not
            # here: the crawler re-applies its logging configuration after
            # spider creation, which would overwrite an earlier swap.
            crawler.signals.connect(spider._install_json_logging, signal=signals.spider_opened)
        crawler.signals.connect(spider._on_item_scraped, signal=signals.item_scraped)
        crawler.signals.connect(spider._on_item_dropped, signal=signals.item_dropped)
        crawler.signals.connect(spider._on_spider_closed, signal=signals.spider_closed)
        return spider

    # -- request construction -------------------------------------------------

    def _search_url(self, body_id: int, page: int) -> str:
        base = self.settings.get("WRC_BASE_URL")
        frm = self.start_date.strftime("%d/%m/%Y")
        # The site's `to` filter is inclusive; our end_date is exclusive so
        # adjacent partitions never fetch the same boundary day twice.
        to = (self.end_date - timedelta(days=1)).strftime("%d/%m/%Y")
        return (
            f"{base}/en/search/?decisions=1"
            f"&from={frm}&to={to}&body={body_id}&pageNumber={page}"
        )

    async def start(self):
        """Entry point of the crawl (Scrapy >= 2.13 signature).

        This spider deliberately uses neither `start_urls` nor a `parse()`
        method — the tutorial pattern they belong to assumes a STATIC list of
        URLs fetched with one default callback. Our first URLs cannot be
        static: they are computed at runtime from the CLI/orchestrator args
        (date range + bodies). So we override `start()` — the actual entry
        point that `start_urls` merely feeds in the default implementation —
        and build the page-1 search request per body ourselves. Every request
        names its callback explicitly (`parse_search_results`,
        `parse_document`, ...), so the implicit default callback `parse()`
        would be dead code. The base URL is likewise not a start_url but
        config: WRC_BASE_URL in settings (env-overridable, never fetched bare
        — the site rejects an unfiltered search anyway).
        """
        for body_name, body_id in self.bodies.items():
            yield scrapy.Request(
                self._search_url(body_id, page=1),
                callback=self.parse_search_results,
                errback=self._on_request_failed,
                meta={"body": body_name, "body_id": body_id, "page": 1},
            )

    # -- listing pages ---------------------------------------------------------

    def parse_search_results(self, response):
        body_name = response.meta["body"]
        body_id = response.meta["body_id"]
        page = response.meta["page"]

        rows = response.css("li.each-item")

        # Page 1 carries the total; schedule every remaining page at once so
        # the scheduler (not sequential next-links) drives pagination.
        if page == 1:
            total = self._total_results(response)
            self.run_stats[body_name]["found"] = total
            self.logger.info(
                "Found %d results for body=%s partition=%s",
                total, body_name, self.partition_date,
                extra={
                    "event": "listing_found",
                    "body": body_name,
                    "partition_date": self.partition_date,
                    "found": total,
                },
            )
            last_page = math.ceil(total / RESULTS_PER_PAGE)
            for later_page in range(2, last_page + 1):
                yield scrapy.Request(
                    self._search_url(body_id, page=later_page),
                    callback=self.parse_search_results,
                    errback=self._on_request_failed,
                    meta={"body": body_name, "body_id": body_id, "page": later_page},
                )

        for row in rows:
            item = self._item_from_row(row, response, body_name)
            yield scrapy.Request(
                item.doc_url,
                callback=self.parse_document,
                errback=self._on_request_failed,
                cb_kwargs={"item": item},
            )

    def _total_results(self, response) -> int:
        counter_text = " ".join(response.css("div.searchhead ::text").getall())
        match = RESULTS_COUNTER_RE.search(re.sub(r"\s+", " ", counter_text))
        if not match:
            self.logger.warning(
                "No results counter on %s — treating as 0 results", response.url
            )
            return 0
        return int(match.group(1))

    def _item_from_row(self, row, response, body_name: str) -> WRCDocumentItem:
        # The heading holds the per-document case number(s) — the task's
        # "identifier". The Ref no is a decision reference that old EAT
        # rows share across split cases, kept as extra metadata only.
        identifier = re.sub(r"\s+", " ", row.css("h2.title a::text").get() or "").strip()
        ref_no = (row.css("span.refNO::text").get() or "").strip()
        href = row.css("h2.title a::attr(href)").get()
        doc_url = response.urljoin(href)
        # URL basename without extension, e.g. "adj-00048909" — unique per doc.
        slug = href.rstrip("/").rsplit("/", 1)[-1].removesuffix(".html")
        raw_date = (row.css("span.date::text").get() or "").strip()

        return WRCDocumentItem(
            identifier=identifier,
            ref_no=ref_no,
            description=re.sub(r"\s+", " ", row.css("p.description::text").get() or "").strip(),
            published_date=self._to_iso(raw_date),
            doc_url=doc_url,
            slug=slug,
            body=body_name,
            partition_date=self.partition_date,
        )

    @staticmethod
    def _to_iso(raw: str) -> str | None:
        """Convert the site's dd/mm/yyyy to ISO yyyy-mm-dd."""
        try:
            return datetime.strptime(raw, "%d/%m/%Y").date().isoformat()
        except ValueError:
            return None

    # -- document pages ---------------------------------------------------------

    def parse_document(self, response, item: WRCDocumentItem):
        """Decide what this record's document actually is.

        Three cases, in order:
        1. The URL served a non-HTML file directly (not observed on this site,
           but cheap to handle defensively) -> store those bytes as-is.
        2. The case page embeds a link to the decision file (old EAT pages
           carry a PDF of the original decision inside div.content) -> follow
           it and store the file as-is, per the task's PDF/DOC rule.
        3. Plain HTML case page -> store the page bytes as .html.
        """
        content_type = response.headers.get(b"Content-Type", b"").decode().lower()
        if "text/html" not in content_type:
            yield self._complete_item(item, response, self._type_from_url(response.url))
            return

        # The decision file (when one exists) is linked as "Download" outside
        # the content div, so scan the whole page and drop site-chrome files.
        # Only same-host links qualify: attachments live under /en/..._import/
        # on the site itself, while an external-host file link would be a
        # document cited in the decision text — never the decision. If a real
        # attachment ever were external, we fall back to storing the page
        # HTML: benign and visible in the file_type stats, unlike silently
        # storing a cited foreign document as the decision.
        embedded = [
            url
            for url in (
                response.urljoin(href)
                for href in response.css("a::attr(href)").getall()
                if FILE_EXT_RE.search(href) and not CHROME_PATHS_RE.search(href)
            )
            # Exact host or true subdomain — a bare .endswith() would also
            # match unrelated hosts like "evilworkplacerelations.ie".
            if urlparse(url).netloc == "workplacerelations.ie"
            or urlparse(url).netloc.endswith(".workplacerelations.ie")
        ]
        if embedded:
            if len(embedded) > 1:
                self.logger.info(
                    "Multiple embedded decision files on %s — taking the first", response.url
                )
            yield scrapy.Request(
                embedded[0],
                callback=self.parse_embedded_file,
                errback=self._on_request_failed,
                cb_kwargs={"item": item},
            )
        else:
            yield self._complete_item(item, response, "html")

    def parse_embedded_file(self, response, item: WRCDocumentItem):
        yield self._complete_item(item, response, self._type_from_url(response.url))

    def _complete_item(self, item: WRCDocumentItem, response, file_type: str) -> WRCDocumentItem:
        item.file_type = file_type
        item.file_content = response.body
        item.scraped_at = datetime.now(timezone.utc).isoformat()
        self.crawler.stats.inc_value(f"wrc/file_type/{file_type}")
        return item

    @staticmethod
    def _type_from_url(url: str) -> str:
        match = FILE_EXT_RE.search(url)
        return match.group(1).lower() if match else "bin"

    # -- run accounting (requirement 10) ----------------------------------------

    def _install_json_logging(self):
        json_formatter = JSONLogFormatter()
        for handler in logging.getLogger().handlers:
            handler.setFormatter(json_formatter)
        # Pin third-party chatter to WARNING (botocore event hooks, pymongo
        # topology monitoring, ...). Must happen here, not settings.py:
        # Scrapy's configure_logging resets logger levels after settings load.
        for noisy in ("botocore", "aiobotocore", "boto3", "pymongo", "urllib3"):
            logging.getLogger(noisy).setLevel(logging.WARNING)

    def _body_of_request(self, request) -> str | None:
        """Recover which body a failed request belonged to, whichever hop it was."""
        item = request.cb_kwargs.get("item")
        if item is not None:
            return item.body
        return request.meta.get("body")

    def _on_request_failed(self, failure):
        """errback for every request: retries are exhausted, this URL is lost.

        Captures the URL and the error (HTTP status for bad responses, the
        exception name for network-level failures) — the task requires every
        unscraped record to be logged with its reason.
        """
        request = failure.request
        if failure.check(HttpError):
            error = f"HTTP {failure.value.response.status}"
        else:
            error = repr(failure.value)
        body = self._body_of_request(request) or "unknown"
        entry = {"url": request.url, "error": error}
        self.run_stats.setdefault(
            body, {"found": 0, "scraped": 0, "skipped_unchanged": 0, "failed": []}
        )["failed"].append(entry)
        self.logger.error(
            "Download failed: %s (%s)",
            request.url, error,
            extra={
                "event": "download_failed",
                "body": body,
                "partition_date": self.partition_date,
                **entry,
            },
        )

    def _on_item_scraped(self, item, response, spider):
        """Fires after the LAST pipeline stage: the item was stored+committed."""
        self.run_stats[item.body]["scraped"] += 1

    def _on_item_dropped(self, item, response, exception, spider):
        """Fires on DropItem — for us that means 'unchanged, skipped' (dedup)."""
        self.run_stats[item.body]["skipped_unchanged"] += 1

    def _on_spider_closed(self, spider, reason):
        """Guaranteed to fire exactly once at the true end of the run."""
        totals = {"found": 0, "scraped": 0, "skipped_unchanged": 0, "failed": 0}
        bodies_summary = {}
        for body, s in self.run_stats.items():
            bodies_summary[body] = {
                "found": s["found"],
                "scraped": s["scraped"],
                "skipped_unchanged": s["skipped_unchanged"],
                "failed_count": len(s["failed"]),
                "failures": s["failed"],
            }
            totals["found"] += s["found"]
            totals["scraped"] += s["scraped"]
            totals["skipped_unchanged"] += s["skipped_unchanged"]
            totals["failed"] += len(s["failed"])
        self.logger.info(
            "Run summary: %(scraped)d scraped, %(skipped_unchanged)d unchanged, "
            "%(failed)d failed of %(found)d found",
            totals,
            extra={
                "event": "run_summary",
                "partition_date": self.partition_date,
                "finish_reason": reason,
                "totals": totals,
                "bodies": bodies_summary,
            },
        )
