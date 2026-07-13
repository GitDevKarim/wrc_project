"""Structured JSON logging (task requirement 10).

Two cooperating classes:

- JSONLogFormatter: a stdlib logging.Formatter that renders every log record
  as one JSON object per line. Contextual fields passed via `extra=` (body,
  partition_date, event, url, ...) are included automatically, so callers
  write `logger.info("msg", extra={...})` and get queryable JSON for free.
  Installed onto Scrapy's already-configured handlers at spider start (when
  JSON_LOGGING is enabled), so Scrapy's own log lines become JSON too.

- QuietDropLogFormatter: Scrapy's LogFormatter decides how framework events
  are rendered. The default `dropped()` dumps the ENTIRE item — including
  raw document bytes — into the log for every DropItem. Ours logs the reason
  only; the dedup skip message already names the slug.
"""
import json
import logging
from datetime import datetime, timezone

from scrapy import logformatter

# logging.LogRecord attributes that are plumbing, not user context. Anything
# NOT in this set arrived via `extra=` and is included in the JSON output.
_STANDARD_RECORD_KEYS = {
    "name", "msg", "args", "levelname", "levelno", "pathname", "filename",
    "module", "exc_info", "exc_text", "stack_info", "lineno", "funcName",
    "created", "msecs", "relativeCreated", "thread", "threadName",
    "processName", "process", "taskName", "message", "asctime",
    # Scrapy attaches the live spider object to many records; its repr is
    # noise in JSON and the logger name already identifies the spider.
    "spider", "crawler",
}


class JSONLogFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        entry = {
            "timestamp": datetime.fromtimestamp(
                record.created, tz=timezone.utc
            ).isoformat(),
            "level": record.levelname,
            "logger": record.name,
            "message": record.getMessage(),
        }
        for key, value in record.__dict__.items():
            if key not in _STANDARD_RECORD_KEYS and not key.startswith("_"):
                entry[key] = value
        if record.exc_info and record.exc_info[0] is not None:
            entry["exception"] = self.formatException(record.exc_info)
        return json.dumps(entry, default=str)


class QuietDropLogFormatter(logformatter.LogFormatter):
    def dropped(self, item, exception, response, spider):
        return {
            "level": logging.INFO,
            "msg": "Dropped: %(exception)s",
            "args": {"exception": exception},
        }
