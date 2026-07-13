"""Item definition for a single scraped WRC decision document."""
from dataclasses import dataclass


@dataclass
class WRCDocumentItem:
    # Listing metadata
    # NOTE: the task asks for a "title" field, but the site has no title
    # distinct from the identifier (the listing's h2.title element contains
    # the identifier itself) — so we deliberately store no separate title.
    identifier: str | None = None      # h2.title text: case number(s), e.g. "ADJ-00048909",
                                       # "UD1501/2008" or "RP58/2009, MN76/2009, WT32/2009"
    ref_no: str | None = None          # span.refNO: decision reference — NOT unique, old EAT
                                       # decisions share one ref across multiple case rows
    description: str | None = None     # parties line, e.g. "Muzammal Abbas v Royal Thai Cuisine Ltd"
    published_date: str | None = None  # ISO date (converted from the site's dd/mm/yyyy)
    doc_url: str | None = None         # absolute URL of the decision page
    slug: str | None = None            # URL basename, unique per document — the dedup/upsert key
    body: str | None = None            # which of the four bodies this record belongs to
    partition_date: str | None = None  # partition this record was scraped under (ISO date)

    # Document payload (filled in parse_document)
    file_type: str | None = None       # "html" | "pdf" | "doc" | "docx"
    file_content: bytes | None = None  # raw bytes; stripped before the Mongo write
    file_hash: str | None = None       # sha256 hex digest of file_content
    blob_path: str | None = None       # object-storage path, set by StoragePipeline
    scraped_at: str | None = None      # UTC ISO timestamp
    is_update: bool | None = None      # set by DedupPipeline: False = first sighting,
                                       # True = known slug whose content changed
