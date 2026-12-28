from __future__ import annotations

import asyncio
import datetime
import hashlib
import itertools
import json
import logging
import xml.etree.ElementTree as ElementTree
from collections.abc import AsyncIterator, Iterable
from email.utils import parsedate_to_datetime
from html.parser import HTMLParser
from typing import Literal, NamedTuple
from urllib.parse import urldefrag, urljoin, urlparse

import aiohttp

from dank.feed_content import feed_is_excerpt
from dank.html_utils import (
    html_base_url,
    html_text,
    is_page_challenge,
    is_youtube_url,
)
from dank.media_urls import canonical_media_url
from dank.model import AssetDiscovery, RawPost
from dank.progress import Progress
from dank.scrape.http import (
    current_limiter,
    http_response,
    retry_after_seconds,
)
from dank.scrape.metrics import (
    RSS_CONCURRENCY,
    count,
    retry_sleep,
)
from dank.scrape.page_recovery import current_page_recovery
from dank.scrape.tasks import gather_tasks
from dank.scrape.types import ScrapeBatch

logger = logging.getLogger(__name__)

RATE_LIMIT_RETRIES = 3
RATE_LIMIT_BACKOFF_SECONDS = 2.0
MAX_RATE_LIMIT_DELAY_SECONDS = 30.0

RSS_MIME_HINTS = ("rss", "atom", "xml", "rdf")
ATOM_FEED_TYPE = "atom"
RSS2_FEED_TYPE = "rss2"
RSS1_FEED_TYPE = "rss1"
ATOM_NAMESPACE = "http://www.w3.org/2005/Atom"
RSS1_NAMESPACE = "http://purl.org/rss/1.0/"
RDF_NAMESPACE = "http://www.w3.org/1999/02/22-rdf-syntax-ns#"
ATOM_NAMESPACES = {"atom": ATOM_NAMESPACE}
RSS1_NAMESPACES = {
    "rss": RSS1_NAMESPACE,
    "rdf": RDF_NAMESPACE,
}

FEED_ACCEPT = [
    "application/atom+xml",
    "application/rss+xml",
    "application/xml",
    "text/xml",
]
HTML_ACCEPT = ["text/html", "application/xhtml+xml", "application/xml"]
MEDIA_SRC_ATTRS = (
    "src",
    "data-src",
    "data-lazy-src",
    "data-original",
    "data-lazy",
)


type FeedType = Literal["atom", "rss2", "rss1"]


class PageDiscovery(NamedTuple):
    domain: str
    url: str
    created_at: datetime.datetime | None
    payload: str


class FetchedText(NamedTuple):
    text: str
    url: str
    method: str = "http"
    content_type: str = "text/html"


class FeedPageDiscovery(NamedTuple):
    feed_url: str
    page: PageDiscovery
    feed_final_url: str


class FeedLink(NamedTuple):
    url: str
    feed_type: FeedType
    mime_type: str | None


class _HeadFeedLinkParser(HTMLParser):
    def __init__(self) -> None:
        super().__init__()

        self._in_head = False
        self.links: list[FeedLink] = []

    def handle_starttag(
        self,
        tag: str,
        attrs: list[tuple[str, str | None]],
    ) -> None:
        if tag == "head":
            self._in_head = True

            return

        if tag != "link" or not self._in_head:
            return

        attr_map = {key.lower(): value for key, value in attrs}
        rel = (attr_map.get("rel") or "").lower()
        type_hint = (attr_map.get("type") or "").lower()
        href = attr_map.get("href")

        if not href:
            return

        if "alternate" not in rel and "feed" not in rel:
            return

        if type_hint and not any(hint in type_hint for hint in RSS_MIME_HINTS):
            return

        feed_type = _feed_type_from_mime(type_hint)
        self.links.append(FeedLink(href, feed_type, type_hint or None))

    def handle_endtag(self, tag: str) -> None:
        if tag == "head":
            self._in_head = False


class _ParsedEntry(NamedTuple):
    url: str
    created_at: datetime.datetime | None
    payload: str


class _PageAssetParser(HTMLParser):
    def __init__(self, base_url: str) -> None:
        super().__init__()

        self._base_url = base_url
        self._assets: dict[str, str] = {}
        self._media_stack: list[str] = []

    def handle_starttag(
        self,
        tag: str,
        attrs: list[tuple[str, str | None]],
    ) -> None:
        tag = tag.lower()
        attr_map = _attrs_to_map(attrs)

        if tag == "video":
            self._media_stack.append("video")
        elif tag == "audio":
            self._media_stack.append("audio")

        if tag == "img":
            _add_asset(
                self._assets,
                self._base_url,
                _extract_media_url(attr_map),
                "image",
            )

            return

        if tag == "video":
            _add_asset(
                self._assets,
                self._base_url,
                _extract_media_url(attr_map),
                "video",
            )
            _add_asset(
                self._assets,
                self._base_url,
                attr_map.get("poster"),
                "image",
            )

            return

        if tag == "audio":
            _add_asset(
                self._assets,
                self._base_url,
                _extract_media_url(attr_map),
                "audio",
            )

            return

        if tag == "source" and self._media_stack:
            _add_asset(
                self._assets,
                self._base_url,
                _extract_media_url(attr_map),
                self._media_stack[-1],
            )

            return

        if tag == "iframe":
            src = attr_map.get("src", "")
            asset_type = "youtube" if is_youtube_url(src) else "iframe"
            _add_asset(self._assets, self._base_url, src, asset_type)

    def handle_endtag(self, tag: str) -> None:
        tag = tag.lower()

        if tag in {"video", "audio"} and self._media_stack:
            self._media_stack.pop()

    def assets(self) -> Iterable[tuple[str, str]]:
        return self._assets.items()


async def fetch_feed_links(
    domain: str,
    *,
    timeout_seconds: float = 30.0,
) -> list[FeedLink]:
    # BBC requires specific overrides for where feeds are.
    match domain.split("."):
        case (*_, "bbc", "co", "uk") | (*_, "bbc", _):
            return [
                FeedLink(
                    url=url,
                    feed_type=RSS2_FEED_TYPE,
                    mime_type="application/rss+xml",
                )
                for url in (
                    "http://feeds.bbci.co.uk/news/world/us_and_canada/rss.xml",
                    "http://feeds.bbci.co.uk/news/england/rss.xml",
                    "http://feeds.bbci.co.uk/news/northern_ireland/rss.xml",
                    "http://feeds.bbci.co.uk/news/scotland/rss.xml",
                    "http://feeds.bbci.co.uk/news/wales/rss.xml",
                )
            ]
        case _:
            pass

    # For all other domains load RSS feeds from the HTML source of the site.
    root_url = f"https://{domain}"

    async with aiohttp.ClientSession(
        timeout=aiohttp.ClientTimeout(total=timeout_seconds),
    ) as http_client:
        fetched = await _fetch_text(
            http_client, root_url, accept=["text/html"],
        )

    if fetched is None or not fetched.text:
        logger.warning("No HTML received for %s", root_url)

        return []

    return discover_feed_links(fetched.text, fetched.url)


def discover_feed_links(html: str, root_url: str) -> list[FeedLink]:
    root_url = html_base_url(html, root_url)
    parser = _HeadFeedLinkParser()
    parser.feed(html)
    links: list[FeedLink] = []
    seen: set[str] = set()

    for link in parser.links:
        absolute = urljoin(root_url, link.url)

        if absolute not in seen and not is_comment_feed(absolute):
            seen.add(absolute)
            links.append(FeedLink(absolute, link.feed_type, link.mime_type))

    return links


def is_comment_feed(url: str) -> bool:
    """WordPress advertises comment feeds alongside its article feed."""
    return urlparse(url).path.rstrip("/").endswith("/comments/feed")


def _feed_type_from_mime(type_hint: str | None) -> FeedType:
    match type_hint:
        case str() if "atom" in type_hint:
            return ATOM_FEED_TYPE
        case str() if "rdf" in type_hint:
            return RSS1_FEED_TYPE
        case _:
            return RSS2_FEED_TYPE


def parse_feed_entries(
    xml: str,
    *,
    domain: str,
    root_url: str,
) -> list[PageDiscovery]:
    if not xml:
        return []

    root = _parse_xml_root(xml)

    if root is None:
        count("parse_failures")
        logger.warning("%s: invalid RSS/Atom XML", domain)

        return []

    feed_type = _feed_type_from_root(root)

    entries: list[_ParsedEntry]
    match feed_type:
        case "atom":
            entries = _parse_atom_entries(root, root_url)
        case "rss2":
            entries = _parse_rss2_entries(root, root_url)
        case "rss1":
            entries = _parse_rss1_entries(root, root_url)
        case _:
            count("parse_failures")
            logger.warning("%s: unsupported feed root <%s>", domain, root.tag)
            entries = []

    return [
        PageDiscovery(
            domain=domain,
            url=entry.url,
            created_at=entry.created_at,
            payload=entry.payload,
        )
        for entry in entries
    ]


def _parse_xml_root(xml: str) -> ElementTree.Element | None:
    try:
        return ElementTree.fromstring(xml)
    except ElementTree.ParseError:
        return None


def _feed_type_from_root(root: ElementTree.Element) -> FeedType | None:
    match _strip_xml_namespace(root.tag).lower():
        case "feed":
            return ATOM_FEED_TYPE
        case "rss":
            return RSS2_FEED_TYPE
        case "rdf":
            return RSS1_FEED_TYPE
        case _:
            return None


def _strip_xml_namespace(tag: str) -> str:
    if "}" in tag:
        return tag.split("}", 1)[1]

    return tag


def _parse_atom_entries(
    root: ElementTree.Element,
    root_url: str,
) -> list[_ParsedEntry]:
    entries: list[_ParsedEntry] = []

    for entry in root.findall("atom:entry", ATOM_NAMESPACES):
        payload_xml = ElementTree.tostring(entry, encoding="unicode")
        url = urljoin(root_url, _atom_entry_link(entry) or "")
        created_at = _parse_datetime(
            _text(entry, "atom:published", ATOM_NAMESPACES)
            or _text(entry, "atom:updated", ATOM_NAMESPACES),
        )
        entries.append(
            _ParsedEntry(
                url=url or root_url,
                created_at=created_at,
                payload=payload_xml,
            ),
        )

    return entries


def _atom_entry_link(entry: ElementTree.Element) -> str | None:
    links = entry.findall("atom:link", ATOM_NAMESPACES)
    links.sort(
        key=lambda link: (
            (link.get("rel") or "").lower() == "alternate",
            (link.get("type") or "").lower() == "text/html",
        ),
        reverse=True,
    )

    for link in links:
        if href := link.get("href"):
            return href

    return None


def _parse_rss2_entries(
    root: ElementTree.Element,
    root_url: str,
) -> list[_ParsedEntry]:
    channel = root.find("channel")

    if channel is None:
        return []

    entries: list[_ParsedEntry] = []

    for item in channel.findall("item"):
        payload_xml = ElementTree.tostring(item, encoding="unicode")
        url = urljoin(root_url, _text(item, "link") or "")
        created_at = _parse_datetime(_text(item, "pubDate"))
        entries.append(
            _ParsedEntry(
                url=url or root_url,
                created_at=created_at,
                payload=payload_xml,
            ),
        )

    return entries


def _parse_rss1_entries(
    root: ElementTree.Element,
    root_url: str,
) -> list[_ParsedEntry]:
    entries: list[_ParsedEntry] = []

    for item in root.findall("rss:item", RSS1_NAMESPACES):
        payload_xml = ElementTree.tostring(item, encoding="unicode")
        url = urljoin(root_url, _text(item, "rss:link", RSS1_NAMESPACES) or "")
        entries.append(
            _ParsedEntry(
                url=url or root_url,
                created_at=None,
                payload=payload_xml,
            ),
        )

    return entries


def _text(
    node: ElementTree.Element,
    path: str,
    namespaces: dict[str, str] | None = None,
) -> str | None:
    child = node.find(path, namespaces or {})

    if child is None or child.text is None:
        return None

    return child.text.strip()


# These publisher feeds include the article in content:encoded. Require
# substantial multi-paragraph text before relying on it as the sole body.
FULL_ARTICLE_FEEDS = {
    "www.etsy.com": "https://www.etsy.com/codeascraft/rss",
    "thenewstack.io": "https://thenewstack.io/feed/",
}
MIN_FEED_ARTICLE_CHARS = 1200
MIN_FEED_PARAGRAPHS = 3


def _publisher_body(item: FeedPageDiscovery) -> str:
    page = item.page

    if FULL_ARTICLE_FEEDS.get(page.domain) != item.feed_final_url:
        return ""

    url = urlparse(page.url)

    if url.scheme != "https" or url.netloc != page.domain:
        return ""

    root = _parse_xml_root(page.payload)

    if root is None:
        return ""

    body = root.findtext(
        "{http://purl.org/rss/1.0/modules/content/}encoded",
    ) or ""

    if (
        body.lower().count("</p>") < MIN_FEED_PARAGRAPHS
        or len(html_text(body)) < MIN_FEED_ARTICLE_CHARS
        or is_page_challenge(body) or feed_is_excerpt(body, page.url)
    ):
        return ""

    return body


async def scrape_feed_batches(
    http_client: aiohttp.ClientSession,
    *,
    domain: str,
    feed_urls: list[str],
    batch_size: int = 50,
    concurrency: int = RSS_CONCURRENCY,
    keep_feed_on_fetch_failure: bool = False,
    max_entries_per_feed: int = 0,
) -> AsyncIterator[ScrapeBatch]:
    if not feed_urls:
        return

    page_discoveries = await fetch_feed_page_discoveries(
        http_client,
        domain=domain,
        feed_urls=feed_urls,
        concurrency=concurrency,
        max_entries_per_feed=max_entries_per_feed,
    )

    logger.info("%s: found %d article links", domain, len(page_discoveries))

    # We batch page fetches separately from feed fetches.
    for page_chunk in itertools.batched(page_discoveries, batch_size):
        feed_bodies = {
            item.page.url: body for item in page_chunk
            if (body := _publisher_body(item))
        } if keep_feed_on_fetch_failure else {}
        discoveries = [
            item.page for item in page_chunk
            if item.page.url not in feed_bodies
        ]
        page_results = await _fetch_pages(
            http_client,
            discoveries,
            concurrency=concurrency,
        )
        fetched = sum(bool(page and page.text) for _, page in page_results)
        logger.info(
            "%s: article batch fetched=%d, failed=%d, full feed bodies=%d",
            domain, fetched, len(page_results) - fetched, len(feed_bodies),
        )
        # Index by page URL so we can preserve feed URL provenance per post.
        page_fetches = {
            discovery.url: page for discovery, page in page_results
        }
        raw_posts: list[RawPost] = []
        asset_discoveries: list[AssetDiscovery] = []
        scraped_at = datetime.datetime.now(datetime.UTC)

        for feed_discovery in page_chunk:
            page = page_fetches.get(feed_discovery.page.url)

            if not (page and page.text) and not keep_feed_on_fetch_failure:
                continue

            raw_post, assets = _build_raw_post(
                feed_discovery.page,
                page,
                request_url=feed_discovery.feed_url,
                feed_final_url=feed_discovery.feed_final_url,
                feed_body=feed_bodies.get(feed_discovery.page.url, ""),
                scraped_at=scraped_at,
            )
            raw_posts.append(raw_post)
            asset_discoveries.extend(assets)

        if raw_posts or asset_discoveries:
            yield ScrapeBatch(posts=raw_posts, assets=asset_discoveries)


async def retry_feed_pages(
    http_client: aiohttp.ClientSession,
    posts: list[RawPost],
    *,
    batch_size: int = 50,
    concurrency: int = RSS_CONCURRENCY,
) -> AsyncIterator[ScrapeBatch]:
    """Refetch failed pages even when their entries have left the feeds."""
    for chunk in itertools.batched(posts, batch_size):
        pages = await _fetch_pages(
            http_client,
            [PageDiscovery(post.domain, post.url, post.post_created_at, "")
             for post in chunk],
            concurrency=concurrency,
        )
        recovered: list[RawPost] = []
        assets: list[AssetDiscovery] = []
        now = datetime.datetime.now(datetime.UTC)

        for post, (_, page) in zip(chunk, pages, strict=True):
            if not page or not page.text:
                continue

            payload: dict[str, object] = json.loads(post.payload)
            payload.update(page_html=page.text, page_final_url=page.url)
            payload.pop("page_fetch_status", None)
            payload.pop("page_fetch_method", None)

            if page.method != "http":
                payload["page_fetch_method"] = page.method

            recovered.append(post._replace(
                payload=json.dumps(payload, separators=(",", ":")),
                scraped_at=now,
            ))
            assets.extend(_extract_page_assets(
                page.text, domain=post.domain, post_id=post.post_id,
                base_url=page.url,
            ))

        logger.info(
            "Saved-page retry: recovered=%d, failed=%d", len(recovered),
            len(chunk) - len(recovered),
        )

        if recovered:
            yield ScrapeBatch(recovered, assets)


async def fetch_feed_page_discoveries(
    http_client: aiohttp.ClientSession,
    *,
    domain: str,
    feed_urls: list[str],
    concurrency: int = RSS_CONCURRENCY,
    max_entries_per_feed: int = 0,
    deduplicate_urls: bool = True,
) -> list[FeedPageDiscovery]:
    seen_urls: set[str] = set()
    semaphore = asyncio.Semaphore(concurrency)
    progress = Progress(f"Fetching feeds for {domain}", len(feed_urls))

    async def _fetch_feed(feed_url: str) -> list[FeedPageDiscovery]:
        # Feed fetches are bounded so many-feed domains do not spike traffic.
        async with semaphore:
            feed = await _fetch_text(
                http_client,
                feed_url,
                accept=FEED_ACCEPT,
            )

        progress.advance()

        if feed is None or not feed.text:
            return []

        discoveries = parse_feed_entries(
            feed.text, domain=domain, root_url=feed.url,
        )

        total = len(discoveries)

        if max_entries_per_feed:
            discoveries = sorted(
                discoveries, key=_entry_recency, reverse=True,
            )[:max_entries_per_feed]

        logger.info(
            "Feed %s: selected %d of %d entries (limit=%s)",
            feed_url, len(discoveries), total,
            max_entries_per_feed or "unlimited",
        )

        return [
            FeedPageDiscovery(feed_url, discovery, feed.url)
            for discovery in discoveries
        ]

    async with progress:
        all_discoveries = await gather_tasks(
            asyncio.create_task(_fetch_feed(feed_url))
            for feed_url in feed_urls
        )
    unique: list[FeedPageDiscovery] = []

    # Prevent duplicates from overlapping feeds from double-scraping.
    for feed_discoveries in all_discoveries:
        for feed_discovery in feed_discoveries:
            page_url = feed_discovery.page.url

            if page_url and (
                not deduplicate_urls or page_url not in seen_urls
            ):
                seen_urls.add(page_url)
                unique.append(feed_discovery)

    return unique


def _entry_recency(
    entry: PageDiscovery,
) -> tuple[bool, datetime.datetime]:
    # Dated entries come first; stable sorting preserves undated/tied order.
    date = entry.created_at or datetime.datetime.min

    if date.tzinfo is None:
        date = date.replace(tzinfo=datetime.UTC)

    return entry.created_at is not None, date


def _build_raw_post(
    discovery: PageDiscovery,
    page: FetchedText | None,
    *,
    request_url: str,
    feed_final_url: str,
    scraped_at: datetime.datetime,
    feed_body: str = "",
) -> tuple[RawPost, list[AssetDiscovery]]:
    page_html = page.text if page else ""
    page_final_url = page.url if page else None
    post_id = _hash_post_id(discovery.url)
    raw_post = RawPost(
        domain=discovery.domain,
        post_id=post_id,
        url=discovery.url,
        post_created_at=discovery.created_at,
        scraped_at=scraped_at,
        source="rss",
        request_url=request_url,
        payload=_compose_payload(
            discovery.payload, page_html,
            page_final_url=page_final_url, feed_final_url=feed_final_url,
            page_fetch_method=(
                page.method if page else "feed" if feed_body else "http"
            ),
        ),
    )
    assets = _extract_page_assets(
        page_html or feed_body,
        domain=discovery.domain,
        post_id=post_id,
        base_url=page_final_url or discovery.url,
    )

    return raw_post, assets


def _compose_payload(
    feed_xml: str, page_html: str, *,
    page_final_url: str | None, feed_final_url: str,
    page_fetch_method: str = "http",
) -> str:
    payload = {
        "feed_xml": feed_xml, "page_html": page_html,
        "feed_final_url": feed_final_url,
    }

    if page_final_url:
        payload["page_final_url"] = page_final_url

    if page_fetch_method != "http":
        payload["page_fetch_method"] = page_fetch_method

    if page_fetch_method == "feed":
        payload["page_fetch_status"] = "feed_content"
    elif not page_html:
        # Preserve the article failure alongside the retained feed entry.
        payload["page_fetch_status"] = "failed"

    return json.dumps(payload, separators=(",", ":"))


def _hash_post_id(url: str) -> str:
    return hashlib.sha256(url.encode()).hexdigest()


def _extract_page_assets(
    page_html: str,
    *,
    domain: str,
    post_id: str,
    base_url: str | None = None,
) -> list[AssetDiscovery]:
    if not page_html:
        return []

    parser = _PageAssetParser(html_base_url(
        page_html, base_url or f"https://{domain}",
    ))
    parser.feed(page_html)

    return [
        AssetDiscovery(
            source="rss",
            domain=domain,
            post_id=post_id,
            url=url,
            asset_type=asset_type,
            estimated_size_bytes=None,
            referrer_url=base_url,
        )
        for url, asset_type in parser.assets()
    ]


def _extract_media_url(attr_map: dict[str, str]) -> str:
    for key in MEDIA_SRC_ATTRS:
        value = attr_map.get(key)

        if value:
            return value

    srcset = attr_map.get("srcset") or attr_map.get("data-srcset")

    if srcset:
        first = srcset.split(",", 1)[0].strip()

        if first:
            return first.split(" ", 1)[0]

    return ""


def _add_asset(
    assets: dict[str, str],
    base_url: str,
    raw_url: str | None,
    asset_type: str,
) -> None:
    if not raw_url:
        return

    normalized = _normalize_asset_url(base_url, raw_url)

    if normalized is None:
        return

    existing = assets.get(normalized)

    if existing is None or _asset_priority(asset_type) > _asset_priority(
        existing,
    ):
        assets[normalized] = asset_type


def _normalize_asset_url(base_url: str, raw_url: str) -> str | None:
    trimmed = raw_url.strip()

    if not trimmed:
        return None

    if trimmed.startswith("data:") or trimmed.startswith("javascript:"):
        return None

    absolute = canonical_media_url(urljoin(base_url, trimmed))
    parsed = urlparse(absolute)

    if parsed.scheme not in {"http", "https"}:
        return None

    return absolute


def _asset_priority(asset_type: str) -> int:
    match asset_type:
        case "youtube":
            return 4
        case "video":
            return 3
        case "audio":
            return 3
        case "image":
            return 2
        case "iframe":
            return 1
        case _:
            return 0


def _attrs_to_map(attrs: list[tuple[str, str | None]]) -> dict[str, str]:
    return {key.lower(): (value or "") for key, value in attrs if key}


async def _fetch_pages(
    http_client: aiohttp.ClientSession,
    discoveries: list[PageDiscovery],
    *,
    concurrency: int,
) -> list[tuple[PageDiscovery, FetchedText | None]]:
    if not discoveries:
        return []

    # Fragments identify comments, but are not sent in HTTP requests.
    page_urls = list(dict.fromkeys(
        urldefrag(discovery.url).url for discovery in discoveries
    ))
    semaphore = asyncio.Semaphore(concurrency)
    progress = Progress(
        f"Fetching articles for {discoveries[0].domain}", len(page_urls),
    )

    async def _fetch(url: str) -> tuple[str, FetchedText | None]:
        async with semaphore:
            page = await _fetch_text(http_client, url, accept=HTML_ACCEPT)

        progress.advance()

        return url, page

    async with progress:
        pages = dict(await gather_tasks(
            asyncio.create_task(_fetch(url)) for url in page_urls
        ))

    # Preserve each entry's URL and payload even when its page was shared.
    return [
        (discovery, pages[urldefrag(discovery.url).url])
        for discovery in discoveries
    ]


async def _fetch_text(
    http_client: aiohttp.ClientSession,
    url: str,
    *,
    accept: list[str],
    html_only: bool = False,
) -> FetchedText | None:
    fetched = await _fetch_text_with_retries(
        http_client, url, accept=accept, html_only=html_only,
    )

    if fetched and is_page_challenge(fetched.text):
        logger.warning("Verification page returned fetching %s", url)
        fetched = await _recover_page(fetched.url)

    if fetched is None or not fetched.text:
        count("fetch_failures")

    return fetched


async def _recover_page(url: str) -> FetchedText | None:
    recovery = current_page_recovery.get()

    if recovery is not None and (page := await recovery.fetch(url)):
        return FetchedText(page.text, page.url, "browser")

    return None


async def _fetch_text_with_retries(
    http_client: aiohttp.ClientSession,
    url: str,
    *,
    accept: list[str],
    html_only: bool = False,
) -> FetchedText | None:
    if not url:
        return None

    for retry in range(RATE_LIMIT_RETRIES + 1):
        try:
            async with http_response(
                http_client, url, headers={"Accept": ", ".join(accept)},
                retry=retry,
            ) as response:
                response.raise_for_status()
                fetched = await _read_fetched_text(
                    response, html_only=html_only,
                )

                if not fetched.text:
                    logger.warning("Empty response fetching %s", url)
                elif retry:
                    logger.info(
                        "Fetched %s after %d rate-limit retries",
                        url, retry,
                    )

                return fetched
        except aiohttp.ClientResponseError as error:
            if error.status == 429:
                count("http_429")

            retry_after = (error.headers or {}).get("Retry-After")
            logger.warning(
                "HTTP %d fetching %s: %s%s",
                error.status, url, error.message,
                f"; Retry-After: {retry_after}" if retry_after else "",
            )

            if error.status != 429:
                return (
                    await _recover_page(str(error.request_info.real_url))
                    if error.status == 403 else None
                )

            if not await _wait_for_retry(url, retry, retry_after):
                return None
        except Exception as error:
            logger.warning(
                "Failed to fetch %s: %s: %s",
                url, type(error).__name__, error,
            )

            return None

    return None


async def _read_fetched_text(
    response: aiohttp.ClientResponse, *, html_only: bool,
) -> FetchedText:
    content_type = getattr(response, "content_type", "text/html")
    supported = not html_only or content_type in {
        "text/html", "application/xhtml+xml",
    }

    return FetchedText(
        await response.text() if supported else "", str(response.url),
        content_type=content_type,
    )


async def _wait_for_retry(
    url: str, retry: int, retry_after: str | None,
) -> bool:
    delay = _rate_limit_delay(url, retry, retry_after)

    if delay is None:
        return False

    # The run limiter waits before the next request, without holding a slot.
    if current_limiter.get() is None:
        await retry_sleep(delay)

    return True


def _rate_limit_delay(
    url: str,
    retry: int,
    retry_after: str | None,
) -> float | None:
    if retry >= RATE_LIMIT_RETRIES:
        logger.warning(
            "Giving up fetching %s after %d HTTP 429 retries",
            url, RATE_LIMIT_RETRIES,
        )

        return None

    delay = max(
        RATE_LIMIT_BACKOFF_SECONDS * 2 ** retry,
        retry_after_seconds(retry_after),
    )

    if delay > MAX_RATE_LIMIT_DELAY_SECONDS:
        logger.warning(
            "Skipping %s: Retry-After exceeds the %.0fs retry wait limit",
            url, MAX_RATE_LIMIT_DELAY_SECONDS,
        )

        return None

    logger.warning(
        "Retrying %s in %.1fs after HTTP 429 (retry %d/%d)",
        url, delay, retry + 1, RATE_LIMIT_RETRIES,
    )

    return delay


def _parse_datetime(value: str | None) -> datetime.datetime | None:
    if value is None:
        return None

    try:
        return datetime.datetime.fromisoformat(value)
    except ValueError:
        try:
            return parsedate_to_datetime(value)
        except (TypeError, ValueError):
            return None
