from __future__ import annotations

import datetime
import math
import pathlib
import re
import tomllib
from collections.abc import Mapping
from enum import StrEnum
from typing import Any, NamedTuple, cast
from urllib.parse import parse_qs, urlsplit

from dank.age import parse_age_window
from dank.category_config import CategorySettings, parse_categories

MEDIA_DOWNLOAD_TYPES = ("image", "audio", "video")
DEFAULT_LOG_BACKUP_COUNT = 14
# X's posts are saved under x.com, but people still write its old name.
SITE_ALIASES = {"twitter.com": "x.com"}


class ConfigError(RuntimeError):
    pass


class MediaSizeLimits(NamedTuple):
    """Per-file limits in bytes that override storage.max_asset_bytes.

    None is a choice of its own, meaning no limit. A missing key has no
    opinion, so the next rule decides.
    """

    kinds: Mapping[str, int | None] = {}
    sites: Mapping[str, Mapping[str, int | None]] = {}

    def for_file(
        self, site: str, kind: str, default: int | None,
    ) -> int | None:
        """The most specific rule wins, whether it's higher or lower."""
        for rules in (self.sites.get(_site_key(site), {}), self.kinds):
            if kind in rules:
                return rules[kind]

        return default


NO_SIZE_LIMITS = MediaSizeLimits()


def _site_key(domain: str) -> str:
    site = domain.strip().lower().removeprefix("www.")

    return SITE_ALIASES.get(site, site)


class BrowserScrapeSettings(NamedTuple):
    """Collection limits and pacing for one browser-backed listing."""

    max_posts: int = 100
    max_scrolls: int = 20
    scroll_pause_seconds: float = 1.5


class XOnePasswordSettings(NamedTuple):
    username: str
    password: str


class XLoginCredentials(NamedTuple):
    username: str
    password: str

    def __repr__(self) -> str:
        return "XLoginCredentials(<redacted>)"


class EmailSettings(NamedTuple):
    host: str
    username: str
    password: str
    port: int = 993

    def __repr__(self) -> str:
        return "EmailSettings(<redacted>)"


class XConversationSettings(NamedTuple):
    enabled: bool = True
    max_posts_per_account: int = 5
    max_replies: int = 50
    max_scrolls: int = 3
    timeout_seconds: float = 30.0


class AccountScheduleSettings(NamedTuple):
    enabled: bool = True
    min_interval: datetime.timedelta = datetime.timedelta(hours=1)
    max_interval: datetime.timedelta = datetime.timedelta(hours=24)
    lookback: datetime.timedelta = datetime.timedelta(days=7)


DEFAULT_ACCOUNT_SCHEDULE = AccountScheduleSettings()


class XSettings(NamedTuple):
    scrape: BrowserScrapeSettings = BrowserScrapeSettings(max_posts=200)
    onepassword: XOnePasswordSettings | None = None
    conversation: XConversationSettings = XConversationSettings()
    homepage: bool = True
    known_overlap: int = 5
    schedule: AccountScheduleSettings | None = None
    credentials: XLoginCredentials | None = None
    email: str = ""
    imap: EmailSettings | None = None


class YouTubeOnePasswordSettings(NamedTuple):
    account: str
    username: str
    password: str
    otp: str = ""


class YouTubeSettings(NamedTuple):
    """Feed discovery is independent of optional video archiving."""

    scrape: BrowserScrapeSettings = BrowserScrapeSettings(max_posts=200)
    scrape_videos: bool = False
    include_shorts: bool = True
    include_posts: bool = True
    authenticated: bool = False
    homepage: bool = False
    playlists: bool = True
    hype: bool = True
    hype_playlists: tuple[tuple[str, str], ...] = ()
    news_tabs: tuple[str, ...] = ("top_stories", "business", "world")
    region: str = "GB"
    stall_scrolls: int = 3
    known_overlap: int = 5
    profile_dir: pathlib.Path | None = None
    onepassword: YouTubeOnePasswordSettings | None = None
    listing_workers: int = 3


class RedditCommentSort(StrEnum):
    BEST = "best"
    TOP = "top"
    NEW = "new"
    CONTROVERSIAL = "controversial"
    OLD = "old"
    QA = "qa"


class RedditSettings(NamedTuple):
    """Scrape limits and stall detection applied to each Reddit community."""

    scrape: BrowserScrapeSettings = BrowserScrapeSettings()
    stall_scrolls: int = 3
    capture_comments: bool = True
    comment_limit: int = 50
    comment_sort: RedditCommentSort = RedditCommentSort.BEST
    download_videos: bool = False
    request_interval_seconds: float = 2.0
    detail_cache_hours: float = 24.0
    collect_linked_articles: bool = False


class RedditSort(StrEnum):
    BEST = "best"
    HOT = "hot"
    NEW = "new"
    TOP = "top"
    RISING = "rising"


class RedditTimeFilter(StrEnum):
    HOUR = "hour"
    DAY = "day"
    WEEK = "week"
    MONTH = "month"
    YEAR = "year"
    ALL = "all"


class RedditSourceConfig(NamedTuple):
    """The ranking and time window used to select community posts."""

    sort: RedditSort = RedditSort.TOP
    time_filter: RedditTimeFilter = RedditTimeFilter.DAY


class HackerNewsFilter(StrEnum):
    TOP10 = "top10"
    TOP20 = "top20"
    TOP50 = "top50"
    ALL = "all"


class HackerNewsSourceConfig(NamedTuple):
    filter: HackerNewsFilter = HackerNewsFilter.TOP50


class HackerNewsSettings(NamedTuple):
    days: int = 7
    comment_limit: int | None = None
    detail_max_posts: int = 20
    detail_timeout_seconds: float | None = None


class ClickHouseSettings(NamedTuple):
    host: str
    port: int
    database: str
    username: str
    password: str
    secure: bool
    use_http: bool


class PostgresSettings(NamedTuple):
    """Connection details whose defaults match the Compose service.

    Settings hold only the password's path, so printing them can't reveal it.
    """

    host: str = "postgres"
    port: int = 5432
    database: str = "dank"
    user: str = "dank"
    # Relative to the working directory: the checkout, or /app in a container.
    password_file: pathlib.Path = pathlib.Path("postgres-password")
    # Lets a native install run without a server until a feature needs one.
    enabled: bool = True


class SourceAdapter(StrEnum):
    RSS = "rss"
    HACKER_NEWS = "hacker_news"
    X = "x"
    REDDIT = "reddit"
    YOUTUBE = "youtube"


class SourceAdapterConfig(NamedTuple):
    kind: SourceAdapter
    feed_urls: tuple[str, ...] = ()


def default_source_adapter(domain: str) -> SourceAdapter:
    return {
        "news.ycombinator.com": SourceAdapter.HACKER_NEWS,
        "x.com": SourceAdapter.X,
        "reddit.com": SourceAdapter.REDDIT,
        "youtube.com": SourceAdapter.YOUTUBE,
    }.get(domain, SourceAdapter.RSS)


class SourceConfig(NamedTuple):
    domain: str
    accounts: tuple[str, ...]
    feed_urls: tuple[str, ...] = ()
    tags: tuple[str, ...] = ()
    reddit: RedditSourceConfig | None = None
    hacker_news: HackerNewsSourceConfig | None = None
    adapters: tuple[SourceAdapterConfig, ...] = ()

    @property
    def collection_adapters(self) -> tuple[SourceAdapterConfig, ...]:
        return self.adapters or (SourceAdapterConfig(
            default_source_adapter(self.domain), self.feed_urls,
        ),)


class BrowserSettings(NamedTuple):
    executable_path: pathlib.Path | None
    connection_timeout: float | None
    connection_max_tries: int | None


class LoggingSettings(NamedTuple):
    file_path: pathlib.Path
    level: str
    backup_count: int = DEFAULT_LOG_BACKUP_COUNT


class ScrapeSettings(NamedTuple):
    source_concurrency: int = 4
    http_concurrency: int = 16
    http_per_host: int = 2
    media_concurrency: int = 4
    queue_batches: int = 2


class Settings(NamedTuple):
    clickhouse: ClickHouseSettings
    x: XSettings
    data_dir: pathlib.Path
    max_asset_bytes: int | None
    feed_staleness_days: int
    sources: tuple[SourceConfig, ...]
    browser: BrowserSettings
    logging: LoggingSettings
    keep_feed_on_fetch_failure: bool = False
    max_entries_per_feed: int = 0
    scrape: ScrapeSettings = ScrapeSettings()
    media_download_types: tuple[str, ...] = MEDIA_DOWNLOAD_TYPES
    media_size_limits: MediaSizeLimits = MediaSizeLimits()
    reddit: RedditSettings = RedditSettings()
    youtube: YouTubeSettings = YouTubeSettings()
    hacker_news: HackerNewsSettings = HackerNewsSettings()
    postgres: PostgresSettings = PostgresSettings()
    categories: CategorySettings = CategorySettings()
    # Whether sources come from Postgres instead of `sources` above. One or
    # the other, never both; see docs/features/sources.md.
    sources_in_database: bool = False
    account_schedule: AccountScheduleSettings = DEFAULT_ACCOUNT_SCHEDULE
    ignored_toml_sources: bool = False

    @property
    def reddit_profile_dir(self) -> pathlib.Path:
        return self.data_dir / "reddit-browser-profile"


def _as_dict(value: object) -> dict[str, Any] | None:
    if isinstance(value, dict):
        return cast(dict[str, Any], value)

    return None


def _as_list(value: object) -> list[object] | None:
    if isinstance(value, list):
        return cast(list[object], value)

    return None


def _parse_sources(raw_sources: object) -> tuple[SourceConfig, ...]:
    sources = _as_list(raw_sources)

    if not sources:
        return ()

    parsed: list[SourceConfig] = []

    for item in sources:
        # Extract just strings for domains or domains with account lists.
        match item:
            case str() as domain:
                accounts = []
            case {
                "domain": str() as domain,
                "accounts": list() as accounts,  # type: ignore
            }:
                pass
            case {"domain": str() as domain}:
                accounts = []
            case _:
                domain = ""
                accounts = []

        domain = domain.lower().strip()
        accounts = [
            x for x in cast(list[object], accounts) if isinstance(x, str)
        ]

        if domain:
            parsed.append(_parse_source(domain, tuple(accounts), item))

    return tuple(parsed)


def _parse_source(
    domain: str, accounts: tuple[str, ...], item: object,
) -> SourceConfig:
    options = _as_dict(item) or {}
    raw_adapters = options.get("adapters")
    source = _parse_native_source(domain, accounts, options)

    if raw_adapters is None:
        if source.adapters and "hacker_news_filter" in options:
            raise ConfigError(
                "Use explicit adapters to combine hacker_news_filter and RSS",
            )

        return source

    entries = _as_list(raw_adapters)

    if not entries:
        raise ConfigError("sources.adapters must be a non-empty array")

    adapters = tuple(_parse_source_adapter(source, entry) for entry in entries)

    if len(set(adapters)) != len(adapters):
        raise ConfigError("sources.adapters must not contain duplicates")

    kinds = {adapter.kind for adapter in adapters}

    if ("hacker_news_filter" in options
            and SourceAdapter.HACKER_NEWS not in kinds):
        raise ConfigError(
            "hacker_news_filter requires the hacker_news adapter",
        )

    if (source.domain == "news.ycombinator.com" and source.feed_urls
            and SourceAdapter.RSS not in kinds):
        raise ConfigError("Hacker News feed_urls require an RSS adapter")

    return source._replace(adapters=adapters)


def _parse_source_adapter(
    source: SourceConfig, value: object,
) -> SourceAdapterConfig:
    options = _as_dict(value)

    if options is None or set(options) - {"type", "feed_urls"}:
        raise ConfigError(
            "Each sources.adapters entry needs type and optional feed_urls",
        )

    kind = _parse_enum(
        SourceAdapter, options.get("type"), "sources.adapters.type",
    )
    native = default_source_adapter(source.domain)

    if kind == SourceAdapter.RSS:
        if native in {
            SourceAdapter.X, SourceAdapter.REDDIT, SourceAdapter.YOUTUBE,
        }:
            raise ConfigError(
                "RSS adapters currently support publishers and Hacker News",
            )

        return SourceAdapterConfig(kind, _parse_feed_urls(
            options.get("feed_urls", list(source.feed_urls)),
        ))

    if kind != native:
        raise ConfigError(
            f"Adapter {kind} is not supported for {source.domain}",
        )

    if "feed_urls" in options:
        raise ConfigError("Only RSS adapters accept adapter feed_urls")

    return SourceAdapterConfig(kind, source.feed_urls)


def _parse_native_source(
    domain: str, accounts: tuple[str, ...], item: object,
) -> SourceConfig:
    options = _as_dict(item) or {}
    tags = tuple(dict.fromkeys(
        tag.lower() for tag in _source_strings(options.get("tags", []), "tags")
    ))
    canonical = canonical_source_domain(domain)

    if canonical == "news.ycombinator.com":
        feeds = _source_strings(options.get("feed_urls", []), "feed_urls")

        if accounts or {
            "reddit_sort", "reddit_time_filter",
        }.intersection(options):
            raise ConfigError(
                "Hacker News sources use hacker_news_filter, not accounts, "
                "or Reddit sorting options",
            )

        return SourceConfig(
            domain="news.ycombinator.com", accounts=(), tags=tags,
            feed_urls=_parse_feed_urls(list(feeds)),
            adapters=(SourceAdapterConfig(
                SourceAdapter.RSS, _parse_feed_urls(list(feeds)),
            ),) if feeds else (),
            hacker_news=HackerNewsSourceConfig(filter=_parse_enum(
                HackerNewsFilter,
                options.get("hacker_news_filter", HackerNewsFilter.TOP50),
                "sources.hacker_news_filter",
            )),
        )

    if "hacker_news_filter" in options:
        raise ConfigError("hacker_news_filter requires a Hacker News source")

    if canonical == "reddit.com":
        feeds = _source_strings(options.get("feed_urls", []), "feed_urls")
        communities: dict[str, str] = {}

        for url in feeds:
            community = reddit_feed_url(url)
            communities.setdefault(community.lower(), community)

        if not communities or accounts:
            raise ConfigError(
                "Reddit sources require community feed_urls, not accounts",
            )

        return SourceConfig(
            domain="reddit.com", accounts=(),
            feed_urls=tuple(communities.values()), tags=tags,
            reddit=_parse_reddit_source(options),
        )

    if {"reddit_sort", "reddit_time_filter"}.intersection(options):
        raise ConfigError("Reddit sorting options require a Reddit source")

    if canonical == "youtube.com":
        return SourceConfig(
            "youtube.com", accounts,
            tuple(dict.fromkeys(
                youtube_feed_url(url)
                for url in _source_strings(options.get("feed_urls", []),
                                           "feed_urls")
            )), tags,
        )

    feeds = _parse_feed_urls(options.get("feed_urls", []))

    if domain == "x.com" and feeds:
        raise ConfigError("sources.feed_urls is not supported for x.com")

    return SourceConfig(domain, accounts, feeds, tags)


# Other spellings of the domains that have their own collectors.
_HACKER_NEWS_DOMAINS = frozenset(
    f"{scheme}{host}{suffix}"
    for scheme in ("", "http://", "https://")
    for host in ("hckrnews.com", "www.hckrnews.com", "news.ycombinator.com")
    for suffix in ("", "/", "/news", "/news/")
)
_REDDIT_DOMAINS = frozenset(
    f"{scheme}{host}{suffix}"
    for scheme in ("", "http://", "https://")
    for host in ("reddit.com", "www.reddit.com", "old.reddit.com")
    for suffix in ("", "/")
)
_YOUTUBE_DOMAINS = frozenset({
    "youtube.com", "www.youtube.com", "https://youtube.com",
    "https://www.youtube.com",
})


def canonical_source_domain(value: str) -> str:
    """A source's domain as config.toml reads it, with aliases folded."""
    domain = value.lower().strip()

    if domain in _HACKER_NEWS_DOMAINS:
        return "news.ycombinator.com"

    if domain in _REDDIT_DOMAINS:
        return "reddit.com"

    if domain in _YOUTUBE_DOMAINS:
        return "youtube.com"

    return domain


def reddit_feed_url(value: str) -> str:
    """A community's canonical URL, or ConfigError."""
    # Canonical URLs also give the reader a stable community identity.
    path = value

    if "://" in value:
        try:
            parsed = urlsplit(value)
        except ValueError:
            raise ConfigError(
                "sources.feed_urls must be Reddit community URLs",
            ) from None

        if (
            parsed.scheme not in {"http", "https"}
            or parsed.netloc.lower() not in {
                "reddit.com", "www.reddit.com", "old.reddit.com",
            }
            or parsed.query or parsed.fragment
        ):
            raise ConfigError(
                "sources.feed_urls must be Reddit community URLs",
            )

        path = parsed.path

    match = re.fullmatch(r"/?r/([A-Za-z0-9_]{2,21})/?", path)

    if not match:
        raise ConfigError(
            "sources.feed_urls must contain r/community or a Reddit "
            "community URL; use reddit_sort for sorting",
        )

    return f"https://www.reddit.com/r/{match[1]}/"


def _parse_reddit_source(options: dict[str, Any]) -> RedditSourceConfig:
    defaults = RedditSourceConfig()

    return RedditSourceConfig(
        sort=_parse_enum(
            RedditSort, options.get("reddit_sort", defaults.sort),
            "sources.reddit_sort",
        ),
        time_filter=_parse_enum(
            RedditTimeFilter,
            options.get("reddit_time_filter", defaults.time_filter),
            "sources.reddit_time_filter",
        ),
    )


def _parse_enum[T: StrEnum](
    enum: type[T], value: object, field: str,
) -> T:
    try:
        if not isinstance(value, str):
            raise ValueError

        return enum(value.strip().lower())
    except ValueError:
        raise ConfigError(
            f"{field} must be one of {', '.join(enum)}",
        ) from None


def _parse_reddit_settings(value: object) -> RedditSettings:
    data = _as_dict(value)

    if data is None:
        raise ConfigError("reddit must be a table")

    defaults = RedditSettings()
    default_limits = {
        **defaults.scrape._asdict(), "stall_scrolls": defaults.stall_scrolls,
    }
    limits: dict[str, int] = {}

    for key in ("max_posts", "max_scrolls", "stall_scrolls"):
        setting = data.get(key, default_limits[key])
        minimum = 0 if key == "max_scrolls" else 1

        if (
            not isinstance(setting, int) or isinstance(setting, bool)
            or not minimum <= setting < 2 ** 32
        ):
            raise ConfigError(f"reddit.{key} must be an integer >= {minimum}")

        limits[key] = setting

    pause = data.get(
        "scroll_pause_seconds", defaults.scrape.scroll_pause_seconds,
    )

    if (
        not isinstance(pause, int | float) or isinstance(pause, bool)
        or not math.isfinite(pause) or not 0.25 <= pause <= 60
    ):
        raise ConfigError("reddit.scroll_pause_seconds must be 0.25 to 60")

    for key in (
        "capture_comments", "download_videos", "collect_linked_articles",
    ):
        if not isinstance(data.get(key, getattr(defaults, key)), bool):
            raise ConfigError(f"reddit.{key} must be a boolean")

    comment_limit = data.get("comment_limit", defaults.comment_limit)

    if (
        not isinstance(comment_limit, int) or isinstance(comment_limit, bool)
        or not 1 <= comment_limit <= 500
    ):
        raise ConfigError(
            "reddit.comment_limit must be an integer from 1 to 500",
        )

    intervals: dict[str, float] = {}

    for key, minimum, maximum in (
        ("request_interval_seconds", 1, 60),
        ("detail_cache_hours", 0, 168),
    ):
        setting = data.get(key, getattr(defaults, key))

        if (
            not isinstance(setting, int | float) or isinstance(setting, bool)
            or not math.isfinite(setting) or not minimum <= setting <= maximum
        ):
            raise ConfigError(f"reddit.{key} must be {minimum} to {maximum}")

        intervals[key] = float(setting)

    return RedditSettings(
        request_interval_seconds=intervals["request_interval_seconds"],
        detail_cache_hours=intervals["detail_cache_hours"],
        capture_comments=data.get(
            "capture_comments", defaults.capture_comments,
        ),
        download_videos=data.get("download_videos", defaults.download_videos),
        collect_linked_articles=data.get(
            "collect_linked_articles", defaults.collect_linked_articles,
        ),
        comment_limit=comment_limit,
        comment_sort=_parse_enum(
            RedditCommentSort, data.get("comment_sort", defaults.comment_sort),
            "reddit.comment_sort",
        ),
        scrape=BrowserScrapeSettings(
            max_posts=limits["max_posts"], max_scrolls=limits["max_scrolls"],
            scroll_pause_seconds=float(pause),
        ),
        stall_scrolls=limits["stall_scrolls"],
    )


def _parse_hacker_news_settings(value: object) -> HackerNewsSettings:
    data = _as_dict(value)

    if data is None:
        raise ConfigError("hacker_news must be a table")

    defaults = HackerNewsSettings()
    limits: dict[str, int] = {}

    for key, maximum in (
        ("days", 90), ("detail_max_posts", 100),
    ):
        setting = data.get(key, getattr(defaults, key))

        if (not isinstance(setting, int) or isinstance(setting, bool)
                or not 1 <= setting <= maximum):
            raise ConfigError(
                f"hacker_news.{key} must be an integer from 1 to {maximum}",
            )

        limits[key] = setting

    comment_limit = data.get("comment_limit", "all")

    if comment_limit == "all":
        comment_limit = None
    elif (type(comment_limit) is not int or comment_limit < 1):
        raise ConfigError(
            'hacker_news.comment_limit must be "all" or a positive integer',
        )

    timeout = data.get("detail_timeout_seconds", "all")

    if timeout == "all":
        timeout = None
    elif (not isinstance(timeout, int | float) or isinstance(timeout, bool)
            or not math.isfinite(timeout) or timeout < 1):
        raise ConfigError(
            'hacker_news.detail_timeout_seconds must be "all" '
            'or a finite number of at least 1',
        )

    return HackerNewsSettings(
        **limits, comment_limit=comment_limit,
        detail_timeout_seconds=float(timeout) if timeout is not None else None,
    )


def _source_strings(value: object, field: str) -> tuple[str, ...]:
    values = _as_list(value)

    if values is None or any(
        not isinstance(item, str) or not item.strip() for item in values
    ):
        raise ConfigError(
            f"sources.{field} must be an array of non-empty strings",
        )

    return tuple(dict.fromkeys(str(item).strip() for item in values))


def _parse_feed_urls(value: object) -> tuple[str, ...]:
    urls = _source_strings(value, "feed_urls")

    for url in urls:
        feed_url(url)

    return urls


def feed_url(value: str) -> str:
    """A publisher's feed URL, unchanged, or ConfigError."""
    try:
        parsed = urlsplit(value)
        valid = (
            parsed.scheme in {"http", "https"}
            and bool(parsed.hostname)
            and not any(char.isspace() for char in value)
        )
        # Accessing the port validates malformed host:port combinations.
        _ = parsed.port
    except ValueError:
        valid = False

    if not valid:
        raise ConfigError("sources.feed_urls must contain HTTP(S) URLs")

    return value


def _parse_feed_entry_limit(value: object) -> int:
    if (
        not isinstance(value, int) or isinstance(value, bool)
        or not 0 <= value < 2 ** 64
    ):
        raise ConfigError(
            "rss.max_entries_per_feed must be a non-negative 64-bit integer",
        )

    return value


def _parse_media_download_types(value: object) -> tuple[str, ...]:
    data = _as_dict(value)

    if data is None:
        raise ConfigError("media must be a table")

    if "download_types" not in data:
        return MEDIA_DOWNLOAD_TYPES

    values = _as_list(data["download_types"])

    if values is None or any(not isinstance(item, str) for item in values):
        raise ConfigError("media.download_types must be an array of strings")

    types = tuple(dict.fromkeys(str(item).strip().lower() for item in values))

    if any(kind not in MEDIA_DOWNLOAD_TYPES for kind in types):
        raise ConfigError(
            "media.download_types accepts only image, audio and video",
        )

    return types


def _parse_media_size_limits(value: object) -> MediaSizeLimits:
    media = _as_dict(value)

    if media is None:
        raise ConfigError("media must be a table")

    table = _as_dict(media.get("max_bytes", {}))

    if table is None:
        raise ConfigError("media.max_bytes must be a table")

    kinds: dict[str, int | None] = {}
    sites: dict[str, dict[str, int | None]] = {}

    for key, item in table.items():
        rules = _as_dict(item)

        if rules is None:
            kinds[_size_limit_kind(key)] = _size_limit(key, item)
            continue

        site = _site_key(key)

        if not site:
            raise ConfigError("media.max_bytes site names can't be blank")

        sites.setdefault(site, {}).update({
            _size_limit_kind(kind): _size_limit(f"{site}.{kind}", limit)
            for kind, limit in rules.items()
        })

    return MediaSizeLimits(kinds, sites)


def _size_limit_kind(value: str) -> str:
    kind = value.strip().lower()

    if kind not in MEDIA_DOWNLOAD_TYPES:
        raise ConfigError(
            "media.max_bytes accepts image, audio and video, "
            f"or a table for a site; found {value!r}",
        )

    return kind


def _size_limit(name: str, value: object) -> int | None:
    if isinstance(value, bool) or not isinstance(value, int):
        raise ConfigError(f"media.max_bytes.{name} must be a whole number")

    # As for storage.max_asset_bytes, zero or less means no limit.
    return value if value > 0 else None


def _parse_scrape_settings(
    value: object,
) -> tuple[ScrapeSettings, AccountScheduleSettings]:
    data = _as_dict(value)

    if data is None:
        raise ConfigError("scrape must be a table")

    values: dict[str, int] = {}

    for key, default in ScrapeSettings()._asdict().items():
        setting = data.get(key, default)

        if (
            not isinstance(setting, int) or isinstance(setting, bool)
            or not 1 <= setting < 2 ** 32
        ):
            raise ConfigError(
                f"scrape.{key} must be a positive 32-bit integer",
            )

        values[key] = setting

    schedule = _parse_account_schedule(
        data.get("account_schedule", {}), "scrape.account_schedule",
    )

    return ScrapeSettings(**values), schedule


def _parse_sources_in_database(
    value: object, postgres: PostgresSettings,
) -> bool:
    if not isinstance(value, bool):
        raise ConfigError("sources_in_database must be a boolean")

    if value and not postgres.enabled:
        raise ConfigError(
            "sources_in_database needs Postgres, which is turned off "
            "([postgres] enabled = false).",
        )

    return value


def _parse_postgres_settings(value: object) -> PostgresSettings:
    data = _as_dict(value)

    if data is None:
        raise ConfigError("postgres must be a table")

    # Report no values: a misplaced password must not reach an error message.
    if set(data) - set(PostgresSettings._fields):
        raise ConfigError(
            "postgres accepts only host, port, database, user, "
            "password_file and enabled; keep the password in password_file",
        )

    defaults = PostgresSettings()
    names: dict[str, str] = {}

    for key in ("host", "database", "user"):
        name = data.get(key, getattr(defaults, key))

        if (not isinstance(name, str) or not name or name != name.strip()
                or any(ord(char) < 32 or ord(char) == 127 for char in name)):
            raise ConfigError(
                f"postgres.{key} must be a non-empty string without "
                "surrounding spaces or control characters",
            )

        names[key] = name

    # Longer identifiers are truncated silently, which could let two
    # worktrees' database names collide.
    # https://www.postgresql.org/docs/current/sql-syntax-lexical.html#SQL-SYNTAX-IDENTIFIERS
    for key in ("database", "user"):
        if len(names[key].encode()) > 63:
            raise ConfigError(f"postgres.{key} must be at most 63 bytes")

    port = data.get("port", defaults.port)

    if (not isinstance(port, int) or isinstance(port, bool)
            or not 1 <= port <= 65535):
        raise ConfigError("postgres.port must be an integer from 1 to 65535")

    password_file = _parse_path(
        data.get("password_file", str(defaults.password_file)),
    )

    if password_file is None:
        raise ConfigError("postgres.password_file must be a non-empty path")

    enabled = data.get("enabled", defaults.enabled)

    if not isinstance(enabled, bool):
        raise ConfigError("postgres.enabled must be true or false")

    return PostgresSettings(
        **names,
        port=port,
        password_file=password_file,
        enabled=enabled,
    )


def read_postgres_password(settings: PostgresSettings) -> str:
    """Read the password when connecting, so only callers ever hold it.

    Only trailing newlines are removed, matching what the Postgres image's
    entrypoint does with POSTGRES_PASSWORD_FILE at initialization.
    """
    path = settings.password_file

    try:
        password = path.read_bytes().decode().rstrip("\n")
    except OSError as error:
        raise ConfigError(
            f"Cannot read postgres.password_file {path}: {error.strerror}",
        ) from None
    except UnicodeDecodeError:
        # The decode error's own message quotes bytes from the file.
        raise ConfigError(
            f"postgres.password_file {path} must be UTF-8 text",
        ) from None

    if not password:
        raise ConfigError(f"postgres.password_file {path} is empty")

    return password


def _parse_path(value: object) -> pathlib.Path | None:
    """Return either a path from a trimmed string or None."""
    if isinstance(value, str) and (value := value.strip()):
        return pathlib.Path(value).expanduser()

    return None


def _parse_optional_float(value: object) -> float | None:
    if isinstance(value, int | float):
        return float(value)

    return None


def _parse_optional_int(value: object) -> int | None:
    if isinstance(value, int):
        return value
    return None


def _parse_x_conversation(value: object) -> XConversationSettings:
    data = _as_dict(value)

    if data is None:
        raise ConfigError("x.conversation must be a table")

    defaults = XConversationSettings()
    enabled = data.get("enabled", defaults.enabled)

    if not isinstance(enabled, bool):
        raise ConfigError("x.conversation.enabled must be a boolean")

    values: dict[str, int] = {}

    for key, minimum, maximum in (
        ("max_posts_per_account", 1, 100), ("max_replies", 1, 200),
        ("max_scrolls", 0, 20),
    ):
        setting = data.get(key, getattr(defaults, key))

        if (not isinstance(setting, int) or isinstance(setting, bool)
                or not minimum <= setting <= maximum):
            raise ConfigError(
                f"x.conversation.{key} must be an integer "
                f"between {minimum} and {maximum}",
            )

        values[key] = setting

    timeout = data.get("timeout_seconds", defaults.timeout_seconds)

    if (not isinstance(timeout, int | float) or isinstance(timeout, bool)
            or not math.isfinite(timeout) or not 1 <= timeout <= 120):
        raise ConfigError(
            "x.conversation.timeout_seconds must be between 1 and 120",
        )

    return XConversationSettings(
        enabled=enabled, timeout_seconds=float(timeout), **values,
    )


def _parse_x_credentials(
    data: dict[str, object],
) -> XLoginCredentials | None:
    if "username" not in data and "password" not in data:
        return None

    username, password = data.get("username"), data.get("password")

    if (
        not isinstance(username, str) or not isinstance(password, str)
        or not username or not password
        or any(ord(char) < 32 or ord(char) == 127
               for char in username + password)
    ):
        raise ConfigError("x.username and x.password must be single-line text")

    return XLoginCredentials(username, password)


def _parse_email(value: object) -> EmailSettings | None:
    data = _as_dict(value)

    if not data:
        return None

    fields: list[str] = []

    for name in ("host", "username", "password"):
        field = data.get(name)

        if not isinstance(field, str) or not field.strip():
            return None

        if any(ord(char) < 32 or ord(char) == 127 for char in field):
            raise ConfigError(f"email.{name} must be single-line text")

        fields.append(field if name == "password" else field.strip())

    port = data.get("port", 993)

    if (
        not isinstance(port, int) or isinstance(port, bool)
        or not 1 <= port <= 65535
    ):
        raise ConfigError("email.port must be an integer from 1 to 65535")

    return EmailSettings(*fields, port=port)


def _parse_x_onepassword(value: object) -> XOnePasswordSettings | None:
    if value is None:
        return None

    data = _as_dict(value)

    if data is None:
        raise ConfigError("x.onepassword must be a table of secret references")

    references: list[str] = []

    for field in ("username", "password"):
        reference = data.get(field)

        if (
            not isinstance(reference, str)
            or not reference.startswith("op://")
            or len(reference.removeprefix("op://").split("/")) < 3
            or any(not part for part in reference[5:].split("/"))
            or any(ord(char) < 32 or ord(char) == 127 for char in reference)
        ):
            raise ConfigError(
                f"x.onepassword.{field} must be an op:// secret reference",
            )

        references.append(reference)

    return XOnePasswordSettings(*references)


def _parse_account_schedule(
    value: object, key: str,
    defaults: AccountScheduleSettings = DEFAULT_ACCOUNT_SCHEDULE,
) -> AccountScheduleSettings:
    data = _as_dict(value)

    if data is None:
        raise ConfigError(f"{key} must be a table")

    enabled = data.get("enabled", defaults.enabled)

    if not isinstance(enabled, bool):
        raise ConfigError(f"{key}.enabled must be a boolean")

    durations: dict[str, datetime.timedelta] = {}

    for field in ("min_interval", "max_interval", "lookback"):
        if field not in data:
            continue

        duration = data[field]

        try:
            if not isinstance(duration, str):
                raise ValueError

            durations[field] = parse_age_window(duration)
        except (ValueError, OverflowError):
            raise ConfigError(
                f"{key}.{field} must be a positive duration like '1h'",
            ) from None

    schedule = defaults._replace(enabled=enabled, **durations)

    if schedule.min_interval > schedule.max_interval:
        raise ConfigError(f"{key}.min_interval cannot exceed max_interval")

    return schedule


def _parse_x_settings(
    value: object, account_schedule: AccountScheduleSettings,
    imap: EmailSettings | None,
) -> XSettings:
    x_data = _as_dict(value) or {}
    x_defaults = XSettings().scrape

    if not isinstance(x_data.get("homepage", True), bool):
        raise ConfigError("x.homepage must be a boolean")

    email = x_data.get("email", "")

    if not isinstance(email, str) or any(ord(char) < 32 for char in email):
        raise ConfigError("x.email must be single-line text")

    known_overlap = x_data.get("known_overlap", XSettings().known_overlap)

    if (not isinstance(known_overlap, int) or isinstance(known_overlap, bool)
            or known_overlap < 0):
        raise ConfigError("x.known_overlap must be a non-negative integer")

    return XSettings(
        scrape=BrowserScrapeSettings(
            max_posts=int(x_data.get("max_posts", x_defaults.max_posts)),
            max_scrolls=int(x_data.get("max_scrolls", x_defaults.max_scrolls)),
            scroll_pause_seconds=float(x_data.get(
                "scroll_pause_seconds", x_defaults.scroll_pause_seconds,
            )),
        ),
        onepassword=_parse_x_onepassword(x_data.get("onepassword")),
        conversation=_parse_x_conversation(x_data.get("conversation", {})),
        homepage=x_data.get("homepage", True),
        known_overlap=known_overlap,
        schedule=(
            _parse_account_schedule(
                x_data["schedule"], "x.schedule", account_schedule,
            )
            if "schedule" in x_data else None
        ),
        credentials=_parse_x_credentials(x_data),
        email=email.strip(),
        imap=imap,
    )


def _parse_logging_settings(value: object) -> LoggingSettings:
    data = _as_dict(value) or {}
    file_path = _parse_path(data.get("file")) or pathlib.Path("dank.log")
    level = str(data.get("level", "INFO")).strip().upper() or "INFO"
    backup_count = data.get("backup_count", DEFAULT_LOG_BACKUP_COUNT)

    if type(backup_count) is not int or backup_count < 1:
        raise ConfigError("logging.backup_count must be a positive integer")

    return LoggingSettings(file_path, level, backup_count)


def load_settings(path: str | pathlib.Path = "config.toml") -> Settings:
    config_path = pathlib.Path(path)

    try:
        with config_path.open("rb") as file:
            data = tomllib.load(file)
    except tomllib.TOMLDecodeError as error:
        raise ConfigError(f"Broken {path}: {error}") from None

    sources = _parse_sources(data.get("sources"))
    scrape_settings, account_schedule = _parse_scrape_settings(
        data.get("scrape", {}),
    )
    x_settings = _parse_x_settings(
        data.get("x"), account_schedule, _parse_email(data.get("email")),
    )

    clickhouse: dict[str, Any] = _as_dict(data.get("clickhouse")) or {}
    use_http = bool(clickhouse.get("use_http", True))
    default_port = 8123 if use_http else 9000
    clickhouse_settings = ClickHouseSettings(
        host=str(clickhouse.get("host", "localhost")),
        port=int(clickhouse.get("port", default_port)),
        database=str(clickhouse.get("database", "dank")),
        username=str(clickhouse.get("username", "default")),
        password=str(clickhouse.get("password", "")),
        secure=bool(clickhouse.get("secure", False)),
        use_http=use_http,
    )

    storage_data: dict[str, Any] = _as_dict(data.get("storage")) or {}
    data_dir = _parse_path(storage_data.get("data_dir"))

    if data_dir is None:
        data_dir = pathlib.Path("data")

    max_asset_bytes = _parse_optional_int(storage_data.get("max_asset_bytes"))

    if max_asset_bytes is not None and max_asset_bytes <= 0:
        max_asset_bytes = None

    rss_data: dict[str, Any] = _as_dict(data.get("rss")) or {}
    keep_feed_on_fetch_failure = rss_data.get(
        "keep_feed_on_fetch_failure", False,
    )

    if not isinstance(keep_feed_on_fetch_failure, bool):
        raise ConfigError("rss.keep_feed_on_fetch_failure must be a boolean")

    max_entries_per_feed = _parse_feed_entry_limit(
        rss_data.get("max_entries_per_feed", 0),
    )
    feed_staleness_days = int(rss_data.get("feed_staleness_days", 14))

    if feed_staleness_days <= 0:
        feed_staleness_days = 14

    browser_data: dict[str, Any] = _as_dict(data.get("browser")) or {}
    browser_settings = BrowserSettings(
        executable_path=_parse_path(browser_data.get("executable_path")),
        connection_timeout=_parse_optional_float(
            browser_data.get("connection_timeout"),
        ),
        connection_max_tries=_parse_optional_int(
            browser_data.get("connection_max_tries"),
        ),
    )

    try:
        category_settings = parse_categories(data.get("categories", {}))
    except ValueError as error:
        raise ConfigError(str(error)) from None

    postgres_settings = _parse_postgres_settings(data.get("postgres", {}))
    sources_in_database = _parse_sources_in_database(
        data.get("sources_in_database", False), postgres_settings,
    )

    return Settings(
        clickhouse=clickhouse_settings,
        x=x_settings,
        data_dir=data_dir,
        max_asset_bytes=max_asset_bytes,
        feed_staleness_days=feed_staleness_days,
        sources=sources,
        browser=browser_settings,
        logging=_parse_logging_settings(data.get("logging")),
        keep_feed_on_fetch_failure=keep_feed_on_fetch_failure,
        max_entries_per_feed=max_entries_per_feed,
        scrape=scrape_settings,
        account_schedule=account_schedule,
        media_download_types=_parse_media_download_types(
            data.get("media", {}),
        ),
        media_size_limits=_parse_media_size_limits(data.get("media", {})),
        reddit=_parse_reddit_settings(data.get("reddit", {})),
        youtube=_parse_youtube_settings(data.get("youtube", {})),
        hacker_news=_parse_hacker_news_settings(data.get("hacker_news", {})),
        postgres=postgres_settings,
        categories=category_settings,
        sources_in_database=sources_in_database,
        ignored_toml_sources=sources_in_database and "sources" in data,
    )


YOUTUBE_NEWS_TABS = (
    "top_stories", "sports", "entertainment", "business", "world",
)


def youtube_feed_url(value: str) -> str:
    """A YouTube listing's canonical URL, or ConfigError."""
    try:
        parsed = urlsplit(value)
    except ValueError:
        raise ConfigError(
            "YouTube feed_urls must be YouTube listing URLs",
        ) from None

    path = parsed.path.rstrip("/")
    allowed = (
        path in {"", "/feed/hype", "/feed/news_destination", "/playlist"}
        or path.startswith("/feed/news_destination/")
        or re.fullmatch(
            r"/(?:@[^/?#]+|(?:channel|c|user)/[^/?#]+)"
            r"(?:/(?:videos|shorts|posts|community|featured))?", path,
        ) is not None
    )

    if (parsed.scheme not in {"http", "https"}
            or parsed.netloc.lower() not in {"youtube.com", "www.youtube.com"}
            or not allowed or parsed.fragment
            or any(char.isspace() for char in value)):
        raise ConfigError("YouTube feed_urls must be YouTube listing URLs")

    if re.fullmatch(r"/(?:@[^/]+|(?:channel|c|user)/[^/]+)", path):
        path += "/videos"

    return "https://www.youtube.com" + (path or "/") + (
        "?" + parsed.query if parsed.query else ""
    )


def _parse_youtube_settings(value: object) -> YouTubeSettings:
    data = _as_dict(value)

    if data is None:
        raise ConfigError("youtube must be a table")

    defaults = YouTubeSettings()
    flags: dict[str, bool] = {}

    for key in ("scrape_videos", "include_shorts", "include_posts",
                "authenticated", "homepage", "playlists", "hype"):
        flag = data.get(key, getattr(defaults, key))

        if not isinstance(flag, bool):
            raise ConfigError(f"youtube.{key} must be a boolean")

        flags[key] = flag

    if flags["homepage"] and not flags["authenticated"]:
        raise ConfigError("youtube.homepage requires youtube.authenticated")

    limits: dict[str, int] = {}

    for key in (
        "max_posts", "max_scrolls", "stall_scrolls", "known_overlap",
        "listing_workers",
    ):
        fallback = getattr(defaults.scrape, key, getattr(defaults, key, None))
        setting = data.get(key, fallback)
        minimum = 0 if key == "max_scrolls" else 1

        if (not isinstance(setting, int) or isinstance(setting, bool)
                or not minimum <= setting < 2 ** 32):
            raise ConfigError(f"youtube.{key} must be an integer >= {minimum}")

        limits[key] = setting

    pause = data.get(
        "scroll_pause_seconds", defaults.scrape.scroll_pause_seconds,
    )

    if (not isinstance(pause, int | float) or isinstance(pause, bool)
            or not math.isfinite(pause) or not 0.25 <= pause <= 60):
        raise ConfigError("youtube.scroll_pause_seconds must be 0.25 to 60")

    tabs = data.get("news_tabs", list(defaults.news_tabs))

    if (not isinstance(tabs, list) or any(
            tab not in YOUTUBE_NEWS_TABS for tab in cast(list[object], tabs))):
        raise ConfigError(
            "youtube.news_tabs accepts " + ", ".join(YOUTUBE_NEWS_TABS),
        )

    region = data.get("region", defaults.region)

    if not isinstance(region, str) or not re.fullmatch("[A-Za-z]{2}", region):
        raise ConfigError("youtube.region must be a two-letter country code")


    return YouTubeSettings(
        **flags, region=region.upper(),
        hype_playlists=_youtube_hype_playlists(data.get("hype_playlists", {})),
        news_tabs=tuple(dict.fromkeys(cast(list[str], tabs))),
        profile_dir=_youtube_profile(data.get("profile_dir")),
        onepassword=_parse_youtube_onepassword(data.get("onepassword")),
        stall_scrolls=limits["stall_scrolls"],
        known_overlap=limits["known_overlap"],
        listing_workers=limits["listing_workers"],
        scrape=BrowserScrapeSettings(
            max_posts=limits["max_posts"], max_scrolls=limits["max_scrolls"],
            scroll_pause_seconds=float(pause),
        ),
    )


def _parse_youtube_onepassword(
    value: object,
) -> YouTubeOnePasswordSettings | None:
    if value is None:
        return None

    data = _as_dict(value)

    if data is None or set(data) - {"account", "username", "password", "otp"}:
        raise ConfigError(
            "youtube.onepassword must be a secret-reference table",
        )

    account = data.get("account")

    if (not isinstance(account, str) or not account.strip()
            or any(ord(char) < 32 or ord(char) == 127 for char in account)):
        raise ConfigError("youtube.onepassword.account must name an account")

    references: dict[str, str] = {}

    for field in ("username", "password", "otp"):
        reference = data.get(field, "" if field == "otp" else None)

        if field == "otp" and reference == "":
            references[field] = ""
            continue

        if (not isinstance(reference, str)
                or not reference.startswith("op://")
                or any(ord(char) < 32 or ord(char) == 127
                       for char in reference)):
            raise ConfigError(
                f"youtube.onepassword.{field} must be an op:// reference",
            )

        path, _, query = reference.partition("?")
        parts = path[5:].split("/")

        if len(parts) not in {3, 4} or not all(parts) or "#" in reference:
            raise ConfigError(
                f"youtube.onepassword.{field} must be an op:// reference",
            )

        if field == "otp":
            if query and query not in {"attribute=otp", "attr=otp"}:
                raise ConfigError(
                    "youtube.onepassword.otp must request attribute=otp",
                )

            # Request a generated code, never the saved TOTP seed.
            # https://www.1password.dev/cli/secret-reference-syntax
            reference = path + "?attribute=otp"

        references[field] = reference

    return YouTubeOnePasswordSettings(account=account, **references)


def _youtube_profile(value: object) -> pathlib.Path | None:
    if value is not None and _parse_path(value) is None:
        raise ConfigError("youtube.profile_dir must be a non-empty path")

    return _parse_path(value)


def _youtube_hype_playlists(value: object) -> tuple[tuple[str, str], ...]:
    data = _as_dict(value)

    if data is None:
        raise ConfigError(
            "youtube.hype_playlists must be a country-to-URL table",
        )

    playlists: dict[str, str] = {}

    for region, url in data.items():
        if not re.fullmatch("[A-Za-z]{2}", region):
            raise ConfigError(
                "youtube.hype_playlists keys must be two-letter country codes",
            )

        try:
            parsed = (
                urlsplit(youtube_feed_url(url))
                if isinstance(url, str) else None
            )
            identifiers = (
                parse_qs(parsed.query).get("list", []) if parsed else []
            )
        except (ValueError, ConfigError):
            parsed, identifiers = None, []

        if (parsed is None or parsed.path != "/playlist"
                or len(identifiers) != 1
                or not re.fullmatch(r"[A-Za-z0-9_-]+", identifiers[0])):
            raise ConfigError(
                "youtube.hype_playlists values must be YouTube playlist URLs",
            )

        if region.upper() in playlists:
            raise ConfigError(
                "youtube.hype_playlists country codes must be unique",
            )

        playlists[region.upper()] = (
            "https://www.youtube.com/playlist?list=" + identifiers[0]
        )

    if len(set(playlists.values())) != len(playlists):
        raise ConfigError(
            "youtube.hype_playlists must use distinct regional playlists",
        )

    return tuple(playlists.items())
