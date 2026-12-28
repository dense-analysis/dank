"""Read YouTube listing pages through yt-dlp and retain their renderers."""

from __future__ import annotations

import asyncio
import json
import sys
from collections import deque
from collections.abc import Callable, Iterator, Mapping, Sequence
from contextlib import AsyncExitStack, aclosing
from enum import StrEnum
from functools import partial
from typing import Any, cast
from urllib.parse import parse_qs, urlencode, urlsplit, urlunsplit

from dank.config import YouTubeSettings, youtube_feed_url
from dank.scrape.http import (
    HostCooldownError,
    RequestLimiter,
    current_limiter,
    retry_after_seconds,
)
from dank.scrape.metrics import count, request_metrics
from dank.scrape.ytdlp_runtime import js_runtime_options

from .payloads import (
    ORIGIN,
    POST_RENDERERS,
    SHELF_RENDERERS,
    UK_HYPE_PLAYLIST,
    VIDEO_RENDERERS,
    YouTubeFeed,
    as_dict,
    hype_playlist,
    objects,
    playlist_title,
    renderers,
    text,
)
from .playlist_lockups import lockup_page_items, watch_endpoint
from .playlists import LIBRARY_URL, discover_playlists, playlist_id
from .ytdlp_playlists import select_playlist_tab
from .ytdlp_worker import (
    WorkerLogger,
    cookie_jar,
    emit,
    start_worker,
    stop_worker,
)

# Allow the first request and paginated browse calls, even if a feed stalls.
LISTING_TIMEOUT_SECONDS = 90.0


class ListingReason(StrEnum):
    MISSING_TAB = "Requested channel tab is unavailable"
    MISSING_CONTENT = "Missing listing content"
    MISSING_CONTINUATION = "Missing browse continuation"
    REPEATED_CONTINUATION = "Repeated listing continuation"
    MISSING_HYPE = "No regional Hype Top 100 playlist found"
    SIGNED_OUT = "Saved YouTube session is not signed in"
    EXPIRED_SESSION = "Saved YouTube session expired"
    REDIRECT = "Listing redirected to YouTube home"
    EXTRACTOR = "YouTube extractor error"
    COOLDOWN = "YouTube listing skipped during host cooldown"
    RATE_LIMIT = "YouTube listing request rate limited"
    WORKER_EXIT = "Listing worker exited before completing"
    TIMEOUT = "YouTube listing timed out"
    EMPTY = "No usable listing items"
    PAGE_LIMIT = "page limit"
    CARD_LIMIT = "playlist library card limit"
    UNKNOWN = "Unclassified listing failure"


class ListingFailure(RuntimeError):
    """Only approved reasons may cross the worker and reporting boundaries."""

    def __init__(self, reason: str) -> None:
        self.reason = (
            ListingReason(reason) if reason in ListingReason
            else ListingReason.UNKNOWN
        )
        super().__init__(self.reason.value)


class ListingStopped(Exception):
    """The caller reached its item, overlap, or stall limit."""


async def _send(stream: asyncio.StreamWriter, value: object) -> None:
    stream.write((json.dumps(value) + "\n").encode())
    await stream.drain()


async def _request_decision(
    slot: AsyncExitStack, limiter: RequestLimiter | None, url: str,
) -> str | None:
    try:
        if limiter is not None:
            await slot.enter_async_context(limiter.slot(url))
    except HostCooldownError:
        return ListingReason.COOLDOWN

    slot.enter_context(request_metrics())

    return None


class ListingWorker:
    """Serve one listing at a time in a reusable subprocess."""

    def __init__(self) -> None:
        self._process: asyncio.subprocess.Process | None = None

    async def aclose(self) -> None:
        process, self._process = self._process, None

        if process is not None:
            await stop_worker(process)

    async def collect(
        self, request: dict[str, Any], timeout_seconds: float,
        consume: Callable[[dict[str, Any]], None],
    ) -> str:
        try:
            async with asyncio.timeout(timeout_seconds):
                process = self._process

                if process is None or process.returncode is not None:
                    await self.aclose()
                    process = self._process = await start_worker(__name__)

                result = await self._exchange(process, request, consume)
        except BaseException:
            await self.aclose()
            raise

        if result["event"] == "error":
            raise ListingFailure(str(result["error_type"]))

        return str(result["reason"])

    async def _exchange(
        self, process: asyncio.subprocess.Process, request: dict[str, Any],
        consume: Callable[[dict[str, Any]], None],
    ) -> dict[str, Any]:
        assert process.stdin is not None and process.stdout is not None
        await _send(process.stdin, request)
        stop: str | None = None
        limiter = current_limiter.get()
        url = ORIGIN

        async with AsyncExitStack() as slot:
            while line := await process.stdout.readline():
                event = cast(dict[str, Any], json.loads(line))

                match event["event"]:
                    case "http_request":
                        # The previous response has been consumed by yt-dlp.
                        await slot.aclose()
                        url = f"https://{event['host']}"
                        decision = await _request_decision(slot, limiter, url)
                        await _send(process.stdin, decision)
                        continue
                    case "rate_limited":
                        count("http_429")

                        if limiter is not None:
                            limiter.cool_down(url, max(2.0, event["delay"]))

                        continue
                    case "done" | "error":
                        return event
                    case "page":
                        await slot.aclose()
                    case _:
                        pass

                if stop is None:
                    try:
                        consume(event)
                    except ListingStopped as reached:
                        # Drain this page before stopping the listing.
                        stop = str(reached)

                if event["event"] == "page":
                    await _send(process.stdin, stop)

        raise ListingFailure(ListingReason.WORKER_EXIT)


async def collect_listing(
    feed: YouTubeFeed, settings: YouTubeSettings,
    consume: Callable[[dict[str, Any]], None], *,
    cookies: Sequence[Mapping[str, object]] = (),
    timeout_seconds: float = LISTING_TIMEOUT_SECONDS,
    max_pages: int | None = None,
    worker: ListingWorker | None = None,
) -> str:
    def event_received(event: dict[str, Any]) -> None:
        if event.get("event") == "warning":
            reason = {
                "expired_session": ListingReason.EXPIRED_SESSION,
                "feed_redirected_to_home": ListingReason.REDIRECT,
                "extractor_error": ListingReason.EXTRACTOR,
            }.get(event["category"])

            if reason is not None:
                raise ListingFailure(reason)
        else:
            consume(event)

    async with AsyncExitStack() as stack:
        if worker is None:
            worker = await stack.enter_async_context(aclosing(ListingWorker()))

        return await worker.collect({
            "feed": feed._asdict(),
            "region": feed.region or settings.region,
            "cookies": list(cookies),
            "max_pages": max_pages if max_pages is not None else (
                settings.scrape.max_scrolls + 1
            ),
            "pause": settings.scrape.scroll_pause_seconds,
        }, timeout_seconds, event_received)


def localized(url: str, region: str) -> str:
    parsed = urlsplit(url)
    query = parse_qs(parsed.query)
    query.update({"gl": [region], "hl": ["en-GB"]})

    return urlunsplit(parsed._replace(query=urlencode(query, doseq=True)))


def _initial_content(
    extractor: Any, feed: YouTubeFeed, data: dict[str, Any], url: str,
) -> object:
    tabs: list[dict[str, Any]] = extractor._extract_tab_renderers(data)
    selected = next((tab for tab in tabs if tab.get("selected")), None)

    if feed.kind == "hype":
        return _hype_content(data, tabs, as_dict(selected), playlist_id(url))

    if feed.kind == "channel":
        tab, _ = extractor._extract_tab_id_and_name(as_dict(selected))

        if tab != feed.tab and {tab, feed.tab} != {"posts", "community"}:
            raise ListingFailure(ListingReason.MISSING_TAB)

    if selected:
        return selected.get("content")

    return data.get("contents")


def _hype_content(
    data: dict[str, Any], tabs: list[dict[str, Any]],
    selected: dict[str, Any], identifier: str,
) -> object:
    header = as_dict(as_dict(data.get("header")).get("playlistHeaderRenderer"))

    if identifier and header.get("playlistId") == identifier:
        # Hype also serves a ranked linear layout of video lockups.
        layouts = [
            {"linearLayoutViewModel": layout}
            for node in objects(selected.get("content"))
            if (layout := as_dict(node.get("linearLayoutViewModel")))
            and any(renderers(layout))
        ]

        if layouts:
            return layouts

        # Some Top 100 pages use direct cards without the usual VL target.
        # Verify membership on each primary watch action, never a nested menu.
        section = as_dict(
            as_dict(selected.get("content")).get("sectionListRenderer"),
        )

        if section.get("targetId") != "VL" + identifier:
            cards = [
                {"lockupViewModel": card}
                for item in section.get("contents", [])
                if (group := as_dict(as_dict(item).get("itemSectionRenderer")))
                for entry in group.get("contents", [])
                if (card := as_dict(as_dict(entry).get("lockupViewModel")))
                and watch_endpoint(card).get("playlistId") == identifier
            ]

            if cards:
                members, _ = lockup_page_items(cards, identifier)

                return list(members)

    return select_playlist_tab(data, tabs, identifier)["content"]


def _continuations(
    extractor: Any, value: object, shelf: str,
) -> Iterator[tuple[dict[str, Any], str]]:
    if isinstance(value, list):
        for child in cast(list[object], value):
            yield from _continuations(extractor, child, shelf)

        return

    data = as_dict(value)

    if not data:
        return

    query = as_dict(extractor._extract_continuation(data))

    if query.get("continuation"):
        yield query, shelf

    for key, child in data.items():
        if key in VIDEO_RENDERERS | POST_RENDERERS | {
            "adSlotRenderer", "inFeedAdLayoutRenderer",
        }:
            continue

        heading = (
            text(as_dict(child).get("title")) if key in SHELF_RENDERERS else ""
        )
        yield from _continuations(extractor, child, heading or shelf)


def _continuation_content(data: dict[str, Any]) -> object:
    # Browse continuations can append or replace a list, including Shorts.
    actions = [
        action
        for key in ("onResponseReceivedActions", "onResponseReceivedEndpoints")
        for action in data.get(key, [])
    ]
    if actions:
        return [
            {"contents": value["continuationItems"]}
            for action in actions for value in as_dict(action).values()
            if "continuationItems" in as_dict(value)
        ]

    return data.get("continuationContents")


def _open_listing(
    extractor: Any, feed: YouTubeFeed, region: str,
) -> tuple[str, dict[str, Any], dict[str, Any]]:
    url = LIBRARY_URL if feed.kind == "library" else youtube_feed_url(feed.url)
    data, config = extractor._extract_data(localized(url, region), feed.name)

    if feed.kind == "hype" and urlsplit(url).path != "/playlist":
        playlist = hype_playlist(data)

        if playlist is None and region == "GB":
            playlist = f"{ORIGIN}/playlist?list={UK_HYPE_PLAYLIST}"
            emit({"event": "hype_fallback"})

        if playlist is None:
            raise ListingFailure(ListingReason.MISSING_HYPE)

        url = youtube_feed_url(playlist)
        data, config = extractor._extract_data(
            localized(url, region), feed.name,
        )

    return url, as_dict(data), as_dict(config)


def _emit_page(feed: YouTubeFeed, content: object, shelf: str) -> None:
    if feed.kind == "library":
        for card in discover_playlists(content):
            emit({"event": "playlist", "raw": card})
    else:
        for key, raw, heading in renderers(content, shelf):
            emit({"event": "renderer", "key": key, "raw": raw,
                  "shelf": heading})

    emit({"event": "page"})


def _queue_continuations(
    extractor: Any, content: object, shelf: str,
    pending: deque[tuple[dict[str, Any], str]], seen: set[str],
) -> None:
    repeated = False

    for query, heading in _continuations(extractor, content, shelf):
        token = str(query["continuation"])

        if token in seen:
            repeated = True
        else:
            seen.add(token)
            pending.append((query, heading))

    if repeated and not pending:
        raise ListingFailure(ListingReason.REPEATED_CONTINUATION)


def _read_pages(
    extractor: Any, feed: YouTubeFeed, region: str, max_pages: int,
    page_stop: Callable[[], str | None],
) -> str:
    url, data, config = _open_listing(extractor, feed, region)

    if feed.kind == "library" and config.get("LOGGED_IN") is not True:
        raise ListingFailure(ListingReason.SIGNED_OUT)

    content = _initial_content(extractor, feed, data, url)

    if content is None:
        raise ListingFailure(ListingReason.MISSING_CONTENT)

    # Keep channel evidence and individual renderers below the worker line cap.
    emit({"event": "listing", "url": localized(url, region),
          "title": playlist_title(data),
          "raw": {key: data[key] for key in ("metadata", "header")
                  if key in data}})
    session_id = extractor._extract_delegated_session_id(config, data)
    visitor = extractor._extract_visitor_data(data, config)
    pending: deque[tuple[dict[str, Any], str]] = deque()
    seen: set[str] = set()
    shelf = ""

    for page in range(1, max_pages + 1):
        _emit_page(feed, content, shelf)

        if (reason := page_stop()) is not None:
            return reason

        _queue_continuations(extractor, content, shelf, pending, seen)

        if not pending:
            return "listing exhausted"

        if page == max_pages:
            break

        query, shelf = pending.popleft()
        headers = extractor.generate_api_headers(
            ytcfg=config, delegated_session_id=session_id,
            visitor_data=visitor,
        )
        response = as_dict(extractor._extract_response(
            item_id=f"{feed.name} page {page + 1}", query=query,
            headers=headers, ytcfg=config, check_get_keys=(
                "continuationContents", "onResponseReceivedActions",
                "onResponseReceivedEndpoints",
            ),
        ))
        visitor = extractor._extract_visitor_data(response) or visitor
        content = _continuation_content(response)

        if content is None:
            raise ListingFailure(ListingReason.MISSING_CONTINUATION)

    return "page limit"


def _read_page_decision() -> str | None:
    return cast(str | None, json.loads(sys.stdin.readline()))


def _open_request(urlopen: Callable[[Any], Any], request: Any) -> Any:
    from yt_dlp.networking.exceptions import (
        HTTPError,  # type: ignore[import-untyped]
    )

    url = (request if isinstance(request, str) else
           getattr(request, "url", None) or request.full_url)
    emit({"event": "http_request", "host": urlsplit(url).hostname})
    decision = _read_page_decision()

    if decision is not None:
        raise ListingFailure(decision)

    try:
        return urlopen(request)
    except HTTPError as error:
        if error.status != 429:
            raise

        delay = retry_after_seconds(error.response.get_header("Retry-After"))
        emit({"event": "rate_limited", "delay": delay})
        error.close()
        raise ListingFailure(ListingReason.RATE_LIMIT) from error


def _collect_request(request: dict[str, Any]) -> str:
    from yt_dlp import YoutubeDL  # type: ignore[import-untyped]

    options: dict[str, Any] = {
        "extract_flat": True, "skip_download": True, "cachedir": False,
        "quiet": True, "logger": WorkerLogger(), "socket_timeout": 15,
        "sleep_interval_requests": request["pause"], "retries": 0,
        "extractor_retries": 0,
        "js_runtimes": js_runtime_options(),
        "extractor_args": {"youtube": {"lang": ["en-GB"]}},
    }

    # A fresh downloader gives each feed its own cookies and request pacing.
    # https://github.com/yt-dlp/yt-dlp/blob/2026.10.26/yt_dlp/extractor/common.py#L871
    with YoutubeDL(cast(Any, options)) as provider:
        downloader: Any = provider
        downloader.urlopen = partial(_open_request, downloader.urlopen)
        downloader.cookiejar = cookie_jar(request["cookies"])
        extractor = downloader.get_info_extractor("YoutubeTab")
        extractor.initialize()

        return _read_pages(
            extractor, YouTubeFeed(**request["feed"]),
            request["region"], request["max_pages"], _read_page_decision,
        )


def _worker() -> None:
    from yt_dlp.utils import YoutubeDLError  # type: ignore[import-untyped]

    while line := sys.stdin.readline():
        try:
            reason = _collect_request(json.loads(line))
            emit({"event": "done", "reason": reason})
        except ListingFailure as error:
            emit({"event": "error", "error_type": str(error)})
        except YoutubeDLError:
            emit({"event": "error", "error_type": ListingReason.EXTRACTOR})
        except Exception:
            emit({"event": "error", "error_type": ListingReason.UNKNOWN})


if __name__ == "__main__" and sys.argv[1:] == ["--worker"]:
    _worker()
