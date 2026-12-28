"""Discover saved playlist cards and revisit bounded sets of playlists."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator, Mapping, Sequence
from typing import Any

from dank.config import YouTubeSettings
from dank.scrape.types import ScrapeBatch
from dank.youtube import VIDEO_ID, payload_object

from .payloads import YouTubeFeed, as_dict, objects
from .playlist_lockups import watch_endpoint
from .playlists import LIBRARY_URL, playlist_capture, playlist_metadata
from .ytdlp_listings import ListingFailure, ListingStopped, collect_listing
from .ytdlp_playlists import PLAYLIST_TIMEOUT_SECONDS, collect_playlist

LIBRARY_TIMEOUT_SECONDS = 180.0
LIBRARY_CHECK_LIMIT = 8
LIBRARY_CARD_LIMIT = 1000
LIBRARY_PAGE_LIMIT = 100
CATALOG_TIMEOUT_SECONDS = 60.0


def is_dynamic_mix(card: dict[str, Any]) -> bool:
    """Only classify a library card with a matching primary queue action."""
    identifier = card["playlist_id"]

    if not identifier.startswith("RD"):
        return False

    raw = payload_object(card.get("payload"))
    lockup = as_dict(raw.get("lockupViewModel"))
    action = watch_endpoint(lockup)
    seed = action.get("videoId")

    if (
        lockup.get("contentType") != "LOCKUP_CONTENT_TYPE_PLAYLIST"
        or lockup.get("contentId") != identifier
        or action.get("playlistId") != identifier
        or not isinstance(seed, str) or not VIDEO_ID.fullmatch(seed)
    ):
        return False

    # Ordinary fixed playlists also have watch actions. Require a Mix icon
    # or the explicit playback queue for the exact seed video.
    return (
        identifier == "RD" + seed and action.get("continuePlayback") is True
    ) or any(node.get("imageName") == "MIX" for node in objects(lockup))


async def collect_playlist_library(
    settings: YouTubeSettings, known: Mapping[str, dict[str, Any]], *,
    cookies: Sequence[Mapping[str, object]], excluded: set[str],
) -> AsyncIterator[ScrapeBatch]:
    loop = asyncio.get_running_loop()
    deadline = loop.time() + LIBRARY_TIMEOUT_SECONDS
    failure: Exception | None = None

    if settings.authenticated:
        found: dict[str, dict[str, Any]] = {}

        def receive(event: dict[str, Any]) -> None:
            if event.get("event") == "playlist":
                card = event["raw"]
                identifier = str(card["playlist_id"])

                if (identifier not in found
                        and len(found) >= LIBRARY_CARD_LIMIT):
                    raise ListingStopped("playlist library card limit")

                found[identifier] = card

        try:
            reason = await collect_listing(
                YouTubeFeed(LIBRARY_URL, "Playlist library", "library"),
                settings, receive, cookies=cookies,
                timeout_seconds=CATALOG_TIMEOUT_SECONDS,
                max_pages=LIBRARY_PAGE_LIMIT,
            )

            if reason != "listing exhausted":
                failure = ListingFailure(reason)
        except Exception as error:
            failure = error

        cards = tuple(found.values())
    else:
        cards = tuple(known.values())

    # Configured URLs have already taken the explicit playlist path.
    mixes = {
        card["playlist_id"] for card in cards
        if card["playlist_id"] not in excluded and (
            (not settings.authenticated
             and card.get("status") == "dynamic_mix")
            or is_dynamic_mix(card)
        )
    }

    # Persist captured cards before the slower individual playlist checks.
    yield ScrapeBatch(
        [], [], youtube_playlists=tuple(
            playlist_capture(card["playlist_id"], playlist_metadata(
                card["playlist_id"], {}, fallback=card,
            ), (), status=(
                "dynamic_mix" if card["playlist_id"] in mixes
                else "not_collected"
            )) for card in cards
        ),
        youtube_playlist_order=(
            tuple(card["playlist_id"] for card in cards)
            if settings.authenticated and failure is None else None
        ),
    )

    if failure is not None:
        raise failure

    skipped = excluded | mixes
    targets = sorted(
        (card for card in cards if card["playlist_id"] not in skipped),
        key=lambda card: str(known.get(card["playlist_id"], {}).get(
            "checked_at", "",
        )),
    )

    for card in targets[:LIBRARY_CHECK_LIMIT]:
        remaining = deadline - loop.time()

        if remaining < 3:
            break

        result = await collect_playlist(
            card["url"], settings, cookies=cookies, fallback=card,
            timeout_seconds=min(remaining, PLAYLIST_TIMEOUT_SECONDS),
        )
        yield ScrapeBatch([], [], youtube_playlists=(result,))
