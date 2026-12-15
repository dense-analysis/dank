from __future__ import annotations

import json
from typing import Any
from unittest.mock import Mock

import pytest
from yt_dlp import YoutubeDL  # type: ignore[import-untyped]
from yt_dlp.extractor.youtube import YoutubeTabIE  # type: ignore

from dank.scrape.youtube.playlists import playlist_capture, playlist_posts
from dank.scrape.youtube.ytdlp_playlists import (
    PlaylistResponseCapture,
    install_playlist_capture,
)
from tests.scrape.test_youtube_playlists import Client
from tests.scrape.test_youtube_ytdlp_playlists import IDENTIFIER, URL, data


def card(
    video: str, occurrence: str, *, playlist: str = IDENTIFIER,
) -> dict[str, Any]:
    return {"lockupViewModel": {
        "contentId": video, "contentType": "LOCKUP_CONTENT_TYPE_VIDEO",
        "metadata": {"lockupMetadataViewModel": {"title": {"content": video}}},
        "rendererContext": {"commandContext": {"onTap": {"innertubeCommand": {
            "watchEndpoint": {"videoId": video, "playlistId": playlist,
                              "playlistSetVideoId": occurrence},
        }}}},
    }}


def token(value: str) -> dict[str, Any]:
    return {"continuationItemViewModel": {"continuationCommand": {
        "innertubeCommand": {"continuationCommand": {"token": value}},
    }}}


def section(playlist: str, items: list[dict[str, Any]]) -> dict[str, Any]:
    return {"itemSectionRenderer": {"targetId": playlist, "contents": items}}


def initial(items: list[dict[str, Any]]) -> dict[str, Any]:
    page = data([])
    tab = page["contents"]["twoColumnBrowseResultsRenderer"]["tabs"][0]
    tab["tabRenderer"]["content"] = {"sectionListRenderer": {
        "targetId": "VL" + IDENTIFIER, "contents": [
            section("suggestions", [card("ccccccccccc", "x"), token("bad")]),
            section(IDENTIFIER, items), token("second"),
        ],
    }}

    return page


def action(target: str, items: list[dict[str, Any]]) -> dict[str, Any]:
    return {"appendContinuationItemsAction": {
        "targetId": target, "continuationItems": items,
    }}


def test_pinned_extractor_keeps_playlist_occurrences_and_ignores_suggestions(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    first, duplicate, third = [
        card(video, occurrence) for video, occurrence in [
            ("aaaaaaaaaaa", "one"), ("aaaaaaaaaaa", "two"),
            ("bbbbbbbbbbb", "three"),
        ]
    ]
    first["lockupViewModel"]["metadata"]["lockupMetadataViewModel"].update(
        metadata={"contentMetadataViewModel": {"metadataRows": [{
            "metadataParts": [
                {"accessibilityLabel": "12 million views"},
                {"accessibilityLabel": "9 years ago"},
            ],
        }]}},
    )
    source = initial([first])
    monkeypatch.setattr(YoutubeTabIE, "_extract_data", Mock(
        return_value=(source, {}),
    ))
    replies = [
        {"onResponseReceivedActions": [
            action("suggestions", [card("ccccccccccc", "x"), token("bad")]),
            action(IDENTIFIER, [duplicate, token("third")]),
        ]},
        {"onResponseReceivedEndpoints": [
            action("VL" + IDENTIFIER, [section(IDENTIFIER, [third])]),
        ]},
    ]
    browse = Mock(side_effect=replies)
    monkeypatch.setattr(YoutubeTabIE, "_extract_response", browse)
    events: list[dict[str, Any]] = []
    capture = PlaylistResponseCapture(IDENTIFIER, events.append, 100)
    opts: Any = {"quiet": True, "extract_flat": True,
                 "compat_opts": ["no-youtube-unavailable-videos"]}

    with YoutubeDL(opts) as provider:
        install_playlist_capture(provider, capture)
        result: Any = provider.extract_info(URL, download=False, process=False)
        assert [item["id"] for item in result["entries"]] == [
            "aaaaaaaaaaa", "aaaaaaaaaaa", "bbbbbbbbbbb",
        ]

    assert [call.kwargs["query"]["continuation"]
            for call in browse.call_args_list] == ["second", "third"]
    assert not capture.token
    raws = [event["raw"] for event in events if event["event"] == "entry"]
    assert raws == [first, duplicate, third]
    saved = playlist_capture(IDENTIFIER, events[0]["raw"], raws)
    assert [entry["entry_id"] for entry in saved.entries] == [
        "one", "two", "three",
    ]
    posts = [json.loads(post.payload) for post in playlist_posts(saved)]
    assert [post["renderer"] for post in posts] == raws
    assert posts[0]["views_text"] == "12 million views"
    assert posts[0]["published_text"] == "9 years ago"


@pytest.mark.parametrize("bad", [
    {"responseContext": {}},
    {"onResponseReceivedActions": [
        action("suggestions", [card("ccccccccccc", "x")]),
    ]},
    {"onResponseReceivedActions": [
        action(IDENTIFIER, [card("ccccccccccc", "x", playlist="other")]),
    ]},
    {"onResponseReceivedActions": [action(IDENTIFIER, [token("second")])]},
])
async def test_failed_continuation_preserves_published_lockup_snapshot(
    bad: dict[str, Any],
) -> None:
    events: list[dict[str, Any]] = []
    capture = PlaylistResponseCapture(IDENTIFIER, events.append, 100)
    one, two = card("aaaaaaaaaaa", "one"), card("aaaaaaaaaaa", "two")
    capture.initial(initial([one]))
    meta = events[0]["raw"]
    previous = playlist_capture(IDENTIFIER, meta, [one, two], exhausted=True)
    client = Client()
    _, old = await client.prepare(previous)
    client.previous = old

    with pytest.raises(ValueError):
        capture.page(bad)

    partial = playlist_capture(
        IDENTIFIER, meta, [event["raw"] for event in events
                           if event["event"] == "entry"], status="partial",
    )
    batch, checked = await client.prepare(partial)

    assert not batch.posts
    assert checked[0]["status"] == "partial"
    assert checked[0]["snapshot_hash"] == old[0]["snapshot_hash"]
    assert checked[0]["entry_count"] == 2


def test_recommendations_trailer_exhausts_scoped_playlist() -> None:
    capture = PlaylistResponseCapture(IDENTIFIER, lambda _: None, 100)
    capture.initial(initial([card("aaaaaaaaaaa", "one")]))
    capture.page({"responseContext": {"serviceTrackingParams": [{"params": [
        {"key": "GetRecommendedMusicPlaylists_rid", "value": "fixture"},
    ]}]}})
    assert capture.count == 1 and not capture.token
