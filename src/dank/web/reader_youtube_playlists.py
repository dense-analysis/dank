"""Snapshot-bound browsing of saved YouTube playlists and their occurrences."""

from __future__ import annotations

import datetime as dt
import json
import pathlib
from typing import Any

from dank.api.youtube.model import (
    PlaylistPage,
    parse_cursor as parse_cursor,
)
from dank.storage.clickhouse import ClickHouseClient, parse_datetime
from dank.web.reader_youtube import (  # pyright: ignore[reportPrivateUsage]
    _http_url,  # pyright: ignore[reportPrivateUsage]
    youtube_items,
)
from dank.web.reader_youtube_query import YouTubeFilters
from dank.youtube import VIDEO_ID, payload_object, playlist_listing_labels


def latest_playlists_query(*, individual: bool = False) -> str:
    selected = " AND playlist_id = %(playlist_id)s" if individual else ""

    return (
        "SELECT * FROM youtube_playlists WHERE checked_at <= "
        "parseDateTime64BestEffort(%(snapshot)s, 6)" + selected
        + " ORDER BY checked_at DESC LIMIT 1 BY playlist_id"
    )


def library_query(
    page: PlaylistPage,
    *,
    count: bool = False,
) -> tuple[str, dict[str, Any]]:
    params: dict[str, Any] = {"snapshot": page.snapshot}
    conditions: list[str] = []

    if page.q:
        conditions.append(
            "positionCaseInsensitiveUTF8(concat(title, ' ', "
            "description, ' ', channel_name), %(q)s) > 0",
        )
        params["q"] = page.q

    if isinstance(page.after, tuple) and not count:
        conditions.append(
            "(sort_key, playlist_id) > (%(after_key)s, %(after_id)s)",
        )
        params.update(after_key=page.after[0], after_id=page.after[1])

    select = "count() AS total" if count else "*"
    where = " WHERE " + " AND ".join(conditions) if conditions else ""
    order = (
        ""
        if count
        else (" ORDER BY sort_key ASC, playlist_id ASC LIMIT %(limit)s")
    )
    params["limit"] = page.limit + 1

    key = "lowerUTF8(title)"

    if page.sort == "recent":
        library = (
            "SELECT any(playlist_ids) FROM (SELECT playlist_ids "
            "FROM youtube_playlist_library WHERE observed_at <= "
            "parseDateTime64BestEffort(%(snapshot)s, 6) "
            "ORDER BY observed_at DESC LIMIT 1)"
        )
        rank = f"indexOf(({library}), playlist_id)"
        # Source positions are authoritative. Archived/configured playlists
        # absent from that library follow it alphabetically.
        key = (
            f"concat(leftPad(toString(if({rank} = 0, 4294967295, "
            f"{rank})), 10, '0'), lowerUTF8(title))"
        )

    ordered = f"SELECT *, {key} AS sort_key FROM ({latest_playlists_query()})"

    return f"SELECT {select} FROM ({ordered}){where}{order}", params


def playlist_metadata(row: dict[str, Any]) -> dict[str, Any]:
    status = str(row.get("status") or "not_collected")
    count = row.get("reported_count")
    identifier = str(row["playlist_id"])
    url = "https://www.youtube.com/playlist?list=" + identifier

    if (status == "dynamic_mix" and identifier.startswith("RD")
            and VIDEO_ID.fullmatch(identifier[2:])):
        url = (f"https://www.youtube.com/watch?v={identifier[2:]}"
               f"&list={identifier}")

    return {
        "id": identifier,
        "title": str(row.get("title") or "Untitled playlist"),
        "url": url,
        "description": str(row.get("description") or ""),
        "thumbnail_url": _http_url(row.get("thumbnail_url")),
        "channel": {
            "id": str(row.get("channel_id") or ""),
            "name": str(row.get("channel_name") or ""),
            "url": _http_url(row.get("channel_url")) or "",
        },
        "video_count": int(count) if count is not None else None,
        "collected_count": int(row.get("entry_count") or 0),
        "status": status, "complete": status == "complete",
        "observed_at": _timestamp(row.get("observed_at")),
        "checked_at": _timestamp(row.get("checked_at")),
        "order": str(row.get("sort_order") or "YouTube order"),
        "snapshot_id": str(row.get("snapshot_hash") or ""),
    }


def _timestamp(value: object) -> str:
    timestamp = parse_datetime(value)

    return timestamp.isoformat() if timestamp else ""


async def playlist_snapshot_time(
    client: ClickHouseClient,
    playlist_id: str = "",
) -> str:
    # A capture can finish before its rows are published. Freeze on a persisted
    # check, so publishing that in-flight capture cannot change a later page.
    where = " WHERE playlist_id = %(playlist_id)s" if playlist_id else ""
    query = (
        "SELECT max(checked_at) AS snapshot_time FROM youtube_playlists"
        + where
    )

    if not playlist_id:
        query = (
            "SELECT max(snapshot_time) AS snapshot_time FROM ("
            + query
            + " UNION ALL SELECT max(observed_at) AS snapshot_time "
            "FROM youtube_playlist_library)"
        )

    result = await client.fetch_json(query, {"playlist_id": playlist_id})
    value = result.rows[0].get("snapshot_time") if result.rows else None

    return _timestamp(value) or (
        dt.datetime.fromtimestamp(0, dt.UTC).isoformat()
    )


def playlist_entries_query(
    playlist_id: str, snapshot_hash: str, page: PlaylistPage,
    *, count: bool = False,
) -> tuple[str, dict[str, Any]]:
    conditions = ["playlist_id = %(playlist_id)s",
                  "snapshot_hash = %(snapshot_hash)s"]
    params: dict[str, Any] = {
        "playlist_id": playlist_id, "snapshot_hash": snapshot_hash,
    }

    if page.q:
        conditions.append(
            "positionCaseInsensitiveUTF8(concat(title, ' ', channel_name, "
            "' ', channel_url), %(q)s) > 0",
        )
        params["q"] = page.q

    select, order = "count() AS total", ""

    if not count:
        select = "*"
        conditions.append("position > %(after)s")
        params.update(after=page.after or 0, limit=page.limit + 1)
        order = " ORDER BY position ASC LIMIT %(limit)s"

    return (
        f"SELECT {select} FROM youtube_playlist_entries FINAL WHERE "
        + " AND ".join(conditions) + order,
        params,
    )


async def playlist_items(
    client: ClickHouseClient,
    assets_dir: pathlib.Path,
    rows: list[dict[str, Any]],
    playlist: dict[str, Any],
) -> list[dict[str, Any]]:
    adapted = [_entry_row(row, playlist["observed_at"]) for row in rows]
    items = await youtube_items(
        client, adapted, YouTubeFilters(feed=str(playlist["url"])), assets_dir,
    )

    for item, row in zip(items, rows, strict=True):
        available = bool(row["available"]) and bool(
            VIDEO_ID.fullmatch(str(row["video_id"])),
        )
        item.update(
            playlist_position=int(row["position"]),
            playlist_entry_id=str(row["entry_id"]), available=available,
        )

        if not available:
            item.update(video_url=None, url="")

    return items


def _entry_row(row: dict[str, Any], observed_at: object) -> dict[str, Any]:
    video_id = str(row["video_id"])
    valid = bool(VIDEO_ID.fullmatch(video_id))
    payload = payload_object(row.get("payload"))
    payload.update(playlist_listing_labels(payload))
    payload.update({
        key: row.get(key) or payload.get(key) or "" for key in (
            "title", "channel_id", "channel_name", "channel_url",
            "thumbnail_url",
        )
    })
    if not payload["title"] and not row["available"]:
        payload["title"] = "Unavailable video"

    seconds = row.get("duration_seconds")

    if seconds is not None:
        minutes, remainder = divmod(max(0, int(seconds)), 60)
        hours, minutes = divmod(minutes, 60)
        payload["duration_text"] = (
            f"{hours}:{minutes:02}:{remainder:02}" if hours
            else f"{minutes}:{remainder:02}"
        )

    is_short = isinstance(payload.get("shortsLockupViewModel"), dict)

    return {
        "item_id": ("video:" + video_id if valid
                    else "unavailable:" + str(row["position"])),
        "kind": "short" if is_short else "video",
        "observed_at": observed_at,
        "payload": json.dumps(payload),
    }
