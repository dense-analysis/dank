"""Bounded queries over YouTube observations and link indexes."""

from __future__ import annotations

from typing import Any

from dank.api.youtube.model import (
    RECOMMENDATIONS_FEED as RECOMMENDATIONS_FEED,
    YouTubeFilters as YouTubeFilters,
    decode_youtube_cursor as decode_youtube_cursor,
    encode_youtube_cursor as encode_youtube_cursor,
    youtube_cursor_snapshot as youtube_cursor_snapshot,
)


def build_youtube_query(
    filters: YouTubeFilters, *, count: bool = False,
    configured_channels: tuple[str, ...] = (),
    paginate: bool = True, snapshot_time: str = "",
) -> tuple[str, dict[str, Any]]:
    snapshot_time = (
        youtube_cursor_snapshot(filters)
        if filters.cursor and filters.feed == RECOMMENDATIONS_FEED
        else snapshot_time
    )
    params: dict[str, Any] = {"limit": filters.limit + 1}
    conditions: list[str] = []
    table = _listing_table(
        filters, snapshot_time, count=count, paginate=paginate,
    )

    if snapshot_time:
        params["snapshot_time"] = snapshot_time

    if filters.channel_scope == "configured":
        conditions.append(
            "(JSONExtractString(payload, 'channel_id') IN %(configured)s "
            "OR JSONExtractString(payload, 'channel_url') IN %(configured)s)"
            if configured_channels else "0",
        )
        params["configured"] = configured_channels

    if filters.feed and filters.feed != "linked":
        params["feed"] = filters.feed

        if filters.cursor:
            params["snapshot_time"] = youtube_cursor_snapshot(filters)

    for key, value, condition in (
        ("kind", filters.kind, "kind = %(kind)s"),
        ("id", filters.item_id, "item_id = %(id)s"),
        ("channel", filters.channel,
         "(JSONExtractString(payload, 'channel_id') = %(channel)s OR "
         "JSONExtractString(payload, 'channel_url') = %(channel)s)"),
        ("q", filters.q,
         "positionCaseInsensitiveUTF8(concat("
         "JSONExtractString(payload, 'title'), ' ', "
         "JSONExtractString(payload, 'text'), ' ', "
         "JSONExtractString(payload, 'channel_name'), ' ', "
         "search_text), %(q)s) > 0"),
    ):
        if value:
            conditions.append(condition)
            params[key] = value

    order_by = "observed_at DESC, position ASC, item_id DESC"
    cursor_columns = "(observed_at, -toInt64(position), item_id)"
    cursor_values = (
        "(parseDateTime64BestEffort(%(cursor_time)s, 3), "
        "-toInt64(%(cursor_position)s), %(cursor_id)s)"
    )
    comparison = "<"

    if filters.sort == "oldest":
        order_by = "observed_at ASC, position DESC, item_id ASC"
        comparison = ">"
    elif filters.sort == "most-linked":
        order_by = "reference_count DESC, observed_at DESC, item_id DESC"
        cursor_columns = "(reference_count, observed_at, item_id)"
        cursor_values = (
            "(%(cursor_count)s, "
            "parseDateTime64BestEffort(%(cursor_time)s, 3), %(cursor_id)s)"
        )

    if filters.cursor and not count and paginate:
        timestamp, item_id, position, reference_count = decode_youtube_cursor(
            filters,
        )
        conditions.append(f"{cursor_columns} {comparison} {cursor_values}")
        params.update(cursor_time=timestamp, cursor_id=item_id,
                      cursor_position=position, cursor_count=reference_count)

    where = " WHERE " + " AND ".join(conditions) if conditions else ""
    select = "count() AS total" if count else "*"
    order = ("" if count or not paginate
             else f" ORDER BY {order_by} LIMIT %(limit)s")

    return f"SELECT {select} FROM ({table}){where}{order}", params


def _listing_table(
    filters: YouTubeFilters, snapshot_time: str, *,
    count: bool, paginate: bool,
) -> str:
    simple_feed = (
        filters.feed != "linked" and not filters.item_id
        and not filters.q and not filters.channel
        and filters.channel_scope != "configured"
    )

    # Totals over ordinary feeds need only the latest kind per item.
    if count and simple_feed:
        return (
            "SELECT item_id, argMax(d.kind, d.observed_at) AS kind "
            "FROM youtube_discoveries AS d"
            f"{_feed_where(filters, snapshot_time)} GROUP BY item_id"
        )

    first_page = (
        simple_feed and paginate and not filters.cursor
        and filters.sort == "newest"
    )
    items = (
        _feed_items(filters, snapshot_time, first_page=True)
        if first_page else _items_table(filters, snapshot_time)
    )

    return _metadata_items(
        items, prefer_metadata=(
            filters.feed == "linked"
            or bool(filters.item_id and not filters.feed)
        ),
    )


def _feed_where(filters: YouTubeFilters, snapshot_time: str) -> str:
    # Ranked feeds retain one captured run; home recommendations span history.
    # Apply the fixed cutoff before selecting each item's latest observation.
    snapshot_bound = (
        " AND observed_at <= "
        "parseDateTime64BestEffort(%(snapshot_time)s, 3)"
        if filters.cursor or snapshot_time else ""
    )
    where = (
        " WHERE feed_url = %(feed)s AND (feed_kind = 'channel' OR "
        "run_id = (SELECT argMax(run_id, observed_at) "
        "FROM youtube_discoveries WHERE feed_url = %(feed)s"
        f"{snapshot_bound}))"
        if filters.feed else (
            " WHERE d.observed_at <= "
            "parseDateTime64BestEffort(%(snapshot_time)s, 3)"
            if snapshot_time else ""
        )
    )

    if filters.feed == RECOMMENDATIONS_FEED:
        where = " WHERE d.feed_url = %(feed)s"

    if snapshot_time and filters.feed:
        where += (
            " AND d.observed_at <= "
            "parseDateTime64BestEffort(%(snapshot_time)s, 3)"
        )

    return where


def _latest_discoveries(where: str, boundary: str = "") -> str:
    # Use narrow keys for the history scan. Repeat the scope for ties across
    # feeds, keeping all ranks at the latest timestamp for position selection.
    return (
        "FROM youtube_discoveries AS d PREWHERE (d.item_id, d.observed_at) "
        "IN (SELECT item_id, max(d.observed_at) FROM youtube_discoveries AS d"
        f"{where} GROUP BY item_id{boundary}){where} GROUP BY item_id"
    )


def _feed_items(
    filters: YouTubeFilters, snapshot_time: str = "", *,
    first_page: bool = False,
) -> str:
    where = _feed_where(filters, snapshot_time)
    boundary = ""

    if first_page:
        # Include the entire last timestamp. Only the payload tells us how
        # to order tied discoveries, and a page can split a single capture.
        if filters.kind:
            boundary = " HAVING argMax(d.kind, d.observed_at) = %(kind)s"

        boundary += (
            " ORDER BY max(d.observed_at) DESC LIMIT %(limit)s WITH TIES"
        )

    position = (
        "if(d.feed_kind != 'hype' AND "
        "JSONExtractUInt(d.payload, 'discovery', 'position') > 0, "
        "JSONExtractUInt(d.payload, 'discovery', 'position'), "
        "if(d.rank = 0, 4294967295, d.rank))"
    )

    return (
        "SELECT item_id, argMax(d.kind, d.observed_at) AS kind, "
        "max(d.observed_at) AS observed_at, "
        "argMax(d.payload, d.observed_at) AS payload, '' AS search_text, "
        f"argMax({position}, (d.observed_at, -toInt64({position}))) "
        "AS position, toUInt64(0) AS reference_count "
        + _latest_discoveries(where, boundary)
    )


def _linked_items(snapshot_time: str = "") -> str:
    # The index keeps paging independent of source payload size.
    bound = (
        " WHERE youtube_reference_evidence.observed_at <= "
        "parseDateTime64BestEffort(%(snapshot_time)s, 3)"
        if snapshot_time else ""
    )

    discovered_bound = bound.replace("youtube_reference_evidence.", "d.")

    return (
        "SELECT concat('video:', links.video_id) AS item_id, "
        "if(empty(discovered.kind), links.kind, discovered.kind) AS kind, "
        "links.observed_at AS observed_at, discovered.payload AS payload, "
        "links.search_text AS search_text, toUInt32(0) AS position, "
        "links.reference_count AS reference_count FROM ("
        "SELECT video_id, max(observed_at) AS observed_at, "
        "uniqExact(tuple(domain, post_id, "
        "youtube_reference_evidence.kind, reference_id)) "
        "AS reference_count, "
        "if(countIf(format_hint = 'short') > 0, 'short', 'video') AS kind, "
        "arrayStringConcat(groupUniqArray(100)(concat(title, ' ', excerpt)), "
        "' ') AS search_text "
        f"FROM youtube_reference_evidence FINAL{bound} "
        "GROUP BY video_id) AS links "
        "LEFT JOIN ("
        "SELECT item_id, argMax(d.kind, d.observed_at) AS kind, "
        "argMax(d.payload, d.observed_at) AS payload "
        + _latest_discoveries(discovered_bound)
        + ") AS discovered ON discovered.item_id = "
        "concat('video:', links.video_id)"
    )


def _items_table(filters: YouTubeFilters, snapshot_time: str = "") -> str:
    if filters.feed == "linked":
        return _linked_items(snapshot_time)

    if filters.item_id and not filters.feed:
        # A shared detail link also resolves a video only found in other posts.
        return (
            "SELECT item_id, argMax(i.kind, i.observed_at) AS kind, "
            "max(i.observed_at) AS observed_at, "
            "argMax(i.payload, i.observed_at) AS payload, "
            "argMax(i.search_text, i.observed_at) AS search_text, "
            "toUInt32(0) AS position, "
            "max(i.reference_count) AS reference_count "
            "FROM ("
            + _feed_items(filters) + " UNION ALL " + _linked_items()
            + ") AS i GROUP BY item_id"
        )

    return _feed_items(filters, snapshot_time)


def _metadata_items(items: str, *, prefer_metadata: bool = False) -> str:
    # Feed captures own their title. Metadata fills gaps and carries its own
    # capture state; a failed refresh never erases the last successful preview.
    # clickhouse-connect 0.8 interprets brace/colon spans as server parameters;
    # construct empty JSON without braces so ordinary filters still bind.
    captured = "if(empty(i.payload), toJSONString(map()), i.payload)"
    metadata = "if(empty(m.payload), toJSONString(map()), m.payload)"
    combined = (
        f"JSONMergePatch({captured}, {metadata})" if prefer_metadata else
        "if(notEmpty(JSONExtractString(i.payload, 'title')), "
        f"JSONMergePatch({metadata}, {captured}), "
        f"JSONMergePatch({captured}, {metadata}))"
    )

    return (
        "SELECT i.item_id AS item_id, i.kind AS kind, "
        "i.observed_at AS observed_at, i.search_text AS search_text, "
        "i.reference_count AS reference_count, "
        f"i.position AS position, {combined} AS payload "
        "FROM (" + items + ") AS i LEFT JOIN ("
        "SELECT v.video_id AS video_id, JSONMergePatch("
        "if(empty(argMaxIf(v.payload, v.observed_at, v.status = 'captured')), "
        "toJSONString(map()), "
        "argMaxIf(v.payload, v.observed_at, v.status = 'captured')), "
        "argMax(v.payload, v.observed_at)) AS payload "
        "FROM youtube_video_metadata AS v GROUP BY v.video_id"
        ") AS m ON i.item_id = concat('video:', m.video_id)"
    )
