"""Scope public playlist lockups to the selected playlist's membership."""

from __future__ import annotations

from typing import Any, cast

from dank.youtube import VIDEO_ID

from .payloads import as_dict


def watch_endpoint(lockup: dict[str, Any]) -> dict[str, Any]:
    context = as_dict(as_dict(lockup.get("rendererContext")).get(
        "commandContext",
    ))
    command = as_dict(as_dict(context.get("onTap")).get("innertubeCommand"))

    return as_dict(command.get("watchEndpoint"))


def selected_lockup_items(
    section: dict[str, Any], identifier: str,
) -> list[dict[str, Any]] | None:
    if not identifier or section.get("targetId") != "VL" + identifier:
        return None

    sections = section.get("contents", [])
    groups = [
        group for item in sections
        if (group := as_dict(as_dict(item).get("itemSectionRenderer")))
        and group.get("targetId") == identifier
    ]

    if not any("lockupViewModel" in item for group in groups
               for item in group.get("contents", [])):
        return None

    if len(groups) != 1:
        raise ValueError("Ambiguous playlist membership section")

    items = list(groups[0]["contents"])

    # Inner tokens continue membership. A section-level token can return
    # additional sections, including YouTube's empty recommendations trailer.
    if not any("continuationItemViewModel" in item for item in items):
        items.extend(
            item for item in sections if "continuationItemViewModel" in item
        )

    return items


def lockup_page_items(
    items: list[dict[str, Any]], identifier: str,
) -> tuple[tuple[dict[str, Any], ...], str]:
    entries: list[dict[str, Any]] = []
    token = ""

    for item in items:
        if token:
            raise ValueError("Unexpected item after playlist continuation")

        if continuation := as_dict(item.get("continuationItemViewModel")):
            command = as_dict(continuation.get("continuationCommand"))
            inner = as_dict(command.get("innertubeCommand"))
            value = as_dict(inner.get("continuationCommand")).get("token")

            if not isinstance(value, str) or not value:
                raise ValueError("Missing playlist continuation token")

            token = value
            continue

        lockup = as_dict(item.get("lockupViewModel"))
        endpoint = watch_endpoint(lockup)
        video = lockup.get("contentId")

        if (lockup.get("contentType") != "LOCKUP_CONTENT_TYPE_VIDEO"
                or not isinstance(video, str) or not VIDEO_ID.fullmatch(video)
                or endpoint.get("videoId") != video
                or endpoint.get("playlistId") != identifier):
            raise ValueError("Unrecognized playlist membership card")

        entries.append({"lockupViewModel": lockup})

    return tuple(entries), token


def scoped_lockup_continuation(
    response: dict[str, Any], identifier: str,
) -> dict[str, Any]:
    members: list[list[dict[str, Any]]] = []

    for key in ("onResponseReceivedActions", "onResponseReceivedEndpoints"):
        for action in response.get(key, []):
            for kind in (
                "appendContinuationItemsAction",
                "reloadContinuationItemsCommand",
            ):
                change = as_dict(as_dict(action).get(kind))
                items = change.get("continuationItems")
                target = change.get("targetId")

                if not isinstance(items, list):
                    continue

                items = cast(list[dict[str, Any]], items)

                if target == identifier:
                    members.append(items)
                elif target == "VL" + identifier:
                    scoped = selected_lockup_items(
                        {"targetId": target, "contents": items}, identifier,
                    )

                    if scoped is not None:
                        members.append(scoped)

    if len(members) == 1:
        items = members[0]
    elif not members and not any(response.get(key) for key in (
        "onResponseReceivedActions", "onResponseReceivedEndpoints",
        "continuationContents",
    )) and any(
        param.get("key") == "GetRecommendedMusicPlaylists_rid"
        for service in as_dict(response.get("responseContext")).get(
            "serviceTrackingParams", [],
        ) for param in service.get("params", [])
    ):
        # The pinned yt-dlp playlist extractor recognizes this terminal reply.
        items = []
    else:
        raise ValueError("Missing or ambiguous playlist continuation target")

    # yt-dlp also consumes this response to choose its next request. Return
    # only the matched action so a suggestion's token cannot take its place.
    return {
        "responseContext": response.get("responseContext", {}),
        "onResponseReceivedActions": [{"appendContinuationItemsAction": {
            "targetId": identifier, "continuationItems": items,
        }}],
    }
