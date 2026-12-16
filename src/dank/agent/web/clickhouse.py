"""The only database operations exposed to the agent, all fixed SELECTs."""

import asyncio
from pathlib import Path
from typing import Any

from dank.agent.evidence import (
    EvidenceRow,
    ImageResult,
    PostImage,
    PostSearch,
    SearchPage,
)
from dank.agent.images import MAX_ASSET_BYTES, thumbnail
from dank.errors import InvalidInput
from dank.storage.clickhouse import ClickHouseClient

# A passage per row keeps broad searches within a modest context budget.
EXCERPT_CHARS = 1600
MATCH_LEAD_CHARS = 240


class PostCollection:
    def __init__(self, client: ClickHouseClient, assets_dir: Path) -> None:
        self.client = client
        self.assets_dir = assets_dir

    async def search(self, request: PostSearch) -> SearchPage:
        match request.dataset:
            case "posts":
                table = "posts FINAL"
                time_column = "created_at"
                title = "title"
                body = "decodeHTMLComponent(extractTextFromHTML(html))"
                categories = "categories.name"
            case "captures":
                table = "raw_posts"
                time_column = "scraped_at"
                title = "JSONExtractString(payload, 'title')"
                body = "payload"
                categories = "CAST([], 'Array(String)')"

        conditions: list[str] = []
        params: dict[str, Any] = request.model_dump(mode="json")

        for key in ("domain", "post_id"):
            if params[key]:
                conditions.append(f"{key} = %({key})s")

        for key, op in (("start", ">="), ("end", "<")):
            if params[key]:
                conditions.append(
                    f"{time_column} {op} parseDateTime64BestEffort"
                    f"(%({key})s, 3, 'UTC')",
                )

        excerpt_start = "1"

        if request.query:
            # Keep matches late in an article visible in the excerpt.
            position = f"positionCaseInsensitiveUTF8({body}, %(query)s)"
            excerpt_start = (
                f"greatest(1, toInt64({position})-{MATCH_LEAD_CHARS})"
            )
            conditions.append(
                f"positionCaseInsensitiveUTF8(concat({title}, ' ', {body}),"
                " %(query)s) > 0",
            )

        if request.category:
            conditions.append("has(categories.name, %(category)s)")

        where = " AND ".join(conditions) or "1"
        params["fetch"] = request.limit + 1
        sample = (
            "LIMIT %(per_domain)s BY domain " if request.per_domain else ""
        )
        result = await self.client.fetch_json(
            f"SELECT domain, post_id, url, leftUTF8({title}, 300) AS heading, "
            f"{time_column} AS timestamp, {categories} AS labels, "
            f"substringUTF8({body}, {excerpt_start}, {EXCERPT_CHARS}) "
            f"AS excerpt FROM {table} WHERE {where} "
            f"ORDER BY {time_column} DESC, domain, post_id, url "
            f"{sample}LIMIT %(fetch)s OFFSET %(offset)s "
            "SETTINGS max_execution_time=20",
            params,
        )
        more = len(result.rows) > request.limit
        offset = request.offset + request.limit

        return SearchPage(
            posts=tuple(
                EvidenceRow(
                    domain=row["domain"],
                    post_id=row["post_id"],
                    url=row["url"],
                    title=row["heading"],
                    timestamp=row["timestamp"],
                    categories=row["labels"],
                    excerpt=row["excerpt"],
                )
                for row in result.rows[: request.limit]
            ),
            next_offset=offset if more and offset <= 10000 else None,
        )

    async def image(self, request: PostImage) -> ImageResult:
        rows = await self.client.fetch_json(
            "SELECT local_path FROM assets FINAL WHERE domain=%(domain)s "
            "AND post_id=%(post_id)s AND startsWith(content_type, 'image/') "
            "ORDER BY url LIMIT 1 OFFSET %(index)s",
            request.model_dump(),
        )

        if not rows.rows or not rows.rows[0]["local_path"]:
            return ImageResult(data_url=None)

        url = await asyncio.to_thread(
            self._thumbnail, rows.rows[0]["local_path"],
        )

        return ImageResult(data_url=url)

    def _thumbnail(self, local_path: str) -> str | None:
        try:
            path = Path(local_path).resolve(strict=True)

            if not path.is_relative_to(self.assets_dir) or not path.is_file():
                return None

            if path.stat().st_size > MAX_ASSET_BYTES:
                return None

            return thumbnail(path)
        except (OSError, InvalidInput, RuntimeError):
            return None
