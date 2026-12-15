from __future__ import annotations

import asyncio
import datetime
import logging
import pathlib
import re
from collections import Counter, deque
from collections.abc import AsyncIterator

from dank.age import parse_age_window
from dank.categories import category_embedding
from dank.category_config import CategorySettings
from dank.config import Settings
from dank.model import Post, PostTrainingData, parse_datetime
from dank.progress import Progress
from dank.storage.clickhouse import ClickHouseClient
from dank.training.decisions import AnswerError, CategoryScorer

logger = logging.getLogger(__name__)
# Bound title evidence consistently with the local embedding input.
MAX_TITLE_CHARS = 512
# Share the candidate buffer across the active domain streams.
CANDIDATE_PAGE_SIZE = 250


async def run_train(
    settings: Settings,
    *,
    age: str = "24h",
    limit: int = 10_000,
    domain_regex: re.Pattern[str] | None = None,
) -> int:
    config = settings.categories

    if not config.definitions or not config.api_key.get_secret_value().strip():
        raise ValueError(
            "Training requires categories.definitions and api_key",
        )

    if limit < 1:
        raise ValueError("Training limit must be positive")

    since = (
        datetime.datetime(1900, 1, 1, tzinfo=datetime.UTC)
        if age.strip().lower() == "all"
        else datetime.datetime.now(datetime.UTC) - parse_age_window(age)
    )
    domains = sorted(
        {
            s.domain
            for s in settings.sources
            if domain_regex is None or domain_regex.search(s.domain)
        },
    )

    if not domains:
        return 0

    async with ClickHouseClient(settings.clickhouse) as client:
        schema = pathlib.Path(__file__).parents[1] / "storage/categories.sql"

        for statement in schema.read_text().split(";"):
            if statement.strip():
                await client.execute(statement)

        async with (
            CategoryScorer(config) as scorer,
            Progress("Training category embeddings"),
        ):
            return await _train_posts(
                client,
                scorer,
                config,
                domains,
                since=since,
                limit=limit,
            )


async def _train_posts(
    client: ClickHouseClient,
    scorer: CategoryScorer,
    config: CategorySettings,
    domains: list[str],
    *,
    since: datetime.datetime,
    limit: int,
) -> int:
    page_size = max(1, CANDIDATE_PAGE_SIZE // len(domains))
    streams = deque(
        _domain_posts(client, domain, since=since, page_size=page_size)
        for domain in domains
    )
    attempts: Counter[str] = Counter()
    labelled: Counter[str] = Counter()
    attempted = 0

    while streams and attempted < limit:
        batch: list[tuple[Post, tuple[float, ...]]] = []
        seen: set[tuple[str, tuple[float, ...]]] = set()

        for _ in range(min(config.concurrency, limit - attempted)):
            if not streams:
                break

            stream = streams.popleft()
            candidate = await anext(stream, None)

            if candidate is None:
                continue

            streams.append(stream)
            post, vector = candidate
            key = (str(post.embedding_algorithm), vector)

            if key not in seen:
                seen.add(key)
                batch.append((post, vector))

        # Finish all writes before propagating a sibling's failure.
        outcomes = await asyncio.gather(*(
            _train_example(client, scorer, config, post, vector)
            for post, vector in batch
        ), return_exceptions=True)

        for (post, _), outcome in zip(batch, outcomes, strict=True):
            if isinstance(outcome, BaseException):
                raise outcome

            if outcome is not None:
                attempted += 1
                attempts[post.domain] += 1
                labelled[post.domain] += int(outcome)

    for domain in domains:
        logger.info(
            "Category training domain=%s attempted=%d labelled=%d",
            domain, attempts[domain], labelled[domain],
        )

    logger.info("Category training complete posts=%d", attempted)

    return attempted


async def _domain_posts(
    client: ClickHouseClient, domain: str, *,
    since: datetime.datetime, page_size: int,
) -> AsyncIterator[tuple[Post, tuple[float, ...]]]:
    cursor: str | None = None

    while True:
        result = await client.fetch_json(
            "SELECT domain, post_id, url, created_at, updated_at, source, "
            "author, title, html, title_embedding, categories, "
            "html_embedding, embedding_algorithm FROM posts FINAL "
            "WHERE domain = %(domain)s AND updated_at >= %(since)s "
            "AND (%(cursor)s IS NULL OR post_id > %(cursor)s) "
            "ORDER BY post_id LIMIT %(page_size)s",
            {
                "domain": domain,
                "since": since,
                "cursor": cursor,
                "page_size": page_size,
            },
        )

        for row in result.rows:
            created_at = parse_datetime(row["created_at"])
            updated_at = parse_datetime(row["updated_at"])

            if created_at is None or updated_at is None:
                raise ValueError("Training post has invalid timestamps")

            post = Post(
                domain=row["domain"], post_id=row["post_id"], url=row["url"],
                created_at=created_at, updated_at=updated_at,
                source=row["source"], author=row["author"], title=row["title"],
                html=row["html"],
                title_embedding=tuple(row["title_embedding"]),
                html_embedding=tuple(row["html_embedding"]),
                embedding_algorithm=row["embedding_algorithm"],
                categories=tuple(
                    (name, confidence, similarity)
                    for name, confidence, similarity in row["categories"]
                ),
            )

            vector = category_embedding(post)

            if vector:
                yield post, vector

        if len(result.rows) < page_size:
            return

        cursor = str(result.rows[-1]["post_id"])


async def _train_example(
    client: ClickHouseClient,
    scorer: CategoryScorer,
    config: CategorySettings,
    row: Post,
    vector: tuple[float, ...],
) -> bool | None:
    algorithm = str(row.embedding_algorithm)
    existing = await client.fetch_json(
        "SELECT DISTINCT category FROM category_training "
        "WHERE embedding_algorithm = %(algorithm)s "
        "AND embedding = %(embedding)s",
        {"algorithm": algorithm, "embedding": list(vector)},
    )
    known = {str(item["category"]) for item in existing.rows}
    missing = tuple(c for c in config.definitions if c.name not in known)

    if not missing:
        return None

    payload: PostTrainingData = {
        "url": row.url,
        "author": row.author,
        "title": row.title[:MAX_TITLE_CHARS],
        "html": row.html[: config.max_content_chars],
    }
    try:
        scores = await scorer.score(payload, missing)
    except AnswerError as error:
        logger.warning(
            "Skipping category training post domain=%s post_id=%s: %s",
            row.domain, row.post_id, error,
        )

        # Failed evidence still consumes budget, bounding work per invocation.
        return False

    rows = [
        {
            "embedding": list(vector),
            "embedding_algorithm": algorithm,
            "category": name,
            "confidence": score,
        }
        for name, score in scores.items()
        if score > 0
    ]

    if rows:
        await client.insert_rows("category_training", rows)

    return bool(rows)
