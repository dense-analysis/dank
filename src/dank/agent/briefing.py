"""Run one scheduled briefing using the web app's read-only evidence routes."""

import argparse
import asyncio
import sys
from contextlib import AsyncExitStack
from datetime import UTC, datetime, timedelta
from functools import partial

import aiohttp
from sqlalchemy.exc import SQLAlchemyError

from dank.agent.config import AgentSettings
from dank.agent.evidence import ImageResult, PostImage, PostSearch, SearchPage
from dank.agent.history import Briefings
from dank.agent.notifications import Report, Window, send_alert
from dank.agent.run import ChatMessage, ChatRequest, run_agent
from dank.api.schemas import ApiModel
from dank.config import ConfigError, Settings, load_settings
from dank.db import atlas
from dank.db.engine import async_engine, async_sessions
from dank.errors import Busy, DankError


class ReaderCollection:
    def __init__(
        self, reader_url: str, session: aiohttp.ClientSession,
    ) -> None:
        self.base = reader_url.rstrip("/") + "/api/reader/agent"
        self.session = session

    async def request[T: ApiModel](
        self, route: str, body: ApiModel, result: type[T],
    ) -> T:
        async with self.session.post(
            self.base + route,
            json=body.model_dump(mode="json"),
            allow_redirects=False,
        ) as response:
            if response.status != 200:
                raise Busy(
                    f"Reader returned HTTP {response.status} for {route}.",
                )

            return result.model_validate(await response.json())

    async def search(self, request: PostSearch) -> SearchPage:
        return await self.request("/search", request, SearchPage)

    async def image(self, request: PostImage) -> ImageResult:
        return await self.request("/image", request, ImageResult)


def reporting_window(
    now: datetime, hours: int, end: datetime | None = None,
) -> Window:
    period = timedelta(hours=hours)

    if end is None:
        # Stable UTC buckets give retries the same delivery keys.
        epoch = datetime(1970, 1, 1, tzinfo=UTC)
        end = epoch + ((now - epoch) // period) * period
    elif end.tzinfo is None:
        raise ValueError("--end needs an explicit timezone")

    end = end.astimezone(UTC)

    return Window(end - period, end)


async def generate_report(settings: AgentSettings, window: Window) -> Report:
    prompt = (
        f"Write a briefing on what happened from {window.start.isoformat()} "
        f"up to {window.end.isoformat()} (exclusive). Base it on final Posts "
        "published in this window. Group related developments, cite the posts "
        "and explain their significance. Evaluate the alert conditions "
        "and trigger alerts supported by these posts. Mention coverage gaps."
    )

    async with aiohttp.ClientSession() as session:
        return await run_agent(
            settings,
            ReaderCollection(settings.reader_url, session),
            ChatRequest(messages=(ChatMessage(role="user", content=prompt),)),
            window=window,
        )


async def briefing(settings: Settings, window: Window) -> None:
    cfg = settings.agent
    generate = partial(generate_report, cfg, window)
    alerts = {a.id: a for a in cfg.alerts}
    failures: list[str] = []

    async with AsyncExitStack() as stack:
        ledger = None

        if settings.postgres.enabled:
            await atlas.require_head(settings.postgres)
            engine = async_engine(settings.postgres)
            stack.push_async_callback(engine.dispose)
            ledger = Briefings(async_sessions(engine))

        report = (
            await ledger.prepare(window, generate) if ledger
            else await generate()
        )
        print(report.markdown, flush=True)
        session = await stack.enter_async_context(aiohttp.ClientSession(
            timeout=aiohttp.ClientTimeout(total=30),
        ))

        for alert_id, notification in report.alerts.items():
            destination = alerts.get(alert_id)

            if destination is None:
                failures.append(
                    f"Configure a destination for pending alert {alert_id}.",
                )

                continue

            send = partial(send_alert, session, destination, window)

            try:
                if ledger:
                    await ledger.deliver(window, alert_id, send)
                else:
                    await send(notification)
            except Busy as error:
                failures.append(str(error))

    if failures:
        raise Busy(" ".join(failures))


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", default="config.toml")
    parser.add_argument(
        "--end", type=datetime.fromisoformat, help="Exclusive ISO timestamp",
    )
    args = parser.parse_args()

    try:
        settings = load_settings(args.config)
        window = reporting_window(
            datetime.now(UTC), settings.agent.window_hours, args.end,
        )
        asyncio.run(briefing(settings, window))
    except SQLAlchemyError:
        sys.exit("briefing: Could not access the Postgres briefing history.")
    except (ConfigError, DankError, ValueError, atlas.SchemaError) as error:
        sys.exit(f"briefing: {error}")
