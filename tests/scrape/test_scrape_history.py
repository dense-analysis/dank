from __future__ import annotations

import asyncio
import datetime
import json
import pathlib
import uuid
from collections.abc import AsyncIterator
from types import SimpleNamespace
from typing import Any, NamedTuple, cast
from unittest.mock import AsyncMock, Mock

import pytest

from dank.config import (
    BrowserScrapeSettings,
    EmailSettings,
    MediaSizeLimits,
    ScrapeSettings,
    Settings,
    SourceConfig,
    load_settings,
)
from dank.model import AssetDiscovery, RawAsset, RawPost
from dank.runtime import RuntimeInfo
from dank.scrape.assets import download_assets
from dank.scrape.assets.http import http_asset_path
from dank.scrape.metrics import SourceMetrics, count, current_source
from dank.scrape.runner import (
    _notify_x_app_verification,  # pyright: ignore[reportPrivateUsage]
    _process_batches,  # pyright: ignore[reportPrivateUsage]
    run_scrape,
)
from dank.scrape.types import ScrapeBatch
from dank.scrape.zendriver import BrowserConfig
from dank.storage.clickhouse import QueryResult


class _Client:
    def __init__(self) -> None:
        self.rows: dict[str, list[dict[str, Any]]] = {}
        self.statements: list[str] = []
        self.fail_posts = False
        self.fail_history = False
        self.last_write: dict[str, datetime.datetime] = {}

    async def __aenter__(self) -> _Client:
        return self

    async def __aexit__(self, *args: object) -> None:
        pass

    async def fetch_json(self, *args: object) -> SimpleNamespace:
        return SimpleNamespace(rows=[])

    async def execute(self, statement: str) -> None:
        self.statements.append(statement)

    async def insert_rows(
        self, table: str, rows: list[dict[str, Any]],
    ) -> None:
        if table == "raw_posts" and self.fail_posts:
            raise RuntimeError("post insert failed")

        if table == "scrape_runs" and rows[0]["version"] == 2:
            if self.fail_history:
                raise ValueError("history insert failed")

        self.rows.setdefault(table, []).extend(dict(row) for row in rows)

        if table == "raw_posts":
            for row in rows:
                self.last_write[row["domain"]] = datetime.datetime.now(
                    datetime.UTC,
                )


class _Browser:
    async def __aenter__(self) -> _Browser:
        return self

    async def __aexit__(self, *args: object) -> None:
        pass


class _Harness(NamedTuple):
    settings: Settings
    client: _Client


@pytest.fixture
def harness(
    monkeypatch: pytest.MonkeyPatch, tmp_path: pathlib.Path,
) -> _Harness:
    path = tmp_path / "settings.fixture.toml"
    path.write_text('sources = ["one.test", "two.test"]\n')
    settings = load_settings(path)._replace(data_dir=tmp_path / "data")
    client = _Client()
    monkeypatch.setattr(
        "dank.scrape.runner.ClickHouseClient", Mock(return_value=client),
    )
    monkeypatch.setattr(
        "dank.scrape.runner.BrowserSession", Mock(return_value=_Browser()),
    )
    monkeypatch.setattr("dank.scrape.runner.runtime_info", lambda: RuntimeInfo(
        "container", "Linux aarch64", "3.13.4", 0.5, 1024 ** 3, "test-code",
    ))

    return _Harness(settings, client)


def _post(domain: str) -> RawPost:
    now = datetime.datetime.now(datetime.UTC)

    return RawPost(
        domain, "post", f"https://{domain}/article", now, now,
        "rss", f"https://{domain}/feed", "{}",
    )


async def test_reddit_persists_while_x_waits_in_its_own_browser(
    harness: _Harness, monkeypatch: pytest.MonkeyPatch,
) -> None:
    x_started = asyncio.Event()
    release_x = asyncio.Event()
    second_x_started = asyncio.Event()
    reddit_saved = asyncio.Event()
    sessions: list[tuple[BrowserConfig, _Browser]] = []
    used: dict[str, object] = {}
    media_profiles: set[pathlib.Path] = set()

    def browser(config: BrowserConfig) -> _Browser:
        session = _Browser()
        sessions.append((config, session))

        return session

    async def discover(
        settings: Settings, source: SourceConfig, client: Any, http: Any,
        session: Any, **kwargs: Any,
    ) -> AsyncIterator[ScrapeBatch]:
        key = source.accounts[0] if source.accounts else "reddit"
        used[key] = session

        if key == "first":
            x_started.set()
            await release_x.wait()
        elif key == "second":
            second_x_started.set()
        else:
            await x_started.wait()

        yield ScrapeBatch([_post(source.domain)._replace(
            post_id=key, source="reddit" if key == "reddit" else "x",
        )], [])

    original_insert = harness.client.insert_rows

    async def insert(table: str, rows: list[dict[str, Any]]) -> None:
        await original_insert(table, rows)

        if table == "raw_posts" and rows[0]["domain"] == "reddit.com":
            reddit_saved.set()

    async def consume(*args: Any, **kwargs: Any) -> None:
        media_profiles.add(kwargs["browser_profile_dir"])
        await _process_batches(*args, **kwargs)

    monkeypatch.setattr("dank.scrape.runner.BrowserSession", browser)
    monkeypatch.setattr(
        "dank.scrape.runner._discover_source_batches", discover,
    )
    monkeypatch.setattr("dank.scrape.runner._process_batches", consume)
    monkeypatch.setattr(harness.client, "insert_rows", insert)
    task = asyncio.create_task(run_scrape(harness.settings._replace(
        sources=(
            SourceConfig("x.com", ("first",)),
            SourceConfig("x.com", ("second",)),
            SourceConfig("reddit.com", (), ("https://www.reddit.com/r/test/",)),
        ),
    ), headless=True))

    try:
        await asyncio.wait_for(reddit_saved.wait(), timeout=1)
        assert not task.done()
        assert not second_x_started.is_set()
        assert used["first"] is not used["reddit"]
        assert harness.client.rows["raw_posts"][0]["source"] == "reddit"
    finally:
        release_x.set()
        await task

    assert used["first"] is used["second"]
    assert len(sessions) == 4
    assert sessions[0][0].profile_dir == (
        harness.settings.data_dir / "browser-profile"
    )
    assert sessions[1][0].profile_dir == (
        harness.settings.data_dir / "reddit-browser-profile"
    )
    assert media_profiles == {
        harness.settings.data_dir / "browser-profile",
        harness.settings.data_dir / "reddit-browser-profile",
    }


async def test_history_tracks_source_completion_after_persistence(
    harness: _Harness, monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def discover(
        settings: Settings, source: SourceConfig, *args: Any, **kwargs: Any,
    ) -> AsyncIterator[ScrapeBatch]:
        count("http_requests", 2)

        if source.domain == "two.test":
            count("fetch_failures")

        yield ScrapeBatch([_post(source.domain)], [])

    monkeypatch.setattr(
        "dank.scrape.runner._discover_source_batches", discover,
    )
    await run_scrape(harness.settings)
    runs = harness.client.rows["scrape_runs"]
    sources = harness.client.rows["scrape_source_runs"]
    final = runs[-1]
    assert any('CREATE TABLE IF NOT EXISTS youtube_discoveries' in sql
               for sql in harness.client.statements)
    assert any('CREATE TABLE IF NOT EXISTS reddit_community_totals' in sql
               for sql in harness.client.statements)
    assert runs[0]["status"] == "running"
    assert runs[0]["finished_at"] is None
    assert final["version"] == 2
    assert final["status"] == "partial"
    assert final["posts_saved"] == 2
    assert final["http_requests"] == 4
    assert final["cpu_limit"] == 0.5
    assert final["memory_limit_bytes"] == 1024 ** 3
    assert final["source_concurrency"] == 2
    assert final["http_concurrency"] == 16
    assert final["http_per_host"] == 2
    assert final["media_concurrency"] == 4
    assert final["queue_batches"] == 2
    assert final["media_download_types"] == ["image", "audio", "video"]
    assert final["code_version"] == "test-code"
    completed = [row for row in sources if row["version"] == 2]
    assert [row["status"] for row in completed] == ["completed", "partial"]
    assert {row["run_id"] for row in sources} == {final["run_id"]}
    assert [row["posts_saved"] for row in completed] == [1, 1]
    assert all(row["elapsed_ms"] >= row["collection_ms"] for row in completed)
    assert all(
        row["finished_at"] >= harness.client.last_write[row["domain"]]
        for row in completed
    )
    assert current_source.get() is None

    await run_scrape(harness.settings)
    final_runs = [row for row in runs if row["version"] == 2]
    assert len({row["run_id"] for row in final_runs}) == 2


async def test_database_failure_preserves_original_error_and_unsaved_counts(
    harness: _Harness, monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def discover(
        *args: Any, **kwargs: Any,
    ) -> AsyncIterator[ScrapeBatch]:
        yield ScrapeBatch([_post("one.test")], [])

    monkeypatch.setattr(
        "dank.scrape.runner._discover_source_batches", discover,
    )
    harness.client.fail_posts = True

    with pytest.raises(RuntimeError, match="post insert failed"):
        await run_scrape(harness.settings._replace(
            sources=(SourceConfig("one.test", ()),),
        ))

    final = harness.client.rows["scrape_runs"][-1]
    assert final["status"] == "failed"
    assert final["error_type"] == "RuntimeError"
    assert final["posts_saved"] == 0
    assert harness.client.rows["scrape_source_runs"][-1]["status"] == "failed"
    harness.client.fail_history = True

    with pytest.raises(RuntimeError, match="post insert failed"):
        await run_scrape(harness.settings)


async def test_cancelled_run_records_cancellation_without_leaking_tasks(
    harness: _Harness, monkeypatch: pytest.MonkeyPatch,
) -> None:
    waiting = asyncio.Event()

    async def discover(
        *args: Any, **kwargs: Any,
    ) -> AsyncIterator[ScrapeBatch]:
        yield ScrapeBatch([_post("one.test")], [])
        waiting.set()
        await asyncio.Event().wait()

    monkeypatch.setattr(
        "dank.scrape.runner._discover_source_batches", discover,
    )
    task = asyncio.create_task(run_scrape(harness.settings._replace(
        sources=(SourceConfig("one.test", ()),),
    )))
    await waiting.wait()
    task.cancel()

    with pytest.raises(asyncio.CancelledError):
        await task

    assert harness.client.rows["scrape_runs"][-1]["status"] == "cancelled"
    final = harness.client.rows["scrape_source_runs"][-1]
    assert final["status"] == "cancelled"
    assert final["posts_saved"] == 1
    assert len(harness.client.rows["raw_posts"]) == 1
    assert final["finished_at"] is not None


@pytest.mark.parametrize("error", [RuntimeError("later failure"),
                                  asyncio.CancelledError()])
async def test_small_batches_survive_later_failure_or_cancellation(
    harness: _Harness, monkeypatch: pytest.MonkeyPatch,
    error: BaseException,
) -> None:
    async def discover(*args: Any, **kwargs: Any):
        for start in range(0, 32, 8):
            yield ScrapeBatch([
                _post("reddit.com")._replace(source="reddit", post_id=str(i))
                for i in range(start, start + 8)
            ], [])
            assert len(harness.client.rows["raw_posts"]) == start + 8

        raise error

    monkeypatch.setattr(
        "dank.scrape.runner._discover_source_batches", discover,
    )

    with pytest.raises(type(error)):
        await run_scrape(harness.settings._replace(
            sources=(SourceConfig("reddit.com", ()),),
        ))

    assert len(harness.client.rows["raw_posts"]) == 32
    assert harness.client.rows["scrape_runs"][-1]["posts_saved"] == 32


async def test_reddit_failures_preserve_posts_and_allow_later_communities(
    harness: _Harness, monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    from dank.scrape.reddit import RedditScrapeError

    page = SimpleNamespace(close=AsyncMock())
    browser = SimpleNamespace(get=AsyncMock(return_value=page))

    class _Session(_Browser):
        async def get_browser(self) -> Any:
            return browser

    visited: list[str] = []

    async def collect(page: Any, community: str, *args: Any, **kwargs: Any):
        visited.append(community)

        if community == "before":
            yield ScrapeBatch([
                _post("reddit.com")._replace(source="reddit", post_id=str(i))
                for i in range(32)
            ], [])
            assert len(harness.client.rows["raw_posts"]) == 32
        elif community == "empty":
            return
        elif community == "blocked":
            raise RedditScrapeError("access restricted")
        elif community == "broken":
            raise ConnectionError("page unavailable")
        else:
            yield ScrapeBatch([
                _post("reddit.com")._replace(
                    source="reddit", post_id=community,
                ),
            ], [])

    async def detail(page: Any, raw: RawPost, settings: Any) -> RawPost:
        return raw

    monkeypatch.setattr(
        "dank.scrape.runner.BrowserSession", Mock(return_value=_Session()),
    )
    monkeypatch.setattr("dank.scrape.reddit._scrape_community", collect)
    monkeypatch.setattr(
        "dank.scrape.runner._refresh_reddit_totals", AsyncMock(),
    )
    monkeypatch.setattr("dank.scrape.reddit.capture_post_detail", detail)
    monkeypatch.setattr(
        "dank.scrape.reddit.capture_post_document",
        AsyncMock(return_value=None),
    )
    communities = ("before", "empty", "blocked", "broken", "after")
    await run_scrape(harness.settings._replace(
        sources=(
            SourceConfig("reddit.com", (), tuple(
                f"https://www.reddit.com/r/{name}/" for name in communities
            )),
            SourceConfig("reddit.com", (), ("https://www.reddit.com/r/later/",)),
        ),
        scrape=ScrapeSettings(source_concurrency=1),
    ), headless=True)

    assert visited == [*communities, "later"]
    assert len(harness.client.rows["raw_posts"]) == 34
    final = harness.client.rows["scrape_runs"][-1]
    assert final["status"] == "partial"
    assert final["posts_saved"] == 34
    assert final["fetch_failures"] == 2
    sources = [row for row in harness.client.rows["scrape_source_runs"]
               if row["version"] == 2]
    assert [row["status"] for row in sources] == ["partial", "completed"]
    assert sources[0]["error_type"] == "ConnectionError"
    assert "Reddit r/blocked failed" in caplog.text
    assert "Reddit r/broken failed" in caplog.text


@pytest.mark.parametrize("failed", [False, True])
async def test_no_feed_source_is_skipped_or_failed(
    harness: _Harness, monkeypatch: pytest.MonkeyPatch, *, failed: bool,
) -> None:
    async def discover(
        *args: Any, **kwargs: Any,
    ) -> AsyncIterator[ScrapeBatch]:
        source = current_source.get()
        assert source is not None
        source.skipped = True

        if failed:
            count("fetch_failures")

        for _ in ():
            yield ScrapeBatch([], [])

    monkeypatch.setattr(
        "dank.scrape.runner._discover_source_batches", discover,
    )
    await run_scrape(harness.settings)
    expected = "failed" if failed else "skipped"
    assert harness.client.rows["scrape_runs"][-1]["status"] == expected
    assert harness.client.rows["scrape_source_runs"][-1]["status"] == expected


async def test_file_measurements_distinguish_cached_new_failed_and_skipped(
    monkeypatch: pytest.MonkeyPatch, tmp_path: pathlib.Path,
) -> None:
    stats = SourceMetrics(1, SourceConfig("one.test", ()))
    assets = [
        AssetDiscovery("rss", "one.test", "post", url, kind, None)
        for url, kind in (
            ("https://one.test/cached.jpg", "image"),
            ("https://one.test/new.jpg", "image"),
            ("https://one.test/fail.jpg", "image"),
            ("https://one.test/embed", "iframe"),
        )
    ]
    directory = tmp_path / "one.test/post"
    directory.mkdir(parents=True)
    http_asset_path(directory, assets[0].url).write_bytes(b"cached")

    async def download(
        *, discovery: AssetDiscovery, timestamp: datetime.datetime,
        **kwargs: Any,
    ) -> RawAsset:
        path = http_asset_path(directory, discovery.url)
        local_path = ""

        if not discovery.url.endswith("fail.jpg"):
            if not path.exists():
                path.write_bytes(b"new file")

            local_path = str(path)

        return RawAsset(
            discovery.domain, discovery.post_id, discovery.url, "image",
            timestamp, "rss", local_path,
        )

    monkeypatch.setattr(
        "dank.scrape.assets.download_file_http", download,
    )
    await download_assets(
        assets, assets_dir=tmp_path, http_client=cast(Any, None),
        owners=dict.fromkeys(assets, stats),
    )
    assert stats.counts["files_cached"] == 1
    assert stats.counts["files_downloaded"] == 1
    assert stats.counts["downloaded_file_bytes"] == len(b"new file")
    assert stats.counts["files_failed"] == 1
    assert stats.counts["media_skipped"] == 1
    assert stats.active_media == 0


def test_history_schema_matches_fresh_database_schema() -> None:
    root = pathlib.Path(__file__).resolve().parents[2]
    schema = (root / "src/dank/scrape/history.sql").read_text()
    qualified = schema.replace(
        "IF NOT EXISTS scrape_", "IF NOT EXISTS dank.scrape_",
    ).replace("ALTER TABLE scrape_", "ALTER TABLE dank.scrape_")
    assert qualified in (root / "schema.sql").read_text()
    assert "history.sql" in (root / "pyproject.toml").read_text()


async def test_http_counts_are_isolated_between_concurrent_sources() -> None:
    from dank.scrape.metrics import request_metrics, retry_sleep

    sources = [SourceMetrics(i, SourceConfig(f"{i}.test", ())) for i in (1, 2)]

    async def work(source: SourceMetrics) -> None:
        token = current_source.set(source)

        try:
            with request_metrics(retry=source.index == 2):
                await asyncio.sleep(0)
                count("http_429", source.index)

            await retry_sleep(0)
        finally:
            current_source.reset(token)

    await asyncio.gather(*(work(source) for source in sources))
    assert [source.counts["http_requests"] for source in sources] == [1, 1]
    assert [source.counts["retries"] for source in sources] == [0, 1]
    assert [source.counts["http_429"] for source in sources] == [1, 2]
    assert all(source.active_http == source.waiting_retries == 0
               for source in sources)


@pytest.mark.parametrize("accounts", [(), ("example",)])
async def test_x_missing_accounts_and_login_failure_have_correct_outcomes(
    harness: _Harness, monkeypatch: pytest.MonkeyPatch,
    accounts: tuple[str, ...],
) -> None:
    from dank.scrape.x import LoginRequiredError, scrape_x_accounts

    async def blocked(*args: Any, **kwargs: Any) -> AsyncIterator[ScrapeBatch]:
        raise LoginRequiredError("login unavailable")
        yield ScrapeBatch([], [])

    monkeypatch.setattr("dank.scrape.x._scrape_account", blocked)
    monkeypatch.setattr("dank.scrape.x.wait_for_x_session", AsyncMock())
    browser = SimpleNamespace(get=AsyncMock(return_value=object()))
    session = SimpleNamespace(get_browser=AsyncMock(return_value=browser))
    stats = SourceMetrics(1, SourceConfig("x.com", accounts))
    token = current_source.set(stats)

    try:
        batches = [
            batch async for batch in scrape_x_accounts(
                harness.settings.x, accounts, cast(Any, session),
            )
        ]
    finally:
        current_source.reset(token)

    stats.collected()
    assert batches == []
    assert stats.status == ("failed" if accounts else "skipped")
    assert stats.counts["fetch_failures"] == int(bool(accounts))
    assert stats.error_type == ("LoginRequiredError" if accounts else "")


@pytest.mark.parametrize(("stage", "state", "configured"), [
    ("timeline", "app_verification", True),
    ("home", "app_verification", True),
    ("discussion", "app_verification", True),
    ("timeline", "app_verification", False),
    ("timeline", "login", True),
    ("home", "limited", True),
    ("timeline", "verify", True),
    ("timeline", "email_code", True),
])
async def test_x_reminder_only_for_explicit_phone_verification(
    harness: _Harness, monkeypatch: pytest.MonkeyPatch,
    stage: str, state: str, *, configured: bool,
) -> None:
    mailbox = EmailSettings("imap.test", "inbox", "mail-secret")
    settings = harness.settings._replace(
        sources=(SourceConfig("x.com", ("writer",)),),
        x=harness.settings.x._replace(
            homepage=stage == "home", imap=mailbox if configured else None,
        ),
    )
    page = SimpleNamespace(
        browser=None, evaluate=AsyncMock(return_value=state), get=AsyncMock(),
    )
    browser = SimpleNamespace(get=AsyncMock(return_value=page))
    monkeypatch.setattr(
        _Browser, "get_browser", AsyncMock(return_value=browser),
        raising=False,
    )
    monkeypatch.setattr(
        "dank.scrape.x.home.NetworkCapture", Mock(return_value=AsyncMock()),
    )
    monkeypatch.setattr(
        "dank.scrape.runner._load_pending_x_posts",
        AsyncMock(return_value=[_post("x.com")._replace(source="x")]),
    )
    remind = AsyncMock(return_value=True)
    monkeypatch.setattr("dank.scrape.runner.send_login_reminder", remind)

    history = await run_scrape(settings, x_details=stage == "discussion")

    assert history.sources[1].status == (
        "partial" if stage == "discussion" else "failed"
    )
    assert history.sources[1].counts["fetch_failures"] == 1

    if configured and state == "app_verification":
        remind.assert_awaited_once_with(mailbox)
        assert harness.client.rows["scrape_x_login_reminders"] == [
            {"run_id": history.run_id},
        ]
    else:
        remind.assert_not_awaited()
        assert "scrape_x_login_reminders" not in harness.client.rows


async def test_x_reminder_logs_only_successful_deliveries_and_skips_repeats(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    mailbox = EmailSettings("imap.test", "inbox", "mail-secret")
    client = AsyncMock()
    client.fetch_json.side_effect = [
        QueryResult([]), QueryResult([]), QueryResult([{"1": 1}]),
        QueryResult([]),
    ]
    remind = AsyncMock(side_effect=[False, True, True])
    monkeypatch.setattr("dank.scrape.runner.send_login_reminder", remind)
    runs = [uuid.uuid4() for _ in range(4)]

    for run in runs:
        await _notify_x_app_verification(client, mailbox, run)

    query = client.fetch_json.call_args.args[0]
    assert "FROM scrape_x_login_reminders" in query
    assert "notified_at > now64(3, 'UTC') - INTERVAL 24 HOUR" in query
    assert remind.await_count == 3
    assert [call.args for call in client.insert_rows.await_args_list] == [
        ("scrape_x_login_reminders", [{"run_id": runs[1]}]),
        ("scrape_x_login_reminders", [{"run_id": runs[3]}]),
    ]
    client.execute.assert_not_awaited()


async def test_x_reminder_history_errors_do_not_abort_collection(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture,
) -> None:
    mailbox = EmailSettings("imap.test", "inbox", "mail-secret")
    client = AsyncMock()
    client.fetch_json.side_effect = [TimeoutError(), QueryResult([])]
    client.insert_rows.side_effect = TimeoutError()
    remind = AsyncMock(return_value=True)
    monkeypatch.setattr("dank.scrape.runner.send_login_reminder", remind)

    await _notify_x_app_verification(client, mailbox, uuid.uuid4())
    remind.assert_not_awaited()

    await _notify_x_app_verification(client, mailbox, uuid.uuid4())
    remind.assert_awaited_once_with(mailbox)
    assert "delivered but could not be recorded" in caplog.text


async def test_history_snapshots_source_options_and_limit_between_runs(
    harness: _Harness, monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def discover(
        *args: Any, **kwargs: Any,
    ) -> AsyncIterator[ScrapeBatch]:
        yield ScrapeBatch([_post("one.test")], [])

    monkeypatch.setattr(
        "dank.scrape.runner._discover_source_batches", discover,
    )
    source = SourceConfig(
        "one.test", (), ("https://one.test/feed",), ("ddd",),
    )
    await run_scrape(harness.settings._replace(
        sources=(source,), max_entries_per_feed=20,
        media_download_types=("image",),
        x=harness.settings.x._replace(scrape=BrowserScrapeSettings(23, 7, 0)),
    ))
    await run_scrape(harness.settings._replace(
        sources=(source._replace(tags=("architecture",)),),
        max_entries_per_feed=5, media_download_types=(),
    ))
    sources = [
        row for row in harness.client.rows["scrape_source_runs"]
        if row["version"] == 2
    ]
    runs = [
        row for row in harness.client.rows["scrape_runs"]
        if row["version"] == 2
    ]
    assert [row["tags"] for row in sources] == [["ddd"], ["architecture"]]
    assert all(
        row["feed_urls"] == ["https://one.test/feed"] for row in sources
    )
    assert [row["max_entries_per_feed"] for row in runs] == [20, 5]
    assert [row["media_download_types"] for row in runs] == [["image"], []]
    assert [row["x_max_posts"] for row in runs] == [23, 200]
    assert [row["x_max_scrolls"] for row in runs] == [7, 20]
    assert [row["x_scroll_pause_seconds"] for row in runs] == [0, 1.5]


async def test_history_records_the_media_limits_each_run_used(
    harness: _Harness, monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def discover(
        *args: Any, **kwargs: Any,
    ) -> AsyncIterator[ScrapeBatch]:
        yield ScrapeBatch([_post("one.test")], [])

    monkeypatch.setattr(
        "dank.scrape.runner._discover_source_batches", discover,
    )
    limits = MediaSizeLimits(
        kinds={"video": 8}, sites={"youtube.com": {"video": None}},
    )
    sources = (SourceConfig("one.test", ()),)
    await run_scrape(harness.settings._replace(sources=sources))
    await run_scrape(harness.settings._replace(
        sources=sources, media_size_limits=limits,
    ))
    runs = [
        row for row in harness.client.rows["scrape_runs"]
        if row["version"] == 2
    ]

    assert [json.loads(row["media_size_limits"]) for row in runs] == [
        {"kinds": {}, "sites": {}},
        {"kinds": {"video": 8}, "sites": {"youtube.com": {"video": None}}},
    ]


async def test_a_run_downloads_media_under_its_configured_limits(
    harness: _Harness, monkeypatch: pytest.MonkeyPatch,
) -> None:
    limits = MediaSizeLimits(sites={"one.test": {"image": 3}})
    received: list[MediaSizeLimits] = []
    asset = AssetDiscovery(
        "rss", "one.test", "post", "https://one.test/a.jpg", "image", None,
    )

    async def discover(
        *args: Any, **kwargs: Any,
    ) -> AsyncIterator[ScrapeBatch]:
        yield ScrapeBatch([_post("one.test")], [asset])

    async def download(*args: Any, **kwargs: Any) -> list[RawAsset]:
        received.append(kwargs["size_limits"])

        return []

    monkeypatch.setattr(
        "dank.scrape.runner._discover_source_batches", discover,
    )
    monkeypatch.setattr("dank.scrape.runner.download_assets", download)
    await run_scrape(harness.settings._replace(
        sources=(SourceConfig("one.test", ()),), media_size_limits=limits,
    ))

    assert received == [limits]


async def test_fast_source_is_saved_while_another_source_waits(
    harness: _Harness, monkeypatch: pytest.MonkeyPatch,
) -> None:
    slow_started = asyncio.Event()
    release_slow = asyncio.Event()
    fast_saved = asyncio.Event()
    insert = harness.client.insert_rows

    async def insert_rows(table: str, rows: list[dict[str, Any]]) -> None:
        await insert(table, rows)

        if table == "scrape_source_runs" and any(
            row["domain"] == "two.test" and row["status"] == "completed"
            for row in rows
        ):
            fast_saved.set()

    async def discover(
        settings: Settings, source: SourceConfig, *args: Any, **kwargs: Any,
    ) -> AsyncIterator[ScrapeBatch]:
        if source.domain == "one.test":
            slow_started.set()
            await release_slow.wait()
        else:
            await slow_started.wait()

        yield ScrapeBatch([_post(source.domain)], [])

    monkeypatch.setattr(harness.client, "insert_rows", insert_rows)
    monkeypatch.setattr(
        "dank.scrape.runner._discover_source_batches", discover,
    )
    task = asyncio.create_task(run_scrape(harness.settings))

    try:
        await asyncio.wait_for(fast_saved.wait(), timeout=2)
        assert not task.done()
        assert [row["domain"] for row in harness.client.rows["raw_posts"]] == [
            "two.test",
        ]
    finally:
        release_slow.set()
        await task


@pytest.mark.parametrize("limit", [1, 3])
async def test_source_concurrency_is_bounded_and_x_is_serialized(
    harness: _Harness, monkeypatch: pytest.MonkeyPatch, limit: int,
) -> None:
    active = peak = browsers = browser_peak = 0

    async def discover(
        settings: Settings, source: SourceConfig, *args: Any, **kwargs: Any,
    ) -> AsyncIterator[ScrapeBatch]:
        nonlocal active, peak, browsers, browser_peak
        active += 1
        browsers += int(source.domain == "x.com")
        peak = max(peak, active)
        browser_peak = max(browser_peak, browsers)
        await asyncio.sleep(0.01)
        yield ScrapeBatch([_post(source.domain)], [])
        active -= 1
        browsers -= int(source.domain == "x.com")

    monkeypatch.setattr(
        "dank.scrape.runner._discover_source_batches", discover,
    )
    settings = harness.settings._replace(
        sources=tuple(SourceConfig(domain, ()) for domain in (
            "x.com", "a.test", "x.com", "b.test", "c.test", "d.test",
        )),
        scrape=ScrapeSettings(source_concurrency=limit),
    )
    await run_scrape(settings)
    assert peak == limit
    assert browser_peak == 1
    final = harness.client.rows["scrape_runs"][-1]
    assert final["posts_saved"] == 6
    assert final["sources_started"] == 6


@pytest.mark.parametrize("cancel", [False, True])
@pytest.mark.parametrize("domain", ["one.test", "x.com"])
async def test_database_backpressure_and_cleanup_on_failure(
    harness: _Harness, monkeypatch: pytest.MonkeyPatch, domain: str,
    *, cancel: bool,
) -> None:
    produced = 0
    writing = asyncio.Event()
    release_writer = asyncio.Event()
    closed = asyncio.Event()
    insert = harness.client.insert_rows
    tasks_before = asyncio.all_tasks()

    async def insert_rows(table: str, rows: list[dict[str, Any]]) -> None:
        if table == "raw_posts":
            writing.set()
            await release_writer.wait()
            raise RuntimeError("writer failed")

        await insert(table, rows)

    async def discover(
        *args: Any, **kwargs: Any,
    ) -> AsyncIterator[ScrapeBatch]:
        nonlocal produced

        try:
            for _ in range(1000):
                produced += 1
                yield ScrapeBatch([_post(domain)], [])
        finally:
            closed.set()

    monkeypatch.setattr(harness.client, "insert_rows", insert_rows)
    monkeypatch.setattr(
        "dank.scrape.runner._discover_source_batches", discover,
    )
    settings = harness.settings._replace(
        sources=(SourceConfig(domain, ()),),
        scrape=ScrapeSettings(queue_batches=2),
    )
    task = asyncio.create_task(run_scrape(settings, batch_size=1))
    await asyncio.wait_for(writing.wait(), timeout=2)
    await asyncio.sleep(0.01)
    # Discovery cannot advance until the post batch has been committed.
    assert produced == 1

    if cancel:
        task.cancel()
    else:
        release_writer.set()

    with pytest.raises(asyncio.CancelledError if cancel else RuntimeError):
        await asyncio.wait_for(task, timeout=2)

    await asyncio.wait_for(closed.wait(), timeout=2)
    assert asyncio.all_tasks() == tasks_before
    final = harness.client.rows["scrape_runs"][-1]
    assert final["posts_saved"] == 0
    assert final["status"] == ("cancelled" if cancel else "failed")


@pytest.mark.parametrize("cancel", [False, True])
async def test_media_workers_keep_committed_posts_on_failure(
    harness: _Harness, monkeypatch: pytest.MonkeyPatch, *, cancel: bool,
) -> None:
    downloading = asyncio.Event()
    release = asyncio.Event()
    produced = 0
    discovered = asyncio.Event()
    tasks_before = asyncio.all_tasks()

    async def download(*args: Any, **kwargs: Any) -> list[RawAsset]:
        downloading.set()
        await release.wait()
        raise RuntimeError("media failed")

    async def discover(*args: Any, **kwargs: Any):
        nonlocal produced

        for i in range(12):
            produced += 1
            yield ScrapeBatch([_post("one.test")._replace(post_id=str(i))], [
                AssetDiscovery("rss", "one.test", str(i),
                               f"https://one.test/{i}.jpg", "image", None),
            ])

        discovered.set()

    monkeypatch.setattr("dank.scrape.runner.download_assets", download)
    monkeypatch.setattr(
        "dank.scrape.runner._discover_source_batches", discover,
    )
    task = asyncio.create_task(run_scrape(harness.settings._replace(
        sources=(SourceConfig("one.test", ()),),
        scrape=ScrapeSettings(queue_batches=2),
    ), batch_size=1))
    await asyncio.wait_for(downloading.wait(), timeout=1)
    await asyncio.wait_for(discovered.wait(), timeout=1)
    assert produced == len(harness.client.rows["raw_posts"]) == 12

    if cancel:
        task.cancel()
    else:
        release.set()

    with pytest.raises(asyncio.CancelledError if cancel else RuntimeError):
        await asyncio.wait_for(task, timeout=1)

    assert harness.client.rows["scrape_runs"][-1]["posts_saved"] == 12
    assert asyncio.all_tasks() == tasks_before


async def test_disabled_media_is_saved_as_references_without_failing_run(
    harness: _Harness, monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    caplog.set_level("INFO")

    async def discover(
        settings: Settings, source: SourceConfig, *args: Any, **kwargs: Any,
    ) -> AsyncIterator[ScrapeBatch]:
        yield ScrapeBatch([_post(source.domain)], [
            AssetDiscovery("rss", source.domain, "post", f"https://one/{kind}",
                           kind, None)
            for kind in ("image", "audio", "video", "youtube")
        ])

    monkeypatch.setattr(
        "dank.scrape.runner._discover_source_batches", discover,
    )
    http = AsyncMock(side_effect=AssertionError("HTTP must not be used"))
    youtube = AsyncMock(side_effect=AssertionError("yt-dlp must not be used"))
    monkeypatch.setattr("dank.scrape.assets.download_file_http", http)
    monkeypatch.setattr(
        "dank.scrape.assets.download_audio_video_asset", youtube,
    )
    await run_scrape(harness.settings._replace(media_download_types=()))
    http.assert_not_called()
    youtube.assert_not_called()
    final = harness.client.rows["scrape_runs"][-1]
    assert final["status"] == "completed"
    assert final["media_download_types"] == []
    assert final["media_skipped"] == 8
    assert final["files_failed"] == final["files_downloaded"] == 0
    assert final["asset_records_saved"] == 8
    assert final["posts_saved"] == 2
    assert len(harness.client.rows["raw_assets"]) == 8
    assert all(row["local_path"] == "" for row in
               harness.client.rows["raw_assets"])
    assert "Media downloads: disabled" in caplog.text
    assert "media skipped=8" in caplog.text


@pytest.mark.parametrize("failure", [False, True])
async def test_reference_writes_are_durable_and_counted_separately(
    harness: _Harness,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
    *,
    failure: bool,
) -> None:
    caplog.set_level("INFO")
    reference = _post("x.com")._replace(
        post_id="reference",
        source="x",
        is_reference=True,
        payload='{"__typename":"Tweet","rest_id":"123"}',
    )
    post = _post("x.com")._replace(source="x")

    async def discover(*args: Any, **kwargs: Any):
        yield ScrapeBatch([reference, post], [])
        rows = harness.client.rows["raw_posts"]
        assert [row["payload"] for row in rows] == [
            reference.payload, post.payload,
        ]
        assert [row["post_id"] for row in rows] == [
            reference.post_id, post.post_id,
        ]
        assert all("is_reference" not in row for row in rows)
        if failure:
            count("fetch_failures")

    monkeypatch.setattr(
        "dank.scrape.runner._discover_source_batches", discover,
    )
    await run_scrape(
        harness.settings._replace(sources=(SourceConfig("x.com", ()),)),
    )
    final = harness.client.rows["scrape_runs"][-1]
    source = harness.client.rows["scrape_source_runs"][-1]
    for row in [final, source]:
        assert row["posts_saved"] == row["posts_queued"] == 1
        assert (
            row["post_references_saved"] == row["post_references_queued"] == 1
        )
        assert row["status"] == ("partial" if failure else "completed")
    assert "Saved 1 raw posts and 1 ID-only references" in caplog.text
    assert "1 posts saved; 1 references saved" in caplog.text


async def test_failed_reference_write_never_counts_as_saved(
    harness: _Harness,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def discover(*args: Any, **kwargs: Any):
        yield ScrapeBatch([_post("x.com")._replace(is_reference=True)], [])

    monkeypatch.setattr(
        "dank.scrape.runner._discover_source_batches", discover,
    )
    harness.client.fail_posts = True
    with pytest.raises(RuntimeError, match="post insert failed"):
        await run_scrape(
            harness.settings._replace(sources=(SourceConfig("x.com", ()),)),
        )
    final = harness.client.rows["scrape_runs"][-1]
    assert final["posts_saved"] == final["post_references_saved"] == 0
    assert final["posts_queued"] == 0
    assert final["post_references_queued"] == 1



def test_reference_schema_is_bundled_and_matches_fresh_and_existing_tables():
    root = pathlib.Path(__file__).resolve().parents[2]
    migration = (root / "src/dank/storage/raw_posts.sql").read_text()
    schema = (root / "schema.sql").read_text()
    assert (
        migration.replace(
            "ALTER TABLE raw_posts", "ALTER TABLE dank.raw_posts",
        )
        in schema
    )
    expression = migration.split("is_reference UInt8 ALIAS (", 1)[1].split(
        "\n    )", 1,
    )[0]
    fresh = schema.split("is_reference UInt8 ALIAS (", 1)[1].split(
        "\n    )", 1,
    )[0]
    assert expression == fresh
    assert '"raw_posts.sql"' in (root / "pyproject.toml").read_text()


@pytest.mark.parametrize("domain", ["x.com", "one.test"])
async def test_discovery_finishes_before_waiting_for_downloads(
    harness: _Harness, monkeypatch: pytest.MonkeyPatch, domain: str,
) -> None:
    blocked = asyncio.Event()
    release = asyncio.Event()
    navigated = asyncio.Event()
    visited: list[str] = []
    sessions: list[_Browser] = []
    closed_sessions: list[_Browser] = []

    class HeldBrowser(_Browser):
        async def __aexit__(self, *args: object) -> None:
            closed_sessions.append(self)

    def browser(config: BrowserConfig) -> HeldBrowser:
        session = HeldBrowser()
        sessions.append(session)

        return session

    async def download(*args: Any, **kwargs: Any) -> list[RawAsset]:
        blocked.set()
        await release.wait()

        return []

    async def discover(
        settings: Settings, source: SourceConfig, *args: Any, **kwargs: Any,
    ) -> AsyncIterator[ScrapeBatch]:
        visited.append(source.domain)

        if source.domain != domain:
            return

        for index in range(12):
            yield ScrapeBatch([
                _post(domain)._replace(post_id=str(index), source="x"),
            ], [AssetDiscovery(
                "x", domain, str(index), f"https://media.test/{index}.jpg",
                "image", None,
            )])

            if index == 0:
                await blocked.wait()

        navigated.set()

    monkeypatch.setattr("dank.scrape.runner.BrowserSession", browser)
    monkeypatch.setattr("dank.scrape.runner.download_assets", download)
    monkeypatch.setattr(
        "dank.scrape.runner._discover_source_batches", discover,
    )
    task = asyncio.create_task(run_scrape(harness.settings._replace(
        sources=(SourceConfig(domain, ()), SourceConfig("other.test", ())),
        scrape=ScrapeSettings(source_concurrency=1, queue_batches=2),
    ), batch_size=1))

    try:
        await asyncio.wait_for(navigated.wait(), timeout=2)
        assert visited == [domain]
        assert not task.done()
        assert len(harness.client.rows["raw_posts"]) == 12
        assert sessions
        assert not closed_sessions
    finally:
        release.set()
        await asyncio.wait_for(task, timeout=2)

    assert visited == [domain, "other.test"]
    assert closed_sessions == list(reversed(sessions))
    assert len(harness.client.rows["raw_posts"]) == 12
    assert harness.client.rows["scrape_runs"][-1]["posts_saved"] == 12


@pytest.mark.parametrize("failure", ["cancel", "database", "discovery"])
async def test_x_collection_and_media_workers_are_closed_on_failure(
    harness: _Harness, monkeypatch: pytest.MonkeyPatch, failure: str,
) -> None:
    writing = asyncio.Event()
    release = asyncio.Event()
    closed = asyncio.Event()
    tasks_before = asyncio.all_tasks()
    insert = harness.client.insert_rows

    async def insert_rows(table: str, rows: list[dict[str, Any]]) -> None:
        if table == "raw_posts":
            writing.set()
            await release.wait()

            if failure == "database":
                raise RuntimeError("writer failed")

        await insert(table, rows)

    async def discover(*args: Any, **kwargs: Any):
        try:
            yield ScrapeBatch([_post("x.com")], [])
            await writing.wait()

            if failure == "discovery":
                raise RuntimeError("browser failed")

            await asyncio.Event().wait()
        finally:
            closed.set()

    monkeypatch.setattr(harness.client, "insert_rows", insert_rows)
    monkeypatch.setattr(
        "dank.scrape.runner._discover_source_batches", discover,
    )
    task = asyncio.create_task(run_scrape(harness.settings._replace(
        sources=(SourceConfig("x.com", ()),),
    )))
    await asyncio.wait_for(writing.wait(), timeout=2)

    if failure == "cancel":
        task.cancel()
    else:
        release.set()

    with pytest.raises(
        asyncio.CancelledError if failure == "cancel" else RuntimeError,
    ):
        await asyncio.wait_for(task, timeout=2)

    assert closed.is_set()
    assert asyncio.all_tasks() == tasks_before

    if failure == "discovery":
        assert len(harness.client.rows["raw_posts"]) == 1
