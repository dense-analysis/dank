import datetime as dt
import io
import pathlib
import stat
import sys
import zipfile
from types import SimpleNamespace
from typing import ClassVar
from unittest.mock import AsyncMock

import clickhouse_connect
import pytest

from dank.collection_lock import CollectionBusyError, collection_lock
from dank.config import Settings, load_settings
from dank.tools import archive

NATIVE_DATA = b"\x01\x01\x05value\x06String\x04\x00\xff\n\r"


@pytest.fixture
def settings(
    tmp_path: pathlib.Path, monkeypatch: pytest.MonkeyPatch,
) -> Settings:
    monkeypatch.chdir(tmp_path)
    pathlib.Path("store/assets").mkdir(parents=True)
    pathlib.Path("config.toml").write_text(
        '[storage]\ndata_dir = "store"\n'
        '[logging]\nfile = "store/custom.log"\n'
        '[clickhouse]\ndatabase = "fixture"\nusername = "tester"\n'
        'password = "fixture-password"\nport = 18234\n',
    )

    return load_settings()


@pytest.fixture
def driver(monkeypatch: pytest.MonkeyPatch) -> AsyncMock:
    client = AsyncMock()
    client.client = SimpleNamespace(server_tz=dt.UTC)
    client.query.return_value = SimpleNamespace(
        column_names=("name", "engine", "create_table_query"),
        result_rows=[
            ("links", "MaterializedView", "CREATE MATERIALIZED VIEW links"),
            ("posts", "MergeTree", "CREATE TABLE posts"),
        ],
    )
    client.raw_stream.return_value = io.BytesIO(NATIVE_DATA)
    connect = AsyncMock(return_value=client)
    monkeypatch.setattr(clickhouse_connect, "get_async_client", connect)

    return connect


def test_archive(
    settings: Settings, driver: AsyncMock,
) -> None:
    data = settings.data_dir
    assets = data / "assets"
    (assets / "image").write_bytes(b"media")
    (assets / "media.info.json").write_text("private")
    (assets / "file.part").touch()
    profile = data / "browser-profile"
    profile.mkdir()
    (profile / "Cookies").write_text("private")
    (assets / "linked").symlink_to(profile)
    (assets / "linked.jpg").symlink_to(profile / "Cookies")
    (data / "custom.log").write_text("ok\nCookie: sessionid=private\n")
    (data / "custom.log.2026-01-01").write_text("old\n")
    (data / "custom.log.invalid").write_text("private")

    for action in ("scrape", "process"):
        directory = pathlib.Path("logs", action)
        directory.mkdir(parents=True)
        (directory / "one.log").write_text("run\nauth_token=private\n")

    output = archive.create_archive(settings)
    assert output.suffix == ".zip"
    assert stat.S_IMODE(output.stat().st_mode) == 0o600
    assert list(output.parent.iterdir()) == [output]
    assert driver.await_args is not None
    options = driver.await_args.kwargs
    assert options["database"] == "fixture"
    assert options["username"] == "tester"
    assert options["password"] == "fixture-password"
    assert options["port"] == 18234
    driver.return_value.raw_stream.assert_awaited_once_with(
        "SELECT * FROM `posts`", fmt="Native",
        settings={
            "asterisk_include_alias_columns": 0,
            "asterisk_include_materialized_columns": 0,
        },
    )
    driver.return_value.close.assert_awaited_once()

    contents: dict[str, bytes] = {}

    with zipfile.ZipFile(output) as bundle:
        for entry in bundle.infolist():
            contents[entry.filename] = bundle.read(entry)
            assert entry.compress_type == (
                zipfile.ZIP_STORED
                if entry.filename.startswith("data/assets/")
                else zipfile.ZIP_DEFLATED
            )

    assert contents == {
        "dank.sql": (
            b"CREATE DATABASE `fixture`;\nUSE `fixture`;\n"
            b"CREATE TABLE posts;\n"
            b"INSERT INTO `posts` FROM INFILE 'clickhouse/posts.native' "
            b"FORMAT Native;\n"
            b"CREATE MATERIALIZED VIEW links;\n"
        ),
        "clickhouse/posts.native": NATIVE_DATA,
        "data/assets/image": b"media",
        "logs/custom.log": b"ok\nCookie: sessionid=private\n",
        "logs/custom.log.2026-01-01": b"old\n",
        "logs/scrape/one.log": b"run\nauth_token=private\n",
        "logs/process/one.log": b"run\nauth_token=private\n",
    }


def test_empty_table_has_schema_without_an_insert(
    settings: Settings, driver: AsyncMock,
) -> None:
    driver.return_value.raw_stream.return_value = io.BytesIO()

    with zipfile.ZipFile(archive.create_archive(settings)) as bundle:
        assert bundle.read("clickhouse/posts.native") == b""
        sql = bundle.read("dank.sql")
        assert b"CREATE TABLE posts;" in sql
        assert b"INSERT INTO" not in sql


def test_tagged_exception_is_discarded(
    settings: Settings, driver: AsyncMock,
) -> None:
    class Response(io.BytesIO):
        headers: ClassVar[dict[str, str]] = {
            "X-ClickHouse-Exception-Tag": "test-tag",
        }

    driver.return_value.raw_stream.return_value = Response(
        NATIVE_DATA + b"\r\n__exception__\r\ntest-tag\r\n",
    )

    with pytest.raises(ValueError, match="Incomplete"):
        archive.create_archive(settings)

    assert not list(pathlib.Path("backups").iterdir())


def test_partial_dump_is_discarded(
    settings: Settings, driver: AsyncMock,
) -> None:
    driver.return_value.raw_stream.return_value = io.BytesIO(
        NATIVE_DATA + b"Code: 123. DB::Exception: failed (version 25.8)\n",
    )

    progress = _Terminal()

    with pytest.raises(ValueError, match="Incomplete"):
        archive.create_archive(settings, progress_stream=progress)

    assert not list(pathlib.Path("backups").iterdir())
    assert progress.getvalue().endswith("\n")
    assert "100%" not in progress.getvalue()


class _Terminal(io.StringIO):
    def isatty(self) -> bool:
        return True


def test_live_progress_tracks_chunks_and_excludes_private_files(
    settings: Settings, driver: AsyncMock, monkeypatch: pytest.MonkeyPatch,
) -> None:
    progress = _Terminal()
    assets = settings.data_dir / "assets"
    (assets / "photo.jpg").write_bytes(b"x" * (2 * 1024**2))
    (assets / "session.json").write_bytes(b"private" * 100)
    monkeypatch.setattr(archive, "_TTY_INTERVAL", 0.0)
    archive.create_archive(settings, progress_stream=progress)
    text = progress.getvalue()

    assert "\r" in text
    assert "0/1 tables" in text
    assert "1/1 tables" in text
    assert "50%  1.0/2.0 MiB" in text
    assert "100%  2.0/2.0 MiB" in text
    assert "100%  0/0 files" in text
    assert "photo.jpg" not in text
    assert "private" not in text
    assert text.endswith("\n")


def test_zip_cli_streams_without_staging_data(
    settings: Settings, driver: AsyncMock, monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    def stream(*args: object, **kwargs: object) -> io.BytesIO:
        assert not list(pathlib.Path("backups").rglob("dank.sql"))

        assert not list(pathlib.Path("backups").rglob("*.native"))

        return io.BytesIO(NATIVE_DATA)

    driver.return_value.raw_stream.side_effect = stream
    monkeypatch.setattr(sys, "argv", ["archive"])
    archive.main()
    out, err = capsys.readouterr()
    assert "Saved backups/" in out
    assert "%" not in out
    assert "\r" not in err
    assert err.count("100%") == 3
    assert "not safe to share in most cases" in err
    assert len(err.splitlines()) == 5
    [output] = pathlib.Path("backups").glob("*.zip")

    with zipfile.ZipFile(output) as bundle:
        assert bundle.read("clickhouse/posts.native") == NATIVE_DATA


def test_busy_collection(settings: Settings, driver: AsyncMock) -> None:
    with (
        collection_lock(settings.data_dir, busy_message="busy"),
        pytest.raises(CollectionBusyError),
    ):
        archive.create_archive(settings)

    driver.assert_not_called()


def test_errors_hide_credentials(
    settings: Settings, driver: AsyncMock, monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    monkeypatch.setattr(sys, "argv", ["archive"])
    driver.side_effect = RuntimeError("fixture-password")

    with pytest.raises(SystemExit, match="1"):
        archive.main()

    out, err = capsys.readouterr()
    assert "fixture-password" not in out + err
    assert "Archive failed" in err
