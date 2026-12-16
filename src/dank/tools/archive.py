"""Build a private archive of DANK data for testing on another machine."""

from __future__ import annotations

import argparse
import asyncio
import datetime as dt
import pathlib
import re
import shutil
import tempfile
import zipfile
from collections.abc import Iterator
from typing import IO

from dank.collection_lock import CollectionBusyError, collection_lock
from dank.config import Settings, load_settings
from dank.tools.clickhouse_query import dump_database

# Recognize common cookie names and URL/JSON keys, including escaped JSON
# inside SQL literals. This is a best-effort filter for sharing test data.
_SECRET = rb"""(?:
    session(?:[_-]?(?:id|token))?|jsessionid|phpsessid|reddit_session|
    auth_token|access_token|refresh_token|csrf[_-]?token|ct0|api[_-]?key|
    password|sid|hsid|ssid|sidcc|sapisid|__secure-[13]p(?:api)?sid[a-z]*
)"""
_CREDENTIAL = re.compile(
    rb"""(
        \b""" + _SECRET + rb"""\b[\\'"]*
        (?:\s*,\s*[\\'"]*value[\\'"]*)?
        \s*(?:=|:|%3d|%3a)\s*[\\'"]*
        | \bBearer\s+
    ) [^\s\\'"<>&;,\])}]+""",
    re.IGNORECASE | re.VERBOSE,
)
_HEADER = re.compile(
    rb"""(
        \b(?:cookie|set-cookie|authorization)[\\'"]*\s*:\s*[\\'"]*
    ) (?=[\w.-]+=|(?:Basic|Bearer)\s) [^\\'"\r\n<>]+""",
    re.IGNORECASE | re.VERBOSE,
)
_LOG_SECRET = re.compile(
    rb"\b" + _SECRET + rb"\b|cookie|authorization|bearer\s",
    re.IGNORECASE | re.VERBOSE,
)
_PRIVATE_NAMES = {"config.toml", "postgres-password", "cookies", "login data"}
_SKIP_SUFFIXES = (".json", ".part", ".ytdl")


def _redact_sql(statement: bytes) -> bytes:
    # Avoid running the expressions over large numeric embedding arrays.
    lower = statement.lower()

    if not any(marker in lower for marker in (
        b"session", b"sessid", b"token", b"sid", b"ct0", b"password",
        b"api", b"cookie", b"authorization", b"bearer",
    )):
        return statement

    if b"cookie" in lower or b"authorization" in lower:
        statement = _HEADER.sub(rb"\1REDACTED", statement)

    return _CREDENTIAL.sub(rb"\1REDACTED", statement)


def _assets(directory: pathlib.Path) -> Iterator[pathlib.Path]:
    # iterdir propagates read failures rather than silently losing a subtree.
    for path in directory.iterdir():
        name = path.name.casefold()

        if (
            path.is_symlink() or name.startswith(".")
            or name in _PRIVATE_NAMES or "session" in name
            or "browser-profile" in name or "cookie" in name
        ):
            continue

        if path.is_dir():
            yield from _assets(path)
        elif path.is_file() and not name.endswith(_SKIP_SUFFIXES):
            yield path


def _logs(settings: Settings) -> Iterator[tuple[pathlib.Path, str]]:
    data_dir = settings.data_dir.expanduser()
    active = settings.logging.file_path.expanduser()
    # Use archive-relative names even for absolute paths in the configuration.
    combined = {
        active.absolute(): f"logs/{active.name}",
        (data_dir / "dank.log").absolute(): "data/dank.log",
        pathlib.Path("dank.log").absolute(): "dank.log",
    }

    for path, name in combined.items():
        if path.name.casefold() in _PRIVATE_NAMES or path.parent.is_symlink():
            continue

        if path.is_file(follow_symlinks=False):
            yield path, name

        for rotated in path.parent.glob(f"{path.name}.????-??-??"):
            suffix = rotated.name.removeprefix(path.name)

            if (
                re.fullmatch(r"\.\d{4}-\d{2}-\d{2}", suffix)
                and rotated.is_file(follow_symlinks=False)
            ):
                yield rotated, name + suffix

    for action in ("scrape", "process"):
        directory = pathlib.Path("logs", action)

        if directory.parent.is_symlink() or directory.is_symlink():
            continue

        for path in directory.glob("*.log"):
            if path.is_file(follow_symlinks=False):
                yield path, path.as_posix()


def _write_sql(settings: Settings, target: IO[bytes]) -> None:
    def write(statement: bytes) -> None:
        target.write(_redact_sql(statement))

    asyncio.run(dump_database(settings.clickhouse, write))


def _write_log(path: pathlib.Path, target: IO[bytes]) -> None:
    with path.open("rb") as source:
        for line in source:
            if not _LOG_SECRET.search(line):
                target.write(line)


def _pack_zip(
    settings: Settings, assets: pathlib.Path, output: pathlib.Path,
) -> None:
    # Fast DEFLATE for text. The SQL size is unknown and can exceed 2 GiB.
    with zipfile.ZipFile(
        output, "w", compression=zipfile.ZIP_DEFLATED, compresslevel=1,
    ) as archive:
        with archive.open("dank.sql", "w", force_zip64=True) as target:
            _write_sql(settings, target)

        for asset in _assets(assets):
            # Most media is already compressed. A fresh ZipInfo also omits
            # local file permissions and modification times.
            relative = asset.relative_to(assets).as_posix()
            info = zipfile.ZipInfo(f"data/assets/{relative}")
            info.compress_type = zipfile.ZIP_STORED
            info.file_size = asset.stat().st_size

            with asset.open("rb") as source, archive.open(info, "w") as target:
                shutil.copyfileobj(source, target)

        for path, name in _logs(settings):
            with archive.open(name, "w", force_zip64=True) as target:
                _write_log(path, target)


def create_archive(settings: Settings) -> pathlib.Path:
    data = settings.data_dir.expanduser()
    assets = data / "assets"

    if assets.is_symlink() or not assets.is_dir():
        raise ArchiveError("Missing or symlinked assets directory")

    backups = pathlib.Path("backups")
    backups.mkdir(mode=0o700, exist_ok=True)
    stamp = dt.datetime.now(dt.UTC).strftime("%Y%m%dT%H%M%S%fZ")
    destination = backups / f"dank-{stamp}.zip"

    with (
        collection_lock(data, busy_message="Collection or scrub is active"),
        tempfile.TemporaryDirectory(dir=backups) as workspace,
    ):
        output = pathlib.Path(workspace, "archive.zip")
        _pack_zip(settings, assets, output)
        output.chmod(0o600)
        destination.hardlink_to(output)

    return destination


class ArchiveError(RuntimeError):
    """An archive error safe to report to the operator."""


def main() -> None:
    parser = argparse.ArgumentParser(
        prog="archive",
        description="Save ClickHouse SQL, assets and logs in a ZIP file.",
    )
    parser.add_argument("--config", default="config.toml")
    args = parser.parse_args()

    try:
        path = create_archive(load_settings(args.config))
    except (ArchiveError, CollectionBusyError) as error:
        parser.exit(1, f"archive: {error}\n")
    except OSError as error:
        parser.exit(1, f"archive: {error.strerror or 'I/O error'}\n")
    except Exception as error:
        # Driver and configuration errors may contain connection details.
        parser.exit(1, f"Archive failed ({type(error).__name__})\n")

    print(f"Saved {path}")
    print("Review before sharing. Data and logs may contain private details.")
