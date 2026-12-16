"""Build a private archive of DANK data for testing on another machine."""

from __future__ import annotations

import argparse
import asyncio
import datetime as dt
import os
import pathlib
import re
import shutil
import sys
import tempfile
import time
import zipfile
from collections.abc import Iterator
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from typing import IO, TextIO

from dank.collection_lock import CollectionBusyError, collection_lock
from dank.config import Settings, load_settings
from dank.tools.clickhouse_query import dump_database

_PRIVATE_NAMES = {"config.toml", "postgres-password", "cookies", "login data"}
_SKIP_SUFFIXES = (".json", ".part", ".ytdl")
_MIB = 1024**2
_BAR_WIDTH = 20
# Refresh in place on a terminal. Keep Docker and redirected logs sparse.
_TTY_INTERVAL = 0.2
_LOG_INTERVAL = 15.0
_COPY_CHUNK = _MIB


class _Progress:
    def __init__(self, stream: TextIO | None) -> None:
        self.stream = stream
        self.interactive = stream is not None and stream.isatty()
        self.next_update = 0.0
        self.width = 0

    def show(
        self, label: str, done: int, total: int, detail: str,
    ) -> None:
        if self.stream is None:
            return

        now = time.monotonic()
        finished = done >= total

        if not finished and now < self.next_update:
            return

        percent = 100 if finished else 100 * done // total
        filled = _BAR_WIDTH * percent // 100
        bar = ("#" * filled).ljust(_BAR_WIDTH, "-")
        line = f"{label:6} [{bar}] {percent:3}%  {detail}"

        if self.interactive:
            line = line.ljust(self.width)
            self.width = 0 if finished else len(line)

        end = "\r" if self.interactive and not finished else "\n"
        print(line, file=self.stream, end=end, flush=True)
        interval = _TTY_INTERVAL if self.interactive else _LOG_INTERVAL
        self.next_update = 0.0 if finished else now + interval

    def close(self) -> None:
        if self.width:
            print(file=self.stream)


def _assets(
    directory: pathlib.Path, prefix: str = "data/assets",
) -> Iterator[zipfile.ZipInfo]:
    with os.scandir(directory) as entries:
        for entry in entries:
            name = entry.name.casefold()

            if (
                name.startswith(".") or name in _PRIVATE_NAMES
                or "session" in name or "browser-profile" in name
                or "cookie" in name
            ):
                continue

            member = f"{prefix}/{entry.name}"

            if entry.is_dir(follow_symlinks=False):
                yield from _assets(pathlib.Path(entry.path), member)
            elif (
                not name.endswith(_SKIP_SUFFIXES)
                and entry.is_file(follow_symlinks=False)
            ):
                info = zipfile.ZipInfo(member)
                info.compress_type = zipfile.ZIP_STORED
                info.file_size = entry.stat(follow_symlinks=False).st_size
                yield info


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


def _write_sql(
    settings: Settings, target: IO[bytes], progress: _Progress,
) -> None:
    completed = total = size = 0

    def report() -> None:
        progress.show(
            "SQL", completed, total,
            f"{completed}/{total} tables  {size / _MIB:.1f} MiB",
        )

    def tables(done: int, count: int) -> None:
        nonlocal completed, total
        completed, total = done, count
        report()

    def write(statement: bytes) -> None:
        nonlocal size
        size += target.write(statement)

        if completed < total:
            report()

    asyncio.run(dump_database(settings.clickhouse, write, on_tables=tables))


def _write_assets(
    archive: zipfile.ZipFile, assets: pathlib.Path,
    entries: list[zipfile.ZipInfo], progress: _Progress,
) -> None:
    total = sum(info.file_size for info in entries)
    copied = 0
    progress.show("Assets", 0, total, f"0/{total / _MIB:.1f} MiB")

    for info in entries:
        path = assets / info.filename.removeprefix("data/assets/")

        with path.open("rb") as source, archive.open(info, "w") as target:
            while chunk := source.read(_COPY_CHUNK):
                copied += target.write(chunk)
                progress.show(
                    "Assets", copied, total,
                    f"{copied / _MIB:.1f}/{total / _MIB:.1f} MiB",
                )


def _pack_zip(
    settings: Settings, assets: pathlib.Path, output: pathlib.Path,
    progress: _Progress,
) -> None:
    # Fast DEFLATE for text. The SQL size is unknown and can exceed 2 GiB.
    with zipfile.ZipFile(
        output, "w", compression=zipfile.ZIP_DEFLATED, compresslevel=1,
    ) as archive:
        # Collect the ZIP directory and byte total during the SQL dump.
        # Only the main export writes ZIP entries.
        with ThreadPoolExecutor(max_workers=1) as pool:
            entries = pool.submit(list, _assets(assets))

            with archive.open("dank.sql", "w", force_zip64=True) as target:
                _write_sql(settings, target, progress)

        _write_assets(archive, assets, entries.result(), progress)
        logs = list(_logs(settings))
        progress.show("Logs", 0, len(logs), f"0/{len(logs)} files")

        for count, (path, name) in enumerate(logs, 1):
            with (
                path.open("rb") as source,
                archive.open(name, "w", force_zip64=True) as target,
            ):
                shutil.copyfileobj(source, target, length=_COPY_CHUNK)

            progress.show(
                "Logs", count, len(logs), f"{count}/{len(logs)} files",
            )


def create_archive(
    settings: Settings, *, progress_stream: TextIO | None = None,
) -> pathlib.Path:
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

        with closing(_Progress(progress_stream)) as progress:
            _pack_zip(settings, assets, output, progress)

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
        path = create_archive(
            load_settings(args.config), progress_stream=sys.stderr,
        )
    except (ArchiveError, CollectionBusyError) as error:
        parser.exit(1, f"archive: {error}\n")
    except OSError as error:
        parser.exit(1, f"archive: {error.strerror or 'I/O error'}\n")
    except Exception as error:
        # Driver and configuration errors may contain connection details.
        parser.exit(1, f"Archive failed ({type(error).__name__})\n")

    print(f"Saved {path}")
    print(
        "Warning: Archives are not safe to share in most cases. "
        "SQL and logs may contain credentials and private data.",
        file=sys.stderr,
    )
