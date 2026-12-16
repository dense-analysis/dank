from __future__ import annotations

import argparse
import asyncio
import re
import sys
from collections.abc import Callable
from contextlib import AbstractContextManager
from typing import IO, Any, cast
from urllib.parse import quote

from clickhouse_connect.driver.binding import quote_identifier

from dank.config import ClickHouseSettings, load_settings
from dank.storage.clickhouse import ClickHouseClient

WRITE_KEYWORDS = {
    "insert",
    "update",
    "delete",
    "drop",
    "alter",
    "truncate",
    "create",
    "optimize",
    "system",
    "attach",
    "detach",
    "rename",
    "grant",
    "revoke",
    "kill",
}


def main() -> None:
    parser = argparse.ArgumentParser(prog="dank.tools.clickhouse_query")
    parser.add_argument(
        "--config",
        default="config.toml",
        help="Path to config.toml",
    )
    parser.add_argument(
        "-q",
        "--query",
        default=None,
        required=True,
        help="A single SELECT query to run",
    )
    parser.add_argument(
        "--full",
        action="store_true",
        help="Show full output (select ouput is truncated by default)",
    )
    args = parser.parse_args()

    try:
        safe_query = _validate_select_query(args.query)
    except ValueError as e:
        sys.exit(str(e))

    asyncio.run(_run_query(args.config, safe_query, full=args.full))


def _validate_select_query(query: str) -> str:
    normalized = query.strip()

    if normalized.endswith(";"):
        normalized = normalized[:-1].strip()

    lowered = normalized.lower()


    if (
        not lowered.startswith("select")
        and not lowered.startswith("show")
        and not lowered.startswith("explain")
    ):
        raise ValueError("Only SELECT, SHOW, EXPLAIN queries are allowed")

    if ";" in normalized:
        raise ValueError("Only a single statement is allowed")

    if re.search(r"\binto\s+outfile\b", lowered):
        raise ValueError("INTO OUTFILE is not allowed")

    if lowered.startswith("select") or lowered.startswith("explain"):
        for keyword in WRITE_KEYWORDS:
            if re.search(rf"\b{keyword}\b", lowered):
                raise ValueError(f"Keyword {keyword!r} is not allowed")

    return normalized


def _print_rows(
    rows: list[dict[str, object]],
    *,
    full: bool,
) -> None:
    print(f"**{len(rows)} rows returned**")

    for row_num, row in enumerate(rows, 1):
        print()
        print(f"## Row {row_num}")

        for key, value in row.items():
            if full:
                # Print full values.
                print(f"{key}: {value!r}")
            else:
                # Print truncated values.
                match value:
                    case str() if len(value) > 70:
                        # Truncate strings.
                        out = repr(value[:67] + "...")
                    case list() if len(value) > 4:  # type: ignore
                        # Truncate arrays like embeddings.
                        value = cast(list[Any], value)[:4]
                        out = repr(value)[:-1] + ", ...]"
                    case _:
                        out = repr(value)

                print(f"{key}: {out}")


async def _run_query(
    config_path: str,
    query: str,
    *,
    full: bool = False,
) -> None:
    settings = load_settings(config_path)
    query_lower = query.lower()

    async with ClickHouseClient(settings.clickhouse) as clickhouse_client:
        try:
            result = await clickhouse_client.fetch_json(query)
        except Exception as e:
            match e.args:
                case (str() as msg, *_) if "DB::Exception" in msg:
                    sys.exit(msg.split("DB::Exception: ", 1)[-1])
                case _:
                    raise

        if query_lower.startswith("show"):
            # Handle SHOW output specially.
            print(result.rows[0]["statement"])
        elif (
            query_lower.startswith("explain")
            and not query_lower.startswith("explain estimate")
        ):
            # Handle EXPLAIN output specially.
            # EXPLAIN ESTIMATE output reads like regular rows.
            for row in result.rows:
                print(row["explain"])
        else:
            # Handle the default case of printing row values.
            _print_rows(result.rows, full=full)


async def dump_database(
    settings: ClickHouseSettings,
    open_data: Callable[[str], AbstractContextManager[IO[bytes]]],
    report: Callable[[int, int, int], None],
) -> str:
    """Stream one Native file per table and return the client restore SQL."""
    async with ClickHouseClient(settings, timeout_seconds=300) as client:
        objects = await client.fetch_json("""
            SELECT name, engine, create_table_query
            FROM system.tables
            WHERE database = currentDatabase() AND NOT is_temporary
            ORDER BY name
        """)

        if not objects.rows:
            raise ValueError("No ClickHouse tables to export")

        database = quote_identifier(settings.database)
        sql = [f"CREATE DATABASE {database};", f"USE {database};"]
        tables: list[str] = []
        views: list[str] = []

        for row in objects.rows:
            definition = row["create_table_query"]

            if not definition:
                raise ValueError("Missing ClickHouse object definition")

            if row["engine"] in {"View", "MaterializedView"}:
                views.append(f"{definition};")
            else:
                sql.append(f"{definition};")
                tables.append(row["name"])

        total = len(tables)
        size = 0
        report(0, total, size)

        for completed, name in enumerate(tables):
            table = quote_identifier(name)
            # A database identifier must never become a path or INFILE glob.
            member = f"clickhouse/{quote(name, safe='')}.native"
            start = size

            with open_data(member) as target:
                def write(chunk: bytes, done: int = completed) -> None:
                    nonlocal size
                    size += target.write(chunk)
                    report(done, total, size)

                await client.stream_native(table, write)

            # An empty table may produce a zero-byte stream.
            if size > start:
                sql.append(
                    f"INSERT INTO {table} FROM INFILE '{member}' "
                    "FORMAT Native;",
                )

            report(completed + 1, total, size)

        # Restoring posts with the materialized views active would also
        # populate youtube_links, which already has its own Native file.
        return "\n".join([*sql, *views, ""])


if __name__ == "__main__":
    main()
