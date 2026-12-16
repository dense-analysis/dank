from __future__ import annotations

import argparse
import asyncio
import re
import sys
from collections.abc import Callable
from typing import Any, cast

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
    settings: ClickHouseSettings, write: Callable[[bytes], None],
    *, on_tables: Callable[[int, int], None] | None = None,
) -> None:
    """Stream the configured database as SQL for a clean ClickHouse server."""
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
        write(f"CREATE DATABASE {database};\nUSE {database};\n".encode())
        views: list[bytes] = []
        view_engines = {"View", "MaterializedView"}
        total = sum(
            row["engine"] not in view_engines for row in objects.rows
        )
        completed = 0

        if on_tables:
            on_tables(completed, total)

        for row in objects.rows:
            definition = row["create_table_query"]

            if not definition:
                raise ValueError("Missing ClickHouse object definition")

            ddl = f"{definition};\n".encode()

            if row["engine"] in view_engines:
                views.append(ddl)
                continue

            write(ddl)
            await client.stream_inserts(quote_identifier(row["name"]), write)
            completed += 1

            if on_tables:
                on_tables(completed, total)

        # Restoring posts with the materialized views active would also
        # populate youtube_links, which already has its own INSERTs.
        for ddl in views:
            write(ddl)


if __name__ == "__main__":
    main()
