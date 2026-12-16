from __future__ import annotations

import asyncio
import re
from collections.abc import Callable, Iterable
from types import TracebackType
from typing import Any, BinaryIO, NamedTuple, cast

import clickhouse_connect
from clickhouse_connect.driver.asyncclient import AsyncClient
from clickhouse_connect.driver.binding import (
    finalize_query,  # type: ignore
)

from dank.config import ClickHouseSettings
from dank.model import parse_datetime as parse_datetime

# Bound memory even for very large tables. Native blocks may span reads.
_STREAM_CHUNK = 1024**2
# ClickHouse can append a late HTTP error in the last 16 KiB of a response.
# https://clickhouse.com/docs/interfaces/http#http-response-codes-caveats
_EXCEPTION_TAIL = 16 * 1024


class QueryResult(NamedTuple):
    rows: list[dict[str, Any]]


class ClickHouseClient:
    def __init__(
        self,
        settings: ClickHouseSettings,
        timeout_seconds: float = 30.0,
    ) -> None:
        if not settings.use_http:
            raise ValueError("Only HTTP ClickHouse connections are supported")

        self._settings = settings
        self._timeout_seconds = timeout_seconds
        self._client: AsyncClient | None = None

    async def __aenter__(self) -> ClickHouseClient:
        if self._client is not None:
            return self

        self._client = await clickhouse_connect.get_async_client(  # type: ignore
            host=self._settings.host,
            port=self._settings.port,
            username=self._settings.username or "",
            password=self._settings.password or "",
            database=self._settings.database,
            secure=self._settings.secure,
            connect_timeout=self._timeout_seconds,
            send_receive_timeout=self._timeout_seconds,
        )

        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        if self._client is None:
            return

        await self._client.close()
        self._client = None

    async def execute(
        self,
        query: str,
        params: dict[str, Any] | None = None,
    ) -> None:
        await self._command(query, params)

    async def fetch_json(
        self,
        query: str,
        params: dict[str, Any] | None = None,
    ) -> QueryResult:
        result = await self._query(query, params)
        column_names = cast(tuple[str, ...], result.column_names)  # type: ignore

        rows = [
            self._normalize_result_row(
                dict(zip(column_names, row, strict=True)),
            )
            for row in result.result_rows
        ]

        return QueryResult(rows=rows)

    async def insert_rows(
        self,
        table: str,
        rows: Iterable[dict[str, Any]],
    ) -> None:
        data = list(rows)

        if not data:
            return

        column_names = list(data[0].keys())
        values = [
            [row.get(column) for column in column_names]
            for row in data
        ]

        await self._ensure_client().insert(
            table,
            values,
            column_names=column_names,
        )

    async def stream_native(
        self, table: str, write: Callable[[bytes], None],
    ) -> None:
        """Copy ClickHouse's binary blocks without decoding individual rows."""
        client = self._ensure_client()
        stream = await client.raw_stream(  # type: ignore
            f"SELECT * FROM {table}", fmt="Native",
            settings={
                "asterisk_include_alias_columns": 0,
                "asterisk_include_materialized_columns": 0,
            },
        )

        def copy_blocks() -> None:
            tail = b""

            with cast(BinaryIO, stream) as response:
                while chunk := response.read(_STREAM_CHUNK):
                    write(chunk)
                    tail = (tail + chunk[-_EXCEPTION_TAIL:])[-_EXCEPTION_TAIL:]

            # Newer servers tag late exceptions. Older servers end the
            # response with a plain-text exception and their version.
            headers = getattr(stream, "headers", {})
            tag = headers.get("X-ClickHouse-Exception-Tag")

            if tag:
                failed = b"__exception__\r\n" + tag.encode() in tail
            else:
                failed = re.search(
                    rb"Code: \d+\. DB::Exception: .*\(version [^\n]+\)\s*\Z",
                    tail, re.DOTALL,
                ) is not None

            if failed:
                raise ValueError("Incomplete ClickHouse Native export")

        await asyncio.to_thread(copy_blocks)

    async def _command(
        self,
        query: str,
        params: dict[str, Any] | None,
    ) -> None:
        await self._ensure_client().command(  # type: ignore
            self._bound(query, params),
        )

    async def _query(
        self,
        query: str,
        params: dict[str, Any] | None,
    ):
        return await self._ensure_client().query(  # type: ignore
            self._bound(query, params),
        )

    def _bound(self, query: str, params: dict[str, Any] | None) -> str:
        # Given parameters, the driver reads any SQL matching {.+:.+} as using
        # server-side binds and leaves %(name)s unformatted. Two regex
        # quantifiers around a URL scheme match that. DANK only uses %(name)s,
        # so format here and never give the driver that choice.
        server_tz = self._ensure_client().client.server_tz  # type: ignore

        return finalize_query(query, params, server_tz)  # type: ignore

    def _ensure_client(self) -> AsyncClient:
        if self._client is None:
            raise RuntimeError("ClickHouse client is not initialized")

        return self._client

    @staticmethod
    def _normalize_result_row(row: dict[str, Any]) -> dict[str, Any]:
        normalized: dict[str, Any] = {}

        for key, value in row.items():
            normalized[key] = ClickHouseClient._normalize_result_value(
                key,
                value,
            )

        return normalized

    @staticmethod
    def _normalize_result_value(key: str, value: Any) -> Any:
        if key.endswith("_embedding") and isinstance(value, list):
            embedding_values = cast(list[object], value)
            numeric_values: list[int | float] = []

            for item in embedding_values:
                if not isinstance(item, int | float):
                    return embedding_values

                numeric_values.append(item)

            return tuple(float(item) for item in numeric_values)

        return value
