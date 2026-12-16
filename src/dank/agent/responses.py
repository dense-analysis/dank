"""Read Responses stream events and continue a run on one provider socket."""

import json
from collections.abc import AsyncIterator, Callable
from typing import Any, NamedTuple, cast

import aiohttp

from dank.errors import Busy

# Negotiation used by Codex 0.172.0. The public WebSocket API can omit it.
# https://github.com/openai/codex/blob/rust-v0.172.0/codex-rs/core/src/client.rs#L1720-L1728
CODEX_BETA = "responses_websockets=2026-02-06"
# aiohttp bounds a single SSE line at twice its read buffer. Match its
# default 4 MiB WebSocket message limit for large encrypted reasoning items.
SSE_READ_BUFFER = 2 * 1024 * 1024

type Item = dict[str, Any]


class Call(NamedTuple):
    id: str
    name: str
    arguments: str


class Turn(NamedTuple):
    text: str
    calls: list[Call]
    history: list[Item]
    response_id: str | None = None


def responses_turn(payload: Any) -> Turn:
    match payload:
        case {"status": "completed", "output": output} if isinstance(
            output, list,
        ):
            items = cast(list[Item], output)
        case _:
            raise Busy("The model returned an incomplete or invalid response.")

    calls: list[Call] = []
    texts: list[str] = []

    for item in items:
        match item:
            case {
                "type": "function_call",
                "call_id": str(id_),
                "name": str(name),
                "arguments": str(args),
            }:
                calls.append(Call(id_, name, args))
            case {"type": "message", "content": parts} if isinstance(
                parts, list,
            ):
                for part in cast(list[Item], parts):
                    match part:
                        case {"type": "output_text", "text": str(value)} | {
                            "type": "refusal",
                            "refusal": str(value),
                        }:
                            texts.append(value)
                        case _:
                            continue
            case {"type": "function_call"}:
                raise Busy("The model returned a malformed tool call.")
            case _:
                # Keep reasoning items for a full-context replay.
                continue

    return Turn("\n\n".join(texts).strip(), calls, items, payload.get("id"))


class PreviousResponseMissing(Busy):
    pass


class SocketExpired(Busy):
    pass


class WarmupUnsupported(Busy):
    pass


async def socket_events(
    socket: aiohttp.ClientWebSocketResponse,
) -> AsyncIterator[Item]:
    async for message in socket:
        if message.type != aiohttp.WSMsgType.TEXT:
            break

        yield json.loads(message.data)


async def sse_events(response: aiohttp.ClientResponse) -> AsyncIterator[Item]:
    data: list[bytes] = []

    async for raw in response.content:
        line = raw.rstrip(b"\r\n")

        if line.startswith(b"data:"):
            data.append(line[5:].removeprefix(b" "))
        elif not line and data:
            payload = b"\n".join(data)
            data.clear()

            if payload == b"[DONE]":
                break

            yield json.loads(payload)


def stream_error(event: Item, *, output_started: bool) -> Busy:
    if not output_started:
        match event:
            case {"type": "error", "error": {
                "code": "previous_response_not_found",
            }}:
                return PreviousResponseMissing("Previous response expired.")
            case {"type": "error", "error": {
                "code": "websocket_connection_limit_reached",
            }}:
                return SocketExpired("The model WebSocket expired.")
            case {"type": "error", "error": {"param": "generate"}}:
                return WarmupUnsupported("The model rejected warmup.")
            case _:
                pass

    return Busy("The model endpoint could not complete the response.")


async def stream_turn(
    events: AsyncIterator[Item], text_delta: Callable[[str], None] | None,
) -> Turn:
    items: dict[int, Item] = {}
    output_started = False

    async for event in events:
        match event:
            case {"type": "response.output_item.added"}:
                output_started = True
            case {"type": "response.output_item.done", "item": item} if (
                isinstance(item, dict)
            ):
                output_started = True
                index = event.get("output_index", len(items))

                if type(index) is not int or index < 0:
                    raise Busy("The model returned an invalid output index.")

                items[index] = cast(Item, item)
            case {"type": "response.output_text.delta", "delta": str(text)}:
                output_started = True

                if text_delta:
                    text_delta(text)
            case {"type": "response.completed", "response": result} if (
                isinstance(result, dict)
            ):
                # Codex streams finalized items before an ID-only completion.
                # Other providers repeat all items in the terminal snapshot.
                response = cast(Item, result).copy()
                response.setdefault("status", "completed")

                if not response.get("output"):
                    response["output"] = [items[i] for i in sorted(items)]

                return responses_turn(response)
            case {"type": (
                "error" | "response.failed" | "response.incomplete"
                | "response.cancelled" | "response.completed"
                | "response.output_item.done"
            )}:
                raise stream_error(event, output_started=output_started)
            case _:
                continue

    raise Busy("The model connection closed before the answer was complete.")


class ResponsesSocket:
    """Own a connection and its incremental input cursor for one agent run."""

    def __init__(
        self, session: aiohttp.ClientSession, endpoint: str,
        headers: dict[str, str], *, codex: bool,
        text_delta: Callable[[str], None] | None,
    ) -> None:
        self.session = session
        self.endpoint = endpoint
        self.headers = headers
        self.codex = codex
        self.text_delta = text_delta
        self.socket: aiohttp.ClientWebSocketResponse | None = None
        self.previous_id: str | None = None
        self.input_offset = 0

    async def close(self) -> None:
        if self.socket is not None:
            await self.socket.close()
            self.socket = None

        self.previous_id = None
        self.input_offset = 0

    async def _connect(self) -> None:
        if self.codex:
            self.socket = await self.session.ws_connect(
                self.endpoint,
                headers={**self.headers, "OpenAI-Beta": CODEX_BETA},
                # RFC 7692's largest deflate window, offered by Codex too.
                compress=15,
            )
        else:
            self.socket = await self.session.ws_connect(
                self.endpoint, headers=self.headers,
            )

    async def _create(self, body: Item, *, warmup: bool = False) -> Turn:
        assert self.socket is not None
        frame: Item = {"type": "response.create", **body}

        if self.codex:
            frame["stream"] = True

        if warmup:
            frame["generate"] = False
        elif self.previous_id:
            frame.update(
                previous_response_id=self.previous_id,
                input=body["input"][self.input_offset:],
            )

        await self.socket.send_json(frame)

        return await stream_turn(
            socket_events(self.socket), None if warmup else self.text_delta,
        )

    async def turn(self, body: Item) -> Turn:
        new_connection = self.socket is None or self.socket.closed

        if new_connection:
            await self.close()
            await self._connect()

        try:
            if self.codex and new_connection:
                try:
                    warmup = await self._create(body, warmup=True)
                except WarmupUnsupported:
                    pass
                else:
                    self.previous_id = warmup.response_id
                    self.input_offset = len(body["input"])

                    if warmup.calls or warmup.text:
                        # A compatible server may ignore generate=false.
                        self.input_offset += len(warmup.history)

                        return warmup

            turn = await self._create(body)
        except PreviousResponseMissing:
            if not self.previous_id:
                raise

            # The tool outputs are already in local history. Replay them once.
            self.previous_id = None
            turn = await self._create(body)
        except SocketExpired:
            await self.close()
            await self._connect()
            turn = await self._create(body)

        self.previous_id = turn.response_id
        self.input_offset = len(body["input"]) + len(turn.history)

        return turn
