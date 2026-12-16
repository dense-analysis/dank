"""aiohttp transports for Responses and Chat Completions tool loops."""

from collections.abc import Callable, Sequence
from typing import Any, cast
from urllib.parse import urlsplit

import aiohttp

from dank.agent.config import AgentSettings
from dank.agent.responses import (
    SSE_READ_BUFFER,
    Call,
    Item,
    ResponsesSocket,
    Turn,
    responses_turn,
    sse_events,
    stream_turn,
)
from dank.agent.tools import Tool, ToolResult
from dank.errors import Busy


def chat_turn(payload: Any) -> Turn:
    match payload:
        case {
            "choices": [
                {
                    "message": msg,
                    "finish_reason": "stop" | "tool_calls",
                },
                *_,
            ],
        } if isinstance(msg, dict):
            message = cast(Item, msg)
        case _:
            raise Busy(
                "The chat model returned an incomplete or invalid response.",
            )

    calls: list[Call] = []

    for item in cast(list[Item], message.get("tool_calls") or []):
        match item:
            case {
                "id": str(id_),
                "function": {"name": str(name), "arguments": str(args)},
            }:
                calls.append(Call(id_, name, args))
            case _:
                raise Busy("The chat model returned a malformed tool call.")

    return Turn(
        message.get("content") or message.get("refusal") or "",
        calls,
        [message],
    )


class Provider:
    def __init__(
        self,
        settings: AgentSettings,
        session: aiohttp.ClientSession,
        text_delta: Callable[[str], None] | None = None,
    ) -> None:
        self.settings = settings
        self.session = session
        self.text_delta = text_delta
        self.websocket: ResponsesSocket | None = None

        if settings.uses_websocket:
            self.websocket = ResponsesSocket(
                session, settings.base_url.rstrip("/") + "/responses",
                auth(settings), codex=settings.transport == "codex_websocket",
                text_delta=text_delta,
            )

    async def aclose(self) -> None:
        if self.websocket is not None:
            await self.websocket.close()

    @property
    def chat(self) -> bool:
        return self.settings.transport == "chat_completions"

    async def turn(
        self,
        instructions: str,
        history: list[Item],
        tools: Sequence[Tool],
    ) -> Turn:
        cfg = self.settings
        definitions = [t.definition() for t in tools]
        body: Item = {"model": cfg.model}
        endpoint = cfg.base_url.rstrip("/")

        if self.chat:
            body.update(
                messages=[
                    {"role": "system", "content": instructions},
                    *history,
                ],
                max_completion_tokens=cfg.max_output_tokens,
                tools=[
                    {
                        "type": "function",
                        "function": {
                            k: v for k, v in tool.items() if k != "type"
                        },
                    }
                    for tool in definitions
                ],
            )

            if cfg.reasoning_effort:
                body["reasoning_effort"] = cfg.reasoning_effort

            endpoint += "/chat/completions"
        else:
            body.update(
                input=history,
                instructions=instructions,
                store=False,
                tools=definitions,
                include=["reasoning.encrypted_content"],
                max_output_tokens=cfg.max_output_tokens,
            )

            if cfg.reasoning_effort:
                body["reasoning"] = {"effort": cfg.reasoning_effort}

            endpoint += "/responses"

        if self.websocket is not None:
            try:
                return await self.websocket.turn(body)
            except aiohttp.WSServerHandshakeError as error:
                if cfg.transport != "codex_websocket" or error.status != 426:
                    raise

                # Codex honors HTTP 426 as a provider request to use HTTP.
                await self.websocket.close()
                self.websocket = None

        headers = auth(cfg)

        if cfg.transport == "codex_websocket":
            url = urlsplit(endpoint)
            scheme = {"ws": "http", "wss": "https"}.get(url.scheme, url.scheme)
            endpoint = url._replace(scheme=scheme).geturl()
            body["stream"] = True
            headers["Accept"] = "text/event-stream"

        async with self.session.post(
            endpoint,
            json=body,
            headers=headers,
            allow_redirects=False,
            read_bufsize=SSE_READ_BUFFER if body.get("stream") else None,
        ) as response:
            if response.status != 200:
                raise Busy(
                    f"The model endpoint returned HTTP {response.status}.",
                )

            if response.content_type == "text/event-stream" and not self.chat:
                return await stream_turn(sse_events(response), self.text_delta)

            payload = await response.json()

        return chat_turn(payload) if self.chat else responses_turn(payload)

    def result(self, call: Call, value: ToolResult) -> list[Item]:
        if not self.chat:
            return [
                {
                    "type": "function_call_output",
                    "call_id": call.id,
                    "output": value,
                },
            ]

        content = value if isinstance(value, str) else "Image attached below."

        return [{"role": "tool", "tool_call_id": call.id, "content": content}]


def image_message(url: str, *, chat: bool) -> Item:
    if chat:
        return {
            "type": "image_url",
            "image_url": {"url": url, "detail": "low"},
        }

    return {"type": "input_image", "image_url": url, "detail": "low"}


def auth(settings: AgentSettings) -> dict[str, str]:
    key = settings.api_key.get_secret_value()

    return {"Authorization": f"Bearer {key}"} if key else {}
