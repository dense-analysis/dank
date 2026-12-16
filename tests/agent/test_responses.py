import json
from collections.abc import AsyncIterator
from copy import deepcopy
from typing import Any
from unittest.mock import AsyncMock, MagicMock

import aiohttp
import pytest

from dank.agent.run import run_agent
from dank.errors import Busy
from tests.agent.test_agent import (
    FINAL,
    QUESTION,
    URL,
    FixturePosts,
    call,
    config,
    reply,
)

type Event = dict[str, Any]


def finish(id_: str, **kwargs: Any) -> Event:
    return {"type": "response.completed", "response": {"id": id_, **kwargs}}


def item_done(index: int, item: Event) -> Event:
    return {
        "type": "response.output_item.done", "output_index": index,
        "item": item,
    }


def error(code: str) -> Event:
    return {"type": "error", "status": 400, "error": {"code": code}}


class Socket:
    def __init__(self, *turns: list[Event]) -> None:
        self.turns = iter(turns)
        self.frames: list[Event] = []
        self.closed = False

    async def send_json(self, frame: Event) -> None:
        self.frames.append(deepcopy(frame))

    async def __aiter__(self) -> AsyncIterator[aiohttp.WSMessage]:
        for event in next(self.turns):
            yield aiohttp.WSMessage(
                aiohttp.WSMsgType.TEXT, json.dumps(event), "",
            )

    async def close(self) -> None:
        self.closed = True


@pytest.fixture
def session(monkeypatch: pytest.MonkeyPatch) -> MagicMock:
    session = MagicMock()
    session.__aenter__.return_value = session
    session.ws_connect = AsyncMock()
    monkeypatch.setattr(aiohttp, "ClientSession", lambda: session)

    return session


async def test_codex_negotiates_warms_and_continues(
    session: MagicMock,
) -> None:
    search = call("search_posts")
    socket = Socket(
        [finish("warm")],
        [item_done(0, search), finish("tools", output=[search])],
        [{"type": "response.output_text.delta", "delta": "**First"},
         item_done(0, FINAL["output"][0]), finish("answer")],
    )
    session.ws_connect.return_value = socket
    cfg = config(
        transport="codex_websocket", base_url="wss://model.test/v1/",
        api_key="example",
    )
    deltas: list[str] = []
    report = await run_agent(
        cfg, FixturePosts(), QUESTION, text_delta=deltas.append,
    )
    assert report.markdown == "**First light**"
    assert deltas == ["**First"]
    session.ws_connect.assert_awaited_once_with(
        "wss://model.test/v1/responses", compress=15,
        headers={
            "OpenAI-Beta": "responses_websockets=2026-02-06",
            "Authorization": "Bearer example",
        },
    )
    warm, first, second = socket.frames
    assert warm["generate"] is False
    assert warm["input"] == [QUESTION.messages[0].model_dump()]
    assert "previous_response_id" not in warm
    assert "generate" not in first
    assert first["previous_response_id"] == "warm"
    assert first["input"] == []
    assert second["previous_response_id"] == "tools"
    tool_output, = second["input"]
    assert tool_output["type"] == "function_call_output"
    assert tool_output["call_id"] == search["call_id"]
    assert URL in tool_output["output"]

    for frame in socket.frames:
        assert frame["type"] == "response.create"
        assert frame["stream"] is True
        assert frame["store"] is False
        assert frame["reasoning"] == {"effort": "low"}
        assert frame["include"] == ["reasoning.encrypted_content"]
        assert frame["model"] == cfg.model
        assert frame["tools"] == warm["tools"]
        assert frame["instructions"] == warm["instructions"]

    assert socket.closed
    session.post.assert_not_called()


@pytest.mark.parametrize("expired", [False, True], ids=["cache", "socket"])
async def test_resume_replays_history_without_rerunning_search(
    session: MagicMock, *, expired: bool,
) -> None:
    reasoning = {"type": "reasoning", "encrypted_content": "opaque"}
    search = call("search_posts")
    final = [item_done(0, FINAL["output"][0]), finish("answer", output=[])]
    turns = [
        [finish("warm")],
        [item_done(1, search), item_done(0, reasoning), finish("tools")],
        [error("websocket_connection_limit_reached" if expired
               else "previous_response_not_found")],
    ]
    sockets = (
        [Socket(*turns), Socket(final)] if expired else [Socket(*turns, final)]
    )
    session.ws_connect.side_effect = sockets
    posts = MagicMock(wraps=FixturePosts())
    posts.search = AsyncMock(wraps=FixturePosts().search)
    report = await run_agent(
        config(transport="codex_websocket"), posts, QUESTION,
    )
    posts.search.assert_awaited_once()
    assert report.markdown == "**First light**"
    assert all(socket.closed for socket in sockets)
    attempt = sockets[0].frames[2]
    replay = sockets[-1].frames[-1]
    assert attempt["previous_response_id"] == "tools"
    assert "previous_response_id" not in replay
    assert replay["input"] == [
        QUESTION.messages[0].model_dump(), reasoning, search,
        *attempt["input"],
    ]


async def test_rejected_warmup_uses_full_input(session: MagicMock) -> None:
    socket = Socket(
        [{"type": "error", "error": {"param": "generate"}}],
        [finish("answer", output=FINAL["output"])],
    )
    session.ws_connect.return_value = socket
    await run_agent(
        config(transport="codex_websocket"), FixturePosts(), QUESTION,
    )
    assert socket.frames[1]["input"] == socket.frames[0]["input"]
    assert "previous_response_id" not in socket.frames[1]
    assert "generate" not in socket.frames[1]


async def test_provider_ignoring_generate_returns_its_answer_once(
    session: MagicMock,
) -> None:
    socket = Socket([item_done(0, FINAL["output"][0]), finish("answer")])
    session.ws_connect.return_value = socket
    report = await run_agent(
        config(transport="codex_websocket"), FixturePosts(), QUESTION,
    )
    assert report.markdown == "**First light**"
    assert len(socket.frames) == 1


async def test_partial_output_prevents_continuation_retry(
    session: MagicMock,
) -> None:
    socket = Socket(
        [finish("warm")],
        [item_done(0, call("search_posts")),
         error("previous_response_not_found")],
    )
    session.ws_connect.return_value = socket
    posts = MagicMock()

    with pytest.raises(Busy, match="could not complete"):
        await run_agent(config(transport="codex_websocket"), posts, QUESTION)

    posts.search.assert_not_called()
    assert len(socket.frames) == 2
    assert socket.closed


def refuse_upgrade(session: MagicMock, status: int) -> None:
    session.ws_connect.side_effect = aiohttp.WSServerHandshakeError(
        MagicMock(), (), status=status,
    )


async def test_upgrade_required_switches_run_to_http_sse(
    session: MagicMock,
) -> None:
    refuse_upgrade(session, 426)
    cfg = config(transport="codex_websocket", base_url="ws://model.test/v1")
    search = call("search_posts")
    content = MagicMock()
    content.__aiter__.return_value = [
        b": keep-alive\r\n", b"\r\n",
        b"event: response.output_text.delta\n",
        b'data: {"type": "response.output_text.delta",\n',
        b'data: "delta": "First"}\n', b"\n",
        b"data: " + json.dumps(item_done(0, FINAL["output"][0])).encode(),
        b"\n", b"data: " + json.dumps(finish("answer")).encode(), b"\n",
    ]
    sse = reply(None)
    sse.__aenter__.return_value.content = content
    sse.__aenter__.return_value.content_type = "text/event-stream"
    session.post.side_effect = [
        reply({"id": "tools", "status": "completed", "output": [search]}),
        sse,
    ]
    deltas: list[str] = []
    report = await run_agent(
        cfg, FixturePosts(), QUESTION, text_delta=deltas.append,
    )
    assert deltas == ["First"]
    assert report.markdown == "**First light**"
    session.ws_connect.assert_awaited_once()
    post = session.post.call_args
    assert post.args == ("http://model.test/v1/responses",)
    assert post.kwargs["json"]["stream"] is True
    assert "previous_response_id" not in post.kwargs["json"]
    assert post.kwargs["json"]["input"][1] == search
    assert URL in post.kwargs["json"]["input"][2]["output"]
    assert post.kwargs["headers"] == {"Accept": "text/event-stream"}


async def test_handshake_auth_failure_is_terminal(session: MagicMock) -> None:
    refuse_upgrade(session, 401)

    with pytest.raises(Busy, match="HTTP 401"):
        await run_agent(
            config(transport="codex_websocket"), FixturePosts(), QUESTION,
        )

    session.post.assert_not_called()
