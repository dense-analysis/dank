import base64
import json
from datetime import UTC, datetime, timedelta
from io import BytesIO
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock, MagicMock

import aiohttp
import pytest
from PIL import Image
from pydantic import ValidationError

from dank.agent.briefing import reporting_window
from dank.agent.config import AgentSettings, parse_agent
from dank.agent.evidence import (
    EvidenceRow,
    ImageResult,
    PostImage,
    PostSearch,
    SearchPage,
)
from dank.agent.images import uploaded_image
from dank.agent.notifications import Window, send_alert
from dank.agent.provider import Provider
from dank.agent.run import ChatMessage, ChatRequest, conversation, run_agent
from dank.agent.tools import AgentTools
from dank.agent.web.clickhouse import PostCollection
from dank.errors import Busy, InvalidInput
from dank.storage.clickhouse import QueryResult

NOW = datetime(2026, 11, 25, 12, tzinfo=UTC)
URL = "https://science.example/telescope"
QUESTION = ChatRequest(messages=(ChatMessage(role="user", content="News?"),))


def config(**kwargs: Any) -> AgentSettings:
    return parse_agent({
        "model": "local-news-model", "reasoning_effort": "low",
        "alerts": [{
            "id": "science", "condition": "New telescopes",
            "webhook": "https://notify.example/private",
        }], **kwargs,
    })


class FixturePosts:
    async def search(self, request: PostSearch) -> SearchPage:
        return SearchPage(posts=(EvidenceRow(
            domain="science.example", post_id="42", title="First light",
            url=URL, timestamp=NOW, categories=("Science",),
            excerpt="The observatory opened.",
        ),), next_offset=1)

    async def image(self, request: PostImage) -> ImageResult:
        return ImageResult(data_url="data:image/jpeg;base64,fixture")


def call(name: str, args: str = "{}") -> dict[str, Any]:
    return {
        "type": "function_call", "name": name, "call_id": f"id_{name}",
        "arguments": args,
    }


def completed(*items: dict[str, Any]) -> dict[str, Any]:
    return {"status": "completed", "id": "response_1", "output": list(items)}


FINAL = completed({"type": "message", "content": [
    {"type": "output_text", "text": "**First light**"},
]})


def reply(body: Any, status: int = 200) -> MagicMock:
    response = MagicMock(status=status)
    response.json = AsyncMock(return_value=body)
    context = MagicMock()
    context.__aenter__.return_value = response

    return context


async def test_http_replays_reasoning_and_answers_every_call() -> None:
    reasoning = {"type": "reasoning", "encrypted_content": "opaque"}
    session = MagicMock()
    first = completed(reasoning, call("search_posts"), call("list_alerts"))
    session.post.side_effect = [reply(first), reply(FINAL)]
    cfg = config(transport="http", api_key="model-secret")
    tools = AgentTools(cfg, FixturePosts(), session)
    output = await conversation(
        Provider(cfg, session), tools,
        [QUESTION.messages[0].model_dump()], NOW,
    )
    request = session.post.call_args.kwargs
    body = request["json"]
    assert output == "**First light**"
    assert request["headers"] == {"Authorization": "Bearer model-secret"}
    assert body["model"] == cfg.model
    assert body["reasoning"] == {"effort": "low"}
    assert "previous_response_id" not in body
    assert body["store"] is False
    assert reasoning in body["input"]
    assert "Science" in body["input"][-2]["output"]
    assert URL in body["input"][-2]["output"]
    assert body["input"][-1]["output"] == (
        "This tool is unavailable in this session."
    )
    assert {t["name"] for t in body["tools"]} == {"search_posts", "post_image"}
    assert not tools.pending


async def test_websocket_uses_one_connection_and_incremental_tool_results(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    cfg = config(base_url="http://model.test/v1", api_key="socket-secret")
    socket = MagicMock(closed=False)
    socket.send_json = AsyncMock()
    socket.close = AsyncMock()

    def event(kind: str, response: dict[str, Any]) -> MagicMock:
        return MagicMock(type=aiohttp.WSMsgType.TEXT, data=json.dumps({
            "type": kind, "response": response,
        }))

    async def events():
        yield event("response.created", {})
        response = (
            completed(call("search_posts")) if socket.send_json.call_count == 1
            else FINAL
        )
        yield event("response.completed", response)

    socket.__aiter__.side_effect = events
    session = MagicMock()
    session.ws_connect = AsyncMock(return_value=socket)
    session.__aenter__.return_value = session
    monkeypatch.setattr(aiohttp, "ClientSession", lambda: session)
    assert (await run_agent(cfg, FixturePosts(), QUESTION)).markdown == (
        "**First light**"
    )
    session.ws_connect.assert_called_once_with(
        "http://model.test/v1/responses",
        headers={"Authorization": "Bearer socket-secret"},
    )
    assert socket.send_json.await_count == 2
    body = socket.send_json.call_args.args[0]
    assert body["type"] == "response.create"
    assert "stream" not in body
    assert "generate" not in socket.send_json.call_args_list[0].args[0]
    assert body["previous_response_id"] == "response_1"
    [result] = body["input"]
    assert result["call_id"] == "id_search_posts"
    assert URL in result["output"]


async def test_chat_completions_preserves_tool_order_and_vision() -> None:
    cfg = config(transport="chat_completions")
    session = MagicMock()
    message = {"role": "assistant", "tool_calls": [
        {"id": "image", "type": "function", "function": {
            "name": "post_image",
            "arguments": '{"domain":"science.example","post_id":"42"}',
        }},
        {"id": "search", "type": "function", "function": {
            "name": "search_posts", "arguments": "{}",
        }},
    ]}
    session.post.side_effect = [
        reply({"choices": [
            {"finish_reason": "tool_calls", "message": message},
        ]}),
        reply({"choices": [{"finish_reason": "stop", "message": {
            "role": "assistant", "content": "A telescope.",
        }}]}),
    ]
    out = await conversation(
        Provider(cfg, session), AgentTools(cfg, FixturePosts(), session),
        [QUESTION.messages[0].model_dump()], NOW,
    )
    request = session.post.call_args
    assert out == "A telescope."
    assert request.args[0].endswith("/chat/completions")
    body = request.kwargs["json"]
    assert body["reasoning_effort"] == "low"
    messages = body["messages"]
    assert [m["role"] for m in messages] == [
        "system", "user", "assistant", "tool", "tool", "user",
    ]
    assert messages[-3]["tool_call_id"] == "image"
    assert messages[-2]["tool_call_id"] == "search"
    assert messages[-1]["content"][0]["image_url"]["detail"] == "low"


async def test_alert_uses_window_evidence_and_configured_webhook() -> None:
    session = MagicMock()
    window = Window(NOW, NOW + timedelta(days=1))
    cfg = config()
    tools = AgentTools(cfg, FixturePosts(), session, window)
    assert "private" not in await tools.call("list_alerts", "{}")
    await tools.call("search_posts", '{"dataset":"captures"}')
    trigger = json.dumps({
        "alert_id": "science", "message": "First light", "evidence": ["P1"],
    })
    assert "matching final post" in await tools.call("trigger_alert", trigger)
    await tools.call("search_posts", "{}")
    assert "Queued" in await tools.call("trigger_alert", trigger)
    await tools.call("trigger_alert", trigger)
    assert list(tools.pending) == ["science"]
    session.post.assert_not_called()
    session.post.return_value = reply(None, 204)
    await send_alert(session, cfg.alerts[0], window, tools.pending["science"])
    request = session.post.call_args
    assert request.args == ("https://notify.example/private",)
    assert request.kwargs["json"]["sources"] == [URL]
    assert request.kwargs["allow_redirects"] is False
    assert request.kwargs["headers"]["Idempotency-Key"].endswith("/science")

    older = AgentTools(cfg, FixturePosts(), session, Window(
        NOW - timedelta(days=1), NOW,
    ))
    await older.search(PostSearch())
    assert not older.sources


async def test_tool_arguments_brave_and_secret_handling() -> None:
    cfg = config(brave_api_key="brave-secret")
    session = MagicMock()
    session.get.return_value = reply({"web": {"results": [
        {"url": URL, "title": "Telescope", "description": "First light"},
    ]}})
    tools = AgentTools(cfg, FixturePosts(), session)
    assert "Invalid arguments" in await tools.call(
        "search_posts", '{"table":"category_training"}',
    )
    assert URL in await tools.call("brave_search", '{"query":"first light"}')
    assert session.get.call_args.kwargs["headers"] == {
        "X-Subscription-Token": "brave-secret",
    }

    with pytest.raises(ValueError, match="Invalid agent settings") as exc:
        parse_agent({"api_key": "private-secret", "unknown": 1})

    assert "private-secret" not in str(exc.value)
    assert config(base_url="wss://model.test/v1").base_url.startswith("wss:")
    session.get.return_value = reply({"web": {"results": None}})
    result = await tools.call("brave_search", '{"query":"sky"}')
    assert result == "No Brave results."


async def test_unfinished_turns_never_publish_a_briefing() -> None:
    cfg = config(transport="http", max_rounds=2)
    session = MagicMock()
    session.post.return_value = reply(completed(call("search_posts")))
    tools = AgentTools(cfg, FixturePosts(), session)

    with pytest.raises(Busy, match="round limit"):
        await conversation(Provider(cfg, session), tools, [], NOW)

    session.post.return_value = reply({"status": "incomplete", "output": []})

    with pytest.raises(Busy, match="incomplete"):
        await conversation(Provider(cfg, session), tools, [], NOW)


def test_utc_windows_and_input_validation() -> None:
    start, end = reporting_window(NOW, 24)
    assert end == NOW.replace(hour=0)
    assert start == end - timedelta(days=1)
    assert reporting_window(NOW, 6, end).start == end - timedelta(hours=6)

    with pytest.raises(ValueError, match="timezone"):
        reporting_window(NOW, 24, datetime(2026, 11, 25))

    for args in (
        {"start": NOW, "end": NOW}, {"dataset": "captures", "category": "X"},
        {"start": "2026-01-01T00:00:00"}, {"limit": 25}, {"sql": "SELECT 1"},
    ):
        with pytest.raises(ValidationError):
            PostSearch.model_validate(args)


async def test_image_bounds_and_asset_directory(memory_path: Path) -> None:
    picture = BytesIO()
    Image.new("RGB", (1200, 600)).save(picture, "PNG")
    url = uploaded_image(base64.b64encode(picture.getvalue()).decode())
    prefix, encoded = url.split(",", 1)
    assert prefix == "data:image/jpeg;base64"

    with Image.open(BytesIO(base64.b64decode(encoded))) as image:
        assert image.size == (512, 256)
        assert not image.getexif()

    for invalid in ("%bad-base64", "非", base64.b64encode(b"plain").decode()):
        with pytest.raises(InvalidInput):
            uploaded_image(invalid)

    assets = memory_path / "assets"
    assets.mkdir()
    outside = memory_path / "outside.png"
    outside.write_bytes(picture.getvalue())
    (assets / "pointer.png").symlink_to(outside)
    db = MagicMock()
    db.fetch_json = AsyncMock(return_value=QueryResult([{
        "local_path": str(assets / "pointer.png"),
    }]))
    result = await PostCollection(db, assets).image(
        PostImage(domain="science.example", post_id="42"),
    )
    assert result.data_url is None


async def test_search_keeps_all_model_values_in_bound_parameters(
    memory_path: Path,
) -> None:
    db = MagicMock()
    row = dict(domain="news", post_id="6", url=URL, heading="Telescope",
               timestamp=NOW.replace(tzinfo=None), labels=["Science"],
               excerpt="First light.")
    db.fetch_json = AsyncMock(return_value=QueryResult([row, row]))
    untrusted = "unquoted ' text"
    collection = PostCollection(db, memory_path)
    page = await collection.search(PostSearch(
        domain=untrusted, category="Science", start=NOW, query="telescope",
        limit=1, offset=4,
    ))
    assert page.next_offset == 5
    assert page.posts[0].timestamp == NOW
    sql, params = db.fetch_json.call_args.args
    assert "FROM posts FINAL" in sql and "has(categories.name," in sql
    assert untrusted not in sql and params["domain"] == untrusted
    assert "category_training" not in sql
    await collection.search(PostSearch(dataset="captures", query="telescope"))
    assert "FROM raw_posts" in db.fetch_json.call_args.args[0]
