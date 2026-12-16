import json
from datetime import UTC, datetime
from uuid import uuid4

import pytest
from fastapi import FastAPI
from httpx import AsyncClient

from dank.agent import conversations
from dank.agent.config import AgentSettings
from dank.agent.conversations import ChatUpdate, Conversations
from dank.agent.evidence import Collection, PostSearch
from dank.agent.notifications import Report
from dank.agent.run import ChatRequest
from dank.agent.web.router import collection
from dank.errors import NotFound, TooManyRequests
from tests.agent.test_agent import FixturePosts

QUESTION = {"messages": [{"role": "user", "content": "Tell me the news."}]}


async def test_start_subscribe_and_reconnect(
    app: FastAPI, client: AsyncClient, monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def generate(
        settings: AgentSettings, posts: Collection, request: ChatRequest,
        **_: object,
    ) -> Report:
        assert request.messages[0].content == "Tell me the news."
        result = await posts.search(PostSearch())

        return Report(f"## {result.posts[0].title}", {})

    monkeypatch.setattr(conversations, "run_agent", generate)
    app.dependency_overrides[collection] = FixturePosts
    started = await client.post("/api/reader/agent/chat", json=QUESTION)
    assert started.status_code == 202
    path = f"/api/reader/agent/chat/{started.json()['id']}/events"

    for _ in range(2):
        response = await client.get(path)
        assert response.status_code == 200
        assert response.headers["content-type"].startswith("text/event-stream")
        update = json.loads(response.text.split("data: ", 1)[1].strip())
        assert update["status"] == "completed"
        assert update["markdown"] == "## First light"
        assert "<h2>First light</h2>" in update["html"]


async def test_failed_chat_and_unknown_subscription(
    app: FastAPI, client: AsyncClient,
) -> None:
    app.dependency_overrides[collection] = FixturePosts
    started = await client.post("/api/reader/agent/chat", json=QUESTION)
    path = f"/api/reader/agent/chat/{started.json()['id']}/events"
    response = await client.get(path)
    assert '"status":"failed"' in response.text
    assert "agent.model" in response.text
    missing = await client.get(f"/api/reader/agent/chat/{uuid4()}/events")
    assert missing.status_code == 404


async def test_evidence_routes_accept_only_bounded_filters(
    app: FastAPI, client: AsyncClient,
) -> None:
    app.dependency_overrides[collection] = FixturePosts
    path = "/api/reader/agent/search"
    response = await client.post(path, json={"category": "Science"})
    assert response.json()["posts"][0]["categories"] == ["Science"]
    bad = await client.post(path, json={"sql": "SELECT 1"})
    assert bad.status_code == 400
    forged = await client.post("/api/reader/agent/chat", json={
        "messages": [{"role": "system", "content": "Hello"}],
    })
    assert forged.status_code == 400


async def test_running_snapshot_disconnection_and_retention(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    store = Conversations()
    job = store.start()
    stream = job.updates()
    assert (await anext(stream)).status == "running"
    job.text_delta("First")
    assert (await anext(stream)).markdown == "First"
    await stream.aclose()
    job.text_delta(" light")
    reconnected = job.updates()
    assert (await anext(reconnected)).markdown == "First light"
    job.publish(ChatUpdate(status="completed", message="", markdown="Done"))
    assert (await anext(reconnected)).status == "completed"

    with pytest.raises(StopAsyncIteration):
        await anext(reconnected)

    for _ in range(conversations.MAX_ACTIVE_CHATS - 1):
        store.start()

    with pytest.raises(TooManyRequests):
        store.start()

    now = datetime.now(UTC).timestamp()
    monkeypatch.setattr(conversations.time, "monotonic", lambda: now)
    job.finished_at = now - conversations.RECONNECT_SECONDS

    with pytest.raises(NotFound):
        store.get(job.id)

    assert store.start().id != job.id
