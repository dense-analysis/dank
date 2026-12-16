"""Read-only evidence endpoints for scheduled jobs, and interactive chat."""

from collections.abc import AsyncIterator
from datetime import datetime
from typing import Annotated
from uuid import UUID

from fastapi import APIRouter, BackgroundTasks, Depends, Request
from fastapi.sse import EventSourceResponse

from dank.agent.conversations import ChatUpdate, Conversation, Conversations
from dank.agent.evidence import (
    Collection,
    ImageResult,
    PostImage,
    PostSearch,
    SearchPage,
)
from dank.agent.history import latest_briefing
from dank.agent.markdown import rendered
from dank.agent.run import ChatRequest
from dank.agent.web.clickhouse import PostCollection
from dank.api.deps import PostgresSessionDep, ResourcesDep, SettingsDep
from dank.api.schemas import ApiModel

router = APIRouter(prefix="/api/reader/agent", tags=["agent"])


def collection(resources: ResourcesDep) -> Collection:
    return PostCollection(resources.clickhouse, resources.assets_dir)


CollectionDep = Annotated[Collection, Depends(collection)]


@router.post("/search")
async def search_posts(body: PostSearch, posts: CollectionDep) -> SearchPage:
    """Search collected evidence using bounded, typed filters."""
    return await posts.search(body)


@router.post("/image")
async def post_image(body: PostImage, posts: CollectionDep) -> ImageResult:
    """A low-resolution preview of a saved post image."""
    return await posts.image(body)


class ChatStarted(ApiModel):
    id: UUID


def conversations(request: Request) -> Conversations:
    return request.app.state.conversations


ConversationsDep = Annotated[Conversations, Depends(conversations)]


def chat_job(job_id: UUID, jobs: ConversationsDep) -> Conversation:
    return jobs.get(job_id)


@router.post("/chat", status_code=202)
async def chat(
    body: ChatRequest, settings: SettingsDep, posts: CollectionDep,
    jobs: ConversationsDep, background: BackgroundTasks,
) -> ChatStarted:
    """Start a reader conversation and return its SSE subscription ID."""
    job = jobs.start()
    background.add_task(job.run, settings.agent, posts, body)

    return ChatStarted(id=job.id)


@router.get(
    "/chat/{job_id}/events", response_class=EventSourceResponse,
    responses={"default": {
        "description": "Error",
        "content": {"application/json": {
            "schema": {"$ref": "#/components/schemas/ErrorBody"},
        }},
    }},
)
async def chat_events(
    job: Annotated[Conversation, Depends(chat_job)],
) -> AsyncIterator[ChatUpdate]:
    """Stream progress and answer snapshots, including the final state."""
    async for update in job.updates():
        yield update


class BriefingOut(ApiModel):
    window_start: datetime
    window_end: datetime
    markdown: str
    html: str


class LatestBriefing(ApiModel):
    briefing: BriefingOut | None


@router.get("/briefing")
async def read_briefing(
    settings: SettingsDep, session: PostgresSessionDep,
) -> LatestBriefing:
    """Most recent completed scheduled briefing, when history is enabled."""
    if not settings.postgres.enabled:
        return LatestBriefing(briefing=None)

    row = await latest_briefing(session)

    if not row:
        return LatestBriefing(briefing=None)

    return LatestBriefing(briefing=BriefingOut(
        window_start=row.window_start, window_end=row.window_end,
        markdown=row.markdown, html=rendered(row.markdown),
    ))
