"""Transient chat state shared by FastAPI's background task and SSE readers."""

import asyncio
import time
from collections.abc import AsyncGenerator
from typing import Literal
from uuid import UUID, uuid4

from dank.agent.config import AgentSettings
from dank.agent.evidence import Collection
from dank.agent.markdown import rendered
from dank.agent.run import ChatRequest, run_agent
from dank.api.schemas import ApiModel
from dank.errors import DankError, NotFound, TooManyRequests

# Bound model spend and keep a finished answer around for an SSE reconnect.
MAX_ACTIVE_CHATS = 4
MAX_FINISHED_CHATS = 32
RECONNECT_SECONDS = 600
# Coalesce fast provider token deltas into reader-sized updates.
UPDATE_INTERVAL = 0.1


class ChatUpdate(ApiModel):
    status: Literal["running", "completed", "failed"]
    message: str
    markdown: str
    html: str = ""


class Conversation:
    def __init__(self) -> None:
        self.id = uuid4()
        self.update = ChatUpdate(
            status="running", message="Reading your question…", markdown="",
        )
        self.changed = asyncio.Event()
        self.finished_at: float | None = None

    def publish(self, update: ChatUpdate) -> None:
        self.update = update
        self.changed.set()
        self.changed = asyncio.Event()

    def progress(self, message: str) -> None:
        self.publish(ChatUpdate(
            status="running", message=message, markdown="",
        ))

    def text_delta(self, text: str) -> None:
        self.publish(ChatUpdate(
            status="running", message="Writing the answer…",
            markdown=self.update.markdown + text,
        ))

    async def run(
        self, settings: AgentSettings, posts: Collection, request: ChatRequest,
    ) -> None:
        try:
            report = await run_agent(
                settings, posts, request,
                progress=self.progress, text_delta=self.text_delta,
            )
            update = ChatUpdate(
                status="completed", message="", markdown=report.markdown,
                html=rendered(report.markdown),
            )
        except DankError as error:
            update = ChatUpdate(
                status="failed", message=str(error), markdown="",
            )
        except Exception:
            # Provider and database errors can contain URLs and private input.
            update = ChatUpdate(
                status="failed", message="DANK could not finish the answer.",
                markdown="",
            )

        self.finished_at = time.monotonic()
        self.publish(update)

    async def updates(self) -> AsyncGenerator[ChatUpdate]:
        while True:
            update, changed = self.update, self.changed
            yield update

            if update.status != "running":
                return

            await changed.wait()
            await asyncio.sleep(UPDATE_INTERVAL)


class Conversations:
    def __init__(self) -> None:
        self.jobs: dict[UUID, Conversation] = {}

    def prune(self) -> None:
        now = time.monotonic()
        finished = sorted(
            (job.finished_at, job.id) for job in self.jobs.values()
            if job.finished_at is not None
        )

        for index, (ended, job_id) in enumerate(finished):
            if (
                now - ended >= RECONNECT_SECONDS
                or len(finished) - index > MAX_FINISHED_CHATS
            ):
                del self.jobs[job_id]

    def start(self) -> Conversation:
        self.prune()

        active = sum(j.finished_at is None for j in self.jobs.values())

        if active >= MAX_ACTIVE_CHATS:
            raise TooManyRequests("DANK chat is busy. Try again shortly.")

        chat = Conversation()
        self.jobs[chat.id] = chat

        return chat

    def get(self, job_id: UUID) -> Conversation:
        self.prune()

        if job_id not in self.jobs:
            raise NotFound("Chat expired. Send the question again.")

        return self.jobs[job_id]
