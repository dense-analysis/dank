"""Run-scoped tools. Only a scheduled briefing can request delivery."""

import html
from datetime import UTC
from typing import Annotated, Any, NamedTuple, cast
from urllib.parse import quote

import aiohttp
from pydantic import Field, ValidationError

from dank.agent.config import AgentSettings, http_endpoint
from dank.agent.evidence import Collection, PostImage, PostSearch
from dank.agent.notifications import Notification, Window
from dank.api.schemas import ApiModel

BRAVE_SEARCH_URL = "https://api.search.brave.com/res/v1/web/search"


class WebSearch(ApiModel):
    query: Annotated[str, Field(min_length=1, max_length=400)]


class NoArguments(ApiModel):
    pass


class TriggerAlert(ApiModel):
    alert_id: Annotated[str, Field(min_length=1, max_length=64)]
    message: Annotated[str, Field(min_length=1, max_length=2000)]
    evidence: Annotated[list[str], Field(min_length=1, max_length=8)] = Field(
        description="Post references (such as P1) in this window.",
    )


class Tool(NamedTuple):
    name: str
    description: str
    arguments: type[ApiModel]

    def definition(self) -> dict[str, Any]:
        return {
            "type": "function",
            "name": self.name,
            "description": self.description,
            "strict": False,
            "parameters": self.arguments.model_json_schema(),
        }


SEARCH = Tool(
    "search_posts",
    (
        "Search final posts by publication time, text, domain or category, "
        "or raw captures by scrape time. Blank filters browse newest first. "
        "Results include citations, excerpts, categories and a page offset."
    ),
    PostSearch,
)
IMAGE = Tool(
    "post_image",
    (
        "Inspect one locally collected image for a domain and post ID. "
        "The zero-based index selects among saved images ordered by URL."
    ),
    PostImage,
)
WEB = Tool(
    "brave_search",
    (
        "Search the public web with Brave. Results contain titles, context "
        "snippets and links suitable for citing alongside collection evidence."
    ),
    WebSearch,
)
ALERTS = Tool(
    "list_alerts",
    "List configured alert IDs and conditions.",
    NoArguments,
)
TRIGGER = Tool(
    "trigger_alert",
    (
        "Queue a configured alert for delivery when the briefing completes. "
        "Include matching post references. One alert per ID and window."
    ),
    TriggerAlert,
)


def one_line(text: str) -> str:
    return " ".join(text.split())


def brave_result(item: Any) -> str:
    match item:
        case {"title": str(title), "url": str(url)}:
            description: str = item.get("description") or ""
            extra = item.get("extra_snippets")
            snippets: list[object] = (
                cast(list[object], extra) if isinstance(extra, list) else []
            )
            excerpt = " ".join(
                s for s in (description, *snippets) if isinstance(s, str)
            )
            preview = one_line(html.unescape(excerpt))[:1500]

            return f"### {link(title, url)}\n> {preview}"
        case _:
            return ""


def link(label: str, url: str) -> str:
    label = (
        one_line(label)
        .replace("\\", "\\\\")
        .replace("[", "\\[")
        .replace("]", "\\]")
    )

    try:
        if http_endpoint(url):
            target = quote(url, safe=":/?#[]@!$&'*+,;=%~")

            return f"[{label}](<{target}>)"
    except ValueError:
        pass

    return label


type ToolResult = str | list[dict[str, str]]


class AgentTools:
    def __init__(
        self,
        settings: AgentSettings,
        collection: Collection,
        session: aiohttp.ClientSession,
        window: Window | None = None,
    ) -> None:
        self.settings = settings
        self.collection = collection
        self.session = session
        self.window = window
        self.pending: dict[str, Notification] = {}
        self.sources: dict[str, str] = {}
        self.definitions = [SEARCH, IMAGE]

        if settings.brave_api_key.get_secret_value():
            self.definitions.append(WEB)

        if window is not None:
            self.definitions.extend((ALERTS, TRIGGER))

    async def call(self, name: str, arguments: str) -> ToolResult:
        tool = next((t for t in self.definitions if t.name == name), None)

        if not tool:
            return "This tool is unavailable in this session."

        try:
            args = tool.arguments.model_validate_json(arguments)
        except ValidationError as error:
            # Give the model fields to repair without echoing its payload.
            fields = ", ".join(
                ".".join(map(str, e["loc"])) for e in error.errors()
            )

            return (
                f"Invalid arguments for {name}. Check the schema ({fields})."
            )

        match args:
            case PostSearch():
                return await self.search(args)
            case PostImage():
                image = await self.collection.image(args)

                if image.data_url:
                    return [
                        {
                            "type": "input_image",
                            "detail": "low",
                            "image_url": image.data_url,
                        },
                    ]

                return "No readable saved image at this index."
            case WebSearch(query=query):
                return await self.web_search(query)
            case NoArguments():
                return (
                    "\n".join(
                        f"- **{a.id}** — {a.condition}"
                        for a in self.settings.alerts
                    )
                    or "No alerts configured."
                )
            case TriggerAlert():
                return self.trigger(args)
            case _:
                raise RuntimeError("Missing agent tool implementation")

    async def search(self, args: PostSearch) -> str:
        page = await self.collection.search(args)
        lines = [f"## {args.dataset} ({len(page.posts)} results)"]

        for post in page.posts:
            ref = ""
            stamp = post.timestamp.astimezone(UTC)

            if (
                self.window
                and args.dataset == "posts"
                and self.window.start <= stamp < self.window.end
            ):
                ref = f"P{len(self.sources) + 1}"
                self.sources[ref] = post.url

            lines.extend(
                (
                    f"### {ref} {link(post.title or post.domain, post.url)}",
                    f"- Source: {one_line(post.domain)}"
                    f" · ID: {one_line(post.post_id)}",
                    f"- Time (UTC): {stamp.isoformat()}",
                    f"- Categories: {', '.join(post.categories) or 'none'}",
                    f"> {one_line(post.excerpt)}",
                ),
            )

        if page.next_offset is not None:
            lines.append(
                f"More matching records. Next offset: {page.next_offset}.",
            )

        return "\n\n".join(lines)

    async def web_search(self, query: str) -> str:
        key = self.settings.brave_api_key.get_secret_value()
        headers = {"X-Subscription-Token": key}

        try:
            async with self.session.get(
                BRAVE_SEARCH_URL,
                params={"q": query, "count": "5", "extra_snippets": "true"},
                headers=headers,
                allow_redirects=False,
            ) as response:
                if response.status != 200:
                    return (
                        f"Brave Search unavailable (HTTP {response.status})."
                    )

                payload = await response.json()

            match payload:
                case {"web": {"results": entries}} if isinstance(
                    entries, list,
                ):
                    results = (
                        brave_result(item)
                        for item in cast(list[Any], entries)[:5]
                    )

                    found = "\n\n".join(filter(None, results))

                    return found or "No Brave results."
                case _:
                    return "No Brave results."
        except (aiohttp.ClientError, TimeoutError, ValueError):
            return "Brave Search is unavailable."

    def trigger(self, args: TriggerAlert) -> str:
        if args.alert_id not in {a.id for a in self.settings.alerts}:
            return "Unknown alert ID."

        if not all(ref in self.sources for ref in args.evidence):
            return "Use matching final post references from this window."

        self.pending.setdefault(args.alert_id, Notification(
            message=args.message,
            sources=tuple(self.sources[r] for r in args.evidence),
        ))

        return f"Queued {args.alert_id} for delivery."

