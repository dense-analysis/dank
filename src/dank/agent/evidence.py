"""The agent's bounded collection vocabulary, shared with the reader API."""

from typing import Annotated, Literal, Protocol, Self

from pydantic import (
    AwareDatetime,
    BeforeValidator,
    Field,
    StringConstraints,
    model_validator,
)

from dank.api.schemas import ApiModel
from dank.model import parse_datetime

type Identity = Annotated[
    str, StringConstraints(min_length=1, max_length=2048),
]
type FilterText = Annotated[str, StringConstraints(max_length=256)]


class PostSearch(ApiModel):
    dataset: Literal["posts", "captures"] = Field(
        default="posts",
        description="Final posts or original scraped captures.",
    )
    query: FilterText = Field(
        default="", description="Substring in title or body.",
    )
    domain: FilterText = ""
    post_id: Annotated[str, StringConstraints(max_length=2048)] = ""
    category: FilterText = Field(
        default="", description="Exact saved post category.",
    )
    start: AwareDatetime | None = Field(
        default=None, description="Inclusive ISO timestamp.",
    )
    end: AwareDatetime | None = Field(
        default=None, description="Exclusive ISO timestamp.",
    )
    per_domain: Annotated[int, Field(ge=0, le=24)] = Field(
        default=0,
        description="Cap rows per domain for a balanced sample (0 disables).",
    )
    offset: Annotated[int, Field(ge=0, le=10000)] = 0
    limit: Annotated[int, Field(ge=1, le=24)] = 12

    @model_validator(mode="after")
    def valid_filters(self) -> Self:
        if self.start and self.end and self.start >= self.end:
            raise ValueError("The start must precede the end")

        if self.category and self.dataset == "captures":
            raise ValueError("Categories belong to final posts")

        return self


class PostImage(ApiModel):
    domain: Identity
    post_id: Identity
    index: Annotated[int, Field(ge=0, le=15)] = 0


class EvidenceRow(ApiModel):
    domain: str
    post_id: str
    url: str
    title: str
    timestamp: Annotated[AwareDatetime, BeforeValidator(parse_datetime)]
    categories: tuple[str, ...]
    excerpt: str


class SearchPage(ApiModel):
    posts: tuple[EvidenceRow, ...]
    next_offset: int | None


class ImageResult(ApiModel):
    data_url: str | None


class Collection(Protocol):
    async def search(self, request: PostSearch) -> SearchPage: ...
    async def image(self, request: PostImage) -> ImageResult: ...
