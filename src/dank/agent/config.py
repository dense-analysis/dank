"""Operator-configured model, optional search and scheduled notifications."""

from typing import Annotated, Literal, Self
from urllib.parse import urlsplit

from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    SecretStr,
    ValidationError,
    model_validator,
)

type Text = Annotated[str, Field(min_length=1, max_length=4000)]


def http_endpoint(value: str, *, websocket: bool = False) -> bool:
    url = urlsplit(value)

    schemes = (
        ("http", "https", "ws", "wss") if websocket else ("http", "https")
    )

    return bool(
        url.scheme in schemes
        and url.hostname
        and not (url.username or url.password),
    )


class Alert(BaseModel):
    model_config = ConfigDict(
        extra="forbid", frozen=True, str_strip_whitespace=True,
    )
    id: Annotated[str, Field(pattern=r"^[a-zA-Z0-9_-]{1,64}$")]
    condition: Text
    webhook: SecretStr


class AgentSettings(BaseModel):
    model_config = ConfigDict(
        extra="forbid", frozen=True, str_strip_whitespace=True,
    )
    base_url: str = "https://api.openai.com/v1"
    model: str = ""
    api_key: SecretStr = SecretStr("")
    reasoning_effort: str = ""
    transport: Literal[
        "websocket", "codex_websocket", "http", "chat_completions",
    ] = "websocket"
    brave_api_key: SecretStr = SecretStr("")
    max_rounds: Annotated[int, Field(ge=2, le=32)] = 12
    max_output_tokens: Annotated[int, Field(ge=128, le=32768)] = 4096
    timeout_seconds: Annotated[int, Field(ge=1, le=1800)] = 180
    reader_url: str = "http://127.0.0.1:8080"
    window_hours: Annotated[int, Field(ge=1, le=168)] = 24
    alerts: tuple[Alert, ...] = ()

    @property
    def uses_websocket(self) -> bool:
        return self.transport in ("websocket", "codex_websocket")

    @model_validator(mode="after")
    def valid_endpoints(self) -> Self:
        if not http_endpoint(self.base_url, websocket=self.uses_websocket):
            raise ValueError("Invalid model endpoint")

        if not all(
            http_endpoint(url)
            for url in (
                self.reader_url,
                *(a.webhook.get_secret_value() for a in self.alerts),
            )
        ):
            raise ValueError("Invalid HTTP endpoint")

        if any(
            urlsplit(url).query or urlsplit(url).fragment
            for url in (self.base_url, self.reader_url)
        ):
            raise ValueError("Base URLs must be plain API paths")

        if len({a.id for a in self.alerts}) != len(self.alerts):
            raise ValueError("Alert IDs must be unique")

        return self


def parse_agent(value: object) -> AgentSettings:
    try:
        return AgentSettings.model_validate(value)
    except ValidationError:
        # Validation errors may contain credentials and webhook paths.
        raise ValueError("Invalid agent settings in configuration") from None
