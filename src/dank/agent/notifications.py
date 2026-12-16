"""Briefing outputs and delivery to an operator-configured destination."""

from datetime import datetime
from typing import NamedTuple

import aiohttp

from dank.agent.config import Alert
from dank.api.schemas import ApiModel
from dank.errors import Busy


class Window(NamedTuple):
    start: datetime
    end: datetime


class Notification(ApiModel):
    message: str
    sources: tuple[str, ...]


class Report(NamedTuple):
    markdown: str
    alerts: dict[str, Notification]


async def send_alert(
    session: aiohttp.ClientSession, alert: Alert, window: Window,
    notification: Notification,
) -> None:
    start, end = window.start.isoformat(), window.end.isoformat()
    key = f"dank/{start}/{end}/{alert.id}"
    body = {
        **notification.model_dump(mode="json"),
        "alert_id": alert.id, "window_start": start, "window_end": end,
        "idempotency_key": key,
    }

    try:
        async with session.post(
            alert.webhook.get_secret_value(), json=body,
            headers={"Idempotency-Key": key}, allow_redirects=False,
        ) as response:
            if not 200 <= response.status < 300:
                raise Busy(
                    f"{alert.id} delivery failed (HTTP {response.status}).",
                )
    except (aiohttp.ClientError, TimeoutError, ValueError):
        raise Busy(f"Delivery of alert {alert.id} is unconfirmed.") from None
