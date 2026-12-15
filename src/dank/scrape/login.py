"""Close each login browser before checking persistence in a fresh one."""

from __future__ import annotations

import asyncio
import signal
from typing import Protocol

from zendriver.core.connection import ProtocolException

# Allow time for browser startup, navigation and cleanup outside the UI wait.
BROWSER_BUDGET_SECONDS = 60


class OpenSession(Protocol):
    async def __call__(self, *, verify: bool) -> bool: ...


class LoginRequiredError(RuntimeError):
    pass


class LoginWindowClosed(LoginRequiredError):
    pass


def cancel_on_termination() -> None:
    task = asyncio.current_task()

    if task is not None:
        asyncio.get_running_loop().add_signal_handler(
            signal.SIGTERM, task.cancel,
        )


def check_for_disconnect(error: ProtocolException) -> None:
    # Navigation also raises ProtocolException, but keeps the tab attached.
    if any(fragment in str(error).lower() for fragment in (
        "target session was detached", "connection was closed",
        "target closed", "session closed", "no target with given id",
    )):
        raise LoginWindowClosed("Sign-in window closed.") from None


async def verified_login(
    site: str, open_session: OpenSession, *,
    check_only: bool, timeout_seconds: float,
) -> bool:
    """A retry may check the saved profile, never replay sign-in."""
    cancel_on_termination()

    async def attempt(*, verify: bool) -> bool:
        limit = BROWSER_BUDGET_SECONDS + (0 if verify else timeout_seconds)

        try:
            async with asyncio.timeout(limit):
                return await open_session(verify=verify)
        except ProtocolException as error:
            check_for_disconnect(error)
            raise LoginRequiredError(
                f"Could not check the {site} page. Retry sign-in.",
            ) from None
        except TimeoutError:
            raise LoginRequiredError(
                f"The {site} browser timed out. Retry sign-in.",
            ) from None
        except ConnectionError:
            raise LoginWindowClosed("Sign-in window disconnected.") from None

    if not check_only:
        try:
            if not await attempt(verify=False):
                return False
        except LoginWindowClosed:
            print(f"The {site} window closed before confirmation.", flush=True)

        print(f"Reopening the browser to verify {site} sign-in.", flush=True)

    try:
        return await attempt(verify=True)
    except LoginWindowClosed:
        raise LoginRequiredError(
            f"Could not reopen the {site} session. Retry sign-in.",
        ) from None
