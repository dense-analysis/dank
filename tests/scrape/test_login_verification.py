from __future__ import annotations

import asyncio
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock, call

import pytest
from zendriver.core.connection import ProtocolException

from dank.scrape import youtube_login as youtube
from dank.scrape.login import LoginRequiredError, verified_login
from dank.scrape.reddit import login as reddit
from dank.scrape.x import login as x
from dank.scrape.zendriver import BrowserProfileBusyError
from tests.settings import native_settings


def _session(*states: object) -> MagicMock:
    session = MagicMock()
    session.__aenter__.return_value = session
    session.get_browser = AsyncMock()
    page = session.get_browser.return_value.get.return_value
    page.browser.stopped = False
    page.evaluate = AsyncMock(side_effect=states)

    return session


@pytest.mark.parametrize("saved", [False, True])
@pytest.mark.parametrize("early_close", [False, True])
async def test_x_manual_verification_after_closing(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str],
    *, saved: bool, early_close: bool,
) -> None:
    finish = (
        ProtocolException("target session was detached")
        if early_close else True
    )
    first = _session(None, "login", finish)
    second = _session(True if saved else "login")
    factory = MagicMock(side_effect=[first, second])
    monkeypatch.setattr(x, "BrowserSession", factory)
    credentials = AsyncMock()
    monkeypatch.setattr(x, "load_credentials", credentials)

    if saved:
        assert await x.sign_in(
            native_settings(), timeout_seconds=1, manual=True,
        )
    else:
        with pytest.raises(LoginRequiredError, match="not saved"):
            await x.sign_in(native_settings(), timeout_seconds=1, manual=True)

    output = capsys.readouterr().out
    assert ("Session saved" in output) == saved
    assert "ProtocolException" not in output
    credentials.assert_not_awaited()
    first.__aexit__.assert_awaited_once()
    second.__aexit__.assert_awaited_once()
    assert factory.call_count == 2


@pytest.mark.parametrize("initial", ["valid", "login", "closed"])
@pytest.mark.parametrize("saved", [True, False])
async def test_reddit_reopens_only_the_collector_profile(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, initial: str, *,
    saved: bool,
) -> None:
    settings = native_settings()._replace(data_dir=tmp_path)
    finish = (
        ProtocolException("connection was closed")
        if initial == "closed" else True
    )
    first = _session(
        initial == "valid", ProtocolException("context destroyed"),
        None, finish,
    )
    second = _session(saved)
    factory = MagicMock(side_effect=[first, second])
    monkeypatch.setattr(reddit, "BrowserSession", factory)
    monkeypatch.setattr(reddit, "POLL_SECONDS", 0)
    assert await reddit.sign_in(settings, timeout_seconds=1) is saved
    assert factory.call_count == 2
    config, check = [c.args[0] for c in factory.call_args_list]
    assert config.profile_dir == tmp_path / "reddit-browser-profile"
    assert not config.headless
    assert check == config._replace(headless=True)
    page = first.get_browser.return_value.get.return_value

    if initial == "valid":
        page.get.assert_not_awaited()
    else:
        page.get.assert_awaited_once_with(reddit.LOGIN)

    second.get_browser.return_value.get.assert_awaited_once_with(reddit.HOME)
    first.__aexit__.assert_awaited_once()
    second.__aexit__.assert_awaited_once()


async def test_reddit_inconclusive_check_has_no_interactive_fallback(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    session = _session(None)
    factory = MagicMock(return_value=session)
    monkeypatch.setattr(reddit, "BrowserSession", factory)

    with pytest.raises(LoginRequiredError, match="Could not confirm Reddit"):
        await reddit.sign_in(
            native_settings(), timeout_seconds=0.01, check_only=True,
        )

    assert factory.call_count == 1 and factory.call_args.args[0].headless
    session.get_browser.return_value.get.return_value.get.assert_not_awaited()
    session.__aexit__.assert_awaited_once()


@pytest.mark.parametrize("saved", [False, True])
async def test_youtube_manual_detach_verifies_once_without_credentials(
    monkeypatch: pytest.MonkeyPatch, *, saved: bool,
) -> None:
    first = _session(ProtocolException("target session was detached"))
    second = _session()
    factory = MagicMock(side_effect=[first, second])
    monkeypatch.setattr(youtube, "BrowserSession", factory)
    monkeypatch.setattr(youtube.YouTubeSession, "check", AsyncMock(
        side_effect=[False, saved],
    ))
    store = AsyncMock(return_value=True)
    monkeypatch.setattr(youtube, "save_youtube_session_from_page", store)
    assert await youtube.sign_in(
        native_settings(), timeout_seconds=1, manual=True,
    ) is saved
    assert store.await_count == int(saved)
    assert factory.call_count == 2
    assert factory.call_args.args[0].headless
    first.__aexit__.assert_awaited_once()
    second.__aexit__.assert_awaited_once()


@pytest.mark.parametrize("error", [
    BrowserProfileBusyError("busy"), asyncio.CancelledError(),
])
async def test_busy_or_cancelled_login_does_not_open_another_browser(
    error: BaseException,
) -> None:
    open_session = AsyncMock(side_effect=error)

    with pytest.raises(type(error)):
        await verified_login(
            "X", open_session, check_only=False, timeout_seconds=1,
        )

    open_session.assert_awaited_once_with(verify=False)


async def test_closed_verification_never_retries_or_leaks_details() -> None:
    open_session = AsyncMock(side_effect=[
        True, ProtocolException("target session was detached"),
    ])

    with pytest.raises(LoginRequiredError, match="Could not reopen") as error:
        await verified_login(
            "X", open_session, check_only=False, timeout_seconds=1,
        )

    assert "detached" not in str(error.value)
    assert open_session.await_args_list == [
        call(verify=False), call(verify=True),
    ]


async def test_youtube_missing_snapshot_is_not_a_verified_login(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    session = _session()
    session.get_browser.return_value.stopped = False
    factory = MagicMock(return_value=session)
    monkeypatch.setattr(youtube, "BrowserSession", factory)
    monkeypatch.setattr(youtube.YouTubeSession, "check", AsyncMock(
        return_value=True,
    ))
    monkeypatch.setattr(
        youtube, "save_youtube_session_from_page",
        AsyncMock(return_value=False),
    )

    with pytest.raises(LoginRequiredError, match="Could not save"):
        await youtube.sign_in(
            native_settings(), timeout_seconds=1, check_only=True,
        )

    factory.assert_called_once()
    session.__aexit__.assert_awaited_once()


@pytest.mark.parametrize("signed_in", [True, False])
async def test_x_check_only_never_requests_credentials(
    monkeypatch: pytest.MonkeyPatch, *, signed_in: bool,
) -> None:
    session = _session(True if signed_in else "login")
    factory = MagicMock(return_value=session)
    credentials = AsyncMock()
    monkeypatch.setattr(x, "BrowserSession", factory)
    monkeypatch.setattr(x, "load_credentials", credentials)
    assert await x.sign_in(
        native_settings(), timeout_seconds=1, check_only=True,
    ) is signed_in
    assert factory.call_count == 1 and factory.call_args.args[0].headless
    credentials.assert_not_awaited()
    session.__aexit__.assert_awaited_once()
