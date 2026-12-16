"""Exercise the collector's JavaScript in Chromium on synthetic pages only."""

from __future__ import annotations

import asyncio
import json
import pathlib
import tempfile

import zendriver

from dank.scrape.reddit import login as reddit
from dank.scrape.x import session as x
from dank.scrape.zendriver import BrowserConfig, BrowserSession

OLD = """
    <button data-testid="SideNav_AccountSwitcher_Button">Account</button>
    <a data-testid="AppTabBar_Home_Link">Home</a>
"""
LINKS = """
    <a href="/home">Home</a>
    <a href="/notifications">Notifications</a>
    <a href="/compose/post">Post</a>
"""
CURRENT = f"<nav>{LINKS}</nav>"
SIDEBAR = """
    <nav>
        <a href="/home">Home</a>
        <a href="/notifications">Notifications</a>
        <a aria-label="Profile">Profile</a>
    </nav>
"""
COMPOSER = '<a href="/compose/post">Post</a>'
REDDIT = """
    <button id="expand-user-drawer-button">Profile</button>
    <a href="/notifications">Inbox</a>
"""


async def check_pages(page: zendriver.Tab) -> None:
    # Only the URL supplied to the detector changes. Chromium never navigates
    # away from about:blank or needs access to an account.
    async def detect(
        script: str, url: str, html: str, *, loading: bool = False,
    ) -> object:
        return await page.evaluate(f"""(() => {{
            const location = new URL({json.dumps(url)});
            document.body.innerHTML = {json.dumps(html)};
            Object.defineProperty(document, 'readyState', {{
                value: {json.dumps('loading' if loading else 'complete')},
                configurable: true
            }});
            return {script};
        }})()""", await_promise=True)

    async def on_x(html: str, url: str = x.X_HOME_URL) -> object:
        return await detect(x.SESSION_STATE, url, html)

    assert await on_x(OLD) is True
    assert await on_x(CURRENT) is True
    assert await on_x(SIDEBAR + COMPOSER) is True
    assert await on_x(SIDEBAR + f"<article>{COMPOSER}</article>") is False
    dialog = f'<div role="dialog">{COMPOSER}</div>'
    assert await on_x(SIDEBAR + dialog) is False
    assert await on_x(CURRENT.replace('/compose/post', '/other')) is False
    assert await on_x(f"<article>{LINKS}</article>") is False
    assert await on_x(f"<div hidden>{OLD}{CURRENT}</div>") is False
    assert await on_x(CURRENT, "https://example.org/home") is False
    assert await detect(
        x.SESSION_STATE, x.X_HOME_URL, CURRENT, loading=True,
    ) is False
    assert await on_x(CURRENT, x.X_LOGIN_URL) == "login"
    assert await on_x(CURRENT + '<dialog open>Verify</dialog>') is False
    assert await on_x(OLD + '<a href="/login">Sign in</a>') == "login"
    assert await on_x(
        CURRENT + '<input autocomplete="one-time-code">',
    ) == "verify"
    assert await on_x(
        OLD + "<button>Verify</button>", "https://x.com/account/access",
    ) == "verify"
    # Exercise the observer used by interactive login and collection.
    assert await detect(
        f"""(() => {{
            queueMicrotask(() => {{
                document.body.innerHTML = {json.dumps(SIDEBAR + COMPOSER)};
            }});
            return ({x.WAIT_FOR_SESSION_STATE})({x.SESSION_READY}, 1000);
        }})()""", x.X_HOME_URL, "",
    ) is True

    async def on_reddit(html: str, url: str = reddit.HOME) -> object:
        return await detect(reddit.SESSION_STATE, url, html)

    assert await on_reddit(REDDIT) is True
    assert await on_reddit('<a href="/submit/">Create</a>') is None
    assert await on_reddit(REDDIT, reddit.LOGIN) is False
    assert await on_reddit(REDDIT + '<dialog open>Verify</dialog>') is None
    assert await on_reddit(REDDIT + "<button>Log In</button>") is False
    assert await on_reddit(REDDIT + '<input type="password">') is False
    assert await on_reddit(REDDIT, "https://example.org/") is None


async def main() -> None:
    with tempfile.TemporaryDirectory() as directory:
        config = BrowserConfig(
            headless=True, profile_dir=pathlib.Path(directory) / "profile",
        )

        async with asyncio.timeout(45), BrowserSession(config) as session:
            browser = await session.get_browser()
            await check_pages(await browser.get("about:blank"))

    print("Synthetic X and Reddit sign-in pages passed.")


if __name__ == "__main__":
    asyncio.run(main())
