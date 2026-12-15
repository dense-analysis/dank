"""Manually sign in to the Reddit collector's isolated browser profile."""

from __future__ import annotations

import argparse
import asyncio
import math
import sys

import zendriver
from zendriver.core.connection import ProtocolException

from dank.config import ConfigError, Settings, load_settings
from dank.scrape.login import (
    LoginRequiredError,
    LoginWindowClosed,
    check_for_disconnect,
    verified_login,
)
from dank.scrape.zendriver import (
    BrowserConfig,
    BrowserProfileBusyError,
    BrowserSession,
)

CHECK_SECONDS = 20
POLL_SECONDS = 0.5
HOME = "https://www.reddit.com/"
LOGIN = HOME + "login/"

# Return only the UI state. A public page can also show a Create link.
SESSION_STATE = r"""(() => {
    if (location.origin !== 'https://www.reddit.com' ||
        document.readyState !== 'complete') return null;
    const visible = el => el.checkVisibility({
        checkOpacity: true, checkVisibilityCSS: true
    }) && el.getClientRects().length > 0;
    const has = query => [...document.querySelectorAll(query)].some(visible);
    if (/^\/(login|register|account\/verify)(\/|$)/.test(location.pathname) ||
        has('input[type=password],input[autocomplete="one-time-code"]') ||
        has('a[href^="/login"],#login-button') ||
        [...document.querySelectorAll('a,button,[role=button]')].some(
            el => visible(el) && /^(log in|login|sign in)$/i.test(
                el.innerText?.trim()))) return false;
    if (has('[aria-modal="true"], dialog[open]')) return null;
    const menu = has('#expand-user-drawer-button,#user-drawer-button,' +
        '[aria-label="Open profile menu"],[aria-label="Open user menu"],' +
        '[aria-label="Open profile dropdown"]');
    const actions = has('a[href^="/notifications"],' +
        'a[href^="/message/inbox"],a[href="/submit/"],' +
        '[aria-label="Open inbox"],[aria-label="Open chat"]');
    return menu && actions ? true : null;
})()"""


async def _wait(
    page: zendriver.Tab, seconds: float, *, checking: bool,
) -> bool:
    try:
        async with asyncio.timeout(seconds):
            while True:
                if page.browser and page.browser.stopped is True:
                    raise LoginWindowClosed("Reddit window closed.")

                try:
                    state = await page.evaluate(SESSION_STATE)
                except ProtocolException as error:
                    # Navigating away from the login form replaces the page.
                    check_for_disconnect(error)
                else:
                    if state is True or (checking and state is False):
                        return state

                await asyncio.sleep(POLL_SECONDS)
    except TimeoutError:
        raise LoginRequiredError(
            "Could not confirm Reddit sign-in in time. Retry reddit-login "
            "and complete any verification in the browser.",
        ) from None


async def sign_in(
    settings: Settings, *, timeout_seconds: float,
    check_only: bool = False, remote_desktop: bool = False,
) -> bool:
    async def open_session(*, verify: bool) -> bool:
        config = BrowserConfig.from_settings(settings, headless=verify)

        async with BrowserSession(config._replace(
            profile_dir=settings.reddit_profile_dir,
        )) as session:
            browser = await session.get_browser()
            page = await browser.get(HOME)
            valid = await _wait(
                page, min(timeout_seconds, CHECK_SECONDS), checking=True,
            )

            if verify or valid:
                return valid

            destination = (
                "http://127.0.0.1:6082/vnc.html?autoconnect=1&resize=scale"
                if remote_desktop else "the opened browser window"
            )
            print(
                f"Sign in to Reddit in {destination}. Complete any "
                "verification and let the window close automatically.",
                flush=True,
            )
            await page.get(LOGIN)

            return await _wait(page, timeout_seconds, checking=False)

    return await verified_login(
        "Reddit", open_session, check_only=check_only,
        timeout_seconds=timeout_seconds,
    )


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", default="config.toml")
    parser.add_argument("--timeout", type=float, default=600)
    parser.add_argument("--check-session", action="store_true")
    parser.add_argument("--remote-desktop", action="store_true",
                        help=argparse.SUPPRESS)
    args = parser.parse_args()

    if not math.isfinite(args.timeout) or args.timeout <= 0:
        parser.error("--timeout must be a positive, finite number")

    try:
        valid = asyncio.run(sign_in(
            load_settings(args.config), timeout_seconds=args.timeout,
            check_only=args.check_session, remote_desktop=args.remote_desktop,
        ))
    except (KeyboardInterrupt, asyncio.CancelledError):
        print("Reddit sign-in cancelled.", file=sys.stderr)
        raise SystemExit(130) from None
    except (LoginRequiredError, BrowserProfileBusyError) as error:
        print(str(error), file=sys.stderr)
        raise SystemExit(1) from None
    except (ConfigError, OSError):
        print("Could not open the configuration or Reddit browser profile.",
              file=sys.stderr)
        raise SystemExit(1) from None

    if not valid:
        print("Reddit sign-in required. Retry reddit-login and let the "
              "window close automatically.", file=sys.stderr)
        raise SystemExit(3)

    print("Reddit session verified. You can now run make scrape.")


if __name__ == "__main__":
    main()
