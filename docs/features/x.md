# X collection

DANK collects posts from configured X accounts using a Chromium-based browser
controlled by zendriver. It reads timeline data from the browser's network
responses while visiting and scrolling account pages and the For You homepage.

## Configure

The `sources` entries on this page are for
[sources kept in `config.toml`](sources.md#keep-sources-in-configtoml), the
default. With [sources in Postgres](sources.md#keep-sources-in-postgres), add
them in the reader under **Sources**, then **Manage**. The other settings
apply either way.

Add account handles to `config.toml` in the checkout root.
Create it using the [native or Docker setup](../setup.md); these source
settings apply to both modes:

```toml
sources = [{ domain = "x.com", accounts = ["example", "another_account"] }]

[x]
homepage = true
max_posts = 200
max_scrolls = 20
scroll_pause_seconds = 1.5
known_overlap = 5

[x.conversation]
enabled = true
max_posts_per_account = 5
max_replies = 50
max_scrolls = 3
timeout_seconds = 30
```

Sign in once using the command below. DANK reuses the saved browser session;
X passwords and email credentials are not required in configuration.

## For You recommendations

Open **X → For You** in the [reader](http://127.0.0.1:8080/?view=x&x_feed=for_you)
and choose **Refresh** to save the signed-in homepage without visiting account
timelines. Normal X scrapes include it by default; set `[x].homepage = false`
to omit it from those runs. A source with `domain = "x.com"` and no accounts
collects only For You. Refreshing an individual account skips the homepage.

Each appearance saves its capture time, position and original timeline item.
The reader keeps one card per recommended post across all captures, ordered by
its most recent recommendation. Pagination retains its initial capture cutoff;
new refreshes do not move items between pages. Search and publication-date
filters apply to this saved history. Replies served in For You are included.
Quotes remain embedded context unless independently recommended. Promoted posts,
Following responses and unrelated suggestions are excluded.

Choose **Authors** to group this history by account handle, with distinct
recommendation counts and up to three recent saved examples. Authors with the
most matching posts appear first. Search and publication-date filters apply
before grouping and pagination; missing author identities are counted separately.
Counts describe saved recommended posts, not impressions or account-wide totals.

Select an author to browse only their For You posts. The author chip clears that
filter, and **Authors** returns to the groups while keeping search and dates.
Opening an example and going Back preserves the Authors view. Refresh still
collects the homepage; filtering does not add accounts to the collection settings.

Homepage collection uses the configured post/scroll limits, stops after four
idle bottom scrolls, and has a 90-second collection budget with 30-second browser
steps. This is a bounded sample, not the entire infinite feed. Media and processing
can add time. Errors retain already saved posts and report a failed or partial
run; zero usable recommendations never count as a successful empty capture.

## Account timelines

The scraper visits accounts in order, typing each full `@handle` into the X
search bar using `/`. It clears existing text and verifies the input is empty
before typing. With the search input focused, it presses Down until
the exact account is highlighted, confirms its handle in the popup, and presses
Enter. The tab is activated before the shortcut and sends native Down and Enter
key events. Each Down waits for the selected option to change. Enter waits for
the exact selection to remain stable across two animation frames. If the
requested account is already selected, it presses Enter immediately after that
check. A 250 ms pause before each Down or Enter gives X time to update its
selection. A timed-out search retries once through the same search box. Both
attempts use the existing tab and report the stage that timed out. Connection
and protocol failures retain bounded browser recovery.

The homepage and account pass share one tab. After the route changes, DANK
waits up to 30 seconds for a timeline response belonging to the requested
account. It begins collecting as soon as that response contains usable posts
or confirms the end of the listing. It identifies the account from the
browser's profile and timeline responses. If the browser sends no timeline
request within two seconds, DANK can use one bottom scroll to request a page
from an already rendered timeline. DANK keeps the account due when it receives
only pagination responses and misses the top of the timeline.

Timeline scrolling jumps to the bottom of the loaded posts to request the next
page. Captured responses are processed immediately. An in-flight timeline
request has up to 30 seconds to finish, including when it is the last allowed
scroll or the scan reaches an overlap checkpoint. When there is no request
in flight, the response queue waits up to 0.1 seconds while the scan is making
progress and uses `scroll_pause_seconds` after two idle scrolls. The homepage
uses its own limits and allows up to 1.5 seconds for its first response.

Account timelines can stop at `known_overlap` consecutive distinct posts already
observed in a completed account scan, defaulting to five. Only top-level posts
authored by the account count toward overlap. Pinned posts, promoted posts,
embedded quotes and ID-only references are excluded. Saved posts from
`raw_posts` and `posts` still support deduplication and media retries. Set
`known_overlap = 0` for a bounded recapture of all configured X accounts.

X uses the same discovery and asset-fetching pipeline as other sources. Each
post batch is saved before discovery advances, while a separate media worker
fetches queued assets. Asset downloads cannot hold up scrolling or account
switches. The browser session stays open while fetching finishes, and the source
worker waits for its downloads before moving on to another source. Other source
workers can continue in their own browser sessions. Queued asset references stay
in memory when downloading falls behind; there is no separate byte cap on that
media backlog. Cancelling a run preserves saved posts but can leave their media
undownloaded. See [concurrency](history.md#concurrency).

`max_posts` is a per-account stopping threshold, so the final batch can exceed
it. `max_scrolls` bounds scrolling; collection can also stop after repeated idle
scrolls. These settings control the collection attempt, not a guarantee of
complete account history.

Normal scrapes collect timelines only. Refresh discussions separately with
`--x-details`; timeline-only captures retain earlier conversation archives in the
reader instead of replacing them with empty discussions.

Browser startup, navigation, response drains and scrolling have bounded waits.
Search timeouts preserve the current tab and advance to the next account after
the search retry. A connection or protocol failure can restart the owned
browser once with the same saved profile. Saved posts and asset references
are deduplicated across a retry. Account logs distinguish confirmed coverage,
limits, stalled responses, unavailable timelines, and failed navigation.

Collection can recover from a sign-in prompt with configured credentials.
Unresolved verification and a busy profile stop X.
Browser cleanup has a 20-second budget; if it cannot close safely, X stops
rather than opening another browser on the same profile. Saved posts remain
available in every case; other sources can continue.

### Account check schedule

Normal scrapes check new accounts immediately. Once an account has been checked
successfully, DANK estimates how long it takes to publish one post. It counts
distinct saved posts by publication time over the configured `lookback`, or the
shorter history available for a recently added account. A fresh post near the
last check or insufficient dated history keeps the account on the minimum
interval. An account whose saved posts all predate the lookback uses the maximum
interval. With the default hourly timer, active accounts can be checked each
hour and quiet accounts come due within 24 hours of their last successful check.
Checks run on the first scrape that reaches their due time, with up to a minute
of tolerance for timer drift near the boundary.

The check time and post checkpoint advance after a scan reaches the previous
checkpoint or an explicit timeline end. A scan without a checkpoint can
establish one by covering the configured maximum check interval or reaching the
previous check time if that was earlier. A scroll or post limit, unanswered
request, or failed check preserves the previous checkpoint and keeps the
account due. DANK uses the scrape start time for successful checks and stores
the time and checkpoint in `x-account-checks.json` under `storage.data_dir`.
Older check files establish a checkpoint on the next scan that verifies
coverage.

Reader refreshes, `known_overlap = 0` backfills, and For You bypass the schedule.

Tune the [shared account schedule](history.md#account-scheduling) under
`[scrape.account_schedule]`. Fields in `[x.schedule]` still override the shared
settings for X. Each normal run logs the number of due and deferred accounts.

### Backfill selected accounts

```sh
make scrape MODE=native ARGS='--account WatcherGuru'
```

Repeat `--account` to include multiple handles. DANK matches enabled profiles
in your [configured sources](history.md#account-scheduling). For X, this
bypasses the schedule, known-overlap cutoff, and For You feed. The configured
`max_posts` and `max_scrolls` still bound each timeline.

## Sign in

**Docker**

```sh
make x-login
```

The command first checks the saved X session. If it is still valid, it reports
"Already signed in to X" and finishes without opening the sign-in view or
requesting 1Password access.

When sign-in is required, follow the printed link to
[the sign-in browser](http://127.0.0.1:6080/vnc.html?autoconnect=1&resize=scale).
Complete sign-in and any verification there. The command confirms
"X sign-in complete. Session saved" and closes the temporary browser. Docker needs no browser or Python installation on the host.
The viewer can keep running while you sign in.
Use the clipboard panel in the sign-in view to paste into the remote browser.

**Native**

```sh
make x-login MODE=native
```

Complete sign-in and any verification in the Chromium window. For manual
entry without credential autofill, add `ARGS='--manual'`. Leave the window
open. DANK recognises the signed-in navigation, closes Chromium and reopens
the same profile headlessly to confirm the session was saved. Wait for the
success message. If the window closes early, DANK checks the saved session
once without entering credentials again. You can also check it directly with
`make x-login MODE=native ARGS='--check-session'`.

Sign-in waits up to ten minutes. Use `ARGS='--timeout 1200'` for more time,
or Ctrl+C to cancel. Native users can also run `uv run x-login --config PATH`.
No database connection or configured source is needed to sign in. The window
fits the available display. DANK keeps Chromium's normal site isolation and
WebRTC behavior, and uses the browser's own user agent and language.

The profile lives under `<storage.data_dir>/browser-profile`. Docker sign-in
and scraping use the same `dank_data` volume, so the session survives container
removal and restarts. Use the same Compose project and configuration for both.
Native and Docker profiles are separate: sign in in the mode you will scrape.
Only one X sign-in or scrape may use that profile at a time. Reddit uses a
separate browser and profile, so it can collect while X is waiting.

Keep the profile private: it contains session credentials. The Docker sign-in
view is available only on localhost and only while the command is running.
Do not expose port 6080 to a network. An existing valid session is confirmed
and reused automatically.

Manual sign-in skips optional credential autofill for that login command.
Collection's existing sign-in recovery settings are independent.

## Run

**Native**

```sh
uv run scrape --headless --domains '^x\.com$'
uv run process --age 24h
```

**Docker**

```sh
docker compose run --rm dank scrape --headless --domains '^x\.com$'
docker compose run --rm dank process --age 24h
```

Both examples use `--headless`. Native runs can omit it for a visible browser;
install a Chromium-based browser and use its host path if setting
`browser.executable_path`. Docker includes Chromium and its own launcher.
`browser.connection_timeout` and `browser.connection_max_tries` can help with
slow browser startup.

## Optional 1Password sign-in

If you have [1Password CLI](https://developer.1password.com/docs/cli/), enable
its [desktop app integration](https://developer.1password.com/docs/cli/app-integration/)
and copy the secret references for your X login into configuration:

```toml
[x.onepassword]
username = "op://Personal/X/username"
password = "op://Personal/X/password"
```

Use your actual vault, item and field references. DANK requests 1Password only
when X asks for sign-in. In `make x-login`, DANK fills each visible, empty field
once when credentials are configured. Submit the forms and complete any
verification in the browser. Use `ARGS='--manual'` to skip autofill.

Docker's `make x-login` and `make scrape` use `op` on the host and send values
through a private standard-input pipe to the one-off container. Native mode
runs `op` directly. Resolved values from 1Password stay out of config,
command-line arguments and logs.

Without references, an available `op`, and vault access, use `make x-login` to
sign in manually. Authorize 1Password access if its desktop app prompts you.

## Temporary login limits

If X reports that it has temporarily limited login, DANK stops sign-in and
closes the browser. Wait for X's restriction to clear before trying again.

Docker still needs Chromium's `--no-sandbox` launcher under the supplied
container permissions. Native Chrome uses its normal sandbox. The dedicated
profile and its existing cookie storage are preserved across upgrades.

## Expired sessions

Collection checks the saved sign-in before visiting accounts. When X asks for
sign-in, `uv run scrape` and `make scrape` use the configured credentials in
either browser mode. Set `username` and `password` under `[x]` in the private
`config.toml`, or configure `[x.onepassword]`. The direct pair takes precedence.
If X asks you to confirm the account email address, DANK uses `x.email` or an
email address used as the login username.

For codes X emails during sign-in, set `host`, `username`, `password` and an
optional `port` in `[email]`. The default port is 993. DANK checks the inbox
over TLS in read-only mode for a code sent since the current attempt. Collection
resumes in the same browser once X confirms sign-in.

If X shows “Performing security verification” or directs you to its app, DANK
stops X collection and logs the reason. Open the X app on your phone, log in
again and complete verification. DANK can retry on the next scrape. For
browser verification, use `make x-login` or `make x-login MODE=native`.

With `[email]` configured, that phone prompt also triggers an unread reminder
in the same inbox. DANK uses IMAP `APPEND` directly on `INBOX`, which requires
write access. No SMTP settings are needed. Ordinary sign-in prompts, emailed
codes and timeouts do not trigger reminders.

After each successful delivery, DANK appends the run ID and the database's
UTC timestamp to `scrape_x_login_reminders` in ClickHouse. Scrapes using that
database skip further reminders for 24 hours. If IMAP rejects the message,
DANK logs a warning and can retry on the next phone prompt.

## Collected data

Raw posts retain their X post ID, URL, timestamps, request URL and extracted
Tweet JSON. ID-only objects containing only `__typename: Tweet` and `rest_id`
are preserved as raw references and counted separately in logs and run history.
They do not consume the post limit or suppress a later full capture of the same
ID. `raw_posts.is_reference` is a computed flag that also classifies older rows
without rewriting their payloads. Processing and discussion refreshes select
content snapshots before choosing the latest capture, so a newer reference
cannot hide an earlier full post. Other sparse posts keep their existing handling.

DANK also discovers media and links from the captured payloads.
[Media downloads](media.md) save supported files locally; external links are
recorded as references.

[Processing](processing.md) produces post text, author, timestamps and
embeddings for the [reader](search.md). Check `dank.log`, or your configured
log file, for account progress and login failures.

## Reading saved posts

X cards and opened posts show the account identity and one post body. Processing
prefers full long-form text, preserves paragraphs and expands captured links.
Photos, playable video/GIF files and external link cards use saved metadata;
available local files are preferred, with captured X media URLs as a fallback.
Remote media may expire or become unavailable. A link card remains a usable
external link when its image cannot load; previews never embed third-party pages.

Quoted posts appear as embedded cards with their own author, text and media in
feeds and conversations. Timeline collection already saves nested quoted posts
and discovers their assets. The reader prefers the quote embedded in the parent
capture, falling back to a separately saved post for ID-only references. It opens
saved quotes in DANK and otherwise links to X. Missing quotes show an explicit
placeholder. Cards embed one level; opening the quoted post reveals its own quote.
Existing captures gain these cards without reprocessing or another scrape.

Reply, repost, like and view counts describe the same saved capture as the
post body. Missing counts remain unknown, not zero.

## Conversation snapshots

Discussion refreshes are a separate, explicit pass:

```sh
make scrape ARGS='--x-details'
make process ARGS='--domains "^x\.com$" --age 24h'
```

Add `MODE=native` for native execution. `--x-details` selects configured X
accounts, uses saved captures from the last 24 hours, and refreshes up to
`max_posts_per_account` newest pending owned posts per account. Latest snapshots
already marked captured or partial are left alone; use `--x-post` below to
explicitly revisit one. No account timelines are visited during this pass.
`--x-details` cannot be combined with other detail/retry modes.

The collector captures replies and parent context from X's detail responses.
The reader shows saved context before the selected post and replies below it.
Conversation posts retain their identity, text, links and media references;
reply media uses remote URLs rather than starting extra downloads. A discussion
timeout saves its failure/partial snapshot and continues to the next post in
the same browser. A sign-in requirement stops further refreshes if recovery
fails. Earlier archives remain available after failed attempts and normal
timeline scrapes.

Each conversation has a `timeout_seconds` budget and at most `max_scrolls`
scrolls. `max_replies` bounds the total archived replies **and parent context**.
The accepted ranges are 1–100 posts per account, 1–200 related posts,
0–20 scrolls and 1–120 seconds. `enabled = false` stops new conversation
capture without deleting existing snapshots.

The reader distinguishes a captured snapshot, a partial snapshot, a failed
attempt and replies not yet collected. Partial means X still supplied a
pagination cursor or unexpanded branch, a limit or timeout was reached, parent
context was missing, or reported replies exceeded the replies saved. Reported
counts and capture times describe that snapshot, not the current conversation.
A missing or mismatched detail response is a failure, never an empty thread.
Newer failed attempts retain the earlier saved conversation in the reader.

DANK uses the existing signed-in browser and read-only navigation; it does not
post, like, follow, or expand hidden branches. X's relevance ordering, restricted
or deleted posts and unexpanded branches can leave gaps. Open the original
conversation on X for current or missing replies.

To revisit a particular **already saved** post without crawling account feeds:

```sh
uv run scrape --headless --x-post https://x.com/example/status/123456789
uv run process --domains '^x\.com$' --age 1h
```

Repeat `--x-post URL` for several saved posts. X and Twitter status URLs are
accepted; `--domains` and `--retry-failed-pages` cannot be combined with it.
Docker users can pass the same options to `docker compose run --rm dank scrape`
and `docker compose run --rm dank process`. No new source or login is needed
when the saved X session remains valid.

## Reader relationships

The X reader defaults to **Posts**; **Posts & replies** includes saved replies
in the same chronological order. Reply IDs from the displayed capture connect
saved parents and children without another scrape. Only known replies are
excluded from Posts. The reader links up to 200 related saved posts and 20
ancestor levels, with explicit missing-context or limit notices. Saved links
supplement discussion archives without claiming a new or complete capture.

Deferred ideas are tracked in Linear: [reply previews](https://linear.app/dense-analysis/issue/DEN-38/explore-configurable-x-reply-previews)
and [Threads](https://linear.app/dense-analysis/issue/DEN-39/explore-a-bundled-x-threads-view). Current display choices do not change
the coverage of saved replies or discussion archives.

## Rebuild saved posts

Previously saved X posts can be rebuilt without collecting them again:

```sh
uv run process --domains '^x\.com$' --age all --reprocess
```

For Docker, use `docker compose run --rm dank process` with the same options.
Reprocessing rebuilds text and embeddings from saved captures; it does not
fetch missing media, replies or newer content. Unknown source dates retain the
capture date so replaying a post does not move it to the top of the timeline.

See the [README](../../README.md) for shared configuration.
