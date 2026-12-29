# Scrape history and measurements

Each scrape with selected sources creates a run ID and records its outcome in
ClickHouse. History starts with this feature; previous log files are not imported.
The scraper automatically creates missing history tables in the configured
database, including existing Docker volumes. The database user needs permission
to create these tables on first use and add columns when the schema grows.

## What is recorded

| Table | Record |
| --- | --- |
| `scrape_runs` | One run: timing, outcome, totals, runtime resources and limits |
| `scrape_source_runs` | One configured source within a run: timing and counters |

Both tables use versioned replacement rows. Query with `FINAL` to see the latest
state per run/source. A running row is written when a run or source starts;
its final row is written when it finishes. Completed sources are visible while
other sources continue. Each new invocation preserves previous runs.

The separate `scrape_x_login_reminders` log appends one row per successful
[X phone verification reminder](x.md#expired-sessions). Each row contains
`run_id` and `notified_at` in UTC.

Outcomes are `completed`, `partial`, `failed`, `skipped` or `cancelled`.
A partial result has saved records and unsuccessful fetches or downloads.
X login failures also count as fetch failures. A source without discoverable
feeds is skipped unless a fetch/parse failure
was observed. A valid empty feed can complete with zero posts. A hard kill or
database outage can leave a `running` row: this means no final outcome was
recorded, not necessarily that the process is still alive.

Source records snapshot `tags` and the effective `feed_urls` for that run.
Changing configuration does not relabel older runs. Before feed selection,
a running row contains the configured URLs; automatic URLs are recorded in
the final row. Existing history rows have empty arrays for previously
unrecorded values. `scrape_runs.max_entries_per_feed` records the global entry
limit; zero means unlimited, including older runs.
`media_download_types` snapshots the allowed download types; an empty array
means downloads were disabled. Older runs default to all three types, matching
the behaviour before this option existed.

YouTube source rows keep each listing failure in `youtube_listing_failures` as
a (feed name, reason) pair. The terminal warning uses the same reason. Causes
come from a fixed list so cookies, request headers and provider messages stay
out of diagnostics. Older rows have an empty array.

## Timing and counts

- `collection_ms`: source discovery and article collection, before queued
  downloads and writes necessarily finish.
- `elapsed_ms`: elapsed time through that source's completed downloads and
  successful writes. Overall run elapsed time is measured separately.
- `posts_queued` / `posts_saved`: post captures discovered / successfully written,
  excluding ID-only X references; these are not unique new articles.
  `post_references_queued` / `post_references_saved` count those references
  separately. Posts and references are both retained in `raw_posts`, with
  unchanged payloads. `asset_records_saved` also counts successful writes.
  Older run totals remain as recorded; their new reference counters default to
  zero and do not mean those runs contained no references.
- `media_references`: queued references, before the existing URL deduplication.
- `files_downloaded` / `files_cached`: available media files that did not /
  did exist before their download job. `downloaded_file_bytes` is retained
  new-file size, not total network traffic or discarded download bytes.
- `files_failed` and `media_skipped` separate unsuccessful downloads from
  intentionally retained references, disabled media types and ignored assets.
  Intentional skips do not make a run partial or failed.
- `http_requests`, `http_429`, `retries`, `fetch_failures` and
  `parse_failures` explain incomplete results. HTTP counters cover aiohttp
  requests and yt-dlp requests for YouTube channel, News, Hype and playlist
  library listings. Each aiohttp redirect hop counts separately. Reddit also
  records observed browser 429s in `http_429`.
- `request_ms` and `retry_wait_ms` sum individual request/wait durations.
  They can overlap and must not be added to derive elapsed time.

A source can spend time waiting in the current write/download queue. Its
elapsed time includes that delay. Adding source durations does not give the
overall run duration because collection, media and writes can overlap.

## Terminal reporting

Startup shows the run ID, native/container runtime, CPU allowance, detected
memory capacity and effective worker limits. CPU detection includes process
affinity and visible Linux cgroup quotas; memory capacity includes visible
container limits. Memory capacity is not current free memory. Unknown memory
capacity is stored as NULL.

Every five seconds, stdout reports active HTTP requests and media jobs,
waiting retries, queued batches, pending records, saved posts and saved references. Source
summaries appear after their pending records are saved. Warnings/errors still
use stderr; both streams also go to the configured log file.

## Run logs

`make scrape` and `make process` save a separate plain-text log for each run,
while continuing to display progress and errors in the terminal. This works
in Docker and native mode. Files live on the host in the checkout where you
ran Make, so they survive removal of Docker's temporary command containers:

```text
logs/scrape/2026-10-15T14-30-00Z-12345.log
logs/process/2026-10-15T14-40-00Z-12378.log
```

Names contain the UTC start time and a process ID to separate simultaneous
runs. Each file records the command and arguments, mode, working directory,
checkout revision (including whether it has changes), both output streams,
finish time, duration in seconds and exit status. Nonzero command exits still
fail Make. Ctrl+C records exit 130; an uncatchable kill or power loss can
leave a partial log without a final status. Output streams remain separate
in the terminal and are combined in the archive.

Ctrl+C cancels collection and closes owned browsers with bounded cleanup;
native runs do not keep a debugging browser open after cancellation. Saved
posts remain available. Media still buffered when cancelled may need a later
run, and abrupt termination can leave the database's run status unfinished.

These per-run logs are ignored by Git and kept until you delete them. The
recorded checkout revision identifies host source. Docker uses the application
image last built.

Find recent runs and review warnings, errors and outcomes:

```sh
ls -t logs/scrape/*.log
ls -t logs/process/*.log
rg --no-ignore -n 'WARNING|ERROR|Traceback|Exit status:' logs/scrape logs/process
```

For a comparison, ask an agent to inspect these folders and compare matching
commands and source selections, checking errors, counts and elapsed times.
An exit status of zero does not rule out source warnings or partial results.

## Application log

The combined application log rotates on the first write after UTC midnight
in native and Docker runs. Git ignores the dated archives beside the active
file, such as `dank.log.2026-11-20`. DANK keeps up to 14 archives by default.
If runs are infrequent, those archives can span more than two weeks. Set
`backup_count` to a positive whole number under `[logging]` in `config.toml`
to change the limit.

Python's rotating file handler is designed for one writing process per log
file. [Python logging cookbook](https://docs.python.org/3.13/howto/logging-cookbook.html#logging-to-a-single-file-from-multiple-processes)

## Concurrency

These optional settings have the same defaults in native and Docker runs:

```toml
[scrape]
source_concurrency = 4
http_concurrency = 16
http_per_host = 2
media_concurrency = 4
queue_batches = 2
```

Up to four source pipelines collect, download and save independently. Each
post batch is committed before discovery advances, so a later collection
failure or cancellation cannot discard those saved posts.

`queue_batches` bounds the handoff between discovery and the asset consumer.
The consumer dispatches batches into an in-memory media backlog independently
of its fetching worker, so downloading files does not pause discovery or browser
navigation. The worker processes media batches in order, retaining the shared
HTTP and media concurrency limits and avoiding duplicate-file races within a
source. Pending asset references can accumulate in memory when downloading is
slower than discovery; there is no separate batch or byte cap on that backlog.
Post, scroll and entry limits constrain discovery where configured. Cancellation
keeps committed posts but may leave their queued media undownloaded.

Browser sessions stay open until all source discovery and fetching finishes.
X, Reddit and YouTube use separate sessions, preserving their pages and profiles
while other sources run. A source slot is reused after its downloads and writes
finish. Set
`source_concurrency = 1` for sequential sources.

The HTTP limits are shared across aiohttp requests and yt-dlp requests for
YouTube channel, News, Hype and playlist library listings. Each aiohttp
redirect hop uses its destination's limit. Hosts are grouped by hostname,
including across configured sources. Four RSS fetch jobs per source and four
media jobs across the run provide additional bounds. X and Reddit use separate
browsers, profiles and locks, so either can collect while the other waits.
Sources on the same site share a browser and serialize browser discovery.
Both still count toward `source_concurrency`; RSS-only runs do not launch
either browser.
YouTube channel listings use up to three reusable yt-dlp processes per source
by default. Set `listing_workers` under `[youtube]` to tune that pool.

All values must be positive integers. CPU/memory capacity is reported for
tuning; limits do not automatically grow with core count. `scrape_runs` records
the effective source worker count, HTTP/media limits and per-source queue
capacity. Older rows have zero for unrecorded HTTP limits and the previously
unbounded queue. Limits, entry/file-size settings and `code_version` (including
the dependency lock) make comparisons reproducible.

## Account scheduling

Normal scrapes use one account schedule for X timelines and YouTube channel
feeds. New accounts are due immediately. DANK uses saved activity to estimate
how long it takes for one new item to appear. The default interval ranges from
one hour for busy accounts to 24 hours for quiet accounts. A run can check an
account up to a minute early to absorb timer drift. These settings are optional.

```toml
[scrape.account_schedule]
enabled = true
min_interval = "1h"
max_interval = "24h"
lookback = "7d"
```

Set `max_interval` to control how long a quiet account can go between checks.
For example, `max_interval = "12h"` makes an inactive account due 12 hours after
its last successful check. DANK checks it on the next regular scrape.

X counts distinct saved posts by publication time. YouTube estimates activity
from the first appearance of each item after its initial channel listing.
One saved YouTube listing gives too little evidence to defer the next check.
YouTube tracks each configured channel tab separately. A single ClickHouse query
estimates activity for all accounts that need it in a run. It combines the
source-independent raw and processed post history with channel discoveries.
Only accounts between the minimum and maximum check intervals need an estimate.
DANK saves successful check times in `x-account-checks.json` and
`youtube-account-checks.json` under `storage.data_dir`. Failed checks stay due
and normal runs log the number of due and deferred accounts.

Reader refreshes, recommendations, ranked feeds, RSS, and playlist checks keep
their usual collection behavior. Set `enabled = false` in the block above to
check every account each run. Existing `[x.schedule]` fields override the shared
settings for X. See [X timelines](x.md#account-check-schedule) and
[YouTube collection limits](youtube.md#limits-and-downloads).

Use `make scrape ARGS='--account HANDLE'` to check matching enabled X accounts
and YouTube channels immediately. Handles match case-insensitively and accept
an optional `@`. YouTube channel IDs match exactly, and configured channel
URLs match by their handle or ID. Each matching source is collected, including
when a handle is configured on both platforms. Repeat `--account` for several
handles. Account checks run outside the regular schedule.

## Query history

**Native**

```sh
make query MODE=native ARGS='-q "SELECT run_id, started_at, status, elapsed_ms / 1000 AS seconds, posts_saved, post_references_saved, max_entries_per_feed, code_version FROM scrape_runs FINAL ORDER BY started_at DESC LIMIT 10"'
make query MODE=native ARGS='-q "SELECT run_id, domain, status, collection_ms / 1000 AS collection_seconds, elapsed_ms / 1000 AS total_seconds, posts_saved, files_downloaded, files_cached, http_429, retries FROM scrape_source_runs FINAL ORDER BY started_at DESC LIMIT 20"'
```

**Docker**

```sh
make query ARGS='-q "SELECT run_id, started_at, status, elapsed_ms / 1000 AS seconds, posts_saved, post_references_saved, max_entries_per_feed, code_version FROM scrape_runs FINAL ORDER BY started_at DESC LIMIT 10"'
make query ARGS='-q "SELECT run_id, domain, status, collection_ms / 1000 AS collection_seconds, elapsed_ms / 1000 AS total_seconds, posts_saved, files_downloaded, files_cached, http_429, retries FROM scrape_source_runs FINAL ORDER BY started_at DESC LIMIT 20"'
```

Query `tags` and `feed_urls` in `scrape_source_runs` to inspect source labels
and selected feeds. These are source-level snapshots, not article topic labels.

Compare equivalent source selections, outcomes and file reuse before judging
speed. Use `run_id` to join source records to their runtime settings.
