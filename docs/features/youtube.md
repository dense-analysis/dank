# YouTube collections

DANK saves the feeds YouTube presents: videos, Shorts and community posts,
together with their discovery context. Video downloads are off by default.
Public channels, News, Hype and public playlists use yt-dlp without a login
or browser. Signed-in Recommendations uses Chromium to verify the session.

## Configure

The `sources` entries on this page are for
[sources kept in `config.toml`](sources.md#keep-sources-in-configtoml), the
default. With [sources in Postgres](sources.md#keep-sources-in-postgres), add
them in the reader under **Sources**, then **Manage**. The other settings
apply either way.

Add a YouTube entry to the existing `sources` array in your private
`config.toml`:

```toml
sources = [
  { domain = "youtube.com", accounts = ["Channel4News"] },
]

[youtube]
scrape_videos = false
include_shorts = true
include_posts = true
authenticated = false
homepage = false
playlists = true
hype = true
news_tabs = ["top_stories", "business", "world"]
region = "GB"
max_posts = 200
max_scrolls = 20
scroll_pause_seconds = 1.5
stall_scrolls = 3
known_overlap = 5
listing_workers = 3
```

Keep your other source entries. A bare `"youtube.com"` enables the default
Hype and News feeds without choosing any channels. `accounts` accepts channel
handles; `feed_urls` can specify channel video pages or playlists, for example
`https://www.youtube.com/@Channel4News/videos`.

News tabs can include `top_stories`, `sports`, `entertainment`, `business` and
`world`. These are requested feed destinations; availability and headings can
change on YouTube. Set `hype = false` or `news_tabs = []` to omit those feeds.

To collect an additional country's Hype playlist, configure its explicit URL.
The current region still uses the discovered **View all** playlist; an explicit
entry for that same region replaces discovery. `hype = false` disables both.

```toml
[youtube.hype_playlists]
US = "https://www.youtube.com/playlist?list=OLAK5uy_lSbPjCHn-9LSQeRc6T1LWfz-DN8gOqNdw"
```

[YouTube says](https://support.google.com/youtube/answer/15334500?hl=en) Hype
rankings update about every few minutes and are shared within each country.
Its normal interface only exposes the viewer's country. An explicit playlist
lets DANK collect a separately discovered destination; changing `region` alone
is not a verified way to choose another country's Hype. Playlist URL longevity
is unverified. Saved ranks, IDs and capture times support comparison across
runs; see the [freshness verification task](https://linear.app/dense-analysis/issue/DEN-34/verify-regional-hype-playlist-freshness-across-days).

## Collect and read

```sh
make scrape ARGS='--domains "^youtube\.com$"'
```

Add `MODE=native` for native execution. Open
[YouTube in the reader](http://127.0.0.1:8080/?view=youtube).
Feed discoveries are readable immediately; normal processing also prepares
them for the combined collection and semantic search.

Hype follows the **Top 100 → View all** playlist and saves its regional context,
playlist identity and captured rank. News follows the continuations available
in its listing responses. Each appearance retains its feed, tab, shelf heading,
position, region, observation time and original source renderer. The same video can
therefore have several discoveries without becoming several video identities.

Signed-in **Recommendations** uses metadata-only yt-dlp with a 30-second listing
budget. Chromium verifies the saved session and supplies cookies in memory;
recommendation collection does not scroll Chromium or fall back to its feed.
Original yt-dlp response renderers retain shelf context and any Shorts or posts
that it returns. News shelves, Playables, ads, live and upcoming videos are
excluded. Duplicate identities are saved once in yt-dlp order with their source
observations. Timeouts and failures preserve usable partial results. Startup,
media, captions and indexing add time outside the listing budget.

**Recommendations** shows all saved homepage captures, with one card per item,
ordered by when it was most recently recommended. Pagination keeps the original
capture cutoff while you browse, so a new refresh does not replace or duplicate
items on later pages. **Channels** groups this same history by distinct item
count. Hype and News remain scoped to their latest snapshots; channel feeds keep
their incremental history. Opening an item exposes its saved discovery history. In **All**, Videos appear
before Shorts and Posts; each type loads up to 500 items and has its own **Show
more** control. Individual format tabs retain infinite scrolling. **Channels**
groups the selected feed's captured items, showing the most represented channels
first and up to three recent examples per channel. Its **Configured channels
only** filter matches current channel feeds, including resolved handles/IDs,
and also applies to the other tabs. Items without a saved channel identity are
reported separately. These are counts of saved recommendations, not impressions
or a live subscription list.

Channel collection also saves the channel icon and YouTube's displayed video
total. Icons are cached locally when image downloads are enabled. Channel
counts include distinct collected videos and Shorts, excluding community
posts. YouTube may round the available total (for example, `26K videos`); the
reader preserves that display, and an unavailable total remains unknown.

Videos use landscape cards, Shorts have a separate portrait section, and
community posts retain their text and images. Opening an item shows its saved
discovery context. Playback starts only when selected. Feed snapshots are separate from saved transcripts; descriptions and comments
are not collected.

**From your feeds** gathers verified YouTube links from collected posts and
comments. Equivalent watch, short-link, embed and Shorts URLs share one video
identity, with excerpts and links back to the matching source.

After collection, DANK retrieves public YouTube previews for up to 100 linked
videos that need metadata. This saves the real video title, channel and thumbnail
without downloading video, visiting watch pages, following channels, or inventing
feed appearances. Opening a linked video can also collect its preview on demand.
Preview metadata is separate from full details such as descriptions or transcripts.

To backfill saved links without collecting feeds or starting browsers:

```sh
make scrape ARGS='--youtube-metadata'
# Collect just one known video:
make scrape ARGS='--youtube-metadata --youtube-video-id NnV_cWeoo5Q'
```

Add `MODE=native` for native execution. Repeat the backfill for more than 100
pending videos. Successful previews are refreshed after seven days; failed
requests wait one hour, and unavailable previews wait one day. Original provider
responses and previous successful metadata are retained. A failed refresh leaves
the last saved title available. Selected feed snapshots keep their captured titles;
source post headlines are never used as video titles.

## Transcripts

After scraping, DANK checks up to 25 videos or Shorts encountered in that run
for existing captions. Video downloads can stay off. It prefers English captions,
then the original language, using creator captions before automatic captions
within each language. Machine translations and live chat are excluded.

Opening a video's details shows its saved transcript. If none has been checked,
the local DANK server checks that video automatically and saves the result.
Older videos are checked individually when opened; there is no bulk backfill.
Timestamp links open the corresponding moment on YouTube.

Saved transcripts are reused without refreshing. Missing captions are cached for
one day; failed requests for one hour. Reopening after that delay checks again,
or use **Try transcript again**. The reader distinguishes unavailable captions
from failed retrieval. Caption collection is bounded to 40 seconds per video,
and a failed request stops the remaining transcript checks for that scrape.
It does not download audio, generate speech-to-text, or collect comments.
Future [caption search](https://linear.app/dense-analysis/issue/DEN-40/include-saved-youtube-captions-in-semantic-search) and
[video-detail collection](https://linear.app/dense-analysis/issue/DEN-41/scope-youtube-description-and-comment-collection)
are tracked in the backlog.

## Thumbnail and title history

Videos keep the same identity when their title or thumbnail changes. Raw
captures preserve observed titles; discovery details show their first and last
capture dates. A card retains the title from its selected feed snapshot.

Thumbnail details list each title captured with that image, with first/last dates
for the combination. A reused image can therefore have several separately dated
titles. New captures save the title alongside the image observation. Older
matches require an exact thumbnail URL and a unique title in the same completed
scrape before the image was fetched; they are labelled as matched. Ambiguous
matches, unlinked captures and fallback images do not claim a pairing. Dates
reflect observed captures, not continuous use of that title/image combination.

With image downloads enabled, thumbnails are checked again when a video is
encountered. Changed bytes are saved separately, including changes at an unchanged
URL. Identical images reuse storage, and visually similar resolutions or encodings
are grouped for display. Original files and capture provenance remain available.
Hovering or keyboard-focusing a preview crossfades its saved images without
playing video; reduced-motion mode stays still. Details also show the images
for touch and manual inspection.

A 404 thumbnail triggers alternate thumbnail URLs for the same video. Recovery
renditions are not additional discoveries. To retry saved missing thumbnails
without crawling channels again:

```sh
make scrape ARGS='--retry-youtube-thumbnails'
```

Add `--youtube-thumbnail-id VIDEO_ID` for each video to limit repair and adopt
its older cached images into the history. Add `MODE=native` for native execution.
Other HTTP failures and configured media limits remain failures or skips.

History represents what DANK observed, not every version YouTube might serve.
[YouTube supports creator-run title and thumbnail tests](https://support.google.com/youtube/answer/16391400?hl=en),
but a changed capture does not establish its cause. Incremental channel limits
still apply: older videos gain new versions only when encountered again.

## Limits and downloads

The [shared account schedule](history.md#account-scheduling) defers quiet
channel tabs using the first appearance of each saved item in prior scans.
Explicit channel URLs with query parameters keep their regular cadence, as do
recommendations, News, Hype, and playlists.

Channel, News and Hype limits apply per feed. `max_scrolls` limits continuation
requests after the first page, `scroll_pause_seconds` paces HTTP requests, and
`stall_scrolls` limits consecutive pages without new items. A channel's latest
Videos tab also stops at `known_overlap` consecutive saved items. Explicitly
sorted channel listings keep their own order and use the page and item limits.
Channel listings use up to `listing_workers` reusable processes per source.
Set `listing_workers = 1` to check channels sequentially. The workers share
`[scrape].http_per_host` (two requests by default) and `[scrape].http_concurrency`.
They honor a shared cooldown when YouTube replies with HTTP 429. Each listing
uses a fresh yt-dlp instance and has a 90-second deadline. The worker waits for
DANK's decision before fetching another page. DANK saves pages as they arrive
and replaces a worker that times out before it starts its next feed.

Livestreams and scheduled/upcoming broadcasts are excluded. Shorts and
community-post switches apply globally. Individual watch pages and comment
threads are not visited during feed collection.

`scrape_videos = true` enables the existing yt-dlp media downloader for collected
videos, subject to `[media].download_types` and the asset size limit. Thumbnail
downloads follow the image setting independently. See [media controls](media.md).

Collection is bounded, not a promise that every item on an infinite feed was
captured. A changed layout, consent page or unavailable feed is reported in
scrape logs/history. See [known issues](../known-issues.md).

## Compare collection methods

After saving the YouTube session, run:

```sh
make youtube-compare
# Optional shorter comparison:
make youtube-compare ARGS='--timeout 30'
```

Add `MODE=native` for native execution. This diagnostic compares the browser
and flat yt-dlp baseline; normal Recommendations uses only yt-dlp, retaining
its raw renderers for filtering and provenance.
The browser and metadata-only yt-dlp `:ytrec` collector start together with the same authenticated cookie snapshot
and region. Each has a four-minute ceiling by default. The report separates
browser warmup from collection time and records start skew, stop reasons,
unique Videos/Shorts/Posts counts, overlap, and IDs found by only one method.
Raw listing data is saved under `<storage.data_dir>/comparisons/`; credentials
and cookies are excluded. Comparison does not write to the reader library or
download media, captions or individual video details.

The browser applies the Recommendations exclusions. yt-dlp's flat output loses
shelf headings such as **Top News**, omits text-only community posts, and may
omit Shorts shelves. Its totals remain raw for an honest comparison; a larger
video count does not establish more relevant or complete capture. YouTube may
vary results between requests even with matching cookies and close start times.

## Google account and 1Password

Personal recommendations need a saved Google session. DANK keeps YouTube's
profile separate from X and Reddit. Chromium browser-account sign-in is disabled
for that profile so it does not reconcile away the saved Google website session.
Configure references to your Google login
in private `config.toml`; passwords and authenticator secrets stay in 1Password:

```toml
[youtube]
authenticated = true
homepage = true

[youtube.onepassword]
account = "YOUR_1PASSWORD_ACCOUNT_ID"
username = "op://VAULT_ID/GOOGLE_ITEM_ID/username"
password = "op://VAULT_ID/GOOGLE_ITEM_ID/password"
otp = "op://VAULT_ID/GOOGLE_ITEM_ID/one-time password?attribute=otp"
```

Use your actual field references. The `otp` field is optional; it generates a
fresh authenticator code when Google requests one. Use item IDs when several
logins share the name Google. `op account list` identifies the account to use.
The host needs [1Password CLI with desktop integration](https://developer.1password.com/docs/cli/app-integration/).
Docker's launcher also needs Python 3 on the host.

```sh
make youtube-login
# Native collection:
make youtube-login MODE=native
```

A valid saved session is reused without requesting vault access. Otherwise,
authorize 1Password once when prompted. DANK reads the configured Google item
once per login attempt and keeps its needed fields only in memory. It submits
the Google username, password
and, when offered, authenticator code automatically. It only fills the Google
sign-in origin, then closes and reopens the saved profile to verify that
YouTube remains signed in. Docker resolves credentials on the host and passes
them privately to the login process; values are not stored in configuration,
arguments, environment variables or logs.

Google may require a CAPTCHA, device approval, passkey or other challenge that
an authenticator code cannot answer. DANK reports that requirement instead of
retrying passwords. Manual browser sign-in remains an explicit option:

```sh
make youtube-login ARGS='--manual'
make youtube-login MODE=native ARGS='--manual'
```

Complete verification in the page and wait for **YouTube session verified**.
The window closes automatically. If you close it first, DANK can check the
saved session once without repeating the sign-in. To check it separately,
use `ARGS='--check-session'` in the same mode as collection.

Docker manual mode prints a local browser link on port 6081; native manual
mode opens a local browser. Native and Docker profiles are separate, so use
the mode that collects your feeds. The saved profile normally lives at
`<storage.data_dir>/youtube-browser-profile`; `profile_dir` can override it.
DANK also keeps an owner-only (0600) youtube-session.json beside that
profile. Native profile authentication takes precedence. Only a completed,
signed-out homepage permits one cache restore per browser session, followed
by verification in a fresh document. Loading or uncertain pages trigger neither
restoration nor vault access. DANK refreshes the cache after verified collection,
with page scripts stopped. Keep the profile and cookie cache private; Google
passwords and authenticator seeds remain in 1Password.

Authenticated collection requires a valid saved session. Recommendations opens
Chromium and refreshes the session snapshot. Channel tabs and playlists use
that private snapshot directly. Run `make youtube-login` when it expires.

## Playlists

The **Playlists** sidebar entry shows saved playlist cards and opens each
playlist in YouTube's captured order, including repeated videos and visible
private/deleted placeholders. With `authenticated = true`, `playlists = true`
(the default) discovers your saved `/feed/playlists` library using the separate
YouTube session. Public playlist URLs in a source's `feed_urls` work without
sign-in. Turning `playlists` off disables library discovery and revisits; explicit
playlist URLs still collect.

The library defaults to **Recently added**, using the order from YouTube's
saved library, with an **A–Z** alternative. A complete library refresh updates
that ranking independently of individual playlist checks. Pagination keeps
the captured ranking stable while browsing. Playlists absent from that library
follow it alphabetically. Cards and playlist videos load more as you scroll.
Inside a playlist, search matches saved video titles and channel names across
the full saved snapshot, preserving playlist order and original positions.
Cards also show the listing's saved views and publication-age labels when
available. These can be read from existing snapshots without visiting video
pages; the labels describe the capture, not live counts or exact timestamps.

The library catalog and playlist contents use yt-dlp HTTP requests and
pagination. Private lists use the saved session snapshot. Contents collection
reads listing metadata and every available continuation. The
snapshot hash includes playlist metadata, the selected sort label and ordered
video occurrences, so reorderings and same-count replacements are detected.
An unchanged hash updates the check time without saving more video discoveries
or fetching video details, captions or media. DANK reads the saved sort setting;
it never changes that setting on YouTube. A full manifest check is still needed
because YouTube does not provide a verified cheap change token for these pages.

For public playlists with video lockup cards, DANK checks that the selected
section and each card identify the requested playlist. Repeated videos keep
their separate positions. Only the playlist's continuation can extend the
saved order. An unfamiliar response preserves the previous snapshot.

A **Mix** opens a changing watch queue. DANK recognizes a Mix from the
library card's playlist identity, matching playback action and seed video,
plus a Mix icon or matching queue playback metadata. A title or ID prefix
alone is insufficient. Its card stays in library order with the **Dynamic
queue** label. Open it on YouTube for the current queue. Any earlier saved
entries stay readable. A Mix has its own `dynamic_mix` status and uses none
of the eight fixed playlist checks. Explicit playlist URLs still use the
normal collector.

Library discovery saves all observed cards first. Each library refresh checks
up to eight never-checked or oldest checked playlists within three minutes;
an individual playlist refresh checks that playlist directly. Each listing has
a two-minute, 10,000-entry safety limit. Older saved snapshots remain readable
when a check fails or stops early. A new playlist can expose its first partial
snapshot, clearly marked incomplete. If every continuation finishes but the
header reports more entries than YouTube shows, the visible snapshot still
updates its membership and order; the count gap remains explicit. Interrupted
checks retain the prior snapshot. Removed videos disappear only after every
visible continuation has finished.
