# DANK reader

DANK's reader: compact stories, focused articles, combined search, source
filters and reading preferences. DANK serves it at `/`; old `/reader/` links
redirect there.
Track outstanding work and future ideas in the [DANK project in Linear](https://linear.app/dense-analysis/project/dank-de00db7ebbb2).

## Develop

Use Node 22.12+ and npm. From this directory:

```sh
npm ci
npm run dev
```

Run DANK from the checkout root in another terminal:

```sh
uv run web --no-reload --port 8091
```

Open [localhost:5174](http://127.0.0.1:5174/).
The development server proxies the reader API and downloaded media to DANK on
port 8091. Configure DANK normally before starting it; see the main setup guide.

For a single native server, run `npm run build`, then start DANK. The same web
process serves the reader at `/`. Docker builds and includes the reader
automatically; open `/` on the normal DANK server. Built bundles live under
`/bundle/`, because `/assets/` holds downloaded media.

## Install on a phone

Open `/` using a trusted HTTPS address reachable from your phone. In
Android Chrome, choose **Menu → Install and create shortcut → Install**.
DANK then opens from its icon in a standalone window, without browser controls.
Plain HTTP on a LAN IP does not enable this installation; the phone must trust
the HTTPS certificate. A reader installed while it lived at `/reader/` keeps
that old scope, so remove it and install it again from `/`.

The installed reader needs the DANK server to stay running and reachable. On a
local network, keep the host awake and the phone on that network. Reopen or
refresh DANK after deploying updates. Offline reading is not included.

## API types

The reader's API types come from the server. `make openapi`, from the checkout
root, writes the FastAPI schema to `openapi.json` and generates
`src/lib/api.gen.ts` from it with
[openapi-typescript](https://openapi-ts.dev/). Commit both after changing a route
or a response model. `src/lib/types.ts` and the feature modules give the
generated shapes the reader's names; don't write server shapes by hand.

Requests go through `apiGet`, `apiPost` and `apiPut` in `src/lib/api.ts`, typed by
the schema's paths. Failures arrive as `ReaderRequestError`, carrying the error
envelope's `code` and `fields`, so a form can show `fieldMessage("body.domain")`
beside its input. The server validates every answer against the schema, so the
reader doesn't check response shapes again; guards in `src/lib/validation.ts`
are for saved browser state, URL filters and proxy error pages. If rendering still
meets data it can't use, such as in a page left open across a deploy,
`ReaderErrorBoundary` offers a reload rather than a blank page.

Two checks keep the files current: a Python test fails while `openapi.json`
differs from the app, and `npm run check` fails while `api.gen.ts` differs from
`openapi.json`. The generator lives in `tools/openapi-types` with its own
TypeScript 5, because TypeScript 7 drops the compiler API it uses; npm installs
it from its lockfile before each run.

`src/lib/api.fixture.ts` builds complete API objects for tests, so a fixture
states only the fields it is about.

## Checks

```sh
npm run check       # formatting, lint, current API types, unit tests, strict types, production build
npm run test:e2e    # browser acceptance with isolated fixture data
```

Browser tests use Google Chrome. Install Chrome or adjust the Playwright
browser channel. No live collection is needed for the fixture tests.

## Behaviour

**Refresh** collects new content for the current view: All, a platform, selected
sources or source tags, a Reddit community, X account, YouTube channel/feed, or
an opened post. Search terms, dates, author, flair and reading filters only affect
the display. The button’s tooltip identifies its collection scope. Linked YouTube
videos are refreshed through their original sources.

A compact notice below the header counts running and waiting collections separately
while you keep reading. Expand it for details; it stays clear of the page content. It survives navigation and reconnects after a page reload.
**Show updates** on a completed result opens that refreshed source, community,
channel or post with its newly saved content. Success notices expire after one hour or
when you open or dismiss them. They report reader requests independently of
scheduled collection. Partial, failed and interrupted notices remain available
for review. Collection leaves the content on screen in place.

Presentation should be consistent across sources even when collection methods
such as RSS, APIs and browser scraping differ. Equivalent content uses shared
preview rules, while source identity and unavailable content remain explicit.
Link-only Reddit posts, empty RSS aggregator entries and link-only X previews
can reuse an already saved publisher excerpt. Exact URLs and observed redirects
establish the match. A post's own text and captured X descriptions take priority;
ambiguous links, quotes and unavailable publisher content keep their existing
presentation. This does not fetch articles or change where Reddit cards open.

- Saved post categories appear on feed cards and article pages. Select one category
  below the platform selector, combined with source,
  search and date filters. Choosing another category replaces the selection.
  Repeated `category` URL parameters still match any listed category.
  **All categories** clears the selection. Category state
  stays in the URL, including through article navigation and reload. Choices come
  from the category definitions in `config.toml`, including categories with no
  assigned posts. Existing post labels remain visible if a definition is removed. Posts without assignments remain visible when no category is selected.
- Source tags select publishers, not article topics. Choices within a source or
  tag group are OR; groups, author, dates and search combine with AND.
- Search combines word matches with related ideas. Relevance puts stories
  containing every search term first, then related results from DANK's embedding
  model. Source, tag, author and date filters apply to both.
- Search previews show matching passages and highlight the search terms.
- Date bounds include the entire selected UTC calendar day. Newest and oldest
  orders paginate; relevance shows up to 30 best matches and labels the cap.
- Scrolling near the bottom loads more stories automatically. If loading fails,
  existing stories stay visible and the next page can be retried.
- Author names apply an exact name filter while preserving the current view's
  search and filters. Author and date chips can be removed individually; date
  shortcuts select today or the past 7 / 30 UTC calendar days, including today.
- Read markers, article positions and reading preferences stay in this browser.
  Search and filter state lives in the URL.
- Articles have a dedicated reading page with a shareable URL. Back to stories
  and browser Back restore filters, loaded pages, keyboard focus and scroll
  position; browser Forward returns to the article.
- Stories without collected article content have a “Not collected” badge and
  a separate notice linking to the original. Opening them does not mark them read.
- Stories with available text but a failed article-page fetch have an
  “Incomplete scrape” badge and notice: text, formatting or media may be missing.
  The badge clears after a successful page retry is processed.
- Feed cards open their primary article or post from the surrounding space as
  well as their title. Cmd-click (Ctrl-click on Windows/Linux) and middle-click
  open background tabs, keeping the feed and its filters in place. Clickable
  areas keep the hand cursor; text selection and nested controls stay independent.
  This applies in All, Blogs, X, Reddit, Hacker News and YouTube.
  Source names filter to that source;
  unlinked article images open at full size in a new tab.
- Transparent article images offer a **Light background** toggle on hover or
  keyboard focus, always visible on touch screens. Toggle it again to restore
  the reader background. Images whose pixels cannot be inspected are left alone.
- **Automatically improve image backgrounds** is off by default in Settings.
  Enable it to give sparse transparent figures a light background when contrast
  clearly improves. Mixed or uncertain images keep their original background;
  the per-image toggle overrides the automatic choice while the article is open.
- **Media previews** in Settings independently fit image and video frames to
  their aspect ratios on Reddit and X. Both are on by default; turn either off
  for wider frames. The full media remains visible, and choices stay in this browser.
- **Raw media links** in Settings independently controls duplicate image/gallery
  URLs and video URLs on Reddit and X, including YouTube video previews in X posts.
  Both hiding options are on by default. Turn either off to show those links
  alongside previews; the choices stay in this browser.
- Social images and videos fit within 480px or 60% of the viewport height,
  whichever is smaller, with the full attachment visible.
- Footers share sizing and spacing across All and source feeds. Wide columns
  keep metrics or article details on the left and read/source icons on the right.
  At 760px or narrower, metrics spread from the content’s
  left edge with larger labels and icons; the read marker and source link stay
  compact at the right. This also applies beside the sidebar and in split windows.
- Posts and articles show minutes or hours ago for today, then the local date
  and time from yesterday onward. Hover a timestamp for its exact time.
  YouTube's dedicated view keeps the relative publication labels from YouTube;
  the mixed All feed uses the shared post date style.
- Source actions include **Copy source link**, which copies the adjacent original
  URL for sharing and briefly confirms success. This also works on feed cards,
  videos, comments and connection evidence without opening the item.
- Reopening an article resumes where you left off.
- Code blocks use their declared language for syntax highlighting, with copy
  controls and horizontal scrolling. Unsupported or unlabelled code stays plain.
- Tables retain merged cells, captions and row/column groups, with horizontal
  scrolling when they are wider than the reading column.
- Settings offer DM Sans, Newsreader and Georgia, plus article text size
  and a live preview. Preferences save in this browser and also apply to the
  article toolbar. The interface uses a charcoal dark theme with mint accents.

## Collections

On wide screens, the reader fits more cards across each row as you resize the
window. Feeds run left to right, then top to bottom. Hacker News keeps each
day on a new row. YouTube videos, Shorts, community posts and playlists each
use their own card sizes. Opened articles and video details stay centered
at a limited width.

**All** combines followed blogs, discovered articles, X posts, Reddit discussions,
Hacker News and YouTube. Sticky quick filters select any combination of **X**,
**Reddit**, **YouTube** and **Blogs** (including Hacker News); **All sources** clears that
selection. Selected platforms match any of them and combine with the existing
search, source, author and date filters. Selections stay in the URL through
opening an item and returning to the feed. Videos and Shorts show their saved
thumbnail, channel and duration, play on demand, and open YouTube discovery details.
When a Hacker News story links to a collected article, All shows the original
source once. **Links** on feed cards lists collected posts referencing
that item. Open any article or post and choose **Connections → Graph** to explore
saved incoming and outgoing links, or **List** to read the matching excerpts.
Post links and comment mentions remain distinct. Select a node to inspect its
evidence, open the exact highlighted link or comment in DANK, or explore a
connected post's graph. Known videos open their YouTube details; uncollected
destinations have an external link. **Back to connections** restores the graph,
filter and viewport within the tab; copied links retain a return destination.
Counts cover saved evidence, with explicit limits for large neighborhoods.
Historical links retain their capture dates and show an archived excerpt if
the matching passage is absent from the current post. These are observed links,
not inferred topic or semantic relationships.

Collected linked articles show their publication date when available
and explicitly label missing dates. Hacker News keeps its own daily listing and discussions.

**Blogs** combines followed source feeds and discovered articles. Expand it to
choose **Source Feeds** for configured blogs and aggregators, or **From external**
for saved articles linked from your feeds, including X and Reddit. Select an
individual source such as github.blog to browse only its posts. An article can
appear in both groups when you follow its publisher and it was also shared.
Blog sources use locally cached favicons in navigation, cards and articles,
with transparent backgrounds, softly rounded corners and initials when unavailable.
Post icons are 22px; compact sidebar icons are 20px.
Source icons fit the visible artwork to their display size while keeping its proportions.
Source labels omit the leading `www.`.
Icons are captured on first display without re-collecting article content.
**Hacker News** lives under Source Feeds and keeps its daily ranked view and discussions.
**X** and **Reddit** each have their own feed and expandable sidebar list.
Search, source filters and dates apply within the selected view.

On desktop, drag the grip on the right edge of the sidebar to show longer
names or give the feed more space. You can also focus the divider and use
the left and right arrow keys. Double-click or press Enter to reset it.
The browser remembers your width and temporarily limits it in narrow windows.

Sidebar groups remember whether you expanded or collapsed them in this browser,
including the nested Blogs and YouTube lists, across navigation and page refreshes.
On phones, groups start collapsed except for the active feed. Navigation stays
within reach while scrolling; tap outside the drawer to close it. Saved group
choices still take precedence.

Expand **X** to choose a configured account, including accounts with no posts
yet, or **For You** for saved homepage recommendations. For You keeps one card
per recommended post across captures, ordered by when it was last recommended.
Refresh collects only the homepage using the saved X session. Search and date
filters remain available; replies served on the homepage are included.

The **Authors** tab groups For You by account handle, ordered by distinct saved
recommendation count, with up to three recent examples per author. Search and
dates apply to counts and examples. Select an author to filter the Posts tab;
remove the author chip or return to Authors to browse more. Example links and
browser Back retain the current view and filters. Refresh continues to collect
the homepage. These counts exclude quoted-only posts and repeated appearances;
they are not impressions or complete account totals.

Account entries use the account’s display name, collected post count and captured profile image,
with an initial when no image is available. X profile images load from its image
host; Reddit icons use cached local assets. Account selection follows the post's
handle, independently of the author filter, and stays in the URL through search
and article navigation.

The frosted account header shows the display name and handle, a back arrow to
all X posts, and a collected / total posts pill. The total is X's reported count
from the saved profile, not a live count; hover the pill for exact numbers.
When no total was captured, only the collected count appears. Search and filters
do not change these account-wide counts.

X feeds default to **Posts**, excluding known replies, including self-replies.
Choose **Posts & replies** to include all collected posts and replies. Both
use the selected date/search order; latest first remains the default. The
selection stays in the URL through search, article navigation and browser Back.
Unknown reply metadata does not hide a post, and account counts still cover all
collected posts. The mixed All feed continues to include collected replies.

Replies link to their saved parent, or to X when the parent is not collected.
Opening a post connects independently saved parent context and replies, even
without a separate discussion capture. Short corrections are included. These
local relationships do not imply complete conversation coverage; archived
capture status, counts and dates remain separate. Related posts are deduplicated
by identity and retain their actual reply branches.

X cards and opened posts show the account's avatar, display name and handle,
with the post text once. Feed previews show about 300 characters, preserving
paragraphs and links. **Show more** expands ordinary posts completely. Posts of
roughly 500 words or 3,000 characters expand to about 1,200 characters, with
**Read full post** and an estimated reading time leading to the complete reader.
These thresholds keep feed previews manageable. The text area animates open
and closed. **Show more** keeps your reading position steady as text opens below. **Show less** also scrolls smoothly to the post's top, below the
sticky header. Reduced motion makes both changes instant. Media players
retain their playback position. Replies
without a separate reader destination can still expand completely. Identity
links open the account's collected posts, with initials when an avatar is unavailable.

Quoted posts appear inside a bordered card with the original account, text and
attachments. Select the embedded card to open its saved post; media controls and
text expansion work independently. Quotes without a standalone saved post link
to X, and missing content is explicit. Quotes also appear in captured replies.

Captured links retain their destinations and preview cards. Photos, native
videos and GIFs appear as attachments, preferring local files when available.
Portrait videos keep their natural proportions within the available space.
Raw photo and video references are hidden while their attachments are shown
and return if the image or player fails. Raw URLs represented by clickable preview cards, including
YouTube cards, are also hidden. Descriptive links and links without previews
remain available. YouTube previews play inline when selected, with a separate
YouTube source icon beside **Remote video - YouTube** for opening the video
on its own site. Closing the video
or navigating to another view stops playback. X, YouTube and Reddit videos pause
when scrolled fully out of view or when another video starts. Their position is
preserved; scrolling back does not automatically resume them. Opening a post and
returning to the feed keep the latest position for each video, including a
backward seek. Press **Play** to continue from that point. Video positions stay
in this open reader tab; reloading the page clears them.

Remote media is labelled and video plays only on demand. Click anywhere on a post
card to open it, or use its text or timestamp link. Cmd-click (Ctrl-click on
Windows/Linux) opens the post in a background tab with the current feed filters.
Clickable card areas keep the hand cursor. Account links, inline links, Show more
and media controls work independently; selecting text keeps the feed open.
The footer shows captured comments, reposts, likes and views, with a dash for
unavailable counts. Opening a post shows full content, saved parent context,
and captured replies in thread order.
Author continuations are labelled, and missing reply parents are explicit.

**Partial conversation** means a limit, interrupted request, unexpanded branch
or missing context prevented a complete capture. Saved reply counts stay
separate from X's reported counts. Older posts show **Replies not collected**;
failed or disabled collection has its own status. A failed refresh keeps the
previously saved conversation and its capture date. **View conversation on X**
opens the current conversation. Collection runs with the X scraper, not when
opening a post; see [X collection](../docs/features/x.md) for limits and targeted
capture of a saved post.

## Reddit

Expand Reddit's community list to browse each configured subreddit, including
those with no collected posts yet.

A community's name and cached icon stay visible in a compact sticky header.
The same frosted header includes a back arrow to Reddit and its collected count.
After collection, it also shows an approximate community post total from Arctic
Shift's archive, marked **≈**. Hover the count for exact numbers, provenance,
the archive count's update date and when DANK retrieved it. These totals count
archived posts and may differ from Reddit's current public posts. A failed refresh
keeps the last saved estimate and its dates; communities without an estimate show
only the collected count. Search and filters do not change community-wide counts.
Its cards omit the repeated community identity; the combined Reddit feed keeps
community names and icons on each card. Search identifies its current scope,
such as **Search r/LocalLLaMA**, **Search Reddit**, or the selected source.

**Filters → Flair** offers labels found in collected posts for that community,
or combined labels across all communities. Multiple selected flairs match any
of them and combine with search, author and date filters. Click a flair badge
on a post or article to open that community's feed with just that flair selected.
Article links and Back navigation preserve the active filters.

Scores appear as an up arrow and number; scores, comment counts and flairs are
collected snapshots. Saved comments appear beneath a post in their collected
order, with replies indented and a link to Reddit when more remain. Older posts
and skipped or failed comment collections show an explicit notice.

Reddit videos play on demand in feed cards and opened posts, including audio
when provided by the source. Only one video plays at a time across All; starting
a Reddit, X or YouTube video pauses the previous player.
Downloaded videos play locally; remote videos stream from Reddit and carry a
small label. Raw video URLs represented by a player are hidden in cards and
opened posts; descriptive links remain. Failed players restore the raw link.
Raw image and gallery links are hidden when a clickable image preview represents
them. Missing or failed images keep their original links available.
Portrait players use poster proportions before playback and the video's actual
dimensions once loaded. Captions use **Remote video - Reddit**, with the globe
icon. Native videos share the post’s original-source link; a video from another
site keeps its own source icon beside the caption. If playback fails, the post’s
source link and restored raw video link remain available.

Settings can hide captured comments or remote video labels in this browser.
Collection options, including video downloads and comment limits/sort, remain
in the collector configuration. Community icons use initials when a cached
image is unavailable.

The reader orders stored posts by date or search relevance. Reddit collection
defaults to Top for the past day; source configuration can change the sort
and time window before scraping. The header’s **Refresh** collects this community
or the combined Reddit collection in the background.

## Hacker News

**Hacker News** browses collected hckr news stories with **Top 10**, **Top 20**,
**Top 50%** (default), and **All**. Selections use hckr news's daily score cutoffs,
including ties. They filter saved content; changing the selection does not collect
additional stories. Chronological views separate front-page days in UTC and load
older stories as you scroll. Search, dates, the daily selection and article Back
navigation stay in the URL.

Cards show the submitter, captured points and comment counts, plus separate original-article and
Hacker News discussion links. When a submission has no body, its card uses an
excerpt from the saved publisher article, with the same formatting and search
preview rules as blog cards. HN's own text takes precedence; unavailable or empty
publisher content leaves the excerpt absent. Reading the feed makes no new
publisher requests. Story titles open the collected original article when
available; the comment count opens saved Hacker News comments. The discussion also
links back to the collected article. Timestamps show the original Hacker News submission time;
the day headings continue to group front-page arrivals. Opening a story shows any saved post text and comments
from a detailed scrape, with replies indented. Full saved discussions have no reader comment cap. Normal collection skips comments;
not captured, partial and failed captures are explicit. Counts are saved snapshots.
See [Hacker News collection settings](../docs/features/hacker-news.md).

## YouTube

[**Playlists**](http://127.0.0.1:8080/?view=youtube&youtube_view=playlists) opens a playlist
library under YouTube. Open a playlist to browse its saved videos in the order
YouTube returned, including repeated videos and explicit unavailable entries.
Playlist and video links preserve the selected playlist through reload and Back.
The library defaults to **Recently added**, following YouTube's last captured
library order, with **A–Z** available in the sort menu. The choice stays in the
URL through search, opening a playlist and Back. Playlist cards and video lists
load more automatically as you scroll; failed pages retain a retry control.
Inside a playlist, search matches saved video titles and channel names across
all saved entries, keeping their original positions and order. The search stays
in the URL through video details and Back. The header back arrow returns to the
library with its previous search and sort.
Playlist cards show saved view counts and publication-age labels when YouTube
includes them in the listing. Hover the metadata for its capture time.

A **Mix** card shows **Dynamic queue**. Open it on YouTube for the changing
queue. The reader keeps any earlier saved videos and omits the fixed playlist
refresh controls for a Mix.

Refresh checks the library or the selected playlist. Its captured count, last
check, and incomplete or failed status stay visible; saved videos remain
available after a failed check. **Show updates** opens the refreshed playlist.


**YouTube** saves the context of discovery: homepage recommendations, Hype
rankings, News topics, channel feeds, Shorts and community posts.
**Recommendations** collects your configured YouTube homepage, including videos,
Shorts and community posts. It shows all saved recommendations, deduplicated by
item and ordered by latest recommendation capture. Choose **Refresh** to collect
the homepage again; search and format filters only change the saved results you
see. Pagination keeps its initial capture cutoff while you browse. **All** puts
Videos before Shorts and Posts, with up to 500 per type and independent **Show
more** buttons. The Videos, Shorts and Posts tabs keep infinite scrolling.
**Channels** groups the selected recommendations by channel, ordered by distinct
item count, with up to three saved examples and infinite scrolling. **Configured
channels only** matches current channel-feed settings using captured channel
identities; it applies before pagination in every tab. Missing channel identities
are counted explicitly. Channel examples preserve the current filters through
opening an item and returning.
Its expandable sidebar groups **News** by
Top stories, Business and World, **Hyped** by country, and **Channel Feeds** by
channel. News opens Top stories; Hyped opens the UK feed when configured.
Topic and country tabs, search, and Videos / Shorts / Posts filters stay in the URL.

Channel headers share the frosted back-button and avatar layout used by X and
Reddit. Cached icons fall back to initials. The count compares collected videos
(including Shorts, excluding community posts) with YouTube's last reported
channel total; rounded source totals are marked approximate. Unknown totals
stay absent, and search or format filters do not change these channel-wide counts.
Rank badges appear on Hype cards; channel cards have no ranking.

When a video has multiple saved thumbnails, hover or keyboard-focus its preview
to gently cycle through them. This does not start a video. Reduced-motion mode
keeps the preview still. Discovery details show the saved images and distinct
observed titles with their capture dates; title changes never create another
video card. Each thumbnail lists its associated titles with first/last dates for
that specific combination. Older pairings are labelled when matched from saved
captures; uncertain or recovered-image pairings remain unspecified. The card keeps the title from the selected feed snapshot.

Landscape videos, portrait Shorts and community posts have distinct layouts.
Select a card, title or its information link to inspect the captured shelf, rank,
region, playlist and collection time. **Feed snapshot** means the feed entry is
saved; it does not claim transcripts or comments were collected. The collector
configuration controls feed selection, Shorts and video downloads.

Playback starts only when selected. Downloaded videos play locally; other videos
connect to YouTube, with a separate link to the original. Playback pauses when
scrolled away or another player starts, and its position survives navigation
between the collection and discovery details in this reader tab.

**From your feeds** combines verified YouTube links in collected posts and
comments. Discovery details distinguish **Post link** from **Comment mention**,
with a matching excerpt, capture date, exact video URL (including timestamps)
and a direct link to the source post or comment. **Open comment in DANK**
opens the saved discussion, scrolls to the matching link, and highlights its
exact visible label. This temporarily reveals hidden comments without changing
your preference. **Original comment** opens the source site. Shared reader URLs
retain the post, comment and video identity; Back and Forward preserve the
YouTube search and selection. If the comment or link is missing from the current
saved post, DANK shows the archived excerpt and original link when available
instead of highlighting another comment. Counts describe distinct
post/comment references, so multiple comments in one thread remain distinct.

In YouTube **From your feeds**, choose **Most linked**, **Most recent** (the
default), or **Oldest**. Link counts include distinct saved post and comment
references; dates use when the video was last linked in collected content.
The selected order stays in the URL and applies across loaded pages.

Videos without a collected YouTube title use their video ID; a source headline
is never presented as the video's title. Opening a linked video collects its
public preview details when missing, with visible progress and cached retries.
The title, channel and thumbnail are saved once per video and shared by all
references. A configured YouTube feed or video download is not required.

Switch between **List** and **Graph** to inspect the same verified evidence.
The graph follows sources through posts and comments to the shared video;
select a node for its evidence and reader links. Pan, zoom, Fit and Reset work
with mouse, touch and keyboard. The view is part of the URL, and recent graph
selection and viewport survive reader navigation within the tab. No semantic
or topic relationships are inferred by this view.

See [YouTube collection settings](../docs/features/youtube.md).

## Structure

React + TypeScript + Vite, with native CSS, Lucide icons, TanStack Query for
request caching, DOMPurify for the article boundary, and Biome for checks.
Fonts are served locally. No separate frontend application server is required
for production.

`RelationshipGraph` renders domain-neutral nodes and edges using lazily loaded
Cytoscape.js. `youtubeReferenceGraph` and `postConnectionsGraph` map verified
source evidence into that model. `PostConnections` owns loading and view state;
its navigation callbacks keep article routing outside the graph renderer.
Additional relationship views can supply their own adapters.

`src/components` owns presentation; `src/lib` owns API contracts, validation,
URL filters and persistence; `src/hooks` bridges browser state. The
Python API is in `src/dank/api/`, over the reader helpers in `src/dank/web/`.

The article adapter sanitizes imported HTML and creates hosts for React portals.
Image toggles and code-copy controls own their state in React; image analysis is
isolated in `src/lib/imageAnalysis.ts` with sources for its contrast formulas.

Keep source identity as `(domain, post id)`. Treat all collected HTML and URLs
as untrusted. Keep source selection distinct from collector configuration.
