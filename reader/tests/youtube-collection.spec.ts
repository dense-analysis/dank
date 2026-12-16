import { readFileSync } from "node:fs";
import AxeBuilder from "@axe-core/playwright";
import { expect, type Page, test } from "@playwright/test";
import { post, youtubeItem } from "../src/lib/api.fixture";
import type { YouTubeItem, YouTubeSources } from "../src/lib/youtubeCollection";

const news = "https://www.youtube.com/feed/news_destination";
const hype = "https://www.youtube.com/feed/hype";
const usaHype =
  "https://www.youtube.com/playlist?list=OLAK5uy_lSbPjCHn-9LSQeRc6T1LWfz-DN8gOqNdw";
const capture = "2026-10-17T16:00:00Z";
function item(
  id: string,
  title: string,
  kind: YouTubeItem["kind"] = "video",
): YouTubeItem {
  return youtubeItem({
    id: `${kind === "post" ? "post" : "video"}:${id}`,
    video_id: kind === "post" ? null : id,
    kind,
    title,
    text:
      kind === "post"
        ? "Our correspondents report from the field. Follow the stories behind the headlines, with context from today's newsroom."
        : "",
    url:
      kind === "post"
        ? `https://www.youtube.com/post/${id}`
        : `https://www.youtube.com/${kind === "short" ? "shorts/" : "watch?v="}${id}`,
    channel: {
      id: "channel4",
      name: "Channel 4 News",
      url: "https://www.youtube.com/@Channel4News",
    },
    thumbnail_url: `https://i.ytimg.com/vi/${id}/hqdefault.jpg`,
    duration_text: "12:45",
    views_text: "24K views",
    published_text: "2 hours ago",
    observed_at: capture,
    detail_capture: { status: "disabled" },
    discoveries: [
      {
        feed_url: news,
        feed_name: "News · Top stories",
        feed_kind: "news",
        tab: "top_stories",
        shelf: "The world in focus",
        rank: null,
        region: "United Kingdom",
        playlist_id: "",
        observed_at: capture,
        run_id: "capture-one",
      },
    ],
    references: [],
    reference_count: 0,
  });
}
const first = {
  ...item("dQw4w9WgXcQ", "Inside the cities shaping a greener future"),
  discoveries: [
    {
      ...item("dQw4w9WgXcQ", "").discoveries[0],
      feed_url: hype,
      feed_name: "Hype · Top 100",
      feed_kind: "hype",
      shelf: "Top 100",
      tab: "",
      rank: 1,
      playlist_id: "OLJbGgOZgwZ9k_XXE2tcr-JsD4tag1iKjng",
    },
  ],
  reference_count: 2,
  references: [
    {
      domain: "x.com",
      post_id: "source-post",
      url: "https://x.com/reporter/status/123",
      title: "A different view of the future of our cities",
      source: "x",
      reader_url: "/?article=source-post&article_source=x.com",
      kind: "post" as const,
      reference_id: "",
      author: "reporter",
      reference_url: "https://x.com/reporter/status/123",
      matched_url: "https://www.youtube.com/watch?v=dQw4w9WgXcQ",
      excerpt: "Watch this view of our cities.",
      observed_at: capture,
    },
    {
      domain: "lobste.rs",
      post_id: "blog-link",
      url: "https://lobste.rs/s/video",
      title: "Urban design worth watching",
      source: "rss",
      reader_url: "/?article=blog-link&article_source=lobste.rs",
      kind: "comment" as const,
      reference_id: "comment-one",
      author: "reader",
      reference_url: "https://lobste.rs/s/video#comment-one",
      matched_url: "https://youtu.be/dQw4w9WgXcQ?t=45",
      excerpt: "This section explains the design at 45 seconds.",
      observed_at: capture,
    },
  ],
};
const videos = [
  first,
  item("aaaaaaaaaaa", "A new chapter for clean energy"),
  item("bbbbbbbbbbb", "What the next generation of transport looks like"),
  item("ccccccccccc", "On the ground: a changing world"),
  item("ddddddddddd", "The science behind a quieter city", "short"),
  item("eeeeeeeeeee", "One minute from the newsroom", "short"),
  item("fffffffffff", "A fresh perspective on tomorrow", "short"),
  item("UgkxPostOne", "From the newsroom", "post"),
];
const sources: YouTubeSources = {
  feeds: [
    {
      id: hype,
      url: hype,
      name: "Hype · Top 100",
      kind: "hype",
      count: 1,
      region: "United Kingdom",
      tab: "",
    },
    {
      id: usaHype,
      url: usaHype,
      name: "Hype · US",
      kind: "hype",
      count: 0,
      region: "US",
      tab: "",
    },
    {
      id: news,
      url: news,
      name: "News · Top stories",
      kind: "news",
      count: 7,
      region: "United Kingdom",
      tab: "top_stories",
    },
    {
      id: `${news}/business`,
      url: `${news}/business`,
      name: "News · Business",
      kind: "news",
      count: 0,
      region: "United Kingdom",
      tab: "business",
    },
    {
      id: `${news}/world`,
      url: `${news}/world`,
      name: "News · World",
      kind: "news",
      count: 0,
      region: "United Kingdom",
      tab: "world",
    },
  ],
  channels: [
    {
      id: "channel4",
      name: "Channel 4 News",
      url: "https://www.youtube.com/@Channel4News/videos",
      count: 7,
      avatar_url: "/assets/channel-icon.png",
      reported_video_count: 26000,
      reported_video_count_text: "26K videos",
    },
  ],
  total: videos.length,
  linked_count: 1,
};

async function fixture(page: Page) {
  const state = {
    data: videos,
    sources,
    requests: [] as URL[],
    fail: false,
    failMore: false,
    pageSize: null as number | null,
    channelPageSize: 20,
  };
  await page.route("**/assets/channel-icon.png", (route) =>
    route.fulfill({
      contentType: "image/svg+xml",
      body: '<svg xmlns="http://www.w3.org/2000/svg" width="32" height="32"><rect width="32" height="32" fill="purple"/></svg>',
    }),
  );
  await page.route("https://i.ytimg.com/**", (route) =>
    route.fulfill({
      contentType: "image/svg+xml",
      body: `<svg xmlns="http://www.w3.org/2000/svg" width="800" height="450"><defs><linearGradient id="a" x2="1" y2="1"><stop stop-color="#517c78"/><stop offset="1" stop-color="#172f40"/></linearGradient></defs><rect width="800" height="450" fill="url(#a)"/><circle cx="600" cy="120" r="74" fill="#f2d5a6" opacity=".8"/><path d="m0 450 0-120 80 0 0-90 60 0 0 150 60 0 0-200 90 0 0 260 80 0 0-140 60 0 0 100 80 0 0-200 60 0 0 290z" fill="#142b32"/><path d="m0 450 800-170v170z" fill="#537d59"/></svg>`,
    }),
  );
  await page.route("https://www.youtube-nocookie.com/**", (route) =>
    route.fulfill({
      contentType: "text/html",
      body: "<!doctype html><html><body style='background:#111;color:white'>YouTube fixture player</body></html>",
    }),
  );
  await page.route("**/api/reader/**", async (route) => {
    const url = new URL(route.request().url());
    if (url.pathname === "/api/reader/categories") {
      return route.fulfill({ json: { categories: [] } });
    }

    state.requests.push(url);
    const params = url.searchParams;
    if (url.pathname.endsWith("/youtube/sources"))
      return route.fulfill({ json: state.sources });
    if (url.pathname.endsWith("/youtube")) {
      if (state.fail || (state.failMore && params.has("cursor")))
        return route.fulfill({
          status: 503,
          json: {
            error: "Collection temporarily unavailable",
            code: "unavailable",
            fields: [],
          },
        });
      const selected = state.data.filter(
        (entry) =>
          (!params.get("id") || entry.id === params.get("id")) &&
          (!params.get("feed") ||
            (params.get("feed") === "linked"
              ? entry.references.length > 0
              : entry.discoveries.some(
                  (discovery) => discovery.feed_url === params.get("feed"),
                ))) &&
          (!params.get("channel") ||
            entry.channel.id === params.get("channel")) &&
          (!params.get("kind") || entry.kind === params.get("kind")) &&
          (params.get("channel_scope") !== "configured" ||
            state.sources.channels.some(
              (channel) => channel.id === entry.channel.id,
            )) &&
          (!params.get("q") ||
            entry.title
              .toLowerCase()
              .includes(params.get("q")?.toLowerCase() ?? "")),
      );
      if (params.get("feed") === "linked") {
        selected.sort((a, b) => {
          const date = a.observed_at.localeCompare(b.observed_at);
          if (params.get("sort") === "oldest") return date;
          if (params.get("sort") === "most-linked")
            return b.reference_count - a.reference_count || -date;
          return -date;
        });
      }
      const offset = Number(params.get("cursor") ?? 0);
      const pageSize = state.pageSize ?? Number(params.get("limit") ?? 30);
      return route.fulfill({
        json: {
          items: selected.slice(offset, offset + pageSize),
          total: selected.length,
          next_cursor:
            offset + pageSize < selected.length
              ? String(offset + pageSize)
              : null,
        },
      });
    }
    if (url.pathname.endsWith("/youtube/channels")) {
      const matches = state.data.filter(
        (entry) =>
          (!params.get("feed") ||
            entry.discoveries.some((d) => d.feed_url === params.get("feed"))) &&
          (params.get("channel_scope") !== "configured" ||
            state.sources.channels.some((c) => c.id === entry.channel.id)) &&
          (!params.get("q") ||
            `${entry.channel.name} ${entry.title}`
              .toLowerCase()
              .includes(params.get("q")?.toLowerCase() ?? "")),
      );
      const grouped = new Map<string, YouTubeItem[]>();
      for (const entry of matches)
        grouped.set(entry.channel.id, [
          ...(grouped.get(entry.channel.id) ?? []),
          entry,
        ]);
      const channels = [...grouped.entries()].map(([id, entries]) => ({
        id,
        name: entries[0].channel.name,
        url: entries[0].channel.url,
        configured: state.sources.channels.some((c) => c.id === id),
        count: entries.length,
        video_count: entries.filter((e) => e.kind === "video").length,
        short_count: entries.filter((e) => e.kind === "short").length,
        post_count: entries.filter((e) => e.kind === "post").length,
        items: entries.slice(0, 3),
      }));
      const offset = Number(params.get("cursor") ?? 0);
      return route.fulfill({
        json: {
          channels: channels.slice(offset, offset + state.channelPageSize),
          total: channels.length,
          unattributed_items: 0,
          next_cursor:
            offset + state.channelPageSize < channels.length
              ? String(offset + state.channelPageSize)
              : null,
        },
      });
    }
    if (url.pathname.endsWith("/sources"))
      return route.fulfill({ json: { sources: [], total_posts: 0 } });
    if (url.pathname.endsWith("/posts/detail"))
      return route.fulfill({
        json: post({
          id: params.get("id") ?? "",
          domain: params.get("domain") ?? "",
          url: "https://example.com/story",
          title: "Urban design worth watching",
          author: "Reporter",
          source: "rss",
          created_at: capture,
          excerpt: "A collected source article",
          html: "<p>A collected source article</p>",
          media: [],
          thumbnail: null,
        }),
      });
    return route.fulfill({
      json: { posts: [], next_cursor: null, limited: false },
    });
  });

  return state;
}
async function noOverflow(page: Page) {
  expect(
    await page.evaluate(
      () => document.documentElement.scrollWidth <= window.innerWidth,
    ),
  ).toBe(true);
}

const home = "https://www.youtube.com/";

async function recommendationsFixture(page: Page, empty = false) {
  const state = await fixture(page);
  const recommendations = [videos[0], videos[2], videos[4], videos[7]].map(
    (entry) => ({
      ...entry,
      discoveries: [
        {
          ...entry.discoveries[0],
          feed_url: home,
          feed_name: "Recommendations",
          feed_kind: "home",
          shelf: "",
          tab: "",
          rank: null,
          playlist_id: "",
          region: "",
        },
      ],
    }),
  );
  state.data = empty ? [] : [...recommendations, videos[1]];
  state.sources = {
    ...sources,
    feeds: [
      ...sources.feeds,
      {
        id: home,
        url: home,
        // Existing saved captures may still use the old display name.
        name: "Home recommendations",
        kind: "home",
        count: empty ? 0 : recommendations.length,
        region: "",
        tab: "",
      },
    ],
  };

  return state;
}

test("resizing recommendations fills ultrawide rows and keeps details readable", async ({
  page,
}) => {
  const state = await recommendationsFixture(page);
  const [video, , short, community] = state.data;
  state.data = [
    ...Array.from({ length: 30 }, (_, i) => {
      const id = `V${String(i).padStart(10, "0")}`;

      return {
        ...item(id, `Video ${i}`),
        discoveries: video.discoveries,
      };
    }),
    short,
    community,
  ];
  await page.goto(`/?view=youtube&feed=${encodeURIComponent(home)}`);
  const cards = page.locator(".yt-grid-video .yt-card");
  await expect(cards).toHaveCount(30);
  await expect(page.locator(".yt-short")).toHaveCount(1);
  await expect(page.locator(".yt-post")).toHaveCount(1);

  for (const [width, minimum] of [
    [1800, 4],
    [2940, 7],
    [3840, 10],
    [7680, 20],
    [390, 1],
  ]) {
    await page.setViewportSize({ width, height: 1080 });
    await noOverflow(page);
    const row = await cards.evaluateAll((elements) => {
      const boxes = elements.map((card) =>
        card.getBoundingClientRect().toJSON(),
      );

      return boxes.filter((box) => box.top === boxes[0].top);
    });
    expect(row.length).toBeGreaterThanOrEqual(minimum);
    expect(row[0].width).toBeLessThan(420);
    expect(row.at(-1)?.right).toBeGreaterThan(width - 60);

    if (width > 1800) {
      expect(
        (await page.locator(".yt-short").boundingBox())?.width,
      ).toBeLessThan(260);
      expect(
        (await page.locator(".yt-post").boundingBox())?.width,
      ).toBeLessThan(500);
    }
  }

  await page.setViewportSize({ width: 3840, height: 1080 });
  await page.getByRole("link", { name: "Video 0", exact: true }).click();
  await expect(page.locator(".yt-detail-layout")).toBeVisible();
  expect(
    (await page.locator(".yt-detail-layout").boundingBox())?.width,
  ).toBeLessThanOrEqual(1600);
});

for (const width of [1440, 390, 320]) {
  test(`recommendations retain format and search through details and history at ${width}px`, async ({
    page,
  }, testInfo) => {
    await page.setViewportSize({ width, height: 1000 });
    const state = await recommendationsFixture(page);
    await page.goto("/?view=youtube");

    if (width < 600) {
      await page
        .getByRole("button", { name: "Open navigation", exact: true })
        .click();
    }

    await page
      .getByRole("navigation", { name: "Main navigation" })
      .getByRole("button", { name: "Recommendations, 4 discoveries" })
      .click();
    await expect(
      page.getByRole("heading", { name: "Recommendations", exact: true }),
    ).toBeVisible();
    await expect(page.locator(".yt-card")).toHaveCount(4);
    expect(new URL(page.url()).searchParams.get("feed")).toBe(home);
    await noOverflow(page);
    await page.screenshot({
      path: testInfo.outputPath(`youtube-recommendations-${width}.png`),
      fullPage: true,
    });

    for (const [format, label, count] of [
      ["video", "Videos", 2],
      ["short", "Shorts", 1],
      ["post", "Posts", 1],
      ["", "All", 4],
    ] as const) {
      await page
        .locator(".yt-tabs")
        .getByRole("button", { name: label, exact: true })
        .click();
      await expect(page.locator(".yt-card")).toHaveCount(count);
      expect(new URL(page.url()).searchParams.get("format") ?? "").toBe(format);
      expect(
        (format ? [format] : ["video", "short", "post"]).every((kind) =>
          state.requests.some(
            (url) =>
              url.pathname.endsWith("/youtube") &&
              url.searchParams.get("feed") === home &&
              url.searchParams.get("kind") === kind,
          ),
        ),
      ).toBe(true);
    }

    await page.getByRole("button", { name: "Videos", exact: true }).click();
    const search = page.getByRole("searchbox", {
      name: "Search Recommendations",
      exact: true,
    });
    await search.fill("cities");
    await page
      .getByRole("button", { name: "Search YouTube collection" })
      .click();
    await expect(page.locator(".yt-card")).toHaveCount(1);
    const timeline = page.url();
    const link = page.getByRole("link", { name: first.title, exact: true });
    const destination = new URL(
      (await link.getAttribute("href")) ?? "",
      page.url(),
    );
    expect(destination.searchParams.get("feed")).toBe(home);
    expect(destination.searchParams.get("format")).toBe("video");
    expect(destination.searchParams.get("q")).toBe("cities");
    await link.click();
    await expect(
      page.getByRole("heading", { name: "How it found you" }),
    ).toBeVisible();
    await page.reload();
    await expect(
      page.getByRole("heading", { name: "How it found you" }),
    ).toBeVisible();
    await page.goBack();
    await expect(page).toHaveURL(timeline);
    await expect(search).toHaveValue("cities");
    await expect(
      page.getByRole("button", { name: "Videos", exact: true }),
    ).toHaveAttribute("aria-pressed", "true");
    await page.goForward();
    await page
      .getByRole("button", { name: "Back to recommendations", exact: true })
      .click();
    await expect(page).toHaveURL(timeline);
    await expect(page.locator(".yt-card")).toHaveCount(1);
    await noOverflow(page);
    expect(
      (
        await new AxeBuilder({ page })
          .withTags(["wcag2a", "wcag2aa", "wcag21aa"])
          .analyze()
      ).violations,
    ).toEqual([]);
  });
}

test("configured recommendations remain selectable before their first capture", async ({
  page,
}) => {
  await recommendationsFixture(page, true);
  await page.goto("/?view=youtube");
  await page
    .getByRole("button", { name: "Recommendations, 0 discoveries" })
    .click();
  await expect(
    page.getByRole("heading", { name: "Recommendations", exact: true }),
  ).toBeVisible();
  await expect(
    page.getByRole("heading", {
      name: "Your recommendations will appear here",
    }),
  ).toBeVisible();
  await expect(
    page.getByText(
      "Choose Refresh to collect videos, Shorts and community posts from your YouTube homepage.",
    ),
  ).toBeVisible();
  await expect(
    page.getByRole("button", {
      name: "Refresh YouTube recommendations",
      exact: true,
    }),
  ).toBeEnabled();
});

test("nested YouTube groups remember independent expansion choices", async ({
  page,
}) => {
  await fixture(page);
  await page.goto("/?view=youtube");
  const nav = page.getByRole("navigation", { name: "Main navigation" });
  await nav.getByRole("button", { name: "Collapse YouTube News" }).click();
  await nav.getByRole("button", { name: "Channel Feeds", exact: true }).click();
  await nav.getByRole("button", { name: "Collapse YouTube feeds" }).click();
  await page.reload();
  await expect(page.locator("#youtube-feeds")).toBeHidden();
  await nav.getByRole("button", { name: "Expand YouTube feeds" }).click();
  await expect(page.locator("#youtube-hype")).toBeVisible();
  await expect(page.locator("#youtube-news")).toBeHidden();
  await expect(page.locator("#youtube-channels")).toBeHidden();
  await nav.getByRole("button", { name: "Expand YouTube News" }).click();
  await nav.getByRole("button", { name: "Channel Feeds", exact: true }).click();
  await page.reload();
  await expect(page.locator("#youtube-feeds")).toBeVisible();
  await expect(page.locator("#youtube-news")).toBeVisible();
  await expect(page.locator("#youtube-channels")).toBeVisible();
});

test("YouTube offers independent shelves, portrait Shorts, posts and safe on-demand playback", async ({
  page,
}) => {
  const state = await fixture(page);
  await page.goto("/?view=youtube");
  await expect(
    page.getByRole("heading", { name: "Collected recommendations" }),
  ).toBeVisible();
  await expect(page.locator(".yt-card")).toHaveCount(8);
  await expect(
    page.getByRole("region", { name: "Top 100", exact: true }),
  ).toBeVisible();
  await expect(
    page.getByRole("region", { name: "Shorts", exact: true }),
  ).toBeVisible();
  await expect(
    page.getByRole("region", { name: "Community posts", exact: true }),
  ).toBeVisible();
  await expect(page.locator("iframe")).toHaveCount(0);
  expect(state.requests.some((url) => url.pathname.endsWith("/posts"))).toBe(
    false,
  );
  await page
    .getByRole("button", { name: `Play ${first.title}`, exact: true })
    .click();
  await expect(
    page.getByTitle(`YouTube video: ${first.title}`),
  ).toHaveAttribute("src", /youtube-nocookie.com\/embed\/dQw4w9WgXcQ/);
  await page.getByRole("button", { name: "Close video", exact: true }).click();
  await expect(page.locator("iframe")).toHaveCount(0);
  const shorts = page.locator(".yt-short .yt-thumbnail").first();
  const box = await shorts.boundingBox();
  expect((box?.height ?? 0) / (box?.width ?? 1)).toBeCloseTo(16 / 9, 1);
  expect(
    (await new AxeBuilder({ page }).analyze()).violations.filter((entry) =>
      ["critical", "serious"].includes(entry.impact ?? ""),
    ),
  ).toEqual([]);
});

test("feed and format search preserve state through discovery details, source articles and history", async ({
  page,
}) => {
  const state = await fixture(page);
  await page.goto("/?view=youtube&feed=linked");
  await expect(page.locator(".yt-card")).toHaveCount(1);
  await page
    .getByRole("searchbox", { name: "Search From your feeds", exact: true })
    .fill("cities");
  await page.getByRole("button", { name: "Search YouTube collection" }).click();
  const timeline = page.url();
  await page.getByRole("link", { name: first.title, exact: true }).click();
  await expect(
    page.getByRole("heading", { name: "How it found you" }),
  ).toBeVisible();
  await expect(page.getByText("#1", { exact: true }).last()).toBeVisible();
  await expect(
    page.getByRole("link", { name: "View playlist" }),
  ).toHaveAttribute("href", /list=OLJb/);
  await expect(page.locator(".yt-discovery time")).toHaveText(/2026.*UTC/);
  await page.getByRole("link", { name: /lobste.rs Urban design/ }).click();
  await expect(
    page.getByRole("main", { name: "Article reader" }),
  ).toBeVisible();
  await page.goBack();
  await expect(
    page.getByRole("heading", { name: "How it found you" }),
  ).toBeVisible();
  await page.getByRole("button", { name: "Back to from your feeds" }).click();
  await expect(page).toHaveURL(timeline);
  await expect(
    page.getByRole("searchbox", {
      name: "Search From your feeds",
      exact: true,
    }),
  ).toHaveValue("cities");
  await page.goForward();
  await expect(
    page.getByRole("heading", { name: "How it found you" }),
  ).toBeVisible();
  await page.reload();
  await expect(
    page.getByRole("heading", { name: "How it found you" }),
  ).toBeVisible();
  expect(
    state.requests.some((url) => url.searchParams.get("id") === first.id),
  ).toBe(true);
});

test("configured feeds and channels are selectable and their disclosure is keyboard accessible", async ({
  page,
}) => {
  await fixture(page);
  await page.goto("/?view=youtube");
  const nav = page.getByRole("navigation", { name: "Main navigation" });
  await nav
    .getByRole("button", { name: "Collapse YouTube feeds" })
    .press("Enter");
  await expect(page.locator("#youtube-feeds")).toBeHidden();
  await nav
    .getByRole("button", { name: "Expand YouTube feeds" })
    .press("Space");
  await nav
    .getByRole("button", {
      name: "Channel 4 News, 7 collected videos",
      exact: true,
    })
    .click();
  await expect(page).toHaveURL(/channel=channel4/);
  await expect(
    page.getByRole("heading", { name: "Channel 4 News", exact: true }),
  ).toBeVisible();
  await page.getByRole("button", { name: "Shorts", exact: true }).click();
  await expect(page.locator(".yt-card")).toHaveCount(3);
  expect(new URL(page.url()).searchParams.get("format")).toBe("short");
  await nav
    .getByRole("button", {
      name: "Business, 0 discoveries",
      exact: true,
    })
    .click();
  await expect(
    page.getByRole("heading", { name: "Your next discovery starts here" }),
  ).toBeVisible();
  expect(new URL(page.url()).searchParams.has("format")).toBe(false);
});

test("pagination errors retain discoveries and retry the same collection", async ({
  page,
}) => {
  const state = await fixture(page);
  state.pageSize = 2;
  await page.addInitScript(() => {
    Reflect.deleteProperty(window, "IntersectionObserver");
  });
  await page.goto("/?view=youtube&format=video");
  await expect(page.locator(".yt-card")).toHaveCount(2);
  state.failMore = true;
  await page.getByRole("button", { name: "More discoveries" }).click();
  await expect(page.getByRole("alert")).toContainText(
    "Collection temporarily unavailable",
  );
  await expect(page.locator(".yt-card")).toHaveCount(2);
  state.failMore = false;
  await page.getByRole("button", { name: "Try again" }).click();
  await expect(page.locator(".yt-card")).toHaveCount(4);
});

test("empty, failed and unconfigured collections are explicit", async ({
  page,
}) => {
  const state = await fixture(page);
  state.data = [];
  state.sources = { feeds: [], channels: [], total: 0, linked_count: 0 };
  await page.goto("/?view=youtube");
  await expect(
    page.getByRole("heading", { name: "Your next discovery starts here" }),
  ).toBeVisible();
  await page
    .getByRole("button", {
      name: "From your feeds, 0 discoveries",
      exact: true,
    })
    .click();
  await expect(
    page.getByRole("heading", {
      name: "Your feeds haven't linked a video yet",
    }),
  ).toBeVisible();
  state.fail = true;
  // Reloading the saved collection can fail independently of a background scrape.
  await page.reload();
  await expect(page.getByRole("alert")).toContainText(
    "Collection temporarily unavailable",
  );
  state.fail = false;
  state.data = videos;
  await page.getByRole("button", { name: "Try again" }).click();
  await expect(page.locator(".yt-card")).toHaveCount(1);
});

for (const width of [1440, 390, 320]) {
  test(`YouTube shelves, discovery details and navigation fit at ${width}px`, async ({
    page,
  }, testInfo) => {
    await page.setViewportSize({ width, height: 1000 });
    await fixture(page);
    await page.goto("/?view=youtube");
    await expect(page.locator(".yt-card")).toHaveCount(8);
    await noOverflow(page);
    await page.screenshot({
      path: testInfo.outputPath(`youtube-feed-${width}.png`),
      fullPage: true,
    });
    await page.getByRole("link", { name: first.title, exact: true }).click();
    await expect(
      page.getByRole("heading", { name: "How it found you" }),
    ).toBeVisible();
    await noOverflow(page);
    await page.screenshot({
      path: testInfo.outputPath(`youtube-detail-${width}.png`),
      fullPage: true,
    });
    if (width < 600) {
      await page
        .getByRole("button", { name: "Open navigation", exact: true })
        .click();
      await page
        .getByRole("button", { name: "Expand YouTube News", exact: true })
        .click();
    }

    await page
      .getByRole("navigation", { name: "Main navigation" })
      .getByRole("button", {
        name: "Top stories, 7 discoveries",
        exact: true,
      })
      .click();
    await expect(page.getByRole("dialog", { name: "Navigation" })).toHaveCount(
      0,
    );
    await expect(page.locator(".yt-card")).toHaveCount(7);
    await noOverflow(page);
  });
}

test("downloaded videos play locally on demand and preserve position in discovery details", async ({
  page,
}) => {
  const state = await fixture(page);
  state.data = [{ ...first, video_url: "/assets/youtube-local.mp4" }];
  let requests = 0;
  const mp4 = readFileSync(
    new URL("./fixtures/reddit-video/archived.mp4", import.meta.url),
  );
  await page.route("**/assets/youtube-local.mp4", (route) => {
    requests++;
    const range = /^bytes=(\d+)-(\d*)$/.exec(
      route.request().headers().range ?? "",
    );
    const start = range ? Number(range[1]) : 0;
    const end = range?.[2]
      ? Math.min(Number(range[2]), mp4.length - 1)
      : mp4.length - 1;

    return route.fulfill({
      status: range ? 206 : 200,
      contentType: "video/mp4",
      headers: {
        "Accept-Ranges": "bytes",
        ...(range
          ? { "Content-Range": `bytes ${start}-${end}/${mp4.length}` }
          : {}),
      },
      body: mp4.subarray(start, end + 1),
    });
  });
  await page.goto("/?view=youtube");
  await expect(page.getByText("Downloaded", { exact: true })).toBeVisible();
  expect(requests).toBe(0);
  await expect(page.locator("video, iframe")).toHaveCount(0);
  await page
    .getByRole("button", { name: `Play ${first.title}`, exact: true })
    .click();
  const video = page.getByLabel(`Downloaded video: ${first.title}`);
  await expect
    .poll(() =>
      video.evaluate((element) => (element as HTMLVideoElement).readyState),
    )
    .toBeGreaterThan(1);
  await video.evaluate((element) => {
    const video = element as HTMLVideoElement;
    video.pause();
    video.currentTime = 0.5;
  });
  await expect
    .poll(() =>
      video.evaluate((element) => (element as HTMLVideoElement).seeking),
    )
    .toBe(false);
  await page.getByRole("link", { name: first.title, exact: true }).click();
  await page
    .getByRole("button", { name: `Play ${first.title}`, exact: true })
    .click();
  await expect
    .poll(() =>
      video.evaluate((element) => (element as HTMLVideoElement).currentTime),
    )
    .toBeGreaterThanOrEqual(0.5);
  await expect(page.locator("iframe")).toHaveCount(0);
  await expect(page.getByText("Playing downloaded video")).toBeVisible();
});

test("failed local video offers explicit remote playback and community links remain safe", async ({
  page,
}) => {
  const state = await fixture(page);
  state.data = [
    { ...first, video_url: "/assets/missing-video.mp4" },
    {
      ...videos[7],
      text: "Read the report at https://news.example.com/story?topic=world.\nDo not interpret <script>alert(1)</script> or javascript:alert(1) as markup.",
    },
  ];
  await page.route("**/assets/missing-video.mp4", (route) =>
    route.fulfill({ status: 404 }),
  );
  await page.goto("/?view=youtube");
  await expect(page.locator(".yt-post-text a")).toHaveAttribute(
    "href",
    "https://news.example.com/story?topic=world",
  );
  await expect(page.locator(".yt-post-text script")).toHaveCount(0);
  await expect(page.locator(".yt-post-text")).toContainText(
    "<script>alert(1)</script>",
  );
  await page
    .getByRole("button", { name: `Play ${first.title}`, exact: true })
    .click();
  await expect(
    page.getByText("The downloaded video couldn't be played."),
  ).toBeVisible();
  await expect(page.locator("iframe")).toHaveCount(0);
  await page
    .getByRole("button", { name: "Play from YouTube", exact: true })
    .click();
  await expect(page.locator("iframe")).toHaveCount(1);
});

test("raw-only source references open their original and processed references retain a separate original link", async ({
  page,
  context,
}) => {
  const state = await fixture(page);
  const raw = {
    ...first.references[0],
    reader_url: "",
    title: "A newly collected source post",
  };
  state.data = [{ ...first, references: [raw, first.references[1]] }];
  await context.route("https://x.com/reporter/status/123", (route) =>
    route.fulfill({
      contentType: "text/html",
      body: "<p>Original source fixture</p>",
    }),
  );
  await page.goto(`/?view=youtube&feed=linked&youtube_item=${first.id}`);
  const references = page.getByRole("region", {
    name: "Linked from collected posts",
  });
  const rawLink = references.getByRole("link", {
    name: "X A newly collected source post",
    exact: true,
  });
  await expect(rawLink).toHaveAttribute("href", raw.url);
  await expect(rawLink).toHaveAttribute("target", "_blank");
  const originalPromise = page.waitForEvent("popup");
  await rawLink.click();
  const original = await originalPromise;
  await expect(original).toHaveURL(raw.url);
  await original.close();
  expect(
    state.requests.some(
      (url) =>
        url.pathname.endsWith("/posts/detail") &&
        url.searchParams.get("id") === raw.post_id,
    ),
  ).toBe(false);
  await expect(
    references.getByRole("link", {
      name: "Original comment: reader",
      exact: true,
    }),
  ).toHaveAttribute("href", first.references[1].reference_url);
  await references
    .getByRole("link", {
      name: "lobste.rs Urban design worth watching",
      exact: true,
    })
    .click();
  await expect(
    page.getByRole("main", { name: "Article reader" }),
  ).toBeVisible();
  await page.goBack();
  await expect(references).toBeVisible();
  expect(new URL(page.url()).searchParams.get("feed")).toBe("linked");
});

test("channel header uses a cached icon and stable video totals while channel cards omit rankings", async ({
  page,
}) => {
  await fixture(page);
  await page.goto("/?view=youtube&channel=channel4");
  const header = page.locator(".topbar");
  await expect(
    header.getByRole("heading", { name: "Channel 4 News" }),
  ).toBeVisible();
  await expect(header.locator("img")).toHaveAttribute(
    "src",
    /assets\/channel-icon.png/,
  );
  await expect(header).toContainText("26K");
  await expect(header).toContainText("7");
  await expect(page.locator(".yt-rank")).toHaveCount(0);
  await expect(page.locator(".yt-card h3").first()).toHaveCSS(
    "font-size",
    "16px",
  );
  await expect(page.locator(".yt-card h3").first()).toHaveCSS(
    "font-weight",
    "700",
  );
  await expect(page.locator(".yt-short h3").first()).toHaveCSS(
    "font-size",
    "16px",
  );
  await page.getByRole("button", { name: "Posts", exact: true }).click();
  await expect(page.locator(".yt-card")).toHaveCount(1);
  await expect(header).toContainText("26K");
  await expect(header).toContainText("7");
  const style = await header.evaluate((element) => ({
    position: getComputedStyle(element).position,
    blur: getComputedStyle(element).backdropFilter,
  }));
  expect(style.position).toBe("sticky");
  expect(style.blur).toContain("blur");
  await header.getByRole("button", { name: "Back to YouTube" }).click();
  expect(new URL(page.url()).searchParams.has("channel")).toBe(false);
});

test("News and Hyped headings choose default feeds and tabs retain independent URL state", async ({
  page,
}) => {
  await fixture(page);
  await page.goto("/?view=youtube");
  const nav = page.getByRole("navigation", { name: "Main navigation" });
  await expect(nav.locator('[aria-current="page"]')).toHaveCount(1);
  await nav.getByRole("button", { name: "News", exact: true }).click();
  expect(new URL(page.url()).searchParams.get("feed")).toBe(news);
  const topics = page.getByRole("group", { name: "News topics" });
  await expect(
    topics.getByRole("button", { name: "Top stories" }),
  ).toHaveAttribute("aria-pressed", "true");
  await topics.getByRole("button", { name: "Business" }).click();
  expect(new URL(page.url()).searchParams.get("feed")).toBe(`${news}/business`);
  await page.goBack();
  await expect(
    topics.getByRole("button", { name: "Top stories" }),
  ).toHaveAttribute("aria-pressed", "true");
  await nav.getByRole("button", { name: "Hyped", exact: true }).click();
  expect(new URL(page.url()).searchParams.get("feed")).toBe(hype);
  await expect(page.locator(".yt-rank")).toHaveText("#1");
  const countries = page.getByRole("group", { name: "Hyped countries" });
  await expect(
    countries.getByRole("button", { name: "In UK" }).locator("svg"),
  ).toBeVisible();
  await countries.getByRole("button", { name: "In USA" }).click();
  expect(new URL(page.url()).searchParams.get("feed")).toBe(usaHype);
  await page.reload();
  await expect(
    countries.getByRole("button", { name: "In USA" }),
  ).toHaveAttribute("aria-pressed", "true");
});

test("nested sections collapse independently without changing the selected feed", async ({
  page,
}) => {
  await fixture(page);
  await page.goto("/?view=youtube&channel=channel4");
  const nav = page.getByRole("navigation", { name: "Main navigation" });
  const location = page.url();
  await nav
    .getByRole("button", { name: "Channel Feeds", exact: true })
    .press("Enter");
  await expect(page.locator("#youtube-channels")).toBeHidden();
  await expect(page.locator("#youtube-news")).toBeVisible();
  await expect(page).toHaveURL(location);
  await nav
    .getByRole("button", { name: "Expand YouTube Channel Feeds" })
    .press("Space");
  await expect(page.locator("#youtube-channels")).toBeVisible();
  await nav.getByRole("button", { name: "Collapse YouTube News" }).click();
  await expect(page.locator("#youtube-news")).toBeHidden();
  await expect(page.locator("#youtube-channels")).toBeVisible();
});

test("references show post and comment evidence with exact destinations", async ({
  page,
}) => {
  await fixture(page);
  await page.goto(`/?view=youtube&feed=linked&youtube_item=${first.id}`);
  const region = page.getByRole("region", {
    name: "Linked from collected posts",
  });
  await expect(
    region.getByText("Post link · reporter", { exact: true }),
  ).toBeVisible();
  await expect(
    region.getByText("Comment mention · reader", { exact: true }),
  ).toBeVisible();
  await expect(
    region.getByText("This section explains the design at 45 seconds."),
  ).toBeVisible();
  await expect(
    region.getByRole("link", { name: "Original comment: reader", exact: true }),
  ).toHaveAttribute("href", "https://lobste.rs/s/video#comment-one");
  await expect(
    region
      .locator(".yt-reference-row")
      .nth(1)
      .getByRole("link", { name: "Matched video link" }),
  ).toHaveAttribute("href", "https://youtu.be/dQw4w9WgXcQ?t=45");
  await expect(region.getByText("2 references", { exact: true })).toBeVisible();
  await page.setViewportSize({ width: 390, height: 844 });
  await expect(
    region.getByRole("link", { name: "Original comment: reader", exact: true }),
  ).toBeVisible();
  expect(
    await page.evaluate(
      () => document.documentElement.scrollWidth <= innerWidth,
    ),
  ).toBe(true);
});

test("linked videos sort across pages and retain order through navigation", async ({
  page,
}) => {
  const state = await fixture(page);
  state.pageSize = 2;
  state.data = [
    { ...first, title: "Middle video", observed_at: "2026-10-16T10:00:00Z" },
    {
      ...first,
      id: "video:AAAAAAAAAAA",
      video_id: "AAAAAAAAAAA",
      title: "Old popular video",
      reference_count: 150,
      observed_at: "2026-10-15T10:00:00Z",
    },
    {
      ...first,
      id: "video:BBBBBBBBBBB",
      video_id: "BBBBBBBBBBB",
      title: "Recent video",
      reference_count: 1,
      observed_at: "2026-10-17T10:00:00Z",
    },
  ];
  await page.goto("/?view=youtube&feed=linked&format=video");
  const sort = page.getByRole("combobox", { name: "Order linked videos" });
  const titles = page.locator(".yt-card h3");
  await expect(sort).toHaveValue("newest");
  await expect(titles.first()).toHaveText("Recent video");
  await sort.selectOption("most-linked");
  await expect(titles.first()).toHaveText("Old popular video");
  await expect(page).toHaveURL(/sort=most-linked/);
  await expect
    .poll(() =>
      state.requests.some(
        (url) =>
          url.searchParams.get("sort") === "most-linked" &&
          url.searchParams.get("cursor") === "2",
      ),
    )
    .toBe(true);
  await expect(titles).toHaveText([
    "Old popular video",
    "Middle video",
    "Recent video",
  ]);
  await page
    .getByRole("link", { name: "Old popular video", exact: true })
    .click();
  await page.getByRole("button", { name: "Back to from your feeds" }).click();
  await expect(sort).toHaveValue("most-linked");
  await sort.selectOption("oldest");
  await expect(titles.first()).toHaveText("Old popular video");
  await page.reload();
  await expect(sort).toHaveValue("oldest");
  await sort.selectOption("newest");
  await expect(titles.first()).toHaveText("Recent video");
  await expect(page).toHaveURL(/format=video/);
  await page.setViewportSize({ width: 390, height: 844 });
  await expect(sort).toBeVisible();
  expect(
    await page.evaluate(
      () => document.documentElement.scrollWidth <= window.innerWidth,
    ),
  ).toBe(true);
});

test("All loads videos before Shorts in independent manual batches of 500", async ({
  page,
}) => {
  const state = await recommendationsFixture(page);
  function recommended(index: number, kind: "video" | "short") {
    const value = item(
      `${kind === "video" ? "V" : "S"}${String(index).padStart(10, "0")}`,
      `${kind} recommendation ${index}`,
      kind,
    );
    value.discoveries = [
      {
        ...value.discoveries[0],
        feed_url: home,
        feed_name: "Recommendations",
        feed_kind: "home",
        shelf: kind === "short" ? "Shorts" : "",
      },
    ];
    return value;
  }
  state.data = [
    ...Array.from({ length: 501 }, (_, i) => recommended(i, "short")),
    ...Array.from({ length: 1001 }, (_, i) => recommended(i, "video")),
  ];
  await page.goto(`/?view=youtube&feed=${encodeURIComponent(home)}`);
  await expect(page.locator(".yt-card.yt-video")).toHaveCount(500);
  await expect(page.locator(".yt-card.yt-short")).toHaveCount(500);
  await expect(page.locator(".yt-shelf").first()).toHaveClass(/yt-shelf-video/);
  await page
    .getByRole("button", { name: "Show more Shorts", exact: true })
    .scrollIntoViewIfNeeded();
  await page.waitForTimeout(200);
  expect(
    state.requests.filter(
      (u) => u.pathname.endsWith("/youtube") && u.searchParams.has("cursor"),
    ),
  ).toHaveLength(0);
  await page
    .getByRole("button", { name: "Show more videos", exact: true })
    .click();
  await expect(page.locator(".yt-card.yt-video")).toHaveCount(1000);
  await expect(page.locator(".yt-card.yt-short")).toHaveCount(500);
  await page
    .getByRole("button", { name: "Show more Shorts", exact: true })
    .click();
  await expect(page.locator(".yt-card.yt-short")).toHaveCount(501);
  expect(
    state.requests
      .filter(
        (u) => u.pathname.endsWith("/youtube") && u.searchParams.has("cursor"),
      )
      .every((u) => u.searchParams.get("limit") === "500"),
  ).toBe(true);
});

for (const width of [1440, 390]) {
  test(`recommended channels page, filter and preserve detail context at ${width}px`, async ({
    page,
  }, testInfo) => {
    await page.setViewportSize({ width, height: 700 });
    const state = await recommendationsFixture(page);
    state.channelPageSize = 4;
    // Use two full pages. A wide viewport can prefetch a third page before
    // the assertion observes the second one.
    state.data = Array.from({ length: 24 }, (_, i) => {
      const channel = Math.floor(i / 3);
      const value = item(
        `C${String(i).padStart(10, "0")}`,
        `Recommended video ${i}`,
      );
      value.channel = {
        id: `UCgroup${channel}`,
        name: `Recommended channel ${channel}`,
        url: `https://www.youtube.com/channel/UCgroup${channel}`,
      };
      value.discoveries = [
        {
          ...value.discoveries[0],
          feed_url: home,
          feed_name: "Recommendations",
          feed_kind: "home",
          shelf: "",
        },
      ];
      return value;
    });
    state.sources = {
      ...state.sources,
      channels: [0, 1].map((i) => ({
        id: `UCgroup${i}`,
        name: `Recommended channel ${i}`,
        url: `https://www.youtube.com/channel/UCgroup${i}`,
        count: 3,
        avatar_url: null,
        reported_video_count: null,
        reported_video_count_text: null,
      })),
    };
    await page.goto(
      `/?view=youtube&feed=${encodeURIComponent(home)}&format=channels`,
    );
    await expect(page.locator(".yt-channel-group")).toHaveCount(4);
    await expect(
      page.locator(".yt-channel-group").first().locator(".yt-channel-example"),
    ).toHaveCount(3);
    await noOverflow(page);
    await page.screenshot({
      path: testInfo.outputPath(`recommended-channels-${width}.png`),
      fullPage: true,
    });
    await page.evaluate(() => window.scrollTo(0, document.body.scrollHeight));
    await expect(page.locator(".yt-channel-group")).toHaveCount(8);
    expect(
      state.requests
        .filter(
          (u) =>
            u.pathname.endsWith("/youtube/channels") &&
            u.searchParams.has("cursor"),
        )
        .map((u) => u.searchParams.get("cursor")),
    ).toEqual(["4"]);
    await expect(
      page.getByRole("button", { name: "More channels", exact: true }),
    ).toHaveCount(0);
    await page
      .getByRole("checkbox", { name: "Configured channels only" })
      .check();
    await expect(page.locator(".yt-channel-group")).toHaveCount(2);
    expect(new URL(page.url()).searchParams.get("channel_scope")).toBe(
      "configured",
    );
    await page.getByRole("link", { name: /Recommended video 0/ }).click();
    await expect(
      page.getByRole("heading", { name: "How it found you" }),
    ).toBeVisible();
    await page.goBack();
    await expect(page.locator(".yt-channel-group")).toHaveCount(2);
    await expect(
      page.getByRole("checkbox", { name: "Configured channels only" }),
    ).toBeChecked();
    expect(new URL(page.url()).searchParams.get("format")).toBe("channels");
    await noOverflow(page);
  });
}

test("empty configured-only recommendations explain the filter", async ({
  page,
}) => {
  const state = await recommendationsFixture(page);
  state.sources = { ...state.sources, channels: [] };
  await page.goto(
    `/?view=youtube&feed=${encodeURIComponent(home)}&channel_scope=configured`,
  );
  await expect(
    page.getByRole("heading", { name: "No matching discoveries", exact: true }),
  ).toBeVisible();
  await expect(
    page.getByText(
      "Turn off Configured channels only to see recommendations from other channels.",
    ),
  ).toBeVisible();
  await page
    .getByRole("checkbox", { name: "Configured channels only" })
    .uncheck();
  await expect(page.locator(".yt-card")).toHaveCount(4);
});
