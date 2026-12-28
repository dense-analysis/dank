import { afterEach, describe, expect, it, vi } from "vitest";
import { refreshJob } from "./api.fixture";
import {
  fetchRefreshJobs,
  type RefreshJob,
  type RefreshScope,
  refreshContext,
  refreshDestination,
  refreshNoticeExpired,
  refreshScopeKey,
  startRefresh,
} from "./refresh";

const job: RefreshJob = refreshJob({
  id: "one",
  scope: { kind: "reddit", community: "LocalLLaMA" },
  label: "r/LocalLLaMA",
  status: "queued",
  message: "Waiting to collect",
  created_at: "2026-10-22T10:00:00Z",
  finished_at: null,
  posts_saved: 0,
});

afterEach(() => vi.unstubAllGlobals());

it("expires only successful refreshes after an hour", () => {
  const finished_at = "2026-10-22T10:01:00Z";
  const done = refreshJob({ status: "completed", finished_at });
  const expiry = Date.parse("2026-10-22T11:01:00Z");
  expect(refreshNoticeExpired(done, expiry - 1)).toBe(false);
  expect(refreshNoticeExpired(done, expiry)).toBe(true);
  expect(refreshNoticeExpired(job, expiry)).toBe(false);

  for (const status of ["partial", "failed", "interrupted"] as const) {
    expect(refreshNoticeExpired({ ...done, status }, expiry)).toBe(false);
  }
});

describe("contextual collection scope", () => {
  it.each([
    ["", { kind: "all" }],
    ["platform=reddit", { kind: "all", platforms: ["reddit"] }],
    [
      "platform=youtube&platform=stories&platform=reddit",
      { kind: "all", platforms: ["reddit", "rss", "youtube"] },
    ],
    [
      "platform=reddit&domain=reddit.com&tag=news&q=llama",
      {
        kind: "all",
        platforms: ["reddit"],
        domains: ["reddit.com"],
        tags: ["news"],
      },
    ],
    [
      "platform=youtube&youtube_item=video%3AdQw4w9WgXcQ",
      { kind: "post", domain: "youtube.com", post_id: "video:dQw4w9WgXcQ" },
    ],
    [
      "view=stories&domain=example.com",
      { kind: "rss", domains: ["example.com"] },
    ],
    ["view=reddit", { kind: "reddit" }],
    [
      "view=reddit&community=LocalLLaMA",
      { kind: "reddit", community: "LocalLLaMA" },
    ],
    ["view=x&account=%40Reporter", { kind: "x", account: "reporter" }],
    ["view=x&x_feed=for_you", { kind: "x", feed_id: "for_you" }],
    [
      "view=x&x_feed=for_you&x_tab=authors&account=alice",
      { kind: "x", feed_id: "for_you" },
    ],
    ["view=hacker_news&hn_filter=top10", { kind: "hacker_news" }],
    ["view=youtube", { kind: "youtube" }],
    [
      "view=youtube&youtube_view=playlists&q=music",
      { kind: "youtube", feed_id: "playlists" },
    ],
    [
      "view=youtube&youtube_view=playlists&youtube_playlist=PLone",
      { kind: "youtube", playlist_id: "PLone" },
    ],
    ["view=youtube&channel=UC123", { kind: "youtube", channel_id: "UC123" }],
    [
      "view=youtube&feed=https%3A%2F%2Fwww.youtube.com%2Ffeed%2Fhype",
      { kind: "youtube", feed_id: "https://www.youtube.com/feed/hype" },
    ],
    [
      "view=youtube&channel=UC123&youtube_item=video%3AdQw4w9WgXcQ",
      { kind: "post", domain: "youtube.com", post_id: "video:dQw4w9WgXcQ" },
    ],
    [
      "view=reddit&community=LocalLLaMA&article=abc&article_source=reddit.com&tag=tech",
      { kind: "post", domain: "reddit.com", post_id: "abc" },
    ],
    [
      "domain=b.com&domain=a.com&tag=tech&tag=news",
      { kind: "all", domains: ["a.com", "b.com"], tags: ["news", "tech"] },
    ],
  ])("maps %s to the narrow collection context", (url, scope) => {
    expect(refreshContext(new URLSearchParams(url))?.scope).toEqual(scope);
  });

  it("does not turn display filters into collection limits", () => {
    expect(
      refreshContext(
        new URLSearchParams(
          "view=reddit&community=LocalLLaMA&q=embeddings&author=Ada&after=2026-10-01&before=2026-10-22&flair=News&sort=oldest&unread=1",
        ),
      )?.scope,
    ).toEqual({ kind: "reddit", community: "LocalLLaMA" });
  });

  it("refreshes recommendations independently of saved format and search filters", () => {
    expect(
      refreshContext(
        new URLSearchParams({
          view: "youtube",
          feed: "https://www.youtube.com/",
          format: "short",
          q: "science",
        }),
      ),
    ).toEqual({
      scope: { kind: "youtube", feed_id: "https://www.youtube.com/" },
      label: "YouTube recommendations",
      disabled: undefined,
    });
  });

  it("explains unavailable derived feeds without collecting every source", () => {
    expect(
      refreshContext(new URLSearchParams("view=youtube&feed=linked")),
    ).toMatchObject({
      scope: { kind: "youtube", feed_id: "linked" },
      disabled: "Refresh the original sources to update linked videos",
    });
    expect(
      refreshContext(
        new URLSearchParams("view=youtube&youtube_item=post%3AUgkx123"),
      ),
    ).toMatchObject({
      scope: { kind: "post", domain: "youtube.com", post_id: "post:Ugkx123" },
      disabled: expect.stringContaining("community posts cannot be refreshed"),
    });
    expect(
      refreshContext(
        new URLSearchParams(
          "article=post%3AUgkx123&article_source=youtube.com",
        ),
      )?.disabled,
    ).toContain("community posts cannot be refreshed");
    expect(
      refreshContext(new URLSearchParams("youtube_item=post%3AUgkx123"))
        ?.disabled,
    ).toContain("community posts cannot be refreshed");
    expect(refreshContext(new URLSearchParams("view=settings"))).toBeNull();
    expect(refreshContext(new URLSearchParams("view=sources"))).toBeNull();
  });

  it("matches normalized server scopes for duplicate prevention", () => {
    expect(
      refreshScopeKey({ kind: "all", platforms: ["youtube", "reddit"] }),
    ).toBe(refreshScopeKey({ kind: "all", platforms: ["reddit", "youtube"] }));
    expect(refreshScopeKey({ kind: "all", platforms: ["reddit"] })).not.toBe(
      refreshScopeKey({ kind: "all", platforms: ["youtube"] }),
    );
    expect(
      refreshScopeKey({
        kind: "reddit",
        community: "LocalLLaMA",
        tags: ["b", "a"],
      }),
    ).toBe(
      refreshScopeKey({
        kind: "reddit",
        community: "localllama",
        tags: ["a", "b"],
        domains: [],
      }),
    );
  });
});

describe("refresh API boundary", () => {
  it("starts only the selected scope using a JSON POST", async () => {
    const fetcher = vi
      .fn()
      .mockResolvedValue(
        new Response(JSON.stringify({ job }), { status: 202 }),
      );
    vi.stubGlobal("fetch", fetcher);
    expect(await startRefresh(job.scope)).toEqual(job);
    expect(fetcher).toHaveBeenCalledWith(
      "/api/reader/refresh",
      expect.objectContaining({
        method: "POST",
        body: JSON.stringify({ scope: job.scope }),
      }),
    );
    expect(fetcher.mock.calls[0][1].headers.get("Content-Type")).toBe(
      "application/json",
    );
  });

  it("retains meaningful server rejection details", async () => {
    vi.stubGlobal(
      "fetch",
      vi.fn().mockResolvedValue(
        new Response(
          JSON.stringify({
            error:
              "The refresh queue is full. Try again after a collection finishes.",
          }),
          { status: 409 },
        ),
      ),
    );
    await expect(startRefresh({ kind: "all" })).rejects.toThrow(
      "The refresh queue is full",
    );
  });

  it("reads the job history", async () => {
    vi.stubGlobal(
      "fetch",
      vi.fn().mockResolvedValue(new Response(JSON.stringify({ jobs: [job] }))),
    );
    await expect(fetchRefreshJobs()).resolves.toEqual([job]);
  });
});

describe("refresh result destinations", () => {
  it.each<[RefreshScope, string]>([
    [{ kind: "all" }, ""],
    [
      {
        kind: "all",
        platforms: ["rss", "reddit"],
        domains: ["example.com"],
        tags: ["news"],
      },
      "platform=stories&platform=reddit&domain=example.com&tag=news",
    ],
    [
      { kind: "rss", domains: ["example.com"], tags: ["news"] },
      "view=stories&domain=example.com&tag=news",
    ],
    [
      { kind: "reddit", community: "LocalLLaMA" },
      "view=reddit&community=LocalLLaMA",
    ],
    [{ kind: "x", account: "reporter" }, "view=x&account=reporter"],
    [{ kind: "x", feed_id: "for_you" }, "view=x&x_feed=for_you"],
    [{ kind: "hacker_news" }, "view=hacker_news"],
    [{ kind: "youtube", channel_id: "UC123" }, "view=youtube&channel=UC123"],
    [
      { kind: "youtube", feed_id: "https://www.youtube.com/feed/hype" },
      "view=youtube&feed=https%3A%2F%2Fwww.youtube.com%2Ffeed%2Fhype",
    ],
    [
      { kind: "post", domain: "reddit.com", post_id: "abc" },
      "article=abc&article_source=reddit.com",
    ],
    [
      { kind: "post", domain: "youtube.com", post_id: "video:dQw4w9WgXcQ" },
      "view=youtube&youtube_item=video%3AdQw4w9WgXcQ",
    ],
  ])("opens the saved collection scope %j", (scope, expected) => {
    expect(refreshDestination(scope).toString()).toBe(expected);
  });
});

it.each(["sources", "external"] as const)(
  "keeps the %s blog refresh scoped and returns to its view",
  (blogFeed) => {
    const params = new URLSearchParams({
      view: "stories",
      blog_feed: blogFeed,
    });
    const scope: RefreshScope = { kind: "rss", blog_feed: blogFeed };
    expect(refreshContext(params)?.scope).toEqual(scope);
    expect(refreshDestination(scope).toString()).toBe(params.toString());
    expect(refreshScopeKey(scope)).not.toBe(refreshScopeKey({ kind: "rss" }));
  },
);

it("refreshes discovery feeds when external articles are filtered to a publisher", () => {
  expect(
    refreshContext(
      new URLSearchParams(
        "view=stories&blog_feed=external&domain=unfollowed.test&tag=tech",
      ),
    )?.scope,
  ).toEqual({ kind: "rss", blog_feed: "external" });
});

it("refreshes the recommendation feed when inspecting one recommended channel", () => {
  const context = refreshContext(
    new URLSearchParams({
      view: "youtube",
      feed: "https://www.youtube.com/",
      channel: "UCexample",
      format: "video",
    }),
  );
  expect(context?.scope).toEqual({
    kind: "youtube",
    feed_id: "https://www.youtube.com/",
  });
});

it("returns playlist refreshes to their collection and keeps scopes distinct", () => {
  const scope: RefreshScope = { kind: "youtube", playlist_id: "PLone" };
  expect(refreshDestination(scope).toString()).toBe(
    "view=youtube&youtube_view=playlists&youtube_playlist=PLone",
  );
  expect(
    refreshDestination({ kind: "youtube", feed_id: "playlists" }).toString(),
  ).toBe("view=youtube&youtube_view=playlists");
  expect(refreshScopeKey(scope)).not.toBe(
    refreshScopeKey({ ...scope, playlist_id: "PLtwo" }),
  );
});
