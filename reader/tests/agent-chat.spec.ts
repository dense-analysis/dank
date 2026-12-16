import { expect, test } from "@playwright/test";
import { apiPath, fulfillEmpty } from "./apiMock";

for (const width of [390, 1280]) {
  test(`ask a question, follow up and reopen the chat at ${width}px`, async ({
    page,
  }) => {
    await page.setViewportSize({ width, height: 850 });
    const requests: { messages: { role: string; content: string }[] }[] = [];
    await page.route("**/api/reader/**", async (route) => {
      if (apiPath(route) === "/api/reader/agent/chat") {
        requests.push(route.request().postDataJSON());
        await route.fulfill({ status: 202, json: { id: "fixture" } });
      } else if (apiPath(route).endsWith("/events")) {
        const update = {
          status: "completed",
          message: "",
          markdown: "## Observatory",
          html: '<h2>Observatory</h2><p>First light. <a href="https://science.example/first-light">Report</a><img src="https://science.example/private.png"></p>',
        };
        await route.fulfill({
          contentType: "text/event-stream",
          body: `data: ${JSON.stringify(update)}\n\n`,
        });
      } else if (apiPath(route) === "/api/reader/agent/briefing") {
        await route.fulfill({
          json: {
            briefing: {
              window_start: "2026-11-24T00:00:00Z",
              window_end: "2026-11-25T00:00:00Z",
              markdown: "A scheduled summary.",
              html: "<p>A scheduled summary.</p>",
            },
          },
        });
      } else {
        await fulfillEmpty(route);
      }
    });
    await page.goto("/");
    if (width < 761)
      await page.getByRole("button", { name: "Open navigation" }).click();
    await page.getByRole("button", { name: "Ask DANK", exact: true }).click();
    await expect(page).toHaveURL(/view=chat/);
    await page.getByText("Latest briefing", { exact: false }).first().click();
    await expect(page.getByText("A scheduled summary.")).toBeVisible();
    await page.getByRole("button", { name: "Daily briefing" }).click();
    await expect(
      page.getByRole("heading", { name: "Observatory" }),
    ).toBeVisible();
    await expect(page.getByRole("link", { name: "Report" })).toHaveAttribute(
      "href",
      "https://science.example/first-light",
    );
    await expect(page.locator(".chat-answer img")).toHaveCount(0);
    await page.getByLabel("Your question").fill("Which telescope?");
    await page.getByRole("button", { name: "Send", exact: true }).click();
    await expect(
      page.getByRole("heading", { name: "Observatory" }),
    ).toHaveCount(2);
    expect(requests[1].messages.map((m) => m.role)).toEqual([
      "user",
      "assistant",
      "user",
    ]);
    await page.reload();
    await expect(page.getByText("Which telescope?")).toBeVisible();
    await page.getByRole("button", { name: "New chat" }).click();
    await expect(
      page.getByRole("heading", { name: "Observatory" }),
    ).toHaveCount(0);
    expect(
      await page.evaluate(() => document.documentElement.scrollWidth),
    ).toBeLessThanOrEqual(width);
  });
}

test("provider failure preserves the question and supports retry", async ({
  page,
}) => {
  let failing = true;
  await page.route("**/api/reader/**", async (route) => {
    if (apiPath(route) === "/api/reader/agent/chat")
      return route.fulfill({ status: 202, json: { id: "fixture" } });
    if (!apiPath(route).endsWith("/events")) return fulfillEmpty(route);
    const update = failing
      ? {
          status: "failed",
          message: "The model is unavailable.",
          markdown: "",
          html: "",
        }
      : {
          status: "completed",
          message: "",
          markdown: "Back online.",
          html: "<p>Back online.</p>",
        };
    return route.fulfill({
      contentType: "text/event-stream",
      body: `data: ${JSON.stringify(update)}\n\n`,
    });
  });
  await page.goto("/?view=chat");
  await page.getByLabel("Your question").fill("Any news?");
  await page.getByRole("button", { name: "Send", exact: true }).click();
  await expect(page.getByRole("alert")).toContainText("model is unavailable");
  await expect(page.getByLabel("Your question")).toHaveValue("Any news?");
  failing = false;
  await page.getByLabel("Your question").press("Enter");
  await expect(page.getByText("Back online.")).toBeVisible();
});

test("an attached image is sent as a small JPEG", async ({ page }) => {
  let encoded = "";
  await page.route("**/api/reader/**", async (route) => {
    if (apiPath(route) === "/api/reader/agent/chat") {
      encoded = route.request().postDataJSON().image_base64;
      return route.fulfill({ status: 202, json: { id: "fixture" } });
    }

    if (apiPath(route).endsWith("/events")) {
      const update = {
        status: "completed",
        message: "",
        markdown: "An image.",
        html: "<p>An image.</p>",
      };
      return route.fulfill({
        contentType: "text/event-stream",
        body: `data: ${JSON.stringify(update)}\n\n`,
      });
    }

    return fulfillEmpty(route);
  });
  await page.goto("/?view=chat");
  const png = await page.evaluate(() => {
    const canvas = document.createElement("canvas");
    canvas.width = 2000;
    canvas.height = 1000;
    return canvas.toDataURL().split(",")[1];
  });
  await page.locator('input[type="file"]').setInputFiles({
    name: "sky.png",
    mimeType: "image/png",
    buffer: Buffer.from(png, "base64"),
  });
  await expect(
    page.getByRole("button", { name: "Remove sky.png" }),
  ).toBeVisible();
  await page.getByLabel("Your question").fill("What is in the picture?");
  await page.getByRole("button", { name: "Send", exact: true }).click();
  await expect(page.getByText("An image.")).toBeVisible();
  const dimensions = await page.evaluate(async (base64) => {
    const image = new Image();
    image.src = `data:image/jpeg;base64,${base64}`;
    await image.decode();
    return [image.width, image.height];
  }, encoded);
  expect(dimensions).toEqual([512, 256]);
});
