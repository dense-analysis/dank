import { expect, type Page, test } from "@playwright/test";
import { feedSource } from "../src/lib/api.fixture";
import { emptyResponses, fulfillEmpty } from "./apiMock";

const divider = (page: Page) =>
  page.getByRole("separator", { name: "Resize sidebar" });

async function expectWidth(page: Page, width: number) {
  await expect(divider(page)).toHaveAttribute("aria-valuenow", String(width));
  await expect(page.locator(".sidebar")).toHaveCSS("width", `${width}px`);
  await expect(page.locator(".main-shell")).toHaveCSS(
    "margin-left",
    `${width}px`,
  );
  expect(await page.evaluate(() => document.documentElement.scrollWidth)).toBe(
    page.viewportSize()?.width,
  );
}

test.beforeEach(async ({ page }) => {
  await page.route("**/api/reader/**", fulfillEmpty);
  await page.setViewportSize({ width: 1920, height: 900 });
});

test("dragging reflows the reader, remembers the width and resets on double-click", async ({
  page,
}) => {
  const name = "The Weekly Engineering Review";
  await page.route("**/api/reader/sources*", (route) =>
    route.fulfill({
      json: {
        ...emptyResponses["/api/reader/sources"],
        sources: [feedSource({ name, count: 1 })],
      },
    }),
  );
  await page.goto("/?view=stories");
  await expectWidth(page, 248);
  const label = page.locator(".collection-name").filter({ hasText: name });
  const clipped = () => label.evaluate((el) => el.scrollWidth > el.clientWidth);
  expect(await clipped()).toBe(true);
  const handle = divider(page);
  await expect(handle).toHaveCSS("cursor", "col-resize");
  const middle = 450;
  await page.mouse.move(248, middle);
  await page.mouse.down();
  await page.mouse.move(400, middle);
  await expectWidth(page, 400);
  expect(await clipped()).toBe(false);
  await page.mouse.up();
  await page.getByRole("button", { name: "Settings", exact: true }).click();
  await expectWidth(page, 400);
  await page.reload();
  await expectWidth(page, 400);

  await handle.hover();
  await page.mouse.down();
  await page.mouse.move(1100, 250);
  await expectWidth(page, 560);
  await page.keyboard.press("Escape");
  await page.mouse.up();
  await expectWidth(page, 400);

  await handle.dblclick();
  await expectWidth(page, 248);
  await page.setViewportSize({ width: 1024, height: 768 });
  await expectWidth(page, 216);
});

test("keyboard controls respect limits and the mobile drawer leaves desktop width intact", async ({
  page,
}) => {
  await page.goto("/?view=youtube");
  const handle = divider(page);
  await handle.press("Home");
  await expectWidth(page, 200);
  await handle.press("ArrowRight");
  await expectWidth(page, 216);
  await handle.press("ArrowLeft");
  await expectWidth(page, 200);
  await handle.press("End");
  await expectWidth(page, 560);

  await page.setViewportSize({ width: 800, height: 720 });
  await expectWidth(page, 260);
  await page.setViewportSize({ width: 390, height: 844 });
  await expect(handle).toBeHidden();
  await expect(page.locator(".main-shell")).toHaveCSS("margin-left", "0px");
  await page.getByRole("button", { name: "Open navigation" }).click();
  await expect(page.getByRole("dialog", { name: "Navigation" })).toBeVisible();
  await expect(handle).toBeHidden();
  await page.setViewportSize({ width: 1920, height: 900 });
  await expectWidth(page, 560);
  await handle.press("Enter");
  await page.reload();
  await expectWidth(page, 248);
});

test("resizing remains usable without local storage", async ({ page }) => {
  await page.addInitScript(() => {
    Object.defineProperty(window, "localStorage", {
      get() {
        throw new DOMException("Blocked", "SecurityError");
      },
    });
  });
  await page.goto("/");
  await expectWidth(page, 248);
  await divider(page).press("ArrowRight");
  await expectWidth(page, 264);
});
