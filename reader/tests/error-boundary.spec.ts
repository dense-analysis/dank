import { expect, test } from "@playwright/test";
import { apiPath, fulfillEmpty } from "./apiMock";

test("reloading after a server upgrade restores the same search", async ({
  page,
}) => {
  // What a page left open across a deploy can meet: an answer in a shape
  // its code wasn't built for.
  let stale = true;
  await page.route("**/api/reader/**", (route) =>
    stale && apiPath(route) === "/api/reader/youtube/sources"
      ? route.fulfill({ json: {} })
      : fulfillEmpty(route),
  );
  await page.goto("/?q=upgrade");

  const alert = page.getByRole("alert").filter({
    hasText: "The reader hit a problem",
  });
  await expect(alert).toBeVisible();
  stale = false;
  await alert.getByRole("button", { name: "Reload" }).click();
  await expect(
    page.getByRole("heading", { name: "No stories found" }),
  ).toBeVisible();
  await expect(page).toHaveURL(/\bq=upgrade\b/);
});
