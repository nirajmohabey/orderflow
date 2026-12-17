import assert from "node:assert/strict";
import { fileURLToPath } from "node:url";
import { chromium } from "playwright";

const demo = "https://orderflow-hazel.vercel.app";
const portfolio = "https://portfolio-niraj-mohabeys-projects.vercel.app";
const receiver = portfolio + "/demo-metrics.html";
const browser = await chromium.launch({ channel: "chrome" });
try {
  const context = await browser.newContext({ serviceWorkers: "block" });
  // Serve built assets on the production origin without contacting either site.
  await context.route("**/*", (route) => {
    const url = new URL(route.request().url());
    if (url.href === receiver)
      return route.fulfill({
        contentType: "text/html",
        body: `<script>window.messages = [];
          addEventListener("message", e => window.messages.push(e.data));</script>`,
      });
    if (url.origin !== demo || url.pathname.startsWith("/v1/"))
      return route.abort();
    const path = ["/", "/lakehouse"].includes(url.pathname)
      ? url.pathname.replace(/\/$/, "") + "/index.html"
      : url.pathname;
    return route.fulfill({
      path: fileURLToPath(new URL("../dist" + path, import.meta.url)),
    });
  });
  const page = await context.newPage();
  page.setDefaultTimeout(5000);
  await page.goto(demo + "/lakehouse?private=1#replay", {
    referer: portfolio + "/",
  });
  const frame = page.frame({ url: receiver });
  assert.ok(frame, "The publication page must load the demo receiver");
  assert.equal(await frame.evaluate(() => innerHeight), 1);
  const replay = page.getByText("Inspect the two-retailer regression replay");
  await replay.press("Enter");
  await page.getByText("Trace a late revision of order O2").click();
  await replay.click();
  await frame.waitForFunction(() => window.messages.length >= 3);
  const [open, ...actions] = await frame.evaluate(() => window.messages);
  assert.deepEqual(open, {
    channel: "portfolio-demo-v1",
    type: "open",
    clientId: open.clientId,
    path: "/lakehouse",
    fromPortfolio: true,
    internal: false,
  });
  assert.match(open.clientId, /^[a-f0-9-]{36}$/);
  assert.deepEqual(
    actions,
    ["replay", "late_revision"].map((action) => ({
      channel: open.channel,
      type: "action",
      action,
    })),
  );
  await page.goto(demo);
  await page.getByRole("link", { name: "Current orders" }).click();
  const workbench = page.frame({ url: receiver });
  await workbench.waitForFunction(() => window.messages.length >= 2);
  const messages = await workbench.evaluate(() => window.messages);
  assert.deepEqual(messages, [
    { ...open, path: "/", fromPortfolio: false },
    { channel: open.channel, type: "action", action: "orders" },
  ]);
  await page
    .getByRole("link", { name: "View the Databricks publication" })
    .click();
  await page.waitForURL(demo + "/lakehouse");
  const publication = page.frame({ url: receiver });
  assert.ok(publication, "The receiver must load after internal navigation");
  await publication.waitForFunction(() => window.messages.length > 0);
  assert.equal(
    await publication.evaluate(() => window.messages[0].internal),
    true,
  );
  await page.goto(demo + "/#analytics-excluded");
  assert.equal(page.frame({ url: receiver }), null);
  await page.goto(demo + "/lakehouse");
  assert.equal(page.frame({ url: receiver }), null);
  await page.evaluate(() => sessionStorage.clear());
  await page.evaluate(() =>
    localStorage.setItem("portfolio.analytics.excluded", "1"),
  );
  await page.goto(demo + "/lakehouse");
  assert.equal(page.frame({ url: receiver }), null);
  console.log("PASS publication and workbench metrics, privacy exclusion");
} finally {
  await browser.close();
}
