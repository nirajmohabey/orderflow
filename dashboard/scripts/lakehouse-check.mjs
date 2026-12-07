import assert from "node:assert/strict";
import fs from "node:fs/promises";
import { chromium } from "playwright";
import AxeBuilder from "@axe-core/playwright";

const origin = process.env.ORDERFLOW_URL ?? "http://127.0.0.1:8010";
const url = new URL(origin);
if (
  url.hostname !== "127.0.0.1" &&
  url.origin !== "https://orderflow-hazel.vercel.app"
)
  throw Error("Expected the local fixture or the public OrderFlow deployment");
const expected = JSON.parse(
  await fs.readFile(
    new URL("../public/lakehouse/acceptance.json", import.meta.url),
    "utf8",
  ),
);
const browser = await chromium.launch({ channel: "chrome" });
try {
  for (const width of [1440, 390]) {
    const context = await browser.newContext({
      viewport: { width, height: 960 },
      acceptDownloads: true,
    });
    try {
      const page = await context.newPage();
      const errors = [];
      page.on("pageerror", (e) => errors.push(e.message));
      if (url.protocol === "https:") {
        await page.goto(origin);
        await page
          .getByRole("link", { name: "View the Databricks publication" })
          .click();
      } else {
        assert.equal((await page.goto(origin + "/lakehouse")).status(), 200);
      }
      assert.equal(new URL(page.url()).pathname, "/lakehouse");
      const receiptLink = page.getByRole("link", {
        name: "Inspect the recorded receipt",
      });
      await receiptLink.waitFor();
      const receipt = await (
        await context.request.get(
          new URL(await receiptLink.getAttribute("href"), origin).href,
        )
      ).json();
      const publication = page.getByRole("region", {
        name: "Verified application publication",
      });
      assert.ok(
        (await publication.innerText()).includes(receipt.orderflow_run_id),
      );
      assert.ok(
        (await publication.innerText()).includes(receipt.databricks_run_id),
      );
      assert.match(receipt.publication_sha256, /^[0-9a-f]{64}$/);
      assert.equal(receipt.result, "SUCCESS");
      await page
        .getByText("Inspect the two-retailer regression replay")
        .click();
      await page.getByRole("heading", { name: "Published orders" }).waitFor();
      assert.match(
        await page.getByRole("row", { name: /Demo retailer/ }).innerText(),
        /\$80\.00/,
      );
      assert.match(
        await page.getByRole("row", { name: /Isolation retailer/ }).innerText(),
        /\$0\.00/,
      );
      assert.deepEqual(
        await page.locator(".counts dd").allTextContents(),
        [16, 13, 11, 2].map(String),
      );
      assert.equal(await page.getByText("Pass", { exact: true }).count(), 5);
      await page.getByText("Trace a late revision of order O2").click();
      assert.ok(
        await page
          .getByRole("link", { name: "Inspect the two arrivals" })
          .isVisible(),
      );
      const href = await page
        .getByRole("link", { name: "Open the result JSON" })
        .getAttribute("href");
      const response = await context.request.get(new URL(href, origin).href);
      assert.deepEqual(await response.json(), expected);
      assert.ok(
        await page.evaluate(
          () => document.documentElement.scrollWidth <= innerWidth,
        ),
      );
      const scan = await new AxeBuilder({ page })
        .withTags(["wcag2a", "wcag2aa", "wcag21aa"])
        .analyze();
      assert.deepEqual(
        scan.violations.map((v) => v.id),
        [],
      );
      if (url.protocol === "https:" && process.env.ORDERFLOW_RELEASE_ZIP) {
        const [file] = await Promise.all([
          page.waitForEvent("download"),
          page
            .getByRole("link", { name: "Download the OrderFlow job" })
            .click(),
        ]);
        assert.equal(file.suggestedFilename(), "OrderFlow-Databricks.zip");
        assert.deepEqual(
          await fs.readFile(await file.path()),
          await fs.readFile(process.env.ORDERFLOW_RELEASE_ZIP),
        );
      }
      if (width === 1440 && process.env.ORDERFLOW_REPORT_SCREENSHOT) {
        await page.screenshot({
          path: process.env.ORDERFLOW_REPORT_SCREENSHOT,
          fullPage: true,
        });
      }
      assert.deepEqual(errors, []);
      console.log(
        "PASS signed-out replay, source, five checks and accessibility at",
        width,
      );
    } finally {
      await context.close();
    }
  }
} finally {
  await browser.close();
}
