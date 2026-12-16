const { chromium } = require("playwright");
const assert = require("node:assert/strict");
const start = require("./segmented-topology.cjs");

(async () => {
  const { server } = start();
  const browser = await chromium.launch({ executablePath: process.env.CHROME_PATH });
  try {
    const page = await browser.newPage();
    const errors = [];
    page.on("pageerror", error => errors.push(error.message));
    page.setDefaultTimeout(8000);
    await page.route("**/node/list", route => route.fulfill({
      json: { code: 0, data: [{ id: 1, name: "node-1", ip: "192.0.2.1", serverIp: "192.0.2.1",
        portSta: 10000, portEnd: 20000, status: 1, nftEnabled: false, nftAdminState: "DRAINING", nftActiveCount: 1 }] },
    }));
    await page.goto("http://127.0.0.1:" + server.address().port + "/node");
    await page.getByText(/nft DRAINING/).first().waitFor();
    await page.getByText("编辑", { exact: true }).first().click();
    await page.getByRole("button", { name: "重试迁回" }).waitFor();
    assert.deepEqual(errors, []);
    console.log("DRAINING badge and recovery action passed");
  } finally {
    await browser.close();
    server.close();
  }
})().catch(error => { console.error(error); process.exitCode=1; });
