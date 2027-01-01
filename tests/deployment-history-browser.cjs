// Serve only the production frontend. The Go/MySQL suite checks the real
// collector and permissions. Here we control page order and concurrent writes.
const assert = require("node:assert/strict");
const { once } = require("node:events");
const { chromium } = require("playwright");
const start = require("./segmented-topology.cjs");

async function check(browser, origin) {
    const page = await browser.newPage({ locale: "zh-CN", timezoneId: "America/Los_Angeles", viewport: { width: 390, height: 850 } });
    page.setDefaultTimeout(8000);
    const errors = [], writes = [], pages = [];
    page.on("pageerror", e => errors.push(e.message));
    const state = { enabled: false, revision: "first", keep: 8, intervalMinutes: 10,
        batchSize: 32, lastScanned: 0, lastReclaimed: 0, lastFailures: 0 };
    const next = { kind: "forward", id: 5, revision: 6 };
    let failSecond = true;
    await page.route("**/api/v1/**", async route => {
        const send = (data, code = 0, msg = "") => route.fulfill({ json: { code, data, msg } });
        const req = route.request();
        const path = new URL(req.url()).pathname;
        if (path.endsWith("/telegram/admin/config")) return send({ updatedTime: 1 });
        if (path.endsWith("/config/protection")) return send({ policy: { hours: 6, mib: 128 }, pending: [], total: 0 });
        if (path.endsWith("/config/deployments/status")) return send(state);
        if (path.endsWith("/config/deployments/preview")) {
            const body = req.postDataJSON();
            pages.push(body);
            if (!body.after) return send({
                counts: { operations: 37, nodes: 48, commands: 60 },
                scan: { scanned: 32, eligible: 14, eligibleNodes: 16, eligibleCommands: 18,
                    eligiblePlanAndReceiptBytes: 512, skipped: { recent: 18 }, next },
            });
            if (failSecond) return send(null, 503, "稍后重试");
            return send({ scan: { scanned: 5, eligible: 3, eligibleNodes: 5, eligibleCommands: 7,
                eligiblePlanAndReceiptBytes: 512, skipped: { recent: 2 } } });
        }
        if (path.endsWith("/config/deployments/update")) {
            const body = req.postDataJSON();
            writes.push(body);
            if (body.expectedRevision !== state.revision) return send(null, 409, "设置已变化");
            state.enabled = body.enabled;
            state.revision = "saved-" + writes.length;
            return send(null);
        }
        return route.continue();
    });
    await page.goto(origin + "/config");
    const card = page.locator("#deployment-history");
    const button = name => card.getByRole("button", { name, exact: true });
    const modal = page.getByRole("dialog");
    const approve = modal.getByText("确认启用", { exact: true });
    const summary = card.getByRole("region", { name: "回收预览" });
    await button("预览回收").waitFor();
    await card.getByText("最近一次完整遍历", { exact: true }).waitFor();
    await card.getByText("暂无记录", { exact: true }).waitFor();
    assert.deepEqual(pages, []);
    const draft = page.getByPlaceholder("请输入应用名称");
    await draft.fill("未保存的站名");

    await button("预览回收").click();
    await card.getByRole("alert").waitFor();
    assert.equal(await summary.count(), 0);
    failSecond = false;
    await button("预览回收").click();
    await summary.waitFor();
    assert.deepEqual(pages, [{}, { after: next }, {}, { after: next }]);
    const text = (await summary.innerText()).replace(/\s+/g, " ");
    for (const value of ["17 / 37", "21 / 48", "25 / 60", "1 KiB", "近期更新 20"]) assert.ok(text.includes(value), text);
    assert.ok(await card.evaluate(el => el.scrollWidth <= el.clientWidth));
    await button("收起预览").click();

    await button("启用自动回收").click();
    await modal.getByText("取消", { exact: true }).click();
    await modal.waitFor({ state: "hidden" });
    assert.deepEqual(writes, []);
    await button("启用自动回收").click();
    await approve.waitFor();
    Object.assign(state, { enabled: true, revision: "cli" });
    await approve.click();
    await modal.waitFor({ state: "hidden" });
    Object.assign(state, { lastScanned: 32, lastFullScanAt: Date.parse("2026-12-31T16:05:04Z") });
    await button("刷新部署历史状态").click();
    const time = card.locator("time");
    await time.waitFor();
    assert.equal(await time.getAttribute("datetime"), "2026-12-31T16:05:04.000Z");
    assert.equal(await time.innerText(), "2027/01/01 00:05:04（北京时间）");
    await card.getByText("最近一批核查 32 条，回收 0 条", { exact: true }).waitFor();
    assert.ok(await card.evaluate(el => el.scrollWidth <= el.clientWidth));
    assert.deepEqual(pages, [{}, { after: next }, {}, { after: next }]);
    await button("暂停自动回收").click();
    await button("启用自动回收").waitFor();
    assert.equal(await time.innerText(), "2027/01/01 00:05:04（北京时间）");
    await button("启用自动回收").click();
    await approve.click();
    await button("暂停自动回收").waitFor();
    assert.deepEqual(writes, [
        { enabled: true, expectedRevision: "first" },
        { enabled: false, expectedRevision: "cli" },
        { enabled: true, expectedRevision: "saved-2" },
    ]);
    assert.equal(await draft.inputValue(), "未保存的站名");
    assert.deepEqual(errors, []);
    console.log("PASS deployment history on mobile, full scan in Beijing time, latest batch, read-only preview, interrupted scan, totals, cancel, conflict, pause, enable, independent draft");
}

(async () => {
    const { server } = start();
    if (!server.listening) await once(server, "listening");
    const browser = await chromium.launch({ executablePath: process.env.CHROME_PATH });
    try {
        await check(browser, "http://127.0.0.1:" + server.address().port);
    } finally {
        await browser.close();
        server.close();
    }
})().catch(error => { console.error(error); process.exit(1); });
