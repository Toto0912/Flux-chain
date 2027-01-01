// The Go/MySQL tests cover row locking, conflict detection and replay. Here we
// check which values the production editor actually sends to those handlers.
const assert = require("node:assert/strict");
const { once } = require("node:events");
const { chromium } = require("playwright");
const start = require("./segmented-topology.cjs");

async function check(browser, origin, timezoneId) {
    const context = await browser.newContext({ locale: "zh-CN", timezoneId, viewport: { width: 1230, height: 980 }, reducedMotion: "reduce" });
    const page = await context.newPage();
    page.setDefaultTimeout(8000);
    const errors = [], updates = [], retries = [];
    page.on("pageerror", e => errors.push(e.message));
    const stamp = Date.parse("2031-06-07T00:17:08.371+08:00");
    const next = Date.parse("2031-06-08T23:59:59.999+08:00");
    const limits = { num: 8, flow: 20, inFlow: 0, outFlow: 0, flowResetTime: 31, expTime: stamp, status: 1 };
    const user = { ...limits, id: 2, user: "CaseA", roleId: 1, updatedTime: 1001 };
    const grant = { ...limits, id: 12, userId: 2, tunnelId: 9, tunnelName: "深圳入口", tunnelFlow: 1, speedId: null };
    let conflict = false, persist = false;
    await context.route("**/*", async route => {
        const req = route.request(), url = new URL(req.url());
        if (url.origin !== origin) return route.abort();
        if (req.resourceType() === "document") return route.fulfill({ response: await route.fetch({ url: origin + "/" }) });
        const api = url.pathname.split("/api/v1/")[1];
        if (!api) return route.continue();
        const send = (data, code = 0, msg = "") => route.fulfill({ json: { code, data, msg } });
        if (api === "user/list") return send([user]);
        if (api === "tunnel/user/list") return send([grant]);
        if (api === "tunnel/list") return send([{ id: 9, name: grant.tunnelName }]);
        if (api === "speed-limit/list") return send([{ id: 4, name: "限速 10M", tunnelId: 9 }]);
        if (api === "tunnel/user/retry-speed") {
            retries.push(req.postDataJSON());
            return send({ pending: [], synced: [43], paused: [] });
        }
        if (api === "user/update" || api === "tunnel/user/update") {
            const request = req.postDataJSON();
            updates.push([api, request]);
            if (conflict) return send(null, 409, "转发数量已变更，请刷新后重新编辑");
            if ("speedId" in request.changes) {
                Object.assign(grant, request.changes);
                return send({ pending: [43], synced: [42], paused: [], ruleNames: { 43: "待确认转发" } }, 1);
            }
            if (persist || grant.speedId) Object.assign(api === "user/update" ? user : grant, request.changes);
            return send(null);
        }
        return send(api.endsWith("/count") ? 0 : []);
    });
    const button = (root, name) => root.getByRole("button", { name, exact: true }).first();
    const dialog = page.getByRole("dialog").last();
    const open = async isGrant => {
        if (isGrant) await page.getByRole("row").filter({ hasText: grant.tunnelName }).getByRole("button").first().click();
        else await button(page, "编辑").click();
        await dialog.getByText("到期日期（北京时间）", { exact: true }).first().waitFor();
    };
    const confirm = () => button(dialog, "确定").click();
    const number = dialog.getByLabel("转发数量").first();
    async function reselect(label, key) {
        const select = dialog.getByRole("button", { name: label }).first();
        const before = await select.textContent();
        await select.click();
        const choice = page.locator('[role=option][data-key="' + key + '"]');
        await choice.waitFor();
        assert.equal(await choice.getAttribute("aria-selected"), "true");
        await choice.click();
        if (await page.locator('[data-slot="trigger"][aria-expanded="true"]').count()) {
            await page.keyboard.press("Escape");
        }
        await choice.waitFor({ state: "detached" });
        assert.equal(await select.textContent(), before);
    }
    try {
        await page.goto(origin + "/user");
        await page.getByText(user.user, { exact: true }).first().waitFor();
        for (const isGrant of [false, true]) {
            if (isGrant) await button(page, "权限").click();
            const api = isGrant ? "tunnel/user/update" : "user/update";
            const id = isGrant ? grant.id : user.id;
            for (const action of ["same", "date", "revert", "noop"]) {
                await open(isGrant);
                const day = dialog.locator("[data-type=day][contenteditable=true]").first();
                assert.equal(parseInt(await day.innerText()), 7);
                if (action === "same") await reselect(/流量重置日期/, "31");
                const before = updates.length;
                if (action === "date" || action === "revert") await day.press("ArrowUp");
                if (action === "revert") await day.press("ArrowDown");
                if (action !== "noop") await number.fill("12");
                await confirm();
                await page.getByText(isGrant ? /编辑隧道权限 -/ : "编辑用户", { exact: !isGrant }).waitFor({ state: "hidden" });
                assert.equal(updates.length, before + (action === "noop" ? 0 : 1));
                if (action === "noop") continue;
                const original = { num: 8 }, changes = { num: 12 };
                if (action === "date") {
                    original.expTime = stamp;
                    changes.expTime = next;
                }
                assert.deepEqual(updates.at(-1), [api, { id, original, changes, ...(isGrant ? { expectedUserId: user.id } : {}) }]);
            }
            if (!isGrant) {
                conflict = true;
                await open(false);
                await number.fill("13");
                await confirm();
                await page.getByText("转发数量已变更，请刷新后重新编辑").first().waitFor();
                assert.equal(await number.inputValue(), "13");
                await dialog.getByText("取消", { exact: true }).last().click();
                await page.getByText("编辑用户", { exact: true }).waitFor({ state: "hidden" });
                conflict = false;
            }
        }
        if (timezoneId === "Asia/Shanghai") {
            persist = true;
            const other = await context.newPage();
            other.setDefaultTimeout(8000);
            for (const isGrant of [false, true]) {
                const record = isGrant ? grant : user;
                for (const tab of [page, other]) {
                    await tab.goto(origin + "/user");
                    await tab.getByText(user.user, { exact: true }).first().waitFor();
                    if (isGrant) {
                        await button(tab, "权限").click();
                        await tab.getByRole("row").filter({ hasText: grant.tunnelName }).getByRole("button").first().click();
                    } else await button(tab, "编辑").click();
                    await tab.getByRole("dialog").last().getByText("到期日期（北京时间）").first().waitFor();
                }
                const newer = other.getByRole("dialog").last();
                await newer.locator("[data-type=day][contenteditable=true]").first().press("ArrowUp");
                await button(newer, "确定").click();
                await other.getByText(isGrant ? /编辑隧道权限 -/ : "编辑用户", { exact: !isGrant }).waitFor({ state: "hidden" });
                assert.equal(record.expTime, next);
                await page.bringToFront();
                await number.fill("15");
                await confirm();
                await page.getByText(isGrant ? /编辑隧道权限 -/ : "编辑用户", { exact: !isGrant }).waitFor({ state: "hidden" });
                assert.equal(record.expTime, next);
                assert.equal(record.num, 15);
            }
            await other.close();
            console.log("two tabs: user and grant renewals preserved");
        }
        await open(true);
        await dialog.getByRole("button", { name: /限速规则/ }).first().click();
        await page.locator('li[data-key="4"]').filter({ hasText: "限速 10M" }).click();
        await page.locator('li[data-key="4"]').waitFor({ state: "detached" });
        await reselect(/限速规则/, "4");
        await confirm();
        const retry = button(dialog, "重试已保存限速");
        await retry.waitFor();
        assert.deepEqual(updates.at(-1)[1], { id: grant.id, expectedUserId: user.id, original: { speedId: null }, changes: { speedId: 4 } });
        const savedLimit = grant.num;
        await number.fill("14");
        await confirm();
        await page.getByText("授权配置已保存").first().waitFor();
        assert.deepEqual(updates.at(-1)[1], { id: grant.id, expectedUserId: user.id, original: { num: savedLimit }, changes: { num: 14 } });
        const saved = updates.length;
        await confirm();
        await retry.click();
        await retry.waitFor({ state: "hidden" });
        assert.equal(updates.length, saved);
        assert.deepEqual(retries, [{ id: grant.id, expectedUserId: user.id, ruleIds: [43] }]);
        assert.deepEqual(errors, []);
        console.log(timezoneId, "OK changed fields, original timestamp, conflict, no-op, pending speed and targeted retry");
    } finally {
        await context.close();
    }
}

(async () => {
    const { server } = start();
    if (!server.listening) await once(server, "listening");
    const browser = await chromium.launch({ executablePath: process.env.CHROME_PATH });
    try {
        for (const zone of ["Asia/Shanghai", "America/Los_Angeles", "Asia/Tokyo", "UTC"]) {
            await check(browser, "http://127.0.0.1:" + server.address().port, zone);
        }
    } finally {
        await browser.close();
        server.close();
    }
})().catch(error => { console.error(error); process.exit(1); });
