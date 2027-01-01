// Local production bundle and synthetic /user/package replies only.
// Advance a browser clock, never the host clock or a live account.
const assert = require("node:assert/strict");
const { once } = require("node:events");
const path = require("node:path");
const { chromium } = require("playwright");
const start = require("./segmented-topology.cjs");

const ms = s => Date.parse(s + "+08:00");
const day29 = "2026-12-29T12:00:00", day30 = "2026-12-30T12:00:00";
const midday = "2026-12-30T12:30:00", last = "2026-12-30T23:59:59.999";
const limits = { num: 8, flow: 20, inFlow: 0, outFlow: 0, flowResetTime: 1, status: 1, flowUnlimited: false, numUnlimited: false };
const user = (id, at = "2027-06-30T23:59:59.999") => ({ ...limits, id, user: "会员" + id, roleId: 1, expTime: ms(at) });
const grant = (id, tunnelName, at) => ({ ...limits, id, tunnelName, tunnelId: id + 100, tunnelFlow: 1, expTime: ms(at) });
const a = grant(18, "A", "2027-01-03T23:59:59.999"), b = grant(19, "B", "2027-01-06T23:59:59.999");
const c = grant(20, "C", midday), d = grant(21, "D", last);
const renewal = { ...c, expTime: ms("2027-03-30T23:59:59.999") };
const screenshot = async (page, name) => {
    if (process.env.FC_EVIDENCE) await page.screenshot({ path: path.join(process.env.FC_EVIDENCE, "expiry-" + name + ".png") });
};

async function check(browser, timezoneId) {
    let member = user(2), grants = [], admin = false, offline = false;
    const { server } = start(0, () => ({ role_id: admin ? 0 : 1, sub: String(admin ? 1 : member.id) }));
    if (!server.listening) await once(server, "listening");
    const origin = "http://127.0.0.1:" + server.address().port;
    const context = await browser.newContext({ locale: "zh-CN", timezoneId, viewport: { width: 1300, height: 930 }, reducedMotion: "reduce" });
    context.setDefaultTimeout(8000);
    const errors = [];
    context.on("page", page => page.on("pageerror", error => errors.push(error.message)));
    const page = await context.newPage();
    await context.route("**/*", async route => {
        const req = route.request(), url = new URL(req.url());
        if (url.origin !== origin) return route.abort();
        if (req.resourceType() === "document") return route.fulfill({ response: await route.fetch({ url: origin + "/" }) });
        const api = url.pathname.split("/api/v1/")[1];
        if (!api) return route.continue();
        if (api === "user/package" && offline) return route.fulfill({ json: { code: -1, msg: "套餐暂不可用" } });
        let data = api.endsWith("/count") ? 0 : [];
        if (api === "user/package") data = { userInfo: member, tunnelPermissions: grants, statisticsFlows: [], forwards: [] };
        if (api === "user/list") data = [member];
        return route.fulfill({ json: { code: 0, data } });
    });
    const visit = async (at, items, account = user(2)) => {
        member = account;
        grants = items;
        await page.clock.setFixedTime(new Date(ms(at)));
        await page.goto(origin + (admin ? "/user" : "/dashboard"));
        const ready = admin ? member.user : items.length ? items[0].tunnelName + " ID: " + items[0].id : "总流量";
        await page.getByText(ready, { exact: true }).first().waitFor();
    };
    const label = async text => page.getByText(text, { exact: true }).first().waitFor();
    const notifications = async expected => {
        for (const text of expected) await label(text);
        const lines = (await page.locator("body").innerText()).split("\n").map(s => s.trim());
        const messages = lines.filter(s => s.startsWith('隧道"') || /^账户.*(到期|过期)/.test(s));
        assert.deepEqual(messages.sort(), expected.slice().sort(), JSON.stringify({ timezoneId, messages, expected }));
        assert(!lines.includes("0天后过期"));
    };
    const storage = () => page.evaluate(() => Object.fromEntries(Object.entries(localStorage).filter(([key]) => key.startsWith("fluxchain-expiry:"))));
    const show = () => page.evaluate(() => {
        delete document.hidden;
        document.dispatchEvent(new Event("visibilitychange"));
        window.dispatchEvent(new Event("focus"));
    });
    const hide = () => page.evaluate(() => {
        Object.defineProperty(document, "hidden", { configurable: true, value: true });
        document.dispatchEvent(new Event("visibilitychange"));
    });
    const logout = async () => {
        await page.locator("header").getByText("只读验收", { exact: true }).click();
        await page.getByText("退出登录", { exact: true }).last().click();
        await page.waitForURL(origin + "/");
    };
    try {
        await visit(day29, [c, d], user(2, midday));
        await label("明天 12:30 到期");
        await label("明天 23:59 到期");
        await notifications(['隧道"C"明天 12:30 到期（北京时间）', '隧道"D"明天 23:59 到期（北京时间）', "账户明天 12:30 到期（北京时间），请及时续费"]);
        await visit(day30, [c, d], user(2, midday));
        await label("今天 12:30 到期");
        await label("今天 23:59 到期");
        await notifications(['隧道"C"今天 12:30 到期（北京时间）', '隧道"D"今天 23:59 到期（北京时间）', "账户今天 12:30 到期（北京时间），请及时续费"]);
        if (timezoneId === "Asia/Shanghai") await screenshot(page, "today");
        await visit(day30, [c, d], user(2, midday));
        await notifications([]);
        await visit(midday, [c, d], user(2, midday));
        await label("已过期");
        await notifications(['隧道"C"已过期', "账户已过期，请立即续费"]);
        await visit(last, [c, d], user(2, midday));
        await notifications(['隧道"D"已过期']);
        await visit("2026-12-31T00:01:00", [c, d], user(2, midday));
        await notifications([]);
        admin = true;
        for (const [when, expected] of [[day29, "明天 12:30 到期"], [day30, "今天 12:30 到期"], [midday, "已过期"]]) {
            await visit(when, [], user(2, midday));
            await label(expected);
        }
        admin = false;
        console.log(timezoneId, "OK Beijing yesterday/today, midday and end-of-day cutoff, badges and stage deduplication");
        if (timezoneId !== "Asia/Shanghai") return;

        await visit(day29, [a, b]);
        await label("8天后过期");
        await notifications(['隧道"A"5天后过期']);
        await visit(day30, [a, b]);
        await notifications(['隧道"B"7天后过期']);
        await visit(day30, [b, a]);
        await notifications([]);
        await visit(day30, [a, { ...b, expTime: renewal.expTime }]);
        await notifications([]);
        await visit(day30, [a]);
        await notifications([]);
        const reassigned = { ...a, id: 43 };
        await visit(day30, [reassigned]);
        await notifications(['隧道"A"4天后过期']);
        await visit(day30, [reassigned]);
        await notifications([]);
        assert.deepEqual(Object.keys(JSON.parse((await storage())["fluxchain-expiry:2"])), ["grant:43"]);
        console.log("OK A Jan 3, B Jan 6: Dec 29 A alone, Dec 30 B alone, reorder, renewal, deletion and reassignment");
        await visit(day30, [a], user(3, midday));
        await notifications(['隧道"A"4天后过期', "账户今天 12:30 到期（北京时间），请及时续费"]);
        await logout();
        await visit(day30, [a], user(4, midday));
        await notifications(['隧道"A"4天后过期', "账户今天 12:30 到期（北京时间），请及时续费"]);
        await logout();
        await visit(day30, [a], user(3, midday));
        await notifications([]);
        console.log("OK logout and account isolation, including identical expiration times");
        await visit(day30, [c]);
        await notifications(['隧道"C"今天 12:30 到期（北京时间）']);
        const before = await storage();
        await hide();
        await page.clock.setFixedTime(new Date(ms("2026-12-30T13:00:00")));
        grants = [renewal];
        offline = true;
        await show();
        await label("套餐暂不可用");
        assert.deepEqual(await storage(), before);
        await notifications([]);
        offline = false;
        await show();
        await label("90天后过期");
        await notifications([]);
        console.log("OK hidden across cutoff, failed refresh, successful renewal, no stale alert");

        // Verify actual timers without a reload, focus event, or a day-long wait.
        await page.close();
        const live = await context.newPage();
        member = user(8);
        grants = [b, c];
        const at = ms("2026-12-29T23:59:00");
        await live.clock.install({ time: new Date(at - 60000) });
        // Let the lazy dashboard mount and fetch the package before pausing timers.
        await live.goto(origin + "/dashboard");
        await live.getByText("8天后过期", { exact: true }).waitFor();
        await live.clock.pauseAt(new Date(at));
        await live.clock.fastForward(60000);
        await live.getByText('隧道"B"7天后过期', { exact: true }).waitFor();
        await live.getByText('隧道"C"今天 12:30 到期（北京时间）', { exact: true }).waitFor();
        await live.clock.fastForward(ms(midday) - ms("2026-12-30T00:00:00"));
        await live.getByText('隧道"C"已过期', { exact: true }).waitFor();
        await live.close();
        console.log("OK live dashboard refreshed at midnight and the exact next cutoff");
    } catch (error) {
        const target = context.pages().at(-1);
        console.error(timezoneId, (await target.locator("body").innerText()).slice(-470), errors);
        await screenshot(target, "diagnostic");
        throw error;
    } finally {
        await context.close();
        server.close();
        assert.deepEqual(errors, []);
    }
}

(async () => {
    const browser = await chromium.launch({ executablePath: process.env.CHROME_PATH });
    try {
        for (const zone of ["Asia/Shanghai", "America/Los_Angeles", "Asia/Tokyo", "UTC"]) {
            await check(browser, zone);
        }
    } finally {
        await browser.close();
    }
})().catch(error => { console.error(error); process.exit(1); });
