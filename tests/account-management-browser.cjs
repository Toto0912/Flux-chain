// Exercise the built UI with deterministic response ordering. Grant ownership
// and the absence of side effects are also checked against MySQL by dbtest.
const assert = require("node:assert/strict");
const { once } = require("node:events");
const { chromium } = require("playwright");
const start = require("./segmented-topology.cjs");

async function check(browser, origin, group) {
    const context = await browser.newContext({ locale: "zh-CN", timezoneId: "Asia/Shanghai",
        viewport: { width: 1400, height: 1024 }, reducedMotion: "reduce" });
    const page = await context.newPage();
    page.setDefaultTimeout(7500);
    const errors = [], writes = [];
    page.on("pageerror", error => errors.push(error.message));
    const limits = { num: 8, flow: 100, status: 1, expTime: Date.now() + 2 * 86400000, flowResetTime: 31 };
    const users = [{ ...limits, id: 2, user: "member" }, { ...limits, id: 3, user: "memberB", num: 24 }];
    const grants = users.map(({ id, num }) => ({
        ...limits, id: id - 1, userId: id, num, tunnelId: 1, tunnelName: "游戏中转", speedId: null,
    }));
    const list = "tunnel/user/list";
    const catalog = [{ id: 1, name: "游戏中转" }, { id: 2, name: "可分配专线" }];
    let failNext, userReads = 0, grantReads = 0, saveStatus = 200;
    const holds = new Map();
    // The reply has already been prepared when the barrier is reached.
    function delayNext(api) {
        let release, ready;
        const prepared = new Promise(done => { ready = done; });
        const gate = new Promise(done => { release = done; });
        assert(!holds.has(api));
        const request = page.waitForRequest(r => r.url().endsWith("/api/v1/" + api));
        holds.set(api, { gate, ready });
        const finish = async () => {
            const req = await request;
            release();
            await (await req.response()).finished();
            await page.evaluate(() => new Promise(done => requestAnimationFrame(() => requestAnimationFrame(done))));
        };
        finish.prepared = prepared;
        return finish;
    }
    await page.route("**/*", async route => {
        const req = route.request(), url = new URL(req.url());
        if (url.origin !== origin) return route.abort();
        if (req.resourceType() === "document") return route.fulfill({ response: await route.fetch({ url: origin + "/" }) });
        const api = url.pathname.split("/api/v1/")[1];
        if (!api) return route.continue();
        const body = JSON.parse(req.postData() || "{}");
        let data = [], code = 0, msg = "";
        if (api === failNext) {
            failNext = undefined;
            return route.fulfill({ status: 503, json: { msg: "暂时无法获取列表" } });
        }
        if (api === "user/list") {
            userReads++;
            data = users;
        }
        if (api === "tunnel/list") data = catalog;
        if (api === "speed-limit/list") data = [{ id: 4, tunnelId: 1, name: "限速 8M" }];
        if (api === list) {
            grantReads++;
            data = grants.filter(g => g.userId === body.userId);
        }
        if (api === "tunnel/user/assign") {
            writes.push({ api, body });
            grants.push({ ...limits, ...body, id: 12, tunnelName: catalog.find(t => t.id === body.tunnelId).name });
        }
        if (api === "tunnel/user/retry-speed") {
            writes.push({ api, body });
            data = { synced: body.ruleIds, pending: [], paused: [] };
        }
        if (["tunnel/user/update", "user/reset", "tunnel/user/remove", "user/update", "user/delete"].includes(api)) {
            writes.push({ api, body });
            const account = api === "user/delete" || api === "user/update" || (api === "user/reset" && body.type === 1);
            const target = (account ? users : grants).find(r => r.id === body.id);
            if (api === "user/update" && saveStatus !== 200) {
                code = saveStatus;
                msg = "保存失败";
            } else if (!target || Object.entries(body.original || {}).some(([k, v]) => target[k] !== v)) {
                code = 409;
                msg = "数据已变更，请刷新后重新编辑";
            } else if (body.changes) {
                Object.assign(target, body.changes);
                if (api === "tunnel/user/update" && body.changes.speedId) {
                    code = 1;
                    data = { synced: [], pending: [43], paused: [] };
                }
            }
        }
        const json = structuredClone({ code, data, msg });
        const hold = holds.get(api);
        if (hold) {
            holds.delete(api);
            hold.ready();
            await hold.gate;
        }
        await route.fulfill({ status: code === 503 ? 503 : 200, json });
    });
    const button = (el, name) => el.getByRole("button", { name, exact: true });
    const dialog = page.getByRole("dialog").last();
    const row = page.getByRole("row").filter({ hasText: "游戏中转" });
    const number = dialog.getByLabel("转发数量").first();
    const open = async index => {
        await button(page, "权限").nth(index).click();
        await dialog.getByText(`用户 ${users[index].user} 的隧道权限管理`, { exact: true }).waitFor();
    };
    const close = async () => {
        const outer = page.getByRole("dialog", { name: /用户 .+ 的隧道权限管理/ });
        await button(outer, "关闭").click();
        await outer.waitFor({ state: "hidden" });
        await page.getByRole("dialog").first().waitFor({ state: "hidden" });
    };
    const count = n => row.getByText(String(n), { exact: true }).waitFor();
    const edit = () => row.getByRole("button").first().click();
    const confirm = () => button(dialog, "确定").click();
    const inactive = async () => {
        assert.equal(await row.count(), 0);
        assert(await button(dialog, "分配权限").isDisabled());
    };
    const editUser = n => button(page, "编辑").nth(n).click();
    const cancel = async () => {
        await dialog.getByText("取消", { exact: true }).click();
        await page.getByText("编辑用户", { exact: true }).waitFor({ state: "hidden" });
    };
    const focus = async () => {
        const read = page.waitForResponse(r => r.url().endsWith("/api/v1/user/list"));
        await page.evaluate(() => {
            document.dispatchEvent(new Event("visibilitychange"));
            window.dispatchEvent(new Event("focus"));
        });
        await read;
    };

    async function management() {
        await page.goto(origin + "/user");
        await open(0);
        await count(8);
        await close();
        const finishB = delayNext(list);
        await open(1);
        await inactive();
        await finishB();
        await count(24);
        await close();

        // Reopening A is also a new session. Never reuse its earlier response.
        for (const index of [1, 0]) {
            const finishA = delayNext(list);
            await open(0);
            await close();
            grants[index].num = 26;
            await open(index);
            await count(26);
            await finishA();
            assert(await row.getByText("26", { exact: true }).isVisible());
            await close();
        }

        failNext = list;
        await open(1);
        const retry = button(dialog, "重试");
        await retry.waitFor();
        await inactive();
        await retry.click();
        await count(26);
        await edit();
        await number.fill("12");
        const finishRefresh = delayNext(list);
        await confirm();
        await close();
        await open(0);
        await count(26);
        await finishRefresh();
        assert.deepEqual(writes, [{ api: "tunnel/user/update",
            body: { id: 2, expectedUserId: 3, original: { num: 26 }, changes: { num: 12 } } }]);
        assert(await row.getByText("26", { exact: true }).isVisible());

        await edit();
        grants[0].id = 11; // same user and tunnel, different authorization
        await number.fill("18");
        await confirm();
        await dialog.getByText(/原授权已失效/).waitFor();
        assert(await button(dialog, "确定").isDisabled());
        assert.equal(writes.at(-1).body.id, 1);
        await dialog.getByText("取消", { exact: true }).click();
        await count(26);
        for (const [i, label] of [[1, "确认重置"], [2, "确认删除"]]) {
            await row.getByRole("button").nth(i).click();
            const api = i === 1 ? "user/reset" : "tunnel/user/remove";
            const response = page.waitForResponse(r => r.url().endsWith("/" + api));
            await button(dialog, label).click();
            await response;
            await page.getByText(i === 1 ? "确认重置隧道流量" : "确认删除隧道权限", { exact: true }).waitFor({ state: "hidden" });
            await count(26);
            assert.deepEqual(writes.at(-1).body, { id: 11, expectedUserId: 2, ...(i === 1 ? { type: 2 } : {}) });
        }
        await close();
        console.log("PASS grant loading, retry, reopening, stale reads, refresh, replacement and owner-bound actions");
        for (const status of [200, 409, 503]) {
            saveStatus = status;
            await editUser(0);
            await number.fill(String(users[0].num + 1));
            const finishSave = delayNext("user/update");
            await confirm();
            await finishSave.prepared;
            assert(await dialog.getByText("取消", { exact: true }).isDisabled());
            assert(await dialog.locator("button").filter({ hasText: "确定" }).isDisabled());
            await page.keyboard.press("Escape");
            assert(await number.isVisible());
            const saved = await number.inputValue();
            await finishSave();
            if (status === 200) {
                await dialog.waitFor({ state: "hidden" });
            } else {
                assert.equal(await number.inputValue(), saved);
                await cancel();
            }
            await editUser(1);
            await number.fill("28");
            assert.equal(await number.inputValue(), "28");
            assert(await button(dialog, "确定").isEnabled());
            assert.equal(users[1].num, 24);
            await cancel();
        }
        saveStatus = 200;
        console.log("PASS delayed save locks dismissal, preserves conflict drafts and releases next editor");

        // The list sees the new balance. The editor must keep the one it opened.
        for (const isGrant of [false, true]) {
            const record = isGrant ? grants[0] : users[0];
            if (isGrant) {
                await open(0);
                await edit();
            } else await editUser(0);
            const flow = dialog.getByLabel("流量限制(GB)").first();
            assert.equal(await flow.inputValue(), "100");
            record.flow = 200;
            const before = userReads;
            await focus();
            await page.getByText("200 GB", { exact: true }).nth(isGrant ? 1 : 0).waitFor();
            assert.equal(userReads, before + 1);
            assert.equal(await flow.inputValue(), "100");
            await flow.fill("150");
            const api = isGrant ? "tunnel/user/update" : "user/update";
            const saved = page.waitForResponse(r => r.url().endsWith("/" + api));
            await confirm();
            assert.equal((await (await saved).json()).code, 409);
            assert.deepEqual(writes.at(-1).body.original, { flow: 100 });
            assert.equal(record.flow, 200);
            assert.equal(await flow.inputValue(), "150");
            await cancel();
            if (isGrant) await close();
        }
        users[1].expTime = Date.now() - 60000;
        await focus();
        await page.getByText("已过期", { exact: true }).waitFor();
        users[1].expTime = Date.now() + 86400000;
        await focus();
        await page.getByText(/^明天 .+ 到期$/).waitFor();
        assert.equal(await page.getByText("已过期", { exact: true }).count(), 0);
        console.log("PASS resumed user/grant list, fixed edit baselines and renewed deadline");
        // Resolve the window name by ID. Renaming with an open confirmation
        // must invalidate the earlier consent instead of retargeting it.
        const oldWrites = writes.length;
        await open(0);
        await row.getByRole("button").last().click();
        await button(dialog, "确认删除").waitFor();
        users[0].user = "renamed";
        await focus();
        await button(dialog, "关闭").waitFor();
        await dialog.getByText("用户 renamed 的隧道权限管理", { exact: true }).waitFor();
        for (const index of [1, 2]) {
            await row.getByRole("button").nth(index).click();
            await dialog.getByText("renamed", { exact: true }).waitFor();
            await dialog.getByText("取消", { exact: true }).click();
            await button(dialog, "关闭").waitFor();
        }
        await close();
        assert.equal(writes.length, oldWrites);
        console.log("PASS renamed owner, renewed confirmation and no accidental writes");

        // An in-flight reset cannot be dismissed or sent twice. A fresh
        // confirmation for another account remains usable after completion.
        await button(page, "重置").first().click();
        const finishReset = delayNext("user/reset");
        await button(dialog, "确认重置").click();
        await focus(); // A refresh cannot cancel a write already in flight.
        const cancelReset = dialog.getByText("取消", { exact: true });
        assert(await cancelReset.isDisabled());
        assert(await dialog.locator("button").filter({ hasText: "确认重置" }).isDisabled());
        await page.keyboard.press("Escape");
        await page.mouse.click(10, 10);
        assert(await dialog.getByText("“renamed”", { exact: true }).isVisible());
        await finishReset();
        await dialog.waitFor({ state: "hidden" });
        await button(page, "重置").nth(1).click();
        await dialog.getByText("“memberB”", { exact: true }).waitFor();
        assert(await cancelReset.isEnabled());
        await cancelReset.click();
        await dialog.waitFor({ state: "hidden" });
        assert.deepEqual(writes.slice(oldWrites), [{ api: "user/reset", body: { id: 2, type: 1 } }]);
        console.log("PASS isolated account reset and next confirmation");
    }

    async function verification() {
        await page.goto(origin + "/user");
        const remove = button(dialog, "确认删除");
        const cancelAction = dialog.getByText("取消", { exact: true });
        const blocked = async () => {
            await dialog.getByRole("button", { name: "确认删除", disabled: true }).waitFor();
            assert(await cancelAction.isEnabled());
            assert.deepEqual(writes, []);
        };
        const ready = async () => {
            await dialog.getByRole("button", { name: "确认删除", disabled: false }).waitFor();
            assert.deepEqual(writes, []); // A completed refresh never submits on its own.
        };

        await button(page, "删除").first().click();
        await ready();
        const finishUser = delayNext("user/list");
        // Click in the very same task, before either React or the debounce fires.
        await remove.evaluate(button => {
            document.dispatchEvent(new Event("visibilitychange"));
            window.dispatchEvent(new Event("focus"));
            window.dispatchEvent(new Event("pageshow"));
            button.click();
        });
        await blocked();
        await cancelAction.click();
        await dialog.waitFor({ state: "hidden" });
        await finishUser();
        assert.deepEqual(writes, []);

        await open(0);
        await count(8);
        // Open a new confirmation during refresh. The first reply must not
        // unlock it while a newer read of the same grant is outstanding.
        const oldGrant = delayNext(list);
        await focus();
        await row.getByRole("button").last().click();
        await blocked();
        const nextGrant = delayNext(list);
        await focus();
        await oldGrant();
        await blocked();
        await nextGrant();
        await ready();

        // Reverse the completion order. Only the grant has been checked.
        const userLast = delayNext("user/list");
        const grantFirst = delayNext(list);
        await page.evaluate(() => window.dispatchEvent(new Event("pageshow")));
        await grantFirst();
        await blocked();
        await userLast();
        await ready();

        for (const api of [list, "user/list"]) {
            failNext = api;
            await focus();
            const retry = button(dialog, "重试");
            await retry.waitFor();
            await blocked();
            await retry.click();
            await ready();
        }
        grants[0].id = 11;
        await focus();
        await button(dialog, "关闭").waitFor();
        await count(8);
        assert.deepEqual(writes, []);
        await row.getByRole("button").last().click();
        await remove.click();
        await button(dialog, "关闭").waitFor();
        assert.deepEqual(writes, [{ api: "tunnel/user/remove", body: { id: 11, expectedUserId: 2 } }]);
        console.log("PASS immediate guard, cancellation, reordered reads, retries and replacement grant");
    }

    async function rename() {
        await page.goto(origin + "/user");
        await open(0);
        const tableRow = () => page.getByRole("row").filter({ hasText: catalog[0].name });
        const renameGrant = async name => {
            grants[0].tunnelName = catalog[0].name = name;
            await focus();
        };
        for (const [index, label, name] of [[2, "确认删除", "备用专线"], [1, "确认重置", "新专线"]]) {
            await tableRow().getByRole("button").nth(index).click();
            await button(dialog, label).waitFor();
            await renameGrant(name);
            await page.getByText(`隧道已更名为“${name}”，请重新确认。`).first().waitFor();
            await button(dialog, label).waitFor({ state: "hidden" });
            await tableRow().waitFor();
            assert.deepEqual(writes, []);
        }

        // Only the header follows the rename. A concurrent edit must still conflict.
        await tableRow().getByRole("button").first().click();
        await number.fill("18");
        grants[0].num = 22;
        await renameGrant("已改名专线");
        await dialog.getByText("编辑隧道权限 - 已改名专线", { exact: true }).waitFor();
        assert.equal(await number.inputValue(), "18");
        await confirm();
        await page.getByText(/数据已变更/).first().waitFor();
        assert.deepEqual(writes, [{ api: "tunnel/user/update",
            body: { id: 1, expectedUserId: 2, original: { num: 8 }, changes: { num: 18 } } }]);
        await dialog.getByText("取消", { exact: true }).click();
        await tableRow().waitFor();

        const choose = dialog.getByRole("button", { name: /选择隧道/ }).first();
        // HeroUI renders the popover outside the dialog alongside a hidden native select.
        const option = name => page.locator('[role="option"]').getByText(name, { exact: true });
        await choose.click();
        await option("可分配专线").click();
        await choose.getByText("可分配专线").waitFor();
        const stale = delayNext("tunnel/list");
        await focus();
        await stale.prepared;
        assert(await button(dialog, "分配权限").isDisabled());
        catalog[1].name = "新分配专线";
        failNext = "tunnel/list";
        await focus();
        await button(dialog, "重试加载隧道").click();
        await page.getByText(/隧道已更名为“新分配专线”，请重新选择/).first().waitFor();
        await stale();
        assert(!(await choose.innerText()).includes("新分配专线"));
        await choose.click();
        await option("新分配专线").waitFor();
        assert.equal(await option("可分配专线").count(), 0);
        assert.equal(writes.length, 1);
        console.log("PASS tunnel rename invalidates both prompts, preserves editor baseline and rechecks assignment");
    }

    async function grantWrites() {
        const state = (name, disabled) => dialog.getByRole("button", { name, exact: true, disabled }).waitFor();
        const resumeAndClick = control => control.evaluate(b => {
            window.dispatchEvent(new Event("focus"));
            b.click(); // Same task, before React has updated the button.
        });
        await page.goto(origin + "/user");
        await open(0);
        const choose = dialog.getByRole("button", { name: /选择隧道/ }).first();
        await choose.click();
        await page.locator('[role="option"]').getByText("可分配专线", { exact: true }).click();
        await number.fill("15");
        for (const [key, value] of [["year", "2030"], ["month", "11"], ["day", "12"]]) {
            await dialog.locator(`[data-type=${key}][contenteditable=true]`).first().pressSequentially(value);
        }

        const assign = button(dialog, "分配权限");
        users[0].user = "memberNew";
        const usersLast = delayNext("user/list");
        await resumeAndClick(assign);
        await usersLast.prepared;
        await dialog.getByRole("button", { name: /选择隧道/, disabled: false }).first().waitFor();
        assert(await assign.isDisabled());
        await usersLast();
        await dialog.getByText("用户 memberNew 的隧道权限管理", { exact: true }).waitFor();
        failNext = "user/list";
        await focus();
        await button(dialog, "重试用户列表").waitFor();
        assert(await assign.isDisabled());
        await button(dialog, "重试用户列表").click();
        await state("分配权限", false);
        assert.equal(await number.inputValue(), "15");
        assert.deepEqual(writes, []);
        await assign.click();
        await page.getByRole("row").filter({ hasText: "可分配专线" }).waitFor();
        assert.deepEqual(writes, [{ api: "tunnel/user/assign", body: { userId: 2, tunnelId: 2, flow: 100,
            num: 15, expTime: Date.parse("2030-11-12T23:59:59.999+08:00"), flowResetTime: 0, speedId: null } }]);

        await edit();
        await number.fill("18");
        await dialog.getByRole("button", { name: /限速规则/ }).first().click();
        await page.locator('[role="option"]').getByText("限速 8M", { exact: true }).click();
        const grantLast = delayNext(list);
        grants[0].tunnelName = catalog[0].name = "备用专线";
        await resumeAndClick(button(dialog, "确定"));
        await grantLast.prepared;
        await state("确定", true);
        await grantLast();
        await dialog.getByText("编辑隧道权限 - 备用专线", { exact: true }).waitFor();
        await state("确定", false);
        assert.equal(await number.inputValue(), "18");
        assert.equal(writes.length, 1);
        await confirm();
        const retry = button(dialog, "重试已保存限速");
        await state("重试已保存限速", false);
        assert.deepEqual(writes[1], { api: "tunnel/user/update", body: { id: 1, expectedUserId: 2,
            changes: { num: 18, speedId: 4 }, original: { num: 8, speedId: null } } });

        const recheck = delayNext(list);
        failNext = "tunnel/list"; // An unrelated catalog failure must not block an existing grant.
        await resumeAndClick(retry);
        await recheck.prepared;
        await state("重试已保存限速", true);
        await recheck();
        await state("重试已保存限速", false);
        assert.equal(writes.length, 2);
        await retry.click();
        await retry.waitFor({ state: "hidden" });
        assert.deepEqual(writes.slice(2), [{ api: "tunnel/user/retry-speed", body: { id: 1, expectedUserId: 2, ruleIds: [43] } }]);
        console.log("PASS user and grant checks guard assignment, editing and targeted speed retry without automatic writes");
    }

    async function clock() {
        // The cutoff can precede the billing sweep. An open grant needs its
        // own deadline, even when the user will not expire for several days.
        const at = Date.parse("2027-01-10T12:00:00+08:00");
        for (const record of [...users, ...grants]) record.expTime = at + 5 * 86400000;
        grants[0].expTime = at + 60000;
        await page.clock.install({ time: new Date(at) });
        await page.goto(origin + "/user");
        await open(0);
        await count(8);
        const initial = [userReads, grantReads];
        await page.clock.pauseAt(new Date(at + 59000));
        const advanceToRead = async ms => {
            const replies = ["user/list", list].map(api =>
                page.waitForResponse(r => r.url().endsWith("/api/v1/" + api)).then(r => r.finished()));
            await Promise.all([...replies, page.clock.runFor(ms)]);
        };
        await advanceToRead(1100);
        await row.getByText("已到期，状态待核实", { exact: true }).waitFor();
        assert.deepEqual([userReads, grantReads], initial.map(n => n + 1));

        grants[0].status = 0;
        await page.clock.runFor(15700);
        assert.deepEqual([userReads, grantReads], initial.map(n => n + 1));
        await advanceToRead(500);
        await row.getByText("禁用", { exact: true }).waitFor();
        assert.deepEqual([userReads, grantReads], initial.map(n => n + 2));
        await page.clock.resume();
        console.log("PASS grant cutoff, one follow-up after the 16-second sweep");

        // Both accounts expired before this visit. The second read handles
        // both, even if the older record still awaits confirmation.
        Object.assign(users[0], { status: 1, expTime: at });
        Object.assign(users[1], { status: 1, expTime: at - 1000 });
        await page.reload();
        const pending = page.getByText("已到期，状态待核实", { exact: true });
        await pending.nth(1).waitFor();
        const reads = userReads;
        users[0].status = 0;
        await page.clock.fastForward(17000);
        await page.getByText("禁用", { exact: true }).waitFor();
        assert.equal(await pending.count(), 1);
        await page.clock.fastForward(35000);
        await page.evaluate(() => new Promise(resolve => requestAnimationFrame(() => requestAnimationFrame(resolve))));
        assert.equal(userReads, reads + 1);
        console.log("PASS single follow-up for overlapping past cutoffs");

        assert.deepEqual(writes, []);
    }

    // Use the browser's real clock for input, focus and nested modal exits.
    async function renewal() {
        grants[0].status = 0;
        grants[0].expTime = Date.now() - 60000;
        await page.goto(origin + "/user");
        await open(0);
        await row.getByText("禁用", { exact: true }).waitFor();
        const editor = page.locator('[role="dialog"]').filter({ hasText: "编辑隧道权限 -" });
        // A fast failure must leave the parent's retry control accessible.
        failNext = list;
        await edit();
        await page.getByText(/无法核实授权状态，请重试/).first().waitFor();
        await editor.waitFor({ state: "detached" });
        assert.deepEqual(writes, []);
        await button(dialog, "重试").click();
        await row.getByText("禁用", { exact: true }).waitFor();
        await edit();
        const disabled = editor.getByRole("radio", { name: "禁用" });
        await disabled.waitFor({ state: "attached" });
        assert(await disabled.isChecked());
        await editor.locator("[data-type=year][contenteditable=true]").first().press("ArrowUp");
        await button(editor, "确定").click();
        await page.getByText(/有效期已更新，当前仍禁用/).first().waitFor();
        assert.equal(grants[0].status, 0);
        assert(grants[0].expTime > Date.now());
        assert.equal(writes.length, 1);
        assert.deepEqual(Object.keys(writes[0].body.changes), ["expTime"]);
        await editor.waitFor({ state: "detached" });
        await close();

        // An editor opened after the cutoff must recheck even a stale enabled row.
        users[0].expTime = Date.now() - 60000;
        await focus();
        await page.getByText("已到期，状态待核实", { exact: true }).waitFor();
        users[0].status = 0;
        await editUser(0);
        const userDisabled = dialog.getByRole("radio", { name: "禁用" });
        await userDisabled.waitFor({ state: "visible" });
        assert(await userDisabled.isChecked());
        await cancel();
        console.log("PASS real clock, renewal without enabling, one-click close and fresh user status");
    }

    try {
        await ({ management, verification, rename, grantWrites, clock, renewal })[group]();
        assert.deepEqual(errors, []);
    } finally {
        await context.close();
    }
}

(async () => {
    const { server } = start();
    if (!server.listening) await once(server, "listening");
    const browser = await chromium.launch({ executablePath: process.env.CHROME_PATH });
    try {
        const groups = process.argv.slice(2);
        for (const group of groups.length ? groups : ["management", "verification", "rename", "grantWrites", "clock", "renewal"]) {
            await check(browser, "http://127.0.0.1:" + server.address().port, group);
        }
    } finally {
        await browser.close();
        server.close();
    }
})().catch(error => { console.error(error); process.exit(1); });
