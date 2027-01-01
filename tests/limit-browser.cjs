// Production build, with deterministic responses for definite and unknown outcomes.
const assert = require("node:assert/strict");
const { once } = require("node:events");
const { chromium } = require("playwright");
const start = require("./segmented-topology.cjs");

async function exercise(browser, origin, mode) {
  const page = await browser.newPage({ locale: "zh-CN", reducedMotion: "reduce" });
  page.setDefaultTimeout(7500);
  const posts = [], errors = [];
  let release;
  const blocked = new Promise(resolve => { release = resolve; });
  let lists = 0;
  const rateConflict = mode === "rebound" || mode === "rate";
  const moving = mode.startsWith("target-");
  const removed = mode === "target-deleted";
  const target = { id: 2, name: "待选隧道" };
  const replacement = removed ? { id: 3, name: target.name } : { id: 2, name: "已更名隧道" };
  const rule = { id: 3, name: "早期名称", speed: 8, tunnelId: 1, tunnelName: "原隧道", status: 1 };
  const name = page.getByPlaceholder("请输入限速规则名称");
  const speed = page.getByPlaceholder("请输入速度限制");
  const button = text => page.getByRole("button", { name: text, exact: true });
  const select = async text => {
    await page.getByText("请选择要绑定的隧道", { exact: true }).last().click();
    await page.getByText(text, { exact: true }).last().click();
  };
  const pending = () => page.evaluate(() => {
    const key = Object.keys(sessionStorage).find(k => k.startsWith("limit-create-"));
    return key ? JSON.parse(sessionStorage.getItem(key)).requestId : null;
  });
  try {
    page.on("pageerror", e => errors.push(e.message));
    await page.route("**/*", async route => {
      const req = route.request(), url = new URL(req.url());
      if (url.origin !== origin) return route.abort();
      if (req.method() !== "POST") return route.continue();
      let json = { code: 0, msg: "操作成功", data: [] };
      if ((mode === "edit" || rateConflict || moving) && url.pathname.endsWith("/speed-limit/list")) {
        json.data = [rule];
      }
      if (url.pathname.endsWith("/speed-limit/update")) {
        posts.push(req.postDataJSON());
        if (moving) {
          if (posts.length === 1) json = removed ? { code: -1, msg: "记录不存在" } : { code: 409, msg: "隧道名称已变更" };
        } else if (rateConflict) {
          const patch = posts.at(-1);
          if (patch.expectedTunnelId !== rule.tunnelId || patch.original.speed !== rule.speed) {
            json = { code: 409, msg: "限速规则已变更" };
          } else rule.speed = patch.changes.speed;
        } else if (posts.length === 1) {
          await blocked;
          json = { code: 409, msg: "限速名称已变更" };
        }
      }
      if (url.pathname.endsWith("/tunnel/list")) {
        lists++;
        if ((mode === "rename" || mode === "target-reload") && lists === 2) return route.fulfill({ status: 503 });
        if (moving) json.data = [{ id: 1, name: "原隧道" }, posts.length ? replacement : target];
        else json.data = rateConflict ? [{ id: 1, name: "原隧道" }, { id: 2, name: "新隧道" }]
          : [{ id: 1, name: lists === 1 ? "原隧道" : "新隧道" }];
      }
      if (url.pathname.endsWith("/speed-limit/create")) {
        posts.push(req.postDataJSON());
        const { requestId } = posts[0];
        json.data = { id: 2 };
        if (posts.length === 1 && mode !== "speed") {
          if (mode === "transport") return route.abort();
          if (mode === "server") return route.fulfill({ status: 503 });
          if (mode === "conflict") json = { code: 409, msg: "请求冲突" };
          else if (mode === "unknown") json = { code: -1, msg: "待确认" };
          else json = { code: -1, msg: "请检查限速设置", data: {
            createState: "rejected", requestId: mode === "different" ? "older" : requestId,
            refreshTunnels: mode === "rename",
          }};
        }
      }
      return route.fulfill({ json });
    });
    await page.goto(origin + "/limit");
    if (moving) {
      const dialog = page.getByRole("dialog"), save = button("保存修改");
      await button("编辑").click();
      await name.fill("改名草稿");
      await speed.fill("12");
      await dialog.getByRole("button").filter({ hasText: "原隧道" }).last().click();
      await page.getByText(target.name, { exact: true }).last().click();
      await save.click();
      if (mode === "target-reload") {
        const retry = button("重新加载隧道");
        await retry.waitFor();
        assert(await save.isDisabled());
        assert.equal(posts.length, 1);
        await retry.click();
      }
      await dialog.getByText(/目标隧道已更名或移除/).waitFor();
      assert(await save.isDisabled());
      assert.equal(await name.inputValue(), "改名草稿");
      assert.equal(await speed.inputValue(), "12");
      const expected = t => ({ id: rule.id, expectedTunnelId: 1, expectedTunnelName: t.name,
        original: { name: rule.name, speed: 8, tunnelId: 1 },
        changes: { name: "改名草稿", speed: 12, tunnelId: t.id } });
      assert.deepEqual(posts, [expected(target)]);
      await select(replacement.name);
      assert.equal(await dialog.getByText(/目标隧道已更名或移除/).count(), 0);
      assert.equal(posts.length, 1);
      await save.click();
      await dialog.waitFor({ state: "hidden" });
      assert.deepEqual(posts, [expected(target), expected(replacement)]);
      assert.deepEqual(errors, []);
      console.log(mode, "explicit reselection, draft and original binding kept, no automatic resubmit passed");
      return;
    }
    if (rateConflict) {
      const dialog = page.getByRole("dialog");
      await button("编辑").click();
      await speed.fill("12");
      if (mode === "rebound") Object.assign(rule, { tunnelId: 2, tunnelName: "新隧道" });
      else rule.speed = 20;
      await button("保存修改").click();
      await dialog.getByText(`当前绑定「${rule.tunnelName}」`, { exact: false }).waitFor();
      assert.equal(await speed.inputValue(), "12");
      assert.equal(posts.length, 1);
      assert.deepEqual(posts[0], { id: 3, expectedTunnelId: 1, original: { speed: 8 }, changes: { speed: 12 } });
      // A second click in the old dialog must not adopt the refreshed baseline.
      await button("保存修改").click();
      await dialog.getByText("取消", { exact: true }).click();
      await dialog.waitFor({ state: "hidden" });
      assert.deepEqual(posts, [posts[0], posts[0]]);
      await button("编辑").click();
      assert.equal(await speed.inputValue(), String(rule.speed));
      const expected = { id: 3, expectedTunnelId: rule.tunnelId, original: { speed: rule.speed }, changes: { speed: 12 } };
      await speed.fill("12");
      await button("保存修改").click();
      await dialog.waitFor({ state: "hidden" });
      assert.deepEqual(posts[2], expected);
      assert.equal(rule.speed, 12);
      assert.deepEqual(errors, []);
      console.log(mode, "conflict, unchanged draft and baseline, refreshed reopen passed");
      return;
    }
    if (mode === "edit") {
      await button("编辑").click();
      const submit = button("保存修改"), dialog = page.getByRole("dialog");
      await speed.fill("64");
      await speed.fill("8");
      await submit.click();
      await page.getByText("没有需要保存的修改").first().waitFor();
      assert.equal(posts.length, 0);
      await name.fill("新限速名");
      const sent = page.waitForRequest("**/speed-limit/update");
      await submit.click();
      await sent;
      const originalInput = await name.elementHandle();
      await page.setViewportSize({ width: 390, height: 850 });
      await page.locator("aside").waitFor({ state: "detached" });
      await page.locator("header.safe-top").waitFor({ state: "attached" });
      assert.equal(await page.locator("nav[aria-label='主导航']").count(), 0);
      assert(await originalInput.evaluate(el => el.isConnected));
      await page.keyboard.press("Escape");
      assert(await dialog.getByText("取消", { exact: true }).isDisabled());
      assert(await dialog.isVisible());
      assert(await name.evaluate(el => Boolean(el.closest("[inert]"))));
      release();
      await page.getByText("限速名称已变更").first().waitFor();
      await page.setViewportSize({ width: 1200, height: 850 });
      await page.locator("aside").waitFor({ state: "visible" });
      assert(await originalInput.evaluate(el => el.isConnected));
      assert.equal(await name.inputValue(), "新限速名");
      assert(await name.evaluate(el => !el.closest("[inert]")));
      assert.deepEqual(posts, [{ id: 3, original: { name: "早期名称" }, changes: { name: "新限速名" } }]);
      await dialog.getByText("取消", { exact: true }).click();
      await dialog.waitFor({ state: "hidden" });
      assert.deepEqual(errors, []);
      console.log("limit edit, revert, request scope, delayed response, 409 draft across layouts passed");
      return;
    }
    await button("新增").click();
    await name.fill("本地限速");
    await select("原隧道");
    const create = button("创建规则");
    const closed = () => name.waitFor({ state: "detached" });
    if (mode === "speed") {
      for (const value of ["2147483648", "2.5", "0"]) {
        await speed.fill(value);
        await create.click();
        await page.getByText(/速度限制须为/).first().waitFor();
        assert.equal(posts.length, 0);
        assert.equal(await pending(), null);
      }
      await speed.fill("2147483647");
      await create.click();
      await closed();
      assert.equal(posts.length, 1);
      assert.equal(posts[0].speed, 2147483647);
    } else {
      await speed.fill("108");
      await create.click();
      if (mode === "rejected" || mode === "rename") {
        await page.getByText("请检查限速设置").first().waitFor();
        assert.equal(await pending(), null);
        assert.equal(await name.inputValue(), "本地限速");
        if (mode === "rename") {
          await button("重新加载隧道").click();
          await select("新隧道");
        }
        await speed.fill("101");
        await create.click();
        await closed();
        assert.equal(posts[1].speed, 101);
        assert.equal(posts[1].tunnelName, mode === "rename" ? "新隧道" : "原隧道");
        assert.notEqual(posts[1].requestId, posts[0].requestId);
      } else {
        // The first response can still be pending. Editing an inert number input
        // silently keeps its old value and would retry the original request.
        await page.locator("button:enabled").filter({ hasText: "核实上次创建" }).waitFor({ state: "attached" });
        await speed.fill("105");
        assert.equal(await speed.inputValue(), "105");
        await create.click();
        await page.getByText(/上次创建结果待核实/).first().waitFor();
        assert.equal(posts.length, 1);
        assert.equal(await pending(), posts[0].requestId);
        await page.getByText("取消", { exact: true }).click();
        await closed();
        await button("核实上次创建").click();
        await button("核实上次创建").waitFor({state:"detached"});
        assert.deepEqual(posts[1], posts[0]);
      }
      assert.equal(posts.length, 2);
    }
    assert.equal(await pending(), null);
    assert.deepEqual(errors, []);
    console.log("PASS", mode, "requests", posts.length, "distinct IDs", new Set(posts.map(p => p.requestId)).size);
  } finally {
    release();
    await page.close();
  }
}

(async () => {
  const { server } = start();
  if (!server.listening) await once(server, "listening");
  const browser = await chromium.launch({ executablePath: process.env.CHROME_PATH });
  try {
    for (const mode of ["edit", "rebound", "rate", "target-rename", "target-deleted", "target-reload", "speed", "rejected", "rename", "transport", "server", "conflict", "unknown", "different"])
      await exercise(browser, "http://127.0.0.1:" + server.address().port, mode);
  } finally {
    await browser.close();
    server.close();
  }
})().catch(e => { console.error(e); process.exit(1); });
