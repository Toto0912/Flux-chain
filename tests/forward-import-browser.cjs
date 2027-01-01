const { chromium } = require("playwright");
const assert = require("node:assert/strict");
const start = require("./segmented-topology.cjs");

const ok = data => ({ code: 0, data, ts: Date.now(), msg: "ok" });
async function create(body) {
  if (body.inPort === 18080) return { code: -1, ts: Date.now(), msg: "端口被占用",
    data: { requestId: body.requestId, phase: "REJECTED_CLEAN" } };
  return ok(null);
}

async function exercise(browser, origin, mode) {
  const page = await browser.newPage({ viewport: { width: 1380, height: 970 } });
  const dialog = page.getByRole("dialog");
  const button = (name, root = dialog) => root.getByRole("button", { name, exact: typeof name === "string" }).first();
  const input = dialog.locator("textarea").first();
  const state = () => page.evaluate(() => {
    const key = Object.keys(sessionStorage).find(k => k.endsWith(":import"));
    return JSON.parse(sessionStorage.getItem(key));
  });
  const errors = [], calls = [];
  const held = ["menu", "resize", "reopen"].includes(mode);
  let resume;
  const gate = new Promise(resolve => { resume = resolve; });
  const open = () => button("导入", page).click();
  async function fill(text) {
    await button(/选择导入隧道/).click();
    const option = page.locator('[role="option"][data-key="1"]');
    await option.click();
    await option.waitFor({ state: "detached" });
    await input.fill(text);
  }
  async function close() {
    await button("关闭").click();
    await dialog.waitFor({ state: "hidden" });
  }
  async function complete() {
    await dialog.getByText(/总计[：:]\s*2/).first().waitFor();
    await button("继续原批次").waitFor();
    assert.equal(await button("继续原批次").isEnabled(), true);
  }
  try {
    page.setDefaultTimeout(10000);
    page.on("pageerror", e => errors.push(e.message));
    await page.route("**/*", r => r.request().url().startsWith(origin + "/") ? r.continue() : r.abort());
    for (const path of ["forward/list", "forward-chain/list", "node/list", "tunnel/user/tunnel", "forward/pending-cleanup/count"]) {
      const data = path === "tunnel/user/tunnel" ? [{ id: 1, name: "入口", type: 1 }] :
        path === "node/list" ? [{ id: 1, name: "node", status: 1, portSta: 11000, portEnd: 32000 }] :
        path.endsWith("/count") ? 0 : [];
      await page.route("**/" + path, r => r.fulfill({ json: ok(data) }));
    }
    await page.route("**/forward/create", async r => {
      const body = r.request().postDataJSON(), n = calls.push(body);
      if (mode === "copied") {
        if (n >= 2 && n <= 4) return r.fulfill({ json: {
          code: -1, ts: Date.now(), msg: "端口被占用",
          data: { requestId: body.requestId, phase: "REJECTED_CLEAN" },
        } });
        if (n >= 5 && n <= 7) return r.fulfill({ json: {
          code: 409, ts: Date.now(), msg: "数据已变更，请刷新后重试",
          data: n === 6 ? null : { phase: "RETRIED_ELSEWHERE", requestId: body.requestId,
            retryOf: n === 5 ? body.retryOf : calls[1].requestId },
        } });
        return r.fulfill({ json: ok(null) });
      }
      if (mode === "reserve" && n === 3) {
        return r.fulfill({ json: { code: -1, ts: Date.now(), msg: "预留端口冲突",
          data: { requestId: body.requestId, phase: "NOT_ACCEPTED" } } });
      }
      if (mode === "reserve" && n === 4) return r.fulfill({ json: ok(null) });
      if (mode === "cleared") {
        if (n === 2 || n === 5) return r.fulfill({ json: {
          code: -1, ts: Date.now(), msg: "出口节点的端口 21000 已被占用。修改入口端口无法解决。",
          data: { requestId: body.requestId, phase: "REJECTED_CLEAN" },
        } });
        if (n === 3) return r.fulfill({ json: { ...ok(null), code: 202 } });
        if (n === 4 || n === 6) return r.abort("connectionfailed");
        return r.fulfill({ json: ok(null) });
      }
      const result = await create(body);
      if (held && n === 1) await gate;
      if (mode === "recover" && n === 1) return r.fulfill({ json: { ...ok(null), code: 202 } });
      if (mode === "recover" && n === 2) return r.abort("connectionfailed");
      await r.fulfill({ json: result });
    });
    await page.goto(origin + "/forward");
    await open();
    const line = "127.0.0.7:8443|batch-" + mode;
    if (mode === "cleared") {
      const text = [1, 2, 3, 4, 5].map(n => line + n + "|" + (18400 + n)).join("\n");
      const action = button("仅重试已清理的失败行（2）");
      await fill(text);
      await button("开始导入").click();
      await action.waitFor();
      const saved = await state();
      assert.deepEqual(saved.rows.map(t => t.phase), ["done", "rejected", "accepted", "unknown", "rejected"]);
      assert.equal(await dialog.getByText(/出口节点的端口 21000/).count(), 2);
      await page.reload();
      await open();
      await fill(text.replace("18402", "18502"));
      assert.ok(await action.isDisabled());
      await input.fill(text);
      await action.click();
      await dialog.getByText(/总计[：:]\s*5/).waitFor();
      const next = await state();
      assert.equal(calls.length, 7);
      assert.deepEqual(calls.slice(5).map(t => t.inPort), [18402, 18405]);
      for (const i of [0, 2, 3]) assert.deepEqual(next.rows[i], saved.rows[i]);
      for (const i of [1, 4]) {
        const write = calls[i === 1 ? 5 : 6];
        assert.equal(write.retryOf, saved.rows[i].id);
        assert.notEqual(write.requestId, write.retryOf);
        assert.equal(write.requestId, next.rows[i].id);
      }
      assert.deepEqual(next.rows.map(t => t.phase), ["done", "unknown", "accepted", "unknown", "done"]);
      await button("继续原批次").click();
      await dialog.getByText(/成功[：:]\s*5/).waitFor();
      assert.deepEqual(calls.slice(7), [calls[5], { requestId: calls[2].requestId, requestStatus: true }, calls[3]]);
      assert.equal(await action.count(), 0);
      assert.deepEqual(errors, []);
      console.log(mode, "passed", calls.length, "requests");
      return;
    }
    if (mode === "copied") {
      const text = [1, 2, 3, 4].map(n => line + n + "|" + (18500 + n)).join("\n");
      const notice = dialog.getByText("该行已在其他页面发起重试，请核对转发列表。", { exact: true });
      await fill(text);
      await button("开始导入").click();
      await button("仅重试已清理的失败行（3）").click();
      await notice.waitFor();
      await dialog.getByText(/总计[：:]\s*4/).waitFor();
      assert.equal(await notice.count(), 1);
      assert.deepEqual((await state()).rows.map(t => t.phase), ["done", "elsewhere", "unknown", "unknown"]);
      assert.equal(calls.length, 7);
      await page.reload();
      await open();
      await fill(text);
      await button("继续原批次").click();
      await dialog.getByText(/成功[：:]\s*3\s*\/\s*待核实[：:]\s*1\s*\/\s*总计[：:]\s*4/).waitFor();
      assert.equal(await notice.count(), 1);
      assert.deepEqual(calls.slice(7), [calls[5], calls[6]]);
      assert.deepEqual((await state()).rows.map(t => t.phase), ["done", "elsewhere", "done", "done"]);
      assert.deepEqual(errors, []);
      console.log(mode, "passed", calls.length, "requests");
      return;
    }
    if (mode === "reserve") {
      const text = line + "A|18079\n" + line + "B|18080";
      await fill(text);
      await button("开始导入").click();
      await button("仅重试已清理的失败行（1）").click();
      await dialog.getByText("预留端口冲突", { exact: false }).first().waitFor();
      assert.equal((await state()).rows[1].phase, "unused");
      assert.equal(calls[2].retryOf, calls[1].requestId);
      assert.notEqual(calls[2].requestId, calls[1].requestId);
      await page.reload();
      await open();
      await fill(text);
      await button("继续原批次").click();
      await dialog.getByText(/成功[：:]\s*2/).waitFor();
      assert.deepEqual(calls.slice(3), [calls[2]]);
      assert.deepEqual(errors, []);
      console.log(mode, "passed", calls.length, "requests");
      return;
    }
    const text = mode === "port" ? line + "A|18079\n" + line + "B|18080" : line + "\n" + line;
    await fill(text);
    const first = page.waitForRequest("**/forward/create");
    await button("开始导入").click();
    await first;
    const initial = await state();
    assert.equal(initial.rows.length, 2);
    assert.notEqual(initial.rows[0].id, initial.rows[1].id);
    assert.doesNotMatch(JSON.stringify(initial), /127\.0\.0\.7|batch-/);
    if (held) {
      await close();
      if (mode === "menu") {
        await page.getByText("转发链", { exact: true }).first().click();
        await button("创建转发链", page).waitFor();
        await page.getByText("转发管理", { exact: true }).first().click();
      }
      if (mode === "resize") await page.setViewportSize({ width: 660, height: 940 });
      await open();
      await dialog.getByText(/正在导入，关闭窗口不会中断/).waitFor();
      assert.equal(await button("另行导入").isDisabled(), true);
      assert.equal(await button(/继续原批次/).isDisabled(), true);
      assert.equal(calls.length, 1);
      resume();
      await dialog.getByText(/请沿用原顺序/).waitFor();
      await close();
      await open();
      await fill(text);
      await button("继续原批次").click();
      await complete();
      assert.equal(calls.length, 2);
      if (mode === "reopen") {
        page.once("dialog", d => d.accept());
        await button("另行导入").click();
        await input.fill(text);
        await button("开始导入").click();
        await complete();
        assert.equal(new Set(calls.map(c => c.requestId)).size, 4);
        assert.notEqual((await state()).id, initial.id);
      }
    } else if (mode === "port") {
      await complete();
      await dialog.getByText(/候选规则已清理/).waitFor();
      await page.reload();
      await open();
      await fill(text.replace("18080", "18081"));
      await button("继续原批次").click();
      await complete();
      assert.deepEqual(calls.map(c => c.inPort), [18079, 18080, 18081]);
      assert.equal(new Set(calls.map(c => c.requestId)).size, 3);
      assert.equal((await state()).rows[0].id, initial.rows[0].id);
    } else {
      await complete();
      assert.equal(await dialog.getByText("待核实", { exact: true }).count(), 2);
      await input.fill(text + "|18082");
      await button("继续原批次").click();
      await page.getByText(/请恢复原顺序/).first().waitFor();
      assert.equal(calls.length, 2);
      await input.fill(text);
      await button("继续原批次").click();
      await complete();
      assert.equal(calls.length, 4);
      assert.deepEqual(calls[2], { requestId: calls[0].requestId, requestStatus: true });
      assert.deepEqual(calls[3], calls[1]);
    }
    assert.deepEqual(calls.slice(0, 2).map(c => c.requestId), initial.rows.map(t => t.id));
    assert.deepEqual((await state()).rows.map(t => t.phase), ["done", "done"]);
    assert.equal(await dialog.getByText("成功", { exact: true }).count(), 2);
    assert.deepEqual(errors, []);
    console.log(mode, "passed", calls.length, "requests");
  } finally {
    resume();
    await page.close();
  }
}

(async () => {
  const { server } = start();
  if (!server.listening) await require("node:events").once(server, "listening");
  const browser = await chromium.launch({ executablePath: process.env.CHROME_PATH });
  try {
    for (const mode of ["menu", "resize", "reopen", "port", "recover", "cleared", "reserve", "copied"]) {
      await exercise(browser, "http://127.0.0.1:" + server.address().port, mode);
    }
  } finally {
    await browser.close();
    server.close();
  }
})().catch(error => { console.error(error); process.exitCode = 1; });
