const { chromium } = require("playwright");
const assert = require("node:assert/strict");
const start = require("./segmented-topology.cjs");

async function check(browser, origin, kind) {
  const page = await browser.newPage({ viewport: { width: 1360, height: 980 } });
  const tunnel = kind === "tunnel";
  const name = tunnel ? page.getByPlaceholder("请输入隧道名称") :
    kind === "forward" ? page.getByPlaceholder("请输入转发名称") : page.getByLabel("转发链名称").first();
  const button = text => page.getByRole("button", { name: text, exact: true }).first();
  const save = button(tunnel ? "更新" : "保存修改");
  const reply = (route, data, code = 0, msg = "ok") => route.fulfill({ json: { code, data, msg } });
  const row = {
    id: 7, editVersion: "original", name: "原配置", status: 1, type: 1, userId: 1, userName: "admin",
    tunnelId: 4, tunnelType: 1, tunnelName: "入口", inNodeId: 1, inPort: 15001, inIp: "192.0.2.1",
    protocol: "tcp", tcpListenAddr: "[::]", udpListenAddr: "[::]", trafficRatio: 1.2, flow: 2,
    remoteAddr: "192.0.2.55:443", hopsJson: '[{"nodeIds":[2]}]', pathsJson: "[]",
    probeMode: "tcp", probeIntervalMs: 300000, probeTimeoutMs: 3000, switchThresholdMs: 3,
    effectiveEngine: "gost", forwardEngine: "gost", chainEngine: "gost", strategy: "fifo", inFlow: 0, outFlow: 0,
  };
  const calls = [], errors = [];
  let scope = 1;
  try {
    page.setDefaultTimeout(8000);
    page.on("pageerror", err => errors.push(err.message));
    await page.route("**/*", r => r.request().url().startsWith(origin + "/") ? r.continue() : r.abort());
    await page.route("**/node/list", r => reply(r, [1, 2].map(id => ({
      id, name: "Node " + id, serverIp: "192.0.2." + id, status: 1, portSta: 11000, portEnd: 32000,
    }))));
    await page.route("**/tunnel/user/tunnel", r => reply(r, [{ id: 4, type: 1, name: row.tunnelName }]));
    await page.route("**/forward/pending-cleanup/count", r => reply(r, 0));
    const rows = tunnel ? [row, { ...row, id: 8, name: "另一隧道", editVersion: "other" }] : [row];
    await page.route("**/" + kind + "/list", r => reply(r, rows));
    await page.route("**/" + kind + "/update", r => {
      const draft = r.request().postDataJSON();
      const openingName = draft.expectedVersion === "original" ? "原配置" :
        draft.changes.name === "首次保存" ? "新草稿" : "其他页面已保存";
      assert.deepEqual(draft.original, { name: openingName });
      assert.deepEqual(draft.changes, { name: draft.changes.name });
      assert.equal(draft.name, undefined);
      assert.equal(draft.userId, undefined);
      calls.push([draft.expectedVersion, draft.preview ? "preview" : draft.impactStamp, draft.changes.name]);
      if (draft.expectedVersion !== row.editVersion) {
        return reply(r, null, 409, "配置已变更，请刷新后重新编辑");
      }
      const stamp = "scope-" + scope;
      if (draft.preview) return reply(r, { impact: {
        stamp, version: "impact", target: row.name, effects: ["涉及 " + scope + " 条规则"],
      } });
      if (draft.impactStamp !== stamp) return reply(r, { reviewAgain: true }, 409, "影响范围已变化");
      row.name = draft.changes.name;
      return reply(r, {});
    });
    await page.goto(origin + "/" + kind);
    await button("编辑").click();
    if (kind === "forward-chain") {
      await page.getByText(/留空时，同一入口优先保留原端口，更换入口后自动分配。/).waitFor();
    }
    await name.fill("先改后撤回");
    await name.fill("原配置");
    await save.click();
    await page.getByText("没有需要保存的修改").first().waitFor();
    assert.equal(calls.length, 0);
    await name.fill("旧草稿");
    await save.click();
    await button("确认保存").waitFor();
    // The other page changes the configuration before confirmation.
    row.editVersion = "new";
    row.name = "其他页面已保存";
    await button("确认保存").click();
    await page.getByText("配置已变更，请刷新后重新编辑", { exact: true }).first().waitFor();
    await page.getByText(row.name, { exact: true }).first().waitFor({ state: "attached" });
    assert.equal(await name.inputValue(), "旧草稿");
    // A new list response must not turn the old form into a current one.
    const conflict = page.waitForResponse(r => r.url().endsWith("/" + kind + "/update"));
    await save.click();
    assert.equal((await (await conflict).json()).code, 409);
    await page.locator("button").filter({ hasText: /^取消$/ }).click();
    await name.waitFor({ state: "hidden" });
    assert.deepEqual(calls, [
      ["original", "preview", "旧草稿"], ["original", "scope-1", "旧草稿"], ["original", "preview", "旧草稿"],
    ]);
    await button("编辑").click();
    await name.waitFor();
    assert.equal(await name.inputValue(), row.name);
    await name.fill("新草稿");
    await save.click();
    await page.getByText("涉及 1 条规则", { exact: true }).waitFor();
    scope = 2;
    await button("确认保存").click();
    await page.getByText("涉及 2 条规则", { exact: true }).waitFor();
    assert.equal(row.name, "其他页面已保存");
    await button("确认保存").click();
    await name.waitFor({ state: "hidden" });
    assert.equal(row.name, "新草稿");
    assert.deepEqual(calls.slice(3), [
      ["new", "preview", "新草稿"], ["new", "scope-1", "新草稿"],
      ["new", "preview", "新草稿"], ["new", "scope-2", "新草稿"],
    ]);
    if (tunnel) {
      // Hold the actual write independently of the impact dialog and list refresh.
      const cancel = page.locator("button").filter({ hasText: /^取消$/ });
      await button("编辑").click();
      await name.fill("首次保存");
      await save.click();
      await button("返回编辑").click();
      await save.waitFor();
      assert.equal(await name.inputValue(), "首次保存");
      await save.click();
      await button("确认保存").waitFor();
      let release;
      const held = new Promise(resolve => { release = resolve; });
      const writes = [];
      await page.route("**/tunnel/update", async r => {
        const draft = r.request().postDataJSON();
        writes.push([draft.id, draft.impactStamp]);
        await held;
        return reply(r, {});
      });
      const busy = page.locator("button").filter({ hasText: /^更新中\.\.\.$/ });
      try {
        await Promise.all([
          page.waitForRequest(r => r.url().endsWith("/tunnel/update")),
          button("确认保存").click(),
        ]);
        await busy.waitFor();
        assert(await cancel.isDisabled());
        assert(await busy.isDisabled());
        assert(await name.isDisabled());
        await page.keyboard.press("Escape");
        await page.mouse.click(5, 5);
        assert(await name.isVisible());
      } finally {
        release();
      }
      await name.waitFor({ state: "hidden" });
      assert.deepEqual(writes, [[row.id, "scope-2"]]);
      await page.getByRole("button", { name: "编辑", exact: true }).nth(1).click();
      assert.equal(await name.inputValue(), "另一隧道");
      await name.fill("尚未提交");
      assert(await cancel.isEnabled());
      console.log("tunnel save locked, next draft editable");
    }
    if (kind === "forward") {
      const hint = "请重新编辑转发规则并确认隧道交接。";
      Object.assign(row, { status: 0, effectiveEngine: "nftables", forwardEngine: "nftables",
        engineOperationId: "edit-2", engineOperationPhase: "FAILED" });
      let handoff = true;
      await page.route("**/engine-operation/status?**", r => reply(r, {
        operation: { opId: row.engineOperationId, phase: "FAILED", operationKind: "edit",
          failureCategory: "DEFINITE_NOT_APPLIED", retryHint: handoff ? hint : undefined },
        nodes: [], availableActions: handoff ? [] : ["retry"],
      }));
      await page.reload();
      await page.getByText("引擎进度", { exact: true }).first().click();
      await page.getByText(hint, { exact: true }).waitFor();
      assert.equal(await button("重试下发").count(), 0);
      handoff = false;
      await button("刷新状态").click();
      await button("重试下发").waitFor();
      assert.equal(await page.getByText(hint, { exact: true }).count(), 0);
      console.log("handoff guidance and same-tunnel retry kept separate");
    }
    assert.deepEqual(errors, []);
    console.log(kind, "stale draft kept, original version retained, changed scope reconfirmed");
  } catch (err) {
    console.error(kind, calls, errors, (await page.locator("body").innerText()).slice(-420));
    throw err;
  } finally {
    await page.close();
  }
}

(async () => {
  const { server } = start();
  if (!server.listening) await require("node:events").once(server, "listening");
  const browser = await chromium.launch({ executablePath: process.env.CHROME_PATH });
  try {
    const origin = "http://127.0.0.1:" + server.address().port;
    for (const kind of ["forward", "forward-chain", "tunnel"]) await check(browser, origin, kind);
  } finally {
    await browser.close();
    server.close();
  }
})().catch(err => { console.error(err); process.exitCode = 1; });
