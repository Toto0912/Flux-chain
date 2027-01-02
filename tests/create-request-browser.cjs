const { chromium } = require("playwright");
const assert = require("node:assert/strict");
const start = require("./segmented-topology.cjs");

async function exercise(browser, origin, kind) {
  const page = await browser.newPage({ viewport: { width: 1360, height: 980 } });
  const chain = kind === "forward-chain";
  const add = chain ? "创建转发链" : "新增";
  const create = chain ? "创建转发链" : "创建转发";
  const success = chain ? "转发链已创建" : "创建成功";
  const errors = [], calls = [];
  const url = origin + "/" + kind;
  const dialog = page.getByRole("dialog");
  const button = (root, name) => root.getByRole("button", { name, exact: typeof name === "string" });
  const open = async () => {
    // The create button is enabled before the initial chain and node queries settle.
    if (chain) await page.getByText("还没有转发链，创建一条链路开始配置。").waitFor();
    await button(page, add).first().click();
  };
  const reply = (r, data, code = 0, msg = "ok") => r.fulfill({ json: { code, data, ts: Date.now(), msg } });
  async function select(label, key, multi = false) {
    await button(dialog, label).click();
    const item = page.locator('[role="option"][data-key="' + key + '"]');
    await item.click();
    if (multi) {
      await page.locator('[role="option"][aria-selected="true"][data-key="' + key + '"]').waitFor();
      await dialog.locator("header").first().click({ position: { x: 24, y: 24 } });
    }
    await item.waitFor({ state: "detached" });
  }
  async function fill(name, target) {
    if (chain) {
      // Filling during the modal's entrance can scroll the form after the
      // entry list opens. HeroUI dismisses the list on that scroll.
      const nameField = dialog.getByLabel("转发链名称").first();
      await nameField.waitFor();
      await page.waitForFunction(() => {
        const wrapper = document.querySelector('[role="dialog"]')?.closest('[data-slot="wrapper"]');
        if (!wrapper) return false;
        const { opacity, transform } = getComputedStyle(wrapper);
        return opacity === "1" && (transform === "none" || new DOMMatrixReadOnly(transform).isIdentity);
      });
      await nameField.fill(name);
      const entry = button(dialog, /入口服务器/);
      await select(/入口服务器/, 1);
      await entry.filter({ hasText: "Node 1 · 192.0.2.1" }).waitFor();
      await select(/第 1 跳候选服务器/, 2, true);
      await select(/第 2 跳候选服务器/, 3, true);
    } else {
      await dialog.getByPlaceholder("请输入转发名称").fill(name);
      await select(/选择隧道/, 4);
    }
    await dialog.locator("textarea").first().fill(target);
  }
  async function pending() {
    await open();
    await fill("Rule A", "192.0.2.10:2222");
    await button(dialog, create).click();
    await dialog.waitFor({ state: "hidden" });
    await button(page, "查询原请求").waitFor();
  }
  async function choose() {
    const count = calls.length;
    await open();
    await button(dialog, "查询原请求").waitFor();
    await button(dialog, "另行新增").waitFor();
    assert.equal(await dialog.locator("textarea").count(), 0);
    assert.equal(calls.length, count);
  }

  try {
    page.setDefaultTimeout(8000);
    page.on("pageerror", e => errors.push(e.message));
    await page.route("**/*", r => r.request().url().startsWith(origin + "/") ? r.continue() : r.abort());
    await page.route("**/forward/list", r => reply(r, []));
    await page.route("**/forward-chain/list", r => reply(r, []));
    await page.route("**/node/list", r => reply(r, [1, 2, 3].map(id => ({
      id, status: 1, portSta: 11000, portEnd: 32000, serverIp: "192.0.2." + id, name: "Node " + id,
    }))));
    await page.route("**/tunnel/user/tunnel", r => reply(r, [{ id: 4, name: "入口", type: 1 }]));
    await page.route("**/forward/pending-cleanup/count", r => reply(r, 0));
    await page.route("**/config/**", r => reply(r, { app_name: "FluxChain" }));
    await page.route("**/preflight**", r => reply(r, { eligible: true, affectedNodes: [] }));
    await page.route("**/" + kind + "/create", r => {
      const body = r.request().postDataJSON();
      calls.push(body);
      if (body.requestStatus && calls.length === 9) return reply(r, { phase: "ENDED", replayed: true }, -1, "原创建操作已结束，请在原规则中核实结果");
      if (body.requestStatus) return reply(r, { replayed: true }, 0, "原请求已处理，请查看原规则");
      if (body.name === "Rule A") return reply(r, { id: 41 }, 202, "已受理，等待节点确认");
      if (body.name === "Rule C" && calls.length === 5) return r.abort("connectionfailed");
      if (body.name === "Rule C" && body.remoteAddr !== "192.0.2.30:4444") return reply(r, null, 409, "同一请求的内容已变化");
      return reply(r, { id: 42 });
    });

    await page.goto(url);
    await pending();
    await choose();
    await dialog.getByText("取消", { exact: true }).click();
    await dialog.waitFor({ state: "hidden" });
    assert.equal(calls.length, 1);
    await page.reload();
    await choose();
    await button(dialog, "查询原请求").click();
    await page.getByText("原请求已处理，请查看原规则", { exact: true }).first().waitFor();
    assert.equal(await page.getByText(success, { exact: true }).count(), 0);
    assert.deepEqual(calls[1], { requestStatus: true, requestId: calls[0].requestId });

    await pending();
    await page.goto(origin + (chain ? "/forward" : "/forward-chain"));
    await page.goto(url);
    await choose();
    await button(dialog, "另行新增").click();
    await fill("Rule B", "192.0.2.20:3333");
    assert.equal(calls.length, 3);
    await button(dialog, create).click();
    await dialog.waitFor({ state: "hidden" });
    await page.getByText(success, { exact: true }).first().waitFor();
    assert.equal(calls[3].remoteAddr, "192.0.2.20:3333");
    assert.equal(calls[3].name, "Rule B");
    assert.match(calls[3].requestId, /^[a-f0-9]{32}$/);
    assert.notEqual(calls[3].requestId, calls[2].requestId);

    // With no receipt at all, preserve the original ID and submit the
    // actual body so the panel can still detect a changed request.
    await open();
    await fill("Rule C", "192.0.2.30:4444");
    await button(dialog, create).click();
    const retry = button(dialog, "按原请求重试");
    const target = dialog.locator("textarea").first();
    await retry.waitFor();
    await target.fill("192.0.2.30:5555");
    await retry.click();
    await page.getByText("同一请求的内容已变化", { exact: true }).first().waitFor();
    await target.fill("192.0.2.30:4444");
    await retry.click();
    await dialog.waitFor({ state: "hidden" });
    assert.equal(calls.length, 7);
    assert.equal(calls[5].requestId, calls[4].requestId);
    assert.equal(calls[5].remoteAddr, "192.0.2.30:5555");
    assert.deepEqual(calls[6], calls[4]);
    await pending();
    await button(page, "查询原请求").click();
    await page.getByText("原创建操作已结束，请在原规则中核实结果", { exact: true }).first().waitFor();
    await button(page, "查询原请求").waitFor({ state: "detached" });
    assert.deepEqual(calls[8], { requestStatus: true, requestId: calls[7].requestId });
    assert.deepEqual(errors, []);
    console.log(kind, "accepted request, cancel, reload, lookup, new ID, lost reply and changed content passed");
  } finally {
    await page.close();
  }
}

(async () => {
  const { server } = start();
  if (!server.listening) await require("node:events").once(server, "listening");
  const browser = await chromium.launch({ executablePath: process.env.CHROME_PATH });
  try {
    for (const kind of ["forward", "forward-chain"]) {
      await exercise(browser, "http://127.0.0.1:" + server.address().port, kind);
    }
  } finally {
    await browser.close();
    server.close();
  }
})().catch(error => { console.error(error); process.exitCode = 1; });
