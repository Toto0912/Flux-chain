const { chromium } = require("playwright");
const assert = require("node:assert/strict");
const start = require("./segmented-topology.cjs");

(async () => {
  const { server } = start();
  if (!server.listening) await require("node:events").once(server, "listening");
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
    const url = "http://127.0.0.1:" + server.address().port + "/node";
    await page.goto(url);
    await page.getByText(/nft DRAINING/).first().waitFor();
    await page.getByText("编辑", { exact: true }).first().click();
    await page.getByRole("button", { name: "重试迁回" }).waitFor();
    assert.equal(await page.getByLabel("屏蔽 HTTP").isDisabled(), true);
    await page.unroute("**/node/list");
    const node = { id: 1, name: "node-1", ip: "192.0.2.1", serverIp: "192.0.2.1",
      portSta: 10000, portEnd: 20000, status: 1, nftEnabled: true, nftAdminState: "READY",
      http: 0, tls: 1, socks: 0, nftLiveCapability: { state: "READY", fresh: true, activeVerified: true, ipv4Ready: true,
        localAddresses: ["10.0.0.5", "10.0.0.6", "172.17.0.1", "2001:db8::1"], protocolBlockIPv4: true, protocolBlockIPv6: false, protocolState: { verifiedFamilies: [4] } } };
    await page.route("**/node/list", route => route.fulfill({ json: { code: 0, data: [node] } }));
    let submitted;
    await page.route("**/node/update", route => {
      submitted = route.request().postDataJSON();
      node.protocolPending = true;
      return route.fulfill({ json: { code: -1, msg: "IPv4 协议屏蔽能力未就绪" } });
    });
    const edit = async () => {
      await page.goto(url);
      await page.getByText("编辑", { exact: true }).first().click();
      await page.getByText(/首个数据段/).waitFor();
    };
    node.nftLiveCapability.activeVerified = false;
  await edit();
  await page.getByText("环境：待复检", { exact: true }).waitFor();
  await page.getByText(/协议屏蔽能力.*IPv4 待复检/).waitFor();
  node.nftLiveCapability.activeVerified = true;
  for (const mode of ["light","dark","system"]) {
      await page.evaluate(theme => localStorage.setItem("fluxchain-theme", theme), mode);
      await edit();
      await page.getByText(/协议屏蔽能力.*IPv4 可用.*IPv6 待复检/).waitFor();
      assert.equal(await page.getByLabel("屏蔽 TLS").isChecked(), true);
      assert.equal(await page.getByLabel("屏蔽 HTTP").isChecked(), false);
      assert.equal(await page.getByLabel("屏蔽 SOCKS").isChecked(), false);
    }
    const local = page.getByLabel("转发链本机 IP");
    const exit = page.getByLabel("转发链出口源 IP");
    assert.equal(await local.inputValue(), "");
    assert.equal(await exit.inputValue(), "");
    assert.equal(await exit.locator('option[value="2001:db8::1"]').count(), 0);
    await exit.selectOption("10.0.0.6");
    await local.selectOption("10.0.0.5");
    await page.getByLabel("屏蔽 HTTP").press("Space");
    await page.getByRole("button", { name: "确定", exact: true }).click();
    await page.getByText("IPv4 协议屏蔽能力未就绪", {exact:true}).first().waitFor();
    await page.getByText("协议待核对", {exact:true}).first().waitFor();
    assert.deepEqual([submitted.http, submitted.tls, submitted.socks], [1,1,0]);
    assert.equal(submitted.nftLocalIp, "10.0.0.5");
    assert.equal(submitted.serverIp, "192.0.2.1");
    assert.equal(submitted.nftExitIp, "10.0.0.6");
    node.nftLocalIp = "10.0.0.5";
    node.nftExitIp = "10.0.0.6";
    await edit();
    assert.equal(await local.inputValue(), node.nftLocalIp);
    assert.equal(await exit.inputValue(), node.nftExitIp);
    await local.selectOption("");
    await page.getByRole("button", { name: "确定", exact: true }).click();
    await page.getByText("IPv4 协议屏蔽能力未就绪", {exact:true}).first().waitFor();
    assert.equal(submitted.nftLocalIp, "");
    assert.equal(Object.hasOwn(submitted, "nftExitIp"), false);
    node.nftLiveCapability.localAddresses = ["10.0.0.5"];
    await edit();
    assert.equal(await exit.inputValue(), node.nftExitIp);
    assert.equal(await exit.locator('option:checked').isDisabled(), true);
    await exit.selectOption("");
    await page.getByRole("button", { name: "确定", exact: true }).click();
    await page.getByText("IPv4 协议屏蔽能力未就绪", {exact:true}).first().waitFor();
    assert.equal(submitted.nftExitIp, "");
    assert.equal(Object.hasOwn(submitted, "nftLocalIp"), false);
    console.log("exit address, listener independence, missing NIC, explicit reset passed");
    await page.unroute("**/node/update");
    await page.route("**/node/update", route => route.abort("failed"));
    await edit();
    await page.getByRole("button", { name: "确定", exact: true }).click();
    await page.getByText(/未收到保存结果/).first().waitFor();
    node.status = 0;
    await edit();
    for (const key of ["HTTP","TLS","SOCKS"]) assert(await page.getByLabel("屏蔽 "+key).isDisabled());
    node.status = 1;
    delete node.http;
    await edit();
    await page.getByText(/协议设置不完整/).first().waitFor();
    assert(await page.getByLabel("屏蔽 HTTP").isDisabled());
    console.log("protocol switches, themes, missing settings, offline and unconfirmed response passed");
    // The badge counts detached rules, including those beyond the first page.
    const ok = (route, data) => route.fulfill({ json: { code: 0, data } });
    let count = 0;
    await page.route("**/forward/list", route => ok(route, []));
    await page.route("**/tunnel/user/tunnel", route => ok(route, []));
    await page.route("**/forward/pending-cleanup/count", route => ok(route, count));
    await page.route("**/forward/pending-cleanup?after=*", route => ok(route, [{
      id: 93200, ruleName: "广州游戏专线", pendingNodes: [7801, 7802], retirableNodes: [7801],
      nodeNames: { 7801: "广州入口", 7802: "东京出口" },
    }]));
    const cleanup = page.getByRole("button", { name: /^节点清理记录/ });
    const badge = cleanup.locator("..").locator(":scope > span");
    await page.goto(new URL("/forward", url).href);
    await cleanup.waitFor();
    assert.equal(await badge.count(), 0);
    for (const [total, expected] of [[1, "1"], [99, "99"], [100, "99+"], [101, "99+"]]) {
      count = total;
      await page.reload();
      await page.getByRole("button", { name: `节点清理记录，共 ${total} 条` }).waitFor();
      assert.equal(await badge.textContent(), expected);
    }
    await cleanup.click();
    await page.getByText("节点清理记录（101 条）").waitFor();
    await page.getByText("规则「广州游戏专线」 · 等待节点清理").waitFor();
    await page.getByRole("button", { name: "确认节点「广州入口」退役" }).waitFor();
    await page.getByText("节点「东京出口」", { exact: true }).waitFor();
    assert.doesNotMatch(await page.locator("body").innerText(), /93200|7801|7802/);
    console.log("cleanup badge boundaries, exact total and named confirmations passed");
    assert.deepEqual(errors, []);
    console.log("DRAINING badge and recovery action passed");
  } finally {
    await browser.close();
    server.close();
  }
})().catch(error => { console.error(error); process.exitCode=1; });
