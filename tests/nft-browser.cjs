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
    const draining = { id: 1, name: "node-1", ip: "192.0.2.1", serverIp: "192.0.2.1",
      portSta: 10000, portEnd: 20000, status: 1, http: 0, tls: 0, socks: 0,
      nftEnabled: true, nftAdminState: "READY", nftActiveCount: 3 };
    const updates = [];
    await page.route("**/node/list", route => route.fulfill({ json: { code: 0, data: [draining] } }));
    await page.route("**/node/nft/impact", route => route.fulfill({ json: {
      code: 0, data: { nodeId: 1, impactStamp: "scope-1", chainCount: 1, forwardCount: 2, pausedForwardCount: 1, rules: [
        { kind: "forward", id: 1, name: "网站", status: 1 },
        { kind: "forward", id: 2, name: "备用", status: 0 },
        { kind: "chain", id: 1, name: "游戏专线", status: 1 },
      ] } } }));
    await page.route("**/node/update", route => {
      updates.push(route.request().postDataJSON());
      draining.nftEnabled = false;
      draining.nftAdminState = "DRAINING";
      delete draining.nftDrain;
      return route.fulfill({ json: { code: 202, msg: "已受理，将在后台迁回 GOST" } });
    });
    const url = "http://127.0.0.1:" + server.address().port + "/node";
    await page.goto(url);
    await page.getByText("编辑", { exact: true }).first().click();
    await page.getByLabel("开启 nftables 转发").press("Space");
    await page.getByText(/将在后台逐条迁回 GOST/).waitFor();
    const affected = page.getByRole("list", { name: "受影响的规则" });
    assert.deepEqual(await affected.getByRole("listitem").allTextContents(),
      ["普通转发 #1网站已启用", "普通转发 #2备用已暂停", "转发链 #1游戏专线已启用"]);
    await page.getByRole("button", { name: "确定", exact: true }).click();
    await page.getByRole("dialog").waitFor({ state: "hidden" });
    await page.getByText("后台迁回 GOST · 剩余 3 条").waitFor();
    assert.equal(updates.length, 1);
    assert.deepEqual(updates[0], {id: 1, original: {nftEnabled: true}, changes: {nftEnabled: false}, impactStamp: "scope-1"});
    const retry = page.getByRole("button", { name: "立即重试", exact: true });
    assert.equal(await retry.count(), 0);
    await page.getByText("编辑", { exact: true }).first().click();
    assert.equal(await page.getByLabel("屏蔽 HTTP").isDisabled(), true);
    assert.equal(await page.getByLabel("开启 nftables 转发").isDisabled(), true);
    await page.getByRole("dialog").getByText("取消", { exact: true }).click();
    await page.getByRole("dialog").waitFor({ state: "hidden" });
    draining.nftActiveCount = 1;
    await page.reload();
    await page.getByText("后台迁回 GOST · 剩余 1 条").waitFor();
    assert.equal(updates.length, 1);
    assert.equal(await retry.count(), 0);
    draining.nftDrain = { attention: true, message: "「游戏链」出口离线" };
    await page.reload();
    await page.getByText(/「游戏链」出口离线/).waitFor();
    await retry.click();
    await retry.waitFor({ state: "hidden" });
    assert.deepEqual(updates[1], { id: 1, drainOnly: true });
    draining.nftActiveCount = 0;
    await page.reload();
    await page.getByText(/正在核对旧资源/).waitFor();
    assert.equal(await retry.count(), 0);
    draining.nftAdminState = "OFF";
    await page.reload();
    await page.getByText("编辑", { exact: true }).first().waitFor();
    assert.equal(await page.getByText(/正在核对旧资源|后台迁回 GOST|nft DRAINING/).count(), 0);
    assert.equal(updates.length, 2);
    await page.unroute("**/node/nft/impact");
    await page.unroute("**/node/update");
    await page.unroute("**/node/list");
    const node = { id: 1, name: "node-1", ip: "192.0.2.1", serverIp: "192.0.2.1",
      portSta: 10000, portEnd: 20000, status: 1, nftEnabled: true, nftAdminState: "READY",
      http: 0, tls: 1, socks: 0, nftLiveCapability: { state: "READY", fresh: true, activeVerified: true, ipv4Ready: true,
        localAddresses: ["10.0.0.5", "10.0.0.6", "172.17.0.1", "2001:db8::1"], protocolBlockIPv4: true, protocolBlockIPv6: false, protocolState: { verifiedFamilies: [4] } } };
    await page.route("**/node/list", route => route.fulfill({ json: { code: 0, data: [node] } }));
    let submitted;
    await page.route("**/node/update", route => {
      submitted = route.request().postDataJSON();
      if (submitted.changes.http === 1) {
        node.protocolPending = true;
        return route.fulfill({ json: { code: -1, msg: "协议屏蔽设置未确认，请检查节点后重试", data: { protocolAttempted: true } } });
      }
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
    await page.getByText(/协议屏蔽设置未确认/).first().waitFor();
    await page.getByRole("dialog").waitFor({ state: "hidden" });
    await page.getByText("协议待核对", {exact:true}).first().waitFor();
    assert.deepEqual(submitted, {id: node.id, original: {http: 0, nftLocalIp: "", nftExitIp: ""},
      changes: {http: 1, nftLocalIp: "10.0.0.5", nftExitIp: "10.0.0.6"}});
    node.nftLocalIp = "10.0.0.5";
    node.nftExitIp = "10.0.0.6";
    await edit();
    assert.equal(await local.inputValue(), node.nftLocalIp);
    assert.equal(await exit.inputValue(), node.nftExitIp);
    await local.selectOption("");
    await page.getByRole("button", { name: "确定", exact: true }).click();
    await page.getByText("IPv4 协议屏蔽能力未就绪", {exact:true}).first().waitFor();
    assert.deepEqual(submitted, { id: node.id, changes: { nftLocalIp: "" }, original: { nftLocalIp: node.nftLocalIp } });
    node.nftLiveCapability.localAddresses = ["10.0.0.5"];
    await edit();
    assert.equal(await exit.inputValue(), node.nftExitIp);
    assert.equal(await exit.locator('option:checked').isDisabled(), true);
    await exit.selectOption("");
    await page.getByRole("button", { name: "确定", exact: true }).click();
    await page.getByText("IPv4 协议屏蔽能力未就绪", {exact:true}).first().waitFor();
    assert.deepEqual(submitted, { id: node.id, changes: { nftExitIp: "" }, original: { nftExitIp: node.nftExitIp } });
    console.log("exit address, listener independence, missing NIC, explicit reset passed");
    await page.unroute("**/node/update");
    await page.route("**/node/update", route => route.abort("failed"));
    await edit();
    await page.getByRole("button", { name: "确定", exact: true }).click();
    await page.getByText(/未收到保存结果/).first().waitFor();
    await page.getByRole("dialog").waitFor({ state: "hidden" });
    node.status = 0;
    await edit();
    for (const key of ["HTTP","TLS","SOCKS"]) assert(await page.getByLabel("屏蔽 "+key).isDisabled());
    node.status = 1;
    delete node.http;
    await edit();
    await page.getByText(/协议设置不完整/).first().waitFor();
    assert(await page.getByLabel("屏蔽 HTTP").isDisabled());
    console.log("protocol switches, themes, missing settings, offline and unconfirmed response passed");
    // A preview authorizes exactly one reviewed set of rules. Refreshing it
    // must leave the draft open and wait for an explicit second submission.
    node.http = 0;
    node.nftEnabled = true;
    let reviews = 0;
    const nodeAttempts = [];
    await page.unroute("**/node/update");
    await page.route("**/node/nft/impact", route => route.fulfill({ json: { code: 0, data: {
      nodeId: node.id, impactStamp: "review-" + (++reviews), chainCount: 0, forwardCount: reviews === 1 ? 1 : 2, pausedForwardCount: 1,
      rules: [{ kind: "forward", id: reviews, name: "备用线路" + reviews, status: 0 },
        ...(reviews === 1 ? [] : [{ kind: "forward", id: 4, name: "日常", status: 1 }])],
    }}}));
    await page.route("**/node/update", route => {
      nodeAttempts.push(route.request().postDataJSON());
      return route.fulfill({ json: nodeAttempts.length <= 2 ?
        { code: 409, msg: "影响范围已变化", data: { reviewAgain: true } } : { code: 0 } });
    });
    await edit();
    const nodeName = page.getByPlaceholder("请输入节点名称");
    await nodeName.fill("保留草稿");
    await page.getByLabel("开启 nftables 转发").press("Space");
    await page.getByText(/1 条普通规则/).waitFor();
    const save = page.getByRole("button", { name: "确定", exact: true });
    await save.click();
    await page.getByText(/2 条普通规则/).waitFor();
    assert.equal(await nodeName.inputValue(), "保留草稿");
    assert.equal(nodeAttempts.length, 1);
    await affected.getByText("备用线路2").waitFor();
    const draftInput = await nodeName.elementHandle(), desktop = page.viewportSize();
    await page.setViewportSize({ width: 390, height: 850 });
    await page.locator("nav[aria-label='主导航']").waitFor({ state: "attached" });
    assert(await draftInput.evaluate(el => el.isConnected));
    assert.equal(await nodeName.inputValue(), "保留草稿");
    assert.equal(reviews, 2);
    await save.click();
    await affected.getByText("备用线路3").waitFor();
    await page.setViewportSize(desktop);
    await page.locator("aside").waitFor({ state: "visible" });
    assert(await draftInput.evaluate(el => el.isConnected));
    assert.equal(await affected.getByText("备用线路2").count(), 0);
    assert.equal(await nodeName.inputValue(), "保留草稿");
    assert.equal(nodeAttempts.length, 2);
    await save.click();
    await page.getByRole("dialog").waitFor({ state: "hidden" });
    assert.deepEqual(nodeAttempts.map(a => a.impactStamp), ["review-1", "review-2", "review-3"]);
    await edit();
    await nodeName.fill("仅改名称");
    await save.click();
    await page.getByRole("dialog").waitFor({ state: "hidden" });
    assert.deepEqual(nodeAttempts[3], { id: node.id, original: { name: node.name }, changes: { name: "仅改名称" } });
    console.log("node rename, impact refresh including equal-count replacement across layouts, explicit reconfirmation passed");

    node.nftEnabled = false;
    node.protocolPending = false;
    const ips = page.getByRole("dialog").locator("textarea").first();
    for (const raw of ["192.0.2.1, 192.0.2.2", "192.0.2.1,192.0.2.2"]) {
      node.ip = raw;
      await edit();
      assert.equal(await ips.inputValue(), "192.0.2.1\n192.0.2.2");
      await ips.fill("192.0.2.1\n192.0.2.3");
      await save.click();
      await page.getByRole("dialog").waitFor({ state: "hidden" });
      assert.deepEqual(nodeAttempts.at(-1), { id: node.id, original: { ip: raw }, changes: { ip: "192.0.2.1,192.0.2.3" } });
    }
    node.ip = "192.0.2.1, 192.0.2.2";
    await edit();
    await nodeName.fill("待保存");
    const http = page.getByLabel("屏蔽 HTTP"), nft = page.getByLabel("开启 nftables 转发");
    await http.press("Space");
    await nft.press("Space");
    const sent = nodeAttempts.length;
    await save.click();
    await page.getByText(/协议屏蔽与 nftables 开关需分开保存/).first().waitFor();
    assert.equal(nodeAttempts.length, sent);
    assert.equal(await nodeName.inputValue(), "待保存");
    assert(await http.isChecked() && await nft.isChecked());
    await http.press("Space");
    await save.click();
    await page.getByRole("dialog").waitFor({ state: "hidden" });
    assert.equal(nodeAttempts.length, sent + 1);
    assert.deepEqual(nodeAttempts.at(-1), { id: node.id, original: { name: node.name, nftEnabled: false },
      changes: { name: "待保存", nftEnabled: true } });
    console.log("multi-IP raw originals, omitted unchanged addresses and mixed draft protection passed");
    // The same rejection can occur before or after SetProtocol.
    await page.unroute("**/node/update");
    const protocolEdits = [];
    await page.route("**/node/update", route => {
      const data = route.request().postDataJSON();
      protocolEdits.push(data);
      if (data.changes.portSta === 14000) return route.fulfill({ json: { code: 0 } });
      return route.fulfill({ json: { code: -1, msg: "新端口范围不包含已预留端口 14501",
        data: { protocolAttempted: protocolEdits.length > 1 } } });
    });
    const minimum = page.getByPlaceholder("1000", { exact: true });
    const tls = page.getByLabel("屏蔽 TLS");
    await edit();
    await nodeName.fill("新名称");
    await minimum.fill("16000");
    await tls.press("Space");
    await save.click();
    await page.getByText(/新端口范围不包含/).first().waitFor();
    assert.equal(await nodeName.inputValue(), "新名称");
    assert.equal(await minimum.inputValue(), "16000");
    assert.equal(await tls.isChecked(), false);
    assert.equal(protocolEdits.length, 1);
    await minimum.fill("14000");
    await save.click();
    await page.getByRole("dialog").waitFor({ state: "hidden" });
    assert.deepEqual(protocolEdits[1], { id: node.id, original: { name: node.name, portSta: 10000, tls: 1 },
      changes: { name: "新名称", portSta: 14000, tls: 0 } });
    await edit();
    await minimum.fill("16000");
    await tls.press("Space");
    await save.click();
    await page.getByRole("dialog").waitFor({ state: "hidden" });
    assert.equal(protocolEdits.length, 3);
    console.log("node protocol precheck retains draft, corrected save and post-dispatch verification passed");
    // The badge counts detached rules, including those beyond the first page.
    const ok = (route, data) => route.fulfill({ json: { code: 0, data } });
    let count = 0;
    await page.route("**/forward/list", route => ok(route, []));
    await page.route("**/tunnel/user/tunnel", route => ok(route, []));
    await page.route("**/forward/pending-cleanup/count", route => ok(route, count));
    await page.route("**/forward/pending-cleanup?after=*", route => ok(route, [{
      id: 93200, ruleName: "广州游戏专线", stopPending: true, pendingNodes: [7801, 7802], retirableNodes: [7801],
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
    const full = page.viewportSize();
    await page.setViewportSize({ width: 800, height: 820 });
    await cleanup.hover();
    const tooltip = page.locator("#node-cleanup-tooltip");
    await tooltip.waitFor();
    assert.ok(await tooltip.evaluate(element => {
      const { left, right, top, bottom } = element.getBoundingClientRect();
      const sidebar = document.querySelector("aside")?.getBoundingClientRect();
      const edge = sidebar && sidebar.left <= 0 && sidebar.right < innerWidth ? sidebar.right : 0;
      return left >= edge && right <= innerWidth && top >= 0 && bottom <= innerHeight;
    }), "cleanup tooltip must fit beside the sidebar");
    await page.setViewportSize(full);
    await cleanup.click();
    await page.getByText("节点清理记录（101 条）").waitFor();
    const record = page.getByText("规则「广州游戏专线」", { exact: true }).locator("..");
    await record.getByText("停流待确认", { exact: true }).waitFor();
    await record.getByText("等待节点清理", { exact: true }).waitFor();
    await page.getByRole("button", { name: "确认节点「广州入口」退役" }).waitFor();
    await page.getByText("节点「东京出口」", { exact: true }).waitFor();
    assert.doesNotMatch(await page.locator("body").innerText(), /93200|7801|7802/);
    console.log("cleanup badge boundaries, exact total and named confirmations passed");
    // Offline state and the last reported version must be kept distinct.
    const panel = await browser.newPage();
    panel.setDefaultTimeout(8000);
    panel.on("pageerror", error => errors.push(error.message));
    const replies = [];
    let connected;
    const handshake = new Promise(resolve => { connected = resolve; });
    await panel.route("**/node/monitor-ticket", route => {
      assert.equal(route.request().method(), "POST");
      return route.fulfill({ json: { code: 0, data: {ticket: "short-monitor-ticket"} } });
    });
    const status = { ...node, status: 0, version: "1.2.7" };
    let reads = 0;
    await panel.route("**/node/list", route => {
      reads++;
      return route.fulfill({ json: { code: 0, data: [status] } });
    });
    await panel.routeWebSocket(/\/system-info\?/, ws => {
      replies.push(ws);
      connected(new URL(ws.url()));
    });
    await panel.goto(url);
    const oldHint = panel.getByText(/上次记录为 v1/);
    await oldHint.waitFor();
    assert.match(await oldHint.textContent(), /\/node\/v2\/ws/);
    // Ticket issuance and the node list load independently.
    let timer;
    const endpoint = await Promise.race([handshake, new Promise((_, fail) => {
      timer = setTimeout(() => fail(new Error("monitor handshake timed out")), 8000);
    })]).finally(() => clearTimeout(timer));
    assert.deepEqual([...endpoint.searchParams.keys()].sort(), ["ticket", "type"]);
    assert.equal(endpoint.searchParams.get("ticket"), "short-monitor-ticket");
    assert.equal(replies.length, 1);
    replies[0].send(JSON.stringify({ id: "1", type: "status", data: 1, version: "2.0.0" }));
    await panel.getByText("控制在线", { exact: true }).first().waitFor();
    await panel.getByText("2.0.0", { exact: true }).first().waitFor();
    assert.equal(await oldHint.count(), 0);
    // No offline delta is available when the monitor itself lost its connection.
    status.version = "2.0.0";
    await replies[0].close();
    await panel.getByText("控制离线", { exact: true }).first().waitFor();
    assert.equal(reads, 2);
    assert.equal(await oldHint.count(), 0);
    // The connection dropped. An automatic retry is still waiting for its
    // ticket when the admin comes back and asks to reconnect immediately.
    let release;
    const stalled = new Promise(resolve => { release = resolve; });
    let attempts = 0;
    await panel.route("**/node/monitor-ticket", async route => {
      const index = ++attempts;
      if (index === 1) await stalled;
      return route.fulfill({ json: { code: 0, data: { ticket: "retry-" + index } } });
    });
    const reconnect = panel.getByRole("button", { name: "立即重连" });
    await replies[1].close();
    await reconnect.waitFor();
    const request = panel.waitForRequest("**/node/monitor-ticket");
    await panel.evaluate(() => window.dispatchEvent(new Event("online")));
    await request;
    await panel.evaluate(() => document.dispatchEvent(new Event("visibilitychange")));
    await reconnect.click();
    await reconnect.waitFor({ state: "hidden" });
    release();
    assert.equal(attempts, 2);
    assert.equal(replies.length, 3);
    assert.equal(new URL(replies[2].url()).searchParams.get("ticket"), "retry-2");
    await panel.close();
    console.log("legacy version guidance, live upgrade and disconnected monitor refresh passed");

    const guest = await browser.newPage();
    guest.on("pageerror", error => errors.push(error.message));
    guest.setDefaultTimeout(8000);
    await guest.route("**/captcha/check", route =>
      route.fulfill({ json: { code: 503, msg: "面板维护中", data: null } }));
    await guest.goto(new URL("/?guest=1", url).href);
    await guest.getByPlaceholder("请输入用户名").fill("fixture");
    await guest.getByPlaceholder("请输入密码").fill("fixture");
    await guest.getByRole("button", {name:"登录", exact:true}).click();
    await guest.getByText(/面板维护中，维护结束后/).first().waitFor();
    assert.doesNotMatch(await guest.locator("body").innerText(), /检查验证码状态失败/);
    assert.equal(await guest.evaluate(() => localStorage.getItem("token")), null);
    await guest.route("**/captcha/check", route => route.fulfill({ json: { code: 0, data: 0 } }));
    const loginAttempts = [];
    await guest.route("**/user/login", route => {
        loginAttempts.push(route.request().postDataJSON());
        return route.fulfill({ json: { code: -1, msg: "账号或密码错误" } });
    });
    await guest.getByPlaceholder("请输入用户名").fill(" member");
    await guest.getByPlaceholder("请输入密码").fill("五个字符短");
    await guest.getByRole("button", {name:"登录", exact:true}).click();
    await guest.getByText("账号或密码错误").first().waitFor();
    assert.equal(loginAttempts.length, 1);
    assert.equal(loginAttempts[0].username, " member");
    assert.equal(loginAttempts[0].password, "五个字符短");
    console.log("legacy login sends the original name and short password exactly once");
    await guest.close();
    console.log("maintenance is not a captcha failure, no login or saved credentials");
    assert.deepEqual(errors, []);
    console.log("Background drain, single submission, progress, attention-only retry and final OFF passed");
  } finally {
    await browser.close();
    server.close();
  }
})().catch(error => { console.error(error); process.exitCode=1; });
