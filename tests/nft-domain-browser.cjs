const { chromium } = require("playwright");
const assert = require("node:assert/strict");
const start = require("./segmented-topology.cjs");

(async () => {
  const { server } = start();
  if (!server.listening) await require("node:events").once(server, "listening");
  const browser = await chromium.launch({ executablePath: process.env.CHROME_PATH });
  const page = await browser.newPage();
  const errors = [];
  page.on("pageerror", e => errors.push(e.message));
  page.setDefaultTimeout(8000);
  try {
    const origin = "http://127.0.0.1:" + server.address().port;
    const ok = (route, data) => route.fulfill({ json: { code: 0, data } });
    let saved, readFailure = false;
    const config = { app_name: "FluxChain", nft_dns_refresh_interval: "60", nftDnsPending: "false",
      node_offline_authority_hours: "6", node_offline_unconfirmed_mib: "128", protectionRevision: "1" };
    let protection;
    await page.route("**/config/protection", r => ok(r, protection ?? {}));
    await page.route("**/config/list", r => readFailure ?
      r.fulfill({json:{code:1,msg:"unavailable"}}) : ok(r, config));
    await page.route("**/config/update", r => {
      saved = r.request().postDataJSON();
      Object.assign(config, saved.changes, { nftDnsPending: "true" });
      return ok(r, {});
    });
    await page.goto(origin + "/config");
    const interval = page.getByLabel("DNS 刷新时间（秒）", { exact: true });
    assert.equal(await interval.inputValue(), "60");
    const policyProgress = page.getByTestId("protection-progress");
    await policyProgress.getByText("暂时无法核实同步结果").waitFor();
    protection = { policy: { revision: 1, hours: 6, mib: 128 }, total: 2, pending: [] };
    await policyProgress.getByRole("button", { name: "刷新保护设置" }).click();
    await policyProgress.getByText(/全部适用节点已确认/).waitFor();
    const save = page.getByRole("button", { name: "保存配置", exact: true });
    await interval.fill(" 60 ");
    assert(await save.isDisabled());
    for (const value of ["0", "29", "3601", "1.5", "3e2", "00031"]) {
      await interval.fill(value);
      assert(await save.isDisabled());
    }
    await interval.fill("");
    await save.click();
    await page.getByText("配置保存成功").first().waitFor();
    assert.deepEqual(saved, { original: { nft_dns_refresh_interval: "60" }, changes: { nft_dns_refresh_interval: "" } });
    const pending = page.getByText(/部分节点待同步/);
    await pending.waitFor();
    config.nft_dns_refresh_interval = "75"; // another tab
    const name = page.getByPlaceholder("请输入应用名称");
    await interval.fill("  ");
    assert(await save.isDisabled());
    await name.fill("New Name");
    await save.click();
    await page.waitForFunction(() => document.querySelector('input[placeholder="300"]')?.value === "75");
    assert.deepEqual(saved, { original: { app_name: "FluxChain" }, changes: { app_name: "New Name" } });
    assert(await pending.isVisible());
    await name.fill("Unsubmitted");
    config.nftDnsPending = "false";
    await page.getByRole("button", { name:"刷新同步状态" }).click();
    await pending.waitFor({state:"hidden"});
    assert.equal(await name.inputValue(), "Unsubmitted");
    readFailure = true;
    await save.click();
    await page.getByText("暂时无法核实节点同步状态。").waitFor();
    readFailure = false;
    await page.getByRole("button", { name:"刷新同步状态" }).click();
    await pending.waitFor();
    assert.deepEqual(saved, { original: { app_name: "New Name" }, changes: { app_name: "Unsubmitted" } });
    let submitted, previewed;
    const preflight = [];
    const forward = { id: 42, userId: 1, editVersion: "a".repeat(64), name: "域名测试", tunnelId: 4, tunnelType: 1, tunnelName: "双栈入口",
      inPort: 11223, inIp: "192.0.2.1", status: 1, serviceRunning: true, remoteAddr: "Game.Test.:443",
      forwardEngine: "nftables", effectiveEngine: "nftables", nftTargetFamily: 6, inFlow: 0, outFlow: 0, strategy: "fifo" };
    await page.route("**/forward/list", r => ok(r, [forward]));
    await page.route("**/tunnel/user/tunnel", r => ok(r, [{ id: 4, type: 1, name: forward.tunnelName, nftAllowedFamilies: [4,6] }]));
    await page.route("**/forward/pending-cleanup/count", r => ok(r, 0));
    await page.route("**/forward/preflight**", r => {
      const body = r.request().postDataJSON();
      preflight.push(body);
      return ok(r, { eligible: true, requiresDomain: true, domainTargets: true, nftTargetFamily: body.nftTargetFamily,
        affectedNodes: [{ role: "forward", nodeName: "双栈入口" }] });
    });
    await page.route("**/forward/update", r => {
      const form = r.request().postDataJSON();
      if (form.preview) {
        previewed = form;
        return ok(r, { impact: { version: "edit", stamp: "verified", target: forward.name } });
      }
      submitted = form;
      return ok(r, {});
    });
    const dnsReads = [];
    const row = { target: "Game.Test.:443", transport: "tcp", family: 6, guarded: true, pending: false,
      cached: true, candidate: true, reason:"HEALTH_FAILED", addressVersion: 2, attemptAt: Date.now(),
      changedAt: Date.now()-340000, successAt: Date.now()-85000 };
    let state = [{ nodeName: "香港入口", targets: [{...row, ip:"2001:db8::7",member:true}] }];
    await page.route("**/engine-operation/domain-status", r => {
      dnsReads.push(r.request().postDataJSON());
      if (!state) return r.fulfill({json:{code:403,msg:"无权访问"}});
      return ok(r, { nodes: state });
    });
    await page.goto(origin + "/forward");
    const progress = page.getByText("引擎进度", {exact:true}).first();
    await progress.waitFor();
    assert.equal(dnsReads.length, 0);
    const status = page.getByRole("region", { name: "DNS 状态" });
    const refresh = status.getByRole("button", { name: "刷新 DNS 状态" });
    for (const [width, theme] of [[1280,"light"], [375,"dark"]]) {
      await page.setViewportSize({width, height:800});
      await page.evaluate(mode => localStorage.setItem("fluxchain-theme", mode),theme);
      await page.reload();
      await progress.click();
      await status.getByText("2001:db8::7").waitFor();
      assert.deepEqual(dnsReads.at(-1), { kind:"forward",id:42 });
      const text = await status.innerText();
      for (const label of ["Game.Test.:443", "香港入口", "地址版本 2", "沿用上次地址", "候选地址探活失败，等待重试", "缓存", "可接收新连接"])
        assert(text.includes(label), label);
      assert(await status.evaluate(el => el.scrollWidth <= el.clientWidth+1));
      if (process.env.FC_EVIDENCE) {
        require("node:fs").mkdirSync(process.env.FC_EVIDENCE,{recursive:true});
        await status.screenshot({ path: process.env.FC_EVIDENCE+"/domain-"+theme+".png" });
      }
      const prev = state;
      state = [{targets:[row]}];
      await refresh.click();
      await status.getByText("地址版本 2").waitFor();
      assert.doesNotMatch(await status.innerText(),/香港入口|2001:db8|入池|可接收新连接/);
      for (const [candidate, reason, label] of [
        [true, "", "正在验证候选地址"],
        [false, "HEALTH_FAILED", "当前地址未通过健康检查"],
        [false, "NOT_FOUND", "所选地址族未查到记录"],
        [false, "TIMEOUT", "解析超时"],
        [false, "POLICY_REJECTED", "地址未通过安全检查"],
        [false, "PUBLISH_FAILED", "节点未能更新目标，等待重试"],
      ]) {
        state = [{targets:[{ ...row, candidate, reason }]}];
        await refresh.click();
        await status.getByText(label, {exact:false}).waitFor();
        assert.doesNotMatch(await status.innerText(),/香港入口|2001:db8|候选地址探活失败|域名不存在/);
      }
      state = [{targets:[{ ...row, pending:true, guarded:false }]}];
      await refresh.click();
      await status.getByText("入口保护待同步").waitFor();
      assert.doesNotMatch(await status.innerText(),/地址版本|上次地址/);
      state = null;
      await refresh.click();
      await status.getByText("状态待核实").waitFor();
      assert.doesNotMatch(await status.innerText(),/入口保护待同步|上次地址/);
      state = prev;
      await page.keyboard.press("Escape");
      await status.waitFor({state:"hidden"});
    }
    await page.setViewportSize({width:1280,height:900});
    await page.getByText("编辑", { exact: true }).first().click();
    await page.getByText(/由入口节点解析，目标地址族 IPv6/).first().waitFor();
    assert.equal(preflight.at(-1).nftTargetFamily, 6);
    const dialog = page.getByRole("dialog");
    const targets = dialog.locator("textarea").first();
    await targets.fill("123-456:443");
    await dialog.getByText("nftables 目标域名须至少包含一个英文字母").waitFor();
    await targets.fill("GAME.test:443\ngame.test.:443");
    await page.getByText("请合并重复的目标地址和端口").first().waitFor();
    await targets.fill("Game.Test.:443\n192.0.2.4:53");
    await page.getByText("由隧道监听地址或目标 IP 确定").first().waitFor();
    await page.getByText(/由入口节点解析，目标地址族 IPv4/).first().waitFor();
    assert.equal(preflight.at(-1).nftTargetFamily, 4);
    await targets.fill("192.0.2.4:53");
    assert.equal(await dialog.getByText("目标地址族", { exact: true }).count(), 0);
    await targets.fill("Game.Test.:443");
    await page.getByText(/由入口节点解析，目标地址族 IPv6/).first().waitFor();
    const editSave = dialog.getByRole("button", { name:"保存修改" });
    await editSave.click();
    await page.getByText("没有需要保存的修改").first().waitFor();
    assert.equal(previewed, undefined);
    assert.equal(submitted, undefined);
    await targets.fill("Game.Test.:444");
    await editSave.click();
    await dialog.waitFor({state:"hidden"});
    assert.equal(previewed.expectedVersion, forward.editVersion);
    assert.equal(submitted.expectedVersion, forward.editVersion);
    assert.equal(submitted.impactStamp, "verified");
    assert.deepEqual(submitted.original, { remoteAddr: "Game.Test.:443" });
    assert.deepEqual(submitted.changes, { remoteAddr: "Game.Test.:444" });
    assert.deepEqual(previewed.changes, submitted.changes);
    assert.equal(preflight.at(-1).nftTargetFamily, 6);
    let created;
    const queries = [];
    await page.route("**/forward/create", r => {
      const request = r.request().postDataJSON();
      if (!request.requestStatus) {
        created = request;
        return r.fulfill({json:{code:202,msg:"已受理，等待节点确认"}});
      }
      queries.push(request);
      if (queries.length === 1) return r.fulfill({status:408,json:{msg:"查询暂时超时"}});
      if (queries.length === 2) return r.fulfill({json:{code:-1,ts:Date.now(),msg:"核实失败"}});
      return ok(r, {replayed:true});
    });
    await page.getByRole("button", {name:"新增", exact:true}).click();
    await dialog.getByPlaceholder("请输入转发名称").fill("IPv6 域名新建");
    await dialog.getByRole("button", {name:/选择隧道/}).click();
    await page.locator('[role="option"][data-key="4"]').filter({hasText:"双栈入口"}).click();
    // HeroUI restores focus after dismissing the tunnel popover. Do not
    // overlap that transition with the next menu on fast local renders.
    await page.locator('[role="option"][data-key="4"]').waitFor({state:"detached"});
    await dialog.getByRole("button", {name:/转发引擎/}).click();
    await page.locator('[role="option"][data-key="nftables"]').click();
    await targets.fill("edge-1.example:443");
    await dialog.getByText(/由入口节点解析，目标地址族 IPv4/).first().waitFor();
    await dialog.getByRole("button", {name:/目标地址族/}).click();
    await page.locator('[role="option"][data-key="6"]').filter({hasText:"IPv6"}).click();
    await dialog.getByText(/由入口节点解析，目标地址族 IPv6/).first().waitFor();
    await dialog.getByRole("button", { name:"创建转发" }).click();
    await dialog.waitFor({state:"hidden"});
    assert.equal(created.remoteAddr,"edge-1.example:443");
    assert.equal(created.nftTargetFamily,6);
    assert.equal(created.forwardEngine,"nftables");
    assert.match(created.requestId,/^[0-9a-f]{32}$/);
    const check = page.getByRole("button", {name:"查询原请求",exact:true});
    for (const message of ["查询暂时超时", "核实失败"]) {
      await check.click();
      await page.getByText(message, {exact:true}).first().waitFor();
    }
    await check.click();
    await check.waitFor({state:"hidden"});
    assert.deepEqual(queries, Array(3).fill({requestStatus:true,requestId:created.requestId}));
    assert.deepEqual(errors, []);
    console.log("DNS settings partial updates and readback, pending and recovery, IPv6 create/edit, health labels, family and hostname checks passed");
  } catch (error) {
    console.error((await page.locator("body").innerText()).slice(-600), errors);
    throw error;
  } finally {
    await browser.close();
    server.close();
  }
})().catch(err => { console.error(err); process.exitCode = 1; });
