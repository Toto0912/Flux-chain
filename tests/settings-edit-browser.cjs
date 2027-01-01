// Use the production build. Control the response order here and exercise the
// real locks, permission checks and effects in settings_edit_mysql_test.go.
const assert = require("node:assert/strict");
const { once } = require("node:events");
const { chromium } = require("playwright");
const start = require("./segmented-topology.cjs");

(async () => {
  let admin = true;
  const { server } = start(0, () => ({ role_id: admin ? 0 : 1, sub: admin ? "1" : "2" }));
  if (!server.listening) await once(server, "listening");
  const origin = "http://127.0.0.1:" + server.address().port;
  const browser = await chromium.launch({ executablePath: process.env.CHROME_PATH });
  const page = await browser.newPage({ locale: "zh-CN", reducedMotion: "reduce", viewport: { width: 1280, height: 920 } });
  page.setDefaultTimeout(8000);
  const errors = [], writes = [];
  page.on("pageerror", e => errors.push(e.message));
  const site = { app_name: "Site A", ip: "", captcha_type: "RANDOM", captcha_enabled: "true",
    nft_dns_refresh_interval: "60", node_offline_authority_hours: "6", node_offline_unconfirmed_mib: "128", protectionRevision: "1" };
  const bot = { updatedTime: 3, enabled: true, tokenConfigured: true, botTokenMask: "1111111:aa***abcd",
    adminChatId: "123456", alertChatId: "123459", botUrl: "https://t.me/test", channels: [],
    nodeAlertEnabled: true, nodeOfflineMinutes: 5 };
  const notify = { enabled: true, visibleToUser: true, bound: true, boundTime: 1943292256000, chatId: "124079",
    notifyEnabled: true, notifyExpireDays: 4, notifyRemainFlowGb: 15 };
  let release, fail = true;
  await page.route("**/*", async route => {
    const req = route.request(), url = new URL(req.url());
    if (url.origin !== origin) return route.abort();
    if (req.resourceType() === "document") return route.fulfill({ response: await route.fetch({ url: origin + "/" }) });
    const path = url.pathname.split("/api/v1/")[1];
    if (!path) return route.continue();
    const send = (data, code = 0, msg = "") => route.fulfill({ json: { code, data, msg } });
    if (path === "telegram/admin/config") return send(bot);
    if (path === "telegram/status") return send(notify);
    if (path === "config/list") return send(site);
    if (path === "config/protection") return send({ policy: { hours: 6, mib: 128, revision: 1 }, pending: [], total: 0 });
    if (path === "config/deployments/status") return send({ enabled: false, revision: "first", keep: 8, lastScanned: 0 });
    if (path === "user/package") return send({ userInfo: { roleId: 1, id: 2, user: "会员" }, statisticsFlows: [], forwards: [], tunnelPermissions: [] });
    if (["config/update", "telegram/admin/config/update", "telegram/notify/update", "user/updatePassword"].includes(path)) {
      const body = req.postDataJSON();
      writes.push([path, body]);
      if (path === "user/updatePassword") {
        await new Promise(done => { release = done; });
        return send(null, 409, "凭据已改变");
      }
      if (fail) return send(null, 409, "核对冲突 " + writes.length);
      if (path === "telegram/notify/update") Object.assign(notify, body.changes);
      return send(null);
    }
    return send(path.endsWith("/count") ? 0 : []);
  });
  const btn = name => page.getByRole("button", { name, exact: true });
  try {
    await page.goto(origin + "/config");
    const name = page.getByLabel("应用名称", { exact: true });
    await name.fill("My Draft");
    site.app_name = "Concurrent";
    site.nft_dns_refresh_interval = "90";
    await btn("刷新保护设置").click();
    await page.waitForFunction(() => document.querySelector("input[placeholder='300']")?.value === "90");
    await btn("保存配置").click();
    await page.getByText("核对冲突 1", { exact: true }).waitFor();
    assert.deepEqual(writes[0], ["config/update", { original: { app_name: "Site A" }, changes: { app_name: "My Draft" } }]);
    assert.equal(await name.inputValue(), "My Draft");
    await page.reload();
    const hours = page.getByLabel("离线授权有效期（小时）", { exact: true });
    await hours.fill("4");
    site.protectionRevision = "2";
    site.node_offline_unconfirmed_mib = "256";
    await btn("刷新保护设置").click();
    await page.waitForFunction(() => document.querySelector("input[placeholder='128']")?.value === "256");
    await btn("保存配置").click();
    await page.getByText("核对冲突 2", { exact: true }).waitFor();
    assert.deepEqual(writes[1], ["config/update", { protectionRevision: "1", original: { node_offline_authority_hours: "6" }, changes: { node_offline_authority_hours: "4" } }]);
    const chat = page.getByPlaceholder("留空复用管理员 Chat ID");
    await chat.fill("");
    await btn("保存 Telegram 配置").click();
    await page.getByText("核对冲突 3", { exact: true }).waitFor();
    assert.deepEqual(writes[2], ["telegram/admin/config/update", { expectedVersion: 3, original: { alertChatId: "123459" }, changes: { alertChatId: "" } }]);
    assert.equal(await chat.inputValue(), "");
    await btn("放弃草稿并重新读取").click();
    const token = "2222222:abcdefghijklmnopqrstuvwxy";
    await page.getByPlaceholder(/已配置（/).fill(token);
    await btn("保存 Telegram 配置").click();
    await page.getByText("核对冲突 4", { exact: true }).waitFor();
    assert.deepEqual(writes[3], ["telegram/admin/config/update", { expectedVersion: 3, original: { updatedTime: 3 }, changes: { botToken: token } }]);
    assert.equal(await hours.inputValue(), "4");
    console.log("PASS dirty baseline across refresh, grouped offline policy, admin bot conflict and write-only replacement");

admin = false;
    await page.goto(origin + "/telegram");
    const days = page.getByPlaceholder("3", { exact: true });
    await days.fill("8");
    notify.notifyRemainFlowGb = 22;
    fail = false;
    await btn("保存提醒设置").click();
    await page.waitForFunction(() => document.querySelector("input[placeholder='5']")?.value === "22");
    const binding = { expectedChatId: notify.chatId, expectedBoundTime: notify.boundTime };
    assert.deepEqual(writes[4], ["telegram/notify/update", { ...binding, original: { notifyExpireDays: 4 }, changes: { notifyExpireDays: 8 } }]);
    fail = true;
    await days.fill("9");
    await btn("保存提醒设置").click();
    await page.getByText("核对冲突 6", { exact: true }).waitFor();
    assert.equal(await days.inputValue(), "9");
    assert.deepEqual(writes[5], ["telegram/notify/update", { ...binding, original: { notifyExpireDays: 8 }, changes: { notifyExpireDays: 9 } }]);
    console.log("PASS member notification patch, target binding, concurrent threshold readback and draft retained");
    await page.goto(origin + "/profile");
    const dialog = page.getByRole("dialog");
    for (const navbar of [true, false]) {
      if (navbar) {
        await btn("只读验收").click();
        await page.getByRole("menuitem", { name: "修改密码", exact: true }).click();
      } else {
        await btn("修改密码").click();
      }
      const name = dialog.getByPlaceholder("请输入新用户名（1～100个字符）");
      assert.equal(await name.inputValue(), "只读验收");
      if (!navbar) await name.fill("张三");
      const current = dialog.getByPlaceholder("请输入当前密码");
      assert.equal(await current.inputValue(), "");
      await current.fill("current1");
      await dialog.getByPlaceholder("请输入新密码（至少6个字符）").fill("changed2");
      await dialog.getByPlaceholder("请再次输入新密码").fill("changed2");
      const started = page.waitForRequest(r => r.url().endsWith("/user/updatePassword"));
      await dialog.getByText("确定", { exact: true }).click();
      const request = await started;
      await page.keyboard.press("Escape");
      assert(await dialog.isVisible());
      assert(await dialog.getByText("取消", { exact: true }).isDisabled());
      assert(await current.isDisabled());
      assert.deepEqual(request.postDataJSON(), {
        currentPassword: "current1", newPassword: "changed2", confirmPassword: "changed2",
        ...(!navbar ? { newUsername: "张三" } : {}),
      });
      assert.equal(writes.length, navbar ? 7 : 8);
      release();
      await page.getByText("凭据已改变", { exact: true }).first().waitFor();
      assert.equal(await current.inputValue(), "current1");
      await dialog.getByText("取消", { exact: true }).click();
      await dialog.waitFor({ state: "hidden" });
    }
    assert.deepEqual(errors, []);
    console.log("PASS navbar and profile credential lock, unchanged name omitted, rejected save, cancel after response");
  } finally {
    release?.();
    await browser.close();
    server.close();
  }
})().catch(e => { console.error(e); process.exitCode = 1; });
