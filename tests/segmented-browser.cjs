const { chromium } = require("playwright");
const assert = require("node:assert/strict");
const start = require("./segmented-topology.cjs");
const fs = require("node:fs");
const dir = process.env.FC_EVIDENCE || fs.mkdtempSync(require("node:path").join(require("node:os").tmpdir(), "fc-browser-"));
fs.mkdirSync(dir, { recursive: true });

(async () => {
    const { server, requests, fixtures, chains } = start();
    const browser = await chromium.launch({ executablePath: process.env.CHROME_PATH });
    const base = "http://127.0.0.1:" + server.address().port + "/forward-chain";
    const ctx = await browser.newContext({ viewport: { width: 1440, height: 900 }, colorScheme: "light" });
    const p = await ctx.newPage();
    p.setDefaultTimeout(6000);
    const issues = [];
    p.on("pageerror", (e) => issues.push(e.message));
    const shot = async (name) => {
        await p.waitForTimeout(320);
        await p.screenshot({ path: dir + "/" + name + ".png" });
    };
    const node = (id) => p.locator('[data-node="' + id + '"]');
    const checkDiagram = async () => {
        const content = p.locator(".fc-content");
        assert.equal(await content.getByLabel("选择测量目标").count(), 0);
        assert.equal(await content.locator("table, input, .fc-detail, .fc-legend button").count(), 0);
        assert.doesNotMatch(await content.innerText(), /查看全部区段|收起明细|物理样本|上一页|下一页|入段与出段/);
        assert.deepEqual(await content.locator(".fc-legend span").allTextContents(), ["已确认", "候选", "不可达", "未知"]);
        const drawn = await content.locator("[data-link]").count();
        const counter = await content.locator(".fc-legend small").innerText();
        assert.equal(counter.split("/")[0].trim(), String(drawn));
    };
    const lines = () =>
        p.locator("[data-link]").evaluateAll((groups) =>
            Object.fromEntries(
                groups.map((group) => {
                    const style = getComputedStyle(group.querySelector(".stroke"));
                    return [group.dataset.link, {
                        color: style.stroke,
                        width: parseFloat(style.strokeWidth),
                        opacity: Number(style.opacity),
                        dash: style.strokeDasharray,
                    }];
                }),
            ),
        );
    const open = async (i = 0) => {
        await p.getByRole("button", { name: "延迟拓扑", exact: true }).nth(i).click();
        await node("E").waitFor();
        await p.waitForTimeout(300);
        const content = await p.locator(".fc-content").textContent();
        assert.doesNotMatch(content, /预览|暂停动效|继续动效|已减少动效|分段观察|分段优选/);
        assert.doesNotMatch(content, /保持当前路径|整链验证|全量对照|实测差值|入围 #|轮次 /);
        await checkDiagram();
    };
    const close = async () => {
        await p.keyboard.press("Escape");
        await p.locator(".fc-content").waitFor({ state: "hidden" });
    };
    const check = async () => {
        assert.equal(await p.evaluate(() => document.documentElement.scrollWidth <= innerWidth), true);
        const overlap = await p.locator(".fc-node").evaluateAll((nodes) =>
            nodes.some((el, i) => {
                const a = el.getBoundingClientRect();
                return nodes.slice(i + 1).some((o) => {
                    const b = o.getBoundingClientRect();
                    return a.left < b.right && b.left < a.right && a.top < b.bottom && b.top < a.bottom;
                });
            }),
        );
        assert.equal(overlap, false);
    };
    try {
        await p.goto(base);
        const card = p.locator("article").first();
        const button = card.getByRole("button", { name: "延迟拓扑", exact: true });
        await button.waitFor();
        const pathRow = card.getByText("当前路径", { exact: true }).locator("..");
        const labelBox = await pathRow.boundingBox();
        const buttonBox = await button.boundingBox();
        assert(Math.abs(buttonBox.x - labelBox.x) < 1 && buttonBox.y >= labelBox.y + labelBox.height);
        assert.equal(await card.getByText("分段优选", { exact: true }).count(), 0);
        for (const trigger of [
            p.getByRole("button", { name: "创建转发链", exact: true }),
            card.getByRole("button", { name: "编辑", exact: true }),
        ]) {
            await trigger.click();
            const form = p.getByRole("dialog");
            await form.getByLabel("探测间隔（秒）").first().waitFor();
            assert.doesNotMatch(await form.innerText(), /探测方案|分段观察|分段优选|先按分段估算筛选候选|探测所有候选组合/);
            await form.getByText("取消", { exact: true }).click();
            await form.waitFor({ state: "hidden" });
        }
        await open();
        assert.equal(await p.locator(".fc-content > .fc-controls").count(), 0);
        assert.equal(await p.locator(".fc-node").count(), 6);
        assert.equal(await p.locator("[data-link]").count(), 8);
        assert.match(await p.locator(".fc-stats").innerText(), /111.8 ms[\s\S]*118.6 ms/);
        for (const [id, text] of Object.entries({
            N3: "12.4 ms",
            N4: "96.3 ms",
            N5: "90.5 ms",
            T1: "3.1 ms",
        }))
            assert.ok((await node(id).innerText()).includes(text));
        const label = (id) => node(id).locator(".fc-text span").allTextContents();
        const title = (id) => node(id).getAttribute("title");
        assert.deepEqual(await label("E"), []);
        assert.deepEqual(await label("N2"), []);
        assert.match(await title("E"), /探测起点/);
        assert.equal(await title("N2"), "入口 E → A . 超时");
        assert.equal(await title("N4"), "B → C . 96.3ms");
        await shot("F1-light");
        await check();
        // Reflow the same SVG. Chromium can otherwise retain the old motion path after a resize.
        for (const width of [1238, 1440]) {
            await p.setViewportSize({ width, height: 900 });
            await p.waitForTimeout(350);
            const offsets = await p.locator(".fc-links circle").evaluateAll((markers) =>
                markers.map((marker) => {
                    const path = marker.parentElement.querySelector(".stroke");
                    const pos = marker.getCTM();
                    const length = path.getTotalLength();
                    let min = Infinity;
                    for (let i = 0; i <= 600; i++) {
                        const pt = path.getPointAtLength((length * i) / 600);
                        min = Math.min(min, Math.hypot(pos.e - pt.x, pos.f - pt.y));
                    }
                    return min;
                }),
            );
            assert.equal(offsets.length, 3);
            assert(Math.max(...offsets) < 1.5, "moving marker left its link");
        }
        const contrast = async () => {
            const ratios = await p.locator(".fc-topology").evaluate((root) => {
                const css = getComputedStyle(root);
                const rgb = (name) =>
                    css
                        .getPropertyValue("--fc-" + name)
                        .trim()
                        .slice(1)
                        .match(/../g)
                        .map((x) => parseInt(x, 16));
                const luma = (v) =>
                    v
                        .map((x) => x / 255)
                        .map((x) => (x <= 0.04045 ? x / 12.92 : ((x + 0.055) / 1.055) ** 2.4))
                        .reduce((s, x, i) => s + x * [0.2126, 0.7152, 0.0722][i], 0);
                const ratio = (a, b) => (Math.max(luma(a), luma(b)) + 0.05) / (Math.min(luma(a), luma(b)) + 0.05);
                const values = (names, bg) => names.map((n) => ratio(rgb(n), rgb(bg)));
                return {
                    text: Math.min(
                        ...values(["fg", "good", "muted", "bad", "blue"], "bg"),
                        ...values(["fg", "good", "muted", "bad", "blue"], "card"),
                        ...values(["fg", "good"], "wash"),
                        ...values(["fg", "bad"], "rose"),
                    ),
                    stroke: Math.min(
                        ...values(["red", "blue", "route", "focus"], "bg"),
                        ...values(["blue", "focus"], "card"),
                        ...Array.from({ length: 101 }, (_, i) =>
                            ratio(
                                rgb("blue").map((x, j) => (x * (100 - i) + rgb("route")[j] * i) / 100),
                                rgb("bg"),
                            ),
                        ),
                    ),
                };
            });
            console.log("contrast", ratios);
            assert(ratios.text >= 4.5 && ratios.stroke >= 3);
        };
        await contrast();
        await node("N4").click();
        await checkDiagram();
        assert.deepEqual(await label("N4"), []);
        assert.deepEqual(await label("N2"), ["92.1 ms"]);
        assert.equal(await title("N2"), "A → C . 92.1ms");
        assert.deepEqual(await label("N3"), ["96.3 ms"]);
        assert.equal(await title("T1"), "C → T1:443 . 3.1ms");
        assert.equal(await title("N4"), "C . 已选中");
        assert.match(await p.locator(".fc-stats").innerText(), /B → C/);
        const count = () => requests.filter((x) => x.endsWith("/topology")).length;
        const before = count();
        // Exercise the actual layout swap, not just the grid's column changes.
        const dialog = await p.locator(".fc-topology").elementHandle();
        for (const width of [1600, 1200, 769, 768, 767, 390, 769, 1440]) {
            await p.setViewportSize({ width, height: 900 });
            await p.waitForTimeout(250);
            assert(await dialog.evaluate((el) => el.isConnected), "dialog remounted at " + width);
            assert.equal(await node("N4").getAttribute("aria-pressed"), "true");
            assert.deepEqual(await label("N2"), ["92.1 ms"]);
            assert.match(await p.locator(".fc-stats").innerText(), /B → C/);
            assert.equal(count(), before);
        }
        const tab = await ctx.newPage();
        await tab.goto(base);
        await p.bringToFront();
        const mode = async (m) => tab.evaluate((m) => localStorage.setItem("fluxchain-theme", m), m);
        const theme = async (m) => p.waitForFunction((m) => document.documentElement.classList.contains(m), m);
        await p.emulateMedia({ colorScheme: "dark" });
        await theme("dark");
        await shot("F1-dark");
        const simple = await lines();
        assert.equal(simple["N2-N4"].width, 2.5);
        assert.equal(simple["N2-N5"].opacity, 0.19);
        assert.equal(simple["E-N2"].opacity, 1);
        assert.equal(simple["N3-N4"].width, 4);
        await contrast();
        await p.emulateMedia({ colorScheme: "light" });
        await theme("light");
        await mode("dark");
        await theme("dark");
        await mode("light");
        await theme("light");
        await p.emulateMedia({ colorScheme: "dark" });
        await theme("light");
        await mode("system");
        await theme("dark");
        assert.equal(before, count());
        assert.equal(await node("N4").getAttribute("aria-pressed"), "true");
        assert.equal(await p.locator("animateMotion").count(), 3);
        await close();
        await p.setViewportSize({ width: 1024, height: 768 });
        await open(1);
        await check();
        assert.ok((await node("T1").innerText()).includes("13.2 ms"));
        await shot("F1-B");
        await node("N4").click();
        await mode("light");
        await theme("light");
        assert.equal(await node("N4").getAttribute("aria-pressed"), "true");
        assert.equal(await p.locator("animateMotion").count(), 3);
        await shot("F1-B-selected-light");
        await mode("system");
        await theme("dark");
        await shot("F1-B-selected-dark");
        await close();
        await p.setViewportSize({ width: 1440, height: 900 });
        for (const [i, a, b] of [
            [2, 20, 60],
            [3, 32, 144],
        ]) {
            await open(i);
            await check();
            assert.equal(await p.locator("[data-link]").count(), a);
            await shot("F2-" + i + "-dark");
            if (i === 2) {
                const baseline = await lines();
                const reads = count();
                await node("B4").click();
                await shot("F2-B4-selected");
                const selected = await lines();
                const ring = await node("B4").evaluate((el) => getComputedStyle(el).outlineColor);
                assert.notEqual(ring, baseline["A3-B4"].color);
                for (let k = 1; k <= 5; k++) {
                    for (const id of ["A" + k + "-B4", "B4-C" + k]) {
                        assert.equal(selected[id].color, ring);
                        assert.equal(selected[id].width, 2.5);
                        assert.equal(selected[id].opacity, 1);
                    }
                }
                assert.equal(selected["E-A1"].opacity, 0.19);
                assert.equal(selected["A3-B2"].opacity, 1);
                assert.equal(selected["A3-B2"].width, 4);
                assert.deepEqual(selected["E-A5"], baseline["E-A5"]);
                assert.deepEqual(selected["A3-B5"], baseline["A3-B5"]);
                await checkDiagram();
                await node("B4").click();
                await p.waitForTimeout(320);
                assert.deepEqual(await lines(), baseline);
                assert.equal(count(), reads);
            }
            await p.getByText("全部线路", { exact: true }).click();
            assert.equal(await p.locator("[data-link]").count(), b);
            await node("B2").click();
            await checkDiagram();
            assert.equal(await p.locator(".fc-legend small").innerText(), b + " / " + b + " 条区段");
            await mode("light");
            await theme("light");
            assert.equal(await p.locator("[data-link]").count(), b);
            await shot("F2-" + i + "-light");
            const full = await lines();
            assert.equal(full["A1-B1"].opacity, 0.19);
            assert.equal(full["A1-B2"].width, 2.5);
            assert.equal(full["A1-B2"].color, full["B2-C2"].color);
            if (i === 3) {
                assert.notEqual(full["B2-C4"].color, full["B2-C2"].color);
                assert.notEqual(full["B2-C4"].dash, "none");
            }
            await mode("system");
            await theme("dark");
            await close();
        }
        await open(4);
        // Only the confirmed route and its exit targets are initially loaded. Reject a stale page and
        // retry from the diagram before checking that the remaining samples are cached.
        assert.deepEqual(await label("C6"), []);
        await p.route("**/forward-chain/topology", (route) =>
            route.fulfill({ json: { code: 0, data: { chainId: 5, snapshotId: "stale" } } }), { times: 1 });
        await node("C6").click();
        await p.getByText("快照已更换，请刷新", { exact: false }).waitFor();
        const reads = count();
        // A newer list for the same snapshot must not retry the failed page.
        chains[4].topologySummary.serverTime = (fixtures[4][1].serverTime || 0) + 1;
        chains[4].name = "多端口 · 等待手动刷新";
        await p.evaluate(() => document.dispatchEvent(new Event("visibilitychange")));
        await p.locator(".fc-chain").filter({ hasText: chains[4].name }).waitFor();
        assert.equal(count(), reads);
        await p.getByRole("button", { name: "刷新", exact: true }).click();
        await node("T1").locator(".fc-text span").waitFor();
        assert.equal(count(), reads + 4); // Refresh the snapshot, then fetch 100 + 100 + 88.
        assert.equal(await title("C6"), "波特兰 C6 . 已选中");
        assert.equal(await title("B1"), "西雅图 B1 → 波特兰 C6 . 11.0ms");
        assert.equal(await title("T1"), "波特兰 C6 → 目标 T1 . 18.0ms");
        assert.equal(await p.locator(".fc-legend small").innerText(), "39 / 144 条区段");
        await checkDiagram();
        await shot("multi-port-C6");
        await node("B4").click();
        assert.equal(await title("C6"), "西雅图 B4 → 波特兰 C6 . 13.0ms");
        assert.equal(count(), reads + 4);
        await close();
        for (const width of [390, 360]) {
            await p.setViewportSize({ width, height: width === 390 ? 844 : 800 });
            await p.emulateMedia({ reducedMotion: "reduce" });
            await open();
            await check();
            assert.equal(await p.locator("animateMotion").count(), 0);
            assert.equal(
                await p
                    .locator(".fc-scroll")
                    .first()
                    .evaluate((el) => el.scrollWidth <= el.clientWidth),
                true,
            );
            await shot("mobile-" + width + "-dark");
            await mode("light");
            await theme("light");
            await shot("mobile-" + width + "-light");
            await close();
            await open(3);
            await check();
            await p.locator('[aria-label="按跳查看"]').selectOption("2");
            await node("B2").click();
            await shot("mobile-dense-" + width);
            await mode("system");
            await theme("dark");
            assert.equal(await node("B2").getAttribute("aria-pressed"), "true");
            await shot("mobile-dense-dark-" + width);
            await node("B4").click();
            const mobile = await lines();
            assert.equal(mobile["B4-C1"].width, 2.5);
            assert.equal(mobile["B2-C2"].opacity, 0.19);
            await node("B4").click();
            assert.equal(await node("B4").getAttribute("aria-pressed"), "false");
            assert(Object.values(await lines()).every((line) => line.opacity === 1));
            await close();
        }
        const longName = "第一跳 · 节点完整名称用于窄屏及放大字体显示测试";
        const address = "[2001:db8:ffff:ffff:ffff:ffff:ffff:1]:443";
        const saved = fixtures[0][1];
        for (const probeMode of ["udp_echo", "udp_stun"]) {
            const udp = { ...structuredClone(saved), protocol: "udp", probeMode };
            const incoming = udp.samples.find((s) => s.logicalEdgeId === "E-N3");
            Object.assign(incoming, { transport: "udp", evidenceScope: "UDP_CHANNEL", shared: true });
            fixtures[0][1] = udp;
            await open();
            assert.deepEqual(await p.locator(".fc-content > p").allTextContents(), [
                "UDP探测使用的是独立的探测端口，不代表实际业务端口可达",
            ]);
            assert.equal(await p.locator(".fc-content > .fc-controls").count(), 0);
            await node("N3").click();
            await checkDiagram();
            assert.deepEqual(await label("N3"), []);
            assert.equal(await title("N3"), "B . 已选中");
            assert.deepEqual(await label("E"), ["12.4 ms"]);
            assert.equal(await title("E"), "入口 E → B . 12.4ms");
            await node("N5").click();
            await checkDiagram();
            assert.deepEqual(await label("N5"), []);
            assert.equal(await title("N5"), "D . 已选中");
            assert.deepEqual(await label("N2"), ["89.6 ms"]);
            assert.deepEqual(await label("N3"), ["90.5 ms"]);
            assert.equal(await title("N3"), "B → D . 90.5ms");
            assert.equal(await title("T1"), "D → T1:443 . 13.2ms");
            await node("N5").click();
            assert.equal(await title("N5"), "B → D . 90.5ms");
            assert.deepEqual(await label("N3"), ["12.4 ms"]);
            assert.deepEqual(await label("T1"), ["3.1 ms"]);
            await check();
            await close();
        }
        // After a switch the old listener timed out, but the new path used a different port.
        const fixturesDir = process.env.FC_FIXTURES;
        const switched = JSON.parse(fs.readFileSync(fixturesDir + "/F1-UDP.json", "utf8"));
        fixtures[0][1] = { ...switched, chainId: saved.chainId };
        await open();
        assert.equal(await p.locator('[data-link="E-N3"]').getAttribute("data-state"), "UNKNOWN");
        assert.deepEqual(await label("N3"), []);
        assert.match(await title("N3"), /未单测|未知/);
        await node("N3").click();
        assert.deepEqual(await label("E"), []);
        assert.match(await title("E"), /未单测|未知/);
        await checkDiagram();
        await close();
        const large = structuredClone(saved);
        large.vertices.find((v) => v.id === "N2").label = longName;
        large.vertices.find((v) => v.id === "T1").label = address;
        fixtures[0][1] = large;
        const bigger = await p.addStyleTag({ content: "html {font-size: 200% !important}" });
        await open();
        await node("N2").focus();
        await p.keyboard.press("Enter");
        assert.equal(await title("N2"), longName + " . 已选中");
        assert.ok((await node("T1").getAttribute("aria-label")).includes(address));
        assert.ok(await node("T1").locator(".fc-address").evaluate((el) => {
            const host = el.querySelector("bdi");
            return host.scrollWidth > host.clientWidth && el.lastChild.textContent === "]:443" &&
                el.scrollWidth <= el.clientWidth;
        }));
        await check();
        await shot("mobile-large-text");
        await close();
        await bigger.evaluate((el) => el.remove());
        fixtures[0][1] = saved;
        await p.setViewportSize({ width: 1440, height: 900 });
        await p.emulateMedia({ reducedMotion: "no-preference" });
        await open();
        await close();
        await open(1);
        await close();
        // Keep one popup mounted through successive list summaries. Simulate lost ACK, stale and recovery.
        await open();
        const old = fixtures[0][1];
        const change = async (d, id, state) => {
            fixtures[0][1] = { ...d, chainId: 1, snapshotId: id, state };
            chains[0].topologySummary = { snapshotId: id, state, effectivePlan: d.effectivePlan };
            await p.evaluate(() => document.dispatchEvent(new Event("visibilitychange")));
        };
        // UDP echo maps the selected business address to a different port on the same host.
        const echo = structuredClone(old);
        echo.protocol = "udp";
        echo.probeMode = "udp_echo";
        echo.strategy = "latency";
        echo.business = ["east:18080", "west:18080"];
        echo.targets = ["east:19302", "west:19302"];
        const east = echo.vertices.find((v) => v.id === "T1");
        east.label = echo.targets[0];
        echo.vertices.push({ ...east, id: "T2", label: echo.targets[1] });
        for (const e of echo.edges.filter((e) => e.to === "T1")) {
            const id = e.from + "-T2";
            echo.edges.push({ ...e, id, to: "T2" });
            const sample = echo.samples.find((s) => s.logicalEdgeId === e.id);
            echo.samples.push({ ...sample, edgeId: id, logicalEdgeId: id, latencyMs: 8.5 });
            for (const path of echo.paths.filter((path) => path.targets[0] === sample.edgeId))
                path.targets.push(id);
        }
        echo.sampleCount = echo.samples.length;
        const checkTarget = async (ref) => {
            const chosen = p.locator('[data-link*="-T"].chosen');
            assert.equal(await chosen.count(), ref ? 1 : 0);
            assert.equal(await p.locator('[data-node^="T"].on').count(), ref ? 1 : 0);
            if (!ref) {
                assert.doesNotMatch(await p.locator(".fc-stats").innerText(), /:19302|:18080/);
                return;
            }
            assert.equal(await chosen.getAttribute("data-link"), "N4-" + ref);
            assert.equal(await chosen.locator("animateMotion").count(), 1);
            assert.equal(await node(ref).locator("i").innerText(), "✓");
            assert.ok((await p.locator(".fc-stats").innerText()).includes("C → " + echo.business[ref === "T1" ? 0 : 1]));
            assert.match(await p.locator(".fc-meta").first().innerText(), /:19302/);
        };
        echo.selected.activeTarget = echo.business[0];
        await change(echo, "east", "READY");
        await node("T2").waitFor();
        await checkTarget("T1");
        assert.equal(await p.locator(".fc-controls").count(), 0);
        assert.deepEqual(await label("T1"), ["3.1 ms"]);
        assert.deepEqual(await label("T2"), ["8.5 ms"]);
        const stats = p.locator(".fc-stats strong");
        const beforeFocus = await stats.allTextContents();
        await node("T2").click();
        assert.equal(await node("T2").locator(".fc-target-ref").textContent(), "T2");
        assert.equal(await p.locator(".fc-compare bdi").textContent(), echo.targets[1]);
        assert.equal(await title("N4"), "C → west:19302 . 8.5ms");
        assert.equal(await title("N5"), "D → west:19302 . 8.5ms");
        assert.deepEqual(await stats.allTextContents(), beforeFocus);
        await checkTarget("T1");
        echo.selected.activeTarget = echo.business[1];
        echo.selected.targetRef = "T2";
        echo.selected.edgeIds[2] = "N4-T2";
        echo.selected.estimatedMs = 117.2;
        echo.selected.measuredMs = 119.5;
        await change(echo, "west", "READY");
        await p.locator('[data-link="N4-T2"].chosen').waitFor();
        await checkTarget("T2");
        assert.equal(await node("T2").getAttribute("aria-pressed"), "true");
        assert.equal(await p.locator(".fc-compare bdi").textContent(), echo.targets[1]);
        assert.deepEqual((await stats.allTextContents()).slice(1), ["117.2 ms", "119.5 ms"]);
        await node("T2").click();
        assert.equal(await p.locator(".fc-compare").count(), 0);
        await close();
        // A changed DNS answer keeps the confirmed route and suppresses the
        // previous delay until its new terminal edge has a valid sample.
        const changing = structuredClone(echo);
        changing.dnsRefreshing = true;
        changing.chainId = 1;
        changing.state = "WAITING";
        delete changing.snapshotId;
        delete changing.selected.measuredMs;
        delete changing.selected.estimatedMs;
        changing.warnings = ["出口地址已变化，正在补测"];
        changing.samples = changing.samples.filter((s) => s.logicalEdgeId !== "N4-T2");
        changing.sampleCount = changing.samples.length;
        changing.edges.find((e) => e.id === "N4-T2").state = "UNKNOWN";
        fixtures[0][1] = changing;
        chains[0].topologySummary = { dnsRefreshing: true, state: "WAITING", effectivePlan: "segmented" };
        await p.evaluate(() => document.dispatchEvent(new Event("visibilitychange")));
        await p.getByText("正在补测", { exact: true }).first().waitFor();

        await open();
        await p.locator('[data-link="N4-T2"].chosen[data-state="UNKNOWN"]').waitFor();
        assert.equal(await p.locator(".fc-links animateMotion").count(), 0);
        assert.doesNotMatch(await p.locator(".fc-stats").innerText(), /117\.2|119\.5/);
        assert.match(await p.locator(".fc-content").innerText(), /出口地址已变化/);
        await close();
        // The list still says WAITING when the detail request sees a new sample.
        chains[0].topologySummary = { ...chains[0].topologySummary, serverTime: 100, confirmedRev: 3 };
        await Promise.all([
            p.waitForResponse("**/forward-chain/list"),
            p.evaluate(() => document.dispatchEvent(new Event("visibilitychange"))),
        ]);
        fixtures[0][1] = { ...echo, chainId: 1, state: "READY", snapshotId: "fresh", serverTime: 101, confirmedRev: 3 };
        await open();
        await p.locator('[data-link="N4-T2"].chosen[data-state="UP"]').waitFor();
        assert.match(await p.locator(".fc-stats").innerText(), /119\.5/);
        await change(echo,"west","READY");
        await p.locator('[data-link="N4-T2"].chosen[data-state="UP"]').waitFor();
        await close();
        delete echo.selected.activeTarget;
        for (const strategy of ["fifo", "latency", "round", "rand"]) {
            fixtures[0][1] = { ...echo, strategy };
            await open();
            await checkTarget(null);
            assert.deepEqual((await stats.allTextContents()).slice(1), ["117.2 ms", "119.5 ms"]);
            await close();
        }
        // Older deployments can retain a rotating strategy after address deduplication.
        for (const strategy of ["round", "rand"]) {
            fixtures[0][1] = { ...old, strategy };
            await open();
            await checkTarget(null);
            assert.equal(await p.locator('[data-link*="-T"] animateMotion').count(), 0);
            await close();
        }
        const fifoTarget = { address: "WEST.:18080", targetRef: "T2" };
        fixtures[0][1] = { ...echo, strategy: "fifo", snapshotId: "west", serverTime: 100, fifoTarget };
        await open();
        await checkTarget("T2");
        const fifoReads = count();
        // The exit can switch before the next probe. Use the matching reading for T1.
        Object.assign(chains[0].topologySummary, {
            serverTime: 101,
            fifoTarget: { address: echo.business[0], targetRef: "T1" },
        });
        await p.evaluate(() => document.dispatchEvent(new Event("visibilitychange")));
        await p.locator('[data-link="N4-T1"].chosen').waitFor();
        await checkTarget("T1");
        assert.deepEqual((await stats.allTextContents()).slice(1), ["111.8 ms", "118.6 ms"]);
        delete chains[0].topologySummary.fifoTarget;
        chains[0].topologySummary.serverTime = 102;
        await p.evaluate(() => document.dispatchEvent(new Event("visibilitychange")));
        await p.getByText(/主备目标待出口确认/).waitFor();
        await checkTarget(null);
        Object.assign(chains[0].topologySummary, { serverTime: 103, fifoTarget });
        await p.evaluate(() => document.dispatchEvent(new Event("visibilitychange")));
        await p.locator('[data-link="N4-T2"].chosen').waitFor();
        await checkTarget("T2");
        assert.equal(count(), fifoReads);
        delete chains[0].topologySummary.serverTime;
        delete chains[0].topologySummary.fifoTarget;
        await close();
        fixtures[0][1] = { ...echo, strategy: "fifo", selected: { ...echo.selected, state: "UNKNOWN", measuredMs: null } };
        await open();
        await checkTarget(null);
        await close();
        fixtures[0][1] = old;
        await open();
        await change({ ...old, selected: { ...old.selected, pending: true } }, "pending", "PENDING");
        await p.locator(".fc-stats").getByText("上次确认 · 待核实").waitFor();
        assert.equal(await p.locator("animateMotion").count(), 0);
        assert.match(await p.locator(".fc-stats").innerText(), /B → C/);
        await shot("pending");
        await change(fixtures[1][1], "switched", "READY");
        await p.locator(".fc-stats").getByText(/B → D/).waitFor();
        await change(old, "stale", "STALE");
        await p.getByText("历史快照已过期").waitFor();
        assert.equal(await p.locator("animateMotion").count(), 0);
        await change(
            { ...old, vertices: [], samples: [], edges: [], selected: null, warnings: ["等待探测"] },
            "waiting",
            "WAITING",
        );
        await p.locator(".fc-alert").getByText("等待探测").or(p.locator("p.fc-alert")).first().waitFor();
        await change({
            ...old,
            effectivePlan: "full",
            degradedReason: "节点能力不足，本轮使用完整路径",
            confirmedNodes: ["N3", "N4"],
            selected: { ...old.selected, estimatedMs: null },
            sampleCount: 0,
            samples: [],
            edges: [],
        }, "legacy", "PARTIAL");
        await p.getByText("节点能力不足，本轮使用完整路径").waitFor();
        assert.match(await p.locator(".fc-stats").innerText(), /B → C[\s\S]*118.6 ms/);
        assert.equal(await p.locator("[data-link]").count(), 0);
        await change(old, "ready", "READY");
        await node("E").waitFor();
        assert.equal(await p.locator("[data-link]").count(), 8);
        assert.equal(await p.getByText("节点能力不足，本轮使用完整路径").count(), 0);
        await close();
        await p.route("**/forward-chain/topology", (r) => r.fulfill({ json: { code: 403, msg: "无权" } }), {
            times: 1,
        });
        await p.getByRole("button", { name: "延迟拓扑", exact: true }).first().click();
        await p.getByText("无权查看拓扑", { exact: false }).waitFor();
        await p.getByText("重新读取").click();
        await node("E").waitFor();
        await close();
        await p.route(
            "**/forward-chain/topology",
            async (r) => {
                await new Promise((done) => setTimeout(done, 600));
                await r.continue().catch(() => {});
            },
            { times: 1 },
        );
        await p.getByRole("button", { name: "延迟拓扑", exact: true }).first().click();
        await p.getByText("正在读取拓扑…").waitFor();
        await p.keyboard.press("Escape");
        await open(1);
        await p.waitForTimeout(700);
        assert.match(await p.locator(".fc-stats").innerText(), /B → D/);
        await close();
        const manual = async (name) => {
            await p.getByRole("button", { name: /选择配色/ }).first().click();
            await p.getByRole("menu").getByText(name, { exact: true }).click();
        };
        for (const [name, value] of [["浅色模式", "light"], ["深色模式", "dark"]]) {
            await p.emulateMedia({ colorScheme: value === "dark" ? "light" : "dark" });
            await manual(name);
            await theme(value);
            await p.reload();
            await open();
            await theme(value);
            await close();
        }
        await manual("跟随系统");
        await theme("light");
        assert.equal(requests.filter((x) => x.endsWith("/probe") || x.endsWith("/update")).length, 0);
        assert.deepEqual(issues, []);
        console.log("PASS", JSON.stringify({ topologyReads: count(), probeWrites: 0, errors: issues }));
    } catch (e) {
        await shot("failure");
        console.error(
            issues,
            await p
                .locator("body")
                .innerText()
                .then((s) => s.slice(0, 240)),
        );
        throw e;
    } finally {
        await browser.close();
        server.close();
    }
})().catch((e) => {
    console.error(e);
    process.exit(1);
});
