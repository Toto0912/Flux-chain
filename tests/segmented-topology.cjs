// Read-only local fixture host for the production frontend build. No control-plane requests.
const fs = require("node:fs");
const path = require("node:path");
const http = require("node:http");
const dir = process.env.FC_FIXTURES;
if (!dir) throw new Error("Set FC_FIXTURES to an external directory, then run go test -count=1 ./internal/route from panel");
const dist = path.resolve(process.env.FC_DIST || "vite-frontend/dist");
const read = (name) => JSON.parse(fs.readFileSync(path.join(dir, name + ".json"), "utf8"));

function dense(n, failure, split = false) {
    const d = read("F1");
    const col = [["E"], ...["A", "B", "C"].map((k) => Array.from({ length: n }, (_, i) => k + (i + 1))), ["T1"]];
    const labels = ["入口", "东京", "西雅图", "波特兰", "目标"];
    d.vertices = col.flatMap((ids, column) =>
        ids.map((id) => ({
            column,
            id,
            label: labels[column] + " " + id,
            kind: ["ENTRY", "HOP", "HOP", "EXIT", "TARGET"][column],
        })),
    );
    const primary = ["E", "A3", "B2", failure ? "C1" : "C4", "T1"];
    d.edges = [];
    d.samples = [];
    d.paths = [];
    for (let k = 1; k < 5; k++)
        for (const from of col[k - 1])
            for (const to of col[k]) {
                const logicalEdgeId = from + "-" + to;
                const down = to === "A5" || (failure && logicalEdgeId === "B2-C4");
                const state = down ? "DOWN" : to === "B5" ? "UNKNOWN" : "UP";
                const latencyMs =
                    { "E-A3": 44.8, "A3-B2": 87.3, "B2-C4": 4.6, "C4-T1": 3.8, "B2-C1": 6.9, "C1-T1": 8.4 }[
                        logicalEdgeId
                    ] ?? [0, 50, 95, 11, 9][k] + (d.edges.length % 11);
                const count = split ? 2 : 1;
                d.edges.push({
                    id: logicalEdgeId,
                    from,
                    to,
                    state,
                    upCount: state === "UP" ? count : 0,
                    expectedCount: count,
                });
                for (let port = 0; port < count; port++)
                    d.samples.push({
                        edgeId: logicalEdgeId + (port ? "-2" : ""),
                        logicalEdgeId,
                        host: "192.0.2." + k,
                        port: 31000 + d.samples.length,
                        transport: "tls",
                        service: "fcx_7_" + to,
                        phase: k === 4 ? "TARGET" : "LOCAL_ACK",
                        evidenceScope: k === 4 ? "TCP_TARGET" : "RELAY",
                        sampledAt: d.finishedAt,
                        state,
                        latencyMs: state === "UP" ? latencyMs : null,
                        reason: down ? "PROBE_TIMEOUT" : state === "UNKNOWN" ? "BUSY" : null,
                    });
            }
    for (const a of col[1])
        for (const b of col[2])
            for (const c of col[3]) {
                d.paths.push({
                    pathIndex: d.paths.length,
                    links: ["E-" + a, a + "-" + b, b + "-" + c],
                    targets: [c + "-T1"],
                });
            }
    const edgeIds = primary.slice(1).map((v, i) => primary[i] + "-" + v);
    const pathIndex = d.paths.findIndex((p) => p.links.join() == edgeIds.slice(0, -1).join());
    d.confirmedNodes = primary.slice(1, -1);
    d.selected = {
        pathIndex,
        targetRef: "T1",
        edgeIds,
        estimatedMs: failure ? 147.4 : 140.5,
        measuredMs: failure ? 154.1 : 146.9,
    };
    d.decision = {
        totalPaths: d.paths.length,
        verifiedPaths: 3,
        reason: failure ? "SWITCHED_FAILURE" : "KEPT_THRESHOLD",
    };
    d.checks = [];
    d.sampleCount = d.samples.length;
    d.state = "PARTIAL";
    return d;
}

function initialSnapshot(d) {
    if (!d.selected || !(d.sampleCount > 200)) return d;
    const { pathIndex, segmentBindings, edgeIds } = d.selected;
    const referenced = new Set(d.paths[pathIndex].targets);
    for (const id of segmentBindings?.map((b) => b.sampleEdgeId) ?? edgeIds) referenced.add(id);
    return { ...d, samples: d.samples.filter((s) => referenced.has(s.edgeId)) };
}

function start(port = 0, identity = () => ({ role_id: 0, sub: "1" })) {
    const fixtures = [
        ["F1 · 双跳线路", read("F1")],
        ["F1-B · 故障切换", read("F1-B")],
        ["F2 · 15 台候选", dense(5, false)],
        ["F2-B · 24 台候选", dense(8, true)],
        ["多端口 · 288 个样本", dense(8, false, true)],
    ];
    if (process.env.FC_REAL)
        for (const i of [1, 3, 5, 6, 8, 10, 12]) {
            const d = read("topo" + i);
            fixtures.push(["实测回放 · " + d.protocol.toUpperCase() + " / " + d.probeMode + " · " + d.strategy, d]);
        }
    const chains = fixtures.map(([name, d], k) => {
        d.chainId = k + 1;
        d.snapshotId = "snapshot-" + k;
        const paths = d.paths.map((p) => ({
            name: "fcroute_" + (k + 1) + "_" + p.pathIndex,
            hops: p.links.map((id) => {
                const edge = d.edges.find((e) => e.id === d.samples.find((s) => s.edgeId === id)?.logicalEdgeId);
                return { nodeName: d.vertices.find((v) => v.id === edge?.to)?.label };
            }),
            available: p.pathIndex === d.selected.pathIndex,
            latencyMs: p.pathIndex === d.selected.pathIndex ? d.selected.measuredMs : null,
        }));
        return {
            id: k + 1,
            name,
            userId: 1,
            userName: "验收环境",
            inNodeId: 1,
            inPort: 22000 + k + 1,
            protocol: d.protocol,
            probeMode: d.probeMode,
            strategy: d.strategy,
            selectedPathIndex: d.selected.pathIndex,
            status: 1,
            pathsJson: JSON.stringify(paths),
            hopsJson: "[]",
            remoteAddr: d.business.join(","),
            probeIntervalMs: 300000,
            probeTimeoutMs: 3000,
            switchThresholdMs: 3,
            topologySummary: { state: d.state, snapshotId: d.snapshotId, effectivePlan: d.effectivePlan },
        };
    });
    const requests = [];
    const server = http.createServer(async (req, res) => {
        const url = new URL(req.url, "http://localhost");
        const route = url.pathname;
        if (req.method === "POST") {
            let raw = "";
            for await (const chunk of req) raw += chunk;
            const q = JSON.parse(raw || "{}");
            requests.push(route);
            let data = null;
            if (route.endsWith("/forward-chain/list")) data = chains;
            else if (route.endsWith("/node/list")) data = [{ id: 1, name: "入口 E", serverIp: "192.0.2.1", status: 1 }];
            else if (route.endsWith("/forward-chain/topology")) {
                const d = fixtures[q.id - 1]?.[1];
                if (d)
                    data = q.snapshotId
                        ? {
                              chainId: q.id,
                              snapshotId: d.snapshotId,
                              samples: d.samples.slice(q.cursor, q.cursor + 100),
                          }
                        : initialSnapshot(d);
            } else if (route.includes("/config/")) data = [];
            res.setHeader("Content-Type", "application/json");
            res.end(JSON.stringify(data == null ? { code: -1, msg: "只读验收环境" } : { code: 0, data }));
            return;
        }
        if (route === "/forward-chain" || route === "/forward" || route === "/tunnel" || route === "/node" || route === "/limit" || route === "/config" || route === "/") {
            const html = fs.readFileSync(path.join(dist, "index.html"), "utf8");
            // Local fixture identity has no valid signature. It is accepted only by this static preview.
            const payload = Buffer.from(
                JSON.stringify({ ...identity(), user: "Demo", exp: 4102444800 }),
            ).toString("base64url");
            const setup =
                '<script>localStorage.setItem("token","fixture.' +
                payload +
                '.local");localStorage.setItem("name","只读验收");' +
                'if(location.search.includes("open=1")){const timer=setInterval(()=>{const b=Array.from(document.querySelectorAll("button")).find(b=>b.textContent==="延迟拓扑");if(b){b.click();clearInterval(timer)}},100)}</script>';
            res.setHeader("Content-Type", "text/html; charset=utf-8");
            res.end(route === "/" && url.searchParams.has("guest") ? html : html.replace("<head>", "<head>" + setup));
            return;
        }
        const file = path.resolve(dist, "." + route);
        if (!file.startsWith(dist + path.sep) || !fs.existsSync(file) || !fs.statSync(file).isFile()) {
            res.writeHead(404);
            res.end();
            return;
        }
        res.setHeader(
            "Content-Type",
            { ".js": "text/javascript", ".css": "text/css", ".svg": "image/svg+xml" }[path.extname(file)] ||
                "application/octet-stream",
        );
        fs.createReadStream(file).pipe(res);
    });
    server.listen(port, "127.0.0.1");
    return { server, requests, fixtures, chains };
}
module.exports = start;
if (require.main === module) start(18766);
