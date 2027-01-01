"""Validate the live v2 command inventory without a Java checkout."""
import json
import re
from pathlib import Path

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]
CAT = json.loads((HERE / "baseline.json").read_text(encoding="utf8"))


def read(path):
    return (ROOT / path).read_text(encoding="utf8")


def producers():
    sources = (ROOT / "panel/internal").rglob("*.go")
    return "\n".join(
        line.split("//", 1)[0] for path in sources
        if not path.name.endswith("_test.go") and "session" not in path.parts
        for line in path.read_text(encoding="utf8").splitlines()
    )


def verify(catalog, router, reports, callers, queue):
    goal = json.loads(read("tests/contracts/v2-target.json"))
    commands = {r[1] for r in CAT["commands"]} | set(goal["newCommands"])
    entries = re.findall(
        r'^\s*describe\[.+\]\("(\w+)", "(\w+)", (?:Urgent|Control|Probe), \w+Lane, (?:true|false)\),$',
        catalog, re.M,
    )
    start = router.index("func (w *WebSocketReporter) routeCommand(")
    route = router[start:router.index("func (w *WebSocketReporter) handleAddService", start)]
    actual = set()
    for case in re.findall(r'(?m)^\s*case (.+):$', route):
        actual.update(re.findall(r'"(\w+)"', case))
    if len(entries) != len(commands) or {op for op, cap in entries} != commands or actual != commands:
        raise ValueError("command register or agent consumer drift: " + str(commands ^ actual))
    if "op.Supported(features)" not in catalog or any(not cap for _, cap in entries):
        raise ValueError("capability check missing")
    # N05 applies only to local services in the installation allow-list
    # workflow. Managed rules require per-service evidence from N04.
    called = set(re.findall(r'"(\w+)"', callers))
    local = read("panel/internal/httpapi/local_listeners.go")
    if commands - called:
        raise ValueError("panel producer drift: " + str(commands - called))
    if (callers.count('"PauseService"') != 1 or
            'a.rpc(scoped, i.NodeID, i.ID, "PauseService", gost.PauseServicesRequest{Services: stop}' not in local or
            'session.WithScope(ctx, gost.LocalScope)' not in local or
            '"ConfirmPause", gost.PauseServicesRequest{Services: names}, &state' not in callers or
            'state[name] != "stopped" && state[name] != "absent"' not in callers):
        raise ValueError("local or managed pause contract changed")
    if 'wire.ResponseType(cmd.Type)' not in route or "wire.ResponseType(op.Name)" not in queue:
        raise ValueError("reply naming drift")
    for field in CAT["reports"]:
        if field not in reports:
            raise ValueError("report field " + field)
    routes = read("shared/protocol/wire.go") + read("shared/protocol/authority.go")
    for path in goal["routes"]:
        if f'"{path}"' not in routes:
            raise ValueError("missing route " + path)


if __name__ == "__main__":
    wanted = json.loads(read("tests/contracts/v2-target.json"))["tunnelProtocols"]
    for path in ("vite-frontend/src/pages/tunnel.tsx", "panel/internal/httpapi/tunnels.go"):
        definition = next(line for line in read(path).splitlines() if "tunnelProtocols =" in line)
        if re.findall(r'"(\w+)"', definition) != wanted:
            raise ValueError("tunnel protocol drift: " + path)
    cat = read("shared/protocol/catalog.go")
    agent = read("go-gost/x/socket/websocket_reporter.go")
    reports = read("shared/protocol/reports.go") + read("panel/internal/session/monitor.go")
    callers = producers()
    queue = read("panel/internal/session/queue.go")
    verify(cat, agent, reports, callers, queue)
    for args in [
        (cat.replace("AddService", "Unregistered"), agent, reports, callers, queue),
        (cat.replace("op.Supported(features)", "true"), agent, reports, callers, queue),
        (cat, agent.replace('case "TcpPing":', 'case "NoConsumer":'), reports, callers, queue),
        (cat, agent, reports.replace("nftInventoryComplete", "removed"), callers, queue),
        (cat, agent, reports, callers.replace('"ConfirmPause"', '"PauseService"'), queue),
        (cat, agent, reports, callers.replace('"absent"', '"other"'), queue),
        (cat, agent, reports, callers.replace('"NftFenceService"', '"Missing"'), queue),
        (cat, agent, reports, callers, queue.replace("wire.ResponseType", "wrong")),
        (cat, agent.replace("wire.ResponseType", "wrong"), reports, callers, queue),
    ]:
        try:
            verify(*args)
        except ValueError:
            continue
        raise ValueError("negative inventory control not detected")
    print("Legacy inventory and v2 command, report, route and tunnel contracts OK")
