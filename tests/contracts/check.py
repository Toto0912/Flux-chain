"""Validate the migration inventory and compare independent control runs offline."""
import argparse
import copy
import json
import re
from pathlib import Path

HERE = Path(__file__).resolve().parent


def read(path):
    return path.read_text(encoding="utf-8")


def require(ok, what):
    if not ok:
        raise ValueError(what)


def compare(a, b, path=""):
    if type(a) is not type(b):
        raise ValueError(f"{path}: type")
    if isinstance(a, dict):
        require(a.keys() == b.keys(), f"{path}: fields {a.keys() ^ b.keys()}")
        for key in a:
            compare(a[key], b[key], f"{path}/{key}")
    elif isinstance(a, list):
        require(len(a) == len(b), f"{path}: cardinality")
        for i, (x, y) in enumerate(zip(a, b)):
            compare(x, y, f"{path}/{i}")
    else:
        require(a == b, f"{path}: mismatch")


def outcome(directory):
    events = json.loads(read(directory / "api.json"))
    action = {}
    # Preserve the original v1 control capture. Validate the extra reads
    # and both edit checks in a v2 capture before comparing business fields.
    opened, review = {}, None
    v2 = any(e["path"].partition("?")[0] == "forward/create" and
             "requestId" in e["request"] for e in events)
    for event in events:
        path = event["path"].partition("?")[0]
        response = event["response"]
        require(response["code"] == 0, path)
        data = response.get("data")
        if path == "forward-chain/topology":
            if not data.get("selected") or data["selected"].get("measuredMs") is None:
                continue
            fields = ("protocol", "probeMode", "strategy", "effectiveEngine", "effectivePlan")
        elif path == "forward-chain/create":
            fields = ("name", "inNodeId", "inPort", "remoteAddr", "probeMode",
                      "chainEngine", "effectiveEngine", "strategy", "protocol", "status")
        elif path == "forward/preflight":
            fields = ("eligible", "engine", "reasons", "errorCodes", "billingBasis",
                      "nftTargetFamily", "requiresDomain", "domainTargets")
        elif path == "user/login":
            fields = ("role_id", "name")
        else:
            fields = ()
        body = copy.copy(event["request"])
        if path == "forward/list":
            opened = {row["id"]: row for row in data}
            continue
        if path == "forward/update" and (v2 or opened or "expectedVersion" in body):
            row = opened.get(body["id"], {})
            version = body.pop("expectedVersion", None)
            require(isinstance(version, str) and re.fullmatch("[0-9a-f]{64}", version)
                    and version == row.get("editVersion"), "edit version")
            if "expectedStatus" in body:
                compare(row["status"], body.pop("expectedStatus"), "edit status")
            if body.pop("preview", False) is True:
                stamp = data["impact"]["stamp"]
                require(isinstance(stamp, str) and re.fullmatch("[0-9a-f]{64}", stamp),
                        "preview stamp")
                review = dict(body, expectedVersion=version, impactStamp=stamp)
                continue
            compare(review, dict(body, expectedVersion=version), "confirmed edit")
            require(set(body) == {"id", "impactStamp", "original", "changes"}, "edit envelope")
            original, changes = body["original"], body["changes"]
            editable = {"name", "inPort", "remoteAddr", "tunnelId", "forwardEngine",
                      "nftTargetFamily", "strategy", "probeMode"}
            require(changes and changes.keys() == original.keys() and changes.keys() <= editable,
                    "editable keys")
            for key, value in changes.items():
                compare(row.get(key), original[key], "edit baseline/" + key)
                require(value != original[key], "unchanged field/" + key)
            # Preserve the v1 control run. Compare the resulting public fields
            # after checking the exact v2 delta at preview and at confirmation.
            body = {key: changes.get(key, row.get(key)) for key in editable}
            body.update(id=row["id"], userId=row["userId"])
            review = None
        # Normalize request IDs only after validating their format.
        if path in ("forward/create", "forward-chain/create") and "requestId" in body:
            key = body.pop("requestId")
            require(isinstance(key, str) and re.fullmatch("[0-9a-f]{32}", key), path)
        action[path] = {"input": body, "code": response["code"],
                        "data": {key: data[key] for key in fields}}
    expected = {"user/login", "forward/create", "forward/preflight", "forward/update",
                "forward/pause", "forward/resume", "forward-chain/create",
                "forward-chain/topology"}
    require(review is None and expected == action.keys(), "control actions incomplete")
    return {"protocol": action, "business": json.loads(read(directory / "outcome.json"))}


def legacy(root, cat):
    java = root / "springboot-backend/src"
    declarations = {}
    for p in (java / "test/java").rglob("*.java"):
        declarations[p.stem] = len(re.findall(
            r"(?m)^\s*@(?:[a-z.]*\.)?(?:Test|ParameterizedTest)\b", read(p)))
    compare({r[1]: int(r[2]) for r in cat["legacyTests"]}, declarations, "tests")
    controller = {}
    for p in (java / "main/java/com/admin/controller").glob("*.java"):
        s = read(p)
        prefix = re.search(r'@RequestMapping\("(/api/v1[^"]*)"\)', s)
        if not prefix:
            continue
        for m in re.finditer(r'@(Post|Get)Mapping\("([^"]*)"\)', s):
            path = prefix[1][7:] + m[2]
            public = path in ("/config/get", "/user/login") or path.startswith("/captcha/")
            annotation = s[:m.start()].rsplit("}", 1)[-1] + s[m.end():].partition("public ")[0]
            admin = "@RequireRole" in s.partition("public class")[0] or "@RequireRole" in annotation
            controller[m[1].upper() + " " + path] = "公" if public else "管" if admin else "登"
    compare({r[1]: r[2] for r in cat["http"]}, controller, "HTTP")
    src = read(root / "go-gost/x/socket/websocket_reporter.go")
    commands = set()
    for labels in re.findall(r'(?m)^\s*case ("[^:\n]+"):', src):
        commands.update(re.findall(r'"([A-Z]\w+)"', labels))
    compare(sorted(r[1] for r in cat["commands"]), sorted(commands), "commands")
    flags = re.search('const probeCapabilities = "([^"]+)"', src)[1]
    compare(sorted(cat["capabilities"]), sorted(re.findall(r"&(\w+)=1", flags)), "capabilities")
    tables = re.findall(r'(?im)^CREATE TABLE (?:IF NOT EXISTS )?`?(\w+)', read(root / "gost.sql"))
    compare(sorted(x[1] for x in cat["storage"]), sorted(tables), "tables")


def verify(cat):
    for name, prefix, count in [("http", "H", 76), ("commands", "N", 38), ("storage", "D", 26),
                                ("legacyTests", "T", 48), ("cases", "C", 64)]:
        compare([f"{prefix}{i:02d}" for i in range(1, count+1)], [r[0] for r in cat[name]])
    require(len(set(cat["capabilities"])) == 28, "capability loss")
    require(len(set(cat["reports"])) == 9, "missing report")
    require(sum(int(r[2]) for r in cat["legacyTests"]) == 378, "test inventory")
    sample = json.loads(read(HERE / "control.json"))
    require(set(sample) == {"protocol", "business"}, "unexpected baseline section")
    require(sample["business"]["paths"] == 4 and sample["business"]["metered"], "fixture")
    return sample


def negative(sample):
    for field in ("nftExitIp", "targets", "role", "rawD", "withheld", "consumer"):
        clone = copy.deepcopy(sample)
        if field == "nftExitIp":
            del clone[field]
        elif field == "targets":
            clone[field].reverse()
        elif field == "consumer":
            clone[field].pop()
        else:
            clone[field] += 1
        try:
            compare(sample, clone)
        except ValueError:
            continue
        raise ValueError(f"missed mutation {field}")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--legacy", type=Path)
    ap.add_argument("runs", type=Path, nargs="*")
    args = ap.parse_args()
    cat = json.loads(read(HERE / "baseline.json"))
    ref = verify(cat)
    if args.legacy:
        legacy(args.legacy, cat)
    negative(json.loads(read(HERE / "handover.json"))["facts"])
    for run in args.runs:
        compare(ref, outcome(run), run.name)
    print("inventory OK, 6 negative controls, runs:", len(args.runs))


if __name__ == "__main__":
    main()
