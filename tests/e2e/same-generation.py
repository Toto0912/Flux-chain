#!/usr/bin/env python3
"""CPU-only integration check for a disposable Linux Docker host with nf_tables.
It creates a private bridge, no host port, and grants NET_ADMIN only to the
five node containers. The database and node directories live in tmpfs.
"""
import json
import re
import secrets
import subprocess
import sys
import time
from contextlib import ExitStack
from pathlib import Path


def docker(*args, data=None, quiet=False):
    result = subprocess.run(["docker", *args], input=data, stdout=subprocess.PIPE,
                            stderr=subprocess.PIPE, timeout=95)
    if result.returncode:
        # Do not echo arguments, SQL, session tokens or user input.
        if not quiet:
            print("docker", args[0], "failed with status", result.returncode, file=sys.stderr)
        if args[-1] == "setup":
            print(re.sub(r"[a-fA-F0-9]{32,}", "<hidden>", result.stderr.decode(errors="replace")[-410:]), file=sys.stderr)
        raise RuntimeError("docker " + args[0])
    return result.stdout.decode().strip()


def wait(label, match, timeout=45):
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        if match():
            return
        time.sleep(0.5)
    raise AssertionError("timeout waiting for " + label)


def address(container):
    value = docker("inspect", "-f", "{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}", container)
    if not re.fullmatch(r"[0-9.]+", value):
        raise AssertionError("expected one IPv4 address")
    return value


def run(clean, node, backend, frontend):
    label = "flux-check-" + secrets.token_hex(6)
    net = docker("network", "create", "--internal", "--label", "flux-check=" + label, label)
    clean.callback(docker, "network", "rm", net)
    state = docker("volume", "create", "--label", "flux-check=" + label)
    clean.callback(docker, "volume", "rm", state)

    def start(alias, *args):
        ref = docker("run", "-d", "--pull", "never", "--network", label,
                     "--network-alias", alias, "--label", "flux-check=" + label, *args)
        clean.callback(docker, "rm", "-fv", ref)
        return ref

    password, root, signing, admin = [secrets.token_hex(32) for _ in range(4)]
    db = start("mysql", "--tmpfs", "/var/lib/mysql:rw", "-e", "MYSQL_ROOT_PASSWORD=" + root,
               "-e", "MYSQL_DATABASE=testpanel", "-e", "MYSQL_USER=fixture",
               "-e", "MYSQL_PASSWORD=" + password, "mysql:5.7",
               "--character-set-server=utf8mb4", "--collation-server=utf8mb4_unicode_ci")

    def sql(query, quiet=False):
        script = 'export MYSQL_PWD="$MYSQL_PASSWORD"; exec mysql -h127.0.0.1 -u"$MYSQL_USER" --default-character-set=utf8mb4 -N -B testpanel'
        return docker("exec", "-i", db, "sh", "-ec", script,
                      data=query if isinstance(query, bytes) else query.encode(), quiet=quiet)

    def ready():
        try:
            return sql("SELECT 1", True) == "1"
        except RuntimeError:
            return False

    wait("MySQL", ready, 90)
    sql((Path(__file__).resolve().parents[2] / "gost.sql").read_bytes())
    env = ["-v", state + ":/var/lib/fluxchain", "-e", "DB_NAME=testpanel", "-e", "DB_USER=fixture",
           "-e", "DB_PASSWORD=" + password, "-e", "JWT_SECRET=" + signing, backend]
    docker("run", "--pull", "never", "--rm", "--network", label, *env, "setup")
    sql(f"UPDATE user SET user='qa',pwd=MD5('{admin}'),exp_time=4102444800000 WHERE id=1;"
        "UPDATE vite_config SET value='false' WHERE name='captcha_enabled';")
    target = start("echo", "node:20-alpine", "node", "-e", ECHO)
    client = start("client", "node:20-alpine", "sleep", "600")
    dst = address(target)
    refs, ips, keys = {}, {}, {}
    for n in range(1, 6):
        refs[n] = start("n" + str(n), "--cap-add", "NET_ADMIN", "--sysctl", "net.ipv4.ip_forward=1",
                        "--add-host", "game.test:" + dst, "--tmpfs", "/srv:rw,exec", "-v", str(node) + ":/node:ro",
                        "node:20-alpine", "sleep", "600")
        ip = ips[n] = address(refs[n])
        key = keys[n] = secrets.token_hex(16)
        sql("INSERT INTO node(id,name,secret,ip,server_ip,port_sta,port_end,created_time,status,"
            "nft_enabled,nft_admin_state,nft_policy_epoch)"
            f" VALUES({n},'n{n}','{key}','{ip}','{ip}',13300,21300,1,0,1,'READY',1)")
    sql("INSERT INTO tunnel(id,name,in_node_id,in_ip,out_node_id,out_ip,type,flow,created_time,updated_time,status)"
        f" VALUES(1,'direct',1,'{ips[1]}',1,'{ips[1]}',1,1,1,1,1)")
    panel = start("backend", *env)
    front = start("frontend", frontend)
    token = ""

    def call(path, obj):
        if path in ("forward/create", "forward-chain/create") and "requestId" not in obj:
            import secrets
            obj = dict(obj, requestId=secrets.token_hex(16))
        return json.loads(docker("exec", "-i", client, "node", "-e", REQUEST, path,
                                 data=json.dumps([token, obj]).encode()))

    def ok(path, obj):
        result = call(path, obj)
        if result.get("code") != 0:
            raise AssertionError((path, result.get("code"), result.get("msg")))
        return result.get("data")

    def edit(kind, ident, **changes):
        current = next(row for row in ok(kind + "/list", {}) if row["id"] == ident)
        original = {field: current.get(field) for field in changes}
        draft = dict(id=ident, expectedVersion=current["editVersion"], original=original, changes=changes)
        path = kind + "/update"
        preview = ok(path, dict(draft, preview=True))
        if call(path, draft)["code"] != 409:
            raise AssertionError("unreviewed " + kind + " edit accepted")
        ok(path, dict(draft, impactStamp=preview["impact"]["stamp"]))

    def healthy():
        try:
            return docker("exec", panel, "/panel", "health", quiet=True) is not None
        except RuntimeError:
            return False

    wait("panel", healthy)
    token = ok("user/login", {"username": "qa", "password": admin})["token"]
    for n, ref in refs.items():
        cfg = {"addr": address(front) + ":80", "secret": keys[n], "http": 0, "tls": 0, "socks": 0}
        docker("exec", "-i", ref, "sh", "-ec",
               """cd /srv; umask 077; cp /node gost; chmod 700 gost
                  echo '{"services":[],"chains":[],"authers":[]}' >gost.json; cat >config.json""",
               data=json.dumps(cfg).encode())
        docker("exec", "-d", ref, "sh", "-ec", "cd /srv; exec ./gost >log 2>&1")
    wait("five node sessions", lambda: sql("SELECT COUNT(*) FROM node WHERE status=1") == "5")
    for n in refs:
        ok("node/nft/verify", {"id": n})
    print("PASS five v2 nodes through the candidate proxy", flush=True)

    def flows(port, expect=True):
        for protocol in ("tcp", "udp"):
            key = "check-" + secrets.token_hex(10)
            result = docker("exec", client, "node", "-e", CLIENT, protocol, ips[1], str(port), key)
            received = key in docker("logs", target)
            if expect and result != key + "@" + dst or not expect and result != "closed" or received != expect:
                raise AssertionError((port, protocol, "listener", result, "target", received))

    f = dict(name="ordinary", tunnelId=1, inPort=14501, remoteAddr=dst + ":19987",
             strategy="fifo", probeMode="tcp", forwardEngine="gost", nftTargetFamily=4)
    edit("tunnel", 1, name="direct entry")
    ok("forward/create", f)
    flows(14501)
    fid = int(sql("SELECT id FROM forward WHERE in_port=14501"))
    edit("forward", fid, forwardEngine="nftables", remoteAddr="game.test:19987", nftTargetFamily=4)
    flows(14501)
    ok("forward/pause", {"id": fid})
    flows(14501, False)
    ok("forward/resume", {"id": fid})
    flows(14501)
    print("PASS GOST to nftables address change, pause and resume for TCP and UDP", flush=True)
    chain = dict(name="two by two", inPort=14502, inNodeId=1, remoteAddr="game.test:19987", protocol="udp",
                 strategy="fifo", probeMode="tcp", probeIntervalMs=300000, probeTimeoutMs=2000,
                 switchThresholdMs=1000, chainEngine="nftables", hops=[{"nodeIds": [2, 3]}, {"nodeIds": [4, 5]}])
    ok("forward-chain/create", chain)
    flows(14502)
    wait("both owners billed", lambda: sql(
        "SELECT COUNT(DISTINCT m.stream_key) FROM meter_stream m"
        " JOIN meter_receipt c ON c.stream_key=m.stream_key AND c.seq=m.last_seq AND c.digest=m.last_digest"
        " JOIN engine_resource r ON r.node_id=m.node_id AND r.binding_id=m.binding_id"
        " AND r.owner_kind=m.owner_kind AND r.owner_id=m.owner_id AND r.generation=m.generation"
        " WHERE r.state='active' AND m.engine='nftables' AND m.state='active' AND m.last_seq>0"
        " AND m.raw_d>0 AND m.raw_u>0 AND m.gap IS NULL"
    ) == "4")
    if sql("SELECT COUNT(DISTINCT owner_kind) FROM meter_stream WHERE state='active' AND engine='nftables'") != "2":
        raise AssertionError("missing ordinary or chain meter")
    if sql("SELECT COUNT(*) FROM forward_chain WHERE status=1 AND effective_engine='nftables' AND JSON_LENGTH(paths_json)=4") != "1":
        raise AssertionError("incomplete path set")
    print("PASS real TCP/UDP delivery across a 2x2 chain, independent target receipt and accounting", flush=True)
    cid = int(sql("SELECT id FROM forward_chain WHERE in_port=14502"))
    edit("forward-chain", cid, name="reviewed chain")
    if sql("SELECT name FROM forward_chain WHERE id=" + str(cid)) != "reviewed chain":
        raise AssertionError("chain edit missing")
    print("PASS versioned edits and rejected unreviewed saves for all three editors", flush=True)
    ok("forward-chain/set-status", {"id": cid, "status": 0})
    flows(14502, False)
    # A stopped listener can still have a final packet in flight. A pending
    # response is provisional. Verify both deletion and accounting in MySQL.
    for path, owner, table in (("forward-chain", cid, "forward_chain"), ("forward", fid, "forward")):
        reply = call(path + "/delete", {"id": owner})
        if reply.get("code") not in (0, 202):
            raise AssertionError((path, reply.get("code"), reply.get("msg")))
        print("deletion", path, reply["code"], flush=True)
        wait(path + " removal", lambda: sql("SELECT COUNT(*) FROM " + table + " WHERE id=" + str(owner)) == "0")
    wait("cleanup", lambda: sql(
        "SELECT (SELECT COUNT(*) FROM engine_resource)+(SELECT COUNT(*) FROM node_port_reservation)"
        "+(SELECT COUNT(*) FROM engine_usage_binding WHERE settlement_status<>'SETTLED')"
        "+(SELECT COUNT(*) FROM meter_stream WHERE state<>'ended' OR final_proof IS NULL OR gap IS NOT NULL)"
    ) == "0")
    flows(14501, False)
    flows(14502, False)
    print("PASS stopped and deleted listeners closed, ports released and meters settled")


ECHO = r"""
const tcp = require("net"), udp = require("dgram").createSocket("udp4");
tcp.createServer(c => {
  c.on("error", () => {});
  c.once("data", b => {
    console.log(b.toString());
    c.end(b + "@" + c.localAddress);
  });
}).listen(19987, "0.0.0.0");
udp.on("message", (b, r) => {
  console.log(b.toString());
  const addr = Object.values(require("os").networkInterfaces()).flat().find(a => !a.internal && a.family === "IPv4");
  udp.send(b + "@" + addr.address, r.port, r.address);
}).bind(19987, "0.0.0.0");
"""
CLIENT = r"""
const [proto, host, port, ticket] = process.argv.slice(1);
const done = (msg) => { process.stdout.write(msg.toString(), () => process.exit(0)); };
const closed = () => done("closed");
setTimeout(closed, 1600);
if (proto === "tcp") {
  const socket = require("net").connect(+port, host, () => socket.write(ticket));
  let body = "";
  socket.on("error", closed).on("data", b => { body += b; }).on("end", () => done(body || "closed"));
} else {
  const socket = require("dgram").createSocket("udp4");
  socket.on("error", closed).on("message", done);
  socket.send(ticket, +port, host);
}
"""
REQUEST = r"""
const [token, body] = JSON.parse(require("fs").readFileSync(0, "utf8"));
fetch("http://frontend/api/v1/" + process.argv[1], {
    method: "POST", headers: {"Content-Type":"application/json", ...(token && {Authorization: token})},
    body: JSON.stringify(body), signal: AbortSignal.timeout(35000)
}).then(r => r.json()).then(j => console.log(JSON.stringify(j))).catch(() => process.exit(2));
"""

if __name__ == "__main__":
    binary, backend_image, frontend_image = sys.argv[1:]
    with ExitStack() as stack:
        run(stack, Path(binary).resolve(strict=True), backend_image, frontend_image)
