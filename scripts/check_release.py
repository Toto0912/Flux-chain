#!/usr/bin/env python3
"""Fail before building images if the candidate version or packaging inputs drift."""
import argparse
import hashlib
import json
from pathlib import Path
import re
import sys
import tarfile

sys.dont_write_bytecode = True

root = Path(__file__).resolve().parents[1]


def read(name):
    return (root / name).read_text(encoding="utf-8")


def require(ok, problem):
    if not ok:
        raise SystemExit(problem)


version = read("VERSION").strip()
require(re.fullmatch(r"\d+\.\d+\.\d+(?:-[0-9A-Za-z.-]+)?", version), "Invalid VERSION")
parser = argparse.ArgumentParser()
parser.add_argument("tag", nargs="?")
parser.add_argument("--dist", type=Path, help="verify the complete release, including both migration kits")
args = parser.parse_args()
if args.tag:
    require(args.tag == "v" + version, "Tag and application versions differ")
require((root / "vite-frontend/pnpm-lock.yaml").is_file(), "Missing frontend lockfile")
require(json.loads(read("vite-frontend/package.json"))["version"] == version, "Frontend version differs")
for script in ("panel_install.sh", "install.sh"):
    body = read(script)
    require(f'RELEASE_VERSION="{version}"' in body and "/releases/download/v$RELEASE_VERSION" in body, script)
require(f'nodeAgentVersion = "{version}"' in read("go-gost/version.go"), "Node version differs")
require(f'Flux-chain panel {version}"' in read("panel/cmd/panel/main.go"), "Backend version differs")
require(f'/releases/download/v{version}/install.sh' in read("panel/internal/httpapi/config.go"),
        "Node installer URL differs")
require(re.search(r"(?m)^\s*Major\s*=\s*2\s*$", read("shared/protocol/wire.go")), "Protocol version differs")
for f in ("panel/internal/cutover/inventory.go", "panel/internal/httpapi/cutover.go"):
    require(f'Agent != "{version}"' in read(f), "Maintenance version differs in " + f)
for family in (4, 6):
    name = f"docker-compose-v{family}.yml"
    text = read(name)
    for component in ("backend", "frontend"):
        require(f'ghcr.io/toto0912/flux-chain-{component}:{version}' in text, name + " image version differs")
    for line in ("dockerfile: panel/Dockerfile", '["CMD", "/panel", "health"]', "panel_state:/var/lib/fluxchain"):
        require(line in text, "Incomplete v2 deployment in " + name)
    require("JAVA_OPTS" not in text and "entrypoint-initdb" not in text, "Legacy initialization in " + name)
for name in ("gost.sql", "panel/internal/captcha/assets/fonts/OFL.txt", "panel/internal/store/schema.tsv",
             "docs/v2-upgrade.md", "docs/分段探测使用说明.md"):
    require((root / name).stat().st_size > 0, "Release resource missing: " + name)
require("nft_exit_ip" in read("gost.sql"), "Fresh schema lacks explicit egress IP")
sql_digest = hashlib.sha256((root / "gost.sql").read_bytes()).hexdigest()
require(f'FRESH_SQL_SHA256="{sql_digest}"' in read("panel_install.sh"), "Fresh schema checksum differs")
schema_dir = root / "panel/internal/store"
manifest = json.loads(read("panel/internal/store/migration-" + version + ".json"))
require(manifest["source"] == "1.9.9" and manifest["target"] == version, "Wrong migration source or target")
for name in ("schema-1.9.9.tsv", "schema.tsv", version + ".sql"):
    require(hashlib.sha256((schema_dir / name).read_bytes()).hexdigest() == manifest["schema"][name], "Migration artifact differs: " + name)
steps = [q.strip() for q in (schema_dir / (version + ".sql")).read_text(encoding="utf-8").split(";") if q.strip()]
require(len(steps) == len(manifest["steps"]) and len(steps) > 1, "Incomplete v2 migration")
for i, (q, expected) in enumerate(zip(steps, manifest["steps"])):
    require(expected == dict(order=i+1, statement=" ".join(q.split()[:3]), sha256=hashlib.sha256(q.encode()).hexdigest()),
            "Review migration step " + str(i+1))
    require(q.startswith(("ALTER TABLE engine_usage_binding", "ALTER TABLE statistics_flow", "CREATE TABLE ", "CREATE INDEX ")), "Unexpected migration statement")
require(read("README.md").startswith("# FluxChain v" + version + "\n"), "README version differs")
require("docs/v2-upgrade.md" in read("scripts/package_release.py"), "Missing offline migration guide")

pins = read("shared/handoff/manifest.go")
prior = json.loads(read("tests/contracts/release-1.9.9.json"))
for name, value in {"Source": "1.9.9", "Version": version, "Schema": "1.9.9-to-" + version,
                    "OldBackend": prior["linux_amd64_configs"]["backend"],
                    "OldFrontend": prior["linux_amd64_configs"]["frontend"]}.items():
    require(re.search(rf'(?m)^\s*{name}\s*=\s*"{re.escape(value)}"$', pins), "Wrong handoff reference " + name)
for arch in ("amd64", "arm64"):
    wanted = prior["assets"]["gost-linux-" + arch]
    require(re.search(rf'case "{arch}":\s*return "{wanted}"', pins), "Source node mismatch " + arch)
for pattern in (f'BuildID = "{version}"', f'SchemaRevision = "1.9.9-to-{version}"'):
    require(pattern in read("panel/internal/store/migration.go"), "Database plan or build mismatch")
require('./cmd/flux-migrate' in read("build_node.sh"), "Local migration executable missing")


def verify_dist(out):
    from package_release import GUIDES, checksum, image_ids
    programs = {f"{tool}-linux-{arch}" for tool in ("gost", "flux-migrate") for arch in ("amd64", "arm64")}
    scripts = {"install.sh", "panel_install.sh"}
    packs = {kind: f"fluxchain-{kind}-v{version}.tar.gz"
             for kind in ("offline-amd64", "migrate", "panel", "images-amd64")}
    ref = f"handoff-{version}.json"
    assets = programs | scripts | set(packs.values()) | {ref}
    require({p.name for p in out.iterdir()} == assets | {"SHA256SUMS"}, "Unexpected or incomplete distribution")
    digests = {}
    for name in sorted(assets):
        f = out / name
        require(f.is_file() and not f.is_symlink(), "Invalid asset " + name)
        if name in programs:
            with f.open("rb") as stream:
                header = stream.read(20)
            machine = 62 if name.endswith("amd64") else 183
            require(header[:6] == b"\x7fELF\x02\x01" and int.from_bytes(header[18:20], "little") == machine,
                    "Wrong executable architecture " + name)
        digests[name] = checksum(f)
    require((out / "SHA256SUMS").read_bytes() == sums(digests), "Wrong outer checksums")
    image = packs["images-amd64"]
    files = {name: checksum(root / name) for name in scripts | {"VERSION", "gost.sql", "docker-compose-v4.yml", "docker-compose-v6.yml"}}
    for name in scripts:
        require(digests[name] == files[name], "Installer differs from checkout " + name)
    files.update({name: digests[name] for name in programs})
    files.update(manifest["schema"])
    plan = "migration-" + version + ".json"
    files[plan] = checksum(schema_dir / plan)
    expected = {"from": "1.9.9", "version": version, "schema": "1.9.9-to-" + version,
                **image_ids(out / image), "files": {**files, "panel-images.tar.gz": digests[image]}}
    require(json.loads((out / ref).read_bytes()) == expected, "Migration package or image identities differ")
    files[ref] = digests[ref]
    files["handoff.SHA256SUMS"] = hashlib.sha256(sums(files)).hexdigest()
    require({"docs/v2-upgrade.md", "docs/v1.9.9过渡升级.md", "docs/流量结算回执维护.md",
             "docs/计量与部署历史维护.md", "README.md", "LICENSE"} <= set(GUIDES), "Incomplete release documentation")
    for name in GUIDES:
        files[name] = checksum(root / name)
    resources = {"database/" + version + ".sql": files[version + ".sql"]}
    for name in ("gost.sql", "VERSION", "docker-compose-v4.yml", "docker-compose-v6.yml"):
        resources[name] = files[name]
    full = {**files, **resources, "images/panel-images.tar.gz": digests[image]}
    for name in programs:
        if name.startswith("gost-"):
            full["artifacts/" + name] = digests[name]
    for kind, items in (("migrate", files), ("offline-amd64", full), ("panel", resources)):
        pending = dict(items)
        with tarfile.open(out / packs[kind], "r|gz") as archive:
            for item in archive:
                require(item.isfile() and item.name in pending, f"{kind} unexpected member {item.name}")
                if item.name in programs or item.name.startswith("artifacts/"):
                    require(item.mode & 0o111, "Executable bit missing " + item.name)
                require(pending.pop(item.name) == hashlib.file_digest(archive.extractfile(item), "sha256").hexdigest(),
                        f"{kind} incorrect member {item.name}")
        require(not pending, f"{kind} missing members {sorted(pending)}")
    print("PASS both architectures, image configs and archives", len(assets))


def sums(digests):
    return "".join(f"{value}  {name}\n" for name, value in sorted(digests.items())).encode("ascii")


if args.dist:
    verify_dist(args.dist)
print("PASS release version consistency:", version)
