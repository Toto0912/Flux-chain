#!/usr/bin/env python3
"""Build versioned release assets without including developer data."""
import argparse
import gzip
import hashlib
import json
import posixpath
import re
from urllib.parse import unquote, urlsplit
import tempfile
from pathlib import Path
import shutil
import tarfile

ROOT = Path(__file__).resolve().parents[1]
VERSION = (ROOT / "VERSION").read_text(encoding="utf-8").strip()
RESOURCES = ["docker-compose-v4.yml", "docker-compose-v6.yml", "gost.sql", "VERSION"]
GUIDES = ["LICENSE", "README.md", "vite-frontend/LICENSE", "panel/internal/captcha/assets/fonts/OFL.txt",
          "docs/v2-upgrade.md", "docs/panel-edits.md", "docs/v1.9.9过渡升级.md", "docs/流量结算回执维护.md",
          "docs/计量与部署历史维护.md", "docs/分段探测使用说明.md", "docs/images/forward-chain-list.jpg",
          "docs/images/forward-chain-topology.jpg", "docs/images/forward-chain-focus.jpg"]

def archive(path, entries):
    with path.open("wb") as raw, gzip.GzipFile(filename="", fileobj=raw, mode="wb", mtime=0) as zipped:
        with tarfile.open(fileobj=zipped, mode="w") as tar:
            for source, name in entries:
                if not source.is_file() or source.is_symlink():
                    raise SystemExit("Expected a regular release resource: " + str(source))
                info = tar.gettarinfo(str(source), arcname=name)
                info.uid = info.gid = 0
                info.uname = info.gname = ""
                info.mtime = 0
                info.mode = 0o755 if name.endswith(".sh") or Path(name).name.startswith(("gost-linux-", "flux-migrate-linux-")) else 0o644
                with source.open("rb") as f:
                    tar.addfile(info, f)


def check_guides(entries):
    """Verify relative links and screenshots against the archive, not the source tree."""
    members = {name for _, name in entries}
    for source, name in entries:
        if not name.endswith(".md"):
            continue
        for link in re.findall(r'(?:\]\(|(?:href|src)=")([^)"]+)', source.read_text(encoding="utf-8")):
            ref = urlsplit(link)
            if ref.scheme or ref.netloc or not ref.path:
                continue
            target = posixpath.normpath(posixpath.join(posixpath.dirname(name), unquote(ref.path)))
            if target not in members:
                raise SystemExit(f"Missing release link: {name} -> {link}")


def checksum(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def checksums(path, entries):
    with path.open("w", encoding="ascii", newline="\n") as listing:
        for source, name in sorted(entries, key=lambda entry: entry[1]):
            listing.write(f"{checksum(source)}  {name}\n")


def image_ids(image):
    """Resolve config blobs, independent of the local Docker content store."""
    configs, manifest, members = {}, [], set()
    with tarfile.open(image, "r|gz") as tar:
        for item in tar:
            name = item.name.removeprefix("./")
            if not item.isfile():
                continue
            if name in members:
                raise SystemExit("Duplicate file in image archive " + name)
            members.add(name)
            if item.size > 8 << 20:
                continue
            if name == "manifest.json":
                manifest = json.load(tar.extractfile(item))
            elif name.endswith(".json") or name.startswith("blobs/sha256/"):
                data = tar.extractfile(item).read()
                if not data.startswith(b"{"):
                    continue
                obj = json.loads(data)
                if obj.get("architecture") == "amd64" and obj.get("os") == "linux" and "rootfs" in obj:
                    configs[name] = hashlib.sha256(data).hexdigest(), obj.get("config") or {}

    def resolve(tag):
        values = set()
        for entry in manifest:
            if tag not in (entry.get("RepoTags") or []):
                continue
            name = entry["Config"].removeprefix("./")
            layers = entry.get("Layers")
            if name not in configs or not layers or any(x.removeprefix("./") not in members for x in layers):
                raise SystemExit("Incomplete linux/amd64 image " + tag)
            values.add(name)
        if len(values) != 1:
            raise SystemExit("Expected one linux/amd64 config for " + tag)
        return configs[values.pop()]

    _, mysql = resolve("mysql:5.7")
    if not any(s.startswith("MYSQL_VERSION=5.7.") for s in mysql.get("Env") or []):
        raise SystemExit("The offline installer requires MySQL 5.7")
    result = {}
    for component in ("backend", "frontend"):
        repo = "ghcr.io/toto0912/flux-chain-" + component
        digest, config = resolve(repo + ":" + VERSION)
        if digest != resolve(repo + ":v" + VERSION)[0]:
            raise SystemExit("Image aliases differ for " + repo)
        if (config.get("Entrypoint") == ["/panel"]) != (component == "backend"):
            raise SystemExit("Wrong image role for " + repo)
        result[component] = digest
    return result


def migration_files(out, work, programs, image):
    # A copy of this flat kit ships in the full offline archive. The outer
    # SHA256SUMS authenticates the complete archive before extraction.
    files = [(ROOT / p, p) for p in ["install.sh", "panel_install.sh", *RESOURCES]]
    files += [(ROOT / "panel/internal/store" / p, p)
              for p in ("schema.tsv", "schema-1.9.9.tsv", VERSION + ".sql", "migration-" + VERSION + ".json")]
    files += programs
    reference = {"from": "1.9.9", "version": VERSION, "schema": "1.9.9-to-" + VERSION,
                 **image_ids(image), "files": {name: checksum(src) for src, name in files}}
    reference["files"]["panel-images.tar.gz"] = checksum(image)
    path = out / f"handoff-{VERSION}.json"
    path.write_text(json.dumps(reference, sort_keys=True, indent=2) + "\n", encoding="ascii", newline="\n")
    files.append((path, path.name))
    sums = work / "handoff.SHA256SUMS"
    checksums(sums, files)
    files.append((sums, sums.name))
    return files


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--output", type=Path, default=ROOT / "dist")
    parser.add_argument("--nodes", type=Path, default=ROOT / "artifacts")
    parser.add_argument("--offline", action="store_true",
                        help="include pinned migration tools and the complete image archive")
    args = parser.parse_args()
    out = args.output.resolve()
    out.mkdir(parents=True, exist_ok=True)
    assets, programs = [], []
    for name in ["panel_install.sh", "install.sh"]:
        shutil.copy2(ROOT / name, out / name)
        assets.append(out / name)
    for arch in ("amd64", "arm64"):
        for prefix in ("gost", "flux-migrate") if args.offline else ("gost",):
            name = f"{prefix}-linux-{arch}"
            source = args.nodes / name
            if not source.is_file() or source.is_symlink() or source.stat().st_size == 0:
                raise SystemExit("Run build_node.sh first: " + str(source))
            shutil.copy2(source, out / name)
            programs.append((out / name, name))
            assets.append(out / name)
    sql = ROOT / "panel/internal/store" / (VERSION + ".sql")
    upgrade = [(sql, "database/" + sql.name)]
    panel = out / f"fluxchain-panel-v{VERSION}.tar.gz"
    archive(panel, [(ROOT / p, p) for p in RESOURCES] + upgrade)
    assets.append(panel)
    if args.offline:
        image = out / f"fluxchain-images-amd64-v{VERSION}.tar.gz"
        if not image.is_file():
            raise SystemExit("Image archive is missing: " + str(image))
        migration = out / f"fluxchain-migrate-v{VERSION}.tar.gz"
        offline = out / f"fluxchain-offline-amd64-v{VERSION}.tar.gz"
        with tempfile.TemporaryDirectory(dir=out) as tmp:
            files = migration_files(out, Path(tmp), programs, image)
            # v2-upgrade links to README, which in turn links to the maintenance guides.
            guide = [(ROOT / name, name) for name in GUIDES]
            check_guides(files + guide)
            archive(migration, files + guide)
            entries = upgrade + [(image, "images/panel-images.tar.gz")]
            entries += [(src, "artifacts/" + name) for src, name in programs if name.startswith("gost-linux-")]
            archive(offline, files + guide + entries)
        assets.extend([image, migration, offline, out / f"handoff-{VERSION}.json"])
    checksums(out / "SHA256SUMS", [(p, p.name) for p in assets])
    print(f"Release v{VERSION}: {len(assets)} assets in {out}")

if __name__ == "__main__":
    main()
