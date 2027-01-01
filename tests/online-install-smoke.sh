#!/bin/bash
set -euo pipefail
ROOT="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)"
TEST_TMP=$(mktemp -d)
trap 'rm -rf -- "$TEST_TMP"' EXIT
mkdir -p "$TEST_TMP/nodes" "$TEST_TMP/release" "$TEST_TMP/site"
for arch in amd64 arm64; do
  printf '#!%s\necho "FluxChain Node 2.0.0 (test)"\n' "$BASH" > "$TEST_TMP/nodes/gost-linux-$arch"
  printf '#!%s\nprintf "%%s\\n" "$@"\n' "$BASH" > "$TEST_TMP/nodes/flux-migrate-linux-$arch"
done
python3 "$ROOT/scripts/package_release.py" --nodes "$TEST_TMP/nodes" --output "$TEST_TMP/release"
VERSION=$(cat "$ROOT/VERSION")
# Mock the image stream, while exercising real downloads/checksum/extraction.
# Exercise real archive validation with three distinct image identities.
python3 - "$TEST_TMP/release" "$VERSION" <<'PY'
import io, json, sys, tarfile

directory, version = sys.argv[1:]
manifest = []
with tarfile.open(f"{directory}/fluxchain-images-amd64-v{version}.tar.gz", "w:gz") as image:
    def add(name, obj):
        data = json.dumps(obj).encode()
        item = tarfile.TarInfo(name)
        item.size = len(data)
        image.addfile(item, io.BytesIO(data))

    for role in ("backend", "frontend", "mysql"):
        if role == "mysql":
            tags = ["mysql:5.7"]
            config = {"Env": ["MYSQL_VERSION=5.7.44"]}
        else:
            tags = [f"ghcr.io/toto0912/flux-chain-{role}:{v}{version}" for v in ("", "v")]
            config = {"Entrypoint": ["/panel" if role == "backend" else "/docker-entrypoint.sh"]}
        add(role + ".json", {"config": config, "rootfs": {}, "os": "linux", "architecture": "amd64"})
        add(role + ".tar", {})
        manifest.append({"Config": role + ".json", "RepoTags": tags, "Layers": [role + ".tar"]})
    add("manifest.json", manifest)
PY
(cd "$TEST_TMP/release" && sha256sum fluxchain-images-*.tar.gz >> SHA256SUMS)
cp "$ROOT/panel_install.sh" "$ROOT/install.sh" "$TEST_TMP/site/"
export PANEL_IPV6=0 PANEL_IMAGE_MODE=pull
source "$TEST_TMP/site/panel_install.sh"
download_file() { printf '%s\n' "$1" >> "$TEST_TMP/downloads.calls"; cp "$TEST_TMP/release/${1##*/}" "$2"; }
docker() {
  printf '%s\n' "$*" >> "$TEST_TMP/docker.calls"
  if [[ "$*" == 'pull mysql backend frontend' && "${MOCK_PULL_FAIL:-0}" == 1 ]]; then return 17; fi
}
DOCKER_CMD=docker
prepare_local_files
prepare_local_images
test -s "$SCRIPT_DIR/gost.sql"
cmp "$ROOT/VERSION" "$SCRIPT_DIR/VERSION"
check_database_resources() {
  local files=("$SCRIPT_DIR"/database/*.sql)
  [[ ${#files[@]} == 1 && "${files[0]}" == "$SCRIPT_DIR/database/$VERSION.sql" ]]
  cmp "$ROOT/panel/internal/store/$VERSION.sql" "${files[0]}"
}
check_database_resources
grep -q '^pull mysql backend frontend$' "$TEST_TMP/docker.calls"
! grep -q '^build ' "$TEST_TMP/docker.calls"
echo 'PASS default online install downloads verified resources and pulls prebuilt images'
# Simulate an in-place reissue while the rest of this download is still in progress.
(
  pin_release
  cp "$TEST_TMP/release/gost-linux-amd64" "$TEST_TMP/node.original"
  cp "$TEST_TMP/release/SHA256SUMS" "$TEST_TMP/sums.original"
  printf 'second candidate\n' >> "$TEST_TMP/release/gost-linux-amd64"
  (cd "$TEST_TMP/release" && { grep -v '  gost-linux-amd64$' "$TEST_TMP/sums.original"; sha256sum gost-linux-amd64; } > SHA256SUMS)
  if fetch_release_file gost-linux-amd64 "$TEST_TMP/reissued"; then echo 'FAIL mixed revisions accepted'; exit 1; fi
  [[ ! -e "$TEST_TMP/reissued" ]]
  cp "$TEST_TMP/node.original" "$TEST_TMP/release/gost-linux-amd64"
  cp "$TEST_TMP/sums.original" "$TEST_TMP/release/SHA256SUMS"
  fetch_release_file gost-linux-amd64 "$TEST_TMP/reissued"
  cmp "$TEST_TMP/node.original" "$TEST_TMP/reissued"
)
echo 'PASS same-tag reissues cannot mix files from different release manifests'
# Exercise the same resource manifest in the offline installation (load mode).
python3 "$ROOT/scripts/package_release.py" --nodes "$TEST_TMP/nodes" --output "$TEST_TMP/release" --offline
mkdir "$TEST_TMP/offline"
tar -xzf "$TEST_TMP/release/fluxchain-offline-amd64-v$VERSION.tar.gz" -C "$TEST_TMP/offline"
(
  source "$TEST_TMP/offline/panel_install.sh"
  PANEL_IMAGE_MODE=load prepare_local_files
  check_database_resources
)
(
  cd "$TEST_TMP/offline"
  sha256sum -c --quiet handoff.SHA256SUMS
  # Keep the sealed original intact when running as a non-root CI user.
  for script in install.sh panel_install.sh; do
    sed 's/\$EUID == 0/0 == 0/' "$script" > "fixture-$script"
    "$BASH" "fixture-$script" migrate --request host.json >args
    grep -qx -- '--request' args
    grep -qx 'host.json' args
    grep -qx -- '--digest' args
    grep -qx "$(sha256sum "handoff-$VERSION.json" | cut -d' ' -f1)" args
    if [[ $script == install.sh ]]; then
      grep -qx node args
    else
      grep -qx panel args
      grep -qx -- '--offline' args
    fi
  done
  printf 'different file\n' >>"handoff-$VERSION.json"
  if "$BASH" fixture-install.sh migrate || "$BASH" fixture-panel_install.sh migrate; then exit 1; fi
)
echo 'PASS both migration entry points verify the handoff and forward the selected mode'
echo 'PASS online and offline installations ship only the current database patch'

cmp "$ROOT/gost.sql" "$SCRIPT_DIR/gost.sql"
printf '%s\n' '-- existing backup fixture; must remain byte-identical' > "$SCRIPT_DIR/gost.sql"
cp "$SCRIPT_DIR/gost.sql" "$TEST_TMP/backup.before"
prepare_local_files
prepare_local_files
cmp "$SCRIPT_DIR/gost.sql" "$TEST_TMP/backup.before"
echo 'PASS existing SQL is preserved on initial preparation and subsequent updates'
: > "$SCRIPT_DIR/gost.sql"
cp "$TEST_TMP/downloads.calls" "$TEST_TMP/downloads.before"
if prepare_local_files; then echo 'FAIL empty backup was accepted'; exit 1; fi
test ! -s "$SCRIPT_DIR/gost.sql"
cmp "$TEST_TMP/downloads.calls" "$TEST_TMP/downloads.before"
cmp "$ROOT/gost.sql" "$TEST_TMP/site/gost.sql" >/dev/null 2>&1 && { echo 'FAIL empty backup was overwritten'; exit 1; }
cp "$TEST_TMP/backup.before" "$SCRIPT_DIR/gost.sql"
echo 'PASS an empty existing SQL stops installation without downloading or replacing it'


: > "$TEST_TMP/docker.calls"
MOCK_PULL_FAIL=1 prepare_local_images
grep -q '^load -i ' "$TEST_TMP/docker.calls"
echo 'PASS registry failure falls back to the matching verified Release image archive'

cp "$TEST_TMP/release/fluxchain-panel-v$VERSION.tar.gz" "$TEST_TMP/good.tar.gz"
printf 'corruption' >> "$TEST_TMP/release/fluxchain-panel-v$VERSION.tar.gz"
if prepare_local_files; then echo 'FAIL corrupt panel resource accepted'; exit 1; fi
mv "$TEST_TMP/good.tar.gz" "$TEST_TMP/release/fluxchain-panel-v$VERSION.tar.gz"
echo 'PASS corrupt deployment resource is rejected'

source "$TEST_TMP/site/install.sh"
download_node_file() { cp "$TEST_TMP/release/${1##*/}" "$2"; }
INSTALL_DIR="$TEST_TMP/node-install"
(
  prepare_node_stage
  stage_binary
  "$node_stage/gost.new" -V | grep -q 'FluxChain Node 2.0.0'
)
echo 'PASS node downloads the matching architecture and validates before installation'

printf 'corruption' >> "$TEST_TMP/release/gost-linux-amd64"
printf 'corruption' >> "$TEST_TMP/release/gost-linux-arm64"
unset BINARY_FILE
if find_local_binary; then echo 'FAIL corrupt node accepted'; exit 1; fi
echo 'PASS node checksum failure stops installation'

(cd "$TEST_TMP/release" && sha256sum -c SHA256SUMS --ignore-missing >/dev/null 2>&1) && { echo 'FAIL fixture corruption was not detected'; exit 1; }
echo 'PASS release checksum manifest detects modified assets'

echo 'ALL online installation checks passed'
