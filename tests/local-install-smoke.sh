#!/bin/bash
# Use fake Docker/systemctl commands; never contact a daemon or install a service.
set -euo pipefail
# The bundled Windows Git Bash omits chmod/install; Windows permissions are not
# part of these mocked command-flow tests. Linux uses the real coreutils.
if [[ "$OSTYPE" == msys* || "$OSTYPE" == cygwin* ]]; then
  if ! command -v chmod >/dev/null; then chmod() { :; }; export -f chmod; fi
  if ! command -v ln >/dev/null; then
    ln() {
      [[ "$1" == -- ]] && shift
      "${PYTHON:-python3}" -c 'import os, sys; os.link(sys.argv[1], sys.argv[2])' "$@"
    }
    export -f ln
  fi
  if ! command -v install >/dev/null; then
    install() {
      if [[ "$1" == -d ]]; then shift; [[ "$1" == -m ]] && shift 2; mkdir -p -- "$@"; return; fi
      [[ "$1" == -m ]] && shift 2
      cp -- "$@"
    }
    export -f install
  fi
fi
ROOT="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)"
TEST_TMP=$(mktemp -d)
export TEST_TMP
mkdir -p "$TEST_TMP/bin" "$TEST_TMP/package/"{database,panel/internal/store,vite-frontend,images}
trap 'rm -rf -- "$TEST_TMP"' EXIT
cp "$ROOT/"{panel_install.sh,install.sh,docker-compose-v4.yml,gost.sql,VERSION} "$TEST_TMP/package/"
# Only the throwaway installer copies use a private state tree and fake ownership.
sed -i -e 's|/var/lib/fluxchain-|$TEST_TMP/fluxchain-|g' -e 's/\$EUID == 0/0 == 0/g' "$TEST_TMP/package/"{install,panel_install}.sh
printf '#!/bin/bash\n[[ "$*" == "-hR 65532:65532 $TEST_TMP/fluxchain-backups/panel/"*/panel_state ]]\n' > "$TEST_TMP/bin/chown"
schema_file="$(cat "$ROOT/VERSION").sql"
cp "$ROOT/panel/internal/store/$schema_file" "$TEST_TMP/package/database/"
cp "$ROOT/panel/internal/store/$schema_file" "$TEST_TMP/package/panel/internal/store/"
for f in panel/Dockerfile vite-frontend/Dockerfile; do cp "$ROOT/$f" "$TEST_TMP/package/$f"; done
cat > "$TEST_TMP/bin/docker" <<'MOCK'
#!/bin/bash
printf '%s\n' "$*" >> "$TEST_TMP/docker.calls"
case "$*" in
  "compose up --help") echo '--pull policy' ;;
  "compose ps -q mysql") echo aabbcc112233 ;;
  "compose ps -q frontend") echo 112233aabbcd ;;
  "compose ps -q backend") echo 112233aabbcc ;;
  "exec aabbcc112233 sh -c "*mysqldump*) echo '-- Dump completed on fixture'; exit "${MOCK_DUMP:-0}" ;;
  "network inspect gost-network "*) [[ -s .env ]] || exit 1; echo false ;;
  "volume inspect "*) exit 1 ;;
  "inspect -f "*com.docker.compose.project.working_dir*) echo "$PWD" ;;
  "inspect -f "*com.docker.compose.project*) echo project ;;
  "inspect -f "*Config.User*) echo "${MOCK_USER:-65532:65532}" ;;
  "cp -a 112233aabbcc:/var/lib/fluxchain "*)
    mkdir "${!#}" && echo active > "${!#}/activation.json" ;;
  "cp 112233aabbcc:/var/lib/fluxchain/activation.json "*) echo "${MOCK_AFTER:-active}" > "${!#}" ;;
  "cp aabbcc112233:/var/lib/mysql/auto.cnf "*) echo uuid > "${!#}" ;;
  "image save -o "*) echo images >"$4"; exit "${MOCK_SAVE:-0}" ;;
  "inspect -f "*Config.Image*)
    case "${!#}" in springboot-backend) app=backend ;; *) app=frontend ;; esac
    if [[ ${PANEL_IMAGE_MODE:-pull} == build ]]; then echo "fluxchain-$app:local"
    else echo "ghcr.io/toto0912/flux-chain-$app:2.0.0"; fi ;;
  "image inspect -f "*|"inspect -f {{.Image}} "*) printf 'sha256:%064d\n' 123 ;;
  "inspect -f "*Config.Env*) cat .env ;;
  "compose --project-directory "*" config --images") printf 'ghcr.io/toto0912/flux-chain-%s:2.0.0\n' backend frontend ;;
  "compose --project-directory "*" config")
    printf 'services:\n  backend:\n    ports:\n      - target: 6365\n        published: "17001"\n        protocol: tcp\n  frontend:\n    ports:\n      - target: 80\n        published: "17000"\n        protocol: tcp\n' ;;
  "inspect -f "*PortBindings*)
    case "${!#}" in springboot-backend) port=6365;host=${MOCK_BACKEND_PORT:-17001} ;; *) port=80;host=17000 ;; esac
    printf 'configured|%s/tcp||%s\nactive|%s/tcp|0.0.0.0|%s\n' "$port" "$host" "$port" "$host" ;;
  "compose build backend frontend") exit "${MOCK_BUILD_FAIL:-0}" ;;
  "inspect -f "*RestartCount*) echo 0 ;;
  "inspect -f "*)
    if [[ "${MOCK_DB_READY_FAIL:-0}" == 1 ]]; then echo exited; else echo healthy; fi ;;
  "exec aabbcc112233 sh -ec "*'SHOW TABLES'*) echo "${MOCK_TABLES:-}" ;;
  "exec aabbcc112233 sh -c "*) exit "${MOCK_DB_READY_FAIL:-0}" ;;
  "exec 112233aabbcc /panel version") echo "Flux-chain panel ${MOCK_INSTALLED:-2.0.0}" ;;
  "exec 112233aabbcc /panel cutover status") printf '{"phase": "%s"}\n' "${MOCK_PHASE:-active}" ;;
  "exec -i aabbcc112233 sh -ec "*) cat > "$TEST_TMP/migration.sql"; exit "${MOCK_MIGRATION_FAIL:-0}" ;;
  "run --rm --pull never --network none "*" version") echo "Flux-chain panel ${MOCK_PACKAGE:-2.0.0}" ;;
  "compose run --rm "*"backend setup") exit "${MOCK_SETUP_FAIL:-0}" ;;
  "ps -a -q")
    [[ "${MOCK_PS_FAIL:-0}" == 1 ]] && exit 1
    [[ "${MOCK_IMAGES:-0}" == 1 ]] && printf 'cid_active\n'
    ;;
  "inspect --format "*)
    [[ "${MOCK_INSPECT_FAIL:-0}" == 1 ]] && exit 1
    [[ "${MOCK_IMAGES:-0}" == 1 ]] && printf 'sha256:active120rc1\n'
    ;;
  "images --no-trunc --format "*)
    [[ "${MOCK_IMAGES_FAIL:-0}" == 1 ]] && exit 1
    if [[ "${MOCK_IMAGES:-0}" == 1 ]]; then
      printf 'ghcr.io/toto0912/flux-chain-backend\t1.2.0-rc.1\tsha256:active120rc1\n'
      printf 'ghcr.io/toto0912/flux-chain-backend\t1.1.9\tsha256:old119\n'
      printf 'ghcr.io/toto0912/flux-chain-backend\t1.1.6\tsha256:old116\n'
      printf 'ghcr.io/toto0912/flux-chain-backend\t1.1.5\tsha256:old115\n'
      printf 'ghcr.io/toto0912/flux-chain-backend\tv1.1.4\tsha256:old114\n'
      printf 'ghcr.io/toto0912/flux-chain-backend\t1.1.6-rc1\tsha256:oldrc1\n'
      printf 'ghcr.io/toto0912/flux-chain-backend\t1.2.0\tsha256:old120\n'
      printf 'ghcr.io/toto0912/flux-chain-backend\t1.2.1\tsha256:old121\n'
      printf 'ghcr.io/toto0912/flux-chain-backend\t1.2.2\tsha256:old122\n'
      printf 'ghcr.io/toto0912/flux-chain-backend\t1.2.3\tsha256:old123\n'
      printf 'ghcr.io/toto0912/flux-chain-backend\t1.2.4\tsha256:old124\n'
      printf 'ghcr.io/toto0912/flux-chain-backend\t1.2.5\tsha256:old125\n'
      printf 'ghcr.io/toto0912/flux-chain-backend\t1.2.6\tsha256:old126\n'
      printf 'ghcr.io/toto0912/flux-chain-backend\t2.0.0\tsha256:current127\n'
      printf 'ghcr.io/toto0912/flux-chain-backend\t2.0.1\tsha256:newer128\n'
      printf 'ghcr.io/toto0912/flux-chain-backend\tlatest\tsha256:latesttag\n'
      printf 'ghcr.io/toto0912/flux-chain-frontend\t<none>\tsha256:danglingfe\n'
      printf 'nginx\tlatest\tsha256:nginx1\n'
    fi
    ;;
  "images -f dangling=true "*)
    [[ "${MOCK_IMAGES_FAIL:-0}" == 1 ]] && exit 1
    [[ "${MOCK_IMAGES:-0}" == 1 ]] && printf 'sha256:danglingoci\n'
    ;;
  "rmi "*) exit 0 ;;
esac
MOCK
printf '#!/bin/bash\nexit 0\n' > "$TEST_TMP/bin/sleep"
printf '#!/bin/bash\necho "UNEXPECTED NETWORK COMMAND" >&2\nexit 99\n' > "$TEST_TMP/bin/curl"
cp "$TEST_TMP/bin/curl" "$TEST_TMP/bin/wget"
for mock in "$TEST_TMP/bin/"*; do
  { printf '#!%s\n' "$BASH"; tail -n +2 "$mock"; } > "$mock.new"
  mv "$mock.new" "$mock"
done
chmod +x "$TEST_TMP/bin/"*
export PATH="$TEST_TMP/bin:$PATH" PANEL_IPV6=0 PANEL_IMAGE_MODE=build
cd "$TEST_TMP"

# A stale dump beside an installer is never a valid bootstrap input.
cp package/gost.sql original.sql
printf 'unexpected SQL\n' > package/gost.sql
if printf '17000\n17001\n' | "$BASH" package/panel_install.sh install; then echo 'FAIL unrelated bootstrap accepted'; exit 1; fi
grep -q '^unexpected SQL' package/gost.sql
[[ ! -e package/.env && ! -e migration.sql ]]
cp original.sql package/gost.sql
echo 'PASS an unknown fresh SQL dump cannot initialize a new deployment'

# Starting outside the package still reads resources beside the script.
printf '17000\n17001\n' | "$BASH" "$TEST_TMP/package/panel_install.sh" install > "$TEST_TMP/install.out"
test -s "$TEST_TMP/package/.env"
cmp "$ROOT/docker-compose-v4.yml" "$TEST_TMP/package/docker-compose.yml"
grep -q '^compose build backend frontend$' "$TEST_TMP/docker.calls"
grep -q '^compose up -d --no-deps --no-build --pull never --force-recreate backend frontend$' "$TEST_TMP/docker.calls"
cp "$TEST_TMP/package/.env" "$TEST_TMP/env.before"
grep -q '^compose up -d --no-build --pull never mysql$' "$TEST_TMP/docker.calls"
cmp "$ROOT/gost.sql" "$TEST_TMP/migration.sql"
python3 - "$TEST_TMP/docker.calls" <<'PY'
import sys
from pathlib import Path
calls=Path(sys.argv[1]).read_text().splitlines()
def step(key):
    return next(i for i, line in enumerate(calls) if key in line)
assert step("compose build") < step("up -d --no-build") < step("SHOW TABLES") < step("exec -i ") < step("backend setup") < step("--force-recreate backend")
PY
echo 'PASS new installation verifies and imports only once before setup'
if "$BASH" package/panel_install.sh install; then exit 1; fi
cmp env.before package/.env
if "$BASH" package/panel_install.sh resume-install; then exit 1; fi
for failure in MOCK_BUILD_FAIL MOCK_DB_READY_FAIL MOCK_TABLES MOCK_MIGRATION_FAIL MOCK_SETUP_FAIL; do
  rm -f package/.env package/.fluxchain/new/{step,SHA256SUMS}
  : > docker.calls
  if printf '17000\n17001\n' | env "$failure=1" "$BASH" package/panel_install.sh install; then exit 1; fi
  if grep -q 'force-recreate' docker.calls; then exit 1; fi
done
cp package/.env fail.env
cp package/gost.sql fail.sql
echo "modified" >> package/gost.sql
: > docker.calls
if "$BASH" package/panel_install.sh resume-install; then exit 1; fi
if grep -q 'force-recreate' docker.calls; then exit 1; fi
cp fail.sql package/gost.sql
: > docker.calls
"$BASH" package/panel_install.sh resume-install
if grep -q 'exec -i .*sh -ec' docker.calls; then echo 'FAIL repeated database import'; exit 1; fi
grep -q 'backend setup' docker.calls
grep -q 'force-recreate backend' docker.calls
cmp fail.env package/.env
if "$BASH" package/panel_install.sh resume-install; then exit 1; fi
echo 'PASS interrupted setup retries from a verified checkpoint and never imports twice'
cp env.before package/.env
echo 'PASS SQL and credential initialization failure cannot start panel'
# v2 upgrade must not import any stale SQL.
printf 'stale manual restore\n' > package/gost.sql
: > docker.calls
"$BASH" package/panel_install.sh update
cmp env.before package/.env
grep -Eq '(^|[[:space:]])stop -t 45 backend([[:space:]]|$)' docker.calls
grep -q 'force-recreate' docker.calls
panelset=( "$TEST_TMP"/fluxchain-backups/panel/update-* )
[[ ${#panelset[@]} == 1 ]]
grep -q 'Dump completed' "$panelset/snapshot.sql"
cmp env.before "$panelset/.env"
(cd "$panelset" && sha256sum -c --quiet SHA256SUMS && cmp panel_state/activation.json after.json)
[[ -s "$panelset/images.tar" && -s "$panelset/mysql-auto.cnf" && -s "$panelset/panel_state/backup.id" ]]
"$BASH" package/panel_install.sh backup-set routine
(cd "$TEST_TMP"/fluxchain-backups/panel/routine.* && sha256sum -c --quiet SHA256SUMS && grep -qx routine panel_state/backup.id)
if grep -qE 'exec -i |backend setup' docker.calls; then exit 1; fi
echo 'PASS v2 update preserves original configuration and makes a backup'
for fail in MOCK_INSTALLED=1.2.7 MOCK_BACKEND_PORT=17555 MOCK_PHASE=survey MOCK_PHASE=taking MOCK_BUILD_FAIL=1 MOCK_PACKAGE=1.2.7 MOCK_DUMP=1 MOCK_SAVE=1 MOCK_USER=invalid MOCK_AFTER=changed; do
  : > docker.calls
  if env "$fail" "$BASH" package/panel_install.sh update; then exit 1; fi
  if grep -q 'force-recreate' docker.calls; then exit 1; fi
  if grep -Eq '(^|[[:space:]])stop([[:space:]]|$)' docker.calls; then exit 1; fi
done
echo 'PASS prior generation and maintenance deployments cannot run update'
(
  printf 'images\n' > package/images/panel-images.tar.gz
  : > docker.calls
  PANEL_IMAGE_MODE=load "$BASH" package/panel_install.sh update
  grep -q 'load -i' docker.calls
  if grep -qE '^compose (build|pull)' docker.calls; then exit 1; fi
  rm "package/database/$schema_file"
  : > docker.calls
  if PANEL_IMAGE_MODE=load "$BASH" package/panel_install.sh update; then exit 1; fi
  if grep -Eq 'load -i|stop -t|force-recreate' docker.calls; then exit 1; fi
)
cp "$ROOT/panel/internal/store/$schema_file" package/database/
echo 'PASS offline archive loads locally and missing resources stop deployment'
# Panel cleanup removes strictly older FluxChain images and preserves newer/latest/active/unrelated images.
: > "$TEST_TMP/docker.calls"
MOCK_IMAGES=1 "$BASH" "$TEST_TMP/package/panel_install.sh" cleanup > "$TEST_TMP/cleanup.out"
grep -q '^rmi ghcr.io/toto0912/flux-chain-backend:1.1.9$' "$TEST_TMP/docker.calls"
grep -q '^rmi ghcr.io/toto0912/flux-chain-backend:1.1.6$' "$TEST_TMP/docker.calls"
grep -q '^rmi ghcr.io/toto0912/flux-chain-backend:1.1.5$' "$TEST_TMP/docker.calls"
grep -q '^rmi ghcr.io/toto0912/flux-chain-backend:v1.1.4$' "$TEST_TMP/docker.calls"
grep -q '^rmi ghcr.io/toto0912/flux-chain-backend:1.1.6-rc1$' "$TEST_TMP/docker.calls"
grep -q '^rmi sha256:danglingfe$' "$TEST_TMP/docker.calls"
grep -q '^rmi sha256:danglingoci$' "$TEST_TMP/docker.calls"
! grep -q ':1.2.0-rc.1$' "$TEST_TMP/docker.calls"
grep -q '^rmi ghcr.io/toto0912/flux-chain-backend:1\.2\.0$' "$TEST_TMP/docker.calls"
grep -q '^rmi ghcr.io/toto0912/flux-chain-backend:1\.2\.1$' "$TEST_TMP/docker.calls"
grep -q '^rmi ghcr.io/toto0912/flux-chain-backend:1\.2\.2$' "$TEST_TMP/docker.calls"
grep -q '^rmi ghcr.io/toto0912/flux-chain-backend:1\.2\.3$' "$TEST_TMP/docker.calls"
grep -q '^rmi ghcr.io/toto0912/flux-chain-backend:1\.2\.4$' "$TEST_TMP/docker.calls"
grep -q '^rmi ghcr.io/toto0912/flux-chain-backend:1\.2\.5$' "$TEST_TMP/docker.calls"
grep -q '^rmi ghcr.io/toto0912/flux-chain-backend:1\.2\.6$' "$TEST_TMP/docker.calls"
if grep -Eq '^rmi .*:2\.0\.[01]$' "$TEST_TMP/docker.calls"; then
  echo 'FAIL cleanup removed current or newer image' >&2; exit 1
fi
! grep -q 'latest' "$TEST_TMP/docker.calls"
! grep -q 'nginx' "$TEST_TMP/docker.calls"
! grep -q 'volume' "$TEST_TMP/docker.calls"
echo 'PASS panel cleanup removes only strictly older unused FluxChain images'

# Docker query failures must abort cleanup without deleting any image.
for query_fail in MOCK_PS_FAIL MOCK_INSPECT_FAIL MOCK_IMAGES_FAIL; do
  : > "$TEST_TMP/docker.calls"
  if env MOCK_IMAGES=1 "$query_fail=1" "$BASH" "$TEST_TMP/package/panel_install.sh" cleanup > "$TEST_TMP/$query_fail.out" 2>&1; then
    echo "FAIL expected cleanup error when $query_fail=1" >&2; exit 1
  fi
  ! grep -q '^rmi ' "$TEST_TMP/docker.calls"
done
echo 'PASS panel cleanup fails closed on Docker query errors'

# PANEL_CLEANUP_OLD_IMAGES=1 runs cleanup at the end of update.
: > "$TEST_TMP/docker.calls"
MOCK_IMAGES=1 PANEL_CLEANUP_OLD_IMAGES=1 "$BASH" "$TEST_TMP/package/panel_install.sh" update > "$TEST_TMP/update-cleanup.out"
grep -q '^rmi ghcr.io/toto0912/flux-chain-backend:1.1.5$' "$TEST_TMP/docker.calls"
echo 'PASS panel update supports automatic old image cleanup'
# Exercise both installation generations. No branch may restart an older node.
printf '#!/bin/sh\necho "FluxChain Node 2.0.0 (test)"\n' > good-gost
printf '#!/bin/sh\necho "FluxChain Node 1.9.9 (test)"\n' > old-gost
chmod 755 good-gost old-gost
(
  source "$TEST_TMP/package/install.sh"
  node_process_matches() { [[ ${MOCK_WRONG_PID:-0} == 0 ]]; }
  INSTALL_DIR="$TEST_TMP/node"
  SERVICE_FILE="$TEST_TMP/node.service"
  mkdir "$INSTALL_DIR"
  chmod 700 "$INSTALL_DIR"
  marker="$TEST_TMP/fluxchain-migration/node/in-progress"
  cp "$TEST_TMP/old-gost" "$INSTALL_DIR/gost"
  for name in config.json gost.json device.id .nft-state.key nft-state.json nft-state.json.bak nft-state.json.wal; do
    printf 'preserve %s\n' "$name" > "$INSTALL_DIR/$name"
    chmod 600 "$INSTALL_DIR/$name"
  done
  echo unit > "$SERVICE_FILE"
  NODE_HEALTH_CHECKS=1 NODE_HEALTH_INTERVAL=0
  BINARY_FILE="$TEST_TMP/good-gost"
  touch "$TEST_TMP/active" "$TEST_TMP/enabled"
  systemctl() {
    echo "$*" >> "$TEST_TMP/service.calls"
    case "$1" in
      show)
        case "$*" in
          *ActiveState*) if [[ -e "$TEST_TMP/active" ]]; then echo active; else echo inactive; fi ;;
          *MainPID*) echo 0 ;;
          *NRestarts*) [[ "$health" != error ]] || return 1; echo "$mock_restarts" ;;
          *) return 1 ;;
        esac ;;
      is-active) test -e "$TEST_TMP/active" ;;
      is-enabled) test -e "$TEST_TMP/enabled" && echo enabled ;;
      stop) rm -f "$TEST_TMP/active" ;;
      start) [[ "$health" != crash ]] || return 1; touch "$TEST_TMP/active" ;;
      *) return 1 ;;
    esac
  }
  health=ready mock_restarts=0
  if update_gost; then exit 1; fi
  if migration --request fixture; then exit 1; fi
  if "$BASH" "$TEST_TMP/package/install.sh" stage fixture </dev/null; then exit 1; fi
  [[ -e active && -e enabled && ! -e "$INSTALL_DIR/gost.bak" ]]
  cmp "$TEST_TMP/old-gost" "$INSTALL_DIR/gost"
  echo 'PASS neither a v1 deployment nor an incomplete kit may be activated'
  [[ "$(stat -c '%a' "$INSTALL_DIR")" == 700 ]] || { echo 'FAIL directory permissions changed';exit 1; }
  cp "$TEST_TMP/good-gost" "$INSTALL_DIR/gost"
  mkdir -p "$(dirname "$marker")"
  touch "$marker"
  if update_gost; then echo 'FAIL normal update in uncommitted maintenance'; exit 1; fi
  rm "$marker"
  if MOCK_WRONG_PID=1 update_gost; then exit 1; fi
  if backup_stopped_node fixture; then exit 1; fi
  [[ ! -e "$INSTALL_DIR/gost.bak" && -e active && -e enabled ]]
  echo 'PASS mismatched PID, pending handoff and live node backup leave services untouched'
  systemctl stop gost
  if backup_stopped_node missing; then exit 1; fi
  for item in authority.db authority-store.json .authority.key authority-run.json meter/entry; do
    mkdir -p "$(dirname "$INSTALL_DIR/$item")"
    printf 'preserve %s\n' "$item" > "$INSTALL_DIR/$item"
  done
  mv "$INSTALL_DIR/authority-store.json" "$TEST_TMP/saved-marker"
  if backup_stopped_node incomplete; then exit 1; fi
  mv "$TEST_TMP/saved-marker" "$INSTALL_DIR/authority-store.json"
  backup_stopped_node fixture
  slot=( "$TEST_TMP"/fluxchain-backups/node/fixture.* )
  [[ ${#slot[@]} == 1 ]]
  (cd "$slot" && sha256sum -c --quiet SHA256SUMS && grep -qx 'restore=fixture' node/.require-online)
  cmp "$SERVICE_FILE" "$slot/gost.service"
  [[ ! -e "$INSTALL_DIR/.require-online" ]]
  systemctl start gost
  : >service.calls
  if (cp(){ return 1; };update_gost); then exit 1; fi
  if (mv(){ return 1; };update_gost); then exit 1; fi
  if BINARY_FILE="$TEST_TMP/old-gost" update_gost; then exit 1; fi
  [[ -e active && -e enabled ]]
  if grep -Eq '^(stop|start)' service.calls; then exit 1; fi
  if (backup_stopped_node(){ return 1; }; update_gost) 2>backup-failure; then exit 1; fi
  grep -q 'systemctl status gost' backup-failure
  grep -q 'systemctl start gost' backup-failure
  [[ ! -e active && -s "$INSTALL_DIR/.node-update" ]]
  cmp "$TEST_TMP/good-gost" "$INSTALL_DIR/gost"
  cmp "$slot/node/authority.db" "$INSTALL_DIR/authority.db"
  if grep -q '^start' service.calls; then exit 1; fi
  echo 'PASS interrupted backup reports service state and recovery without automatic restart'
  if (mv(){ [[ "${!#}" != "$INSTALL_DIR/gost" ]] && command mv "$@"; };update_gost); then exit 1; fi
  cmp "$TEST_TMP/good-gost" "$INSTALL_DIR/gost"
  cmp "$TEST_TMP/good-gost" "$INSTALL_DIR/gost.bak"
  [[ ! -e active && -s "$INSTALL_DIR/.node-update" ]]
  if grep -q '^start' service.calls; then exit 1; fi
  for health in error crash restarting; do
    mock_restarts=0
    if [[ "$health" == restarting ]]; then mock_restarts=2; fi
    if update_gost; then exit 1; fi
    cmp "$TEST_TMP/good-gost" "$INSTALL_DIR/gost.bak"
  done
  health=ready mock_restarts=0
  update_gost
  [[ -e active && -e enabled && ! -e "$INSTALL_DIR/.node-update" ]]
  for name in config.json gost.json device.id .nft-state.key nft-state.json nft-state.json.bak nft-state.json.wal authority.db authority-store.json .authority.key authority-run.json meter/entry; do
    cmp "$INSTALL_DIR/$name" "$slot/node/$name"
  done
  echo 'PASS update preserves prior binary, credentials and accounting on failures and retry'
)
test "$(grep -c '^install_gost()' "$TEST_TMP/package/install.sh")" = 1
test "$(grep -c '^uninstall_gost()' "$TEST_TMP/package/install.sh")" = 1
(
  source "$TEST_TMP/package/install.sh"
  node_process_matches() { [[ ${MOCK_WRONG_PID:-0} == 0 ]]; }
  INSTALL_DIR="$TEST_TMP/node-fresh"
  SERVICE_FILE="$TEST_TMP/node-fresh.service"
  SERVER_ADDR="https://panel.example.com"
  SECRET="fresh-secret-123"
  BINARY_FILE="$TEST_TMP/good-gost"
  NODE_HEALTH_CHECKS=1 NODE_HEALTH_INTERVAL=0
  systemctl() { printf '%s\n' "$*" >> "$TEST_TMP/fresh-systemctl.calls"; [[ "$1" == "show" ]] && echo 0; return 0; }
  printf 'y\n' | install_gost
) > "$TEST_TMP/node-fresh.out"
test -s "$TEST_TMP/node-fresh/gost"
cmp -s "$TEST_TMP/node-fresh/config.json" <(printf '{"addr":"https://panel.example.com","secret":"fresh-secret-123"}\n')
grep -q '"services":\[\]' "$TEST_TMP/node-fresh/gost.json"
grep -q "ExecStart=$TEST_TMP/node-fresh/gost" "$TEST_TMP/node-fresh.service"
grep -q '^daemon-reload$' "$TEST_TMP/fresh-systemctl.calls"
grep -q '^enable gost$' "$TEST_TMP/fresh-systemctl.calls"
grep -q '^start gost$' "$TEST_TMP/fresh-systemctl.calls"
! grep -q '^disable --now gost$' "$TEST_TMP/fresh-systemctl.calls"
if [[ $EUID -eq 0 ]]; then
  (
    source "$TEST_TMP/package/install.sh"
  node_process_matches() { [[ ${MOCK_WRONG_PID:-0} == 0 ]]; }
    INSTALL_DIR="$TEST_TMP/node-cli"
    SERVICE_FILE="$TEST_TMP/node-cli.service"
    NODE_HEALTH_CHECKS=1 NODE_HEALTH_INTERVAL=0
    systemctl() { printf '%s\n' "$*" >> "$TEST_TMP/cli-systemctl.calls"; [[ "$1" == "show" ]] && echo 0; return 0; }
    printf 'y\n' | main -b "$TEST_TMP/good-gost" -a 'https://panel.example.com' -s 'fresh-secret-123'
  ) > "$TEST_TMP/node-cli.out"
  cmp -s "$TEST_TMP/node-cli/config.json" <(printf '{"addr":"https://panel.example.com","secret":"fresh-secret-123"}\n')
  ! grep -q '^disable --now gost$' "$TEST_TMP/cli-systemctl.calls"
fi
echo 'PASS fresh node install writes config and does not trigger uninstall'

# Re-installing over an existing directory preserves gost.json.
printf '{"services":[{"name":"keep-me"}]}\n' > "$TEST_TMP/node-fresh/gost.json"
(
  source "$TEST_TMP/package/install.sh"
  node_process_matches() { [[ ${MOCK_WRONG_PID:-0} == 0 ]]; }
  INSTALL_DIR="$TEST_TMP/node-fresh"
  SERVICE_FILE="$TEST_TMP/node-fresh.service"
  SERVER_ADDR="https://panel.example.com"
  SECRET="fresh-secret-123"
  BINARY_FILE="$TEST_TMP/good-gost"
  NODE_HEALTH_CHECKS=1 NODE_HEALTH_INTERVAL=0
  systemctl() { [[ "$1" == "show" ]] && echo 0; return 0; }
  if install_gost; then exit 1; fi
) > "$TEST_TMP/node-reinstall.out"
grep -q 'keep-me' "$TEST_TMP/node-fresh/gost.json"
echo 'PASS re-install preserves existing gost.json'

# Uninstall respects confirmation (n preserves, y removes).
: > "$TEST_TMP/uninstall-systemctl.calls"
(
  source "$TEST_TMP/package/install.sh"
  node_process_matches() { [[ ${MOCK_WRONG_PID:-0} == 0 ]]; }
  INSTALL_DIR="$TEST_TMP/node-fresh"
  SERVICE_FILE="$TEST_TMP/node-fresh.service"
  systemctl() { printf '%s\n' "$*" >> "$TEST_TMP/uninstall-systemctl.calls"; return 0; }
  printf 'n\n' | uninstall_gost
) > "$TEST_TMP/node-uninstall-no.out"
test -s "$TEST_TMP/node-fresh/config.json"
(
  source "$TEST_TMP/package/install.sh"
  node_process_matches() { [[ ${MOCK_WRONG_PID:-0} == 0 ]]; }
  INSTALL_DIR="$TEST_TMP/node-fresh"
  SERVICE_FILE="$TEST_TMP/node-fresh.service"
  systemctl() { printf '%s\n' "$*" >> "$TEST_TMP/uninstall-systemctl.calls"; return 0; }
  printf 'y\n' | uninstall_gost
) > "$TEST_TMP/node-uninstall-yes.out"
test ! -e "$TEST_TMP/node-fresh"
test ! -e "$TEST_TMP/node-fresh.service"
grep -q '^disable --now gost$' "$TEST_TMP/uninstall-systemctl.calls"
echo 'PASS node uninstall respects confirmation and removes service/config'
echo "PASS local installation and controlled node cutover"
