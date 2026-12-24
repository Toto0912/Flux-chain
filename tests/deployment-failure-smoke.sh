#!/usr/bin/env bash
set -euo pipefail
repo=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
source "$repo/panel_install.sh"
scratch=$(mktemp -d)
trap 'rm -rf -- "$scratch"' EXIT
SCRIPT_DIR="$scratch"
cd "$scratch"
mkdir -p springboot-backend/src/main/resources/db
printf 'new\n' > docker-compose-v4.yml
printf 'old\n' > docker-compose.yml
printf 'sql\n' > gost.sql
printf 'migration\n' > springboot-backend/src/main/resources/db/upgrade_forward_chain.sql
printf 'manual recovery\n' > springboot-backend/src/main/resources/db/rebaseline_after_rc1.sql
export PANEL_IMAGE_MODE=build PANEL_IPV6=0
for fail in mktemp cp mv; do
  if ( eval "$fail() { return 1; }"; prepare_local_files ); then exit 1; fi
  [[ $(cat docker-compose.yml) == old ]]
done
# The installation archive contains fixed paths. A later rename failure must also undo earlier publications.
mkdir -p archive/springboot-backend/src/main/resources/db
printf 'original-v6\n' > docker-compose-v6.yml
for name in docker-compose-v4.yml docker-compose-v6.yml gost.sql springboot-backend/src/main/resources/db/upgrade_forward_chain.sql springboot-backend/src/main/resources/db/rebaseline_after_rc1.sql; do
  printf 'updated resource\n' > "archive/$name"
done
# Match the member names used in actual release packages.
tar -czf fixture.tar.gz -C archive docker-compose-v4.yml docker-compose-v6.yml gost.sql springboot-backend/src/main/resources/db/upgrade_forward_chain.sql springboot-backend/src/main/resources/db/rebaseline_after_rc1.sql
if (
  PANEL_IMAGE_MODE=pull
  fetch_release_file(){ cp fixture.tar.gz "$2"; }
  mv(){ if [[ "$*" == *'/new/docker-compose-v6.yml '* ]]; then return 1; fi; command mv "$@"; }
  prepare_local_files
); then exit 1; fi
[[ $(cat docker-compose-v4.yml) == new && $(cat docker-compose-v6.yml) == original-v6 && $(cat docker-compose.yml) == old ]]

if (
  PANEL_IMAGE_MODE=pull
  fetch_release_file(){ cp fixture.tar.gz "$2"; }
  mv(){ command mv "$@" || return 1; if [[ "$*" == *'/new/docker-compose-v4.yml '* ]]; then kill -TERM "$BASHPID"; fi; }
  prepare_local_files
); then exit 1; fi
[[ $(cat docker-compose-v4.yml) == new && $(cat docker-compose.yml) == old ]]
[[ -z $(find . -name '.resources-*' -print -quit) ]]
(
  source "$repo/install.sh"
  INSTALL_DIR="$scratch/interrupted-node"
  SERVICE_FILE="$scratch/fixture-unit"
  mkdir -p "$INSTALL_DIR"
  printf 'old-private-config' > "$INSTALL_DIR/config.json"
  chmod 600 "$INSTALL_DIR/config.json"
  printf '#!/bin/sh\necho FluxChain Node 1.9.9\n' > "$scratch/bin-fixture"
  chmod 755 "$scratch/bin-fixture"
  cp "$scratch/bin-fixture" "$INSTALL_DIR/gost"
  BINARY_FILE="$scratch/bin-fixture" SERVER_ADDR=localhost SECRET=fixture
  systemctl(){ kill -HUP "$BASHPID"; }
  if install_gost; then exit 1; fi
  [[ $(cat "$INSTALL_DIR/config.json") == old-private-config ]]
  [[ -z $(find "$INSTALL_DIR" -name '.node-*' -print -quit) ]]
)
echo 'PASS HUP after private node config/unit staging leaves previous config and removes owned staging'
echo 'PASS TERM between publication and return restores original resources'
if (
  check_docker(){ :; }; docker(){ return 1; }; validate_panel_network(){ :; }
  prepare_local_files(){ :; }; get_config_params(){ DB_USER=u; DB_NAME=d; DB_PASSWORD=p; JWT_SECRET=j; FRONTEND_PORT=80; BACKEND_PORT=81; }
  prepare_local_images(){ touch "$scratch/started"; }; cat(){ return 1; }
  install_panel
); then exit 1; fi
[[ ! -e .env && ! -e "$scratch/started" ]]

for scenario in auth initializing; do
  echo 0 > attempts
  docker(){
    if [[ "$1" == inspect ]]; then echo running; return; fi
    local i; i=$(cat attempts); echo $((i+1)) > attempts
    if [[ "$scenario" == auth ]]; then echo 'ERROR 1045 (28000): fixture-private' >&2; return 1; fi
    if ((i<6)); then echo 'ERROR 2003: initializing' >&2; return 1; fi
    return 0
  }
  sleep(){ :; }
  if wait_for_database_initialization > output 2>&1; then [[ "$scenario" == initializing ]]; else [[ "$scenario" == auth ]]; fi
  [[ $(cat attempts) -le 8 ]]
  ! grep -q fixture-private output || exit 1
done
for kind in offline denied full errno28 errno122 empty retry_failed; do
  : > calls
  docker() {
    if [[ "$1" == inspect ]]; then echo exited; return; fi
    if [[ "$*" == *'-uroot'* ]]; then
      echo root >> calls
      if [[ "$kind" == retry_failed ]]; then echo 'mysqldump: no space left' >&2; return 1; fi
      echo '-- Dump completed'; return
    fi
    case "$kind" in
      offline) echo 'Docker Error 1045: stopped fixture-private' >&2 ;;
      errno28) echo 'mysqldump: Got errno 28 on write' >&2 ;;
      errno122) echo 'mysqldump: Got errno: 122 on write' >&2 ;;
      empty) : ;;
      full) echo 'mysqldump: write error: no space left fixture-private' >&2 ;;
      *) echo 'mysqldump: Got error: 1045: fixture-private' >&2 ;;
    esac
    return 1
  }
  if export_migration_sql > output 2>&1; then [[ "$kind" == denied ]]; else [[ "$kind" != denied ]]; fi
  case "$kind" in full|errno28|errno122|empty) grep -q 空间 output || exit 1;; esac
  if [[ "$kind" == denied || "$kind" == retry_failed ]]; then [[ $(wc -l < calls) -eq 1 ]]; else [[ ! -s calls ]]; fi
  ! grep -q fixture-private output || exit 1
done
for scenario in slow recover loop never; do
  echo 0 > health-attempt
  docker(){
    local idx; read -r idx < health-attempt
    if [[ "$*" == *RestartCount* ]]; then
      case "$scenario" in loop) echo "$idx";; recover) echo 1;; *) echo 0;; esac
    else
      idx=$((idx+1)); echo "$idx" > health-attempt
      case "$scenario" in
        recover) if ((idx < 7)); then echo restarting; else echo healthy; fi ;;
        slow) if ((idx < 6)); then echo starting; else echo healthy; fi ;;
        loop) echo restarting ;;
        never) echo starting ;;
      esac
    fi
  }
  sleep(){ :; }
  if PANEL_HEALTH_TIMEOUT=10 wait_backend_healthy; then [[ "$scenario" == slow || "$scenario" == recover ]]; else [[ "$scenario" == loop || "$scenario" == never ]]; fi
  if [[ "$scenario" == loop ]]; then (( $(cat health-attempt) < 10 )); fi
done
echo 'PASS slow start, one recoverable restart, increasing restart count and timeout'
for state in healthy unhealthy exited starting; do
  docker(){ echo "$state"; }
  sleep(){ :; }
  if PANEL_HEALTH_TIMEOUT=2 wait_backend_healthy; then [[ "$state" == healthy ]]; else [[ "$state" != healthy ]]; fi
done
(
  source "$repo/install.sh"
  INSTALL_DIR="$scratch/node"
  SERVICE_FILE="$scratch/node.service"
  mkdir -p "$INSTALL_DIR"
  printf 'old\n' > "$INSTALL_DIR/config.json"
  chmod 644 "$INSTALL_DIR/config.json"
  cp "$scratch/bin-fixture" "$INSTALL_DIR/gost"
  SERVER_ADDR=127.0.0.1:6365
  SECRET='test"quote\backslash'
  export SECRET
  stage_binary(){ printf 'fixture\n' > "$node_stage/gost.new"; }
  systemctl(){ echo "$*" >> "$scratch/service-calls"; }
  wait_gost_healthy(){ :; }
  if (mktemp(){ return 1; }; install_gost); then exit 1; fi
  [[ ! -e "$scratch/service-calls" && $(cat "$INSTALL_DIR/config.json") == old ]]
  mv(){
    if [[ "$2" == "$INSTALL_DIR/config.json" ]]; then
      [[ $(stat -c %a "$1") == 600 && $(stat -c %a "$2") == 644 ]] || return 1
      [[ $(cat "$2") == old ]] || return 1
    fi
    command mv "$@"
  }
  install_gost
  [[ $(stat -c %a "$INSTALL_DIR/config.json") == 600 ]]
  python3 - "$INSTALL_DIR/config.json" <<'PY'
import json, os, sys
with open(sys.argv[1]) as f:
    if json.load(f)["secret"] != os.environ["SECRET"]:
        raise SystemExit("secret did not round trip")
PY
)
echo 'PASS node config staged as 0600 over 0644, JSON special characters round trip, preparation failure leaves service running'
(
  mkdir -p "$scratch/compose-failure"
  export TMPDIR="$scratch/compose-failure"
  mock="$scratch/compose-fixture"
  cat > "$mock" <<'MOCK'
#!/bin/sh
case "$*" in *' down '*) exit 9;; *) exit 7;; esac
MOCK
  chmod +x "$mock"
  rc=0
  COMPOSE_BINARY="$mock" "$BASH" "$repo/tests/compose-health-order.sh" > compose-result 2>&1 || rc=$?
  [[ "$rc" == 7 && -z $(ls -A "$TMPDIR") ]] || exit 1
  grep -q 'Compose cleanup failed' compose-result
)
echo 'PASS failing Compose down still removes scratch and preserves original exit code'
echo 'PASS resource preparation failures, trusted dump fallback, redacted diagnostics and health states'

(
  SCRIPT_DIR="$scratch/uninitialized-restore"
  mkdir "$SCRIPT_DIR"
  temp_password=$(openssl rand -hex 32)
  fixture_hash=$(printf %s "$temp_password" | sha256sum)
  cd "$SCRIPT_DIR"
  printf 'fixture\n' > .env
  file=.initial-admin-password
  umask 077
  docker() {
    case "${!#}" in
      *'SELECT pwd FROM user'*)
        echo check >> actions
        [[ "$state" != db-error ]] || return 1
        printf 'init:%s\n' "${fixture_hash%% *}" ;;
      *) return 1 ;;
    esac
  }
  for state in missing empty short mismatch extra-line nul-prefix nul-middle nul-suffix lf-nul db-error match-lf match-eof; do
    case "$state" in
      missing) ;;
      empty) : > "$file" ;;
      short) printf %s "${temp_password:1}" > "$file" ;;
      mismatch) openssl rand -hex 32 > "$file" ;;
      extra-line) printf '%s\n\n' "$temp_password" > "$file" ;;
      nul-prefix) printf '\0%s' "$temp_password" > "$file" ;;
      nul-middle) printf '%s\0%s' "${temp_password:0:32}" "${temp_password:32}" > "$file" ;;
      nul-suffix) printf '%s\0' "$temp_password" > "$file" ;;
      lf-nul) printf '%s\n\0' "$temp_password" > "$file" ;;
      db-error|match-lf) printf '%s\n' "$temp_password" > "$file" ;;
      match-eof) printf %s "$temp_password" > "$file" ;;
    esac
    : > actions
    rc=0
    check_initial_admin_file >output 2>&1 || rc=$?
    case "$state" in
      match-lf|match-eof)
        [[ "$rc" == 0 ]]
        [[ $(cat actions) == check ]]
        ;;
      *)
        [[ "$rc" != 0 ]]
        if grep -Eq 'stop backend|backup|migrate|force-recreate' actions; then exit 1; fi
        if [[ "$state" != db-error ]]; then
          grep -q '缺失或不匹配' output
          grep -q 'bash panel_install.sh update' output
        fi
        ;;
    esac
    if grep -Fq "$temp_password" output; then exit 1; fi
    echo "PASS admin recovery preflight $state rc=$rc"
  done
)
