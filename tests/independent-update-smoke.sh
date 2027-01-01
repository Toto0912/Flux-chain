#!/usr/bin/env bash
# Test the local v1.2.7 -> v1.9.9 installers without contacting Docker, systemd or GitHub.
set -euo pipefail
scratch=$(mktemp -d)
trap 'rm -rf -- "$scratch"' EXIT
repo=${FC_V199_ROOT:-}
if [[ -z $repo ]]; then
  repo="$scratch/v199"
  mkdir "$repo"
  git -C "$(dirname "${BASH_SOURCE[0]}")" archive v1.9.9 -- panel_install.sh install.sh docker-compose-v4.yml docker-compose-v6.yml VERSION | tar -x -C "$repo"
fi
[[ $(cat "$repo/VERSION") == 1.9.9 ]]
(
  source "$repo/panel_install.sh"
  SCRIPT_DIR="$scratch/site"
  mkdir -p "$SCRIPT_DIR/images"
  cd "$SCRIPT_DIR"
  printf 'fixture\n' > images/panel-images.tar.gz
  printf 'DB_USER=u\nDB_NAME=db\nDB_PASSWORD=test-value\nJWT_SECRET=test-key\nFRONTEND_PORT=6366\nBACKEND_PORT=6365\n' > original.env
  cp original.env .env
  unset PANEL_IPV6
  export PANEL_HEALTH_TIMEOUT=2 PANEL_IMAGE_MODE=pull
  check_docker(){ DOCKER_CMD=compose; }
  validate_ipv6_bridge_safety(){ [[ $PANEL_IPV6 == 1 ]]; }
  sleep(){ :; }
  # 模拟 Compose 解析结果和 Docker 实际绑定，两者独立，避免用同一份 .env 自证一致。
  rendered_ports() {
    local app key target addr value
    echo 'services:'
    for app in backend frontend; do
      key=${app^^}_PORT
      value=$(sed -n "s/^$key=//p" .env)
      target=80; [[ $app != backend ]] || target=6365
      printf '  %s:\n    ports:\n      - mode: ingress\n' "$app"
      if [[ $value == *:* ]]; then
        addr=${value%:*}
        addr=${addr#[}; addr=${addr%]}
        printf '        host_ip: "%s"\n' "$addr"
      fi
      printf '        target: %s\n        published: "%s"\n        protocol: tcp\n' "$target" "${value##*:}"
    done
    [[ $fault != config-error ]]
  }
  bindings() {
    local key=80/tcp port=6366 host=''
    if [[ $1 == springboot-backend ]]; then
      key=6365/tcp; port=6365
      case "$fault" in
        inspect-error) return 1 ;;
        ipv4|address) host=127.0.0.1 ;;
        ipv6|v6-mismatch) host=::1 ;;
        v6-any) host=:: ;;
        ipv6-long) host=2001:db8::3 ;;
        protocol) key=6365/udp ;;
        staged) [[ $COMPOSE_FILE != */compose.new.yml ]] || port=9000 ;;
        after-start) [[ $v != 1.9.9 ]] || port=9000 ;;
      esac
    fi
    echo "configured|$key|$host|$port"
    case $fault in
      missing-active) return 0 ;;
      wrong-active) port=10000 ;;
      extra-active) echo "active|$key|127.0.0.1|$port" ;;
    esac
    echo "active|$key|${host:-0.0.0.0}|$port"
    if [[ -z $host && $v6 == true ]]; then echo "active|$key|::|$port"; fi
  }
  compose() {
    echo "compose $*" >> calls
    case "$*" in
      'config -q') ;;
      *' config') rendered_ports ;;
      'pull backend frontend') [[ $BACKEND_IMAGE == *:1.9.9 && $FRONTEND_IMAGE == *:1.9.9 ]] ;;
      *'config --images')
        if [[ -n ${BACKEND_IMAGE:-} && -n ${FRONTEND_IMAGE:-} ]]; then
          printf '%s\n' "$BACKEND_IMAGE" "$FRONTEND_IMAGE"
          return
        fi
        grep -oE 'ghcr.io/toto0912/flux-chain-(front|back)end:[.0-9]+' "$COMPOSE_FILE" ;;
      'up -d --no-deps --no-build --pull never --force-recreate backend frontend')
        if grep -q 'flux-chain-backend:1.9.9' docker-compose.yml; then
          echo 1.9.9 > running
          [[ $fault != replace ]] || return 1
          if [[ $fault == signal ]]; then kill -TERM "$BASHPID"; fi
        else
          cmp original docker-compose.yml || return 1
          echo 1.2.7 > running
        fi ;;
      *) echo "unexpected Compose action $*" >&2; return 1 ;;
    esac
  }
  docker() {
    local v component
    v=$(cat running)
    case "$*" in
      'inspect -f '*project.working_dir*) echo "$SCRIPT_DIR" ;;
      'inspect -f '*compose.project*) echo fixture ;;
      'inspect -f '*Config.Image*)
        component=${!#}
        if [[ $fault == mixed && $component == vite-frontend ]]; then v=1.2.6; fi
        echo "ghcr.io/toto0912/flux-chain-${component##*-}:$v" ;;
      'inspect -f '*PortBindings*) bindings "${!#}" ;;
      'inspect -f '*Config.Env*) cat original.env ;;
      'inspect -f '*'.Image}}'*) echo "image$v" ;;
      'image inspect -f '*) echo "image$v" ;;
      'inspect -f '*State.Health*)
        if [[ $fault == backend && $v == 1.9.9 ]]; then echo unhealthy; else echo healthy; fi ;;
      'inspect -f '*RestartCount*) echo 0 ;;
      'image inspect '*) [[ $fault != images ]] ;;
      'load -i '*) echo load >> calls ;;
      'network inspect '*) echo "$v6" ;;
      'exec gost-mysql sh -c '*nft_target_family*)
        echo verify >> calls
        [[ $fault != query ]] || return 1
        if [[ $fault == schema ]]; then echo 0; else echo 1; fi ;;
      'exec gost-mysql sh -c '*"SELECT pwd FROM user"*) echo admin >> calls ;;
      'exec gost-mysql sh -c '*mysqldump*)
        echo dump >> calls
        [[ $fault != backup ]] || return 1
        echo '-- Dump completed on fixture' ;;
      'exec vite-frontend wget '*) [[ $fault != frontend || $v == 1.2.7 ]] ;;
      *) echo "unexpected Docker action $1" >> calls; return 1 ;;
    esac
  }
  reset_fixture() {
    v6=false
    if [[ $1 == 6 ]]; then v6=true; fi
    sed 's/:1\.9\.9}/:1.2.7}/g' "$repo/docker-compose-v$1.yml" > original
    printf '\n# site-specific setting\n' >> original
    cp original docker-compose.yml
    cp original.env .env
    echo 1.2.7 > running
    : > calls
  }
  for fault in old mixed env ports compose schema query backup images replace backend frontend signal \
               be-port fe-port address v6-mismatch protocol missing-active wrong-active extra-active \
               config-error inspect-error staged after-start; do
    reset_fixture 4
    case "$fault" in
      old) echo 1.2.6 > running ;;
      env) echo 'DB_NAME=wrong' >> .env ;;
      be-port) sed -i 's/BACKEND_PORT=6365/BACKEND_PORT=8080/' .env ;;
      fe-port) sed -i 's/FRONTEND_PORT=6366/FRONTEND_PORT=8081/' .env ;;
      address) sed -i 's/BACKEND_PORT=6365/BACKEND_PORT=127.0.0.2:6365/' .env ;;
      v6-mismatch) sed -i 's/BACKEND_PORT=6365/BACKEND_PORT=[::2]:6365/' .env ;;
      ports) sed -i '/^BACKEND_PORT=/d' .env ;;
      compose) sed -i 's/:1\.2\.7}/:1.2.6}/g' original; cp original docker-compose.yml ;;
    esac
    if update_panel > output 2>&1; then echo "accepted $fault"; exit 1; else rc=$?; fi
    if [[ $fault == signal ]]; then [[ $rc == 143 ]]; fi
    cmp original docker-compose.yml
    [[ $(cat running) != 1.9.9 ]]
    if grep -Eq 'unexpected Docker|test-value|test-key' calls output; then exit 1; fi
    case "$fault" in
      be-port|fe-port|address|v6-mismatch|protocol|missing-active|wrong-active|extra-active|config-error|inspect-error)
        if grep -Eq '^compose (up|pull) |^dump$' calls; then exit 1; fi
        if [[ $fault == fe-port ]]; then grep -q FRONTEND_PORT output; else grep -q BACKEND_PORT output; fi ;;
      staged)
        grep -q '^dump$' calls
        grep -q BACKEND_PORT output
        if grep -q '^compose up ' calls; then exit 1; fi ;;
      replace|backend|frontend|signal|after-start)
        [[ $(grep -c '^compose up ' calls) == 2 ]]
        grep -q '已恢复原面板配置' output ;;
      *) if grep -q '^compose up ' calls; then exit 1; fi ;;
    esac
    echo "PASS panel $fault"
  done
  for fault in ipv4 ipv6 v6-any ipv6-long; do
    reset_fixture 6
    case $fault in
      ipv4) ip='127.0.0.1' ;;
      ipv6) ip='[0:0:0:0:0:0:0:1]' ;;
      v6-any) ip='[::]' ;;
      ipv6-long) ip='[2001:0DB8:0::0003]' ;;
    esac
    sed -i "s/^BACKEND_PORT=.*/BACKEND_PORT=$ip:6365/" .env
    update_panel >output 2>&1 || { cat output; exit 1; }
    [[ $(cat running) == 1.9.9 ]]
    echo "PASS panel matching $ip"
  done
  fault=none
  for family in 4 6; do
    reset_fixture "$family"
    if [[ $family == 6 ]]; then PANEL_IMAGE_MODE=load; fi
    update_panel > output 2>&1
    cmp .env original.env
    grep -q 'site-specific setting' docker-compose.yml
    [[ $(cat running) == 1.9.9 && $(grep -c ':1.9.9}' docker-compose.yml) == 2 ]]
    [[ $(grep -c '^compose up ' calls) == 1 ]]
    [[ $(grep -E '^(verify|admin|dump|compose up)' calls | cut -d' ' -f1 | paste -sd,) == verify,admin,dump,compose ]]
    if [[ $family == 6 ]]; then grep -q '^load$' calls; else grep -q '^compose pull backend frontend$' calls; fi
    backup=$(sed -n 's/^数据库备份已保存于 //p' output)
    [[ -s $backup && $(stat -c %a "$backup") == 600 && $(stat -c %a "$(dirname "$backup")") == 700 ]]
    cmp original "$(dirname "$backup")/docker-compose.yml"
    cmp .env "$(dirname "$backup")/.env"
    : > calls
    update_panel > output 2>&1
    if grep -Eq 'dump|compose up|compose pull|load|unexpected' calls; then exit 1; fi
    echo "PASS v$family original network, live backup, application-only replacement and repeat"
  done
)
(
  source "$repo/install.sh"
  INSTALL_DIR="$scratch/installed"
  SCRIPT_DIR="$scratch/download"
  mkdir -p "$INSTALL_DIR" "$SCRIPT_DIR" "$scratch/assets"
  printf 'fixture\n' > "$INSTALL_DIR/config.json"
  printf '{"services":[]}\n' > "$INSTALL_DIR/gost.json"
  printf 'old-meter\n' > "$INSTALL_DIR/nft-state.json"
  NODE_HEALTH_CHECKS=1 NODE_HEALTH_INTERVAL=0
  binary(){ printf '#!/bin/sh\necho FluxChain Node %s\n' "$1" > "$2"; chmod +x "$2"; }
  systemctl(){
    echo "$*" >> "$scratch/ctl"
    if [[ $1 == show ]]; then echo 0; fi
    if [[ $1 == start ]]; then echo latest > "$INSTALL_DIR/nft-state.json"; fi
    return 0
  }
  download_node_file(){ cp "$scratch/assets/${1##*/}" "$2"; }
  for version in 1.2.6 1.2.70 2.0.0; do
    binary "$version" "$INSTALL_DIR/gost"
    if update_gost > /dev/null 2>&1; then exit 1; fi
  done
  binary 1.2.7 "$INSTALL_DIR/gost"
  binary 1.2.7 "$SCRIPT_DIR/gost"
  BINARY_FILE="$SCRIPT_DIR/gost"
  if update_gost > /dev/null 2>&1; then exit 1; fi
  [[ ! -e "$scratch/ctl" ]]
  unset BINARY_FILE
  (cd "$scratch/assets"; for arch in amd64 arm64; do binary 1.9.9 "gost-linux-$arch"; done; sha256sum gost-linux-* > SHA256SUMS)
  node_process_matches(){ [[ $(node_version "$INSTALL_DIR/gost") == 1.2.7 ]]; }
  if update_gost > "$scratch/failed-pid" 2>&1; then exit 1; fi
  [[ $(node_version "$INSTALL_DIR/gost") == 1.2.7 ]]
  grep -q latest "$INSTALL_DIR/nft-state.json"
  grep -q '已恢复 v1.2.7' "$scratch/failed-pid"
  echo 'PASS active service with wrong executable rolls back without rewinding the live meter'
  : > "$scratch/ctl"
  node_process_matches(){ return 0; }
  update_gost
  [[ $(node_version "$INSTALL_DIR/gost") == 1.9.9 ]]
  grep -q old-meter "$INSTALL_DIR"/.backup-1.2.7-*/nft-state.json
  grep -q latest "$INSTALL_DIR/nft-state.json"
  update_gost
  [[ $(grep -c '^stop gost' "$scratch/ctl") == 1 ]]
  echo 'PASS local node version gate, stale adjacent binary ignored, latest meter preserved, repeat without restart'
)
