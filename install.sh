#!/bin/bash
# 自动获取同版本的节点程序，也支持 -b 指定离线文件。
RELEASE_VERSION="2.0.0"
RELEASE_URL="${FLUXCHAIN_RELEASE_URL:-https://github.com/Toto0912/flux-chain/releases/download/v$RELEASE_VERSION}"
set -e
SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
INSTALL_DIR="/etc/gost"
SERVICE_FILE="/etc/systemd/system/gost.service"
NODE_DOWNLOAD_DIR=""

usage() {
  echo "FluxChain v2.0.0 节点安装脚本
用法: sudo bash install.sh [-a 面板地址 -s 节点密钥] [-b 本地节点文件] [-u]"
  echo "维护窗口正常停机后，sudo bash install.sh backup-set 同一套备份编号 可导出本机资料。"
  echo "-u 仅更新 v2。正式 v1.9.9 请使用专用包，执行 sudo bash install.sh migrate [--request 本机就绪文件]。"
}

cleanup_node_download() {
  # 仅清理由本脚本创建的下载目录，不删除手动指定的本地节点文件。
  case "${NODE_DOWNLOAD_DIR:-}" in
    */fluxchain-node.*)
      [[ -d "$NODE_DOWNLOAD_DIR" && ! -L "$NODE_DOWNLOAD_DIR" ]] && rm -rf -- "$NODE_DOWNLOAD_DIR" ;;
  esac
  unset NODE_DOWNLOAD_DIR
  return 0
}

download_node_file() {
  local request_timeout="${3:-${NODE_DOWNLOAD_TIMEOUT:-300}}" status=0
  if [[ ! "$request_timeout" =~ ^[0-9]{1,6}$ ]] || ((10#$request_timeout < 10 || 10#$request_timeout > 3600)); then
    echo "NODE_DOWNLOAD_TIMEOUT 必须为 10～3600 秒。" >&2
    return 1
  fi
  request_timeout=$((10#$request_timeout))
  echo "下载：${1##*/}（单次限时 ${request_timeout} 秒，失败最多重试一次）" >&2
  if command -v curl >/dev/null 2>&1; then
    curl --fail --location --show-error --progress-bar \
      --connect-timeout 15 --max-time "$request_timeout" \
      --speed-limit 1024 --speed-time 30 \
      --retry 1 --retry-delay 2 --retry-max-time "$((request_timeout * 2 + 15))" \
      --output "$2" "$1" || status=$?
  elif command -v wget >/dev/null 2>&1; then
    if ! command -v timeout >/dev/null 2>&1; then
      echo "wget 下载需要 coreutils 提供的 timeout，或请安装 curl。" >&2
      return 1
    fi
    timeout --signal=TERM --kill-after=5 "$((request_timeout * 2 + 15))" \
      wget --tries=2 --dns-timeout=15 --connect-timeout=15 --read-timeout=30 \
      --progress=bar:force:noscroll -O "$2" "$1" || status=$?
  else
    echo "在线安装需要 curl 或 wget。" >&2
    return 1
  fi
  if ((status != 0)); then
    echo "下载失败（退出码 $status）：$1" >&2
    echo "请检查该节点到 GitHub/Release 附件服务器的连接，或使用 -b 指定离线程序。" >&2
    return "$status"
  fi
}

find_local_binary() {
  if [[ -n "${BINARY_FILE:-}" ]]; then
    [[ -s "$BINARY_FILE" ]] || { echo "找不到本地节点程序：$BINARY_FILE" >&2; return 1; }
    echo "使用指定节点程序：$BINARY_FILE"
    return 0
  fi
  local arch candidate
  case "$(uname -m)" in
    x86_64|amd64) arch=amd64 ;;
    aarch64|arm64) arch=arm64 ;;
    *) echo "请用 -b 指定本机架构的 Linux 节点程序。" >&2; return 1 ;;
  esac
  if [[ ${1:-} != update ]]; then
    for candidate in "$SCRIPT_DIR/gost-linux-$arch" "$SCRIPT_DIR/artifacts/gost-linux-$arch" "$SCRIPT_DIR/gost"; do
      if [[ -s "$candidate" ]]; then BINARY_FILE="$candidate"; echo "使用本地节点程序：$BINARY_FILE"; return 0; fi
    done
  fi
  local download_dir expected
  download_dir=$(mktemp -d -t fluxchain-node.XXXXXX) || return 1
  NODE_DOWNLOAD_DIR="$download_dir"
  echo "[1/4] 获取 FluxChain v$RELEASE_VERSION 节点（Linux/$arch）..."
  echo "发布地址：$RELEASE_URL"
  if download_node_file "$RELEASE_URL/SHA256SUMS" "$download_dir/SHA256SUMS" 45 &&
     download_node_file "$RELEASE_URL/gost-linux-$arch" "$download_dir/gost-linux-$arch"; then
    echo "正在验证节点程序 SHA-256..."
    expected=$(awk -v file="gost-linux-$arch" '$2 == file { print $1 }' "$download_dir/SHA256SUMS")
    if [[ "$expected" =~ ^[0-9a-f]{64}$ ]] &&
       (cd "$download_dir" && printf '%s  gost-linux-%s\n' "$expected" "$arch" | sha256sum -c -); then
      BINARY_FILE="$download_dir/gost-linux-$arch"
      NODE_DOWNLOAD_DIR="$download_dir"
      return
    fi
  fi
  cleanup_node_download
  echo "节点下载或校验失败；安装未继续，原有服务未停止。" >&2
  echo "离线安装：将本项目对应架构的 gost-linux-$arch 上传后，使用 -b 指定文件。" >&2
  return 1
}

prepare_node_stage() {
  [[ -d "$INSTALL_DIR" ]] || install -d -m 0700 "$INSTALL_DIR" || return 1
  node_stage=$(mktemp -d "$INSTALL_DIR/.node-XXXXXXXX") || return 1
  trap 'cleanup_node_download; rm -rf -- "$node_stage"' EXIT
  trap 'exit 129' HUP
  trap 'exit 130' INT
  trap 'exit 143' TERM
}

stage_binary() {
  echo "准备节点程序；如果需要下载，将显示下载进度。"
  find_local_binary "$@" || return 1
  echo "[2/4] 校验节点程序是否可执行..."
  # 验证失败时不停止原服务。
  install -m 755 "$BINARY_FILE" "$node_stage/gost.new" || { cleanup_node_download; return 1; }
  if ! node_version "$node_stage/gost.new"; then
    rm -f -- "$node_stage/gost.new"
    cleanup_node_download
    echo "节点程序校验失败，请确认 CPU 架构及文件是否完整；原有服务未停止。" >&2
    return 1
  fi
  if [[ -n "${NODE_DOWNLOAD_DIR:-}" ]]; then
    cleanup_node_download
    unset BINARY_FILE
  fi
}

# systemd 的 active 状态不保证运行的就是刚替换的二进制。
node_process_matches() {
  local pid
  pid=$(systemctl show -p MainPID --value gost) || return 1
  [[ $pid =~ ^[1-9][0-9]*$ && "/proc/$pid/exe" -ef "$INSTALL_DIR/gost" ]]
}

wait_gost_healthy() {
  local checks="${NODE_HEALTH_CHECKS:-5}" interval="${NODE_HEALTH_INTERVAL:-1}" i restarts=""
  for ((i = 1; i <= checks; i++)); do
    sleep "$interval"
    if ! systemctl is-active --quiet gost; then
      return 1
    fi
  done
  if ! restarts=$(systemctl show -p NRestarts --value gost 2>/dev/null); then
    echo "无法读取节点服务重启计数（NRestarts），健康状态无法确认。" >&2
    return 1
  fi
  if [[ ! "$restarts" =~ ^[0-9]+$ ]] || ((restarts > 0)); then
    return 1
  fi
  node_process_matches || { echo "systemd 主进程没有运行刚安装的节点程序，请检查服务路径。" >&2; return 1; }
}

install_gost() (
  if [[ -e "$INSTALL_DIR/config.json" || -e "$INSTALL_DIR/gost" ]]; then
    echo "检测到已部署节点，请使用同代更新或按批次迁入。" >&2
    return 1
  fi
  if [[ -z "${SERVER_ADDR:-}" ]]; then
    read -r -p "面板地址（主机:端口 或 https://域名）: " SERVER_ADDR || { echo "未读取到面板地址。" >&2; return 1; }
  fi
  if [[ -z "${SECRET:-}" ]]; then
    read -r -s -p "节点密钥（输入不回显）: " SECRET || { printf '\n'; echo "未读取到节点密钥。" >&2; return 1; }
    printf '\n'
  fi
  [[ -n "$SERVER_ADDR" && -n "$SECRET" ]] || { echo "面板地址和节点密钥不能为空" >&2; return 1; }
  if [[ "$SERVER_ADDR$SECRET" =~ [[:cntrl:]] ]]; then
    echo "面板地址或密钥包含不支持的字符" >&2; return 1
  fi
  local node_stage
  prepare_node_stage || return 1
  stage_binary || return 1
  echo "[3/4] 写入配置并注册 systemd 服务..."
  umask 077
  local staged_config json_addr json_secret
  json_addr=${SERVER_ADDR//\\/\\\\}
  json_addr=${json_addr//\"/\\\"}
  json_secret=${SECRET//\\/\\\\}
  json_secret=${json_secret//\"/\\\"}
  staged_config=$(mktemp "$node_stage/.config-XXXXXX") || return 1
  printf '{"addr":"%s","secret":"%s"}\n' "$json_addr" "$json_secret" > "$staged_config" || { rm -f -- "$staged_config"; return 1; }
  if [[ ! -f "$INSTALL_DIR/gost.json" ]]; then
    printf '{"services":[],"chains":[],"authers":[]}\n' > "$INSTALL_DIR/gost.json" || { rm -f -- "$staged_config"; return 1; }
  fi
  chmod 600 "$INSTALL_DIR/gost.json" || { rm -f -- "$staged_config"; return 1; }
  local staged_unit
  staged_unit=$(mktemp "$node_stage/.unit-XXXXXX") || { rm -f -- "$staged_config"; return 1; }
  cat > "$staged_unit" <<EOF || { rm -f -- "$staged_unit" "$staged_config"; return 1; }
[Unit]
Description=FluxChain Node
After=network.target

[Service]
WorkingDirectory=$INSTALL_DIR
ExecStart=$INSTALL_DIR/gost
Restart=on-failure
RestartSec=3

[Install]
WantedBy=multi-user.target
EOF
  systemctl stop gost 2>/dev/null || { if systemctl is-active --quiet gost; then rm -f -- "$staged_unit" "$staged_config"; return 1; fi; }
  mv "$node_stage/gost.new" "$INSTALL_DIR/gost" || { rm -f -- "$staged_unit" "$staged_config"; return 1; }
  mv "$staged_config" "$INSTALL_DIR/config.json" || { rm -f -- "$staged_unit" "$staged_config"; return 1; }
  install -m 0644 "$staged_unit" "$SERVICE_FILE" || { rm -f "$staged_unit"; return 1; }
  rm -f "$staged_unit"
  systemctl daemon-reload || return 1
  systemctl enable gost || return 1
  echo "[4/4] 启动节点服务..."
  if ! systemctl start gost || ! wait_gost_healthy; then
    echo "节点服务未能启动，请执行：journalctl -u gost -n 80 --no-pager" >&2
    return 1
  fi
  echo "安装完成，配置目录：$INSTALL_DIR；查看日志：journalctl -u gost -f"
)

# Check the staged program before touching the running service.
node_version() {
  local version
  version=$("$1" -V) || return 1
  [[ "$version" == "FluxChain Node $RELEASE_VERSION ("* ]]
}

# The dedicated release archive is verified before extraction. The
# archive also carries a second manifest to detect mixed or edited files.
migration() (
  [[ $EUID == 0 && $RELEASE_VERSION == 2.0.0 ]] || { echo '请以 root 使用固定 v2.0.0 迁入包。' >&2; return 1; }
  local arch sums="$SCRIPT_DIR/handoff.SHA256SUMS" digest
  case "$(uname -m)" in
    x86_64|amd64) arch=amd64 ;;
    aarch64|arm64) arch=arm64 ;;
    *) echo '迁入工具支持 Linux amd64 面板及 amd64、arm64 节点。' >&2; return 1 ;;
  esac
  [[ -s "$sums" ]] && (cd "$SCRIPT_DIR" && sha256sum -c --quiet handoff.SHA256SUMS) || {
    echo '请在单独目录解压并核实完整的 fluxchain-migrate-v2.0.0.tar.gz 或同版离线包。' >&2; return 1; }
  digest=$(awk '$2 == "handoff-2.0.0.json" {print $1}' "$sums")
  [[ "$digest" =~ ^[0-9a-f]{64}$ ]] || return 1
  exec "$SCRIPT_DIR/flux-migrate-linux-$arch" node "$@" --bundle "$SCRIPT_DIR" --digest "$digest"
)


# Report the actual filesystems, including a separate mount for staging.
# This is advisory only. The sealed backup is still mandatory.
show_backup_space() {
  local root=$1 existing=$1
  while [[ ! -d "$existing" && "$existing" != / ]]; do
    existing=${existing%/*}
    existing=${existing:-/}
  done
  echo "本次将在 $root/ 保存完整备份。请检查备份及程序所在分区的可用空间。"
  df -hP "$existing" "$2" || echo '无法读取剩余空间，请在本机核实。' >&2
}

# Only hash regular files in this private directory. An interrupted set
# never receives a completion marker.
seal_backup_set() (
  set -eo pipefail
  umask 077
  cd -- "$1"
  export LC_ALL=C
  shopt -s dotglob globstar nullglob
  for item in **/*; do
    [[ ! -L "$item" ]] || { echo "备份发现符号链接 $item" >&2; exit 1; }
    [[ -d "$item" ]] && continue
    [[ -f "$item" ]] || { echo "无法备份 $item" >&2; exit 1; }
    [[ "$item" == .sums ]] || sha256sum -- "$item" || exit 1
  done >.sums
  sha256sum -c .sums >/dev/null || exit 1
  mv .sums SHA256SUMS || exit 1
  sync -f . || exit 1
  du -sh "$1" || echo '无法读取本次备份大小，请在本机核实。' >&2
  echo '备份不会自动清理。请每月核查，仅按整套整理多余副本，保留恢复及待核账原件。'
  echo "已核验备份 $1。请将整套文件和以下摘要分开保管。"
  sha256sum SHA256SUMS
)

# Snapshot only a quiescent service. Do not copy an advancing WAL, consume
# an offline stop seal, replace a key or rewrite the original counters.
backup_stopped_node() (
  umask 077
  local root=/var/lib/fluxchain-backups/node dest proof item policy tag="$1"
  [[ $EUID == 0 && "$tag" =~ ^[a-zA-Z0-9][a-zA-Z0-9._-]{0,79}$ ]] || return 1
  [[ ! -e /var/lib/fluxchain-migration/node/in-progress ]] || return 1
  [[ $(systemctl show -p ActiveState --value gost) == inactive && $(systemctl show -p MainPID --value gost) == 0 ]] || {
    echo "请先在维护窗口隔离并正常停用本机服务，确认旧流已停。备份操作不会替你停机。" >&2; return 1; }
  policy=$(systemctl is-enabled gost) || [[ "$policy" == disabled ]] || return 1
  [[ "$policy" == disabled || "$policy" == enabled ]] || return 1
  mkdir -p -- "$root" || return 1
  dest=$(mktemp -d "$root/$tag.XXXXXXXX") || return 1
  mkdir "$dest/node" || return 1
  printf 'role=node\nset=%s\ncreated=%s\nstartup=%s\n' "$tag" "$(date +%s)" "$policy" >"$dest/maintenance" || return 1
  [[ -f "$SERVICE_FILE" && ! -L "$SERVICE_FILE" ]] && cp -p "$SERVICE_FILE" "$dest/gost.service" || return 1
  cd "$INSTALL_DIR" || return 1
  [[ -x gost && -s config.json && ! -e .require-online ]] || return 1
  [[ ! -e authority.json && ! -e authority.json.bak && ! -e authority.db.new && ! -e authority-store.json.pending ]] || {
    echo "检测到旧候选快照或未完成的存储切换，请保全整套文件并核实来源。" >&2; return 1; }
  for item in gost config.json gost.json device.id nft-state.json nft-state.json.bak nft-state.json.wal \
      .nft-state.key nft-state.json.legacy-* authority.db authority-store.json .authority.key \
      authority-run.json authority-run.json.bak meter; do
    if [[ -e "$item" || -L "$item" ]]; then
      [[ ! -L "$item" ]] && cp -a -- "$item" "$dest/node/" || return 1
      printf 'saved %s\n' "$item" >>"$dest/maintenance" || return 1
    else
      printf 'absent %s\n' "$item" >>"$dest/maintenance" || return 1
    fi
  done
  if [[ -e authority.db || -e authority-store.json || -e .authority.key || -e meter || -e authority-run.json || -e authority-run.json.bak ]]; then
    [[ -s authority.db && -s authority-store.json && -s .authority.key && -s authority-run.json && -d meter ]] || return 1
    printf 'restore=%s\n' "$tag" >"$dest/node/.require-online" || return 1
    (cd "$dest/node" && "$INSTALL_DIR/gost" -check-backup) >"$dest/positions.json" || return 1
  else
    [[ ! -e nft-state.json && ! -e .nft-state.key ]] || return 1
    echo 'not-initialized' >>"$dest/maintenance" || return 1
  fi
  [[ $(systemctl show -p ActiveState --value gost) == inactive && $(systemctl show -p MainPID --value gost) == 0 ]] || return 1
  seal_backup_set "$dest" || return 1
)

update_gost() (
  [[ -s "$INSTALL_DIR/config.json" && -x "$INSTALL_DIR/gost" ]] || { echo "节点尚未安装" >&2; return 1; }
  local installed node_stage
  exec 9<"$INSTALL_DIR" && flock -n 9 || return 1
  if [[ -e /var/lib/fluxchain-migration/node/in-progress ]]; then
    echo '仍有未完成的逐机交接，请在原机用同一发行包执行 install.sh migrate。' >&2
    return 1
  fi
  if systemctl is-active --quiet gost && ! node_process_matches; then
    echo '磁盘节点程序与实际 MainPID 不符，请核对当前运行版本。原服务和备份均已保留。' >&2
    return 1
  fi
  if [[ -e "$INSTALL_DIR/authority.json" || -e "$INSTALL_DIR/authority.json.bak" ]]; then
    echo "开发候选版授权文件不能通过正式版同代更新转换，请保全现有资料。" >&2
    return 1
  fi
  installed=$("$INSTALL_DIR/gost" -V) || return 1
  [[ "$installed" == "FluxChain Node 2."* ]] || { echo "旧版请先升级至正式 v1.9.9，使用专用 v2.0.0 迁入包执行 install.sh migrate。" >&2; return 1; }
  show_backup_space "/var/lib/fluxchain-backups/node" "$INSTALL_DIR"
  prepare_node_stage || return 1
  stage_binary update || return 1
  if systemctl is-active --quiet gost; then node_process_matches || return 1; fi
  echo "[3/4] 备份同代程序，保留配置和原有状态。"
  cp -p -- "$INSTALL_DIR/gost" "$node_stage/previous" && mv -fT -- "$node_stage/previous" "$INSTALL_DIR/gost.bak" || return 1
  # Interrupted maintenance keeps the last program and the latest counters.
  # Reverting a process with an unknown accounting format can replay traffic.
  umask 077
  local note="$INSTALL_DIR/.node-update"
  printf '%s\n' '更新中断时核实当前版本、主进程和状态文件，保留 gost.bak 与最新计量状态。' > "$note" || return 1
  trap 'exit 129' HUP
  trap 'exit 130' INT
  trap 'exit 143' TERM
  systemctl stop gost || return 1
  if ! backup_stopped_node "update-$(date +%s)"; then
    echo "节点备份未完成，更新已中止。已执行停服，尚未替换旧程序或重启服务，原账本已保留。" >&2
    echo "请用 systemctl status gost 核实状态，检查备份空间、停机记录和计量状态。确认原机程序与账本完整、无其他实例运行后，可用 systemctl start gost 恢复原版本，待面板核实后再重试。" >&2
    return 1
  fi
  mv -fT -- "$node_stage/gost.new" "$INSTALL_DIR/gost" || return 1
  echo "[4/4] 启动新程序并验证健康状态。"
  systemctl start gost && wait_gost_healthy || {
    echo "新版本启动待核实。旧程序保存在 gost.bak，未自动回降。" >&2; return 1; }
  rm -f -- "$note" || return 1
  echo "FluxChain 节点进程已更新，原配置已保留。请在面板确认节点上线、转发恢复及实际收发。"
)

uninstall_gost() {
  read -r -p "确认删除 gost 服务及 /etc/gost 内的配置吗？(y/N): " confirm
  [[ "$confirm" == y || "$confirm" == Y ]] || return 0
  systemctl disable --now gost 2>/dev/null || true
  rm -f "$SERVICE_FILE"
  rm -rf -- "$INSTALL_DIR"
  systemctl daemon-reload
}

main() {
  local update_only=0 opt choice
  case "${1:-}" in
    migrate) shift; migration "$@"; return ;;
    backup-set)
      [[ $# == 2 && $EUID == 0 ]] || { usage >&2; return 1; }
      exec 9<"$INSTALL_DIR" && flock -n 9 || return 1
      backup_stopped_node "$2"; return ;;
    stage|freeze|activate|commit|status) usage >&2; return 1 ;;
  esac
  OPTIND=1
  while getopts "a:s:b:uh" opt; do
    case "$opt" in
      a) SERVER_ADDR="$OPTARG" ;;
      s) SECRET="$OPTARG" ;;
      b) BINARY_FILE="$OPTARG" ;;
      u) update_only=1 ;;
      h) usage; return ;;
      *) usage; return 1 ;;
    esac
  done
  (( OPTIND > $# )) || { usage >&2; return 1; }
  [[ $EUID -eq 0 ]] || { echo "请使用 sudo 或 root 运行" >&2; return 1; }
  command -v systemctl >/dev/null || { echo "需要使用 systemd 的 Linux 服务器" >&2; return 1; }
  if [[ $update_only == 1 ]]; then update_gost; return; fi
  if [[ -n "${SERVER_ADDR:-}${SECRET:-}" ]]; then install_gost; return; fi
  echo "FluxChain v$RELEASE_VERSION 节点管理"
  echo "1. 安装节点  2. 更新节点  3. 卸载  4. 退出"
  read -r -p "请选择: " choice || { echo "未读取到选项，请下载脚本后在终端运行，或使用 -a/-s 参数。" >&2; return 1; }
  choice="${choice//[[:space:]]/}"
  case "$choice" in
    1) install_gost ;;
    2) update_gost ;;
    3) uninstall_gost ;;
    4) return ;;
    *) usage; return 1 ;;
  esac
}

if [[ "${BASH_SOURCE[0]}" == "$0" ]]; then
  trap cleanup_node_download EXIT
  trap 'printf "\n安装已中断。\n" >&2; exit 130' INT
  trap 'printf "\n安装已终止。\n" >&2; exit 143' TERM
  main "$@"
fi
