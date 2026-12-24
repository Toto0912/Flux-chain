#!/bin/bash
# 自动获取同版本的节点程序，也支持 -b 指定离线文件。
RELEASE_VERSION="1.9.9"
RELEASE_URL="https://github.com/Toto0912/flux-chain/releases/download/v$RELEASE_VERSION"
set -e
SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
INSTALL_DIR="/etc/gost"
SERVICE_FILE="/etc/systemd/system/gost.service"
NODE_DOWNLOAD_DIR=""

usage() {
  echo "FluxChain v1.9.9 节点安装脚本
用法: sudo bash install.sh [-a 面板地址 -s 节点密钥] [-b 本地节点文件] [-u]"
  echo "-u 将本机 v1.2.7 节点更新到 v$RELEASE_VERSION，保留原配置。离线更新请同时指定 -b。"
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
  [[ -d "$INSTALL_DIR" ]] || install -d -m 0755 "$INSTALL_DIR" || return 1
  exec 9<"$INSTALL_DIR" || return 1
  flock -n 9 || { echo "无法锁定节点目录，请确认已安装 flock 且没有其他安装任务。" >&2; return 1; }
  node_stage=$(mktemp -d "$INSTALL_DIR/.node-XXXXXXXX") || return 1
  trap 'cleanup_node_stage' EXIT
  trap 'exit 129' HUP
  trap 'exit 130' INT
  trap 'exit 143' TERM
}

cleanup_node_stage() {
  local rc=$? message
  trap - EXIT
  trap '' HUP INT TERM PIPE
  set +e
  if [[ ${restore_node:-0} == 1 ]]; then
    # SSH 断开后终端可能已经不可写。即使日志写满，也继续读完输出，避免中断恢复。
    rollback_node </dev/null 2>&1 | { cat >&"$rollback_fd" || cat >/dev/null; } 2>/dev/null
    if (( PIPESTATUS[0] == 0 )); then
      message="已恢复 v1.2.7 节点，原配置和最新计量状态已保留。"
    else
      message="未能确认旧节点已恢复，请检查 systemctl status gost。"
    fi
    printf '%s\n' "$message" >&"$rollback_fd" 2>/dev/null
    printf '%s 备份目录 %s\n' "$message" "$node_backup" >&2
    (( rc != 0 )) || rc=1
  fi
  cleanup_node_download
  rm -rf -- "$node_stage"
  exit "$rc"
}

node_version() {
  local info
  info=$("$1" -V) || return 1
  [[ $info =~ ^FluxChain\ Node\ ([0-9]+\.[0-9]+\.[0-9]+)(\ |$) ]] || return 1
  printf '%s\n' "${BASH_REMATCH[1]}"
}

stage_binary() {
  echo "准备节点程序；如果需要下载，将显示下载进度。"
  find_local_binary "$@" || return 1
  echo "[2/4] 校验节点程序是否可执行..."
  # 验证失败时不停止原服务。
  install -m 755 "$BINARY_FILE" "$node_stage/gost.new" || { cleanup_node_download; return 1; }
  if [[ $(node_version "$node_stage/gost.new") != "$RELEASE_VERSION" ]]; then
    rm -f -- "$node_stage/gost.new"
    cleanup_node_download
    echo "需要可执行的 FluxChain v$RELEASE_VERSION 节点，请检查版本和 CPU 架构。原有服务未停止。" >&2
    return 1
  fi
  if [[ -n "${NODE_DOWNLOAD_DIR:-}" ]]; then
    cleanup_node_download
    unset BINARY_FILE
  fi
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
  return 0
}

install_gost() (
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
  local node_stage restore_node=0
  prepare_node_stage || return 1
  if [[ -e "$INSTALL_DIR/gost" || -e "$INSTALL_DIR/config.json" || -e "$INSTALL_DIR/gost.json" ]]; then
    if [[ $(node_version "$INSTALL_DIR/gost" 2>/dev/null) != "$RELEASE_VERSION" ]]; then
      echo "已有节点，升级 v1.2.7 请改用 bash install.sh -u，保留原配置。" >&2
      return 1
    fi
  fi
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

# systemd 的 active 状态不保证运行的就是刚替换的二进制。
node_process_matches() {
  local pid
  pid=$(systemctl show -p MainPID --value gost) || return 1
  [[ $pid =~ ^[1-9][0-9]*$ && "/proc/$pid/exe" -ef "$INSTALL_DIR/gost" ]]
}

rollback_node() {
  # 不回放可能已经上报过的流量或过期租约。两个版本读取同一份运行状态。
  if ! cmp -s "$node_backup/gost" "$INSTALL_DIR/gost"; then
    systemctl stop gost || return 1
    ln "$node_backup/gost" "$node_stage/gost.previous" || return 1
    mv -f "$node_stage/gost.previous" "$INSTALL_DIR/gost" || return 1
  fi
  systemctl reset-failed gost 2>/dev/null || true
  systemctl start gost && wait_gost_healthy && node_process_matches || return 1
}

update_gost() (
  local node_stage node_backup version file rollback_fd restore_node=0
  [[ -s "$INSTALL_DIR/config.json" && -s "$INSTALL_DIR/gost.json" && -x "$INSTALL_DIR/gost" ]] ||
    { echo "找不到完整的本机节点程序与配置，请检查 $INSTALL_DIR。" >&2; return 1; }
  prepare_node_stage || return 1
  version=$(node_version "$INSTALL_DIR/gost") || version=''
  case "$version" in
    "$RELEASE_VERSION")
      if ! systemctl is-active --quiet gost; then
        systemctl start gost && wait_gost_healthy || return 1
      fi
      node_process_matches || { echo "运行进程与本机程序不一致，请检查 gost.service。" >&2; return 1; }
      echo "本机节点已是 v$RELEASE_VERSION。"
      return 0 ;;
    1.2.7) ;;
    *) echo "仅支持当前 v1.2.7 节点升级，原有服务未停止。" >&2; return 1 ;;
  esac
  stage_binary update || return 1
  echo "[3/4] 备份本机节点程序和配置..."
  umask 077
  node_backup=$(mktemp -d "$INSTALL_DIR/.backup-1.2.7-XXXXXXXX") || return 1
  cp -p "$INSTALL_DIR/gost" "$INSTALL_DIR/config.json" "$node_backup/" ||
    { echo "备份失败，原有服务未停止。" >&2; return 1; }
  echo "节点备份目录 $node_backup"
  if ! { exec {rollback_fd}>>"$node_backup/rollback.log"; } 2>/dev/null; then
    exec {rollback_fd}>/dev/null || return 1
  fi
  restore_node=1
  systemctl stop gost || return 1
  # 等待服务退出后再复制可能变化的文件。
  for file in gost.json device.id nft-state.json nft-state.json.bak nft-state.json.wal .nft-state.key; do
    [[ -e "$INSTALL_DIR/$file" ]] || continue
    cp -p "$INSTALL_DIR/$file" "$node_backup/" || return 1
  done
  mv "$node_stage/gost.new" "$INSTALL_DIR/gost" || return 1
  echo "[4/4] 重新启动节点服务并验证健康状态..."
  if ! systemctl start gost || ! wait_gost_healthy || ! node_process_matches; then
    echo "新版本启动失败或运行的程序不符，详见 journalctl -u gost -n 40 --no-pager。" >&2
    return 1
  fi
  restore_node=0
  echo "节点已更新至 v$RELEASE_VERSION，原配置已保留。"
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
  [[ $EUID -eq 0 ]] || { echo "请使用 sudo 或 root 运行" >&2; return 1; }
  command -v systemctl >/dev/null || { echo "需要使用 systemd 的 Linux 服务器" >&2; return 1; }
  if [[ $update_only == 1 ]]; then
    [[ -z "${SERVER_ADDR:-}${SECRET:-}" ]] || { echo "更新使用原有配置，无需提供 -a 或 -s。" >&2; return 1; }
    update_gost; return
  fi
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
