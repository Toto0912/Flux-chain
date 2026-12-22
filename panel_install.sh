#!/bin/bash
set -e

# 解决 macOS 下 tr 可能出现的非法字节序列问题
export LANG=en_US.UTF-8
export LC_ALL=C



# 安装和更新仅使用 Toto0912/flux-chain 的匹配版本资源。
RELEASE_VERSION="1.2.7"
RELEASE_URL="https://github.com/Toto0912/flux-chain/releases/download/v$RELEASE_VERSION"
SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
cd "$SCRIPT_DIR"

get_docker_compose_file() {
  case "${PANEL_IPV6:-0}" in
    1) echo "$SCRIPT_DIR/docker-compose-v6.yml" ;;
    # Legacy "auto" now has the safe default too; host IPv6 is not opt-in.
    0|auto) echo "$SCRIPT_DIR/docker-compose-v4.yml" ;;
    *) echo "PANEL_IPV6 只能为 auto、0 或 1" >&2; return 1 ;;
  esac
}

read_interface_accept_ra() {
  cat "/proc/sys/net/ipv6/conf/$1/accept_ra"
}

validate_ipv6_bridge_safety() {
  local routes addresses interfaces iface value
  command -v ip >/dev/null 2>&1 || {
    echo "容器 IPv6 模式需要 iproute2 进行只读网络检查；未修改系统配置。" >&2
    return 1
  }
  routes=$(ip -6 route show default) || return 1
  addresses=$(ip -o -6 addr show scope global) || return 1
  # Include dynamic addresses so an already-expired RA route is caught too.
  interfaces=$({
    printf '%s\n' "$routes" | awk '/proto ra([[:space:]]|$)/ { for(i=1;i<NF;i++) if($i=="dev") print $(i+1) }'
    printf '%s\n' "$addresses" | awk '/dynamic|proto kernel_ra/ { name=$2; sub(/@.*/, "", name); print name }'
  } | sort -u)
  while IFS= read -r iface; do
    [[ -n "$iface" ]] || continue
    value=$(read_interface_accept_ra "$iface") || {
      echo "无法读取网卡 $iface 的 IPv6 RA 设置，未启用容器 IPv6。" >&2
      return 1
    }
    if [[ "$value" != 2 ]]; then
      echo "拒绝启用容器 IPv6：网卡 $iface 依赖路由器通告，但 accept_ra=$value。Docker 开启 IPv6 转发后可能导致公网默认路由丢失。" >&2
      echo "脚本不会修改宿主机网络参数。请使用默认 IPv4 容器内网，或由管理员自行确认 IPv6 网络配置后再显式启用。" >&2
      return 1
    fi
  done <<< "$interfaces"
}

validate_panel_network() {
  local compose_file wanted existing
  compose_file=$(get_docker_compose_file) || return 1
  wanted=false
  if [[ "$compose_file" == "$SCRIPT_DIR/docker-compose-v6.yml" ]]; then wanted=true; fi
  if existing=$(docker network inspect gost-network --format '{{.EnableIPv6}}' 2>/dev/null); then
    case "$existing" in
      true|false) ;;
      *) echo "无法确认现有 gost-network 的网络模式，已停止，未重建服务。" >&2; return 1 ;;
    esac
    if [[ "$existing" != "$wanted" ]]; then
      echo "现有 gost-network 的容器 IPv6=$existing，与本次选择 $wanted 不同，已停止，避免隐式重建网络。" >&2
      echo "已有 IPv6 部署可用 sudo env PANEL_IPV6=1 bash panel_install.sh update 保留原模式；改用 IPv4 内网请按 README 规划迁移并保留 .env 和数据卷。" >&2
      return 1
    fi
  fi
  if [[ "$wanted" == true ]]; then validate_ipv6_bridge_safety || return 1; fi
}

download_file() {
  if command -v curl >/dev/null 2>&1; then
    curl --fail --location --silent --show-error --connect-timeout 15 --retry 2 --output "$2" "$1"
  elif command -v wget >/dev/null 2>&1; then
    wget -q --timeout=30 -O "$2" "$1"
  else
    echo "在线安装需要 curl 或 wget。" >&2; return 1
  fi
}

verify_release_file() {
  local release_dir="$1" filename="$2" expected
  expected=$(awk -v file="$filename" '$2 == file { print $1 }' "$release_dir/SHA256SUMS")
  [[ "$expected" =~ ^[0-9a-f]{64}$ ]] || { echo "发布校验清单中缺少 $filename" >&2; return 1; }
  (cd "$release_dir" && printf '%s  %s\n' "$expected" "$filename" | sha256sum -c -)
}

fetch_release_file() {
  local filename="$1" destination="$2" release_tmp
  release_tmp=$(mktemp -d) || return 1
  if download_file "$RELEASE_URL/SHA256SUMS" "$release_tmp/SHA256SUMS" &&
     download_file "$RELEASE_URL/$filename" "$release_tmp/$filename" &&
     verify_release_file "$release_tmp" "$filename"; then
    mv -- "$release_tmp/$filename" "$destination" || { rm -rf -- "$release_tmp"; return 1; }
    rm -rf -- "$release_tmp"
  else
    rm -rf -- "$release_tmp"
    echo "无法下载或校验 FluxChain v$RELEASE_VERSION 的 $filename；请确认版本已发布。" >&2
    return 1
  fi
}

prepare_local_files() (
  local mode="${1:-install}"
  local compose_file resource staged backup name
  local -a resources=() published=()
  compose_file=$(get_docker_compose_file) || return 1
  if [[ -e "$SCRIPT_DIR/gost.sql" || -L "$SCRIPT_DIR/gost.sql" ]]; then
    [[ -f "$SCRIPT_DIR/gost.sql" && -r "$SCRIPT_DIR/gost.sql" && -s "$SCRIPT_DIR/gost.sql" ]] || {
      echo "已有 gost.sql 为空、不可读或不是普通文件，安装停止。" >&2
      return 1
    }
  fi
  staged=$(mktemp -d "$SCRIPT_DIR/.resources-XXXXXX") || return 1
  backup="$staged/previous"
  local committed=0
  finish_resources() {
    local rc=$? name
    trap - EXIT
    trap '' HUP INT TERM
    if (( ! committed )); then
      for name in "${published[@]}"; do
        [[ ! -e "$staged/new/$name" ]] || continue
        if [[ -e "$backup/$name" || -L "$backup/$name" ]]; then
          mv -f -- "$backup/$name" "$SCRIPT_DIR/$name" || { echo "恢复失败，保留原件于 $backup" >&2; exit 1; }
        else
          rm -f -- "$SCRIPT_DIR/$name" || { echo "清理失败，保留原件于 $backup" >&2; exit 1; }
        fi
      done
    fi
    rm -rf -- "$staged" || exit 1
    exit "$rc"
  }
  trap finish_resources EXIT
  trap 'exit 1' HUP TERM INT
  case "${PANEL_IMAGE_MODE:-pull}" in
    pull)
      fetch_release_file "fluxchain-panel-v$RELEASE_VERSION.tar.gz" "$staged/panel.tar.gz" || return 1
      for resource in docker-compose-v4.yml docker-compose-v6.yml gost.sql springboot-backend/src/main/resources/db/upgrade_forward_chain.sql springboot-backend/src/main/resources/db/rebaseline_after_rc1.sql; do
        if [[ "$resource" == gost.sql && -s "$SCRIPT_DIR/gost.sql" ]]; then
          if [[ "$mode" == install ]]; then
            echo "保留并使用安装目录已有的 gost.sql。"
          fi
          continue
        fi
        mkdir -p "$staged/new/$(dirname "$resource")" || return 1
        tar -xOzf "$staged/panel.tar.gz" "$resource" > "$staged/new/$resource" || return 1
        [[ -s "$staged/new/$resource" ]] || return 1
        resources+=("$resource")
      done
      compose_file="$staged/new/${compose_file##*/}"
      ;;
    build|load)
      for resource in "$compose_file" "$SCRIPT_DIR/gost.sql" "$SCRIPT_DIR/springboot-backend/src/main/resources/db/upgrade_forward_chain.sql" "$SCRIPT_DIR/springboot-backend/src/main/resources/db/rebaseline_after_rc1.sql"; do
        [[ -s "$resource" ]] || { echo "缺少部署资源：$resource" >&2; return 1; }
      done
      ;;
    *) echo "PANEL_IMAGE_MODE 只能为 pull、build 或 load" >&2; return 1 ;;
  esac
  mkdir -p "$staged/new" || return 1
  cp "$compose_file" "$staged/new/docker-compose.yml" || return 1
  resources+=(docker-compose.yml)
  for resource in "${resources[@]}"; do
    mkdir -p "$backup/$(dirname "$resource")" "$SCRIPT_DIR/$(dirname "$resource")" || return 1
    if [[ -e "$SCRIPT_DIR/$resource" || -L "$SCRIPT_DIR/$resource" ]]; then
      [[ -f "$SCRIPT_DIR/$resource" ]] || return 1
      cp -pP "$SCRIPT_DIR/$resource" "$backup/$resource" || return 1
    fi
  done
  for resource in "${resources[@]}"; do
    published+=("$resource")
    mv -f "$staged/new/$resource" "$SCRIPT_DIR/$resource" || return 1
  done
  committed=1
  echo "使用配置：${compose_file##*/}"
)

prepare_local_images() {
  case "${PANEL_IMAGE_MODE:-pull}" in
    build)
      for resource in springboot-backend/Dockerfile vite-frontend/Dockerfile; do
        [[ -s "$SCRIPT_DIR/$resource" ]] || { echo "源码构建缺少 $resource" >&2; return 1; }
      done
      export BACKEND_IMAGE="fluxchain-backend:local" FRONTEND_IMAGE="fluxchain-frontend:local"
      $DOCKER_CMD config -q || return 1
      $DOCKER_CMD build backend frontend || return 1
      docker image inspect mysql:5.7 >/dev/null 2>&1 || docker pull mysql:5.7 || return 1
      ;;
    pull|load)
      export BACKEND_IMAGE="ghcr.io/toto0912/flux-chain-backend:$RELEASE_VERSION"
      export FRONTEND_IMAGE="ghcr.io/toto0912/flux-chain-frontend:$RELEASE_VERSION"
      $DOCKER_CMD config -q || return 1
      if [[ "${PANEL_IMAGE_MODE:-pull}" == pull ]]; then
        echo "下载 FluxChain v$RELEASE_VERSION 面板镜像..."
        if ! $DOCKER_CMD pull mysql backend frontend; then
          echo "镜像仓库暂不可用，改用同版本 Release 镜像包..."
          ( set -e
            workdir=$(mktemp -d) || exit 1
            trap 'rm -rf -- "$workdir"' EXIT
            trap 'exit 1' HUP INT TERM
            fetch_release_file "fluxchain-images-amd64-v$RELEASE_VERSION.tar.gz" "$workdir/images.tar.gz" || exit 1
            docker load -i "$workdir/images.tar.gz"
          ) || return 1
        fi
      else
        [[ -s "$SCRIPT_DIR/images/panel-images.tar.gz" ]] || { echo "缺少 images/panel-images.tar.gz" >&2; return 1; }
        docker load -i "$SCRIPT_DIR/images/panel-images.tar.gz" || return 1
      fi
      ;;
  esac
  for image in mysql:5.7 "$BACKEND_IMAGE" "$FRONTEND_IMAGE"; do
    docker image inspect "$image" >/dev/null || return 1
  done
}

# 检查 docker-compose 或 docker compose 命令
check_docker() {
  if command -v docker &> /dev/null; then
    if docker compose version &> /dev/null; then
      DOCKER_CMD="docker compose"
    elif command -v docker-compose &> /dev/null; then
      DOCKER_CMD="docker-compose"
    else
      echo "错误：检测到 docker，但不支持 'docker compose' 命令。请安装 docker-compose 或更新 docker 版本。"
      exit 1
    fi
  else
    echo "错误：未检测到 docker 或 docker-compose 命令。请先安装 Docker。"
    exit 1
  fi
  $DOCKER_CMD up --help | grep -F -- '--pull' >/dev/null || {
    echo "此安装器要求 Compose up 支持 --pull never，请更新 Docker Compose。" >&2
    return 1
  }
  docker info >/dev/null 2>&1 || { echo "Docker 服务未启动或当前用户无权访问" >&2; return 1; }
  echo "检测到 Docker 命令：$DOCKER_CMD"
}

# 显示菜单
show_menu() {
  echo "==============================================="
  echo "          FluxChain v1.2.7 面板管理脚本"
  echo "==============================================="
  echo "请选择操作："
  echo "1. 安装面板"
  echo "2. 更新面板"
  echo "3. 卸载面板"
  echo "4. 导出备份"
  echo "5. 清理旧版镜像"
  echo "6. 退出"
  echo "==============================================="
}

generate_random() {
  local value
  # head deliberately closes the pipe once the requested length is reached.
  value=$(set +o pipefail; LC_ALL=C tr -dc 'A-Za-z0-9' < /dev/urandom | head -c 32) || return 1
  [[ "$value" =~ ^[A-Za-z0-9]{32}$ ]] || return 1
  printf '%s\n' "$value"
}

# 获取用户输入的配置参数
get_config_params() {
  echo "🔧 请输入配置参数："



  read -p "前端端口（默认 6366）: " FRONTEND_PORT
  FRONTEND_PORT=${FRONTEND_PORT:-6366}

  read -p "后端端口（默认 6365）: " BACKEND_PORT
  BACKEND_PORT=${BACKEND_PORT:-6365}

  DB_NAME=$(generate_random) || return 1
  DB_USER=$(generate_random) || return 1
  DB_PASSWORD=$(generate_random) || return 1
  JWT_SECRET=$(generate_random) || return 1
}

wait_for_database_initialization() {
  local attempt state diag auth_failures=0
  echo "等待 MySQL 完成 gost.sql 初始化..."
  for ((attempt = 0; attempt < 600; attempt++)); do
    # MySQL 初始化时临时服务禁用 TCP；TCP 成功意味着整个初始化文件已执行完毕。
    if diag=$(docker exec gost-mysql sh -c 'export MYSQL_PWD="$MYSQL_PASSWORD"; exec mysql --protocol=TCP -h127.0.0.1 -u"$MYSQL_USER" "$MYSQL_DATABASE" -Nse "SELECT 1"' 2>&1 >/dev/null); then
      return 0
    fi
    if [[ "$diag" =~ ^ERROR[[:space:]]+(1044|1045)[[:space:]] ]]; then
      auth_failures=$((auth_failures+1))
      if ((auth_failures>=5)); then echo "数据库认证失败，请核对原安装凭据及数据库授权。" >&2; return 1; fi
    else auth_failures=0; fi
    state=$(docker inspect -f '{{.State.Status}}' gost-mysql 2>/dev/null || true)
    case "$state" in
      exited|dead|restarting)
        echo "MySQL 初始化失败，请检查 gost.sql 和数据库容器日志；原 SQL 文件已保留。" >&2
        return 1 ;;
    esac
    if ((attempt % 15 == 0)); then echo "正在等待数据库初始化（${attempt}/600 秒）..."; fi
    sleep 1
  done
  echo "数据库初始化超时，安装已停止；请检查数据库日志，保留 .env 与 gost.sql。" >&2
  return 1
}

migrate_database() {
  # 执行数据库字段变更
  echo "🔄 执行数据库结构更新..."

  # 创建临时迁移文件（现在有了数据库信息）
  local migration
  migration=$(mktemp "$SCRIPT_DIR/.migration-XXXXXX") || return 1
  cat > "$migration" <<EOF || { echo "迁移脚本写入失败：$migration" >&2; return 1; }
-- 数据库结构更新


-- user 表：删除 name 字段（如果存在）
SET @sql = (
  SELECT IF(
    EXISTS (
      SELECT 1
      FROM information_schema.COLUMNS
      WHERE table_schema = DATABASE()
        AND table_name = 'user'
        AND column_name = 'name'
    ),
    'ALTER TABLE \`user\` DROP COLUMN \`name\`;',
    'SELECT 1'
  )
);
PREPARE stmt FROM @sql;
EXECUTE stmt;
DEALLOCATE PREPARE stmt;

-- node 表：删除 port 字段、添加 server_ip 字段（如果不存在）
SET @sql = (
  SELECT IF(
    EXISTS (
      SELECT 1
      FROM information_schema.COLUMNS
      WHERE table_schema = DATABASE()
        AND table_name = 'node'
        AND column_name = 'port'
    ),
    'ALTER TABLE \`node\` DROP COLUMN \`port\`;',
    'SELECT 1'
  )
);
PREPARE stmt FROM @sql;
EXECUTE stmt;
DEALLOCATE PREPARE stmt;

SET @sql = (
  SELECT IF(
    NOT EXISTS (
      SELECT 1
      FROM information_schema.COLUMNS
      WHERE table_schema = DATABASE()
        AND table_name = 'node'
        AND column_name = 'server_ip'
    ),
    'ALTER TABLE \`node\` ADD COLUMN \`server_ip\` VARCHAR(100) CHARACTER SET utf8mb4 COLLATE utf8mb4_general_ci;',
    'SELECT 1'
  )
);
PREPARE stmt FROM @sql;
EXECUTE stmt;
DEALLOCATE PREPARE stmt;

-- 将 ip 赋值给 server_ip（如果字段都存在）
UPDATE \`node\`
SET \`server_ip\` = \`ip\`
WHERE \`server_ip\` IS NULL;

-- node 表：修改 ip 字段类型为 longtext
SET @sql = (
  SELECT IF(
    EXISTS (
      SELECT 1
      FROM information_schema.COLUMNS
      WHERE table_schema = DATABASE()
        AND table_name = 'node'
        AND column_name = 'ip'
        AND data_type = 'varchar'
    ),
    'ALTER TABLE \`node\` MODIFY COLUMN \`ip\` LONGTEXT CHARACTER SET utf8mb4 COLLATE utf8mb4_general_ci;',
    'SELECT 1'
  )
);
PREPARE stmt FROM @sql;
EXECUTE stmt;
DEALLOCATE PREPARE stmt;

-- node 表：添加 version 字段（如果不存在）
SET @sql = (
  SELECT IF(
    NOT EXISTS (
      SELECT 1
      FROM information_schema.COLUMNS
      WHERE table_schema = DATABASE()
        AND table_name = 'node'
        AND column_name = 'version'
    ),
    'ALTER TABLE \`node\` ADD COLUMN \`version\` VARCHAR(100) CHARACTER SET utf8mb4 COLLATE utf8mb4_general_ci DEFAULT NULL;',
    'SELECT 1'
  )
);
PREPARE stmt FROM @sql;
EXECUTE stmt;
DEALLOCATE PREPARE stmt;

-- node 表：添加 port_sta 字段（如果不存在）
SET @sql = (
  SELECT IF(
    NOT EXISTS (
      SELECT 1
      FROM information_schema.COLUMNS
      WHERE table_schema = DATABASE()
        AND table_name = 'node'
        AND column_name = 'port_sta'
    ),
    'ALTER TABLE \`node\` ADD COLUMN \`port_sta\` INT(10) DEFAULT 1000 COMMENT ''端口起始范围'';',
    'SELECT 1'
  )
);
PREPARE stmt FROM @sql;
EXECUTE stmt;
DEALLOCATE PREPARE stmt;

-- node 表：添加 port_end 字段（如果不存在）
SET @sql = (
  SELECT IF(
    NOT EXISTS (
      SELECT 1
      FROM information_schema.COLUMNS
      WHERE table_schema = DATABASE()
        AND table_name = 'node'
        AND column_name = 'port_end'
    ),
    'ALTER TABLE \`node\` ADD COLUMN \`port_end\` INT(10) DEFAULT 65535 COMMENT ''端口结束范围'';',
    'SELECT 1'
  )
);
PREPARE stmt FROM @sql;
EXECUTE stmt;
DEALLOCATE PREPARE stmt;

-- 为现有节点设置默认端口范围
UPDATE \`node\`
SET \`port_sta\` = 1000, \`port_end\` = 65535
WHERE \`port_sta\` IS NULL OR \`port_end\` IS NULL;

-- node 表：添加 http、tls、socks 字段（如果不存在）
SET @sql = (
  SELECT IF(
    NOT EXISTS (
      SELECT 1
      FROM information_schema.COLUMNS
      WHERE table_schema = DATABASE()
        AND table_name = 'node'
        AND column_name = 'http'
    ),
    'ALTER TABLE \`node\` ADD COLUMN \`http\` INT(10) DEFAULT 0 COMMENT ''HTTP 服务端口'';',
    'SELECT 1'
  )
);
PREPARE stmt FROM @sql;
EXECUTE stmt;
DEALLOCATE PREPARE stmt;

SET @sql = (
  SELECT IF(
    NOT EXISTS (
      SELECT 1
      FROM information_schema.COLUMNS
      WHERE table_schema = DATABASE()
        AND table_name = 'node'
        AND column_name = 'tls'
    ),
    'ALTER TABLE \`node\` ADD COLUMN \`tls\` INT(10) DEFAULT 0 COMMENT ''TLS 服务端口'';',
    'SELECT 1'
  )
);
PREPARE stmt FROM @sql;
EXECUTE stmt;
DEALLOCATE PREPARE stmt;

SET @sql = (
  SELECT IF(
    NOT EXISTS (
      SELECT 1
      FROM information_schema.COLUMNS
      WHERE table_schema = DATABASE()
        AND table_name = 'node'
        AND column_name = 'socks'
    ),
    'ALTER TABLE \`node\` ADD COLUMN \`socks\` INT(10) DEFAULT 0 COMMENT ''SOCKS 服务端口'';',
    'SELECT 1'
  )
);
PREPARE stmt FROM @sql;
EXECUTE stmt;
DEALLOCATE PREPARE stmt;

-- 为现有节点设置 http、tls、socks 默认值
UPDATE \`node\`
SET \`http\` = IFNULL(\`http\`, 0),
    \`tls\` = IFNULL(\`tls\`, 0),
    \`socks\` = IFNULL(\`socks\`, 0);

-- tunnel 表：删除废弃字段（如果存在）
SET @sql = (
  SELECT IF(
    EXISTS (
      SELECT 1
      FROM information_schema.COLUMNS
      WHERE table_schema = DATABASE()
        AND table_name = 'tunnel'
        AND column_name = 'in_port_sta'
    ),
    'ALTER TABLE \`tunnel\` DROP COLUMN \`in_port_sta\`;',
    'SELECT 1'
  )
);
PREPARE stmt FROM @sql;
EXECUTE stmt;
DEALLOCATE PREPARE stmt;

SET @sql = (
  SELECT IF(
    EXISTS (
      SELECT 1
      FROM information_schema.COLUMNS
      WHERE table_schema = DATABASE()
        AND table_name = 'tunnel'
        AND column_name = 'in_port_end'
    ),
    'ALTER TABLE \`tunnel\` DROP COLUMN \`in_port_end\`;',
    'SELECT 1'
  )
);
PREPARE stmt FROM @sql;
EXECUTE stmt;
DEALLOCATE PREPARE stmt;

SET @sql = (
  SELECT IF(
    EXISTS (
      SELECT 1
      FROM information_schema.COLUMNS
      WHERE table_schema = DATABASE()
        AND table_name = 'tunnel'
        AND column_name = 'out_ip_sta'
    ),
    'ALTER TABLE \`tunnel\` DROP COLUMN \`out_ip_sta\`;',
    'SELECT 1'
  )
);
PREPARE stmt FROM @sql;
EXECUTE stmt;
DEALLOCATE PREPARE stmt;

SET @sql = (
  SELECT IF(
    EXISTS (
      SELECT 1
      FROM information_schema.COLUMNS
      WHERE table_schema = DATABASE()
        AND table_name = 'tunnel'
        AND column_name = 'out_ip_end'
    ),
    'ALTER TABLE \`tunnel\` DROP COLUMN \`out_ip_end\`;',
    'SELECT 1'
  )
);
PREPARE stmt FROM @sql;
EXECUTE stmt;
DEALLOCATE PREPARE stmt;

-- tunnel 表：添加 tcp_listen_addr、udp_listen_addr、protocol（如果不存在）

-- tcp_listen_addr
SET @sql = (
  SELECT IF(
    NOT EXISTS (
      SELECT 1
      FROM information_schema.COLUMNS
      WHERE table_schema = DATABASE()
        AND table_name = 'tunnel'
        AND column_name = 'tcp_listen_addr'
    ),
    'ALTER TABLE \`tunnel\` ADD COLUMN \`tcp_listen_addr\` VARCHAR(100) CHARACTER SET utf8mb4 COLLATE utf8mb4_general_ci NOT NULL DEFAULT ''[::]'';',
    'SELECT 1'
  )
);
PREPARE stmt FROM @sql;
EXECUTE stmt;
DEALLOCATE PREPARE stmt;

-- udp_listen_addr
SET @sql = (
  SELECT IF(
    NOT EXISTS (
      SELECT 1
      FROM information_schema.COLUMNS
      WHERE table_schema = DATABASE()
        AND table_name = 'tunnel'
        AND column_name = 'udp_listen_addr'
    ),
    'ALTER TABLE \`tunnel\` ADD COLUMN \`udp_listen_addr\` VARCHAR(100) CHARACTER SET utf8mb4 COLLATE utf8mb4_general_ci NOT NULL DEFAULT ''[::]'';',
    'SELECT 1'
  )
);
PREPARE stmt FROM @sql;
EXECUTE stmt;
DEALLOCATE PREPARE stmt;

-- protocol
SET @sql = (
  SELECT IF(
    NOT EXISTS (
      SELECT 1
      FROM information_schema.COLUMNS
      WHERE table_schema = DATABASE()
        AND table_name = 'tunnel'
        AND column_name = 'protocol'
    ),
    'ALTER TABLE \`tunnel\` ADD COLUMN \`protocol\` VARCHAR(10) CHARACTER SET utf8mb4 COLLATE utf8mb4_general_ci DEFAULT ''tls'';',
    'SELECT 1'
  )
);
PREPARE stmt FROM @sql;
EXECUTE stmt;
DEALLOCATE PREPARE stmt;

-- traffic_ratio (流量倍率)
SET @sql = (
  SELECT IF(
    NOT EXISTS (
      SELECT 1
      FROM information_schema.COLUMNS
      WHERE table_schema = DATABASE()
        AND table_name = 'tunnel'
        AND column_name = 'traffic_ratio'
    ),
    'ALTER TABLE \`tunnel\` ADD COLUMN \`traffic_ratio\` DECIMAL(10,1) NOT NULL DEFAULT 1.0 COMMENT ''流量倍率'';',
    'SELECT 1'
  )
);
PREPARE stmt FROM @sql;
EXECUTE stmt;
DEALLOCATE PREPARE stmt;

-- 为现有数据设置默认流量倍率
UPDATE \`tunnel\`
SET \`traffic_ratio\` = 1.0
WHERE \`traffic_ratio\` IS NULL;

-- forward 表：删除 proxy_protocol 字段（如果存在）
SET @sql = (
  SELECT IF(
    EXISTS (
      SELECT 1
      FROM information_schema.COLUMNS
      WHERE table_schema = DATABASE()
        AND table_name = 'forward'
        AND column_name = 'proxy_protocol'
    ),
    'ALTER TABLE \`forward\` DROP COLUMN \`proxy_protocol\`;',
    'SELECT 1'
  )
);
PREPARE stmt FROM @sql;
EXECUTE stmt;
DEALLOCATE PREPARE stmt;

-- forward 表：修改 remote_addr 字段类型为 longtext
SET @sql = (
  SELECT IF(
    EXISTS (
      SELECT 1
      FROM information_schema.COLUMNS
      WHERE table_schema = DATABASE()
        AND table_name = 'forward'
        AND column_name = 'remote_addr'
        AND data_type = 'varchar'
    ),
    'ALTER TABLE \`forward\` MODIFY COLUMN \`remote_addr\` LONGTEXT CHARACTER SET utf8mb4 COLLATE utf8mb4_general_ci NOT NULL;',
    'SELECT 1'
  )
);
PREPARE stmt FROM @sql;
EXECUTE stmt;
DEALLOCATE PREPARE stmt;

-- forward 表：添加 strategy 字段（负载均衡策略）
SET @sql = (
  SELECT IF(
    NOT EXISTS (
      SELECT 1
      FROM information_schema.COLUMNS
      WHERE table_schema = DATABASE()
        AND table_name = 'forward'
        AND column_name = 'strategy'
    ),
    'ALTER TABLE \`forward\` ADD COLUMN \`strategy\` VARCHAR(100) CHARACTER SET utf8mb4 COLLATE utf8mb4_general_ci DEFAULT ''fifo'' COMMENT ''负载均衡策略'';',
    'SELECT 1'
  )
);
PREPARE stmt FROM @sql;
EXECUTE stmt;
DEALLOCATE PREPARE stmt;

-- 为现有数据设置默认负载均衡策略
UPDATE \`forward\`
SET \`strategy\` = 'fifo'
WHERE \`strategy\` IS NULL;

-- forward 表：添加 inx 字段（排序索引）
SET @sql = (
  SELECT IF(
    NOT EXISTS (
      SELECT 1
      FROM information_schema.COLUMNS
      WHERE table_schema = DATABASE()
        AND table_name = 'forward'
        AND column_name = 'inx'
    ),
    'ALTER TABLE \`forward\` ADD COLUMN \`inx\` INT(10) DEFAULT 0 COMMENT ''排序索引'';',
    'SELECT 1'
  )
);
PREPARE stmt FROM @sql;
EXECUTE stmt;
DEALLOCATE PREPARE stmt;

-- 为现有数据设置默认排序索引
UPDATE \`forward\`
SET \`inx\` = 0
WHERE \`inx\` IS NULL;

-- tunnel 表：添加 interface_name 字段（如果不存在）
SET @sql = (
  SELECT IF(
    NOT EXISTS (
      SELECT 1
      FROM information_schema.COLUMNS
      WHERE table_schema = DATABASE()
        AND table_name = 'tunnel'
        AND column_name = 'interface_name'
    ),
    'ALTER TABLE \`tunnel\` ADD COLUMN \`interface_name\` VARCHAR(200) CHARACTER SET utf8mb4 COLLATE utf8mb4_general_ci DEFAULT NULL;',
    'SELECT 1'
  )
);
PREPARE stmt FROM @sql;
EXECUTE stmt;
DEALLOCATE PREPARE stmt;

-- forward 表：添加 interface_name 字段（如果不存在）
SET @sql = (
  SELECT IF(
    NOT EXISTS (
      SELECT 1
      FROM information_schema.COLUMNS
      WHERE table_schema = DATABASE()
        AND table_name = 'forward'
        AND column_name = 'interface_name'
    ),
    'ALTER TABLE \`forward\` ADD COLUMN \`interface_name\` VARCHAR(200) CHARACTER SET utf8mb4 COLLATE utf8mb4_general_ci DEFAULT NULL;',
    'SELECT 1'
  )
);
PREPARE stmt FROM @sql;
EXECUTE stmt;
DEALLOCATE PREPARE stmt;

-- 创建 vite_config 表（如果不存在）
CREATE TABLE IF NOT EXISTS \`vite_config\` (
  \`id\` int(10) NOT NULL AUTO_INCREMENT,
  \`name\` varchar(200) NOT NULL,
  \`value\` varchar(200) NOT NULL,
  \`time\` bigint(20) NOT NULL,
  PRIMARY KEY (\`id\`),
  UNIQUE KEY \`unique_name\` (\`name\`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

-- 创建 statistics_flow 表（如果不存在）
CREATE TABLE IF NOT EXISTS \`statistics_flow\` (
  \`id\` bigint(20) NOT NULL AUTO_INCREMENT,
  \`user_id\` int(10) NOT NULL,
  \`flow\` bigint(20) NOT NULL,
  \`total_flow\` bigint(20) NOT NULL,
  \`time\` varchar(100) NOT NULL,
  \`created_time\` bigint(20) NOT NULL,
  PRIMARY KEY (\`id\`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

-- statistics_flow 表：添加 created_time 字段（如果不存在）
SET @sql = (
  SELECT IF(
    NOT EXISTS (
      SELECT 1
      FROM information_schema.COLUMNS
      WHERE table_schema = DATABASE()
        AND table_name = 'statistics_flow'
        AND column_name = 'created_time'
    ),
    'ALTER TABLE \`statistics_flow\` ADD COLUMN \`created_time\` BIGINT(20) NOT NULL DEFAULT 0 COMMENT ''创建时间毫秒时间戳'';',
    'SELECT 1'
  )
);
PREPARE stmt FROM @sql;
EXECUTE stmt;
DEALLOCATE PREPARE stmt;

-- 为现有记录设置当前毫秒时间戳（仅当 created_time 为 0 或 NULL 时）
UPDATE \`statistics_flow\`
SET \`created_time\` = UNIX_TIMESTAMP() * 1000
WHERE \`created_time\` = 0 OR \`created_time\` IS NULL;

EOF

  cat "$SCRIPT_DIR/springboot-backend/src/main/resources/db/upgrade_forward_chain.sql" >> "$migration" || return 1
  if docker exec -i gost-mysql sh -c 'export MYSQL_PWD="$MYSQL_PASSWORD"; exec mysql --default-character-set=utf8mb4 -u"$MYSQL_USER" "$MYSQL_DATABASE"' < "$migration"; then
    rm -f -- "$migration"
  else
    echo "数据库迁移失败，保留原卷和诊断文件 $migration。请检查备份再恢复服务。" >&2
    return 1
  fi

  verify_forward_schema || return 1
}

# Both engines use the same forward mapper. Check the actual column even if
# the migration skipped an existing column with the same name.
verify_forward_schema() {
  local valid
  if ! valid=$(docker exec gost-mysql sh -c 'export MYSQL_PWD="$MYSQL_PASSWORD"; exec mysql -BN -u"$MYSQL_USER" "$MYSQL_DATABASE" -e "$1"' sh \
    "SELECT COUNT(*)=2 FROM information_schema.columns WHERE table_schema=DATABASE() AND is_nullable='YES' AND column_default IS NULL AND (
          (table_name='forward' AND column_name='nft_target_family' AND data_type='tinyint') OR
          (table_name='node' AND column_name='nft_exit_ip' AND data_type='varchar' AND character_maximum_length=45))"); then
    echo "无法核验 forward.nft_target_family 和 node.nft_exit_ip，已停止部署。请检查数据库连接与查询权限后重试。" >&2
    return 1
  fi
  if [[ "$valid" != 1 ]]; then
    echo "forward.nft_target_family 应为 TINYINT，node.nft_exit_ip 应为 VARCHAR(45)，两者均可空且默认 NULL。请检查现有字段与数据，修正后重新部署。" >&2
    return 1
  fi
}

# 只校验仍待首次改密的账户，不写入数据库或本地口令文件。
check_initial_admin_file() {
  local expected supplied='' digest file="$SCRIPT_DIR/.initial-admin-password"
  expected=$(docker exec gost-mysql sh -c 'export MYSQL_PWD="$MYSQL_PASSWORD"; exec mysql -BN -u"$MYSQL_USER" "$MYSQL_DATABASE" -e "$1"' sh \
    "SELECT pwd FROM user WHERE role_id=0 AND pwd LIKE 'init:%'") || return 1
  [[ -n "$expected" ]] || return 0

  # read 遇到 NUL 或读满 66 字节会成功。合法文件应先到 EOF，最多含一个末尾 LF。
  if [[ -f "$file" && -r "$file" ]] && ! LC_ALL=C IFS= read -r -d '' -n 66 supplied < "$file"; then
    supplied=${supplied%$'\n'}
    if [[ "$supplied" =~ ^[0-9a-f]{64}$ ]]; then
      digest=$(printf %s "$supplied" | sha256sum) || return 1
      if [[ "init:${digest%% *}" == "$expected" ]]; then return 0; fi
    fi
  fi

  cat >&2 <<'RECOVERY'
管理员仍待首次改密，但本地临时口令文件缺失或不匹配。请在安装主机恢复匹配的 .initial-admin-password（权限 0600）。
如果只保存了原临时口令，可在含原 .env 的安装目录用 Bash 执行下列命令，按提示输入；面板离线时也可操作。
(
  set -e
  umask 077
  IFS= read -rs -p '请输入原临时口令：' pw
  printf '\n'
  [[ "$pw" =~ ^[a-f0-9]{64}$ ]] || { echo '临时口令格式无效' >&2; exit 1; }
  tmp=$(mktemp ./.initial-admin.XXXXXX)
  trap 'rm -f -- "$tmp"' EXIT
  printf '%s\n' "$pw" > "$tmp"
  mv -fT -- "$tmp" .initial-admin-password
)
保留原 .env 和数据库卷，恢复文件后执行 bash panel_install.sh update 继续。若原面板仍在线，也可用原临时口令登录并完成改密后重试。
RECOVERY
  return 1
}

# 安装功能
initialize_admin() (
  set -e
  umask 077
  local query='export MYSQL_PWD="$MYSQL_PASSWORD"; exec mysql -BN -u"$MYSQL_USER" "$MYSQL_DATABASE"'
  local filter="pwd='!bootstrap'"
  if [[ "${1:-}" == legacy ]]; then filter="(pwd='!bootstrap' OR pwd=MD5('admin_user'))"; fi
  local pending
  pending=$(docker exec gost-mysql sh -c "$query -e \"\$1\"" sh "SELECT COUNT(*) FROM user WHERE role_id=0 AND $filter") || return 1
  local file="$SCRIPT_DIR/.initial-admin-password"
  if [[ "$pending" != 1 ]]; then
    check_initial_admin_file
    return $?
  fi
  local staged
  staged=$(mktemp "$SCRIPT_DIR/.initial-admin.XXXXXX") || return 1
  trap 'rm -f -- "$staged"' EXIT
  openssl rand -hex 32 > "$staged" || return 1
  chmod 600 "$staged" && mv -fT -- "$staged" "$file" || return 1
  local password
  read -r password < "$file"
  [[ "$password" =~ ^[a-f0-9]{64}$ ]] || return 1
  local digest
  digest=$(printf %s "$password" | sha256sum) || return 1
  digest=${digest%% *}
  [[ "$digest" =~ ^[a-f0-9]{64}$ ]] || return 1
  printf "UPDATE user SET pwd='init:%s' WHERE role_id=0 AND $filter;\n" "$digest" | docker exec -i gost-mysql sh -c "$query" >/dev/null || return 1
  echo "管理员临时口令保存在 $file，首次登录后请改密。"
)

install_panel() {
  echo "🚀 开始安装面板..."
  check_docker || return 1
  [[ "$(uname -m)" == x86_64 ]] || { echo "首版面板依赖 MySQL 5.7，仅支持 x86_64；节点另支持 arm64。" >&2; return 1; }
  if [[ -f .env ]] || docker volume inspect mysql_data >/dev/null 2>&1; then
    echo "检测到已有配置或数据库卷，请保留原 .env 并选择更新，避免覆盖数据库凭据。" >&2
    return 1
  fi
  validate_panel_network || return 1
  prepare_local_files install || return 1
  get_config_params || return 1
  [[ -n "$DB_NAME" && -n "$DB_USER" && -n "$DB_PASSWORD" && -n "$JWT_SECRET" ]] || return 1
  umask 077
  local env_stage
  env_stage=$(mktemp "$SCRIPT_DIR/.env-XXXXXX") || return 1
  cat > "$env_stage" <<EOF || { rm -f -- "$env_stage"; return 1; }
DB_NAME=$DB_NAME
DB_USER=$DB_USER
DB_PASSWORD=$DB_PASSWORD
JWT_SECRET=$JWT_SECRET
FRONTEND_PORT=$FRONTEND_PORT
BACKEND_PORT=$BACKEND_PORT
EOF
  mv -- "$env_stage" .env || { rm -f -- "$env_stage"; return 1; }

  prepare_local_images || return 1
  echo "🚀 初始化数据库（优先使用已有 gost.sql）..."
  $DOCKER_CMD up -d --no-build --pull never mysql || return 1
  wait_for_database_initialization || return 1
  migrate_database || return 1
  initialize_admin || return 1
  echo "🚀 数据库迁移完成，启动面板并应用日志限制..."
  $DOCKER_CMD up -d --no-deps --no-build --pull never --force-recreate backend frontend || return 1

  wait_backend_healthy || return 1
  echo "🎉 部署完成"
  echo "🌐 访问地址: http://服务器IP:$FRONTEND_PORT"
  echo "📚 部署说明: https://github.com/Toto0912/flux-chain#readme"
  echo "💡 若使用备份，请使用原账号和密码；新装管理员账号为 admin_user，临时口令仅存于安装目录的 .initial-admin-password。"
  echo "⚠️  默认密码应在首次登录后修改。"


}

wait_backend_healthy() {
  local attempt health restarts initial="" unstable=0 limit="${PANEL_HEALTH_TIMEOUT:-180}"
  [[ "$limit" =~ ^[1-9][0-9]{0,3}$ ]] || { echo "健康超时应为 1 至 9999 秒" >&2; return 1; }
  for ((attempt=0;attempt<limit;attempt++)); do
    health=$(docker inspect -f '{{if eq .State.Status "running"}}{{.State.Health.Status}}{{else}}{{.State.Status}}{{end}}' springboot-backend) || return 1
    restarts=$(docker inspect -f '{{.RestartCount}}' springboot-backend) || return 1
    [[ "$initial" != "" ]] || initial=$restarts
    case "$health" in
      healthy) return 0 ;;
      unhealthy|dead) echo "后端状态 $health" >&2; return 1 ;;
      exited) unstable=$((unstable+1)) ;;
      *) unstable=0 ;;
    esac
    if (( unstable >= 5 )) || { [[ "$restarts" =~ ^[0-9]+$ && "$initial" =~ ^[0-9]+$ ]] && (( restarts-initial >= 3 )); }; then
      echo "后端持续重启或退出，状态 $health，重启计数 $restarts" >&2; return 1
    fi
    sleep 1
  done
  echo "后端健康检查超时" >&2; return 1
}

# 更新功能
update_panel() {
  echo "🔄 开始更新面板..."
  check_docker || return 1

  [[ -s .env ]] || { echo "更新需要原部署目录的 .env；请勿重新生成数据库凭据。" >&2; return 1; }
  validate_panel_network || return 1
  prepare_local_files update || return 1
  prepare_local_images || return 1
  $DOCKER_CMD up -d --no-recreate --no-build --pull never mysql || return 1
  wait_for_database_initialization || return 1
  check_initial_admin_file || return 1
  $DOCKER_CMD stop backend || return 1
  export_migration_sql || { echo "备份失败，后端保持停止。" >&2; return 1; }
  migrate_database || {
    echo "新版服务尚未替换，旧后端已停止。请保留原卷与本次 SQL 备份，修正数据库后重新执行 update。回退前请核对备份与原版本。" >&2
    return 1
  }
  initialize_admin || return 1
  $DOCKER_CMD up -d --no-deps --no-build --pull never --force-recreate backend frontend || return 1
  wait_backend_healthy || return 1
  echo "✅ 更新完成"
  case "${PANEL_CLEANUP_OLD_IMAGES:-}" in
    1|true|yes)
      cleanup_old_images || echo "⚠️ 旧版镜像清理失败，面板已更新完成，请稍后排查 Docker 状态。" >&2
      ;;
    0|false|no)
      ;;
    *)
      if [[ -t 0 ]]; then
        local cleanup_confirm=""
        read -r -p "是否顺便清理旧版 FluxChain 镜像以释放磁盘空间？(y/N): " cleanup_confirm || true
        if [[ "$cleanup_confirm" == "y" || "$cleanup_confirm" == "Y" ]]; then
          cleanup_old_images || echo "⚠️ 旧版镜像清理失败，面板已更新完成，请稍后排查 Docker 状态。" >&2
        fi
      else
        echo "💡 如需清理旧版镜像，可执行：sudo bash panel_install.sh cleanup"
      fi
      ;;
  esac
}

backup_failure_reason() {
  local diag="$1" state
  if grep -Eiq 'no space left|disk quota exceeded|errno:?[[:space:]]+(28|122)([^0-9]|$)' "$diag"; then
    echo "备份写入失败，请检查可用空间和磁盘配额。" >&2
  elif grep -Eq '^mysqldump:' "$diag"; then
    echo "数据库客户端导出失败，请检查数据库状态和授权。" >&2
  elif [[ ! -s "$diag" ]]; then
    echo "备份未产生诊断信息，请检查可用空间、磁盘配额和数据库容器。" >&2
  else
    state=$(docker inspect -f '{{.State.Status}}' gost-mysql 2>/dev/null) || state=unknown
    case "$state" in exited|dead|paused) echo "数据库容器未运行。" >&2;;
      *) echo "Docker 执行备份命令失败，请检查容器状态。" >&2;;
    esac
  fi
}

# 导出数据库备份
export_migration_sql() (
  umask 077
  local tmp diag final
  tmp=$(mktemp "$SCRIPT_DIR/.database_backup_$(date +%Y%m%d_%H%M%S)_XXXXXXXX") || return 1
  diag=$(mktemp) || { rm -f -- "$tmp"; echo "无法建立备份诊断文件，请检查临时目录和空间。" >&2; return 1; }
  trap 'rm -f -- "$tmp" "$diag"' EXIT
  trap 'exit 1' INT TERM HUP
  if ! docker exec gost-mysql sh -c 'export MYSQL_PWD="$MYSQL_PASSWORD"; exec mysqldump --default-character-set=utf8mb4 --no-tablespaces --single-transaction --routines --triggers -u"$MYSQL_USER" "$MYSQL_DATABASE"' > "$tmp" 2>"$diag"; then
    if ! grep -Eq '^mysqldump: (Got error: (1044|1045|1142|1227|1370):|Error (1044|1045|1142|1227|1370):|.*[(](1044|1045|1142|1227|1370)[)]([[:space:]]|$))' "$diag"; then
      backup_failure_reason "$diag"; return 1
    fi
    docker exec gost-mysql sh -c 'export MYSQL_PWD="$MYSQL_ROOT_PASSWORD"; exec mysqldump --default-character-set=utf8mb4 --no-tablespaces --single-transaction --routines --triggers -uroot "$MYSQL_DATABASE"' > "$tmp" 2>"$diag" || { echo "数据库管理员备份失败。" >&2; backup_failure_reason "$diag"; return 1; }
  fi
  [[ -s "$tmp" ]] && grep -q '^-- Dump completed' "$tmp" || { echo "导出文件不完整" >&2; return 1; }
  final="$SCRIPT_DIR/${tmp##*/.}.sql"
  ln -- "$tmp" "$final" || return 1
  echo "数据库备份已保存于 $final"
)

# 仅当候选标签为标准语义版本（可带 v 前缀）且严格低于当前版本时返回 0；
# 更高版本（如 1.1.9）与非版本标签（如 latest/dev）一律返回 1（不删除）。
is_older_version() {
  local candidate="${1#v}" current="${2#v}"
  local re='^([0-9]+)\.([0-9]+)\.([0-9]+)(-([0-9A-Za-z.-]+))?$'
  local c_maj c_min c_pat c_pre cur_maj cur_min cur_pat cur_pre
  [[ "$candidate" =~ $re ]] || return 1
  c_maj=$((10#${BASH_REMATCH[1]}))
  c_min=$((10#${BASH_REMATCH[2]}))
  c_pat=$((10#${BASH_REMATCH[3]}))
  c_pre="${BASH_REMATCH[5]}"
  [[ "$current" =~ $re ]] || return 1
  cur_maj=$((10#${BASH_REMATCH[1]}))
  cur_min=$((10#${BASH_REMATCH[2]}))
  cur_pat=$((10#${BASH_REMATCH[3]}))
  cur_pre="${BASH_REMATCH[5]}"

  if ((c_maj != cur_maj)); then
    ((c_maj < cur_maj))
    return
  fi
  if ((c_min != cur_min)); then
    ((c_min < cur_min))
    return
  fi
  if ((c_pat != cur_pat)); then
    ((c_pat < cur_pat))
    return
  fi
  # 同主次修订号时，仅将预发布版视为低于正式版
  [[ -n "$c_pre" && -z "$cur_pre" ]]
}

# 清理未在使用的旧版 FluxChain 镜像（保留当前版本、更高版本、非版本标签、正在使用镜像及数据卷）
cleanup_old_images() {
  echo "🧹 检查可清理的旧版 FluxChain 镜像..."
  local container_ids="" images_output="" dangling_output=""
  local cid img_id repo tag active_image_ids="" targets=() seen_targets="" target removed=0

  if ! container_ids=$(docker ps -a -q 2>/dev/null); then
    echo "❌ 查询 Docker 容器列表失败，已中止镜像清理" >&2
    return 1
  fi
  while IFS= read -r cid; do
    [[ -n "$cid" ]] || continue
    if ! img_id=$(docker inspect --format '{{.Image}}' "$cid" 2>/dev/null) || [[ -z "$img_id" ]]; then
      echo "❌ 查询容器 $cid 关联镜像失败，已中止镜像清理" >&2
      return 1
    fi
    active_image_ids+="$img_id"$'\n'
  done <<< "$container_ids"

  if ! images_output=$(docker images --no-trunc --format '{{.Repository}}	{{.Tag}}	{{.ID}}' 2>/dev/null); then
    echo "❌ 查询 Docker 镜像列表失败，已中止镜像清理" >&2
    return 1
  fi
  while IFS=$'\t' read -r repo tag img_id; do
    [[ -n "$img_id" ]] || continue
    if [[ $'\n'"$active_image_ids" == *$'\n'"$img_id"$'\n'* ]]; then
      continue
    fi
    case "$repo" in
      ghcr.io/toto0912/flux-chain-backend|ghcr.io/toto0912/flux-chain-frontend)
        if [[ "$tag" == "<none>" ]]; then
          target="$img_id"
        elif is_older_version "$tag" "$RELEASE_VERSION"; then
          target="$repo:$tag"
        else
          continue
        fi
        if [[ "$seen_targets" != *"$target"$'\n'* ]]; then
          targets+=("$target")
          seen_targets+="$target"$'\n'
        fi
        ;;
    esac
  done <<< "$images_output"

  if ! dangling_output=$(docker images -f "dangling=true" -f "label=org.opencontainers.image.source=https://github.com/Toto0912/flux-chain" --no-trunc -q 2>/dev/null); then
    echo "❌ 查询悬空 FluxChain 镜像失败，已中止镜像清理" >&2
    return 1
  fi
  while IFS= read -r img_id; do
    [[ -n "$img_id" ]] || continue
    if [[ $'\n'"$active_image_ids" == *$'\n'"$img_id"$'\n'* ]]; then
      continue
    fi
    if [[ "$seen_targets" != *"$img_id"$'\n'* ]]; then
      targets+=("$img_id")
      seen_targets+="$img_id"$'\n'
    fi
  done <<< "$dangling_output"

  if ((${#targets[@]} == 0)); then
    echo "✅ 未发现需要清理的旧版 FluxChain 镜像"
    return 0
  fi

  for target in "${targets[@]}"; do
    if docker rmi "$target" >/dev/null 2>&1; then
      echo "🗑️ 已清理旧镜像：$target"
      removed=$((removed + 1))
    else
      echo "⚠️ 跳过无法删除的镜像：$target"
    fi
  done
  echo "✅ 镜像清理完成，共清理 $removed 个旧版 FluxChain 镜像"
}

# 卸载功能
uninstall_panel() {
  echo "🗑️ 开始卸载面板..."
  check_docker || return 1

  read -p "确认卸载面板吗？此操作将停止并删除所有容器和数据 (y/N): " confirm
  if [[ "$confirm" != "y" && "$confirm" != "Y" ]]; then
    echo "❌ 取消卸载"
    return 0
  fi

  [[ -f docker-compose.yml ]] || prepare_local_files uninstall || return 1
  echo "🛑 停止并删除容器、镜像、卷..."
  $DOCKER_CMD down --rmi all --volumes --remove-orphans || return 1
  echo "🧹 删除配置文件..."
  rm -f docker-compose.yml .env
  echo "✅ 卸载完成"
}

# 主逻辑
main() {

  # 显示交互式菜单
  while true; do
    show_menu
    read -p "请输入选项 (1-6): " choice

    case $choice in
      1)
        install_panel
        exit 0
        ;;
      2)
        update_panel
        exit 0
        ;;
      3)
        uninstall_panel
        exit 0
        ;;
      4)
        check_docker && export_migration_sql
        exit $?
        ;;
      5)
        check_docker
        cleanup_old_images
        exit 0
        ;;
      6)
        echo "👋 退出脚本"
        exit 0
        ;;
      *)
        echo "❌ 无效选项，请输入 1-6"
        echo ""
        ;;
    esac
  done
}

# 支持交互菜单和显式操作；source 时不自动执行。
if [[ "${BASH_SOURCE[0]}" == "$0" ]]; then
  case "${1:-}" in
    init-admin) check_docker && initialize_admin legacy ;;
    install) install_panel ;;
    update) update_panel ;;
    backup) check_docker && export_migration_sql ;;
    cleanup|clean-images) check_docker; cleanup_old_images ;;
    uninstall) uninstall_panel ;;
    "") main ;;
    *) echo "用法: bash panel_install.sh [install|update|init-admin|backup|cleanup|uninstall]" >&2; exit 1 ;;
  esac
fi
