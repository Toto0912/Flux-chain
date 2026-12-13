# FluxChain v1.2.1

## 安装面板

支持 x86_64 Linux，使用 MySQL 5.7。请先安装 Docker Engine、Docker Compose v2、curl、tar 和 sha256sum。低内存 VPS 请启用 swap 并设置开机自动挂载。

如需导入原项目数据库，请在安装前将备份命名为 `gost.sql`，放到当前目录。**仅全新安装时导入。**

```bash
curl -fL --retry 2 https://raw.githubusercontent.com/Toto0912/flux-chain/main/panel_install.sh -o panel_install.sh && sudo bash panel_install.sh
```

- **默认端口**　前端 `6366`，后端 `6365`，安装时可修改。
- **首次登录**　使用 `admin_user` 和安装目录下 `.initial-admin-password` 中的临时密码登录，按提示修改登录信息。
- **从备份恢复**　使用原管理员账号和密码登录。

<details>
<summary>旧版默认密码与临时密码恢复</summary>

仍使用旧版默认密码时，在安装主机运行 `bash panel_install.sh init-admin` 获取临时密码。

首次改密前迁移面板，请一并保存数据库和对应的 `.initial-admin-password`（权限 `0600`）。仅凭数据库无法还原临时密码。

若文件丢失但仍记得临时密码，面板在线时可直接登录改密。面板离线时，保留原 `.env` 和数据库卷，在原安装目录运行 `bash panel_install.sh update`，按提示输入原临时密码恢复文件。

</details>

## 更新已有面板

在**原安装目录**执行以下命令，先备份再更新。请保留 `.env` 和数据库卷。

```bash
sudo bash panel_install.sh backup && curl -fL --retry 2 https://raw.githubusercontent.com/Toto0912/flux-chain/main/panel_install.sh -o panel_install.sh && sudo bash panel_install.sh update
```

更新后请重新登录。可按提示或通过菜单选项 5 清理未使用的旧版 FluxChain 镜像，也可运行 `sudo bash panel_install.sh cleanup`。

## 安装与更新节点

先更新面板，再逐台更新入口和各跳候选节点。在线节点不支持分段探测时，面板会沿用完整路径探测。节点升级并重连后，分段探测自动恢复，无需重建转发链或手动执行 SQL。节点更新会重启本机服务，请在合适的维护时间执行。

轮询和随机链由出口上报最近一次业务连接选中的目标。旧出口或尚无业务连接时，面板显示“暂无业务目标记录”。

在“节点监控”添加服务器，点击“安装”复制命令，以 root 执行。节点支持 amd64、arm64，需 systemd；必须使用本项目定制节点。面板“网站配置”支持填写 `https://域名`（反向代理自动使用 `wss://` 与 `https://`，默认通过 `X-Node-Secret` 请求头鉴权）。

在线安装（替换面板后端地址或 `https://域名` 与节点密钥）：

```bash
curl -fL --retry 2 https://github.com/Toto0912/flux-chain/releases/download/v1.2.1/install.sh -o install.sh && sudo bash ./install.sh -a '面板地址:6365' -s '节点密钥'
```

中国大陆服务器下载较慢时，将同版本 `install.sh` 和 `gost-linux-amd64` 上传至节点同一目录，进入该目录执行；ARM64 改用 `gost-linux-arm64`：

```bash
sudo bash ./install.sh -b ./gost-linux-amd64 -a '面板地址:6365' -s '节点密钥'
```

更新节点（内置更新前备份与健康检查，启动失败或异常重启会自动回滚旧版）：

```bash
# 在线更新：移开脚本同目录中的旧二进制文件
curl -fL --retry 2 https://github.com/Toto0912/flux-chain/releases/download/v1.2.1/install.sh -o install.sh && sudo bash ./install.sh -u
# 离线更新：上传同版本脚本和新程序后执行
sudo bash ./install.sh -u -b ./gost-linux-amd64
```

## 源码构建

下载完整源码，在仓库根目录执行；构建需联网，已有部署将 `install` 改为 `update`：

```bash
sudo env PANEL_IMAGE_MODE=build bash panel_install.sh install
```

编译节点（需 Go 1.23.4+ 或 Docker，输出至 `artifacts/`）：

```bash
bash build_node.sh amd64 && bash build_node.sh arm64
```

## 离线部署

从 [v1.2.1 Release](https://github.com/Toto0912/flux-chain/releases/tag/v1.2.1) 下载 `fluxchain-offline-amd64-v1.2.1.tar.gz` 和 `SHA256SUMS`，上传至服务器当前目录。预装 Docker 和 Compose 后执行：

```bash
awk '$2 == "fluxchain-offline-amd64-v1.2.1.tar.gz"' SHA256SUMS | sha256sum -c - && tar -xzf fluxchain-offline-amd64-v1.2.1.tar.gz && sudo env PANEL_IMAGE_MODE=load bash panel_install.sh install
```

离线包包含面板、MySQL 镜像及部署资源，不包含 Docker/Compose。已有部署请保留 `.env`，将 `install` 改为 `update`。

基于 [Flux Panel v1.4.3](https://github.com/bqlpfy/flux-panel) 二次开发。保留 [Apache 2.0](LICENSE)、前端 [MIT 许可证](vite-frontend/LICENSE)、字体 [SIL OFL 1.1](springboot-backend/src/main/resources/fonts/OFL.txt) 及各依赖、素材的原有署名与许可。

## 功能演示

原生 UDP 和 QUIC 转发链可以选用「UDP STUN 到 Google」。系统测量到 `stun.l.google.com:19302/udp` 的往返时间并据此选路，业务仍发送至配置的目标。启用前请更新入口和所有候选节点程序，并为探测中继预留可用 UDP 端口。

普通转发支持 TCP 和 UDP 诊断。配置多个目标时，可启用目标健康检查，并用「最低延迟」策略自动切换目标。普通转发和转发链均可选用「UDP 回显」，支持自定义回显端口（默认 `19302/udp`）与 HMAC 密钥鉴权，并可从面板复制一键安装与卸载命令。使用新探测方式前请升级参与探测的节点。

### 转发链

转发链自动使用[分段探测](docs/分段探测使用说明.md)筛选候选路径，切换前进行整链验证。旧节点缺少所需能力时自动回退，升级后自动恢复。

![转发链列表中最低延迟与主备策略的当前路径、延迟和入口流量](docs/images/forward-chain-list.jpg)

### 延迟拓扑

点击当前路径下方的「延迟拓扑」，可同时查看各目标的延迟。绿色连线标出已确认路径，顶部可对比分段估算与整链实测。

![双目标延迟拓扑，已确认路径经东京 A2 和西雅图 B2 到达 west](docs/images/forward-chain-topology.jpg)

选中「西雅图 B2」后，浅蓝色连线标出相邻区段。上一跳显示各节点到 B2 的延迟，下一跳显示 B2 到各节点的延迟。

![三跳转发链中，西雅图 B2 与上一跳和下一跳各三个节点之间的延迟](docs/images/forward-chain-focus.jpg)
