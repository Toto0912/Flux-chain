# FluxChain v1.2.4

FluxChain 是一个支持普通端口转发、隧道转发和多跳转发链的管理面板。**从 v1.2.3 起，普通端口转发和原生 UDP 转发链可以选用 Linux nftables 内核转发。** GOST 仍是默认引擎，升级后已有规则继续按原配置运行。

| 转发场景 | 可选引擎 | 业务流量如何转发 |
| --- | --- | --- |
| 普通端口转发 | GOST、nftables | 同一入口端口支持 TCP 和 UDP |
| 原生 UDP 转发链 | GOST、全链路 nftables | UDP 逐跳转发，配套 TCP 业务同步选路 |
| 隧道转发 | GOST | 通过隧道连接入口与出口 |
| 节点间使用 TCP、TLS 或 QUIC 的转发链 | GOST | 按选定的节点间协议传输 |

使用 nftables 时，Linux 内核按规则转发业务报文，FluxChain 节点程序负责规则下发、探测、计量和续租。**仍需安装并运行本项目的节点程序。** 需要节点间加密时，可使用 GOST 的 TLS 或 QUIC 转发链。

[安装面板](#安装面板) · [更新已有面板](#更新已有面板) · [安装与更新节点](#安装与更新节点) · [启用 nftables 转发](#启用-nftables-转发) · [离线部署](#离线部署)

## 安装面板

支持 x86_64 Linux，使用 MySQL 5.7。请先安装 Docker Engine、Docker Compose v2、curl、tar 和 sha256sum。低内存 VPS 请启用 swap 并设置开机自动挂载。

如需导入原项目数据库，请在安装前将备份命名为 `gost.sql`，放到当前目录。**仅全新安装时导入。**

```bash
curl -fL --retry 2 https://raw.githubusercontent.com/Toto0912/flux-chain/v1.2.4/panel_install.sh -o panel_install.sh && sudo bash panel_install.sh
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
sudo bash panel_install.sh backup && curl -fL --retry 2 https://raw.githubusercontent.com/Toto0912/flux-chain/v1.2.4/panel_install.sh -o panel_install.sh && sudo bash panel_install.sh update
```

使用匹配版本的 `panel_install.sh update` 时，脚本会先执行数据库迁移。手工执行 `docker compose pull` 和 `docker compose up -d` 不会迁移数据库，后端启动也不会自动执行 SQL。手工部署请先备份，停止旧后端，使用目标版本安装脚本完成升级。请勿用已发布的旧脚本迁移自行构建的新代码。

**已安装早期 v1.2.4** 的用户请用上面的命令再次更新面板，安装脚本会为节点表补上 `nft_local_ip` 字段。已运行 v1.2.4 的节点无需重装。受公网映射影响的旧转发链请在更新后暂停，复检节点并确认本机 IP，再重新启用以生成新规则。操作会中断该链的已有连接。

**从 v1.2.3 或更早版本升级** 时，安装脚本还会为端口预留表新增资源索引。请先备份数据库和节点状态，在维护窗口内先更新面板，再逐台升级所有 nftables 节点。使用自定义反向代理时，请确认 `/flow/usage-v2` 能转发到后端。节点的 `.nft-state.key` 用于保护含探测密钥的本地状态，恢复时需要保留与状态文件匹配的密钥，请单独安全保管。升级期间请暂停新增或修改 nftables 规则，节点全部重连并通过环境检测后再进行下发。

更新后请重新登录。可通过菜单选项 5 或 `sudo bash panel_install.sh cleanup` 清理未使用的旧版 FluxChain 镜像。

## 安装与更新节点

先更新面板，再逐台更新节点。启用 nftables 普通转发前，请升级入口节点。启用全链路 nftables 前，请升级入口和每一跳的全部候选节点，包括当前未选中的中转和出口。节点更新会重启本机服务并中断现有连接，请安排维护时间。

如果 GOST 转发链中有在线节点不支持分段探测，面板会沿用完整路径探测。节点升级并重连后，分段探测自动恢复，无需重建转发链。

轮询和随机链由出口上报最近一次业务连接选中的目标。旧出口或尚无业务连接时，面板显示“暂无业务目标记录”。

在「节点监控」添加服务器，点击「安装」复制命令，以 root 执行。节点支持 amd64、arm64，需要 systemd。面板「网站配置」支持填写 `https://域名`（反向代理自动使用 `wss://` 与 `https://`，默认通过 `X-Node-Secret` 请求头鉴权）。

在线安装时，将命令中的地址替换为面板后端地址或 `https://域名`，并填入节点密钥。

```bash
curl -fL --retry 2 https://github.com/Toto0912/flux-chain/releases/download/v1.2.4/install.sh -o install.sh && sudo bash ./install.sh -a '面板地址:6365' -s '节点密钥'
```

下载较慢时，将同版本 `install.sh` 和 `gost-linux-amd64` 上传至节点同一目录，进入该目录执行。ARM64 改用 `gost-linux-arm64`。

```bash
sudo bash ./install.sh -b ./gost-linux-amd64 -a '面板地址:6365' -s '节点密钥'
```

节点更新包含备份与健康检查，启动失败或异常重启会自动回滚旧版。在线更新与离线更新任选一种。

```bash
# 在线更新前移开脚本同目录中的旧二进制文件
curl -fL --retry 2 https://github.com/Toto0912/flux-chain/releases/download/v1.2.4/install.sh -o install.sh && sudo bash ./install.sh -u
# 离线更新前上传同版本脚本和新程序
sudo bash ./install.sh -u -b ./gost-linux-amd64
```

## 启用 nftables 转发

### 1. 检查节点环境

节点需要 Linux 内核支持 nftables、NAT 和连接跟踪（conntrack），节点进程需要 `CAP_NET_ADMIN`。按所用地址族确认节点已经开启 IPv4 或 IPv6 转发，并检查宿主机防火墙是否允许相应的转发流量。

在「节点监控」编辑已上线的节点，点击「受控环境复检」。确认所需的 IPv4 或 IPv6 显示就绪，开启「允许 nftables 转发」并保存。此开关默认关闭。若复检提示权限、内核能力或规则冲突，请先按提示处理。

#### 云服务器公网映射

转发链中，节点编辑页的「服务器IP」填写其他节点能访问的转发 IP。公网 IP 由云厂商映射时，请保留这个公网地址。面板会分别处理节点间连接和本机监听。

- 转发 IP 已配置在本机网卡上时，直接使用该地址。公网 IPv4 映射到唯一的本机内网 IPv4 时，「转发链本机 IP」选「自动匹配」即可。
- 网卡有多个候选地址（包括 Docker 网桥）时，请先暂停相关 nftables 转发链，复检节点，在节点编辑页选择云平台映射的本机地址，保存后重新启用。不要选择无关网桥。指定的地址不再属于本机时，预检会提示重新选择。
- 中转和出口仍只接受配置的上游来源。请确认云端映射保留转发端口，且下一跳实际看到的源 IP 与上游转发 IP 一致。若出站经过其他 NAT 网关，需要先核对云端路由和映射。该选项不改变普通转发、GOST 或业务目标。

### 2. 核对计量与兼容性

- **使用权限**　节点开启 nftables 并通过环境检测后，持有该普通端口转发隧道有效授权的用户即可选择 nftables，无需单独授权。已有授权同样适用，现有规则不会自动切换引擎。
- **流量计量**　nftables 统计入口 IP 报文字节，包含协议头。GOST 统计应用层读写字节，相同业务的两种流量读数可能不同。转发链只统计入口流量。
- **功能限制**　需要指定出站网卡或使用绑定了限速规则的隧道授权时，请使用 GOST。
- **协议屏蔽**　管理员可在节点编辑页开关 HTTP、TLS、SOCKS。GOST 沿用原有识别逻辑。nftables 支持普通端口转发和转发链经过该节点的受管 TCP 流量。只检查新连接原方向的首个非空 TCP 数据段，UDP、QUIC 和探测端口不参与。特征跨段时可能漏判，相同前缀可能误拦其他二进制流量。TCP 建连成功不代表应用数据已经通过。
- **切换和核实**　先升级面板，再逐台升级节点。请同步面板与节点的系统时间，时差超过 60 秒时节点会拒绝 nftables 和协议设置命令。建议通过 WSS 连接。Linux 节点若已有 `.nft-state.key`，请保留原密钥并确保仅属主可读写（权限 `0600`）。已启用 nftables 的节点重连后会尝试自动复检，仍显示“待复检”时请手动执行受控环境检测。仅使用已通过对应 IPv4 / IPv6 检测的节点。原功能在三项全关时可继续使用。保存后用新连接验证，已放行的长连接保持，已拒绝的连接需重连。出现“协议待核对”时先检查节点在线状态和环境，按面板值重新保存。不能恢复时可暂停或迁回 GOST。
- **环境和降级**　组合使用需要内核支持 TCP 载荷定位和连接跟踪标签，并为 FluxChain 独占保留 ct label 的第 125～127 位（从 0 起算）。避免其他规则争用标记或启用绕过过滤的流量卸载。降级前先迁回 GOST 或停用并清退所有受管转发，确认协议链已移除，再替换节点程序。仅关闭开关会保留旧连接的拒绝状态。
- **探测与选路**　多目标转发链采用「最低延迟」时，请选择 TCP 建连或 UDP 回显。回显使用独立探测端口，切换后还应从入口测试实际业务端口。

### 3. 选择转发引擎

| 在哪里配置 | 操作 |
| --- | --- |
| 转发管理 | 创建或编辑规则，选择类型为「端口转发」的隧道，再将「转发引擎」设为「nftables（Linux 内核转发）」 |
| 转发链 | 将「节点间链路协议」设为「UDP（不额外加密）」，再选择「全链路 nftables（Linux 内核转发）」 |

保存前查看预检结果。节点转发地址和目标请使用同一地址族的 IP，IPv6 目标写作 `[IPv6地址]:端口`。同一条链的入口、中转、出口和全部候选都要通过预检，当前不支持在一条链里混用两种引擎。

**2×2 转发链的端口示例**　一个入口、两个中转、两个出口和一个业务目标可以组成四条候选路径。每台中转都需要为通往 C 和 D 的两条路径各预留一组端口。

| 节点 | 业务端口 | 探测端口 |
| --- | ---: | ---: |
| 入口 E | 1 | 0 |
| 中转 A、B | 每台 2 | 每台 2 |
| 出口 C、D | 每台 1 | 每台 1 |
| **五台合计** | **7** | **6** |

端口按节点分别计算，配套 TCP 和 UDP 共用同一个业务端口号。多目标「最低延迟」会为不同目标分配独立业务端口，请以预检显示的数量为准。

### 4. 确认生效与迁回

切换引擎可能中断现有连接，建议先用一条规则验证。保存后在规则卡片查看实际引擎，点击「引擎进度」核对各节点的执行结果。显示「待核实」时，请等待面板核对节点回执，避免重复提交。

| 面板提示 | 建议处理 |
| --- | --- |
| 租约待核实 | 检查节点连接和「引擎进度」，确认当前版本的转发资源是否完整 |
| 租约已过期 | 检查节点在线状态、计量上报及配额。问题解决后，暂停再启用受影响的规则，并验证业务收发。拓扑中的上次确认路径仅供参考 |

面板会定期续租。普通转发的单次租约最长 30 秒，转发链最长 120 秒。面板长时间离线或计量异常持续阻止续租时，租约到期会停止相应转发。重建节点时请保留原节点身份、`nft-state.json` 及其备份和日志文件。使用默认安装脚本时，这些文件位于 `/etc/gost/`。

如需迁回，可编辑规则选择 GOST。管理员关闭节点的「允许 nftables 转发」前，面板会列出受影响的普通规则和转发链数量。确认保存后，受影响的转发链会**整条迁回 GOST**，请预留维护时间。

## GOST 的 UDP 转发设置

以下空闲检查和接收缓冲设置仅适用于 GOST 的 UDP 业务监听端口。nftables 使用内核连接跟踪维护转发状态。

从 v1.2.2 起，面板为普通 UDP 端口转发下发 60 秒的空闲检查周期，与原生 UDP 转发链一致。实际回收时间取决于检查时点。已有普通 UDP 转发规则如需马上应用新周期，请在更新面板后重新保存对应规则。

### 节点 UDP 接收缓冲

Linux 节点默认给普通 UDP 端口转发和原生 UDP 转发链的每个业务监听端口申请 256 KiB 接收缓冲（`SO_RCVBUF`）。入口、中继、出口分别生效。隧道、QUIC、探测端口和单包读取大小保持原配置。接收缓冲只需更新相关节点即可生效，无需重新下发规则。

Linux 通常将 256 KiB 的申请值读回为 512 KiB。节点保留已经足够大的缓冲。若 `net.core.rmem_max` 小于 262144 字节、无法核实限额或设置失败，节点保留系统默认值并记录告警。程序不改系统内核参数。

如需恢复系统默认值，用 `sudo systemctl edit gost` 为节点服务添加以下配置，并在合适的维护时间执行 `sudo systemctl restart gost`。重启会中断现有连接。

```ini
[Service]
Environment="FLUXCHAIN_UDP_RCVBUF_KIB=0"
```

移除该环境变量或设为 `256` 后重启即可重新启用。其他非空值会触发告警并使用系统默认值。

## 源码构建

下载完整源码，在仓库根目录执行。构建需联网，已有部署将 `install` 改为 `update`。

```bash
sudo env PANEL_IMAGE_MODE=build bash panel_install.sh install
```

编译节点需要 Go 1.23.4+ 或 Docker，输出至 `artifacts/`。

```bash
bash build_node.sh amd64 && bash build_node.sh arm64
```

## 离线部署

从 [v1.2.4 Release](https://github.com/Toto0912/flux-chain/releases/tag/v1.2.4) 下载 `fluxchain-offline-amd64-v1.2.4.tar.gz` 和 `SHA256SUMS`，上传至服务器当前目录。预装 Docker 和 Compose 后执行以下命令。

```bash
awk '$2 == "fluxchain-offline-amd64-v1.2.4.tar.gz"' SHA256SUMS | sha256sum -c - && tar -xzf fluxchain-offline-amd64-v1.2.4.tar.gz && sudo env PANEL_IMAGE_MODE=load bash panel_install.sh install
```

离线包包含面板、MySQL 镜像及部署资源，不包含 Docker/Compose。已有部署请保留 `.env`，将 `install` 改为 `update`。

基于 [Flux Panel v1.4.3](https://github.com/bqlpfy/flux-panel) 二次开发。保留 [Apache 2.0](LICENSE)、前端 [MIT 许可证](vite-frontend/LICENSE)、字体 [SIL OFL 1.1](springboot-backend/src/main/resources/fonts/OFL.txt) 及各依赖、素材的原有署名与许可。

## 功能演示

原生 UDP 和 QUIC 转发链可以选用「UDP STUN 到 Google」。系统测量到 `stun.l.google.com:19302/udp` 的往返时间并据此选路，业务仍发送至配置的目标。启用前请更新入口和所有候选节点程序，并为探测中继预留可用 UDP 端口。

普通转发支持 TCP 和 UDP 诊断。配置多个目标时，可启用目标健康检查，并用「最低延迟」策略自动切换目标。普通转发和转发链均可选用「UDP 回显」，支持自定义回显端口（默认 `19302/udp`）与 HMAC 密钥鉴权，并可从面板复制一键安装与卸载命令。使用新探测方式前请升级参与探测的节点。

### 转发链

转发链自动使用[分段探测](docs/分段探测使用说明.md)筛选候选路径，切换前进行整链验证。GOST 链可兼容只支持完整路径探测的旧节点。全链路 nftables 需要所有参与节点具备相应能力。

![转发链列表中最低延迟与主备策略的当前路径、延迟和入口流量](docs/images/forward-chain-list.jpg)

### 延迟拓扑

点击当前路径下方的「延迟拓扑」，可同时查看各目标的延迟。绿色连线标出已确认路径，顶部可对比分段估算与整链实测。

![双目标延迟拓扑，已确认路径经东京 A2 和西雅图 B2 到达 west](docs/images/forward-chain-topology.jpg)

选中「西雅图 B2」后，浅蓝色连线标出相邻区段。上一跳显示各节点到 B2 的延迟，下一跳显示 B2 到各节点的延迟。

![三跳转发链中，西雅图 B2 与上一跳和下一跳各三个节点之间的延迟](docs/images/forward-chain-focus.jpg)
