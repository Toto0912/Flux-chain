# 面板编辑接口

网页用户更新面板前后端后，请先刷新已打开的管理页。以下说明供直接调用 `/api/v1/` 的脚本使用。所有示例均使用 POST 和 JSON，省略 API 前缀。

## 只改自己编辑的字段

打开编辑框时保存记录标识、各字段原值和对应版本。只对比允许编辑的字段，提交时把真正改过的值放进 `changes`，把对应的原值放进 `original`。没改、改回原值的字段都省略。没有修改时跳过保存。不要在后台刷新列表后替换草稿原值。

例如，管理员先将限速从 12 改为 18，另一个窗口只改名称。后者向 `speed-limit/update` 发送以下请求，保留最新的 18。

```json
{"id": 7, "original": {"name": "普通"}, "changes": {"name": "游戏"}}
```

同一字段如果已经被别人改成第三个值，服务端返回业务码 `409`，本次修改不生效。请保存草稿、重新读取并核对冲突后再提交。已经等于目标值的普通字段不会重复下发。带配置版本或预览要求的操作仍需通过对应的校验。网络超时后先核实结果。

清空值要按字段类型显式提交。例如清除授权限速用 `null`，取消自动重置用 `0`，关闭节点 nftables 用 `false`，DNS 间隔恢复默认值用空字符串。候选节点、频道和目标健康检查等有内部约束的结构，修改时将整个字段一起比较、一起提交。不要附带列表的运行状态、统计数据、计量值或密钥。

## 用户与隧道授权

| 接口 | 请求示例 |
| --- | --- |
| `user/update` | `{"id":42,"changes":{"num":12},"original":{"num":8}}` |
| `tunnel/user/update` | `{"id":85,"expectedUserId":42,"changes":{"num":12},"original":{"num":8}}` |

授权编辑、撤销（`tunnel/user/remove`）、重试限速（`tunnel/user/retry-speed`）和清零授权（`user/reset`，`type=2`）都要携带原授权 ID 和所选用户的 `expectedUserId`。撤销后重新分配的授权需要重新选择。分配授权使用 `userId`。清零账号流量使用 `{"type":1,"id":42}`。清零只接受数字 1 或 2。

管理员重设密码时，在 `changes.pwd` 提交新密码，使用列表中的 `updatedTime` 作为 `original.updatedTime`。本人改密调用 `user/updatePassword`，提交当前密码、新密码和确认密码。只有首次设置或主动改名才提交 `newUsername`。

## 节点和限速

- `node/update` 按节点 ID 编辑。关闭 nftables 前先用 `{"id":7}` 请求 `node/nft/impact`，在 `data.rules` 核对受影响的普通转发和转发链（类型 `kind`、编号 `id`、名称 `name`、状态 `status`），再提交 `{"id":7,"original":{"nftEnabled":true},"changes":{"nftEnabled":false},"impactStamp":"预览返回的 data.impactStamp"}`。范围变化需重新预览和确认。协议屏蔽与引擎开关分开保存。修改入口 IP 时，`original.ip` 须保留编辑开始时的完整字符串，包括逗号后的空格和地址顺序。只改变显示格式时不提交该字段。
- 修改节点协议屏蔽失败时，`data.protocolAttempted` 为 `false` 表示本次未尝试下发，可修正草稿后再保存。为 `true` 表示已尝试下发，不能据此判断节点最终是否生效。此时或未收到明确结果时，请先核实协议状态，不要自动重发。
- 节点继续迁回、重试协议、更换密钥分别使用 `drainOnly`、`retryProtocol`、`rotateSecret`。一次只提交节点 ID 和一个值为 `true` 的指令。
- `speed-limit/update` 修改速率时，必须在顶层提交打开编辑框时的隧道 ID。例如 `{"id":7,"expectedTunnelId":3,"original":{"speed":8},"changes":{"speed":12}}`。绑定已变或缺少原隧道 ID 时返回 `409`，请重新核对规则。仅改名称无需提交该 ID。
- 修改所属隧道时，除 `tunnelId` 原值和目标值外，在顶层带上新隧道的 `expectedTunnelName`。同时改速还需带上与 `original.tunnelId` 一致的 `expectedTunnelId`。换绑目标改名或消失时，须重新选择目标，保留原始校验值。限速同步失败时，单独提交 `{"id":7,"retry":true}` 重试。

## 普通转发、转发链与隧道

即使只改名称也需预览。旧窗口打开后若整条配置已变化，请重新核对后编辑。

1. 从 `forward/list`、`forward-chain/list` 或 `tunnel/list` 按 ID 读取记录，保存 `editVersion` 及原值。
2. 向对应的 `/update` 接口提交增量，带上 `expectedVersion` 和 `preview: true`。普通转发同时带上打开时的 `expectedStatus`。
3. 核对 `data.impact`。保持原 ID、增量与版本，去掉 `preview`，在同一接口提交 `impactStamp`，其值取自 `data.impact.stamp`。普通转发换隧道时还须将 `data.stamp` 作为 `handoffStamp` 提交。
4. 影响范围或交接条件变化时重新预览并确认。遇到配置版本冲突时禁止仅替换版本号重发旧草稿。

例如，普通转发改名时的预览请求如下。

```json
{
  "id": 42,
  "expectedStatus": 0,
  "expectedVersion": "列表中的 editVersion",
  "original": {"name": "旧名称"},
  "changes": {"name": "新名称"},
  "preview": true
}
```

异常普通转发按原配置重新部署时使用 `expectedStatus: -1`、`redeploy: true` 和空的 `original`、`changes`，仍须预览确认。隧道已有规则待同步时，改名和调整计费会保留待同步任务。核对最新 `syncGeneration` 后，可调用 `tunnel/retry-listeners`，提交 `id` 和 `generation`。

## 网站配置与通知

- `config/list` 返回的字段名可直接用于 `config/update` 和 `config/update-single`。单项接口仅接受一对字段。示例为 `{"original":{"nft_dns_refresh_interval":"60"},"changes":{"nft_dns_refresh_interval":""}}`。
- 离线有效期及未确认流量上限共用一版保护设置。修改其中任何一项都要在顶层携带打开时的 `protectionRevision`。部署历史开关独立使用 `config/deployments/update` 的 `enabled` 和 `expectedRevision`。
- `telegram/admin/config/update` 须携带 `telegram/admin/config` 返回的 `updatedTime` 作为顶层 `expectedVersion`。更新凭据时，在 `changes.botToken` 提交新值，并以 `original.updatedTime` 代替原凭据。未改密钥时省略该字段，禁止回传掩码。
- `telegram/notify/update` 仅提交变更的 `notifyEnabled`、`notifyExpireDays`、`notifyRemainFlowGb` 及其原值。顶层 `expectedChatId` 和 `expectedBoundTime` 分别取自 `telegram/status` 的 `chatId` 和 `boundTime`，没有绑定时间时用数字 0。重新绑定后须重新读取。

新建、批量导入、启停、排序、删除、清零、凭据验证和定向重试继续使用各自的请求及去重规则。不要用编辑请求代替这些操作。
