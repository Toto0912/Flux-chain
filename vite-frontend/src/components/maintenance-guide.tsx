import { Button } from "@heroui/button";
import type { ReactNode } from "react";
import toast from "react-hot-toast";
import { writeClipboard } from "@/utils/clipboard";

const mysql = (sql: string) => `sudo docker exec -i gost-mysql sh -ec '
  export MYSQL_PWD="$MYSQL_PASSWORD"
  exec mysql --default-character-set=utf8mb4 -u"$MYSQL_USER" -E "$MYSQL_DATABASE"
' <<'SQL'
${sql}
SQL`;

// Keep the preview and the single-row DELETE in sync. Invalid plans must stay protected.
const plan = "IF(JSON_VALID(detail), detail, NULL)";
const eligible = `result_id = 0 AND stage = 'completed'
  AND updated_at > 0 AND updated_at < (UNIX_TIMESTAMP() - 86400) * 1000
  AND JSON_CONTAINS_PATH(${plan}, 'one', '$.replacement') = 0
  AND JSON_UNQUOTE(JSON_EXTRACT(${plan}, '$.to')) IN ('online', 'autonomous')
  AND JSON_TYPE(JSON_EXTRACT(${plan}, '$.rules')) = 'ARRAY'
  AND JSON_LENGTH(${plan}, '$.rules') > 0
  AND NOT EXISTS (SELECT 1 FROM rule_intent
                  WHERE scope_ref = operation_request.request_id)
  AND NOT EXISTS (SELECT 1 FROM authority_operation
                  WHERE root_id = BINARY operation_request.request_id)`;

const query = mysql(`SET SESSION time_zone = '+08:00';
SELECT actor_id, request_id, stage,
  FROM_UNIXTIME(updated_at DIV 1000) AS updated_beijing,
  IF(result_id <> 0, '换机', JSON_UNQUOTE(JSON_EXTRACT(${plan}, '$.to'))) AS task,
  JSON_EXTRACT(${plan}, '$.rules[0].userName') AS first_user,
  JSON_EXTRACT(${plan}, '$.rules[0].name') AS first_rule,
  JSON_LENGTH(${plan}, '$.rules') AS rule_count,
  IF(${eligible}, '可复核', '保留') AS review
FROM operation_request
WHERE kind = 'mode'
ORDER BY updated_at DESC, actor_id, request_id
LIMIT 50 OFFSET 0;`);

const cleanup = mysql(`SET @actor_id = 0, @request_id = '';
DELETE FROM operation_request
WHERE actor_id = @actor_id AND @actor_id > 0 AND kind = 'mode'
  AND @request_id REGEXP '^[0-9a-f]{64}$'
  AND BINARY request_id = BINARY @request_id
  AND ${eligible}
LIMIT 1;
SELECT ROW_COUNT() AS deleted;`);

function Command({ title, label, text, children }: {
  title: string; label: string; text: string; children: ReactNode;
}) {
  const copy = async () => {
    try {
      await writeClipboard(text);
      toast.success("已复制到剪贴板");
    } catch {
      toast.error("请手动复制命令");
    }
  };
  return <div className="min-w-0 space-y-2">
    <div className="flex flex-wrap items-center justify-between gap-2">
      <h3 className="font-semibold">{title}</h3>
      <Button type="button" size="sm" variant="flat" color="primary" onPress={copy}>{label}</Button>
    </div>
    {children}
    <pre tabIndex={0} aria-label={label.replace("复制", "")}
      className="max-h-52 overflow-auto rounded-lg border border-divider bg-content1 p-3 text-xs leading-5 select-text">
      <code>{text}</code>
    </pre>
  </div>;
}

export default function MaintenanceGuide() {
  return <details className="text-sm leading-relaxed">
    <summary className="w-fit cursor-pointer text-primary">存储位置与手动清理说明</summary>
    <div className="mt-2 space-y-4 break-words rounded-xl bg-default-100/70 p-4 text-default-700">
      <p>登录面板服务器，在终端执行以下命令。默认 MySQL 容器为 <code>gost-mysql</code>，维护记录在 <code>operation_request</code> 表中，类型为 <code>kind = 'mode'</code>。复制命令不会执行操作。</p>
      <Command title="1. 查询维护记录" label="复制查询命令" text={query}>
        <p>按北京时间列出最近 50 条。将 <code>OFFSET 0</code> 改为 <code>OFFSET 50</code> 可查下一页。核对时间、用户、首条规则和规则数，只考虑 <code>review</code> 标为「可复核」的记录。</p>
      </Command>
      <Command title="2. 备份数据库" label="复制备份命令" text="sudo bash ./panel_install.sh backup">
        <p>在含有 <code>panel_install.sh</code> 的面板安装目录执行。确认出现「数据库备份已保存于」并妥善保管备份文件。备份失败请停止操作。</p>
      </Command>
      <Command title="3. 清理单条旧记录" label="复制清理模板" text={cleanup}>
        <p>先将模板复制到文本编辑器。把 <code>@actor_id = 0</code> 中的 0 换成操作人编号 <code>actor_id</code>，在 <code>@request_id = ''</code> 的单引号内填入同一条记录的 64 位 <code>request_id</code>。核对后再粘贴到终端。</p>
        <p className="text-warning-700 dark:text-warning-400">删除后无法再查回原操作结果。只处理已完成超过 24 小时、无关联任务且无需重试或追溯的模式切换记录。请保留换机记录，勿清空整表或删除数据卷。</p>
      </Command>
      <p><code>deleted: 1</code> 表示已删除一条。<code>deleted: 0</code> 表示未删除。请重新执行第 1 步核对结果，勿移除保护条件。</p>
    </div>
  </details>;
}
