

-- 管理员多跳转发链
CREATE TABLE IF NOT EXISTS `forward_chain` (
  `id` bigint NOT NULL AUTO_INCREMENT,
  `user_id` bigint DEFAULT NULL,
  `sort_order` int DEFAULT NULL,
  `name` varchar(100) NOT NULL,
  `in_node_id` bigint NOT NULL,
  `in_port` int NOT NULL,
  `target_host` varchar(255) NOT NULL,
  `target_port` int NOT NULL,
  `remote_addr` longtext NULL,
  `strategy` varchar(32) NOT NULL DEFAULT 'fifo',
  `protocol` varchar(20) NOT NULL DEFAULT 'tls',
  `hops_json` longtext NOT NULL,
  `paths_json` longtext NOT NULL,
  `endpoint_ports_json` longtext NOT NULL,
  `probe_mode` varchar(12) NOT NULL DEFAULT 'tcp',
  `udp_echo_port` int NOT NULL DEFAULT 19302,
  `probe_interval_ms` int NOT NULL DEFAULT 300000,
  `probe_timeout_ms` int NOT NULL DEFAULT 3000,
  `switch_threshold_ms` int NOT NULL DEFAULT 1000,
  `selected_path_index` int NOT NULL DEFAULT 0,
  `last_probe_time` bigint NOT NULL DEFAULT 0,
  `in_flow` bigint NOT NULL DEFAULT 0,
  `out_flow` bigint NOT NULL DEFAULT 0,
  `created_time` bigint NOT NULL,
  `updated_time` bigint NOT NULL,
  `status` int NOT NULL DEFAULT 1,
  PRIMARY KEY (`id`),
  UNIQUE KEY `uk_forward_chain_entry_port` (`in_node_id`, `in_port`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

-- 同时兼容已有转发链的数据库及 MySQL 5.7。
SET @chain_probe_migration = IF(
  EXISTS (SELECT 1 FROM information_schema.COLUMNS
          WHERE table_schema = DATABASE() AND table_name = 'forward_chain' AND column_name = 'probe_mode'),
  'SELECT 1',
  'ALTER TABLE `forward_chain` ADD COLUMN `probe_mode` varchar(12) NOT NULL DEFAULT ''tcp'''
);
PREPARE chain_probe_stmt FROM @chain_probe_migration;
EXECUTE chain_probe_stmt;
DEALLOCATE PREPARE chain_probe_stmt;

SET @chain_user_migration = IF(
  EXISTS (SELECT 1 FROM information_schema.COLUMNS
          WHERE table_schema = DATABASE() AND table_name = 'forward_chain' AND column_name = 'user_id'),
  'SELECT 1',
  'ALTER TABLE `forward_chain` ADD COLUMN `user_id` bigint DEFAULT NULL'
);
PREPARE chain_user_stmt FROM @chain_user_migration;
EXECUTE chain_user_stmt;
DEALLOCATE PREPARE chain_user_stmt;

SET @chain_order_migration = IF(
  EXISTS (SELECT 1 FROM information_schema.COLUMNS
          WHERE table_schema = DATABASE() AND table_name = 'forward_chain' AND column_name = 'sort_order'),
  'SELECT 1',
  'ALTER TABLE `forward_chain` ADD COLUMN `sort_order` int DEFAULT NULL'
);
PREPARE chain_order_stmt FROM @chain_order_migration;
EXECUTE chain_order_stmt;
DEALLOCATE PREPARE chain_order_stmt;

-- 旧转发沿用 TCP 建连诊断。
SET @forward_probe_migration = IF(
  EXISTS (SELECT 1 FROM information_schema.COLUMNS
          WHERE table_schema = DATABASE() AND table_name = 'forward' AND column_name = 'probe_mode'),
  'SELECT 1',
  'ALTER TABLE `forward` ADD COLUMN `probe_mode` varchar(12) NOT NULL DEFAULT ''tcp'''
);
PREPARE forward_probe_stmt FROM @forward_probe_migration;
EXECUTE forward_probe_stmt;
DEALLOCATE PREPARE forward_probe_stmt;

SET @forward_health_migration = IF(
  EXISTS (SELECT 1 FROM information_schema.COLUMNS
          WHERE table_schema = DATABASE() AND table_name = 'forward' AND column_name = 'target_health_config'),
  'SELECT 1',
  'ALTER TABLE `forward` ADD COLUMN `target_health_config` longtext NULL'
);
PREPARE forward_health_stmt FROM @forward_health_migration;
EXECUTE forward_health_stmt;
DEALLOCATE PREPARE forward_health_stmt;

SET @chain_echo_port_migration = IF(
  EXISTS (SELECT 1 FROM information_schema.COLUMNS
          WHERE table_schema = DATABASE() AND table_name = 'forward_chain' AND column_name = 'udp_echo_port'),
  'SELECT 1',
  'ALTER TABLE `forward_chain` ADD COLUMN `udp_echo_port` int NOT NULL DEFAULT 19302'
);
PREPARE chain_echo_port_stmt FROM @chain_echo_port_migration;
EXECUTE chain_echo_port_stmt;
DEALLOCATE PREPARE chain_echo_port_stmt;

SET @forward_echo_port_migration = IF(
  EXISTS (SELECT 1 FROM information_schema.COLUMNS
          WHERE table_schema = DATABASE() AND table_name = 'forward' AND column_name = 'udp_echo_port'),
  'SELECT 1',
  'ALTER TABLE `forward` ADD COLUMN `udp_echo_port` int(10) NOT NULL DEFAULT ''19302'''
);
PREPARE forward_echo_port_stmt FROM @forward_echo_port_migration;
EXECUTE forward_echo_port_stmt;
DEALLOCATE PREPARE forward_echo_port_stmt;

-- FluxChain：仅替换旧项目默认名称，保留自定义的网站名称。
UPDATE `vite_config` SET `value` = 'FluxChain'
WHERE `name` = 'app_name' AND BINARY `value` IN ('flux', 'flux-panel');

CREATE TABLE IF NOT EXISTS forward_operation (
  forward_id bigint NOT NULL PRIMARY KEY,
  token char(36) NOT NULL,
  target_tunnel int NOT NULL,
  old_entry bigint NOT NULL, old_exit bigint NULL, old_name varchar(120) NOT NULL,
  new_entry bigint NOT NULL, new_exit bigint NULL, new_name varchar(120) NOT NULL,
  remaining int NOT NULL DEFAULT -1,
  operation_type varchar(16) NOT NULL DEFAULT 'deploy',
  engine_op_id varchar(128) NULL,
  new_targets longtext, new_health longtext,
  switch_config LONGTEXT NULL,
  rule_name VARCHAR(100) NULL
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

-- Earlier intents cannot distinguish a removal from an interrupted deployment.
SET @ddl = IF(EXISTS(SELECT 1 FROM information_schema.columns WHERE table_schema=DATABASE() AND table_name='forward_operation' AND column_name='operation_type'),
 'SELECT 1','ALTER TABLE forward_operation ADD COLUMN operation_type VARCHAR(16) NOT NULL DEFAULT ''deploy''');
PREPARE stmt FROM @ddl; EXECUTE stmt; DEALLOCATE PREPARE stmt;

-- Link forward_operation with engine_operation to eliminate crash windows during nftables auto-recovery.
SET @ddl = IF(EXISTS(SELECT 1 FROM information_schema.columns WHERE table_schema=DATABASE() AND table_name='forward_operation' AND column_name='engine_op_id'),
 'SELECT 1','ALTER TABLE forward_operation ADD COLUMN engine_op_id VARCHAR(128) NULL');
PREPARE stmt FROM @ddl; EXECUTE stmt; DEALLOCATE PREPARE stmt;

-- Hold the GOST candidate while the last nftables usage batch is in flight.
SET @ddl = IF(EXISTS(SELECT 1 FROM information_schema.columns WHERE table_schema=DATABASE() AND table_name='forward_operation' AND column_name='switch_config'),
 'SELECT 1','ALTER TABLE forward_operation ADD COLUMN switch_config LONGTEXT NULL');
PREPARE stmt FROM @ddl; EXECUTE stmt; DEALLOCATE PREPARE stmt;

-- old_name/new_name identify node services. Keep the user-facing name after detaching a rule.
SET @ddl = IF(EXISTS(SELECT 1 FROM information_schema.columns WHERE table_schema=DATABASE() AND table_name='forward_operation' AND column_name='rule_name'),
 'SELECT 1','ALTER TABLE forward_operation ADD COLUMN rule_name VARCHAR(100) CHARACTER SET utf8mb4 NULL');
PREPARE stmt FROM @ddl; EXECUTE stmt; DEALLOCATE PREPARE stmt;

-- Existing 1.1.7 development installations may already have the intent table.
SET @ddl = IF(EXISTS(SELECT 1 FROM information_schema.columns WHERE table_schema=DATABASE() AND table_name='forward_operation' AND column_name='remaining'),
 'SELECT 1','ALTER TABLE forward_operation ADD COLUMN remaining INT NOT NULL DEFAULT -1');
PREPARE stmt FROM @ddl;
EXECUTE stmt;
DEALLOCATE PREPARE stmt;
SET @ddl = IF(EXISTS(SELECT 1 FROM information_schema.columns WHERE table_schema=DATABASE() AND table_name='forward_operation' AND column_name IN ('new_targets','new_health') AND data_type='text'),
 'ALTER TABLE forward_operation MODIFY new_targets LONGTEXT, MODIFY new_health LONGTEXT','SELECT 1');
PREPARE stmt FROM @ddl;
EXECUTE stmt;
DEALLOCATE PREPARE stmt;


SET @ddl = IF(EXISTS(SELECT 1 FROM information_schema.columns WHERE table_schema=DATABASE() AND table_name='user' AND column_name='subscription_hash'), 'SELECT 1','ALTER TABLE `user` ADD subscription_hash varchar(64) NULL');
PREPARE stmt FROM @ddl; EXECUTE stmt; DEALLOCATE PREPARE stmt;
SET @ddl = IF(EXISTS(SELECT 1 FROM information_schema.columns WHERE table_schema=DATABASE() AND table_name='user' AND column_name='settled_period'), 'SELECT 1','ALTER TABLE `user` ADD settled_period int NULL');
PREPARE stmt FROM @ddl; EXECUTE stmt; DEALLOCATE PREPARE stmt;
SET @ddl = IF(EXISTS(SELECT 1 FROM information_schema.columns WHERE table_schema=DATABASE() AND table_name='user_tunnel' AND column_name='settled_period'), 'SELECT 1','ALTER TABLE `user_tunnel` ADD settled_period int NULL');
PREPARE stmt FROM @ddl; EXECUTE stmt; DEALLOCATE PREPARE stmt;
-- Show conflicting owners before the unique-index operation. MySQL stops the migration if manual reconciliation is necessary.
SELECT GROUP_CONCAT(id ORDER BY id) AS conflicting_account_ids FROM `user` GROUP BY `user` HAVING COUNT(*) > 1;
SET @ddl = IF(EXISTS(SELECT 1 FROM information_schema.statistics WHERE table_schema=DATABASE() AND table_name='user' AND index_name='ux_user_login' AND non_unique=0),'SELECT 1','ALTER TABLE `user` ADD UNIQUE INDEX ux_user_login (`user`)');
PREPARE stmt FROM @ddl; EXECUTE stmt; DEALLOCATE PREPARE stmt;
CREATE TABLE IF NOT EXISTS tunnel_sync (
 tunnel_id BIGINT NOT NULL, forward_id BIGINT NOT NULL, generation CHAR(36) NOT NULL, last_attempt BIGINT NOT NULL DEFAULT 0,
 PRIMARY KEY(tunnel_id,forward_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
CREATE TABLE IF NOT EXISTS chain_cleanup (
 chain_id BIGINT NOT NULL PRIMARY KEY, kind VARCHAR(16) NOT NULL, resources LONGTEXT NOT NULL,
 previous_config LONGTEXT NULL
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

-- Recovery snapshots include node names and localized probe status, even on a latin1 database.
SET @ddl = IF(EXISTS(
 SELECT 1 FROM information_schema.columns WHERE table_schema=DATABASE()
 AND table_name='chain_cleanup' AND column_name IN ('resources','previous_config')
 AND character_set_name <> 'utf8mb4'
), 'ALTER TABLE chain_cleanup CONVERT TO CHARACTER SET utf8mb4', 'SELECT 1');
PREPARE stmt FROM @ddl;
EXECUTE stmt;
DEALLOCATE PREPARE stmt;

CREATE TABLE IF NOT EXISTS limiter_cleanup (
 node_id BIGINT NOT NULL, limiter_id BIGINT NOT NULL, version CHAR(36) NOT NULL,
 PRIMARY KEY(node_id,limiter_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

SET @ddl = IF(EXISTS(SELECT 1 FROM information_schema.columns WHERE table_schema=DATABASE() AND table_name='tunnel_sync' AND column_name='last_attempt'),'SELECT 1','ALTER TABLE tunnel_sync ADD last_attempt BIGINT NOT NULL DEFAULT 0');
PREPARE stmt FROM @ddl; EXECUTE stmt; DEALLOCATE PREPARE stmt;

-- 转发链多目标地址与负载策略（兼容 MySQL 5.7，不在 LONGTEXT 上设置 DEFAULT）。
SET @chain_remote_addr_migration = IF(
  EXISTS (SELECT 1 FROM information_schema.COLUMNS
          WHERE table_schema = DATABASE() AND table_name = 'forward_chain' AND column_name = 'remote_addr'),
  'SELECT 1',
  'ALTER TABLE `forward_chain` ADD COLUMN `remote_addr` longtext NULL AFTER `target_port`'
);
PREPARE chain_remote_addr_stmt FROM @chain_remote_addr_migration;
EXECUTE chain_remote_addr_stmt;
DEALLOCATE PREPARE chain_remote_addr_stmt;

UPDATE `forward_chain`
SET `remote_addr` = CASE
  WHEN `target_host` LIKE '%:%' AND `target_host` NOT LIKE '[%]'
    THEN CONCAT('[', `target_host`, ']:', `target_port`)
  ELSE CONCAT(`target_host`, ':', `target_port`)
END
WHERE (`remote_addr` IS NULL OR `remote_addr` = '')
  AND `target_host` IS NOT NULL AND `target_host` != '' AND `target_port` IS NOT NULL;

SET @chain_strategy_migration = IF(
  EXISTS (SELECT 1 FROM information_schema.COLUMNS
          WHERE table_schema = DATABASE() AND table_name = 'forward_chain' AND column_name = 'strategy'),
  'SELECT 1',
  'ALTER TABLE `forward_chain` ADD COLUMN `strategy` varchar(32) NOT NULL DEFAULT ''fifo'' AFTER `remote_addr`'
);
PREPARE chain_strategy_stmt FROM @chain_strategy_migration;
EXECUTE chain_strategy_stmt;
DEALLOCATE PREPARE chain_strategy_stmt;

-- Telegram Bot 配置与绑定支持（兼容 MySQL 5.7，幂等执行）
CREATE TABLE IF NOT EXISTS `telegram_config` (
  `id` int NOT NULL,
  `enabled` tinyint(1) NOT NULL DEFAULT 0,
  `bot_token_enc` varchar(512) NULL,
  `bot_token_mask` varchar(64) NULL,
  `bot_username` varchar(100) NULL,
  `bot_url` varchar(255) NULL,
  `admin_chat_id` varchar(64) NULL,
  `alert_chat_id` varchar(64) NULL,
  `node_alert_enabled` tinyint(1) NOT NULL DEFAULT 0,
  `node_offline_minutes` int NOT NULL DEFAULT 5,
  `channels_json` longtext NULL,
  `updated_time` bigint NOT NULL DEFAULT 0,
  PRIMARY KEY (`id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

SET @ddl = IF(EXISTS(SELECT 1 FROM information_schema.columns WHERE table_schema=DATABASE() AND table_name='user' AND column_name='telegram_chat_id'),
  'SELECT 1', 'ALTER TABLE `user` ADD COLUMN `telegram_chat_id` varchar(64) NULL');
PREPARE stmt FROM @ddl; EXECUTE stmt; DEALLOCATE PREPARE stmt;

SET @ddl = IF(EXISTS(SELECT 1 FROM information_schema.columns WHERE table_schema=DATABASE() AND table_name='user' AND column_name='telegram_bound_time'),
  'SELECT 1', 'ALTER TABLE `user` ADD COLUMN `telegram_bound_time` bigint NULL');
PREPARE stmt FROM @ddl; EXECUTE stmt; DEALLOCATE PREPARE stmt;

SET @ddl = IF(EXISTS(SELECT 1 FROM information_schema.statistics WHERE table_schema=DATABASE() AND table_name='user' AND index_name='uk_user_telegram_chat_id' AND non_unique=0),
  'SELECT 1', 'ALTER TABLE `user` ADD UNIQUE INDEX uk_user_telegram_chat_id (`telegram_chat_id`)');
PREPARE stmt FROM @ddl; EXECUTE stmt; DEALLOCATE PREPARE stmt;

SET @ddl = IF(EXISTS(SELECT 1 FROM information_schema.columns WHERE table_schema=DATABASE() AND table_name='node' AND column_name='last_online_time'),
  'SELECT 1', 'ALTER TABLE `node` ADD COLUMN `last_online_time` bigint NULL');
PREPARE stmt FROM @ddl; EXECUTE stmt; DEALLOCATE PREPARE stmt;

SET @ddl = IF(EXISTS(SELECT 1 FROM information_schema.columns WHERE table_schema=DATABASE() AND table_name='node' AND column_name='last_offline_time'),
  'SELECT 1', 'ALTER TABLE `node` ADD COLUMN `last_offline_time` bigint NULL');
PREPARE stmt FROM @ddl; EXECUTE stmt; DEALLOCATE PREPARE stmt;

-- 用户到期与剩余流量 Telegram 提醒配置及去重日志
SET @ddl = IF(EXISTS(SELECT 1 FROM information_schema.columns WHERE table_schema=DATABASE() AND table_name='user' AND column_name='telegram_notify_enabled'),
  'SELECT 1', 'ALTER TABLE `user` ADD COLUMN `telegram_notify_enabled` tinyint(1) NOT NULL DEFAULT 0');
PREPARE stmt FROM @ddl; EXECUTE stmt; DEALLOCATE PREPARE stmt;

SET @ddl = IF(EXISTS(SELECT 1 FROM information_schema.columns WHERE table_schema=DATABASE() AND table_name='user' AND column_name='telegram_notify_expire_days'),
  'SELECT 1', 'ALTER TABLE `user` ADD COLUMN `telegram_notify_expire_days` int(10) NOT NULL DEFAULT 3');
PREPARE stmt FROM @ddl; EXECUTE stmt; DEALLOCATE PREPARE stmt;

SET @ddl = IF(EXISTS(SELECT 1 FROM information_schema.columns WHERE table_schema=DATABASE() AND table_name='user' AND column_name='telegram_notify_remain_flow_gb'),
  'SELECT 1', 'ALTER TABLE `user` ADD COLUMN `telegram_notify_remain_flow_gb` int(10) NOT NULL DEFAULT 5');
PREPARE stmt FROM @ddl; EXECUTE stmt; DEALLOCATE PREPARE stmt;

CREATE TABLE IF NOT EXISTS `telegram_user_alert_log` (
  `alert_key` varchar(128) NOT NULL,
  `last_sent_time` bigint NOT NULL,
  PRIMARY KEY (`alert_key`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

SET @ddl = IF(EXISTS(SELECT 1 FROM information_schema.columns WHERE table_schema=DATABASE() AND table_name='telegram_config' AND column_name='notify_epoch'),
  'SELECT 1', 'ALTER TABLE telegram_config ADD COLUMN notify_epoch BIGINT NOT NULL DEFAULT 0');
PREPARE stmt FROM @ddl; EXECUTE stmt; DEALLOCATE PREPARE stmt;

CREATE TABLE IF NOT EXISTS telegram_reminder_state (
  id BIGINT NOT NULL AUTO_INCREMENT PRIMARY KEY,
  user_id BIGINT NOT NULL,
  subject_type VARCHAR(8) NOT NULL,
  subject_id BIGINT NOT NULL,
  metric VARCHAR(8) NOT NULL,
  cycle_no BIGINT NOT NULL DEFAULT 1,
  threshold_value INT NOT NULL,
  chat_id VARCHAR(32) NOT NULL,
  epoch BIGINT NOT NULL,
  expiry BIGINT NOT NULL DEFAULT 0,
  natural_expiry BIGINT NULL,
  next_due_at BIGINT NULL,
  skipped INT NOT NULL DEFAULT 0,
  UNIQUE KEY uq_reminder_subject (user_id,subject_type,subject_id,metric),
  KEY idx_reminder_due (metric,next_due_at,id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE IF NOT EXISTS telegram_reminder_event (
  id BIGINT NOT NULL AUTO_INCREMENT PRIMARY KEY,
  state_id BIGINT NOT NULL,
  user_id BIGINT NOT NULL,
  cycle_no BIGINT NOT NULL,
  stage INT NOT NULL,
  epoch BIGINT NOT NULL,
  chat_id VARCHAR(32) NOT NULL,
  body TEXT NOT NULL,
  triggered_at BIGINT NOT NULL,
  status VARCHAR(12) NOT NULL DEFAULT 'PENDING',
  next_attempt_at BIGINT NOT NULL,
  attempts INT NOT NULL DEFAULT 0,
  lease_token CHAR(36) NULL,
  lease_until BIGINT NULL,
  message_id BIGINT NULL,
  error_code INT NULL,
  UNIQUE KEY uq_reminder_event (state_id,cycle_no,stage),
  KEY idx_reminder_ready (status,next_attempt_at,id),
  KEY idx_reminder_lease (status,lease_until,id),
  KEY idx_reminder_user (user_id,status),
  CONSTRAINT fk_reminder_state FOREIGN KEY (state_id) REFERENCES telegram_reminder_state(id) ON DELETE CASCADE
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

SET @ddl = IF(EXISTS(SELECT 1 FROM information_schema.columns WHERE table_schema=DATABASE() AND table_name='user' AND column_name='telegram_next_send_at'),
  'SELECT 1', 'ALTER TABLE user ADD COLUMN telegram_next_send_at BIGINT NOT NULL DEFAULT 0');
PREPARE stmt FROM @ddl; EXECUTE stmt; DEALLOCATE PREPARE stmt;

SET @ddl = IF(EXISTS(SELECT 1 FROM information_schema.columns WHERE table_schema=DATABASE() AND table_name='telegram_config' AND column_name='notify_auth_failed'),
  'SELECT 1', 'ALTER TABLE telegram_config ADD COLUMN notify_auth_failed TINYINT NOT NULL DEFAULT 0');
PREPARE stmt FROM @ddl; EXECUTE stmt; DEALLOCATE PREPARE stmt;

-- nftables 内核转发幂等结构升级
SET @ddl = IF(EXISTS(SELECT 1 FROM information_schema.columns WHERE table_schema=DATABASE() AND table_name='node' AND column_name='nft_enabled'),
  'SELECT 1', 'ALTER TABLE node ADD COLUMN nft_enabled TINYINT(1) NOT NULL DEFAULT 0');
PREPARE stmt FROM @ddl; EXECUTE stmt; DEALLOCATE PREPARE stmt;

SET @ddl = IF(EXISTS(SELECT 1 FROM information_schema.columns WHERE table_schema=DATABASE() AND table_name='node' AND column_name='nft_admin_state'),
  'SELECT 1', 'ALTER TABLE node ADD COLUMN nft_admin_state VARCHAR(16) NOT NULL DEFAULT ''OFF''');
PREPARE stmt FROM @ddl; EXECUTE stmt; DEALLOCATE PREPARE stmt;

SET @ddl = IF(EXISTS(SELECT 1 FROM information_schema.columns WHERE table_schema=DATABASE() AND table_name='node' AND column_name='nft_policy_epoch'),
  'SELECT 1', 'ALTER TABLE node ADD COLUMN nft_policy_epoch BIGINT NOT NULL DEFAULT 0');
PREPARE stmt FROM @ddl; EXECUTE stmt; DEALLOCATE PREPARE stmt;

SET @ddl = IF(EXISTS(SELECT 1 FROM information_schema.columns WHERE table_schema=DATABASE() AND table_name='node' AND column_name='nft_local_ip'),
  'SELECT 1', 'ALTER TABLE node ADD COLUMN nft_local_ip VARCHAR(45) DEFAULT NULL');
PREPARE stmt FROM @ddl; EXECUTE stmt; DEALLOCATE PREPARE stmt;

SET @ddl = IF(EXISTS(SELECT 1 FROM information_schema.columns WHERE table_schema=DATABASE() AND table_name='node' AND column_name='nft_exit_ip'),
  'SELECT 1', 'ALTER TABLE node ADD COLUMN nft_exit_ip VARCHAR(45) DEFAULT NULL');
PREPARE stmt FROM @ddl; EXECUTE stmt; DEALLOCATE PREPARE stmt;

SET @ddl = IF(EXISTS(SELECT 1 FROM information_schema.columns WHERE table_schema=DATABASE() AND table_name='node' AND column_name='nft_capability_json'),
  'SELECT 1', 'ALTER TABLE node ADD COLUMN nft_capability_json LONGTEXT NULL');
PREPARE stmt FROM @ddl; EXECUTE stmt; DEALLOCATE PREPARE stmt;

SET @ddl = IF(EXISTS(SELECT 1 FROM information_schema.columns WHERE table_schema=DATABASE() AND table_name='user_tunnel' AND column_name='allow_nft_network_accounting'),
  'SELECT 1', 'ALTER TABLE user_tunnel ADD COLUMN allow_nft_network_accounting TINYINT(1) NOT NULL DEFAULT 0');
PREPARE stmt FROM @ddl; EXECUTE stmt; DEALLOCATE PREPARE stmt;

SET @ddl = IF(EXISTS(SELECT 1 FROM information_schema.columns WHERE table_schema=DATABASE() AND table_name='forward' AND column_name='nft_target_family'),
  'SELECT 1', 'ALTER TABLE forward ADD COLUMN nft_target_family TINYINT NULL DEFAULT NULL');
PREPARE stmt FROM @ddl; EXECUTE stmt; DEALLOCATE PREPARE stmt;

SET @ddl = IF(EXISTS(SELECT 1 FROM information_schema.columns WHERE table_schema=DATABASE() AND table_name='forward' AND column_name='forward_engine'),
  'SELECT 1', 'ALTER TABLE forward ADD COLUMN forward_engine VARCHAR(16) NOT NULL DEFAULT ''gost''');
PREPARE stmt FROM @ddl; EXECUTE stmt; DEALLOCATE PREPARE stmt;

SET @ddl = IF(EXISTS(SELECT 1 FROM information_schema.columns WHERE table_schema=DATABASE() AND table_name='forward' AND column_name='effective_engine'),
  'SELECT 1', 'ALTER TABLE forward ADD COLUMN effective_engine VARCHAR(16) NOT NULL DEFAULT ''gost''');
PREPARE stmt FROM @ddl; EXECUTE stmt; DEALLOCATE PREPARE stmt;

SET @ddl = IF(EXISTS(SELECT 1 FROM information_schema.columns WHERE table_schema=DATABASE() AND table_name='forward' AND column_name='desired_rev'),
  'SELECT 1', 'ALTER TABLE forward ADD COLUMN desired_rev BIGINT NOT NULL DEFAULT 0');
PREPARE stmt FROM @ddl; EXECUTE stmt; DEALLOCATE PREPARE stmt;

SET @ddl = IF(EXISTS(SELECT 1 FROM information_schema.columns WHERE table_schema=DATABASE() AND table_name='forward' AND column_name='confirmed_rev'),
  'SELECT 1', 'ALTER TABLE forward ADD COLUMN confirmed_rev BIGINT NOT NULL DEFAULT 0');
PREPARE stmt FROM @ddl; EXECUTE stmt; DEALLOCATE PREPARE stmt;

SET @ddl = IF(EXISTS(SELECT 1 FROM information_schema.columns WHERE table_schema=DATABASE() AND table_name='forward' AND column_name='policy_epoch'),
  'SELECT 1', 'ALTER TABLE forward ADD COLUMN policy_epoch BIGINT NOT NULL DEFAULT 0');
PREPARE stmt FROM @ddl; EXECUTE stmt; DEALLOCATE PREPARE stmt;

SET @ddl = IF(EXISTS(SELECT 1 FROM information_schema.columns WHERE table_schema=DATABASE() AND table_name='forward_chain' AND column_name='chain_engine'),
  'SELECT 1', 'ALTER TABLE forward_chain ADD COLUMN chain_engine VARCHAR(16) NOT NULL DEFAULT ''gost''');
PREPARE stmt FROM @ddl; EXECUTE stmt; DEALLOCATE PREPARE stmt;

SET @ddl = IF(EXISTS(SELECT 1 FROM information_schema.columns WHERE table_schema=DATABASE() AND table_name='forward_chain' AND column_name='effective_engine'),
  'SELECT 1', 'ALTER TABLE forward_chain ADD COLUMN effective_engine VARCHAR(16) NOT NULL DEFAULT ''gost''');
PREPARE stmt FROM @ddl; EXECUTE stmt; DEALLOCATE PREPARE stmt;

SET @ddl = IF(EXISTS(SELECT 1 FROM information_schema.columns WHERE table_schema=DATABASE() AND table_name='forward_chain' AND column_name='desired_rev'),
  'SELECT 1', 'ALTER TABLE forward_chain ADD COLUMN desired_rev BIGINT NOT NULL DEFAULT 0');
PREPARE stmt FROM @ddl; EXECUTE stmt; DEALLOCATE PREPARE stmt;

SET @ddl = IF(EXISTS(SELECT 1 FROM information_schema.columns WHERE table_schema=DATABASE() AND table_name='forward_chain' AND column_name='confirmed_rev'),
  'SELECT 1', 'ALTER TABLE forward_chain ADD COLUMN confirmed_rev BIGINT NOT NULL DEFAULT 0');
PREPARE stmt FROM @ddl; EXECUTE stmt; DEALLOCATE PREPARE stmt;

SET @ddl = IF(EXISTS(SELECT 1 FROM information_schema.columns WHERE table_schema=DATABASE() AND table_name='forward_chain' AND column_name='policy_epoch'),
  'SELECT 1', 'ALTER TABLE forward_chain ADD COLUMN policy_epoch BIGINT NOT NULL DEFAULT 0');
PREPARE stmt FROM @ddl; EXECUTE stmt; DEALLOCATE PREPARE stmt;

CREATE TABLE IF NOT EXISTS `engine_operation` (
  `op_id` varchar(64) NOT NULL,
  `owner_kind` varchar(16) NOT NULL,
  `owner_id` bigint NOT NULL,
  `rev` bigint NOT NULL,
  `expected_rev` bigint NOT NULL DEFAULT 0,
  `operation_kind` varchar(24) NOT NULL,
  `phase` varchar(32) NOT NULL,
  `old_plan` longtext NULL,
  `new_plan` longtext NULL,
  `error` longtext NULL,
  `retry_at` bigint NOT NULL DEFAULT 0,
  `updated_at` bigint NOT NULL DEFAULT 0,
  PRIMARY KEY (`op_id`),
  UNIQUE KEY `uk_engine_op_owner_rev` (`owner_kind`, `owner_id`, `rev`),
  KEY `idx_engine_op_phase_retry` (`phase`, `retry_at`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE IF NOT EXISTS `engine_operation_node` (
  `op_id` varchar(64) NOT NULL,
  `node_id` bigint NOT NULL,
  `session_id` varchar(64) NULL,
  `boot_id` varchar(64) NULL,
  `expected_digest` varchar(96) NULL,
  `actual_digest` varchar(96) NULL,
  `phase` varchar(32) NOT NULL,
  `ack` tinyint(1) NOT NULL DEFAULT 0,
  `retry_count` int NOT NULL DEFAULT 0,
  `error` longtext NULL,
  `updated_at` bigint NOT NULL DEFAULT 0,
  PRIMARY KEY (`op_id`, `node_id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE IF NOT EXISTS `engine_resource` (
  `node_id` bigint NOT NULL,
  `resource_id` varchar(128) NOT NULL,
  `owner_kind` varchar(16) NOT NULL,
  `owner_id` bigint NOT NULL,
  `generation` bigint NOT NULL DEFAULT 0,
  `suffix_hash` varchar(64) NULL,
  `role` varchar(16) NOT NULL,
  `protocol` varchar(12) NOT NULL,
  `family` int NOT NULL DEFAULT 4,
  `listen_ip` varchar(64) NULL,
  `port` int NOT NULL,
  `engine` varchar(16) NOT NULL DEFAULT 'nftables',
  `state` varchar(24) NOT NULL,
  `lease_until` bigint NOT NULL DEFAULT 0,
  `meter_epoch` bigint NOT NULL DEFAULT 0,
  `binding_id` varchar(64) NULL,
  `updated_at` bigint NOT NULL DEFAULT 0,
  PRIMARY KEY (`node_id`, `resource_id`),
  KEY `idx_engine_res_owner` (`owner_kind`, `owner_id`),
  KEY `idx_engine_res_node_port` (`node_id`, `port`),
  KEY `idx_engine_res_state` (`state`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE IF NOT EXISTS `node_port_reservation` (
  `node_id` bigint NOT NULL,
  `port` int NOT NULL,
  `owner_kind` varchar(16) NOT NULL,
  `owner_id` bigint NOT NULL,
  `reservation_id` varchar(64) NOT NULL,
  `phase` varchar(24) NOT NULL,
  `updated_at` bigint NOT NULL DEFAULT 0,
  PRIMARY KEY (`node_id`, `port`),
  KEY `idx_port_res_owner` (`owner_kind`, `owner_id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE IF NOT EXISTS `engine_usage_binding` (
  `binding_id` varchar(64) NOT NULL,
  `owner_kind` varchar(16) NOT NULL,
  `owner_id` bigint NOT NULL,
  `forward_id` bigint NULL,
  `user_id` bigint NULL,
  `user_tunnel_id` bigint NULL,
  `tunnel_id` bigint NULL,
  `node_id` bigint NOT NULL,
  `meter_basis` varchar(32) NOT NULL DEFAULT 'nft_ip_bytes',
  `traffic_ratio` decimal(10,1) NOT NULL DEFAULT 1.0,
  `flow_mode` int NOT NULL DEFAULT 1,
  `settled_period` int NULL,
  `valid_from` bigint NOT NULL DEFAULT 0,
  `valid_to` bigint NULL,
  `settlement_status` varchar(24) NOT NULL DEFAULT 'ACTIVE',
  `created_at` bigint NOT NULL DEFAULT 0,
  `updated_at` bigint NOT NULL DEFAULT 0,
  PRIMARY KEY (`binding_id`),
  KEY `idx_usage_bind_owner` (`owner_kind`, `owner_id`),
  KEY `idx_usage_bind_status` (`settlement_status`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE IF NOT EXISTS `engine_usage_cursor` (
  `node_id` bigint NOT NULL,
  `resource_id` varchar(128) NOT NULL,
  `meter_epoch` bigint NOT NULL,
  `last_seq` bigint NOT NULL DEFAULT 0,
  `raw_d` varchar(32) NOT NULL DEFAULT '0',
  `raw_u` varchar(32) NOT NULL DEFAULT '0',
  `charged_d` bigint NOT NULL DEFAULT 0,
  `charged_u` bigint NOT NULL DEFAULT 0,
  `meter_basis` varchar(32) NOT NULL DEFAULT 'nft_ip_bytes',
  `binding_id` varchar(64) NULL,
  `last_digest` varchar(96) NULL,
  `finalized` tinyint(1) NOT NULL DEFAULT 0,
  `updated_at` bigint NOT NULL DEFAULT 0,
  PRIMARY KEY (`node_id`, `resource_id`, `meter_epoch`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

-- Stage 1 nftables 事务、命令追踪、所有权版本下限与资源扩展列
SET @ddl = IF(EXISTS(SELECT 1 FROM information_schema.columns WHERE table_schema=DATABASE() AND table_name='engine_operation' AND column_name='policy_epoch'),
  'SELECT 1', 'ALTER TABLE engine_operation ADD COLUMN policy_epoch BIGINT NOT NULL DEFAULT 0');
PREPARE stmt FROM @ddl; EXECUTE stmt; DEALLOCATE PREPARE stmt;

SET @ddl = IF(EXISTS(SELECT 1 FROM information_schema.columns WHERE table_schema=DATABASE() AND table_name='engine_operation' AND column_name='request_digest'),
  'SELECT 1', 'ALTER TABLE engine_operation ADD COLUMN request_digest VARCHAR(96) NULL');
PREPARE stmt FROM @ddl; EXECUTE stmt; DEALLOCATE PREPARE stmt;

SET @ddl = IF(EXISTS(SELECT 1 FROM information_schema.columns WHERE table_schema=DATABASE() AND table_name='engine_operation' AND column_name='failure_category'),
  'SELECT 1', 'ALTER TABLE engine_operation ADD COLUMN failure_category VARCHAR(32) NULL');
PREPARE stmt FROM @ddl; EXECUTE stmt; DEALLOCATE PREPARE stmt;

SET @ddl = IF(EXISTS(SELECT 1 FROM information_schema.columns WHERE table_schema=DATABASE() AND table_name='engine_operation' AND column_name='idempotency_key'),
  'SELECT 1', 'ALTER TABLE engine_operation ADD COLUMN idempotency_key VARCHAR(128) NULL');
PREPARE stmt FROM @ddl; EXECUTE stmt; DEALLOCATE PREPARE stmt;

SET @ddl = IF(EXISTS(SELECT 1 FROM information_schema.columns WHERE table_schema=DATABASE() AND table_name='engine_operation' AND column_name='claim_until'),
  'SELECT 1', 'ALTER TABLE engine_operation ADD COLUMN claim_until BIGINT NOT NULL DEFAULT 0');
PREPARE stmt FROM @ddl; EXECUTE stmt; DEALLOCATE PREPARE stmt;

SET @ddl = IF(EXISTS(SELECT 1 FROM information_schema.columns WHERE table_schema=DATABASE() AND table_name='engine_operation' AND column_name='attempt_count'),
  'SELECT 1', 'ALTER TABLE engine_operation ADD COLUMN attempt_count INT NOT NULL DEFAULT 0');
PREPARE stmt FROM @ddl; EXECUTE stmt; DEALLOCATE PREPARE stmt;

CREATE TABLE IF NOT EXISTS engine_switch (
  owner_kind VARCHAR(16) NOT NULL,
  owner_id BIGINT NOT NULL,
  task_id VARCHAR(64) NOT NULL,
  target_engine VARCHAR(16) NOT NULL,
  phase VARCHAR(32) NOT NULL,
  revision BIGINT NOT NULL,
  started_at BIGINT NOT NULL,
  updated_at BIGINT NOT NULL,
  finished_at BIGINT NULL,
  node_details LONGTEXT NOT NULL,
  PRIMARY KEY (owner_kind, owner_id),
  UNIQUE KEY uk_engine_switch_task (task_id),
  KEY idx_switch_pending (owner_kind, finished_at)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE IF NOT EXISTS `engine_operation_command` (
  `command_id` varchar(128) NOT NULL,
  `op_id` varchar(64) NOT NULL,
  `node_id` bigint NOT NULL,
  `action` varchar(24) NOT NULL,
  `step_id` varchar(32) NOT NULL DEFAULT '0',
  `session_id` varchar(64) NULL,
  `boot_id` varchar(64) NULL,
  `request_digest` varchar(96) NULL,
  `expected_digest` varchar(96) NULL,
  `actual_digest` varchar(96) NULL,
  `phase` varchar(32) NOT NULL,
  `failure_code` varchar(48) NULL,
  `failure_category` varchar(32) NULL,
  `attempt_count` int NOT NULL DEFAULT 0,
  `next_retry_at` bigint NOT NULL DEFAULT 0,
  `last_receipt` longtext NULL,
  `updated_at` bigint NOT NULL DEFAULT 0,
  PRIMARY KEY (`command_id`),
  KEY `idx_eoc_op` (`op_id`),
  KEY `idx_eoc_phase_retry` (`phase`, `next_retry_at`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

SET @ddl = IF(EXISTS(SELECT 1 FROM information_schema.columns WHERE table_schema=DATABASE() AND table_name='engine_resource' AND column_name='policy_epoch'),
  'SELECT 1', 'ALTER TABLE engine_resource ADD COLUMN policy_epoch BIGINT NOT NULL DEFAULT 0');
PREPARE stmt FROM @ddl; EXECUTE stmt; DEALLOCATE PREPARE stmt;

SET @ddl = IF(EXISTS(SELECT 1 FROM information_schema.columns WHERE table_schema=DATABASE() AND table_name='engine_resource' AND column_name='token'),
  'SELECT 1', 'ALTER TABLE engine_resource ADD COLUMN token INT NOT NULL DEFAULT 0');
PREPARE stmt FROM @ddl; EXECUTE stmt; DEALLOCATE PREPARE stmt;

SET @ddl = IF(EXISTS(SELECT 1 FROM information_schema.columns WHERE table_schema=DATABASE() AND table_name='engine_resource' AND column_name='service_name'),
  'SELECT 1', 'ALTER TABLE engine_resource ADD COLUMN service_name VARCHAR(128) NULL');
PREPARE stmt FROM @ddl; EXECUTE stmt; DEALLOCATE PREPARE stmt;

SET @ddl = IF(EXISTS(SELECT 1 FROM information_schema.columns WHERE table_schema=DATABASE() AND table_name='engine_resource' AND column_name='target_json'),
  'SELECT 1', 'ALTER TABLE engine_resource ADD COLUMN target_json LONGTEXT NULL');
PREPARE stmt FROM @ddl; EXECUTE stmt; DEALLOCATE PREPARE stmt;

SET @ddl = IF(EXISTS(SELECT 1 FROM information_schema.columns WHERE table_schema=DATABASE() AND table_name='engine_resource' AND column_name='allowed_peers_json'),
  'SELECT 1', 'ALTER TABLE engine_resource ADD COLUMN allowed_peers_json LONGTEXT NULL');
PREPARE stmt FROM @ddl; EXECUTE stmt; DEALLOCATE PREPARE stmt;

SET @ddl = IF(EXISTS(SELECT 1 FROM information_schema.columns WHERE table_schema=DATABASE() AND table_name='engine_resource' AND column_name='probe_port'),
  'SELECT 1', 'ALTER TABLE engine_resource ADD COLUMN probe_port INT NOT NULL DEFAULT 0');
PREPARE stmt FROM @ddl; EXECUTE stmt; DEALLOCATE PREPARE stmt;

SET @ddl = IF(EXISTS(SELECT 1 FROM information_schema.columns WHERE table_schema=DATABASE() AND table_name='engine_resource' AND column_name='probe_service'),
  'SELECT 1', 'ALTER TABLE engine_resource ADD COLUMN probe_service VARCHAR(128) NULL');
PREPARE stmt FROM @ddl; EXECUTE stmt; DEALLOCATE PREPARE stmt;

SET @ddl = IF(EXISTS(SELECT 1 FROM information_schema.columns WHERE table_schema=DATABASE() AND table_name='engine_resource' AND column_name='op_id'),
  'SELECT 1', 'ALTER TABLE engine_resource ADD COLUMN op_id VARCHAR(64) NULL');
PREPARE stmt FROM @ddl; EXECUTE stmt; DEALLOCATE PREPARE stmt;

SET @ddl = IF(EXISTS(SELECT 1 FROM information_schema.columns WHERE table_schema=DATABASE() AND table_name='node_port_reservation' AND column_name='resource_ref'),
  'SELECT 1', 'ALTER TABLE node_port_reservation ADD COLUMN resource_ref VARCHAR(128) NULL');
PREPARE stmt FROM @ddl; EXECUTE stmt; DEALLOCATE PREPARE stmt;

SET @ddl = IF(EXISTS(SELECT 1 FROM information_schema.columns WHERE table_schema=DATABASE() AND table_name='engine_usage_cursor' AND column_name='instance_id'),
  'SELECT 1', 'ALTER TABLE engine_usage_cursor ADD COLUMN instance_id VARCHAR(32) NULL');
PREPARE stmt FROM @ddl; EXECUTE stmt; DEALLOCATE PREPARE stmt;

CREATE TABLE IF NOT EXISTS `engine_owner_floor` (
  `owner_kind` varchar(16) NOT NULL,
  `owner_id` bigint NOT NULL,
  `max_rev` bigint NOT NULL DEFAULT 0,
  `max_policy_epoch` bigint NOT NULL DEFAULT 0,
  `updated_at` bigint NOT NULL DEFAULT 0,
  PRIMARY KEY (`owner_kind`, `owner_id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

SET @ddl = IF(EXISTS(SELECT 1 FROM information_schema.columns WHERE table_schema=DATABASE() AND table_name='engine_resource' AND column_name='meter_blocked'),
  'SELECT 1', 'ALTER TABLE engine_resource ADD COLUMN meter_blocked TINYINT(1) NOT NULL DEFAULT 0');
PREPARE stmt FROM @ddl; EXECUTE stmt; DEALLOCATE PREPARE stmt;

-- GOST listeners are accounted for by the business rows. Remove only the
-- historical synthetic reservations that do not protect an engine resource.
DELETE p FROM node_port_reservation p
LEFT JOIN engine_resource r ON r.node_id=p.node_id AND r.port=p.port
WHERE r.resource_id IS NULL AND p.resource_ref IS NULL AND p.phase='ACTIVE'
  AND ((p.owner_kind='forward' AND p.reservation_id IN (CONCAT('mig-f-in-',p.owner_id),CONCAT('mig-f-out-',p.owner_id)))
    OR (p.owner_kind='chain' AND p.reservation_id=CONCAT('mig-c-in-',p.owner_id)));

SET @ddl = IF(EXISTS(SELECT 1 FROM information_schema.statistics WHERE table_schema=DATABASE() AND table_name='node_port_reservation' AND index_name='idx_port_reservation_id'),
  'SELECT 1', 'ALTER TABLE node_port_reservation ADD INDEX idx_port_reservation_id (reservation_id)');
PREPARE stmt FROM @ddl; EXECUTE stmt; DEALLOCATE PREPARE stmt;
SET @ddl = IF(EXISTS(SELECT 1 FROM information_schema.statistics WHERE table_schema=DATABASE() AND table_name='node_port_reservation' AND index_name='idx_port_resource_ref'),
  'SELECT 1', 'ALTER TABLE node_port_reservation ADD INDEX idx_port_resource_ref (resource_ref,phase)');
PREPARE stmt FROM @ddl; EXECUTE stmt; DEALLOCATE PREPARE stmt;
SET @ddl = IF(EXISTS(SELECT 1 FROM information_schema.statistics WHERE table_schema=DATABASE() AND table_name='engine_resource' AND index_name='idx_engine_lease'),
  'SELECT 1', 'ALTER TABLE engine_resource ADD INDEX idx_engine_lease (engine,state,lease_until)');
PREPARE stmt FROM @ddl; EXECUTE stmt; DEALLOCATE PREPARE stmt;

-- Only remove the four accidental node columns as a group.
SET @ddl = IF((SELECT COUNT(*) FROM information_schema.columns WHERE table_schema=DATABASE() AND table_name='speed_limit'
  AND column_name IN ('nft_enabled','nft_admin_state','nft_policy_epoch','nft_capability_json'))=4,
  'ALTER TABLE `speed_limit` DROP COLUMN nft_enabled, DROP COLUMN nft_admin_state, DROP COLUMN nft_policy_epoch, DROP COLUMN nft_capability_json','SELECT 1');
PREPARE stmt FROM @ddl; EXECUTE stmt; DEALLOCATE PREPARE stmt;
SET @ddl = IF((SELECT COUNT(*) FROM information_schema.columns WHERE table_schema=DATABASE() AND table_name='user'
  AND column_name IN ('nft_enabled','nft_admin_state','nft_policy_epoch','nft_capability_json'))=4,
  'ALTER TABLE `user` DROP COLUMN nft_enabled, DROP COLUMN nft_admin_state, DROP COLUMN nft_policy_epoch, DROP COLUMN nft_capability_json','SELECT 1');
PREPARE stmt FROM @ddl; EXECUTE stmt; DEALLOCATE PREPARE stmt;
