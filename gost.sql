-- phpMyAdmin SQL Dump
-- version 5.2.0
-- https://www.phpmyadmin.net/
--
-- 主机： localhost
-- 生成日期： 2025-08-14 21:52:52
-- 服务器版本： 5.7.40-log
-- PHP 版本： 7.4.33

SET SQL_MODE = "NO_AUTO_VALUE_ON_ZERO";
START TRANSACTION;
SET time_zone = "+00:00";


/*!40101 SET @OLD_CHARACTER_SET_CLIENT=@@CHARACTER_SET_CLIENT */;
/*!40101 SET @OLD_CHARACTER_SET_RESULTS=@@CHARACTER_SET_RESULTS */;
/*!40101 SET @OLD_COLLATION_CONNECTION=@@COLLATION_CONNECTION */;
/*!40101 SET NAMES utf8mb4 */;

--
-- 数据库： `gost`
--

-- --------------------------------------------------------

--
-- 表的结构 `forward`
--

CREATE TABLE `forward` (
  `id` int(10) NOT NULL,
  `user_id` int(10) NOT NULL,
  `user_name` varchar(100) NOT NULL,
  `name` varchar(100) NOT NULL,
  `tunnel_id` int(10) NOT NULL,
  `in_port` int(10) NOT NULL,
  `out_port` int(10) DEFAULT NULL,
  `remote_addr` longtext NOT NULL,
  `strategy` varchar(100) NOT NULL DEFAULT 'fifo',
  `probe_mode` varchar(12) NOT NULL DEFAULT 'tcp',
  `udp_echo_port` int(10) NOT NULL DEFAULT '19302',
  `target_health_config` longtext NULL,
  `interface_name` varchar(200) DEFAULT NULL,
  `in_flow` bigint(20) NOT NULL DEFAULT '0',
  `out_flow` bigint(20) NOT NULL DEFAULT '0',
  `created_time` bigint(20) NOT NULL,
  `updated_time` bigint(20) NOT NULL,
  `status` int(10) NOT NULL,
  `inx` int(10) NOT NULL DEFAULT '0',
  `nft_target_family` tinyint NULL DEFAULT NULL,
  `forward_engine` varchar(16) NOT NULL DEFAULT 'gost',
  `effective_engine` varchar(16) NOT NULL DEFAULT 'gost',
  `desired_rev` bigint(20) NOT NULL DEFAULT '0',
  `confirmed_rev` bigint(20) NOT NULL DEFAULT '0',
  `policy_epoch` bigint(20) NOT NULL DEFAULT '0'
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

-- --------------------------------------------------------

--
-- 表的结构 `node`
--

CREATE TABLE `node` (
  `id` int(10) NOT NULL,
  `name` varchar(100) NOT NULL,
  `secret` varchar(100) NOT NULL,
  `ip` longtext,
  `server_ip` varchar(100) NOT NULL,
  `port_sta` int(10) NOT NULL,
  `port_end` int(10) NOT NULL,
  `version` varchar(100) DEFAULT NULL,
  `last_online_time` bigint(20) DEFAULT NULL,
  `last_offline_time` bigint(20) DEFAULT NULL,
  `http` int(10) NOT NULL DEFAULT '0',
  `tls` int(10) NOT NULL DEFAULT '0',
  `socks` int(10) NOT NULL DEFAULT '0',
  `created_time` bigint(20) NOT NULL,
  `updated_time` bigint(20) DEFAULT NULL,
  `telegram_chat_id` varchar(64) NULL,
  `telegram_bound_time` bigint(20) NULL,
  `telegram_notify_enabled` tinyint(1) NOT NULL DEFAULT 0,
  `telegram_notify_expire_days` int(10) NOT NULL DEFAULT 3,
  `telegram_notify_remain_flow_gb` int(10) NOT NULL DEFAULT 5,
  UNIQUE KEY `uk_user_telegram_chat_id` (`telegram_chat_id`),
  `nft_enabled` tinyint(1) NOT NULL DEFAULT '0',
  `nft_admin_state` varchar(16) NOT NULL DEFAULT 'OFF',
  `nft_policy_epoch` bigint(20) NOT NULL DEFAULT '0',
  `nft_capability_json` longtext NULL,
  `nft_local_ip` varchar(45) DEFAULT NULL,
  `nft_exit_ip` varchar(45) DEFAULT NULL,
  `status` int(10) NOT NULL
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

-- --------------------------------------------------------

--
-- 表的结构 `speed_limit`
--

CREATE TABLE `speed_limit` (
  `id` int(10) NOT NULL,
  `name` varchar(100) NOT NULL,
  `speed` int(10) NOT NULL,
  `tunnel_id` int(10) NOT NULL,
  `tunnel_name` varchar(100) NOT NULL,
  `created_time` bigint(20) NOT NULL,
  `updated_time` bigint(20) DEFAULT NULL,
  `telegram_chat_id` varchar(64) NULL,
  `telegram_bound_time` bigint(20) NULL,
  `telegram_notify_enabled` tinyint(1) NOT NULL DEFAULT 0,
  `telegram_notify_expire_days` int(10) NOT NULL DEFAULT 3,
  `telegram_notify_remain_flow_gb` int(10) NOT NULL DEFAULT 5,
  UNIQUE KEY `uk_user_telegram_chat_id` (`telegram_chat_id`),
  `status` int(10) NOT NULL
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

-- --------------------------------------------------------

--
-- 表的结构 `statistics_flow`
--

CREATE TABLE `statistics_flow` (
  `id` bigint(20) NOT NULL,
  `user_id` int(10) NOT NULL,
  `flow` bigint(20) NOT NULL,
  `total_flow` bigint(20) NOT NULL,
  `time` varchar(100) NOT NULL,
  `created_time` bigint(20) NOT NULL
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

-- --------------------------------------------------------

--
-- 表的结构 `tunnel`
--

CREATE TABLE `tunnel` (
  `id` int(10) NOT NULL,
  `name` varchar(100) NOT NULL,
  `traffic_ratio` decimal(10,1) NOT NULL DEFAULT '1.0',
  `in_node_id` int(10) NOT NULL,
  `in_ip` varchar(100) NOT NULL,
  `out_node_id` int(10) NOT NULL,
  `out_ip` varchar(100) NOT NULL,
  `type` int(10) NOT NULL,
  `protocol` varchar(10) NOT NULL DEFAULT 'tls',
  `flow` int(10) NOT NULL,
  `tcp_listen_addr` varchar(100) NOT NULL DEFAULT '[::]',
  `udp_listen_addr` varchar(100) NOT NULL DEFAULT '[::]',
  `interface_name` varchar(200) DEFAULT NULL,
  `created_time` bigint(20) NOT NULL,
  `updated_time` bigint(20) NOT NULL,
  `status` int(10) NOT NULL
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

-- --------------------------------------------------------

--
-- 表的结构 `user`
--

CREATE TABLE `user` (
  telegram_next_send_at BIGINT NOT NULL DEFAULT 0,
  `id` int(10) NOT NULL,
  `user` varchar(100) NOT NULL,
  `pwd` varchar(100) NOT NULL,
  `subscription_hash` varchar(64) NULL,
  UNIQUE KEY ux_user_login (`user`),
  `role_id` int(10) NOT NULL,
  `exp_time` bigint(20) NOT NULL,
  `flow` bigint(20) NOT NULL,
  `in_flow` bigint(20) NOT NULL DEFAULT '0',
  `out_flow` bigint(20) NOT NULL DEFAULT '0',
  `flow_reset_time` bigint(20) NOT NULL,
  `settled_period` int NULL,
  `num` int(10) NOT NULL,
  `created_time` bigint(20) NOT NULL,
  `updated_time` bigint(20) DEFAULT NULL,
  `telegram_chat_id` varchar(64) NULL,
  `telegram_bound_time` bigint(20) NULL,
  `telegram_notify_enabled` tinyint(1) NOT NULL DEFAULT 0,
  `telegram_notify_expire_days` int(10) NOT NULL DEFAULT 3,
  `telegram_notify_remain_flow_gb` int(10) NOT NULL DEFAULT 5,
  UNIQUE KEY `uk_user_telegram_chat_id` (`telegram_chat_id`),
  `status` int(10) NOT NULL
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

--
-- 转存表中的数据 `user`
--

INSERT INTO `user` (`id`, `user`, `pwd`, `role_id`, `exp_time`, `flow`, `in_flow`, `out_flow`, `flow_reset_time`, `num`, `created_time`, `updated_time`, `status`) VALUES
(1, 'admin_user', '!bootstrap', 0, 2727251700000, 99999, 0, 0, 1, 99999, 1748914865000, 1754011744252, 1);

-- --------------------------------------------------------

--
-- 表的结构 `user_tunnel`
--

CREATE TABLE `user_tunnel` (
  `id` int(10) NOT NULL,
  `user_id` int(10) NOT NULL,
  `tunnel_id` int(10) NOT NULL,
  `speed_id` int(10) DEFAULT NULL,
  `num` int(10) NOT NULL,
  `flow` bigint(20) NOT NULL,
  `in_flow` bigint(20) NOT NULL DEFAULT '0',
  `out_flow` bigint(20) NOT NULL DEFAULT '0',
  `flow_reset_time` bigint(20) NOT NULL,
  `settled_period` int NULL,
  `exp_time` bigint(20) NOT NULL,
  `allow_nft_network_accounting` tinyint(1) NOT NULL DEFAULT '0',
  `status` int(10) NOT NULL
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

-- --------------------------------------------------------

--
-- 表的结构 `vite_config`
--

CREATE TABLE `vite_config` (
  `id` int(10) NOT NULL,
  `name` varchar(200) NOT NULL,
  `value` varchar(200) NOT NULL,
  `time` bigint(20) NOT NULL
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

--
-- 转存表中的数据 `vite_config`
--

INSERT INTO `vite_config` (`id`, `name`, `value`, `time`) VALUES
(1, 'app_name', 'FluxChain', 1755147963000);

--
-- 转储表的索引
--

--
-- 表的索引 `forward`
--
ALTER TABLE `forward`
  ADD PRIMARY KEY (`id`);

--
-- 表的索引 `node`
--
ALTER TABLE `node`
  ADD PRIMARY KEY (`id`);

--
-- 表的索引 `speed_limit`
--
ALTER TABLE `speed_limit`
  ADD PRIMARY KEY (`id`);

--
-- 表的索引 `statistics_flow`
--
ALTER TABLE `statistics_flow`
  ADD PRIMARY KEY (`id`);

--
-- 表的索引 `tunnel`
--
ALTER TABLE `tunnel`
  ADD PRIMARY KEY (`id`);

--
-- 表的索引 `user`
--
ALTER TABLE `user`
  ADD PRIMARY KEY (`id`);

--
-- 表的索引 `user_tunnel`
--
ALTER TABLE `user_tunnel`
  ADD PRIMARY KEY (`id`);

--
-- 表的索引 `vite_config`
--
ALTER TABLE `vite_config`
  ADD PRIMARY KEY (`id`),
  ADD UNIQUE KEY `name` (`name`);

--
-- 在导出的表使用AUTO_INCREMENT
--

--
-- 使用表AUTO_INCREMENT `forward`
--
ALTER TABLE `forward`
  MODIFY `id` int(10) NOT NULL AUTO_INCREMENT, AUTO_INCREMENT=1;

--
-- 使用表AUTO_INCREMENT `node`
--
ALTER TABLE `node`
  MODIFY `id` int(10) NOT NULL AUTO_INCREMENT, AUTO_INCREMENT=1;

--
-- 使用表AUTO_INCREMENT `speed_limit`
--
ALTER TABLE `speed_limit`
  MODIFY `id` int(10) NOT NULL AUTO_INCREMENT, AUTO_INCREMENT=1;

--
-- 使用表AUTO_INCREMENT `statistics_flow`
--
ALTER TABLE `statistics_flow`
  MODIFY `id` bigint(20) NOT NULL AUTO_INCREMENT, AUTO_INCREMENT=1;

--
-- 使用表AUTO_INCREMENT `tunnel`
--
ALTER TABLE `tunnel`
  MODIFY `id` int(10) NOT NULL AUTO_INCREMENT, AUTO_INCREMENT=1;

--
-- 使用表AUTO_INCREMENT `user`
--
ALTER TABLE `user`
  MODIFY `id` int(10) NOT NULL AUTO_INCREMENT, AUTO_INCREMENT=1;

--
-- 使用表AUTO_INCREMENT `user_tunnel`
--
ALTER TABLE `user_tunnel`
  MODIFY `id` int(10) NOT NULL AUTO_INCREMENT, AUTO_INCREMENT=1;

--
-- 使用表AUTO_INCREMENT `vite_config`
--
ALTER TABLE `vite_config`
  MODIFY `id` int(10) NOT NULL AUTO_INCREMENT, AUTO_INCREMENT=1;
COMMIT;

/*!40101 SET CHARACTER_SET_CLIENT=@OLD_CHARACTER_SET_CLIENT */;
/*!40101 SET CHARACTER_SET_RESULTS=@OLD_CHARACTER_SET_RESULTS */;
/*!40101 SET COLLATION_CONNECTION=@OLD_COLLATION_CONNECTION */;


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
  `chain_engine` varchar(16) NOT NULL DEFAULT 'gost',
  `effective_engine` varchar(16) NOT NULL DEFAULT 'gost',
  `desired_rev` bigint NOT NULL DEFAULT 0,
  `confirmed_rev` bigint NOT NULL DEFAULT 0,
  `policy_epoch` bigint NOT NULL DEFAULT 0,
  PRIMARY KEY (`id`),
  UNIQUE KEY `uk_forward_chain_entry_port` (`in_node_id`, `in_port`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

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

CREATE TABLE IF NOT EXISTS tunnel_sync (
 tunnel_id BIGINT NOT NULL, forward_id BIGINT NOT NULL, generation CHAR(36) NOT NULL, last_attempt BIGINT NOT NULL DEFAULT 0,
 PRIMARY KEY(tunnel_id,forward_id)
) ENGINE=InnoDB;
CREATE TABLE IF NOT EXISTS chain_cleanup (
 chain_id BIGINT NOT NULL PRIMARY KEY, kind VARCHAR(16) NOT NULL, resources LONGTEXT NOT NULL,
 previous_config LONGTEXT NULL
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE IF NOT EXISTS limiter_cleanup (
 node_id BIGINT NOT NULL, limiter_id BIGINT NOT NULL, version CHAR(36) NOT NULL,
 PRIMARY KEY(node_id,limiter_id)
) ENGINE=InnoDB;

-- Telegram Bot 配置表（单行配置 id = 1）
CREATE TABLE IF NOT EXISTS `telegram_config` (
  notify_epoch BIGINT NOT NULL DEFAULT 0,
  notify_auth_failed TINYINT NOT NULL DEFAULT 0,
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

CREATE TABLE IF NOT EXISTS `telegram_user_alert_log` (
  `alert_key` varchar(128) NOT NULL,
  `last_sent_time` bigint NOT NULL,
  PRIMARY KEY (`alert_key`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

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

-- nftables 内核转发编排、预留、资源与累计计量表
CREATE TABLE IF NOT EXISTS `engine_operation` (
  `op_id` varchar(64) NOT NULL,
  `owner_kind` varchar(16) NOT NULL,
  `owner_id` bigint NOT NULL,
  `rev` bigint NOT NULL,
  `expected_rev` bigint NOT NULL DEFAULT 0,
  `policy_epoch` bigint NOT NULL DEFAULT 0,
  `operation_kind` varchar(24) NOT NULL,
  `phase` varchar(32) NOT NULL,
  `request_digest` varchar(96) NULL,
  `failure_category` varchar(32) NULL,
  `idempotency_key` varchar(128) NULL,
  `claim_until` bigint NOT NULL DEFAULT 0,
  `attempt_count` int NOT NULL DEFAULT 0,
  `old_plan` longtext NULL,
  `new_plan` longtext NULL,
  `error` longtext NULL,
  `retry_at` bigint NOT NULL DEFAULT 0,
  `updated_at` bigint NOT NULL DEFAULT 0,
  PRIMARY KEY (`op_id`),
  UNIQUE KEY `uk_engine_op_owner_rev` (`owner_kind`, `owner_id`, `rev`),
  KEY `idx_engine_op_phase_retry` (`phase`, `retry_at`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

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
  `policy_epoch` bigint NOT NULL DEFAULT 0,
  `token` int NOT NULL DEFAULT 0,
  `suffix_hash` varchar(64) NULL,
  `role` varchar(16) NOT NULL,
  `protocol` varchar(12) NOT NULL,
  `family` int NOT NULL DEFAULT 4,
  `listen_ip` varchar(64) NULL,
  `port` int NOT NULL,
  `service_name` varchar(128) NULL,
  `target_json` longtext NULL,
  `allowed_peers_json` longtext NULL,
  `probe_port` int NOT NULL DEFAULT 0,
  `probe_service` varchar(128) NULL,
  `op_id` varchar(64) NULL,
  `engine` varchar(16) NOT NULL DEFAULT 'nftables',
  `state` varchar(24) NOT NULL,
  `lease_until` bigint NOT NULL DEFAULT 0,
  `meter_blocked` tinyint(1) NOT NULL DEFAULT 0,
  `meter_epoch` bigint NOT NULL DEFAULT 0,
  `binding_id` varchar(64) NULL,
  `updated_at` bigint NOT NULL DEFAULT 0,
  PRIMARY KEY (`node_id`, `resource_id`),
  KEY `idx_engine_res_owner` (`owner_kind`, `owner_id`),
  KEY `idx_engine_res_node_port` (`node_id`, `port`),
  KEY `idx_engine_lease` (`engine`, `state`, `lease_until`),
  KEY `idx_engine_res_state` (`state`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE IF NOT EXISTS `node_port_reservation` (
  `node_id` bigint NOT NULL,
  `port` int NOT NULL,
  `owner_kind` varchar(16) NOT NULL,
  `owner_id` bigint NOT NULL,
  `reservation_id` varchar(64) NOT NULL,
  `resource_ref` varchar(128) NULL,
  `phase` varchar(24) NOT NULL,
  `updated_at` bigint NOT NULL DEFAULT 0,
  PRIMARY KEY (`node_id`, `port`),
  KEY `idx_port_reservation_id` (`reservation_id`),
  KEY `idx_port_resource_ref` (`resource_ref`, `phase`),
  KEY `idx_port_res_owner` (`owner_kind`, `owner_id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE IF NOT EXISTS `engine_owner_floor` (
  `owner_kind` varchar(16) NOT NULL,
  `owner_id` bigint NOT NULL,
  `max_rev` bigint NOT NULL DEFAULT 0,
  `max_policy_epoch` bigint NOT NULL DEFAULT 0,
  `updated_at` bigint NOT NULL DEFAULT 0,
  PRIMARY KEY (`owner_kind`, `owner_id`)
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
  `instance_id` varchar(32) NULL,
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
