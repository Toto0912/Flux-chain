ALTER TABLE engine_usage_binding
 ADD COLUMN source_version VARCHAR(12) NOT NULL DEFAULT 'unknown',
 ADD COLUMN legacy_status VARCHAR(24) DEFAULT NULL,
 ADD COLUMN migration_batch VARCHAR(64) DEFAULT NULL;

CREATE TABLE v2_origin (
 id TINYINT NOT NULL,
 source_version VARCHAR(12) NOT NULL,
 frozen_at BIGINT NOT NULL,
 batch VARCHAR(64) NOT NULL,
 plan_digest VARCHAR(64) NOT NULL,
 backup_ref VARCHAR(64) NOT NULL,
 build_id VARCHAR(80) NOT NULL,
 PRIMARY KEY (id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE rule_intent (
 owner_kind VARCHAR(16) NOT NULL,
 owner_id BIGINT NOT NULL,
 intent VARCHAR(16) NOT NULL,
 reason VARCHAR(48) NOT NULL,
 policy_epoch BIGINT NOT NULL,
 scope_ref VARCHAR(128) DEFAULT NULL,
 run_mode VARCHAR(16) NOT NULL DEFAULT 'default',
 mode_epoch BIGINT NOT NULL DEFAULT 1,
 updated_at BIGINT NOT NULL,
 PRIMARY KEY (owner_kind,owner_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE node_authority_sync (
 node_id BIGINT NOT NULL,
 scope_kind VARCHAR(16) NOT NULL,
 scope_id BIGINT NOT NULL,
 mode_epoch BIGINT NOT NULL DEFAULT 1,
 mode VARCHAR(16) NOT NULL DEFAULT 'online',
 sync_rev BIGINT NOT NULL DEFAULT 1,
 applied_rev BIGINT NOT NULL DEFAULT 0,
 deny_rev BIGINT NOT NULL DEFAULT 0,
 approved_after BIGINT NOT NULL DEFAULT 0,
 due_at BIGINT DEFAULT NULL,
 next_refresh_at BIGINT DEFAULT NULL,
 state VARCHAR(24) NOT NULL,
 reason VARCHAR(96) DEFAULT NULL,
 attempt INT NOT NULL DEFAULT 0,
 pending MEDIUMTEXT,
 updated_at BIGINT NOT NULL,
 PRIMARY KEY (node_id,scope_kind,scope_id),
 KEY idx_scope_sync (scope_kind,scope_id,node_id),
 KEY idx_authority_due (state,due_at),
 KEY idx_authority_refresh (next_refresh_at,node_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE resource_authority (
 scope_key CHAR(64) NOT NULL,
 node_id BIGINT NOT NULL,
 instance_id VARCHAR(64) NOT NULL,
 owner_kind VARCHAR(16) NOT NULL,
 owner_id BIGINT NOT NULL,
 user_id BIGINT NOT NULL,
 grant_id BIGINT NOT NULL DEFAULT 0,
 resource_id VARCHAR(192) NOT NULL,
 generation BIGINT NOT NULL,
 policy_epoch BIGINT NOT NULL,
 path_rev BIGINT NOT NULL,
 member_digest CHAR(64) NOT NULL,
 purpose VARCHAR(20) NOT NULL,
 mode_epoch BIGINT NOT NULL,
 authority_rev BIGINT NOT NULL,
 applied_rev BIGINT NOT NULL DEFAULT 0,
 goal MEDIUMTEXT NOT NULL,
 effective MEDIUMTEXT,
 stop_decision MEDIUMTEXT,
 stop_proof MEDIUMTEXT,
 successes TEXT,
 receipt MEDIUMTEXT,
 planned_until BIGINT NOT NULL,
 applied_until BIGINT NOT NULL DEFAULT 0,
 blocked_at BIGINT DEFAULT NULL,
 verified_at BIGINT DEFAULT NULL,
 PRIMARY KEY (scope_key),
 KEY idx_authority_owner (owner_kind,owner_id,node_id),
 KEY idx_authority_user (user_id,planned_until),
 KEY idx_authority_grant (grant_id,planned_until),
 KEY idx_authority_member (node_id,generation)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE resource_preparation (
 scope_key CHAR(64) NOT NULL,
 command_id CHAR(64) NOT NULL,
 digest CHAR(64) NOT NULL,
 staged MEDIUMTEXT,
 outcome MEDIUMTEXT,
 published MEDIUMTEXT,
 state VARCHAR(16) NOT NULL,
 PRIMARY KEY (scope_key)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE authority_counter (
 installation_key CHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
 installation VARBINARY(96) NOT NULL,
 last_op_seq BIGINT NOT NULL,
 forward_high BIGINT NOT NULL,
 chain_high BIGINT NOT NULL,
 sites BIGINT NOT NULL,
 restore_pending LONGTEXT,
 seal CHAR(64) NOT NULL,
 PRIMARY KEY (installation_key)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE authority_operation (
 installation_key CHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
 op_seq BIGINT NOT NULL,
 root_id VARBINARY(96) NOT NULL,
 root_digest CHAR(64) NOT NULL,
 owner_kind VARCHAR(16) NOT NULL,
 owner_id BIGINT NOT NULL,
 purpose VARCHAR(32) NOT NULL,
 plan_digest CHAR(64) NOT NULL,
 updated_at BIGINT NOT NULL,
 PRIMARY KEY (installation_key,op_seq),
 UNIQUE KEY uk_authority_root (installation_key,root_id),
 KEY idx_authority_business (owner_kind,owner_id,purpose)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE authority_reclaim (
 site_key CHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
 installation_key CHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
 installation VARBINARY(96) NOT NULL,
 node_id BIGINT NOT NULL,
 instance_id VARBINARY(96) NOT NULL,
 ref_rev BIGINT NOT NULL DEFAULT 1,
 scanned_rev BIGINT NOT NULL DEFAULT 0,
 closed_through BIGINT NOT NULL DEFAULT 0,
 batch_no BIGINT NOT NULL DEFAULT 0,
 confirmed LONGTEXT,
 pending LONGTEXT,
 rejected LONGTEXT,
 confirm_due TINYINT NOT NULL DEFAULT 0,
 sweep_cursor VARCHAR(160) DEFAULT NULL,
 next_check BIGINT NOT NULL DEFAULT 0,
 last_confirmed BIGINT NOT NULL DEFAULT 0,
 reason VARCHAR(64) DEFAULT NULL,
 PRIMARY KEY (site_key),
 UNIQUE KEY uk_reclaim_site (installation_key,node_id,instance_id),
 KEY idx_reclaim_due (next_check,site_key)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE authority_member (
 installation_key CHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
 op_seq BIGINT NOT NULL,
 site_key CHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
 slot_key CHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
 op_id VARBINARY(96) NOT NULL,
 scope_key CHAR(64) CHARACTER SET ascii COLLATE ascii_bin DEFAULT NULL,
 generation BIGINT NOT NULL,
 intent_digest CHAR(64) DEFAULT NULL,
 plan MEDIUMTEXT NOT NULL,
 state VARCHAR(24) NOT NULL DEFAULT 'registered',
 updated_at BIGINT NOT NULL,
 PRIMARY KEY (installation_key,op_seq,site_key,slot_key,op_id),
 UNIQUE KEY uk_member_action (site_key,op_id,slot_key),
 KEY idx_member_sweep (site_key,op_seq,slot_key,op_id),
 KEY idx_member_binding (scope_key,op_seq)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE resource_step (
 site_key CHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
 op_seq BIGINT NOT NULL,
 command_id CHAR(64) NOT NULL,
 op_id VARCHAR(96) NOT NULL,
 intent_digest CHAR(64) NOT NULL,
 step_id VARCHAR(96) NOT NULL,
 node_id BIGINT NOT NULL,
 scope_key CHAR(64) NOT NULL,
 action VARCHAR(32) NOT NULL,
 target_rev BIGINT NOT NULL,
 digest CHAR(64) NOT NULL,
 decision MEDIUMTEXT NOT NULL,
 receipt MEDIUMTEXT,
 state VARCHAR(32) NOT NULL,
 updated_at BIGINT NOT NULL,
 PRIMARY KEY (command_id),
 KEY idx_resource_op (op_id,node_id),
 KEY idx_resource_step (scope_key,state),
 KEY idx_resource_close (site_key,op_seq,command_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE limiter_sync (
 node_id BIGINT NOT NULL,
 speed_id BIGINT NOT NULL,
 definition_rev BIGINT NOT NULL,
 applied_rev BIGINT NOT NULL DEFAULT 0,
 rate_mbps BIGINT NOT NULL,
 session_id VARCHAR(64) DEFAULT NULL,
 reason VARCHAR(96) DEFAULT NULL,
 next_retry_at BIGINT DEFAULT NULL,
 PRIMARY KEY (node_id,speed_id),
 KEY idx_limiter_due (next_retry_at)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE operation_request (
 actor_id BIGINT NOT NULL,
 kind VARCHAR(24) NOT NULL,
 request_id VARCHAR(96) NOT NULL,
 digest CHAR(64) NOT NULL,
 result_id BIGINT NOT NULL,
 created_at BIGINT NOT NULL,
 stage VARCHAR(24) DEFAULT NULL,
 detail MEDIUMTEXT,
 updated_at BIGINT DEFAULT NULL,
 PRIMARY KEY (actor_id,kind,request_id),
 KEY idx_operation_stage (kind,stage,updated_at)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE meter_stream (
 stream_key CHAR(64) NOT NULL,
 node_id BIGINT NOT NULL,
 instance_id VARCHAR(64) NOT NULL,
 binding_id VARCHAR(64) NOT NULL,
 meter_epoch BIGINT NOT NULL,
 user_id BIGINT NOT NULL,
 grant_id BIGINT NOT NULL DEFAULT 0,
 tunnel_id BIGINT NOT NULL DEFAULT 0,
 owner_kind VARCHAR(16) NOT NULL,
 owner_id BIGINT NOT NULL,
 generation BIGINT NOT NULL,
 engine VARCHAR(12) NOT NULL,
 identity_json TEXT NOT NULL,
 state VARCHAR(24) NOT NULL,
 last_seq BIGINT NOT NULL DEFAULT 0,
 last_digest CHAR(64) DEFAULT NULL,
 last_ack TEXT DEFAULT NULL,
 last_order BIGINT NOT NULL DEFAULT 0,
 last_end BIGINT NOT NULL DEFAULT 0,
 raw_d BIGINT UNSIGNED NOT NULL,
 raw_u BIGINT UNSIGNED NOT NULL,
 charged_d BIGINT UNSIGNED NOT NULL DEFAULT 0,
 charged_u BIGINT UNSIGNED NOT NULL DEFAULT 0,
 pricing_rev BIGINT NOT NULL,
 final_proof TEXT,
 gap TEXT,
 cleanup_proof TEXT,
 updated_at BIGINT NOT NULL,
 PRIMARY KEY (stream_key),
 KEY idx_meter_user (user_id,node_id,state),
 KEY idx_meter_grant (grant_id,state),
 KEY idx_meter_tunnel (tunnel_id,state),
 KEY idx_meter_owner (owner_kind,owner_id,state),
 KEY idx_meter_binding (binding_id,meter_epoch,state)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE meter_price (
 stream_key CHAR(64) NOT NULL,
 pricing_rev BIGINT NOT NULL,
 traffic_ratio DECIMAL(10,1) NOT NULL,
 flow_mode INT NOT NULL,
 base_d BIGINT UNSIGNED NOT NULL,
 base_u BIGINT UNSIGNED NOT NULL,
 end_d BIGINT UNSIGNED DEFAULT NULL,
 end_u BIGINT UNSIGNED DEFAULT NULL,
 command_id VARCHAR(96) NOT NULL,
 state VARCHAR(24) NOT NULL,
 applied_at BIGINT DEFAULT NULL,
 PRIMARY KEY (stream_key,pricing_rev),
 UNIQUE KEY uk_meter_price (stream_key,command_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE meter_receipt (
 stream_key CHAR(64) NOT NULL,
 seq BIGINT NOT NULL,
 digest CHAR(64) NOT NULL,
 result_json TEXT NOT NULL,
 final_flag TINYINT NOT NULL DEFAULT 0,
 created_at BIGINT NOT NULL,
 PRIMARY KEY (stream_key,seq)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE billing_balance_state (
 subject_kind VARCHAR(12) NOT NULL,
 subject_id BIGINT NOT NULL,
 period_id BIGINT NOT NULL,
 reset_epoch BIGINT NOT NULL DEFAULT 0,
 balance_rev BIGINT NOT NULL DEFAULT 1,
 next_reset_at BIGINT DEFAULT NULL,
 planned_limit BIGINT DEFAULT NULL,
 PRIMARY KEY (subject_kind,subject_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE INDEX idx_balance_reset ON billing_balance_state(next_reset_at);

CREATE TABLE billing_period (
 subject_kind VARCHAR(12) NOT NULL,
 subject_id BIGINT NOT NULL,
 period_id BIGINT NOT NULL,
 end_at BIGINT DEFAULT NULL,
 original_month INT DEFAULT NULL,
 reset_day INT NOT NULL,
 basis VARCHAR(24) NOT NULL,
 in_flow BIGINT NOT NULL,
 out_flow BIGINT NOT NULL,
 PRIMARY KEY (subject_kind,subject_id,period_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE billing_boundary (
 subject_kind VARCHAR(12) NOT NULL,
 subject_id BIGINT NOT NULL,
 reset_epoch BIGINT NOT NULL,
 period_id BIGINT NOT NULL,
 effective_at BIGINT NOT NULL,
 in_flow BIGINT NOT NULL,
 out_flow BIGINT NOT NULL,
 actor_id BIGINT NOT NULL,
 PRIMARY KEY (subject_kind,subject_id,reset_epoch),
 KEY idx_manual_at (subject_kind,subject_id,effective_at)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE billing_adjustment (
 stream_key CHAR(64) NOT NULL,
 seq BIGINT NOT NULL,
 segment BIGINT NOT NULL,
 subject_kind VARCHAR(12) NOT NULL,
 subject_id BIGINT NOT NULL,
 period_id BIGINT NOT NULL,
 reset_epoch BIGINT NOT NULL,
 digest CHAR(64) NOT NULL,
 evidence MEDIUMTEXT NOT NULL,
 state VARCHAR(24) NOT NULL,
 actor_id BIGINT DEFAULT NULL,
 reason VARCHAR(512) DEFAULT NULL,
 confirmed_at BIGINT DEFAULT NULL,
 created_at BIGINT NOT NULL,
 PRIMARY KEY (stream_key,seq,segment,subject_kind,subject_id,reset_epoch),
 KEY idx_adjustment_subject (subject_kind,subject_id,state)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE takeover_commit (
 batch VARCHAR(64) NOT NULL,
 decision_digest CHAR(64) NOT NULL,
 participant VARCHAR(32) NOT NULL,
 instance_id VARCHAR(64) NOT NULL,
 receipt TEXT NOT NULL,
 verified_at BIGINT NOT NULL,
 PRIMARY KEY (batch,decision_digest,participant)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

ALTER TABLE statistics_flow
 ADD COLUMN source_version TINYINT DEFAULT NULL,
 ADD UNIQUE KEY uk_user_hour (user_id,created_time,source_version);
