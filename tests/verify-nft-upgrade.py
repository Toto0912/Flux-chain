"""Run on a blank, isolated MySQL 5.7 database only."""
import os
import hashlib
import re
from pathlib import Path
import subprocess
import sys

container, legacy, *recent = sys.argv[1:]
name = "flux_upgrade"
if container != os.environ.get("FLUX_TEST_DB_CONTAINER", "flux-ci-db"):
    raise SystemExit("expected the test database container")

def sql(statement, database=name):
    args = ["docker", "exec", "-i", container, "sh", "-ec",
            'export MYSQL_PWD="$MYSQL_ROOT_PASSWORD"; exec mysql --default-character-set=utf8mb4 --raw -N -B -uroot "$@"', "verify"]
    return subprocess.check_output(args + ([database] if database else []),
                                   input=statement.encode()).decode().strip()

if len(recent) != 4 or not __debug__:
    raise SystemExit("expected container and the v1.2.2, v1.2.6, original v1.2.7 and reissued v1.2.7 plus the released v1.9.9 inputs")
for file, expected in zip([legacy, *recent], [
    "b8355ae2fce8f3314655f7f1545816c79be835bb972cfcaf0df6439af4e01f3a",
    "39bf900dafeec359b7a0c3bab9ef9faa2d9b9a61e66904af49349bdedbb379fa",
    "e92d914f8feaf041dfb48c8af852d1ce217c6d32aec095417d44b46412a37206",
    "aca122ed03b703270eb620234d5c740ee4f3a73bc1da44b546aa51c78dcfd0e5",
    "aca122ed03b703270eb620234d5c740ee4f3a73bc1da44b546aa51c78dcfd0e5",
], strict=True):
    if hashlib.sha256(Path(file).read_bytes()).hexdigest() != expected:
        raise SystemExit("historical fixture checksum mismatch: " + file)

current = "fc2_test_fresh"
current_sql = Path("gost.sql").read_text(encoding="utf8")


def create(db, script):
    if not re.fullmatch("fc2_test_[a-z_0-9]+", db):
        raise ValueError(db)
    sql("CREATE DATABASE " + db + " CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci", None)
    sql(script, db)
    if os.environ.get("DB_USER") == "fixture":
        sql("GRANT ALL ON `" + db + "`.* TO 'fixture'@'%'", None)


create(current, current_sql)
# Packages run concurrently and must not share balances, cursors or pending work.
create("fc2_test_billing", current_sql)
create("fc2_test_permission", current_sql)

sql("CREATE DATABASE flux_upgrade;", None)
sql(Path(legacy).read_text(encoding="utf-8"))
sql("""
INSERT INTO tunnel(id,name,in_node_id,in_ip,out_node_id,out_ip,type,flow,created_time,updated_time,status) VALUES (11,'a',100,'10.0.0.1',100,'10.0.0.1',1,1,1,1,1),(12,'b',100,'10.0.0.1',200,'10.0.0.2',2,1,1,1,1);
INSERT INTO forward(id,user_id,user_name,name,tunnel_id,in_port,out_port,remote_addr,created_time,updated_time,status) VALUES (101,1,'demo','ordinary',11,41001,NULL,'10.0.0.3:80',1,1,1),(102,1,'demo','tunnel',12,41002,42002,'10.0.0.3:80',1,1,0);
INSERT INTO forward_chain(id,name,in_node_id,in_port,target_host,target_port,hops_json,paths_json,endpoint_ports_json,created_time,updated_time) VALUES(103,'chain',100,41003,'10.0.0.3',80,'[]','[]','{}',1,1);
""")
v1 = Path(__file__).parent / "fixtures" / "v1"
upgrade = (v1 / "upgrade_forward_chain.sql").read_text(encoding="utf-8")
# Exercise the accidental node fields found in early fresh installations.
for table in ("speed_limit","user"):
    sql(f"ALTER TABLE `{table}` ADD nft_enabled tinyint, ADD nft_admin_state varchar(20), "
        "ADD nft_policy_epoch bigint, ADD nft_capability_json text")
sql(upgrade)
assert sql("SELECT COUNT(*) FROM node_port_reservation") == "0"
sql("""
INSERT INTO node_port_reservation(node_id,port,owner_kind,owner_id,reservation_id,phase)
VALUES(100,41001,'forward',101,'mig-f-in-101','ACTIVE'),(200,42002,'forward',102,'mig-f-out-102','ACTIVE'),
(100,41003,'chain',103,'mig-c-in-103','ACTIVE'),(100,43000,'forward',102,'live-test','ACTIVE');
UPDATE forward SET in_port=41011 WHERE id=101;
DELETE FROM forward WHERE id=102;
DELETE FROM forward_chain WHERE id=103;
""")
for _ in range(2):
    sql(upgrade)
    assert sql("SELECT reservation_id FROM node_port_reservation") == "live-test"
    assert sql("SELECT effective_engine FROM forward WHERE id=101") == "gost"
    assert sql("SELECT COUNT(*) FROM information_schema.statistics WHERE table_schema=DATABASE() "
               "AND index_name IN ('idx_port_reservation_id','idx_engine_lease','idx_port_resource_ref')") == "6"
    assert sql("SELECT COUNT(*) FROM information_schema.columns WHERE table_schema=DATABASE() "
               "AND table_name='forward' AND column_name='nft_target_family' AND data_type='tinyint' "
               "AND is_nullable='YES' AND column_default IS NULL") == "1"
    assert sql("SELECT COUNT(*) FROM forward WHERE nft_target_family IS NOT NULL") == "0"

def fields(schema):
    tables = "(table_name REGEXP '^engine_' OR table_name='node_port_reservation')"
    columns = sql("SELECT table_name,column_name,column_type,is_nullable,column_default,extra "
                  "FROM information_schema.columns WHERE table_schema=DATABASE() AND ("+tables+
                  " OR column_name LIKE 'nft%' OR column_name IN "
                  "('forward_engine','effective_engine','chain_engine','desired_rev','confirmed_rev',"
                  "'policy_epoch','allow_nft_network_accounting')) ORDER BY 1,2",schema)
    indexes = sql("SELECT table_name,index_name,non_unique,seq_in_index,column_name,sub_part "
                  "FROM information_schema.statistics WHERE table_schema=DATABASE() AND "+tables+
                  " ORDER BY 1,2,4",schema)
    return columns+"\n"+indexes
# The first upgrade ends at v1.9.9. Only the second upgrade owns v2 tables.
create("fc2_test_release199", Path(recent[-1]).read_text(encoding="utf-8"))
old, fresh = fields(name), fields("fc2_test_release199")
assert old == fresh and "user\tnft_" not in fresh and "speed_limit\tnft_" not in fresh
print("v1.2.2 upgrade, repeated migration, schema and live reservations passed")
# The old rollback script is a fixture only. Exercise it on the isolated v1 schema.
sql("""
INSERT INTO telegram_reminder_state(id,user_id,subject_type,subject_id,metric,threshold_value,chat_id,epoch)
VALUES(1,1,'user',1,'flow',10,'test',7);
INSERT INTO telegram_reminder_event(state_id,user_id,cycle_no,stage,epoch,chat_id,body,triggered_at,status,next_attempt_at)
VALUES(1,1,1,1,7,'test','pending',1,'PENDING',1),(1,1,1,2,7,'test','sent',1,'SENT',1);
""")
sql((v1 / "rebaseline_after_rc1.sql").read_text(encoding="utf-8"))
assert sql("SELECT cycle_no,epoch FROM telegram_reminder_state WHERE id=1") == "2\t-1"
assert sql("SELECT status FROM telegram_reminder_event WHERE state_id=1 ORDER BY stage") == "CANCELLED\nSENT"

for input126 in recent[:1]:
    recent_db = "flux_upgrade_126"
    sql("CREATE DATABASE flux_upgrade_126", None)
    sql(Path(input126).read_text(encoding="utf-8"), recent_db)
    sql("""INSERT INTO forward(id,user_id,user_name,name,tunnel_id,in_port,remote_addr,created_time,updated_time,status)
        VALUES(12601,1,'demo','old',11,41001,'game.test:443',1,1,1)""", recent_db)
    sql("""
        INSERT INTO node(id,name,secret,server_ip,port_sta,port_end,created_time,status,nft_local_ip)
        VALUES(200,'exit','test','192.0.2.2',1000,65535,1,1,'10.0.0.2');
        INSERT INTO user_tunnel(id,user_id,tunnel_id,num,flow,flow_reset_time,exp_time,status)
        VALUES(12602,2,11,5,100,1,2000000000000,1);
        INSERT INTO forward(id,user_id,user_name,name,tunnel_id,in_port,remote_addr,created_time,updated_time,status,
                           forward_engine,effective_engine,desired_rev,confirmed_rev,policy_epoch)
        VALUES(12603,2,'demo','ip',11,41003,'192.0.2.9:443',1,1,1,'nftables','nftables',8,8,10);
        INSERT INTO forward_chain(id,user_id,name,in_node_id,in_port,target_host,target_port,remote_addr,hops_json,paths_json,
                                  endpoint_ports_json,created_time,updated_time,chain_engine,effective_engine,protocol)
        VALUES(12604,2,'ipchain',100,41004,'192.0.2.8',443,'192.0.2.8:443,192.0.2.9:443',
               '[{"nodeIds":[200]}]','[]','{}',1,1,'nftables','nftables','udp');
        INSERT INTO vite_config(name,value,time) VALUES('nft_dns_refresh_interval','75',1);
        """, recent_db)
    def preserved():
        return [sql("SELECT * FROM " + table + " WHERE id=" + ident, recent_db)
                for table,ident in (("forward_chain","12604"),("user_tunnel","12602"))] + [
            sql("SELECT user_id,tunnel_id,in_port,remote_addr,status,forward_engine,effective_engine,"
                "desired_rev,confirmed_rev,policy_epoch FROM forward WHERE id=12603", recent_db),
            sql("SELECT value FROM vite_config WHERE name='nft_dns_refresh_interval'", recent_db)]
    before = preserved()
    assert all(before)
    for expected in ('default', '10.0.0.22'):
        sql(upgrade, recent_db)
        assert fields(recent_db) == fresh
        assert sql("SELECT COALESCE(nft_exit_ip, 'default') FROM node WHERE id=200 AND nft_local_ip='10.0.0.2'",
                   recent_db) == expected
        if expected == 'default':
            sql("UPDATE node SET nft_exit_ip='10.0.0.22' WHERE id=200", recent_db)
        after = preserved()
        assert after == before, (before, after)
        assert sql("SELECT COUNT(*) FROM forward WHERE nft_target_family IS NOT NULL", recent_db) == "0"
        assert sql("SELECT remote_addr,forward_engine,in_port FROM forward WHERE id=12601 AND nft_target_family IS NULL",
                   recent_db) == "game.test:443\tgost\t41001"
        for table in ("engine_operation", "node_port_reservation", "engine_usage_binding"):
            assert sql("SELECT COUNT(*) FROM " + table, recent_db) == "0"
    print("v1.2.6 upgrade retains GOST, nftables IP rules, grants and refresh interval on repeat")

# The original and reissued v1.2.7 schemas are preflight-only
# inputs. Only v1.9.9 is eligible for the Go migrator.
for historical, label in zip(recent[1:], ["first127", "reissued127", "full"], strict=True):
    fresh127 = Path(historical).read_text(encoding="utf-8")
    cases = ["first127", "interrupted"] if label == "first127" else [label] if label == "reissued127" else [
        "full", "incremental", "wrong_type", "wrong_index", "broken_json", "no_secret", "wrong_key",
        "wrong_family", "nonnull_family", "default_family", "restored",
    ]
    for case in cases:
        db = "fc2_test_" + case
        create(db, fresh127)
        sql(Path("tests/contracts/seed.sql").read_text(encoding="utf-8"), db)
        count = sql("SELECT COUNT(*) FROM information_schema.columns WHERE table_schema=DATABASE() "
                    "AND table_name='node' AND column_name='nft_exit_ip'", db)
        assert (count == "0") == (label == "first127")
        if label == "full":
            sql("UPDATE node SET nft_exit_ip='10.17.0.22' WHERE id=2", db)
    print(label, "prepared", len(cases), "cases; run the dbtest suite to apply and verify them")

schema = sql("""SELECT CONCAT_WS('|',table_name,column_name,column_type,is_nullable,COALESCE(column_default,'<NULL>'),extra)
    FROM information_schema.columns WHERE table_schema=DATABASE() ORDER BY BINARY table_name,BINARY column_name""", current)
indexes = sql("""SELECT CONCAT_WS('|',table_name,index_name,non_unique,GROUP_CONCAT(CONCAT(column_name,IFNULL(CONCAT(':',sub_part),'')) ORDER BY seq_in_index))
    FROM information_schema.statistics WHERE table_schema=DATABASE() GROUP BY table_name,index_name,non_unique ORDER BY BINARY table_name,BINARY index_name""", current)
assert (schema + "\n\n" + indexes).strip() == Path("panel/internal/store/schema.tsv").read_text(encoding="utf8").strip()
print("PASS all schema columns and index signatures match the Go runtime")
for suffix in ("create_retry create_preview create_switch create_rejected create_ports create_dual create_recheck management node_drain expired_drain paused_port node_auto credentials edits editday editpending grant_owner notify billing monitor alerts forward edit_guards chain probe_rotation chain_cancel preflight ports deployment meter lease "
               "domain guard_edit transition uncertain recovery transfer_readback takeover legacy_stop contract retry_edit retry_plan retry_handoff bot_inputs bot_events bot_settings diagnose port_move port_claims "
                      "calendar_days calendar_credit calendar_renew calendar_worker calendar_fair expiry_retry transfer_expiry bill_review bill_candidate menu legacy_chain legacy_forward "
                      "cleanup_chain cleanup_steps limits limit_edits limit_owner node_edits node_inputs node_protocol_edit review_fields config_edits reminder_edits pending_listener_edit inventory_gost inventory_nftables impact deployment_history deployment_cleanup deployment_path deployment_web "
                      "deployment_cursor deployment_recover deployment_holds").split():
    create("fc2_test_http_" + suffix, current_sql)
print("Prepared disposable, separate business, notification and reminder fixtures")
