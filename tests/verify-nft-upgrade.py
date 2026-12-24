"""Run on a blank, isolated MySQL 5.7 database only."""
import os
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
            'export MYSQL_PWD="$MYSQL_ROOT_PASSWORD"; exec mysql -N -B -uroot "$@"', "verify"]
    return subprocess.check_output(args + ([database] if database else []),
                                   input=statement.encode()).decode().strip()

sql("CREATE DATABASE flux_upgrade;", None)
sql(Path(legacy).read_text(encoding="utf-8"))
sql("""
INSERT INTO tunnel(id,name,in_node_id,in_ip,out_node_id,out_ip,type,flow,created_time,updated_time,status) VALUES (11,'a',100,'10.0.0.1',100,'10.0.0.1',1,1,1,1,1),(12,'b',100,'10.0.0.1',200,'10.0.0.2',2,1,1,1,1);
INSERT INTO forward(id,user_id,user_name,name,tunnel_id,in_port,out_port,remote_addr,created_time,updated_time,status) VALUES (101,1,'demo','ordinary',11,41001,NULL,'10.0.0.3:80',1,1,1),(102,1,'demo','tunnel',12,41002,42002,'10.0.0.3:80',1,1,0);
INSERT INTO forward_chain(id,name,in_node_id,in_port,target_host,target_port,hops_json,paths_json,endpoint_ports_json,created_time,updated_time) VALUES(103,'chain',100,41003,'10.0.0.3',80,'[]','[]','{}',1,1);
""")
upgrade = Path("springboot-backend/src/main/resources/db/upgrade_forward_chain.sql").read_text(encoding="utf-8")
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
old, fresh = fields(name), fields(os.environ.get("DB_NAME","flux_r3"))
assert old == fresh and "user\tnft_" not in fresh and "speed_limit\tnft_" not in fresh
print("v1.2.2 upgrade, repeated migration, schema and live reservations passed")

if recent:
    recent_db = "flux_upgrade_126"
    sql("CREATE DATABASE flux_upgrade_126", None)
    sql(Path(recent[0]).read_text(encoding="utf-8"), recent_db)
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

    # Run the actual installer check with this container's mysql client and disposable schema.
    installer = Path("panel_install.sh").read_text(encoding="utf-8")
    check = re.search(r"(?ms)^verify_forward_schema\(\) \{.*?^\}", installer).group(0)
    def installer_accepts(database=recent_db):
        assert re.fullmatch(r"[A-Za-z0-9_]+", database)
        script = "export MYSQL_DATABASE=" + database + "\n" + """
        export MYSQL_USER=root MYSQL_PASSWORD="$MYSQL_ROOT_PASSWORD"
        docker() { [[ "$1 $2" == "exec gost-mysql" ]] || return 1; shift 2; "$@"; }
        """ + check + "\nif verify_forward_schema; then echo ok; else echo invalid; fi\n"
        return subprocess.check_output(["docker","exec","-i",container,"bash","-eu"],
                                       input=script.encode()).strip() == b"ok"
    assert installer_accepts(os.environ.get("DB_NAME", "flux_r3"))
    assert installer_accepts()
    sql("CREATE TABLE _fc2_installation (id INT PRIMARY KEY)", recent_db)
    assert not installer_accepts()
    sql("DROP TABLE _fc2_installation", recent_db)
    sql("RENAME TABLE engine_usage_cursor TO test_cursor", recent_db)
    assert not installer_accepts()
    sql("RENAME TABLE test_cursor TO engine_usage_cursor", recent_db)
    assert installer_accepts()
    print("current v1.2.7 installer accepts unchanged schemas and rejects incomplete or v2 databases")
    sql("ALTER TABLE node MODIFY nft_exit_ip VARCHAR(15) NULL", recent_db)
    assert not installer_accepts()
    sql("ALTER TABLE node MODIFY nft_exit_ip VARCHAR(45) NULL", recent_db)
    assert installer_accepts()
    for definition in ("INT NULL", "TINYINT NOT NULL DEFAULT 4", "TINYINT NULL DEFAULT 6"):
        sql("UPDATE forward SET nft_target_family=4; ALTER TABLE forward MODIFY nft_target_family " + definition, recent_db)
        sql(upgrade, recent_db)
        assert not installer_accepts(), definition
    print("installer rejects wrong type, nullability and non-null default before service replacement")
