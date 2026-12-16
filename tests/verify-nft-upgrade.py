"""Run on a blank, isolated MySQL 5.7 database only."""
import os
from pathlib import Path
import subprocess
import sys

container, legacy = sys.argv[1:]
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
               "AND index_name IN ('idx_port_reservation_id','idx_engine_lease')") == "4"
def fields(schema):
    return sql("SELECT table_name,column_name,column_type FROM information_schema.columns "
               "WHERE table_schema=DATABASE() AND (column_name LIKE 'nft%' OR column_name='meter_blocked') "
               "ORDER BY 1,2",schema)
old, fresh = fields(name), fields(os.environ.get("DB_NAME","flux_r3"))
assert old == fresh and "user\tnft_" not in fresh and "speed_limit\tnft_" not in fresh
print("v1.2.2 upgrade, repeated migration, schema and live reservations passed")
