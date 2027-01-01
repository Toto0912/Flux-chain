-- Synthetic migration fixture. Load into a dedicated, freshly initialized test database only.
INSERT INTO user(id,user,pwd,role_id,exp_time,flow,in_flow,out_flow,flow_reset_time,num,created_time,status) VALUES
(2,'normal','!bootstrap',1,4102444800000,500,61,79,1,8,1,1),
(3,'limited','!bootstrap',1,4102444800000,100,0,0,1,8,1,1),
(4,'expired','!bootstrap',1,1,1,0,0,1,5,1,1);
INSERT INTO node(id,name,secret,ip,server_ip,port_sta,port_end,created_time,status,nft_enabled,nft_admin_state,nft_local_ip) VALUES
(1,'entry','fixture-entry','172.29.17.2','192.0.2.1',13300,21300,1,0,1,'READY','172.29.17.2'),
(2,'exit','fixture-exit','10.17.0.2','10.17.0.2',13300,21300,1,0,1,'READY',NULL),
(3,'offline','fixture-offline','2001:db8::3','2001:db8::3',13300,21300,1,0,0,'DRAINING',NULL);
INSERT INTO tunnel(id,name,in_node_id,in_ip,out_node_id,out_ip,type,flow,created_time,updated_time,status) VALUES
(1,'local',1,'192.0.2.1',1,'192.0.2.1',1,1,1,1,1),
(2,'tunnel',1,'192.0.2.1',2,'10.17.0.2',2,2,1,1,1);
INSERT INTO speed_limit(id,name,speed,tunnel_id,tunnel_name,created_time,status) VALUES(21,'sample',64,1,'local',1,1);
INSERT INTO user_tunnel(id,user_id,tunnel_id,speed_id,num,flow,flow_reset_time,exp_time,status) VALUES
(22,2,1,NULL,3,100,1,4102444800000,1),(23,3,1,21,3,100,1,4102444800000,1);
INSERT INTO forward(id,user_id,user_name,name,tunnel_id,in_port,out_port,remote_addr,created_time,updated_time,status,forward_engine,effective_engine,desired_rev,confirmed_rev,policy_epoch,nft_target_family) VALUES
(9,2,'normal','paused',1,14001,NULL,'game.test:443',1,1,0,'gost','gost',0,0,0,NULL),
(10,1,'admin','two-ended',2,14002,14003,'10.17.0.7:443',1,1,1,'gost','gost',0,0,0,NULL),
(11,2,'normal','dns',1,14004,NULL,'game.test:443,alt.test:443',1,1,1,'nftables','nftables',5,4,3,4);
INSERT INTO forward_chain(id,name,in_node_id,in_port,target_host,target_port,remote_addr,hops_json,paths_json,endpoint_ports_json,created_time,updated_time,status,chain_engine,effective_engine) VALUES
(32,'offline-chain',1,15000,'game.test',11301,'game.test:11301','[{"nodeIds":[2]}]','[]','{}',1,1,0,'nftables','nftables'),
(33,'paused-chain',1,15001,'game.test',11301,'game.test:11301','[{"nodeIds":[2]}]','[]','{}',1,1,0,'gost','gost');
INSERT INTO chain_cleanup(chain_id,kind,resources) VALUES (34,'delete','[]');
INSERT INTO engine_operation(op_id,owner_kind,owner_id,rev,operation_kind,phase) VALUES('fixture-op','forward',11,5,'update','APPLY_UNCONFIRMED');
INSERT INTO engine_resource(node_id,resource_id,owner_kind,owner_id,generation,policy_epoch,token,role,protocol,port,state,meter_epoch,binding_id) VALUES
(1,'udp-previous','forward',11,4,3,122,'forward','udp',14004,'draining',5,'b1');
INSERT INTO engine_owner_floor(owner_kind,owner_id,max_rev,max_policy_epoch) VALUES('forward',11,5,3);
INSERT INTO node_port_reservation(node_id,port,owner_kind,owner_id,reservation_id,phase) VALUES(1,14004,'forward',11,'fx-11','unconfirmed');
INSERT INTO engine_usage_binding(binding_id,owner_kind,owner_id,forward_id,user_id,user_tunnel_id,tunnel_id,node_id) VALUES('b1','forward',11,11,2,22,1,1);
INSERT INTO engine_usage_cursor(node_id,resource_id,meter_epoch,instance_id,last_seq,raw_d,raw_u,charged_d,charged_u,binding_id) VALUES(1,'udp-previous',5,'fixture-node-instance',9,'61','79',61,79,'b1');
