-- The DAO and bounty balance imply a circulating supply of 5e18 shannons.
INSERT INTO blocks (number,timestamp,dao,created_at,updated_at)
VALUES (21325154,1798100010000,'0xe70348f00ed90b5140420f00000000006c030000000000000000000000000000',now(),now());
INSERT INTO lock_scripts (id,code_hash,hash_type,args,created_at,updated_at) VALUES
(41,decode('302d35982f865ebcbedb9a9360e40530ed32adb8e10b42fbbe70d8312ff7cedf','hex'),'type','0x'||repeat('11',32),now(),now()),
(42,decode('147ecbb5c5127d982ee1362d2c2bb4267803da2eb006d150e88af6caaa0a7eaf','hex'),'data2','0x'||repeat('11',32),now(),now()),
(43,decode('302d35982f865ebcbedb9a9360e40530ed32adb8e10b42fbbe70d8312ff7cedf','hex'),'type','0x'||repeat('11',20),now(),now()),
(44,decode('302d35982f865ebcbedb9a9360e40530ed32adb8e10b42fbbe70d8312ff7cedf','hex'),'data1','0x'||repeat('11',32),now(),now());
-- Address summaries deliberately lag the live cells.
INSERT INTO addresses (id,lock_hash,lock_script_id,balance,created_at,updated_at) VALUES
(41,'0x0416f9fd083d73efa388235062c7dcbe624e91cfe7e340a8dfa1d026116d6df3',41,0,now(),now()),
(42,'0x6c75663f1fa2779f9ba0d33053af2fd8c504cce08a8332dc9f0815fd79c9a01e',42,0,now(),now()),
(43,'0x89341a6d14be5a601e3838229d458bb37548a28d4589928039652ef42186c1da',NULL,123,now(),now());
-- Midnight belongs to Dec 21 in UTC+8. A cell spent then was live at the end of Dec 20.
INSERT INTO cell_outputs (capacity,status,cell_type,address_id,lock_script_id,block_timestamp,consumed_block_timestamp,created_at,updated_at)
SELECT capacity,status,kind,addr,script,cutoff + created,cutoff + consumed,now(),now()
FROM (SELECT extract(epoch FROM (date '2026-12-21'::timestamp AT TIME ZONE 'Asia/Shanghai'))*1000 AS cutoff) t CROSS JOIN
(VALUES (25000000000,0,1,41,41,-5,NULL),(5000000000,0,2,41,41,-1,NULL),(2000000000,0,0,41,41,0,NULL),
(3000000000,1,0,41,41,-100,0),(1500000000,1,0,41,41,-100,-1),(8000000000,2,0,41,41,-1,NULL),
(9000000000,0,0,42,42,-1,NULL),(3000000000,0,0,44,43,-1,NULL),(6000000000,0,0,45,44,-1,NULL))
v(capacity,status,kind,addr,script,created,consumed);
INSERT INTO daily_statistics(created_at_unixtimestamp,circulating_supply,created_at,updated_at)
SELECT extract(epoch FROM (d::timestamp AT TIME ZONE 'Asia/Shanghai')),5000000000000000000,now(),now()
FROM generate_series(date '2026-12-19',date '2026-12-21',interval '1 day') d;
