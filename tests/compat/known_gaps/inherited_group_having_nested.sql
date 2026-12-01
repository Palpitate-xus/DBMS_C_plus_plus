CREATE TABLE orders_seq(zone int, qty int);
CREATE TABLE orders_seq_coast() INHERITS(orders_seq);
INSERT INTO orders_seq VALUES (1,4),(2,5);
INSERT INTO orders_seq_coast VALUES (1,6),(3,7),(NULL,8);
SELECT zone,count(*) FROM orders_seq GROUP BY zone HAVING (CASE WHEN zone IS NULL THEN false ELSE zone=1 END) AND count(*)>1 ORDER BY zone;
SELECT zone,count(*) FROM orders_seq GROUP BY zone HAVING count(*)>(SELECT 0) ORDER BY zone;
SELECT zone,count(*) FROM orders_seq GROUP BY zone HAVING (CASE WHEN zone=1 THEN true ELSE false END) AND count(*)>1 ORDER BY zone;
DROP TABLE orders_seq_coast,orders_seq;
