CREATE TABLE sort_orders(zone int, qty int);
CREATE TABLE sort_orders_east() INHERITS (sort_orders);
INSERT INTO sort_orders VALUES (NULL,5),(1,4),(2,8);
INSERT INTO sort_orders_east VALUES (1,6),(NULL,7);
SELECT o.zone,count(*),grouping(o.zone) FROM sort_orders o GROUP BY ROLLUP(o.zone) HAVING sum(qty)>9 ORDER BY grouping(o.zone), o.zone NULLS LAST;
DROP TABLE sort_orders_east,sort_orders;
