CREATE TABLE shop_sales(shop text, qty int);
CREATE TABLE branch_sales() INHERITS(shop_sales);
INSERT INTO shop_sales VALUES ('a',1),(NULL,2);
INSERT INTO branch_sales VALUES ('a',3),('b',4),('b',5),(NULL,6);
SELECT shop,count(*) FROM shop_sales GROUP BY shop HAVING shop='a' ORDER BY shop;
SELECT shop,count(*) FROM shop_sales GROUP BY shop HAVING shop IS NULL ORDER BY shop;
SELECT shop,count(*) FROM shop_sales GROUP BY shop HAVING shop='a' OR count(*)>1 ORDER BY shop NULLS LAST;
DROP TABLE branch_sales,shop_sales;
