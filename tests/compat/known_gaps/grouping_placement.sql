CREATE TABLE mask_sales (shop int, qty int);
INSERT INTO mask_sales VALUES (1,2),(NULL,3);
SELECT grouping(shop) FROM mask_sales;
SELECT grouping(1);
SELECT shop FROM mask_sales WHERE grouping(shop)=0 GROUP BY shop;
DROP TABLE mask_sales;
