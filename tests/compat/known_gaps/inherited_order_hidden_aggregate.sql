CREATE TABLE sort_totals(zone int,qty int);
CREATE TABLE sort_totals_child() INHERITS(sort_totals);
INSERT INTO sort_totals VALUES (NULL,5),(1,4),(2,8);
INSERT INTO sort_totals_child VALUES (1,6),(NULL,7);
SELECT count(*) FROM sort_totals t GROUP BY ROLLUP(t.zone) ORDER BY sum(qty) DESC,t.zone NULLS LAST;
SELECT t.zone,count(*) FROM sort_totals t GROUP BY ROLLUP(t.zone) ORDER BY grouping(t.zone),count(*)-1 DESC,t.zone NULLS LAST;
DROP TABLE sort_totals_child,sort_totals;
