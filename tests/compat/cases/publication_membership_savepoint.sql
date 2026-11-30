-- Run in a disposable database, using the same connection for every statement.
CREATE TABLE gap_feed_orders(id integer PRIMARY KEY, "ord,n" integer, "NULL" text);
CREATE TABLE gap_feed_returns(id integer PRIMARY KEY);
CREATE PUBLICATION gap_orders_feed FOR TABLE gap_feed_orders;
SELECT tablename, attnames, rowfilter FROM pg_catalog.pg_publication_tables WHERE pubname='gap_orders_feed' ORDER BY tablename;
BEGIN;
SAVEPOINT original_members;
ALTER PUBLICATION gap_orders_feed ADD TABLE gap_feed_returns;
SELECT tablename, attnames FROM pg_catalog.pg_publication_tables WHERE pubname='gap_orders_feed' ORDER BY tablename;
ROLLBACK TO original_members;
SELECT tablename, attnames FROM pg_catalog.pg_publication_tables WHERE pubname='gap_orders_feed' ORDER BY tablename;
ALTER PUBLICATION gap_orders_feed ADD TABLE gap_feed_returns;
ROLLBACK;
SELECT tablename FROM pg_catalog.pg_publication_tables WHERE pubname='gap_orders_feed';
DROP PUBLICATION gap_orders_feed;
DROP TABLE gap_feed_returns;
DROP TABLE gap_feed_orders;
