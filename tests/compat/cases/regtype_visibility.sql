CREATE SCHEMA type_path;
CREATE TYPE type_path.text AS ENUM ('a','b');
CREATE TYPE type_path.name AS ENUM ('a','b');
CREATE TYPE type_path."char" AS ENUM ('a','b');
CREATE TYPE type_path."json" AS ENUM ('a','b');
CREATE TYPE type_path.jsonb AS ENUM ('a','b');
CREATE TYPE type_path."time" AS ENUM ('a','b');
CREATE TYPE type_path."timestamp" AS ENUM ('a','b');
CREATE TYPE type_path.oid AS ENUM ('a','b');
CREATE TYPE type_path.regtype AS ENUM ('a','b');

-- Implicit pg_catalog precedes the explicitly listed schemas.
SET search_path = type_path, public;
SELECT 18::oid::regtype, 19::oid::regtype, 25::oid::regtype, 26::oid::regtype;
SELECT 114::oid::regtype, 1083::oid::regtype, 1114::oid::regtype, 3802::oid::regtype;
SELECT 1002::oid::regtype, 1009::oid::regtype, 1183::oid::regtype, 1115::oid::regtype;
SELECT pg_typeof(NULL::text), pg_typeof(NULL::type_path.text), 'text'::regtype = 'pg_catalog.text'::regtype;

-- Explicit order can hide actual catalog names. Syntax aliases still bind
-- to the built-in, while quoted identifiers retain their literal meanings.
SET search_path = type_path, pg_catalog, public;
SELECT 18::pg_catalog.oid::pg_catalog.regtype, 19::pg_catalog.oid::pg_catalog.regtype;
SELECT 25::pg_catalog.oid::pg_catalog.regtype, 26::pg_catalog.oid::pg_catalog.regtype;
SELECT 114::pg_catalog.oid::pg_catalog.regtype, 3802::pg_catalog.oid::pg_catalog.regtype;
SELECT 1083::pg_catalog.oid::pg_catalog.regtype, 1114::pg_catalog.oid::pg_catalog.regtype;
SELECT 1002::pg_catalog.oid::pg_catalog.regtype, 1009::pg_catalog.oid::pg_catalog.regtype;
SELECT 1183::pg_catalog.oid::pg_catalog.regtype, 1115::pg_catalog.oid::pg_catalog.regtype;
SELECT 'json'::pg_catalog.regtype = 'pg_catalog.json'::pg_catalog.regtype;
SELECT '"json"'::pg_catalog.regtype = 'type_path."json"'::pg_catalog.regtype;
SELECT 'text'::pg_catalog.regtype = 'pg_catalog.text'::pg_catalog.regtype;
SELECT 'pg_catalog.text'::pg_catalog.regtype = 25::pg_catalog.oid::pg_catalog.regtype;
SELECT pg_typeof(NULL::time), pg_typeof(NULL::"time"), pg_typeof(NULL::timestamp), pg_typeof(NULL::"timestamp");
SELECT pg_typeof(NULL::oid), pg_typeof(NULL::pg_catalog.oid), pg_typeof(NULL::regtype), pg_typeof(NULL::pg_catalog.regtype);
SELECT pg_typeof(NULL::text) = 'type_path.text'::pg_catalog.regtype;
SELECT pg_typeof(NULL::pg_catalog.text) = 'pg_catalog.text'::pg_catalog.regtype;
SELECT pg_typeof(pg_typeof(NULL))::pg_catalog.oid, pg_typeof('a'::oid) = 'type_path.oid'::pg_catalog.regtype;
SELECT COALESCE(NULL::pg_catalog.text,'NULL'::pg_catalog.text);
SELECT ARRAY[ARRAY[25,18],ARRAY[1009,-1]]::pg_catalog.regtype[]::pg_catalog.int4[];
SET search_path = pg_catalog, type_path, public;
SELECT pg_typeof(NULL::text), pg_typeof(NULL::type_path.text), 'text'::regtype = 'pg_catalog.text'::regtype;
RESET search_path;
DROP SCHEMA type_path CASCADE;
