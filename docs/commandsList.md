# DBMS SQL 命令参考手册

本文档按功能分类提供 SQL 语法和示例，其中包含需要显式启用 `extended` 模式的项目命令。
功能是否完整、不同子句和类型组合是否正确，应以[兼容性契约](compatibility-contract.md)、[总清单](postgresql-18-gap-audit.md)和[已知问题](review-index.md)为准。
本文不是 PostgreSQL 命令全集或所有示例组合已通过验证的声明。

---

## 目录

- [1. DDL - 数据定义](#1-ddl---数据定义)
- [2. DML - 数据操纵](#2-dml---数据操纵)
- [3. DQL - 数据查询](#3-dql---数据查询)
- [4. TCL - 事务控制](#4-tcl---事务控制)
- [5. DCL - 权限控制](#5-dcl---权限控制)
- [6. 存储程序](#6-存储程序)
- [7. 工具与诊断](#7-工具与诊断)
- [8. 数据类型](#8-数据类型)
- [9. 函数](#9-函数)

---

## 1. DDL - 数据定义

### CREATE DATABASE

**语法**
```sql
CREATE DATABASE database_name [CHARACTER SET charset_name]
```

**参数**
| 参数 | 类型 | 说明 |
|------|------|------|
| `database_name` | `STRING` | 数据库名称，唯一标识 |
| `charset_name` | `STRING` | 可选，字符集，默认 `utf8` |

**返回值** 文本提示创建结果。

**示例**
```sql
CREATE DATABASE shopdb;
CREATE DATABASE shopdb CHARACTER SET utf8;
```

---

### DROP DATABASE

**语法**
```sql
DROP DATABASE database_name
```

**参数**
| 参数 | 类型 | 说明 |
|------|------|------|
| `database_name` | `STRING` | 要删除的数据库名称 |

**示例**
```sql
DROP DATABASE shopdb;
```

---

### USE DATABASE

**语法**
```sql
USE DATABASE database_name
```

**参数**
| 参数 | 类型 | 说明 |
|------|------|------|
| `database_name` | `STRING` | 切换到的目标数据库 |

**返回值** `set Database to <database_name>`

**示例**
```sql
USE DATABASE shopdb;
```

---

### CREATE TABLE

**语法**
```sql
CREATE TABLE table_name (
    column_name data_type [column_flags] [, ...]
    [, PRIMARY KEY (column_name [, ...])]
    [, FOREIGN KEY (column_name [, ...]) REFERENCES ref_table(ref_column [, ...])
       [MATCH SIMPLE | MATCH FULL]
       [ON DELETE {CASCADE | RESTRICT | SET NULL [(column_name [, ...])]
                   | SET DEFAULT [(column_name [, ...])] | NO ACTION}]
       [ON UPDATE {CASCADE | RESTRICT | SET NULL | SET DEFAULT | NO ACTION}]]
) [PARTITION BY RANGE(column_name) (
    PARTITION partition_name VALUES LESS THAN (value),
    ...
)]
```

**参数**
| 参数 | 类型 | 说明 |
|------|------|------|
| `table_name` | `STRING` | 表名，当前数据库内唯一 |
| `column_name` | `STRING` | 列名 |
| `data_type` | `STRING` | 列数据类型，见 [数据类型](#8-数据类型) |
| `column_flags` | `FLAG...` | 可选，空格分隔：`NOT NULL`、`PRIMARY KEY`、`UNIQUE`、`AUTO_INCREMENT`、`DEFAULT 'value'` |

用其他列的值计算这一列时，可以写 `GENERATED ALWAYS AS (表达式) [VIRTUAL | STORED]`。默认在读取时计算，显式写 `STORED` 会在写入时算好并保存。[工时换算示例](MANUAL.md#generated-minutes)

**返回值** 文本提示创建结果。

**示例**
```sql
CREATE TABLE users (
    id INT PRIMARY KEY AUTO_INCREMENT,
    name VARCHAR(50) NOT NULL,
    email VARCHAR(100) UNIQUE,
    age INT DEFAULT 0,
    created_at TIMESTAMP
);

CREATE TABLE orders (
    order_id INT PRIMARY KEY,
    user_id INT NOT NULL,
    amount DOUBLE,
    FOREIGN KEY (user_id) REFERENCES users(id) ON DELETE CASCADE ON UPDATE CASCADE
);

CREATE TABLE events (
    id INT PRIMARY KEY,
    event_time TIMESTAMP
) PARTITION BY RANGE(event_time) (
    PARTITION p1 VALUES LESS THAN ('2024-01-01'),
    PARTITION p2 VALUES LESS THAN ('2025-01-01')
);
```

---

### CREATE TEMPORARY TABLE

**语法**
```sql
CREATE TEMPORARY TABLE table_name (
    column_name data_type [column_flags] [, ...]
)
```

**参数** 同 `CREATE TABLE`。

**说明** 临时表仅在当前会话可见，会话结束后自动删除。`TEMP` 与
`TEMPORARY` 均由 typed DDL 执行；每个连接使用独立的内部对象名，因此
不同会话可以创建同名临时表。支持 `ON COMMIT PRESERVE ROWS`、
`ON COMMIT DELETE ROWS` 和 `ON COMMIT DROP`；PostgreSQL 的完整
`pg_temp` catalog/search_path 语义仍未实现。服务器启动时还会清理异常退出
遗留的临时 relation 及其物理 fork，临时对象不会跨进程重启保留。

**示例**
```sql
CREATE TEMPORARY TABLE temp_results (
    id INT,
    score DOUBLE
);
```

---

### DROP TABLE

**语法**
```sql
DROP TABLE [IF EXISTS] table_name [, ...] [CASCADE | RESTRICT]
```

**参数**
| 参数 | 类型 | 说明 |
|------|------|------|
| `table_name` | `STRING` | 要删除的表名 |

**示例**
```sql
DROP TABLE temp_results;
DROP TABLE orders, regional_orders;
```

父表还有子表时，默认的 `RESTRICT` 会阻止单独删除父表。把所有相关子表一起列出，或明确指定 `CASCADE`，都可以删除整个继承层级。[依赖处理与恢复](test-report.md#drop-inherited-group)

---

### TRUNCATE

**语法**
```sql
TRUNCATE [TABLE] target [, ...]
    [RESTART IDENTITY | CONTINUE IDENTITY]
    [CASCADE | RESTRICT]

target = table_name [*] | ONLY table_name | ONLY (table_name)
```

`RESTRICT` 为默认行为，会在存在外键依赖时拒绝并保持所有表不变；`CASCADE` 递归截断依赖表。`RESTART IDENTITY` 重置 identity 序列，`ONLY` 不截断继承子表。
执行者必须是管理员或拥有待截断的每一张表（包括 CASCADE 自动纳入的依赖表）。

比如订单明细表用外键引用订单表，而归档明细表只继承明细表的列。执行 `TRUNCATE orders CASCADE` 会清空订单和明细，归档明细会保留。可以对每张表单独指定范围。例如 `TRUNCATE ONLY orders, shipments *` 只清空订单表本身，同时清空发货表及其各层子表。如果误选普通视图、物化视图、序列或索引，命令会返回 `42809`，同一命令选中的表也会保留数据。`TRUNCATE ONLY` 不能单独清空分区父表。[继承表测试](test-report.md#truncate-cascade-inheritance) · [对象类型测试](test-report.md#truncate-table-kinds)

同时清空多张表时，数据库会先锁住全部目标表。如果另一笔事务占用了其中一张，等到 `lock_timeout` 设定的时限会返回 `55P03`，其他表里的数据也会保留。[测试示例](test-report.md#truncate-locked-group)

**示例**
```sql
TRUNCATE TABLE staging, staging_archive;
TRUNCATE TABLE orders RESTART IDENTITY CASCADE;
TRUNCATE ONLY parent_table RESTRICT;
```

---

### ALTER TABLE ADD COLUMN

**语法**
```sql
ALTER TABLE table_name ADD COLUMN column_name data_type [column_flags]
```

**参数** 列定义同 `CREATE TABLE`。

**示例**
```sql
ALTER TABLE users ADD COLUMN phone VARCHAR(20);
ALTER TABLE users ADD COLUMN status INT NOT NULL DEFAULT 1;
```

---

### ALTER TABLE 约束

**语法**
```sql
ALTER TABLE table_name ADD CONSTRAINT constraint_name
    EXCLUDE [USING {btree | gist}] (column_name WITH operator [, ...]);
ALTER TABLE table_name DROP CONSTRAINT [IF EXISTS] constraint_name;
```

**说明** 当前 EXCLUDE 约束由 typed DDL 执行器持久化，并在 INSERT/UPDATE 时执行冲突检查；支持 `=` 等值排斥和 `&&` `int4range` 重叠排斥。GiST 索引加速、完整 operator class 和复杂表达式元素仍未完成。

**示例**
```sql
ALTER TABLE rooms ADD CONSTRAINT rooms_no_overlap
    EXCLUDE USING gist (during WITH &&);
ALTER TABLE rooms DROP CONSTRAINT rooms_no_overlap;
```

---

### ALTER TABLE DROP COLUMN

**语法**
```sql
ALTER TABLE table_name DROP COLUMN column_name
```

**示例**
```sql
ALTER TABLE users DROP COLUMN phone;
```

---

### ALTER TABLE ALTER COLUMN TYPE

**语法**
```sql
ALTER TABLE table_name ALTER COLUMN column_name TYPE new_data_type
```

**示例**
```sql
ALTER TABLE users ALTER COLUMN age TYPE BIGINT;
```

---

### ALTER TABLE 修改计算公式

```sql
ALTER TABLE table_name ALTER COLUMN column_name SET EXPRESSION AS (expression);
ALTER TABLE table_name ALTER COLUMN column_name DROP EXPRESSION [IF EXISTS];
```

更换公式后，虚拟列在查询时用新公式计算，存储列的旧值会重算。取消公式适用于存储列，已有值保留，之后可以手工填写。[订单示例](MANUAL.md#replace-order-formula)

---

### CREATE VIEW

**语法**
```sql
CREATE [OR REPLACE] [TEMP | TEMPORARY] VIEW view_name [(column_name [, ...])] AS SELECT select_clause
    [WITH [LOCAL | CASCADED] CHECK OPTION];
```

**参数**
| 参数 | 类型 | 说明 |
|------|------|------|
| `view_name` | `STRING` | 视图名称 |
| `select_clause` | `QUERY` | 任意 SELECT 查询 |

**示例**
```sql
CREATE VIEW active_users AS
SELECT id, name, email FROM users WHERE status = 1;
```

`OR REPLACE` 必须保留既有列的名称、类型及长度等类型修饰符，不能删除原列；
可以在原列之后追加新列。不兼容替换返回 `42P16`，旧定义保持不变。
显式列名列表可只覆盖查询输出的前几列。建视图只绑定输出元数据，不执行查询。

对受支持的视图，`CHECK OPTION` 要求 `INSERT` 和 `UPDATE` 产生的新行满足视图条件，违反条件返回 `44000`。 [使用手册](MANUAL.md#9-视图与物化视图)

---

同名临时视图可以在不同连接中独立存在。`pg_temp.v` 指当前连接的视图，`public.v` 指公共模式的视图。同一个临时模式里的视图和序列不能重名。见[完整示例](MANUAL.md#query-fixes-20261226)。

### CREATE MATERIALIZED VIEW

```sql
CREATE MATERIALIZED VIEW [IF NOT EXISTS] view_name [(column_name [, ...])]
AS query
[WITH [NO] DATA];
```

物化视图保存查询结果。`query` 可以是受支持的 `SELECT`、`TABLE [ONLY] source` 或 `VALUES`。`REFRESH MATERIALIZED VIEW` 会重新运行定义查询。`IF NOT EXISTS` 会在同名关系存在时跳过创建。

```sql
CREATE MATERIALIZED VIEW confirmed_order_amounts AS
    SELECT id, quantity::bigint * unit_price AS amount
    FROM orders WHERE confirmed;

REFRESH MATERIALIZED VIEW confirmed_order_amounts;
```

[使用手册](MANUAL.md#materialized-view)

---

### ALTER VIEW

```sql
ALTER VIEW [IF EXISTS] view_name RENAME TO new_name;
ALTER VIEW [IF EXISTS] view_name RENAME [COLUMN] old_name TO new_name;
ALTER VIEW [IF EXISTS] view_name SET SCHEMA destination_schema;
```

视图改名后仍在原来的模式里。给视图列改名时，原表和依赖视图保留各自的列名。`SET SCHEMA` 把视图移到同一个数据库内已有的模式。三种操作都适用于普通视图，保留注释和已有依赖。带 `IF EXISTS` 时，数据库会提示并跳过缺失的视图。 [使用手册](MANUAL.md#9-视图与物化视图)

### DROP VIEW

**语法**
```sql
DROP VIEW view_name
```

**示例**
```sql
DROP VIEW active_users;
```

---

### CREATE INDEX

**语法**
```sql
CREATE [UNIQUE] INDEX index_name ON table_name [USING access_method] (column_name [, ...])
    [INCLUDE (column_name [, ...])]
    [WHERE condition]
```

**参数**
| 参数 | 类型 | 说明 |
|------|------|------|
| `index_name` | `STRING` | 索引名称 |
| `table_name` | `STRING` | 表名 |
| `column_name` | `STRING` | 索引列名 |
| `access_method` | `STRING` | `btree`、`hash`、`gin`、`gist`、`brin` 或 `spgist` |
| `INCLUDE` | `LIST` | 可选，覆盖索引包含的附加列 |
| `WHERE` | `EXPR` | 可选，部分索引过滤条件 |

**示例**
```sql
CREATE INDEX idx_users_name ON users (name);
CREATE UNIQUE INDEX idx_users_email ON users (email);
CREATE INDEX idx_users_id ON users (id) USING HASH;
CREATE INDEX idx_users_body ON users USING GIN (body);
CREATE INDEX idx_users_range ON users USING GiST (id);
CREATE INDEX idx_users_brin ON users USING BRIN (id);
CREATE INDEX idx_users_spgist ON users USING SPGIST (id);
CREATE INDEX idx_orders_user ON orders (user_id) INCLUDE (amount);
CREATE INDEX idx_orders_amount ON orders (amount) WHERE amount > 100;
```

---

### DROP INDEX

**语法**
```sql
DROP INDEX [ CONCURRENTLY ] [ IF EXISTS ] index_name [, ...] [ CASCADE | RESTRICT ]
```

**示例**
```sql
DROP INDEX idx_users_name;
DROP INDEX IF EXISTS idx_orders_user, idx_users_name CASCADE;
```

The PostgreSQL-compatible name-only form is canonical. The legacy `ON table_name`
suffix remains accepted during migration.

---

### CREATE TRIGGER

**语法**
```sql
CREATE TRIGGER trigger_name {BEFORE | AFTER} {INSERT | UPDATE | DELETE} ON table_name action_string
```

**参数**
| 参数 | 类型 | 说明 |
|------|------|------|
| `trigger_name` | `STRING` | 触发器名称 |
| `timing` | `ENUM` | `BEFORE` / `AFTER` |
| `event` | `ENUM` | `INSERT` / `UPDATE` / `DELETE` |
| `table_name` | `STRING` | 目标表 |
| `action_string` | `STRING` | 触发时执行的操作描述 |

**示例**
```sql
CREATE TRIGGER trg_orders_audit AFTER INSERT ON orders audit_log;
```

---

### CREATE ROLE

**语法**
```sql
CREATE ROLE role_name
```

**示例**
```sql
CREATE ROLE readonly;
```

---

### CREATE USER

**语法**
```sql
CREATE USER username [WITH] PASSWORD 'password' [SUPERUSER|NOSUPERUSER] [LOGIN|NOLOGIN]
    [CREATEDB|NOCREATEDB] [CREATEROLE|NOCREATEROLE]
    [CONNECTION LIMIT connection_limit] [VALID UNTIL 'timestamp']
```

**参数**
| 参数 | 类型 | 说明 |
|------|------|------|
| `username` | `STRING` | 用户名 |
| `password` | `STRING` | 密码；存储为 SCRAM-SHA-256 verifier |
| `SUPERUSER` | `OPTION` | 创建超级用户（默认普通用户） |

**示例**
```sql
CREATE USER alice WITH PASSWORD 'secret123';
CREATE USER admin WITH PASSWORD 'change-this-password' SUPERUSER;
```

---

## 2. DML - 数据操纵

### INSERT INTO

**语法**
```sql
INSERT INTO table_name (column1, column2, ...) VALUES (value1, value2, ...)
INSERT INTO table_name (column1, column2, ...) SELECT select_clause
```

**参数**
| 参数 | 类型 | 说明 |
|------|------|------|
| `table_name` | `STRING` | 目标表名 |
| `columnN` | `STRING` | 列名列表，必须显式指定 |
| `valueN` | `LITERAL` | 插入值，字符串用单引号包裹 |

**示例**
```sql
INSERT INTO users (id, name, email, age) VALUES (1, 'Alice', 'alice@example.com', 25);
INSERT INTO users (id, name, email, age) VALUES (2, 'Bob', 'bob@example.com', 30);
INSERT INTO temp_results (id, score) SELECT id, score FROM exams WHERE passed = 1;
```

---

### REPLACE INTO

**语法**
```sql
REPLACE INTO table_name (column1, column2, ...) VALUES (value1, value2, ...)
```

**说明** 如果存在主键冲突，先删除旧行再插入新行。

**示例**
```sql
REPLACE INTO users (id, name, email) VALUES (1, 'Alice Smith', 'alice@new.com');
```

---

### UPSERT（INSERT ... ON CONFLICT）

**语法**
```sql
INSERT INTO table_name (column1, column2, ...) VALUES (value1, value2, ...)
ON CONFLICT [(conflict_column [, ...])] DO NOTHING
```

```sql
INSERT INTO table_name (column1, column2, ...) VALUES (value1, value2, ...)
ON CONFLICT (conflict_column [, ...]) DO UPDATE SET column = value [, ...]
```

使用匹配主键或唯一约束的列作为冲突目标，也可以用 `ON CONFLICT ON CONSTRAINT 约束名`。`DO NOTHING` 会跳过该目标上重复的记录。`DO UPDATE` 会尝试更新已有记录。可以在 `SET` 中使用 `excluded.列名` 引用拟插入的值，也可以用 `WHERE` 检查已有记录及拟插入的值。

在未启用行级权限的普通非分区表上，按非主键唯一编号更新时，如果另一笔事务还在写相应记录，当前语句会先等待，再按当前记录判断更新条件。部分索引、涉及其他表的表达式及分区表仍有兼容性缺口。[并发测试](test-report.md#upsert-current-unique-row)

**示例**
```sql
INSERT INTO users (id, name, age) VALUES (1, 'Alice', 26)
ON CONFLICT (id) DO UPDATE SET name = 'Alice', age = 26;
```

---

### UPDATE

**语法**
```sql
UPDATE table_name SET column1 = value1 [, column2 = value2, ...] [WHERE condition]
UPDATE target_table SET ... FROM source_table WHERE join_condition
```

**参数**
| 参数 | 类型 | 说明 |
|------|------|------|
| `table_name` | `STRING` | 要更新的表 |
| `column = value` | `ASSIGN` | 列赋值，值可为常量或表达式 |
| `condition` | `EXPR` | 可选，WHERE 过滤条件 |

**示例**
```sql
UPDATE users SET age = 26 WHERE id = 1;
UPDATE users SET status = 0 WHERE age > 60;
UPDATE orders SET amount = amount * 1.1 FROM users WHERE orders.user_id = users.id AND users.vip = 1;
```

---

### DELETE

**语法**
```sql
DELETE FROM table_name [WHERE condition]
DELETE FROM target_table USING source_table WHERE join_condition
```

**参数** 同 UPDATE。

**示例**
```sql
DELETE FROM users WHERE id = 1;
DELETE FROM orders WHERE amount < 10;
DELETE FROM logs USING users WHERE logs.user_id = users.id AND users.status = 0;
```

---

### MERGE INTO

**常见写法**
```sql
MERGE INTO target_table USING (SELECT ...) AS source ON condition
WHEN MATCHED THEN UPDATE SET column = { value | DEFAULT } [, ...]
WHEN NOT MATCHED THEN INSERT (column1, ...) VALUES (value1, ...)
```

来源可以是普通表、受支持的连接、`VALUES` 或 `SELECT`。可以按顺序写多条 `WHEN`，在第一次满足条件时更新、插入、删除或跳过该行。插入分支可以省略列名、使用 `DEFAULT` 或为整行使用 `INSERT DEFAULT VALUES`。`RETURNING` 可以取回目标及来源的列。 [用法与限制](MANUAL.md#merge)

更新分支也可以写 `SET (column1, column2) = ROW(value1, value2)`。两列及以上可省略 `ROW`，任意一项可用 `DEFAULT`。 [示例](MANUAL.md#merge)

用 `SET (column1, column2) = (SELECT ...)` 从查询结果取值。列数须相同，查询最多返回一行。 [子查询示例](MANUAL.md#merge)

**示例**
```sql
MERGE INTO users AS t
USING (SELECT id, name, email FROM temp_users WHERE email IS NOT NULL) AS s
ON t.id = s.id
WHEN MATCHED THEN UPDATE SET name = s.name, email = s.email
WHEN NOT MATCHED THEN INSERT (id, name, email) VALUES (s.id, s.name, s.email);
```

---

### LOAD DATA INFILE

**语法**
```sql
LOAD DATA INFILE 'file_path' INTO TABLE table_name
```

**参数**
| 参数 | 类型 | 说明 |
|------|------|------|
| `file_path` | `STRING` | CSV 文件路径 |
| `table_name` | `STRING` | 目标表名 |

**说明** 从 CSV 文件批量导入数据，第一行为列名标题。

**示例**
```sql
LOAD DATA INFILE '/tmp/users.csv' INTO TABLE users;
```

---

## 3. DQL - 数据查询

### TABLE

```sql
TABLE [ONLY] table_name [*]
[ORDER BY column_name [ASC | DESC] [, ...]]
[LIMIT n] [OFFSET m];
```

读取表或已填充物化视图的所有列。支持 `FETCH FIRST`、从继承表读取、查询合并，以及用于 `WITH` 和 `FROM` 子查询。也可用于 `EXISTS`、`IN`、`ANY`、`ALL`、取单个值的子查询和 `ARRAY`。当左侧写成 `(product_id, warehouse_id)` 时，比较查询要按同样顺序返回两列。表别名和筛选条件可以写在外层 `SELECT`。 [使用手册](MANUAL.md#table-query)

`(product_id, warehouse_id) = (TABLE chosen)` 可以与 `chosen` 中的一行比较。零行返回空值，多于一行会报错。 [多列比较用法](MANUAL.md#row-subquery)

表达式里的子查询可以用 `UNION ALL` 合并结果。每一组可以用括号包住，在组内排序并限制条数。合并后的结果也可以再排序和限制条数。 [完整示例](MANUAL.md#parenthesized-subquery)

合并结果也可以写在 `FROM` 里，例如 `FROM ((TABLE product_ids) UNION ALL VALUES (42)) AS products(id)`。外层可以通过别名筛选、排序或连接。 [查询示例](MANUAL.md#derived-set-query)

用 `SELECT name COLLATE "C" … UNION … ORDER BY name` 可以指定合并结果的文字排序规则。 [完整示例](MANUAL.md#set-collation)

### SELECT

用 `IN` 或 `BETWEEN` 按整数主键筛选时，可以同时指定排序和行数限制。[查看示例](MANUAL.md#integer-ranges-20261226)

**语法**
```sql
SELECT
    [DISTINCT]
    {* | column_name [AS alias] | expression | aggregate_function(...) | window_function(...) OVER (...)} [, ...]
FROM table_name [AS alias]
[WHERE condition]
[GROUP BY column_name [, ...]]
[HAVING condition]
[ORDER BY column_name [ASC | DESC] [, ...]]
[LIMIT n [OFFSET m]]
[FOR UPDATE | FOR SHARE [NOWAIT | SKIP LOCKED]]
```

**参数**
| 参数 | 类型 | 说明 |
|------|------|------|
| `DISTINCT` | `FLAG` | 去重 |
| `column_name` | `STRING` | 列名或表达式 |
| `table_name` | `STRING` | 表名，可为子查询 `(SELECT ...) AS alias` |
| `condition` | `EXPR` | 条件表达式，支持 `=`, `<>`, `!=`, `<`, `>`, `<=`, `>=`, `LIKE`, `BETWEEN`, `IN`, `IS NULL`, `IS NOT NULL` |
| `aggregate_function` | `FUNC` | `SUM`, `COUNT`, `AVG`, `MAX`, `MIN` |
| `window_function` | `FUNC` | 见 [窗口函数](#窗口函数) |
| `LIMIT n` | `INT` | 返回最多 n 行 |
| `OFFSET m` | `INT` | 跳过前 m 行 |
| `FOR UPDATE` | `FLAG` | 对返回行加排他锁 |
| `FOR SHARE` | `FLAG` | 对返回行加共享锁 |

可以在表名和别名之后加 `TABLESAMPLE SYSTEM (比例)` 或 `TABLESAMPLE BERNOULLI (比例)`。可选的 `REPEATABLE (种子)` 放在比例后面。[抽样用法](MANUAL.md#table-sample)

**示例**
```sql
-- 基础查询
SELECT id, name, age FROM users WHERE age > 20 ORDER BY age DESC;

-- 去重
SELECT DISTINCT city FROM users;

-- 聚合 + 分组 + HAVING
SELECT status, COUNT(*) AS cnt, AVG(age) AS avg_age
FROM users
GROUP BY status
HAVING COUNT(*) > 5;

-- LIMIT + OFFSET（分页）
SELECT id, name FROM users ORDER BY id LIMIT 10 OFFSET 20;

-- 窗口函数
SELECT id, name, age,
       RANK() OVER (ORDER BY age DESC) AS age_rank,
       ROW_NUMBER() OVER (PARTITION BY status ORDER BY age) AS row_num
FROM users;

-- FOR UPDATE（悲观锁）
SELECT * FROM orders WHERE status = 0 FOR UPDATE;
```

---

### JOIN

**语法**
```sql
SELECT ... FROM table1
[INNER] JOIN table2 ON condition
| LEFT JOIN table2 ON condition
| RIGHT JOIN table2 ON condition
| CROSS JOIN table2
```

**说明** 支持 Nested Loop Join、Hash Join、Merge Join，优化器根据统计信息自动选择。

**示例**
```sql
SELECT users.name, orders.amount
FROM users
JOIN orders ON users.id = orders.user_id;

SELECT users.name, orders.order_id
FROM users
LEFT JOIN orders ON users.id = orders.user_id;

SELECT a.name, b.name AS referrer
FROM users a
LEFT JOIN users b ON a.referral_id = b.id;
```

---

### UNION

**语法**
```sql
SELECT ... UNION [ALL] SELECT ...
```

**说明** `UNION` 去重，`UNION ALL` 保留全部行。

**示例**
```sql
SELECT name, email FROM users WHERE status = 1
UNION
SELECT name, email FROM archived_users WHERE status = 1;
```

---

### SELECT INTO OUTFILE

**语法**
```sql
SELECT ... INTO OUTFILE 'file_path'
```

**说明** 将查询结果导出为 CSV 文件。

**示例**
```sql
SELECT id, name, email FROM users INTO OUTFILE '/tmp/users_export.csv';
```

---

### WITH (CTE)

**语法**
```sql
WITH cte_name AS (SELECT ...)
[, cte_name2 AS (SELECT ...)]
SELECT ... FROM cte_name ...
```

**示例**
```sql
WITH vip_users AS (
    SELECT id, name FROM users WHERE vip = 1
)
SELECT vip_users.name, orders.amount
FROM vip_users
JOIN orders ON vip_users.id = orders.user_id;
```

---

## 4. TCL - 事务控制

### BEGIN

**语法**
```sql
BEGIN [TRANSACTION] [ISOLATION LEVEL {READ UNCOMMITTED | READ COMMITTED | REPEATABLE READ | SERIALIZABLE}]
```

**参数**
| 参数 | 类型 | 说明 |
|------|------|------|
| `ISOLATION LEVEL` | `ENUM` | 事务隔离级别，默认 `READ COMMITTED` |

**说明** 开启一个新事务，分配唯一的事务 ID，注册到活跃事务集合。基于 MVCC + ReadView 实现快照读。

**示例**
```sql
BEGIN;
BEGIN TRANSACTION ISOLATION LEVEL SERIALIZABLE;
```

---

### LOCK TABLE

在事务中可以指定表锁模式。下面的命令允许其他连接查询订单，同时阻止其他事务写入它。如果已经有冲突的锁，`NOWAIT` 会立即返回 `55P03`。省略 `NOWAIT` 时按连接的 `lock_timeout` 设置等待。

```sql
BEGIN;
LOCK TABLE orders IN SHARE MODE NOWAIT;
COMMIT;
```

默认的 PostgreSQL 模式支持 `ACCESS SHARE`、`ROW SHARE`、`ROW EXCLUSIVE`、`SHARE UPDATE EXCLUSIVE`、`SHARE`、`SHARE ROW EXCLUSIVE`、`EXCLUSIVE` 及 `ACCESS EXCLUSIVE`。回到保存点会恢复当时持有的锁。[两连接示例与冲突测试](test-report.md#relation-lock-modes-and-savepoints)

---

### COMMIT

**语法**
```sql
COMMIT
```

**说明** 提交当前事务，所有修改对后续事务可见。

**示例**
```sql
BEGIN;
INSERT INTO users (id, name) VALUES (10, 'Tom');
COMMIT;
```

---

### ROLLBACK

**语法**
```sql
ROLLBACK
ROLLBACK TO SAVEPOINT savepoint_name
```

**说明** 回滚当前事务或回滚到指定保存点。

**示例**
```sql
BEGIN;
INSERT INTO users (id, name) VALUES (11, 'Jerry');
ROLLBACK;  -- Jerry 不会插入

BEGIN;
SAVEPOINT sp1;
DELETE FROM users WHERE id = 1;
ROLLBACK TO SAVEPOINT sp1;  -- 撤销 DELETE
COMMIT;
```

---

### SAVEPOINT

**语法**
```sql
SAVEPOINT savepoint_name
```

**示例**
```sql
BEGIN;
SAVEPOINT before_update;
UPDATE users SET age = 99 WHERE id = 1;
ROLLBACK TO SAVEPOINT before_update;
COMMIT;
```

---

### RELEASE SAVEPOINT

**语法**
```sql
RELEASE SAVEPOINT savepoint_name
```

**说明** 释放保存点，释放后不能再回滚到该点。

**示例**
```sql
BEGIN;
SAVEPOINT sp1;
INSERT INTO users (id, name) VALUES (12, 'Kate');
RELEASE SAVEPOINT sp1;
COMMIT;
```

---

### Advisory lock functions

**语法**
```sql
SELECT pg_advisory_lock(bigint)
SELECT pg_advisory_lock(integer, integer)
SELECT pg_advisory_lock_shared(...)
SELECT pg_try_advisory_lock(...)
SELECT pg_try_advisory_lock_shared(...)
SELECT pg_advisory_xact_lock(...)
SELECT pg_advisory_xact_lock_shared(...)
SELECT pg_try_advisory_xact_lock(...)
SELECT pg_try_advisory_xact_lock_shared(...)
SELECT pg_advisory_unlock(...)
SELECT pg_advisory_unlock_shared(...)
SELECT pg_advisory_unlock_all()
```

按数据库和任务编号区分顾问锁。一个 `bigint` 和两个 `integer` 对应不同的锁。会话锁可以重复申请，每次解锁只释放一次。事务锁在提交或回滚时自动释放。多个连接可以同时持有共享锁，排他锁会阻止其他连接持有同一把锁。

`pg_try_*` 返回能否取得锁，单次解锁返回是否成功。其他函数成功时返回 `void`，客户端看到空白。任一参数为 `NULL` 时返回 `NULL`。在 PL/pgSQL 里可以用 `PERFORM pg_advisory_xact_lock(42);` 等待锁，也可以用 `IF pg_try_advisory_xact_lock(42) THEN` 判断是否成功。[双连接示例](MANUAL.md#advisory-functions-20261226)

---

### LISTEN / NOTIFY / UNLISTEN

**语法**
```sql
LISTEN channel
NOTIFY channel [, 'payload']
UNLISTEN channel
UNLISTEN *
SELECT pg_notify(channel_text, payload_text)
SELECT pg_listening_channels()
SELECT pg_notification_queue_usage()
```

**说明** LISTEN/UNLISTEN 和 NOTIFY 在 COMMIT 后生效，ROLLBACK 丢弃；
接收连接只在事务之间收到异步 `NotificationResponse`。channel identifier
最长 63 bytes，payload 必须短于 8000 bytes。队列按数据库和 backend
隔离并受 `max_notify_queue_pages` 限制，提交前容量不足返回 `54000`。

---

### CHECKPOINT

**语法**
```sql
CHECKPOINT
```

**说明** 强制将所有已加载的脏 heap/index 缓存刷盘并写入 checkpoint WAL 记录，加速崩溃恢复；归档成功后会回收 checkpoint 之前的完整 WAL 段，保留包含 checkpoint 的段。

**示例**
```sql
CHECKPOINT;
```

---

### VACUUM

**语法**
```sql
VACUUM [(option [, ...])] [table_target [, ...]]
VACUUM FULL [ANALYZE] [table_target [, ...]]
VACUUM ANALYZE [table_target [, ...]]

table_target = table_name [(column_name [, ...])]
```

普通 `VACUUM` 回收已删除行占用的空间。未指定表名时处理当前库的表。常用选项包括 `FULL`、`ANALYZE`、`VERBOSE`、`PARALLEL integer`、`PROCESS_MAIN boolean` 和 `PROCESS_TOAST boolean`。`PARALLEL 0` 按串行模式运行。两个清理选项默认开启，可以独立关闭。`ANALYZE` 仍会更新统计。表名后写列清单时需要启用 `ANALYZE`。

`VACUUM FULL` 默认重写主表、已有的长值数据文件及两者的索引。使用 `PROCESS_MAIN FALSE` 时，只重写长值文件及其索引。`FULL` 与 `PROCESS_TOAST FALSE` 组合时返回 `0A000`。`FREEZE` 尚未支持。`VACUUM` 应在事务块之外调用。[使用示例与边界](MANUAL.md#分开清理主表和长值) · [查看进度](MANUAL.md#查看表维护进度)

**示例**
```sql
VACUUM;
VACUUM users;
VACUUM (PROCESS_TOAST FALSE) users;
VACUUM (PROCESS_MAIN FALSE) users;
VACUUM (FULL, PROCESS_MAIN FALSE) users;
VACUUM (ANALYZE) users (age, status);
```

---

### SET TRANSACTION ISOLATION LEVEL

**语法**
```sql
SET TRANSACTION ISOLATION LEVEL {READ UNCOMMITTED | READ COMMITTED | REPEATABLE READ | SERIALIZABLE}
```

**示例**
```sql
SET TRANSACTION ISOLATION LEVEL REPEATABLE READ;
```

---

## 5. DCL - 权限控制

### GRANT

**语法**
```sql
GRANT privilege [(column1, column2, ...)] ON table_name TO user_name
GRANT role_name TO user_name
GRANT role_name TO user_name WITH ADMIN OPTION
```

**参数**
| 参数 | 类型 | 说明 |
|------|------|------|
| `privilege` | `ENUM` | `SELECT`, `INSERT`, `UPDATE`, `DELETE`, `ALL` |
| `columnN` | `STRING` | 可选，列级权限限制 |
| `table_name` | `STRING` | 表名 |
| `user_name` | `STRING` | 目标用户或角色 |

**示例**
```sql
GRANT SELECT ON users TO readonly_user;
GRANT SELECT, INSERT ON orders TO alice;
GRANT SELECT (name, email) ON users TO reporter;
GRANT readonly TO alice;
GRANT readonly TO alice WITH ADMIN OPTION;
```

---

### REVOKE

**语法**
```sql
REVOKE privilege [(column1, column2, ...)] ON table_name FROM user_name
REVOKE GRANT OPTION FOR privilege [(column1, column2, ...)] ON table_name FROM user_name [CASCADE]
REVOKE role_name FROM user_name
REVOKE ADMIN OPTION FOR role_name FROM user_name
```

**示例**
```sql
REVOKE INSERT ON orders FROM alice;
REVOKE ALL ON users FROM readonly_user;
REVOKE GRANT OPTION FOR SELECT ON users FROM alice CASCADE;
REVOKE readonly FROM alice;
REVOKE ADMIN OPTION FOR readonly FROM alice;
```

### ALTER DEFAULT PRIVILEGES

**语法（当前支持的表级子集）**
```sql
ALTER DEFAULT PRIVILEGES [FOR ROLE owner] [IN SCHEMA schema]
    {GRANT privilege [, ...] ON {TABLE | TABLES} TO grantee [, ...]
     | REVOKE [GRANT OPTION FOR] privilege [, ...] ON {TABLE | TABLES}
       FROM grantee [, ...]}
```

默认权限仅应用于之后由指定 owner 在目标 schema 创建的表；`REVOKE` 不改写已有表。当前不支持默认权限 grant option、sequence/function 等对象类型，遇到这些语法会 fail-closed 报错。

**示例**
```sql
ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT SELECT, INSERT ON TABLES TO alice;
ALTER DEFAULT PRIVILEGES FOR ROLE app_owner IN SCHEMA public REVOKE SELECT ON TABLES FROM alice;
```

---

## 6. 存储程序

### CREATE PROCEDURE

**语法**
```sql
CREATE PROCEDURE procedure_name AS sql_statement1; sql_statement2; ...
```

**说明** 将多条 SQL 语句封装为存储过程，通过 `CALL` 调用。

**示例**
```sql
CREATE PROCEDURE reset_user_status AS
UPDATE users SET status = 0 WHERE status IS NULL;
```

---

### CREATE FUNCTION

用带类型的参数定义标量函数。下面的 SQL 函数接收整数，返回它的两倍。

```sql
CREATE FUNCTION double_value(x integer) RETURNS integer
LANGUAGE SQL AS $$ SELECT x * 2 $$;

SELECT double_value(21) AS result;  -- 42
```

PL/pgSQL 函数可以使用变量和循环，参见[按组处理任务](MANUAL.md#routine-loop-20261226)。[条件分支](MANUAL.md#query-fixes-20261226)支持 `CASE 值 WHEN 候选值 THEN … END CASE;` 和 `CASE WHEN 条件 THEN … END CASE;` 两种写法。

---

### DO

只执行一次的代码可以写在匿名块里。下面的循环跳过编号 2，取得编号 4 的锁后立即结束。执行 `PERFORM` 时不会向客户端返回查询结果。

```sql
DO $$
BEGIN
    <<tasks>>
    FOR i IN 1..5 LOOP
        CONTINUE tasks WHEN i = 2;
        PERFORM pg_advisory_xact_lock(i);
        EXIT tasks WHEN i = 4;
    END LOOP tasks;
END $$;
```

匿名块中要保留查询结果时，可以用 [`SELECT … INTO`](MANUAL.md#routine-loop-20261226) 存入变量。

在自动提交模式下，块结束时这些[事务锁](#advisory-lock-functions)也会释放。

---

### CALL

**语法**
```sql
CALL procedure_name()
```

**示例**
```sql
CALL reset_user_status();
```

---

## 7. 工具与诊断

### SHOW CONNECTIONS

**说明** 显示当前活跃连接数、总连接数、最大连接数、拒绝连接数。

**输出格式**
```
active_connections: N
total_connections: N
max_connections: N
rejected_connections: N
```

**示例**
```sql
SHOW CONNECTIONS;
```

---

### SHOW PROCESSLIST

**说明** 显示当前所有连接的进程信息（类似 MySQL `SHOW PROCESSLIST`）。

**输出格式**
```
id user host db command time state info
```

**示例**
```sql
SHOW PROCESSLIST;
```

---

### SHOW STATEMENTS

**说明** 显示当前数据库的 SQL 统计信息（调用次数、总耗时、最小/最大/平均耗时）。

**输出格式**
```
query calls total_time min_time max_time mean_time dbname
```

**示例**
```sql
SHOW STATEMENTS;
```

---

### SHOW STATUS

**说明** 显示服务器综合状态：连接数、BufferPool 命中率、查询计划缓存命中率，以及当前数据库的运行时 SQL/事务计数。

**输出格式**
```
active_connections N
total_connections N
max_connections N
rejected_connections N
buffer_pool_hits N
buffer_pool_misses N
buffer_pool_hit_rate X%
runtime_queries N
runtime_failed_queries N
runtime_total_query_time_ms X
runtime_tuples_returned N
runtime_commits N
runtime_rollbacks N
plan_cache_size N
plan_cache_hits N
plan_cache_misses N
plan_cache_hit_rate X%
```

**示例**
```sql
SHOW STATUS;
```

---

### pg_stat_database / pg_stat_tables

**说明** `pg_stat_database` 提供数据库级查询、事务和返回行计数；`pg_stat_tables` 提供当前数据库表的顺序扫描、索引扫描、索引取行、DML 行数及近似存活行数。数据由共享 `RuntimeStats` 在 SQL/执行器/存储边界实时更新，并以当前格式 `.runtime_stats` 快照在 checkpoint/重启时保留；关系重建或删除不会复用旧统计。

**示例**
```sql
SELECT * FROM pg_catalog.pg_stat_database;
SELECT * FROM pg_catalog.pg_stat_tables;
```

---

### SHOW VARIABLES

**说明** 显示当前运行时的配置变量值。

`SHOW max_parallel_workers_per_gather;` 返回当前生效的并行worker配置，单列
TEXT，支持Simple/Extended执行和Statement Describe。该参数在本项目中为进程
级设置，修改配置后需通过现有reload路径应用；SHOW不会自行修改或重载配置。
这不代表普通session SET或所有PostgreSQL配置参数均已兼容。

**示例**
```sql
SHOW VARIABLES;
```

`pg_stat_statements.max` 控制 SQL 归一化统计条目上限，默认 5000，可通过
`SET [GLOBAL] pg_stat_statements.max = N` 设置为 1–1,000,000；超过上限时按调用次数、耗时和 key 确定性淘汰低使用率条目。

---

### SHOW TABLES

**说明** 列出当前数据库的所有表。

**示例**
```sql
SHOW TABLES;
```

---

### SHOW VIEWS

**说明** 列出当前数据库的所有视图，可更新视图会标注基表。

**示例**
```sql
SHOW VIEWS;
```

---

### SHOW MATERIALIZED VIEWS

**说明** 列出当前数据库的所有物化视图。

**示例**
```sql
SHOW MATERIALIZED VIEWS;
```

---

### SHOW COLUMNS

**语法**
```sql
SHOW COLUMNS FROM table_name
SHOW COLUMNS IN table_name
```

**输出格式**
```
field type null key default extra
```

**示例**
```sql
SHOW COLUMNS FROM users;
```

---

### SHOW INDEXES

**说明** 列出当前数据库所有表的索引信息。

**输出格式**
```
table column type include where
```

**示例**
```sql
SHOW INDEXES;
```

---

### SHOW DATABASES

**说明** 列出所有数据库。

**示例**
```sql
SHOW DATABASES;
```

---

### SHOW GRANTS

**语法**
```sql
SHOW GRANTS [FOR user_name]
```

**说明** 显示当前用户或指定用户的权限列表。

**示例**
```sql
SHOW GRANTS;
SHOW GRANTS FOR alice;
```

---

### SHOW TRIGGERS

**说明** 列出当前数据库的所有触发器。

**输出格式**
```
name timing event table action
```

**示例**
```sql
SHOW TRIGGERS;
```

---

### SHOW PROCEDURES

**说明** 列出当前数据库的所有存储过程及其语句数。

**示例**
```sql
SHOW PROCEDURES;
```

---

### SHOW FUNCTIONS

**说明** 列出当前数据库的所有用户定义函数（UDF）和表值函数（TVF）。

**示例**
```sql
SHOW FUNCTIONS;
```

---

### SHOW SLOW LOG

**说明** 显示超过慢查询阈值的查询记录。

**输出格式**
```
timestamp user db ms sql
```

**示例**
```sql
SHOW SLOW LOG;
```

---

### SHOW STATS

**语法**
```sql
SHOW STATS [FOR table_name]
```

**说明** 显示表及列的统计信息：行数、列基数、最小/最大值、最常出现值（MCV）。

**示例**
```sql
SHOW STATS FOR users;
```

---

### SHOW CREATE TABLE

**语法**
```sql
SHOW CREATE TABLE table_name
```

**说明** 显示重建该表的 `CREATE TABLE` DDL 语句。

**示例**
```sql
SHOW CREATE TABLE users;
```

---

### SHOW DEAD TUPLES

**语法**
```sql
SHOW DEAD TUPLES FROM table_name
```

**说明** 显示表中已删除但未清理的行数。

**示例**
```sql
SHOW DEAD TUPLES FROM users;
```

---

### SHOW DEADLOCKS

**说明** 显示历史死锁记录。

**示例**
```sql
SHOW DEADLOCKS;
```

---

### SHOW LOCKS

**说明** 显示当前锁持有和等待情况。

**输出格式**
```
resource holder mode
--- waits ---
waiter holders
```

**示例**
```sql
SHOW LOCKS;
```

---

### SHOW PLAN CACHE

**说明** 显示查询计划缓存中的 SQL 列表。

**示例**
```sql
SHOW PLAN CACHE;
```

---

### SHOW USERS

**语法**
```sql
SHOW USERS;
```

**说明** 显示 `pg_authid` 中所有可登录角色及其权限级别。需要 admin 权限。

**示例**
```sql
SHOW USERS;
-- 输出: username permission
-- admin 1
-- user1 0
```

---

### SHOW ROLES

**语法**
```sql
SHOW ROLES;
```

**说明** 显示 `pg_authid` 中不可登录角色。需要 admin 权限。

**示例**
```sql
CREATE ROLE auditor;
SHOW ROLES;
-- 输出: role_name
-- auditor
```

---

### DESC / DESCRIBE

**语法**
```sql
DESC table_name
DESCRIBE table_name
```

**说明** 显示表结构，同 `SHOW COLUMNS`。

**示例**
```sql
DESC users;
DESCRIBE orders;
```

---

### VIEW TABLE

**语法**
```sql
VIEW TABLE table_name
```

**说明** 打印表的完整结构定义（列信息、主键、外键、索引等）。

**示例**
```sql
VIEW TABLE users;
```

---

### VIEW DATABASE

**说明** 列出当前数据库的所有表名。

**示例**
```sql
VIEW DATABASE;
```

---

### ANALYZE

**语法**
```sql
ANALYZE [table_name [(column_name [, ...])] [, ...]]
ANALYZE TABLE table_name
ANALYZE TABLE table_name COLUMNS (column1, column2, ...)
```

**说明** 收集表和列的统计信息，供查询优化器使用。表名后可以指定各自要更新的列。项目扩展 `ANALYZE TABLE ... COLUMNS` 收集多列联合统计。[使用示例](MANUAL.md#只更新指定列的统计) · [查看进度](MANUAL.md#查看表维护进度)

**示例**
```sql
ANALYZE users (age);
ANALYZE TABLE users;
ANALYZE TABLE users COLUMNS (age, status);
```

---

### DUMP DATABASE

**语法**
```sql
DUMP DATABASE database_name TO 'file_path' [RATE kib_per_second]
```

**说明** extended 模式下提交逻辑 SQL 导出后台作业，立即返回 typed
`job_id/status`。文件仅在完整写入并同步后原子发布；SQL NULL 与空字符串保持区分。

**示例**
```sql
DUMP DATABASE shopdb TO '/tmp/shopdb_backup.sql';
```

---

### BACKUP DATABASE

**语法**
```sql
BACKUP DATABASE database_name TO 'file_path' [RATE kib_per_second]
```

**说明** extended 模式下提交物理快照后台作业（配合 PITR 使用的基础备份）。

**示例**
```sql
BACKUP DATABASE shopdb TO '/backup/shopdb.bak';
```

---

### RESTORE DATABASE (物理恢复 / PITR)

**语法**
```sql
RESTORE DATABASE database_name FROM 'backup_path'
    [PITR 'YYYY-MM-DD HH:MM:SS' ARCHIVE 'archive_dir']
    [RATE kib_per_second]
```

**说明** extended 模式下提交物理恢复后台作业；不读取 DUMP 产生的 SQL 文件。
不带 PITR 子句时用物理备份恢复数据库；带 PITR 时把归档目录中该库时间线的段
回填 pg_wal，并持久化恢复目标，下一次进程启动时恢复重放 WAL。目标含该时刻；
恢复目标单次消费。

**示例**
```sql
RESTORE DATABASE shopdb FROM '/backup/shopdb.bak';
RESTORE DATABASE shopdb FROM '/backup/shopdb.bak'
    PITR '2026-08-23 12:34:56' ARCHIVE '/var/dbms/archive';
```

---

### PG_SWITCH_WAL

**语法**
```sql
PG_SWITCH_WAL;
```

**说明** 将当前 WAL 段零填充关闭,后续记录写入新段;配合 CHECKPOINT 让关闭的段立即可归档。小负载填不满 16 MiB 段时用它确保关键 WAL 已进入归档。

**示例**
```sql
PG_SWITCH_WAL;
CHECKPOINT;
```

---

### CLEAR PLAN CACHE

**说明** extended 模式下提交清空查询计划缓存的后台作业。

**示例**
```sql
CLEAR PLAN CACHE;
```

### SHOW / CANCEL MAINTENANCE JOB

```sql
SHOW MAINTENANCE JOBS;
SHOW MAINTENANCE JOB job_id;
CANCEL MAINTENANCE JOB job_id;
```

**说明** 查询持久化作业的 kind/database/path/status/requested_by/rate/time/error/
cancel_requested typed 字段，或协作取消 queued/running 作业。所有维护 mutation
需要管理员权限且不能在事务块内执行；默认 postgresql18 模式拒绝全部项目语法。

---

### SET / SET GLOBAL（运行时参数）

**语法**
```sql
SET variable_name = value
SET GLOBAL variable_name = value
```

**支持的变量**

普通 `SET` 只修改当前连接的会话状态：

| 参数 | 类型 | 作用域 |
|------|------|--------|
| `statement_timeout` | `INT` | 当前会话，毫秒 |
| `lock_timeout` | `INT` | 当前会话，毫秒 |
| `deadlock_timeout` | `INT` | 当前会话，毫秒 |

慢查询、checkpoint、planner、审计、自动维护和统计上限等进程级参数必须使用
`SET GLOBAL`（extended 模式，管理员）或 `ALTER SYSTEM SET`。两者只持久化，
可 reload 的字段需执行 `SELECT pg_reload_conf()`，启动字段需重启。
参数也可以写入显式 data directory 的 `dbms.conf`；服务启动和 `pg_reload_conf()` 对配置文件采用严格
fail-closed 校验。未知键、重复键、非法布尔值、数值尾随字符、越界值或非有限浮点值都会
拒绝加载，不会用坏值覆盖当前运行配置。

`checkpoint_interval` 默认 30，控制 CLI 主循环的语句计数阈值，不控制网络服务
后台 checkpoint 的时间间隔。`buffer_pool_frames` 当前只保存/显示配置，未接入
实际缓冲池容量；`pg_settings` 的相关显示限制见[手册第 25 节](MANUAL.md#25-guc-参数配置)。

typed DDL 的列类型也采用 fail-closed 边界：未知类型或非法类型修饰符会在 CREATE/ALTER
真正写入关系文件前报错，不会自动改写为 `varchar`；当前已支持的别名和 `serial` 自动序列
按既有存储工厂映射。

**示例**
```sql
SET statement_timeout = 5000;
SET lock_timeout = 1000;
SET compatibility_mode = extended;
SET GLOBAL slow_query_threshold = 100.0;
SET GLOBAL checkpoint_interval = 100;
SET GLOBAL audit_level = 2;
ALTER SYSTEM SET work_mem = 65536;
```

---

### SET TIMEZONE

**语法**
```sql
SET TIMEZONE = 'timezone_string'
SET TIME ZONE 'timezone_string'
```

**示例**
```sql
SET TIMEZONE = '+08:00';
```

---

### SET AUTO_VACUUM

**语法**
```sql
SET GLOBAL AUTO_VACUUM = value
```

**说明** 设置自动 VACUUM 阈值（死行数达到该值时触发）。

**示例**
```sql
SET GLOBAL AUTO_VACUUM_THRESHOLD = 1000;
```

---

### PREPARE

下面的 SQL 命令使用 `?` 作为占位符。通过 PostgreSQL 客户端协议绑定 `$1` 等参数时，请参阅[按整数主键查询和分批取数据](MANUAL.md#bound-query-20261226)。

**语法**
```sql
PREPARE statement_name FROM 'sql_template'
```

**参数**
| 参数 | 类型 | 说明 |
|------|------|------|
| `statement_name` | `STRING` | 预编译语句名称 |
| `sql_template` | `STRING` | SQL 模板，用 `?` 作为占位符 |

**示例**
```sql
PREPARE stmt1 FROM 'SELECT * FROM users WHERE age > ?';
```

---

### EXECUTE

**语法**
```sql
EXECUTE statement_name [USING (value1, value2, ...)]
```

**参数**
| 参数 | 类型 | 说明 |
|------|------|------|
| `statement_name` | `STRING` | 预编译语句名称 |
| `valueN` | `LITERAL` | 替换占位符的实际值 |

**示例**
```sql
EXECUTE stmt1 USING (25);
```

---

### DEALLOCATE PREPARE

**语法**
```sql
DEALLOCATE PREPARE statement_name
```

**说明** 删除预编译语句，释放资源。

**示例**
```sql
DEALLOCATE PREPARE stmt1;
```

---

### EXPLAIN

**语法**
```sql
EXPLAIN SELECT ...
EXPLAIN ANALYZE SELECT ...
EXPLAIN (FORMAT JSON) SELECT ...
EXPLAIN (ANALYZE, TIMING OFF) VALUES (...) [LIMIT ...] [OFFSET ...]
```

显示查询的执行计划。加上 `ANALYZE` 会执行查询并报告实际行数。用 `TIMING OFF` 可以省去耗时显示。

**示例**
```sql
EXPLAIN SELECT * FROM users WHERE age > 20;
EXPLAIN ANALYZE SELECT u.name, o.amount FROM users u JOIN orders o ON u.id = o.user_id;
EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF) VALUES (1), (2), (3) LIMIT 1 OFFSET 1;
```

---

## 8. 数据类型

| 类型 | 说明 | 存储大小 | 示例值 |
|------|------|----------|--------|
| `INT` / `INTEGER` | 有符号整数 | 8 字节 | `42`, `-100` |
| `SMALLINT` | 短整数 | 8 字节 | `10` |
| `BIGINT` | 长整数 | 8 字节 | `9223372036854775807` |
| `FLOAT` | 单精度浮点 | 4 字节 | `3.14` |
| `DOUBLE` | 双精度浮点 | 8 字节 | `3.1415926535` |
| `MONEY` | 货币类型（双精度） | 8 字节 | `99.99` |
| `BOOL` / `BIT` | 布尔值 | 1 字节 | `true`, `false` |
| `DATE` | 日期 | 4 字节 | `'2024-01-15'` |
| `TIME` | 时间 | 4 字节 | `'14:30:00'` |
| `DATETIME` | 日期时间 | 8 字节 | `'2024-01-15 14:30:00'` |
| `TIMESTAMP` | 时间戳 | 8 字节 | `'2024-01-15 14:30:00'` |
| `TIMESTAMPTZ` | 带时区时间戳 | 8 字节 | `'2024-01-15 14:30:00+08'` |
| `CHAR(n)` | 定长字符串 | n 字节 | `'hello'` |
| `VARCHAR(n)` | 变长字符串 | 实际长度 + 开销 | `'hello world'` |
| `NCHAR(n)` | 定长 Unicode 字符串 | n 字节 | `'中文'` |
| `NVARCHAR(n)` | 变长 Unicode 字符串 | 实际长度 + 开销 | `'中文测试'` |
| `BLOB` | 二进制大对象 | 变长 | 存储二进制数据 |
| `TEXT` | 文本大对象 | 变长 | 存储长文本 |
| `JSON` | JSON 文本 | 变长，最大 64KB | `'{"a":1}'` |
| `JSONB` | 二进制 JSON（带验证） | 变长，最大 64KB | `'{"a":1}'` |
| `ARRAY <type>` | 数组 | 变长 | `ARRAY INT` |

**说明**
- 每行使用 PostgreSQL 风格 HeapTupleHeader（`xmin`/`xmax`/`ctid`、null bitmap 和对齐信息）。
- `VARCHAR`、`TEXT`、`BLOB`、`JSON`、`JSONB` 为变长类型，行内存储偏移数组 + 实际数据。
- 单行数据超过页可用空间时，大字段自动存放到溢出页。

---

## 9. 函数

### 9.1 标量函数

| 函数 | 参数 | 返回值 | 说明 | 示例 |
|------|------|--------|------|------|
| `LENGTH(s)` | `STRING` | `INT` | 字符串长度 | `LENGTH('hello')` → `5` |
| `CHAR_LENGTH(s)` | `STRING` | `INT` | 字符数 | `CHAR_LENGTH('中文')` → `2` |
| `UPPER(s)` | `STRING` | `STRING` | 转大写 | `UPPER('hello')` → `'HELLO'` |
| `LOWER(s)` | `STRING` | `STRING` | 转小写 | `LOWER('HELLO')` → `'hello'` |
| `TRIM(s)` | `STRING` | `STRING` | 去除首尾空格 | `TRIM('  hello  ')` → `'hello'` |
| `SUBSTRING(s, start, len)` | `STRING, INT, INT` | `STRING` | 子串 | `SUBSTRING('hello', 1, 3)` → `'ell'` |
| `CONCAT(s1, s2, ...)` | `STRING...` | `STRING` | 拼接字符串 | `CONCAT('a', 'b')` → `'ab'` |
| `ABS(n)` | `NUMERIC` | `NUMERIC` | 绝对值 | `ABS(-5)` → `5` |
| `ROUND(n, d)` | `NUMERIC, INT` | `NUMERIC` | 四舍五入 | `ROUND(3.1415, 2)` → `3.14` |
| `CEIL(n)` | `NUMERIC` | `NUMERIC` | 向上取整 | `CEIL(3.2)` → `4` |
| `FLOOR(n)` | `NUMERIC` | `NUMERIC` | 向下取整 | `FLOOR(3.8)` → `3` |
| `NOW()` | 无 | `TIMESTAMP` | 当前时间戳 | `NOW()` |
| `CURRENT_TIMESTAMP` | 无 | `TIMESTAMP` | 同 `NOW()` | `CURRENT_TIMESTAMP` |
| `EXTRACT(part FROM t)` | 字段名，日期、时间、时间戳或时间间隔 | `NUMERIC` | 提取指定字段 | `EXTRACT(SECOND FROM INTERVAL '1 second')` → `1.000000` |
| `date_part(part, t)` | 字段名文本，日期、时间、时间戳或时间间隔 | `DOUBLE PRECISION` | 提取指定字段 | `date_part('second', INTERVAL '1 second')` → `1` |
| `CAST(expr AS type)` | `ANY, STRING` | `type` | 类型转换 | `CAST('123' AS INT)` |
| `CONVERT(expr, type)` | `ANY, STRING` | `type` | 同 `CAST` | `CONVERT('123', INT)` |
| `TO_NUMBER(s)` | `STRING` | `NUMERIC` | 字符串转数字 | `TO_NUMBER('42')` → `42` |
| `TO_CHAR(n, fmt)` | `NUMERIC, STRING` | `STRING` | 数字转字符串 | `TO_CHAR(42, '999')` |
| `TO_DATE(s, fmt)` | `STRING, STRING` | `DATE` | 字符串转日期 | `TO_DATE('2024-01-15', 'YYYY-MM-DD')` |
| `COALESCE(v1, v2, ...)` | `ANY...` | `ANY` | 返回第一个非 NULL | `COALESCE(NULL, 'a')` → `'a'` |
| `NULLIF(a, b)` | `ANY, ANY` | `ANY` | a=b 时返回 NULL | `NULLIF(1, 1)` → `NULL` |
| `REPLACE(s, from, to)` | `STRING, STRING, STRING` | `STRING` | 替换子串 | `REPLACE('abc', 'b', 'X')` → `'aXc'` |
| `POSITION(sub IN s)` | `STRING, STRING` | `INT` | 子串位置 | `POSITION('b' IN 'abc')` → `2` |
| `INSTR(s, sub)` | `STRING, STRING` | `INT` | 同 `POSITION` | `INSTR('abc', 'b')` → `2` |
| `CASE WHEN(cond1, val1, cond2, val2, ..., elseVal)` | `ANY...` | `ANY` | 条件分支 | `CASE WHEN(age>18, 'adult', 'minor')` |

### 9.2 JSONB 函数

| 函数 | 参数 | 返回值 | 说明 | 示例 |
|------|------|--------|------|------|
| `JSONB_EXTRACT(json, path)` | `JSONB, STRING` | `STRING` | 按路径提取 JSON 片段 | `JSONB_EXTRACT(data, '$.name')` |
| `JSONB_EXTRACT_TEXT(json, path)` | `JSONB, STRING` | `STRING` | 按路径提取标量文本 | `JSONB_EXTRACT_TEXT(data, '$.name')` |
| `JSONB_CONTAINS(json, key)` | `JSONB, STRING` | `BOOL` | 是否包含指定键 | `JSONB_CONTAINS(data, 'name')` |
| `JSONB_EXISTS(json, path)` | `JSONB, STRING` | `BOOL` | 路径是否存在 | `JSONB_EXISTS(data, '$.items[0]')` |
| `JSONB_PRETTY(json)` | `JSONB` | `STRING` | 格式化 JSON | `JSONB_PRETTY(data)` |

### 9.3 聚合函数

| 函数 | 参数 | 返回值 | 说明 | 示例 |
|------|------|--------|------|------|
| `SUM(expr)` | `NUMERIC` | `NUMERIC` | 求和 | `SUM(amount)` |
| `COUNT(*)` | 无 | `INT` | 计数（含 NULL） | `COUNT(*)` |
| `COUNT(expr)` | `ANY` | `INT` | 计数（排除 NULL） | `COUNT(name)` |
| `COUNT(DISTINCT expr)` | `ANY` | `INT` | 去重计数 | `COUNT(DISTINCT city)` |
| `AVG(expr)` | `NUMERIC` | `NUMERIC` | 平均值 | `AVG(age)` |
| `MAX(expr)` | `ANY` | `ANY` | 最大值 | `MAX(age)` |
| `MIN(expr)` | `ANY` | `ANY` | 最小值 | `MIN(age)` |

### 9.4 窗口函数

| 函数 | 说明 | 示例 |
|------|------|------|
| `ROW_NUMBER() OVER (...)` | 行号，从 1 开始 | `ROW_NUMBER() OVER (ORDER BY age DESC)` |
| `RANK() OVER (...)` | 排名，同值同排名，跳号 | `RANK() OVER (ORDER BY score DESC)` |
| `DENSE_RANK() OVER (...)` | 密集排名，同值同排名，不跳号 | `DENSE_RANK() OVER (ORDER BY score DESC)` |
| `LAG(expr, offset, default) OVER (...)` | 前 offset 行值 | `LAG(amount, 1, 0) OVER (ORDER BY date)` |
| `LEAD(expr, offset, default) OVER (...)` | 后 offset 行值 | `LEAD(amount, 1, 0) OVER (ORDER BY date)` |
| `FIRST_VALUE(expr) OVER (...)` | 分区第一行值 | `FIRST_VALUE(name) OVER (PARTITION BY dept)` |
| `LAST_VALUE(expr) OVER (...)` | 分区最后一行值 | `LAST_VALUE(name) OVER (PARTITION BY dept)` |
| `NTILE(n) OVER (...)` | 分 n 桶 | `NTILE(4) OVER (ORDER BY score)` |
| `PERCENT_RANK() OVER (...)` | 百分比排名 | `PERCENT_RANK() OVER (ORDER BY score)` |
| `SUM/AVG/COUNT/MAX/MIN OVER (...)` | 聚合窗口函数 | `SUM(amount) OVER (PARTITION BY user_id)` |

---

## 附录：条件表达式语法

WHERE、HAVING、ON 子句支持的条件运算符：

| 运算符 | 说明 | 示例 |
|--------|------|------|
| `=` | 等于 | `age = 25` |
| `<>`, `!=` | 不等于 | `status <> 0` |
| `<`, `>`, `<=`, `>=` | 比较 | `age > 18` |
| `LIKE` | 模糊匹配（`%` 通配符） | `name LIKE 'A%'` |
| `BETWEEN ... AND ...` | 范围 | `age BETWEEN 18 AND 60` |
| `IN (...)` | 在列表中 | `status IN (1, 2, 3)` |
| `IS NULL` | 是 NULL | `email IS NULL` |
| `IS NOT NULL` | 不是 NULL | `email IS NOT NULL` |
| `AND` | 逻辑与 | `age > 18 AND status = 1` |
| `OR` | 逻辑或 | `status = 0 OR status = 2` |

**三值逻辑说明**：比较涉及 NULL 时结果为 UNKNOWN，WHERE 子句中 UNKNOWN 被当作 FALSE 处理（即 NULL 不满足任何等值比较条件）。
