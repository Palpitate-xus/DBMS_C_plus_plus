# DBMS 使用手册

> 历史基准原始数据不随 Git 仓库提供。本文中的 `benchmarks/` 路径仅指可能存在的本地可选证据；新克隆仓库没有这些文件，原始结果只能在另行取得数据后复核。文中的测试与性能摘要仍保留。

**零列查询：** 普通表的查询会返回实际匹配的空行。无筛选或排序时，扫描可以跳过大字段。零列表可以插入和删除记录，写法见[示例](#zero-column-writes)。函数来源及零列去重仍有差距。[当前测试](test-report.md#zero-width-read-20261123) · [早期查询复核](test-report.md#zero-projection-argument-audit-20261108)

<a id="index-vectors-20261225"></a>

## 查看索引中的列和排序方式

想知道索引用了哪些列，可以用 `pg_get_indexdef` 读出建索引语句。下面的例子先按店铺升序排，再按金额降序排，金额为空的放在最后。

```sql
CREATE TABLE orders(shop integer, total integer, note text);
CREATE INDEX orders_shop ON orders(shop, total DESC NULLS LAST) INCLUDE(note);
SELECT indkey, indoption, pg_get_indexdef(indexrelid)
FROM pg_index WHERE indexrelid = 'orders_shop'::regclass::oid;
```

返回的 `indkey` 是 `1 2 3`，对应原表的三列。第三列 `note` 只保存在索引中，不参与排序，所以 `indoption` 只有 `0 1` 两项。要保证查询结果的顺序，仍应在查询中写 `ORDER BY`。

| B 树的 indoption | 排序方向 | 空值位置 |
| --- | --- | --- |
| 0 | 升序 | 最后 |
| 1 | 降序 | 最后 |
| 2 | 升序 | 最前 |
| 3 | 降序 | 最前 |

`indkey` 使用表中原有的列编号，删除其他列后不会重新编号。表达式占用的位置用 0 表示。`indcollation` 列出各键使用的排序规则编号，`indclass` 列出对应的操作符类编号。例如 `lower(label)` 返回文本，使用文本的默认操作符类。

列表的下标从 0 开始。接着运行下面的查询，第一项返回列号 1，第二项返回前两个键的排序设置 `{0,1}`。超出范围的单个下标返回 `NULL`。

```sql
SELECT indkey[0], indoption[0:1]
FROM pg_index WHERE indexrelid = 'orders_shop'::regclass::oid;
```

对于 `lower(text)` 和 `upper(varchar)` 等大小写转换索引，`pg_get_expr(indexprs, indrelid)` 能把目录中的表达式还原成 SQL。

可以用 `SELECT * FROM pg_index` 读取支持的索引记录。系统目录可展示本文的排序设置，查询优化器目前仍可能为混合方向的键单独排序。非唯一 B 树索引显式指定 `COLLATE` 或操作符类时会报 `0A000`。旧索引的处理方法见[升级说明](PACKAGING.md#index-vectors-20261225)。

<a id="toast-catalog-20261225"></a>

## 查看长文本的存储表和索引

普通表中可能放不下一整行时，数据库会为大字段登记一张辅助表，通常称为 TOAST 表。建表时就能查到它，此时表里可以还没有数据。通过原表的 `reltoastrelid` 查找辅助表。值为 0 表示没有登记辅助表。

```sql
CREATE TABLE articles(id integer, body text);
SELECT oid, reltoastrelid FROM pg_class WHERE oid = 'articles'::regclass::oid;
SELECT relname, relkind FROM pg_class
WHERE oid = (SELECT reltoastrelid FROM pg_class WHERE oid = 'articles'::regclass::oid);
SELECT indexrelid, indisunique, indisprimary FROM pg_index
WHERE indrelid = (SELECT reltoastrelid FROM pg_class WHERE oid = 'articles'::regclass::oid);
```

辅助表属于 `pg_toast` 模式，`relkind` 为 `t`。它的索引用大字段编号和分块序号定位内容。读取正文时仍用 `SELECT body FROM articles`。

改表名或移动到其他模式时，以上编号保持不变。切换 `LOGGED` 和 `UNLOGGED` 时，原表编号保留，辅助表和索引会换新编号。删表时三者一起删除。[升级注意事项](PACKAGING.md#toast-catalog-20261225) · [测试范围](test-report.md#toast-catalog-20261225)

<a id="table-types-20261225"></a>

## 按表名查看行类型

创建普通表时，数据库会登记两个类型。一个表示表中的一整行，另一个表示由多行组成的数组。下面的三列依次给出表、行类型和数组类型的编号。

```sql
CREATE TABLE books(id integer);
SELECT 'books'::regclass::oid, 'books'::regtype::oid, 'books[]'::regtype::oid;
ALTER TABLE books RENAME TO titles;
SELECT 'titles'::regclass::oid, 'titles'::regtype::oid, 'titles[]'::regtype::oid;
```

改名前后，三个编号分别保持不变。也可以从 `pg_class.reltype` 查到行类型的编号，再从 `pg_type.typarray` 查到对应的数组类型。数组的内部名称可能因重名而改变，应用可以用 `titles[]` 查找它。单独删除这两个类型会报 `2BP01`。删除表时，它们也会被删除。

这里验证的是普通表的类型登记和名称查询。临时表、视图、整行表达式和复合值的读写仍需分别验证。[旧库如何升级](PACKAGING.md#table-types-20261225)

<a id="foreign-key-columns-20261225"></a>

## 外键引用多列时怎样写

如果产品编号只在一家店内唯一，订单就需要同时保存店铺编号和产品编号。两组列按位置一一对应。

```sql
CREATE TABLE products(shop_id integer, product_id integer,
                      PRIMARY KEY(shop_id, product_id));
CREATE TABLE orders(shop_id integer, product_id integer,
                    FOREIGN KEY(shop_id, product_id)
                    REFERENCES products(shop_id, product_id));
```

只写一列 `product_id integer REFERENCES products(shop_id, product_id)` 会报 `42830`。父表没有相应的唯一键也会报这个错误。父表不存在报 `42P01`，引用的列不存在报 `42703`，不兼容的列类型报 `42804`。[验证范围](test-report.md#table-types-20261225)

<a id="info-attributes-20261225"></a>

## 查看复合类型的字段

一条图书记录可以由书名和价格两个字段组成。先定义这种记录的格式，再查询每个字段的类型和长度。

```sql
CREATE TYPE public.book_info AS (title varchar(80), price numeric(8,2));

SELECT attribute_name, data_type, character_maximum_length,
       numeric_precision, numeric_scale
FROM information_schema.attributes
WHERE udt_name = 'book_info' AND udt_schema = 'public'
ORDER BY ordinal_position;

DROP TYPE public.book_info;
```

| 字段名 | 类型 | 最多字符数 | 总位数 | 小数位数 |
| --- | --- | ---: | ---: | ---: |
| title | character varying | 80 | NULL | NULL |
| price | numeric | NULL | 8 | 2 |

`NULL` 表示该项不适用。多个模式可以各自定义 `book_info`，所以示例同时指定了模式名。删掉中间的字段后，`ordinal_position` 会保留原编号，可能跳号。普通表的列请查 `information_schema.columns`。

创建复合类型时可写 `title text COLLATE "C"`。指定了非默认的内置排序规则时，`collation_schema` 和 `collation_name` 会显示它所在的模式和名称。这里只支持在 `pg_collation` 中有编号的内置规则。当前视图还没有按角色过滤可见的类型。[测试与限制](test-report.md#info-attributes-20261225)

<a id="normal-oid-20261225"></a>

<a id="class-lookup-20261225"></a>

## 查看表的编号

数据库用对象编号（OID）标识表。可以在空库里依次执行下面的语句，比较改名前后的编号。

```sql
CREATE TABLE books (id integer);
SELECT oid FROM pg_class WHERE relname = 'books';
ALTER TABLE books RENAME TO titles;
SELECT 'titles'::regclass::oid;
```

如果多个模式里都有名为 `books` 的表，第二条语句会返回多个编号。只想查某一个模式时，可以写 `SELECT 'public.books'::regclass::oid;`。请在改名之前执行。

`relname` 的类型是 `name`。用 `relname = '…'` 比较时，数据库只保留字符串开头能放进 63 字节的完整字符。写成 `relname = '…'::text` 时，比较的是完整文本。这个区别会影响超长名称的查询结果。[测试示例](test-report.md#class-lookup-20261225)

两次查询应返回同一个编号。删除表后重建同名表会得到新编号。客户端如果需要识别某列来自哪张表，可以用查询结果里标注的来源表编号查找 `pg_class.oid`。

普通新表的编号从 16384 或更高处开始，旧库升级保留原编号。编号可能跳号，也会因数据库而异。恢复时数据库会检查目录中仍在使用的编号。若旧库里已经有两个表共用一个编号，升级无法自动判断原来的引用属于哪张表。[恢复测试和限制](test-report.md#normal-oid-20261225)

<a id="class-text-20261225"></a>

### 一次查多张表的编号

接着上面的示例，可以把新旧表名一起查出来。改名成功后，下面的查询只返回一行 `titles`。即使在列表中写两次 `titles`，同一张表也只返回一次。

```sql
SELECT relname, oid FROM pg_catalog.pg_class
WHERE relname IN ('books', 'titles', 'titles') AND relnamespace = 2200;
```

这里的 `2200` 是默认模式 `public` 的编号。想查所有模式，可以去掉最后的 `AND relnamespace = 2200`。如果要按完整文本比较超长名称，把条件写成 `relname::text IN ('books', 'titles')`。只把列表里的某一项转成 `text`，多项比较时它仍可能被转换成 `name`。[查看类型转换示例](test-report.md#class-text-20261225)

<a id="role-batches-20261227"></a>

## 一次给多人分配和撤销角色

假设仓库有两名同事，起初都需要查看和修改库存，后来只允许查看。管理员可在 `info` 数据库逐条执行下面的示例。

```sql
CREATE ROLE warehouse_read;
CREATE ROLE warehouse_write;
CREATE ROLE lin;
CREATE ROLE mei;
CREATE TABLE inventory(id int, qty int);
INSERT INTO inventory VALUES (7, 20);
GRANT SELECT ON inventory TO warehouse_read;
GRANT UPDATE ON inventory TO warehouse_write;
GRANT warehouse_read, warehouse_write TO lin, mei;
BEGIN;
REVOKE warehouse_write FROM lin, mei;
ROLLBACK;
SET ROLE mei;
UPDATE inventory SET qty=19 WHERE id=7;
SELECT qty FROM inventory WHERE id=7;
RESET ROLE;
REVOKE warehouse_write FROM lin, mei;
SET ROLE lin;
UPDATE inventory SET qty=18 WHERE id=7;
SELECT qty FROM inventory WHERE id=7;
RESET ROLE;
```

第一次撤销后执行了 `ROLLBACK`，所以 `mei` 仍能把库存改为 19。第二次撤销已经提交，`lin` 再修改会收到权限错误 `42501`，查询仍返回 19。

角色名和接收人都可以用逗号分隔。`GRANT warehouse_read, warehouse_write TO lin, mei` 会把两个角色分别分给两个人。写错一个角色名会让整条语句失败。要让成员有权继续分配角色，可在命令末尾加 `WITH ADMIN OPTION`。只想收回分配资格、保留角色时，用 `REVOKE ADMIN OPTION FOR warehouse_read FROM lin, mei`。如果该资格已经用于给其他人授权，默认会报错。使用 `CASCADE` 前请先确认哪些下级授权会被一并收回。

单独执行角色命令时可以连接其他数据库。需要 `BEGIN`、保存点或显式回滚时，请连接 `info`。其他数据库的显式事务暂不支持修改成员关系。[兼容范围和回退步骤](compatibility-contract.md#role-batches-20261227)

<a id="role-access-20261227"></a>

## 团队成员能看到哪些列

例如，财务角色可以查看发票金额，录入组只能查看编号。录入组也是财务角色的成员，但设有 `NOINHERIT`。管理员可以用以下语句验证录入员的权限。

```sql
CREATE ROLE finance;
CREATE ROLE entry_team NOINHERIT;
CREATE ROLE clerk;
CREATE TABLE invoices (id int, amount int);
INSERT INTO invoices VALUES (1, 80);
GRANT SELECT(amount) ON invoices TO finance;
GRANT SELECT(id) ON invoices TO entry_team;
GRANT finance TO entry_team;
GRANT entry_team TO clerk;
SET ROLE clerk;
SELECT id FROM invoices;
SELECT amount FROM invoices;
RESET ROLE;
```

请在事务外逐条执行。编号查询返回 `1`，金额查询返回权限错误 `42501`。最后一条命令恢复原角色。同一成员如果另外获得了金额列的读取权限，仍然能读取金额。`NOINHERIT` 限制自动继承，不能单独阻止有资格的用户使用 `SET ROLE` 切换角色。

[一次分配多个角色](#role-batches-20261227)可以同时指定多个接收人。给多个人分配表权限可以使用[一条授权命令](#manage-table-privilege-lists)。

### 升级或切回旧版

新版缩小了授权过程中的临时回滚记录。正常提交后的权限文件格式没有变化。如果新版在授权事务中意外停止，请先用新版启动并完成恢复，再正常停止后切回旧版。旧版 `93f55ce0` 无法恢复新版未完成的单独授权记录。请保留 `.create_table_undo` 目录，手动删除会丢失恢复所需的原权限。

<a id="mixed-grants-20261226"></a>

## 允许写入整张表，只能读取指定列

下面的例子让录入员添加订单，只允许查看订单编号。先以表的所有者或管理员身份执行。

```sql
CREATE ROLE order_clerk;
CREATE TABLE order_intake (id int, amount int);
GRANT INSERT, SELECT(id) ON order_intake TO order_clerk;
```

以有权切换角色的账号执行 `SET ROLE order_clerk;` 后，可以插入金额、查询编号。最后一条查询读取了未获授权的金额列，会收到 `42501`。请逐条执行。

```sql
INSERT INTO order_intake VALUES (1, 80);
SELECT id FROM order_intake;
SELECT amount FROM order_intake;
```

执行 `RESET ROLE;` 切回授权人后，用 `REVOKE INSERT, SELECT(id) ON order_intake FROM order_clerk;` 可同时收回这两项权限。若角色已有整表 `SELECT`，单独撤销列权限不会阻止它查看该列。授予写入权限也不等于只能修改自己写入的行。

`SELECT`、`INSERT`、`UPDATE` 后都可以跟列名列表。可以同时列出多张表和多个角色。每张表都要有指定的列。列名区分大小写时，授权和查询要使用相同的双引号写法，如 `SELECT("Code")`。需要转授权时，先查看[现有权限文件的限制](compatibility-contract.md#mixed-grants-20261226)。

在事务中执行 `SET ROLE` 后，`COMMIT` 会保留新角色，`ROLLBACK` 会恢复原角色。回滚到保存点时恢复建立该保存点时的身份。

<a id="xact-tail-20261226"></a>

## 提交和回滚时怎样读取事务状态

数据库在 `pg_xact` 目录中记录事务是进行中、已提交还是已回滚。每个文件的逻辑大小为 256 KiB。建库初期，通常只有开头几页存有记录。Linux 文件系统能确认尾部为空时，数据库会跳过这部分读取。文件系统不支持检测时，数据库仍按原方式读取。

这项优化自动生效，无需改配置或重建表。旧数据目录可继续使用。备份时仍需按完整文件处理，不能根据磁盘占用量截断文件，中间空白的文件末尾仍可能有记录。

[并发写入与恢复检查](test-report.md#xact-tail-20261226) · [文件读取量与 SQL 耗时](performance-report-2026-10-30.md#xact-tail-20261226)

<a id="write-errors-20261226"></a>

## 更新或导入时查看重复的键

以下语句逐条执行。两个订单各有一个订单号。第二条更新尝试使用已经分配给另一笔订单的号码。

```sql
CREATE TABLE orders_demo (
    id integer PRIMARY KEY,
    code integer CONSTRAINT order_code UNIQUE
);
INSERT INTO orders_demo VALUES (1, 9), (2, 8);
UPDATE orders_demo SET code = 10 WHERE id = 2;
UPDATE orders_demo SET code = 9 WHERE id = 2;
SELECT * FROM orders_demo ORDER BY id;
```

最后一条更新失败，错误码为 `23505`，约束名为 `order_code`。有读取权限时，详情为 `Key (code)=(9) already exists.`。最后查询仍返回 `(1,9)` 和 `(2,10)`。

用 `COPY FROM STDIN` 导入文件时，如果某一行的键重复，本次导入的其他行也会回滚。检查推迟到提交时，应用还需要检查 `COMMIT` 是否成功。下面的插入会成功，提交时才会报告 `slot_no` 冲突，最终表中没有记录。

```sql
CREATE TABLE slots_demo (k integer CONSTRAINT slot_no UNIQUE DEFERRABLE INITIALLY DEFERRED);
BEGIN;
INSERT INTO slots_demo VALUES (7), (7);
COMMIT;
SELECT k FROM slots_demo;
```

即使在写入之后切换角色，延迟检查仍按原来写入的角色核对读取权限。[字段和权限](compatibility-contract.md#write-errors-20261226) · [测试结果](test-report.md#write-errors-20261226)

<a id="insert-errors-20261226"></a>

## 查看插入时哪个值重复了

每个店铺都可以给商品分配编号，同一店铺内的编号必须唯一。逐条执行下面的 SQL。

```sql
CREATE TABLE shop_item (
    id integer PRIMARY KEY,
    shop integer,
    code text,
    CONSTRAINT shop_code UNIQUE (shop, code)
);
INSERT INTO shop_item VALUES (1, 7, 'B12');
INSERT INTO shop_item VALUES (2, 7, 'B12');
```

第二次插入的主键是新的，但店铺 `7` 已经用过编号 `B12`。在客户端查看错误消息和详情，表主可以看到以下内容。

```text
ERROR:  duplicate key value violates unique constraint "shop_code"
DETAIL:  Key (shop, code)=(7, B12) already exists.
```

应用可以先检查错误码 `23505`，再用模式名、表名和约束名区分哪条规则被违反。上例分别是 `public`、`shop_item` 和 `shop_code`。只有相关列都可读且当前角色不受行安全策略限制时，才会返回键值详情。部分写入方式仍只有错误码，详见[支持范围](compatibility-contract.md#insert-errors-20261226)。

<a id="unique-insert-20261226"></a>

## 同一张表要求多个编号唯一

下面的商品表要求商品编号和条码分别唯一。货架号可以重复，但一个仓库的同一货架只能分配给一件商品。

```sql
CREATE TABLE product_slot (
    id integer PRIMARY KEY,
    sku integer UNIQUE,
    barcode bigint UNIQUE,
    warehouse integer,
    shelf integer,
    UNIQUE (warehouse, shelf)
);
INSERT INTO product_slot VALUES (1, 101, 900001, 1, 5);
INSERT INTO product_slot VALUES (2, 102, 900002, 2, 5);
INSERT INTO product_slot VALUES (3, 103, 900003, 1, 5);
SELECT id FROM product_slot ORDER BY id;
```

在自动提交模式下逐条运行。第三次插入占用了第一件商品的位置，返回 `23505`。最后查询只返回 `1` 和 `2`。

无需更改 SQL。插入时，数据库可以一次读表检查多个整数唯一键。如果表里只有少量数据，但有很多唯一键，数据库会分组检查，发现重复就提前报错。若另一个事务刚删除冲突行，插入可能等待它结束。对方提交删除后可以继续，对方回滚后仍会报重复。

[适用条件](compatibility-contract.md#unique-insert-20261226) · [并发和恢复测试](test-report.md#early-unique-20261226)

<a id="catalog-sort-20261226"></a>

## 查看排序是否用了磁盘

下面的查询会实际执行一次，请把 `shops` 换成已有表名，或先运行[下一节的建表语句](#unique-catalog-20261226)。

```sql
EXPLAIN (FORMAT JSON, ANALYZE TRUE, TIMING FALSE)
SELECT conname, conkey, condeferrable
FROM pg_constraint
WHERE conrelid='shops'::regclass::oid AND contype='u'
ORDER BY conname;
```

在 JSON 中找到 `TypedSort`。如果 `sortMethod` 是 `memory`，这个步骤在内存里完成。如果是 `external merge`，排序时使用了临时文件。输入已经有序时，可能只显示 `presortedInput` 和 `spilled`。单个排序步骤的结果不能代表整个查询的内存用量。

[不同内存设置的测试](test-report.md#catalog-sort-20261226) · [耗时对照](performance-report-2026-10-30.md#catalog-sort-20261226)

<a id="unique-catalog-20261226"></a>

## 查询唯一约束

想知道哪些列的值或组合不能重复，可以查询 `pg_constraint`，用 `contype='u'` 筛选唯一约束。

```sql
CREATE TABLE shops (
    region int,
    store int,
    code int UNIQUE,
    CONSTRAINT local_store UNIQUE (store, region) DEFERRABLE
);
SELECT conname, conkey, condeferrable, pg_get_constraintdef(oid)
FROM pg_constraint
WHERE conrelid='shops'::regclass::oid AND contype='u'
ORDER BY conname;
```

| 名称 | 列号 | 可以延迟 | 定义 |
| --- | --- | --- | --- |
| `local_store` | `{2,1}` | `t` | `UNIQUE (store, region) DEFERRABLE` |
| `shops_code_key` | `{3}` | `f` | `UNIQUE (code)` |

`conkey` 按约束声明的顺序列出列号。这里 `store` 是表里的第二列，在联合唯一约束中排第一。`condeferrable` 说明能否延迟检查，`condeferred` 说明初始是否延迟。

[支持范围和旧库升级](compatibility-contract.md#unique-catalog-20261226) · [协议和恢复测试](test-report.md#unique-catalog-20261226)

<a id="constraint-names-20261226"></a>

## 按名称管理唯一约束

商品编号不能重复，同一区域里的门店编号也不能重复。可以在列后直接给第一个规则取名，另一个规则由数据库自动命名。

```sql
CREATE SCHEMA key_names;
CREATE TABLE key_names.products(
    sku int CONSTRAINT sku_code UNIQUE,
    region int, store int, v int,
    UNIQUE(region,store)
);
ALTER TABLE key_names.products ADD UNIQUE(store,v);
INSERT INTO key_names.products VALUES (1,2,3,4);
BEGIN;
SET CONSTRAINTS key_names.sku_code, key_names.products_region_store_key,
                key_names.products_store_v_key IMMEDIATE;
COMMIT;
ALTER TABLE key_names.products RENAME CONSTRAINT sku_code TO sku_renamed;
```

三条规则的名字分别是 `sku_code`、`products_region_store_key` 和 `products_store_v_key`。最后一条命令把 `sku_code` 改成了 `sku_renamed`。此后插入 `VALUES (1,5,6,7)` 仍会因为商品编号重复而报 `23505`。

`SET CONSTRAINTS` 中的 `key_names` 是模式名。上面的规则没有声明 `DEFERRABLE`，因此不能切换到延迟检查。如果其他表用外键引用商品编号，改名后仍会检查这些引用。

[限制和升级说明](compatibility-contract.md#constraint-names-20261226) · [测试结果](test-report.md#constraint-names-20261226)

<a id="fk-count-20261226"></a>

## 在一张表上使用多个外键

一张表可以有超过 30 个外键，也可以有超过 30 个唯一约束。每一个主键、唯一键或外键最多使用 32 列。比如 40 个各占一列的外键可以建在同一张表上。把 40 列放入同一个外键会报 `54011`。

有时先拿到送货记录，稍后才能补录供应商。把外键声明成 `DEFERRABLE`，就能在同一笔事务中暂缓检查。

```sql
CREATE TABLE suppliers(id integer PRIMARY KEY);
CREATE TABLE deliveries(supplier_id integer CONSTRAINT delivery_supplier
    REFERENCES suppliers(id) DEFERRABLE);
BEGIN;
SET CONSTRAINTS public.delivery_supplier DEFERRED;
INSERT INTO deliveries VALUES(7);
INSERT INTO suppliers VALUES(7);
SET CONSTRAINTS public.delivery_supplier IMMEDIATE;
COMMIT;
SELECT supplier_id FROM deliveries;
```

在默认的 `public` 模式下运行，最后返回 `7`。如果漏掉供应商记录，切回 `IMMEDIATE` 时会报 `23503`，需要回滚事务。

名称中的 `public` 是模式名。省略它时，数据库在搜索路径中找到第一个有该约束的模式，处理其中所有同名约束。若想单独控制同一模式里的两个外键，请给它们起不同的名称。

**升级前请备份。** `604d028b` 不能读取超过旧限制的新表定义。若要退回旧版，请恢复升级前的备份。

[支持范围](compatibility-contract.md#fk-count-20261226) · [升级测试](test-report.md#fk-count-20261226)

<a id="fk-operators-20261226"></a>

## 查看外键如何比较两张表的列

商品表用 `integer` 存编号，订单表用 `smallint` 引用这个编号。想知道数据库如何比较这两种整数，可以查 `pg_constraint`。

```sql
CREATE TABLE items(id integer PRIMARY KEY);
CREATE TABLE orders(item_id smallint,CONSTRAINT item_fk FOREIGN KEY(item_id) REFERENCES items(id));
SELECT conpfeqop,conppeqop,conffeqop FROM pg_constraint WHERE conname='item_fk';
SELECT conpfeqop[1],conppeqop[1],conffeqop[1] FROM pg_constraint WHERE conname='item_fk';
```

第一条查询返回三个数组 `{533}`、`{96}`、`{94}`。第二条取出每个数组的第一项。编号 533 表示用 `integer` 和 `smallint` 比较，96 表示两个 `integer` 比较，94 表示两个 `smallint` 比较。

复合外键每对列各占一个位置，顺序按 `FOREIGN KEY` 的列清单。若不同表有同名约束，可以在查询条件中加上 `AND conrelid='orders'::regclass::oid`。

[列含义与限制](compatibility-contract.md#fk-operators-20261226) · [测试](test-report.md#fk-operators-20261226) · [查询耗时](performance-report-2026-10-30.md#fk-operators-20261226)

<a id="fk-oid-20261226"></a>

## 用整数引用对象编号

`oid` 是 PostgreSQL 的对象编号类型，取值从 0 到 4294967295。如果子表要用正整数表示整个范围，可以选 `bigint`。若已有数据把较大的编号存成负数，要先确认原列的类型。

例如，下面的 `integer` 值 `-1` 引用编号 `4294967295`。父表编号减一后，子表的值随之变成 `-2`。

```sql
CREATE TABLE objects(id oid PRIMARY KEY);
CREATE TABLE links(object_id integer REFERENCES objects(id) ON UPDATE CASCADE);
INSERT INTO objects VALUES ('4294967295');
INSERT INTO links VALUES (-1);
UPDATE objects SET id='4294967294';
SELECT object_id FROM links;
```

换用 `bigint` 时需要写出完整编号。在自动提交模式下逐条运行，第二条语句会返回 `22003`，最后的查询只返回 `4294967294`。

```sql
CREATE TABLE wide_links(object_id bigint REFERENCES objects(id));
INSERT INTO wide_links VALUES (-2);
INSERT INTO wide_links VALUES (4294967294);
SELECT object_id FROM wide_links;
```

[三种整数的转换规则](compatibility-contract.md#fk-oid-20261226) · [测试结果](test-report.md#fk-oid-20261226)

<a id="fk-parent-20261226"></a>

## 选择能引用商品编号的列类型

假设商品表用 `integer` 作主键。订单明细可以用 `smallint`、`integer` 或 `bigint` 引用商品。数据库会在定义外键时检查列类型。

```sql
CREATE TABLE products(id integer PRIMARY KEY);
```

下面这一条会返回 `42804`。即使目前所有商品编号都是整数，`numeric` 列也不能作为外键引用这个整数主键。

```sql
CREATE TABLE bad_items(product_id numeric REFERENCES products(id));
```

在自动提交模式下逐条执行下面的语句。商品 2 存在，第一次更新成功。商品 3 不存在，第二次更新返回 `23503`。最后一条查询返回 `(7, 2)`。

```sql
CREATE TABLE items(id integer PRIMARY KEY, product_id bigint REFERENCES products(id));
INSERT INTO products VALUES(1),(2);
INSERT INTO items VALUES(7,1);
UPDATE items SET product_id=2 WHERE id=7;
UPDATE items SET product_id=3 WHERE id=7;
SELECT id,product_id FROM items;
```

[其他数值类型的搭配](compatibility-contract.md#fk-parent-20261226) · [写入与更新耗时](performance-report-2026-10-30.md#fk-parent-20261226)

<a id="fk-probes-20261226"></a>

## 删除团队前检查有没有任务在用它

公司编号和团队编号一起确定一个团队。任务表上的外键可以防止误删仍有任务的团队。经常删除团队或修改编号时，可以给任务表的这两列一起建索引。

```sql
CREATE TABLE teams (company int, team int, PRIMARY KEY(company, team));
CREATE TABLE tasks (
    id int PRIMARY KEY, company int, team int,
    FOREIGN KEY(company, team) REFERENCES teams(company, team)
);
CREATE INDEX task_team ON tasks(company, team);
INSERT INTO teams VALUES (1, 10), (1, 20);
INSERT INTO tasks VALUES (7, 1, 10);
```

在自动提交模式下单独执行下面的删除。任务 7 仍属于团队 10，数据库应返回错误码 `23503`，保留该团队。

```sql
DELETE FROM teams WHERE company=1 AND team=10;
```

把任务转给团队 20 后再删除。最后一条查询只返回 `(1, 20)`。

```sql
UPDATE tasks SET team=20 WHERE id=7;
DELETE FROM teams WHERE company=1 AND team=10;
SELECT company, team FROM teams;
```

建索引会占用空间，写入任务时也要维护索引。能找到引用时，数据库可以提前结束检查。查不到时仍会读表确认。[适用范围](compatibility-contract.md#fk-probes-20261226) · [实测耗时](performance-report-2026-10-30.md#fk-probes-20261226)

<a id="catalog-lookup-20261226"></a>

## 查看主键和外键是否会被子表继承

在空库中建立团队和任务两张表。下面的查询会列出主键和外键的名称，以及它们是否只适用于定义约束的表。

```sql
CREATE TABLE teams (id int CONSTRAINT teams_pk PRIMARY KEY);
CREATE TABLE tasks (team_id int CONSTRAINT task_team_fk REFERENCES teams(id));
SELECT conname, connoinherit
FROM pg_catalog.pg_constraint
WHERE conname IN ('teams_pk', 'task_team_fk')
ORDER BY conname;
```

`task_team_fk` 和 `teams_pk` 的 `connoinherit` 都是 `t`，表示子表不会通过普通表继承自动获得该约束。此处的继承与外键的级联删除是两件事。[适用范围](compatibility-contract.md#catalog-lookup-20261226)

<a id="fk-match-20261226"></a>

## 要求团队和负责人一起填写

假设一项任务可以暂不分配。分配后，团队编号和成员编号必须一起填写，而且这个人必须属于对应的团队。

```sql
CREATE TABLE members (
    team_id int,
    member_id int,
    PRIMARY KEY (team_id, member_id)
);
CREATE TABLE tasks (
    id int PRIMARY KEY,
    team_id int,
    assignee int,
    CONSTRAINT task_owner FOREIGN KEY (team_id, assignee)
        REFERENCES members (team_id, member_id) MATCH FULL
);
INSERT INTO members VALUES (1, 7);
INSERT INTO tasks VALUES (10, 1, 7), (20, NULL, NULL);
```

下面这条语句只填了团队编号。单独执行它会收到外键错误 `23503`。

```sql
INSERT INTO tasks VALUES (30, 1, NULL);
```

要取消任务 10 的分配，请同时清空两列。

```sql
UPDATE tasks SET team_id = NULL, assignee = NULL WHERE id = 10;
SELECT id, team_id, assignee FROM tasks ORDER BY id;
```

查询结果中，任务 10 和 20 的团队编号和负责人编号都为空。

如果希望保留团队编号、只清空负责人，请用下一节的默认规则 `MATCH SIMPLE`。这两个示例分别从空库开始执行。[外键规则与升级说明](compatibility-contract.md#fk-match-20261226)

<a id="fk-delete-columns-20261226"></a>

## 删除团队成员时保留任务

两支团队各有一名编号为 7 的成员。删除第一支团队的成员时，任务 10 需要重新分配，任务 20 仍由第二支团队的成员负责。

```sql
CREATE TABLE members (
    team_id int,
    member_id int,
    PRIMARY KEY (team_id, member_id)
);
CREATE TABLE tasks (
    id int PRIMARY KEY,
    team_id int NOT NULL,
    assignee int,
    FOREIGN KEY (team_id, assignee)
        REFERENCES members (team_id, member_id)
        ON DELETE SET NULL (assignee)
);
INSERT INTO members VALUES (1, 7), (2, 7);
INSERT INTO tasks VALUES (10, 1, 7), (20, 2, 7);
DELETE FROM members WHERE team_id = 1 AND member_id = 7;
SELECT id, team_id, assignee FROM tasks ORDER BY id;
```

| id | team_id | assignee |
| ---: | ---: | ---: |
| 10 | 1 | NULL |
| 20 | 2 | 7 |

如果每支团队都有一个编号为 0 的接收人，可以把列定义改为 `assignee int DEFAULT 0`，并使用 `ON DELETE SET DEFAULT (assignee)`。如果对应团队没有该成员，示例中的即时约束会让整条删除语句失败。省略列清单会同时修改团队编号，可能违反 `NOT NULL`。

[外键限制与升级说明](compatibility-contract.md#fk-delete-columns-20261226) · [测试结果](test-report.md#fk-delete-columns-20261226)

<a id="fk-default-20261226"></a>

## 删除商品分类时保留商品

如果要保留商品，可以先建一个“未分类”的类别，再把商品的分类编号默认值设成它的编号。下面的 `SET DEFAULT` 适用于删除分类和修改分类编号。

```sql
CREATE TABLE categories(id integer PRIMARY KEY, title text);
INSERT INTO categories VALUES (0, 'Uncategorized'), (7, 'Gardening');
CREATE TABLE products(
    id integer PRIMARY KEY,
    category_id integer DEFAULT 0 REFERENCES categories(id)
        ON DELETE SET DEFAULT ON UPDATE SET DEFAULT
);
INSERT INTO products VALUES (101, 7), (102, 7);
DELETE FROM categories WHERE id = 7;
SELECT id, category_id FROM products ORDER BY id;
```

商品 101 和 102 都保留，分类编号变为 0。现在如果执行 `DELETE FROM categories WHERE id = 0;`，默认编号也会失去对应的分类，数据库返回 `23503`，分类和商品保持原样。

可以用 `ALTER TABLE products ALTER COLUMN category_id SET DEFAULT ...` 更换默认值。没有默认值时使用 `NULL`，此时列必须允许空值。[外键限制](compatibility-contract.md#fk-default-20261226) · [重启测试](test-report.md#fk-default-20261226)

<a id="incoming-keys-20261226"></a>

## 添加订单时，另一个连接能删除客户吗

在连接 A 中执行以下语句，暂时不要提交。

```sql
CREATE TABLE customers(id integer PRIMARY KEY);
CREATE TABLE orders(id integer PRIMARY KEY, customer_id integer REFERENCES customers(id));
CREATE INDEX orders_customer ON orders(customer_id);
INSERT INTO customers VALUES (1);
BEGIN;
INSERT INTO orders VALUES (10, 1);
```

在连接 B 中执行 `DELETE FROM customers WHERE id = 1;`。使用默认的即时外键检查时，这条语句会等待连接 A 结束事务。

- 在 A 中执行 `COMMIT;`，B 会因已有订单而收到 `23503`，客户和订单都保留。
- 如果在 A 中选择 `ROLLBACK;`，订单会撤销，B 可以删除客户。
- 如果 B 设置了 `lock_timeout` 并先超时，会收到 `55P03`。在显式事务中，需要回滚事务或回到先前的保存点才能重试。

这里的索引能加快查找引用该客户的订单。它不改变删除规则。[其他外键动作](compatibility-contract.md#incoming-keys-20261226) · [性能测试](performance-report-2026-10-30.md#incoming-keys-20261226)

<a id="index-writeback-20261226"></a>

## 哪些表适合存放临时计算结果

要保留订单等业务数据，请用普通表。可以随时重新计算的数据才适合放在 `UNLOGGED` 表里。它能跨连接使用，但在数据库异常退出并恢复后会清空。

```sql
CREATE UNLOGGED TABLE a(id integer PRIMARY KEY, v integer);
CREATE TABLE a_b(id integer PRIMARY KEY, v integer);
INSERT INTO a VALUES (1, 10);
INSERT INTO a_b VALUES (1, 10);
SELECT v FROM a_b WHERE id = 1;
```

示例中的两个主键索引分别跟随各自的表。查询返回 `10`。异常重启后，普通表 `a_b` 的已提交行仍在，`a` 需要重新填充。[恢复测试](test-report.md#index-writeback-20261226)

<a id="database-locks-20261226"></a>

## 导入中断后继续查询

使用 `COPY ... FROM STDIN` 时，如果服务端已返回错误，当前导入的修改会回滚。普通查询客户端可以等到 `ReadyForQuery` 后继续发送 SQL，无需再发送导入结束消息。使用扩展查询的客户端仍需发送 `Sync`。如果正在显式事务中，先执行 `ROLLBACK`，或回到导入前建立的保存点。

## 给数据库改名

使用管理员账号连接到另一个数据库。先让其他客户端断开与目标库的连接。下面的示例创建一个空库，改名后再删除。请先确认两个名称都未使用，任何一步失败就停止。

```sql
CREATE DATABASE db_demo;
ALTER DATABASE db_demo RENAME TO db_demo_new;
DROP DATABASE db_demo_new;
```

返回 `55006` 时，检查是否还有连接或事务在使用这个库。`3D000` 表示找不到可操作的源库。`42P04` 表示目标名称已被占用，即使同名目录没有出现在数据库列表中也会报错。遇到这种情况，请先检查数据目录及备份记录，保留原文件。

[目录和事务号文件的限制](compatibility-contract.md#database-locks-20261226)

<a id="aggregate-dispatch-20261228"></a>

## 统计包裹的重量和标签长度

```sql
CREATE TABLE parcels(id integer, weight integer, label text);
INSERT INTO parcels VALUES (1, 4, '小盒'), (2, 8, 'A'), (3, NULL, NULL);

SELECT min(id) FROM parcels WHERE weight>=5;
SELECT max(weight) FROM parcels;
SELECT avg(weight) FROM parcels;
SELECT avg(length(label)) FROM parcels;
SELECT min(id), max(weight), avg(weight) FROM parcels WHERE weight>10;
```

前四条查询依次得到 2、8、6 和 1.5。“小盒”有两个字符，第三件包裹的重量和标签为空，不计入对应的平均值。最后一条没有符合条件的包裹，返回一行，三列都是 `NULL`。

在支持按页统计的普通表上，可直接使用 `min`、`max` 和 `avg`，无需同时查询行数或总和。[适用条件](compatibility-contract.md#aggregate-dispatch-20261228) · [性能报告](performance-report-2026-10-30.md#aggregate-dispatch-20261228)

<a id="aggregate-read-20261228"></a>

## 合计数量和长文本的字节数

```sql
CREATE TABLE parcels(id integer, qty smallint, note text);
INSERT INTO parcels VALUES (1, 3, '青木'), (2, -2, repeat('汉🙂', 1600)), (3, NULL, NULL);
SELECT sum(qty) AS total FROM parcels WHERE id>=1;
SELECT sum(octet_length(note)) AS total FROM parcels;
```

第一条查询返回 `1`。第二条在 UTF-8 下返回 `11206`。“青木”占 6 个字节，每组“汉🙂”占 7 个字节。两次求和都跳过空值。

在任意一条 `SELECT` 前加 `EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF)` 可以查看读取方式。本例中整数求和显示 `batchMode=fixedFields`，字节统计显示 `batchMode=textFields`。如果某个必需的行外文本已经丢失，查询会报告 `58030`，不会把它算成空串。[处理范围](compatibility-contract.md#aggregate-read-20261228) · [性能对照](performance-report-2026-10-30.md#aggregate-read-20261228)

<a id="text-batch-20261228"></a>

## 一次查询统计文本的字符数、字节数和出现次数

```sql
CREATE TABLE labels(id integer, label text);
INSERT INTO labels VALUES (1, '青木'), (2, 'abc'), (3, ''), (4, NULL);

SELECT sum(length(label)) AS chars, sum(octet_length(label)) AS bytes,
       count(*) FILTER (WHERE label='青木') AS matches
FROM labels WHERE id>=1;
```

在 UTF-8 下，结果依次是 5、9、1。“青木”有两个字符，占 6 个字节。空字符串贡献 0，求和时跳过空值。`WHERE` 限定整条查询，`FILTER` 只影响最后一项计数。

在 `SELECT` 前加上 `EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF)` 可以查看执行计划。本例在本库显示 `batchMode=textFields` 和 `heapBatches=1`，说明聚合从一个数据页的可见行中读取需要的字段。表更大时可以有多个批次。[支持范围](compatibility-contract.md#text-batch-20261228) · [性能报告](performance-report-2026-10-30.md#text-batch-20261228)

<a id="page-filter-20261228"></a>

## 查看顺序扫描在复制前排除了多少行

在无索引表上查少量记录，数据库仍可能需要检查每一行。对支持的条件，它可以直接在一页数据的副本上检查整数、空值或文本，只为需要继续处理的行构造完整记录。

```sql
CREATE TABLE delivery_demo (id integer, zone text, qty smallint);
INSERT INTO delivery_demo VALUES (1, 'north', 4), (2, NULL, 3), (3, 'west', 1), (4, 'east', 2);
EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF)
SELECT id FROM delivery_demo WHERE id>=3 ORDER BY qty,id;
```

去掉 `EXPLAIN` 一行会依次得到 3、4。这个新建小表的实测计划中，`TableScan` 的 `actual rows=4` 表示检查过 4 行，`filterPagesRead=1` 表示读过 1 个数据页，`pageRowsRejected=2` 表示有 2 行在复制成独立记录前被排除。`StoredFilter` 最后交给排序的有 2 行。

这两个计数属于本库，仅在启用该路径并实际取页时显示。已在缓存中的数据页也会计数。遇到需要进一步读取的长文本时，可能还要在复制之后判断条件。[支持范围](compatibility-contract.md#page-filter-20261228) · [同机测量](performance-report-2026-10-30.md#page-filter-20261228)

<a id="boolean-filter-20261228"></a>

## 同时按多列筛选和排序

要列出所有红色商品和编号为 3 的商品，并优先显示库存少的商品，可以这样写。

```sql
CREATE TABLE stock_demo (id integer, color text, qty smallint);
INSERT INTO stock_demo VALUES (1, 'red', 5), (2, 'blue', 2), (3, NULL, 1), (4, 'red', 1);
SELECT id FROM stock_demo WHERE color = 'red' OR id = 3 ORDER BY qty, id;
SELECT count(*), sum(qty) FROM stock_demo WHERE color = 'red' OR id = 3;
```

第一条查询依次返回 3、4、1。同样只剩一件时，编号小的商品排在前面。编号 3 的颜色为空，但它满足编号条件，仍会被选中。第二条查询返回 3 种商品，库存合计 7 件。

在查询前加上 `EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF)`，可以查看 `TableScan` 读了多少行，`StoredFilter` 留下多少行。只有能安全判断的条件才会使用这条路径。[适用条件](compatibility-contract.md#boolean-filter-20261228) · [测试结果](test-report.md#boolean-filter-20261228)

<a id="or-text-20261228"></a>

## 用 OR 查找多组数据并排序

要同时查看指定编号和所有红色商品，可以直接用 `OR` 连接两个条件。

```sql
CREATE TABLE goods_demo (id integer, color text);
INSERT INTO goods_demo VALUES (3, 'red'), (2, NULL), (1, 'red'), (4, 'NULL');
SELECT id, color FROM goods_demo WHERE id <= 2 OR color = 'red' ORDER BY id;
SELECT id FROM goods_demo WHERE color IS NULL OR color = 'NULL' ORDER BY id;
```

第一条查询按顺序返回 1、2、3。编号 1 同时满足两个条件，只返回一次。如果表里有两条内容相同的记录，查询仍会保留这两条记录。第二条查询返回 2 和 4，分别对应空值和四个字母组成的文本。

本例在一次扫描中筛选记录，再对匹配的行排序。表上有合适的索引时，数据库也可以选择索引。[支持范围](compatibility-contract.md#or-text-20261228) · [实际耗时](performance-report-2026-10-30.md#or-text-20261228)

<a id="heap-ranges-20261228"></a>

## 无索引表上的整数查询

可以用 `IN` 一次查询多个编号。数据库会把能识别的整数列表整理成有序区间，重复编号不会让结果重复。

```sql
CREATE TABLE orders_demo (id integer NOT NULL, qty smallint);
INSERT INTO orders_demo VALUES (1, 2), (2, NULL), (3, 5);
SELECT id FROM orders_demo WHERE id IN (3, 1, 3) ORDER BY id;
EXPLAIN (ANALYZE, TIMING OFF, COSTS OFF)
SELECT id FROM orders_demo WHERE qty > 1 AND qty < 2;
```

第一条查询返回编号 1 和 3。第二条查询的条件没有符合要求的整数，`TableScan` 不取行。把它改成 `qty > 10 AND qty < 20`，虽然结果仍为空，但有可能存在数量为 11 的订单，需要读表确认。`qty IS NULL` 仍能选中编号 2。

这项优化自动生效。执行时仍打开表并取得关系锁，统计里可能有一次扫描记录而读取行数为零。查看 `EXPLAIN ANALYZE` 时，未取行的 `TableScan` 节点可能省略实际行数。[支持范围](compatibility-contract.md#heap-ranges-20261228) · [测试结果](test-report.md#heap-ranges-20261228)

<a id="cast-plan-20261228"></a>

## 怎么看转换规则查了多少行

下面的查询找出整数转大整数的规则。`EXPLAIN` 只看计划，加入 `ANALYZE` 会运行查询。`TIMING OFF` 关闭逐节点计时，仍然统计行数。

```sql
EXPLAIN (ANALYZE, TIMING OFF, COSTS OFF, FORMAT JSON)
SELECT * FROM pg_catalog.pg_cast
WHERE castsource=23 AND casttarget=20
ORDER BY oid;
```

在返回的 JSON 里，`Catalog Scan` 节点的 `relation` 为 `pg_cast`。它先按 `castsource=23` 选出 22 行，之后的过滤只保留其中 1 行。看最外层节点的 `actualRows` 就能知道最后会返回多少行。若把 `AND` 换成 `OR`，目录会提供全部 235 行，结果有 41 行。

只看分组计划时可以直接用文本格式。

```sql
EXPLAIN (COSTS OFF)
SELECT castmethod, castcontext, count(*) FROM pg_catalog.pg_cast
GROUP BY castmethod, castcontext ORDER BY castmethod, castcontext;
```

[查询转换规则](#cast-catalog-20261228) · [了解限制](compatibility-contract.md#cast-plan-20261228)

<a id="cast-catalog-20261228"></a>

## 怎样查询两种类型之间的转换规则

要查整数转换成大整数的规则，可以按类型名查询。

```sql
SELECT castsource::regtype, casttarget::regtype, castcontext, castmethod
FROM pg_catalog.pg_cast
WHERE castsource='int4'::regtype AND casttarget='int8'::regtype;
```

返回 `integer`、`bigint`、`i`、`f`。第三列的 `i` 表示允许隐式转换，第四列的 `f` 表示通过函数转换。也可以按编号检查是否存在直接转换。

```sql
SELECT oid, castsource, casttarget, castfunc, castcontext, castmethod
FROM pg_catalog.pg_cast WHERE castsource=23 AND casttarget=26;
```

该行的 `castfunc` 为 `0`，`castmethod` 为 `b`，表示这两个类型之间可直接复用二进制表示。要导出目录，使用查询形式的 `COPY`。

```sql
COPY (SELECT * FROM pg_catalog.pg_cast WHERE oid=10010) TO STDOUT;
```

旧库首次打开时会自动增加目录声明。如果已有名为 `pg_cast` 的用户表，默认搜索路径会先查系统表。使用 `public.pg_cast` 可明确指定用户表。查询结果只包含内置规则，用户自定义转换暂不显示。

[字段含义与限制](compatibility-contract.md#cast-catalog-20261228) · [测试记录](test-report.md#cast-catalog-20261228)

<a id="cast-input-20261228"></a>

## 避免把文本转成同名的自定义类型

如果只想转成系统内置的文本类型，可明确写 `pg_catalog.text`。下面在空库中创建一个也叫 `text` 的域，它不接受字符串 `deny`。请逐条执行，倒数第三条语句会按预期报错。

```sql
CREATE SCHEMA masks;
CREATE DOMAIN masks.text AS pg_catalog.text CHECK (VALUE <> 'deny');
CREATE TABLE public.words(id integer PRIMARY KEY, v pg_catalog.text);
INSERT INTO public.words VALUES (1,'ok'),(2,'deny'),(3,NULL);

SET search_path=pg_catalog,public;
SELECT v::text, CAST(v AS varchar(2)) FROM public.words ORDER BY id;

SET search_path=masks,pg_catalog,public;
SELECT CAST(v AS text) FROM public.words WHERE id=2;
SELECT v::pg_catalog.text FROM public.words WHERE id=2;
RESET search_path;
```

第一条查询的第二行返回 `deny` 和 `de`，第三行两列都是空值。把 `masks` 放在前面后，`CAST(v AS text)` 触发域约束错误 `23514`。写明 `pg_catalog.text` 后仍能读到 `deny`。

[已验证的范围](compatibility-contract.md#cast-input-20261228) · [性能数据](performance-report-2026-10-30.md#cast-input-20261228)

<a id="text-order-20261227"></a>

## 按列的语言规则排序

下面的例子需要服务器已安装 `en_US.UTF-8` 语言环境。在空库中执行以下语句。

```sql
CREATE COLLATION us_order (provider=libc, locale='en_US.UTF-8');
CREATE TABLE tags(id integer PRIMARY KEY, label text COLLATE us_order);
INSERT INTO tags VALUES (1,'Z'),(2,'a'),(3,'A'),(4,'á'),(5,'z');
SELECT label FROM tags ORDER BY label;
SELECT label FROM tags ORDER BY label COLLATE "C";
```

本次测试中，第一条查询按列声明的英文规则返回 `a, A, á, z, Z`。第二条只在本次查询里改用字节顺序，返回 `A, Z, a, z, á`。它不会改变表的定义。不同系统的 libc 版本可能影响语言排序结果。要在相同文本之间固定先后顺序，可以再加一个唯一编号，例如 `ORDER BY label, id`。

<a id="sort-slots-20261227"></a>

## 查看排序时每行保存几个值

在空库里创建一张库存表。先按数量排，数量相同时再按编号排。

```sql
CREATE TABLE stocks(id int PRIMARY KEY, qty int);
INSERT INTO stocks SELECT i, i % 97 FROM generate_series(0,9999) AS g(i);
SET work_mem='4MB';
EXPLAIN (ANALYZE, TIMING OFF, FORMAT JSON)
SELECT id,qty FROM stocks WHERE id < 9000 ORDER BY qty,id;
EXPLAIN (ANALYZE, TIMING OFF, FORMAT JSON)
SELECT id FROM stocks WHERE id < 9000 ORDER BY qty,id,id DESC;
EXPLAIN (ANALYZE, TIMING OFF, FORMAT JSON)
SELECT id FROM stocks WHERE id < 9000 ORDER BY id,id DESC;
RESET work_mem;
```

在 `TypedSort` 下查看 `sortValuesPerRow`。第一条为 `2`，两列既用于排序也用于返回结果。第二条仍为 `2`，数量虽不显示，排序时仍需保存，重复引用编号则无需多存一份。第三条只需编号，值为 `1`。

将 `4MB` 改成 `64kB` 再试一次。这三条查询的 `sortMethod` 都从 `memory` 变成 `external merge`，表示使用了临时文件。`sortValuesPerRow` 只计数，不表示字节数。需要在排序后计算结果列的查询可能没有这个字段。

<a id="datum-sort-20261227"></a>

## 只查一列并按它排序

例如，按编号取出前 1,900 条消息的编号。在空库执行[下面的建表示例](#forward-rows-20261227)，然后运行这两条查询。

```sql
EXPLAIN (ANALYZE, TIMING OFF, FORMAT JSON)
SELECT id FROM messages WHERE id < 1900 ORDER BY id;
EXPLAIN (ANALYZE, TIMING OFF, FORMAT JSON)
SELECT id, body FROM messages WHERE id < 1900 ORDER BY id;
```

在第一条计划的 `TypedSort` 中，`sortPayload` 为 `single datum`，排序键也是结果列。第二条还要返回正文，不能只保存编号。其他查询中若出现 `keys and output`，表示排序保留了键和已经算好的输出列。是否使用临时文件要看 `sortMethod`，保存一列也可能超出工作内存。

<a id="forward-rows-20261227"></a>

## 查看排序是否保留了整行

假设每条消息有 640 字节正文，列表只显示编号。可以在空库里执行下面的语句，查看排序是否需要临时文件。

```sql
CREATE TABLE messages(id integer PRIMARY KEY, body text);
INSERT INTO messages SELECT i, repeat('x',640) FROM generate_series(0,2047) AS g(i);
SET work_mem='4MB';
EXPLAIN (ANALYZE, TIMING OFF, FORMAT JSON)
SELECT id FROM messages WHERE id < 1900 ORDER BY id;
RESET work_mem;
```

在本次测试中，`Table Input` 的 `retainedInputRows` 为 `0`，表示这个步骤没有留下读过的行。`TypedSort` 的 `sortPayload` 为 `single datum`，表示编号只保存一份。`sortMethod` 为 `memory`，表示排序在内存中完成。

如果查询还要显示正文，执行器可能需要保留原始行。看到 `external merge` 表示排序用到了临时文件。`work_mem` 限制单个排序步骤可用的工作内存，整个数据库进程还会占用其他内存。[测试结果](performance-report-2026-10-30.md#forward-rows-20261227)

<a id="ordered-batches-20261227"></a>

## 查看查询是否省去了重复排序

以下例子让主键顺序和插入顺序一致，查询要返回 9,000 行。调低 `work_mem`，让排序分批处理。

```sql
CREATE TABLE ordered_stock(id integer PRIMARY KEY, qty integer);
INSERT INTO ordered_stock SELECT i,i FROM generate_series(1,10000) AS g(i);
SET work_mem = '64kB';
EXPLAIN ANALYZE SELECT id FROM ordered_stock WHERE id <= 9000 ORDER BY id;
EXPLAIN ANALYZE SELECT id FROM ordered_stock WHERE id <= 9000 ORDER BY id DESC;
RESET work_mem;
```

在 `TypedSort` 一行查看执行后的计数。没有发生的操作会省略。批次数随行宽、内存预算和数据顺序变化。

| 计数 | 含义 |
|---|---|
| `orderedBatches` | 检查后发现已经满足排序要求的批次数 |
| `reversedBatches` | 严格逆序，可以直接反转的批次数 |
| `joinedBatches` | 直接接在前一个有序段末尾的批次数，包含在 `orderedBatches` 中 |

数据写入临时文件后仍可能显示 `external merge`。例如，若有 5 批已排序数据，后 4 批都能接到第一批后面，就只需读回一个有序段。需要固定的返回顺序时，请在 SQL 中写明 `ORDER BY`。

<a id="plain-key-ranges-20261227"></a>

## 按整数主键取连续的记录

要查询编号 437 到 446 的库存，下列两条 `SELECT` 都会返回十行。第一条不包含右端点 447，第二条的 `BETWEEN` 包含两端。两条语句都可以用主键索引，不需要额外加 `LIMIT`。

```sql
CREATE TABLE stock_ranges(id integer PRIMARY KEY, qty integer);
INSERT INTO stock_ranges SELECT i,i FROM generate_series(1,10000) AS g(i);
SELECT id,qty FROM stock_ranges WHERE id >= 437 AND id < 447 ORDER BY id;
SELECT id,qty FROM stock_ranges WHERE id BETWEEN 437 AND 446 ORDER BY id;
EXPLAIN ANALYZE SELECT id,qty FROM stock_ranges WHERE id >= 437 AND id < 447 ORDER BY id;
```

最后一条语句会实际执行查询并显示计划。在这个例子里，`IntegerPrimaryKeyRange` 的 `usedPrimaryKeyRange=true` 表示使用了主键范围扫描。`indexEntries=10` 和 `heapRowsFetched=10` 表示读取了十条索引记录和十行表数据。这里 `rows=10` 是估算，`actual` 中的行数是执行结果。计划里也会列出备用的 `TableScan`，可以通过实际读取计数判断它有没有执行。

需要结果按编号排列时请保留 `ORDER BY`。范围很大时，扫描全表可能更合适。[适用条件](compatibility-contract.md#plain-key-ranges-20261227) · [性能对照](performance-report-2026-10-30.md#plain-key-ranges-20261227)

<a id="integer-ranges-20261226"></a>

## 按一组编号或一段范围查记录

```sql
CREATE TABLE tickets (id integer PRIMARY KEY, title text);
INSERT INTO tickets VALUES (2, '售票'), (5, '检票'), (9, '退票');
SELECT id, title FROM tickets
WHERE id IN (9::integer, 2::integer, 9::integer, NULL::integer)
ORDER BY id;
SELECT id FROM tickets WHERE id BETWEEN 2::integer AND 9::integer
ORDER BY id DESC LIMIT 2;
```

第一条查询返回编号 2 和 9。列表里的 9 重复出现，结果只返回一次。第二条返回 9 和 5。应用通过客户端协议传入两个整数时，可以把范围条件写成 `id BETWEEN $1::integer AND $2::integer`。

`IN` 中的空值不会增加匹配的行。`NOT IN` 也要考虑空值，例如 `WHERE id NOT IN (2, NULL)` 不会返回任何行。

[索引适用条件](compatibility-contract.md#integer-ranges-20261226) · [测试结果](test-report.md#integer-ranges-20261226) · [耗时对照](performance-report-2026-10-30.md#integer-ranges-20261226)

<a id="bound-query-20261226"></a>

## 按整数主键查一条记录

```sql
CREATE TABLE parcels (id integer PRIMARY KEY, destination text);
INSERT INTO parcels VALUES (1, '杭州'), (2, '南京');
SELECT destination FROM parcels WHERE id = 2::pg_catalog.int4;
```

结果是 `南京`。应用使用 PostgreSQL 客户端协议传入参数时，同一个查询可以写成 `SELECT destination FROM parcels WHERE id = $1::integer`，把整数 2 作为第一个参数传入。

对于单列有符号整数主键，等号两边可以交换。参数转换的目标类型要与主键一致。可用的组合包括 `smallint` 与 `int2`、`integer` 与 `int4`、`bigint` 与 `int8`。使用类型的实际名称时，写明 `pg_catalog` 可以避免选中其他模式下的同名类型。需要读取旧版本的行时，数据库可能改用扫描来保证结果正确。

### 应用分批取数据时

有些客户端会分开发送查询文本、参数和执行请求。一次绑定会得到一个可以继续读取的查询，协议里称作 portal。

- 在同一事务内，普通单表查询绑定后，即使别的连接更新并提交，稍后执行时仍读取绑定时可见的行。再次绑定可以取得新的结果，具体取决于隔离级别。
- 回滚到保存点会关闭此后绑定的查询。保存点前就开始读取的查询保留当前位置。
- 对仍被本连接查询占用的表执行 `TRUNCATE` 等操作，可能收到 `55006`。先关闭相关查询或结束事务。如果事务已经报错，先回滚到有效的保存点或回滚整个事务。
- 修改表结构后，如果原查询的结果列名、列数、类型或长度发生变化，客户端可能收到 `0A000`。重新准备语句，并按新的列信息读取数据。

[测试用例](test-report.md#bound-query-20261226) · [具体限制](compatibility-contract.md#bound-query-20261226) · [性能对照](performance-report-2026-10-30.md#bound-query-20261226)

<a id="query-fixes-20261226"></a>

## 在当前连接中筛选任务

临时视图只在创建它的连接中可用。在另一个连接里，可以用同一个名字创建不同的视图。删除临时视图或断开连接不会删除原表。

```sql
CREATE TABLE tasks (id integer PRIMARY KEY, priority name);
INSERT INTO tasks VALUES (1, 'high'), (2, 'low');
CREATE TEMP VIEW urgent AS SELECT id FROM tasks WHERE priority = 'high';
SELECT id FROM urgent;

DO LANGUAGE 'plpgsql' $job$
BEGIN
    FOR i IN 1..3 LOOP
        CASE i
            WHEN 1, 2 THEN CONTINUE;
            WHEN 3 THEN INSERT INTO tasks VALUES (i, 'high');
        END CASE;
    END LOOP;
END
$job$;

SELECT id FROM urgent ORDER BY id;
DROP VIEW urgent;
DROP TABLE tasks;
```

第一次查询只返回编号 1。匿名块跳过前两次循环，在第三次插入一条任务。第二次查询返回编号 1 和 3。

也可以把判断条件写进各个 `WHEN`，例如 `CASE WHEN i < 3 THEN CONTINUE; ELSE NULL; END CASE;`。如果没有分支匹配，又没写 `ELSE`，PL/pgSQL 会报错 `20000`。如果希望此时什么都不做，可以写 `ELSE NULL;`。

[测试范围](test-report.md#query-fixes-20261226) · [已知限制](compatibility-contract.md#query-fixes-20261226)

<a id="routine-loop-20261226"></a>

## 在嵌套循环里跳到下一组

假设每组有三个任务。第 2 组暂时不能处理，遇到它时要跳过这一整组。给外层循环起名 `batch`，在内层用 `CONTINUE batch` 就能跳到下一组。

```sql
CREATE FUNCTION task_list(n integer) RETURNS text LANGUAGE plpgsql AS $$
DECLARE picked text := '';
BEGIN
    <<batch>>
    FOR i IN 1..n LOOP
        FOR j IN 1..3 LOOP
            CONTINUE batch WHEN i = 2;
            picked := picked || i || '-' || j || ' ';
        END LOOP;
    END LOOP batch;
    RETURN picked || 'done';
END $$;

SELECT task_list(3);
-- 1-1 1-2 1-3 3-1 3-2 3-3 done
```

- `CONTINUE` 跳到下一轮，`EXIT` 结束循环。不写标签时只影响最内层的循环。`WHEN` 后面的条件为真才跳转。
- `EXIT` 还可以退出带标签的 `BEGIN … END` 块。`CONTINUE` 的目标必须是循环。
- 整数 `FOR` 会创建自己的循环变量。即使变量和参数同名，也可以用 `$1` 或 `函数名.参数名` 读取原参数。内外层变量同名时，可写 `batch.i` 读取外层的值。
- `FOR` 结束时，`FOUND` 表示循环是否至少执行过一次。循环体内执行 `PERFORM` 会单独更新 `FOUND`。若定义了同名局部变量，可用 `函数名.found` 查看内置状态。

### 在匿名块中处理查询结果

不需要保留结果时，用 `PERFORM`。需要把结果交给后面的语句时，写明接收变量。下面的代码运行一次，客户端会看到一条提示和 `DO` 完成消息。

```sql
DO $$
DECLARE answer integer;
BEGIN
    SELECT 6 * 7 INTO answer;
    RAISE NOTICE 'answer = %', answer;
END $$;
```

如果插入时写了 `RETURNING id`，可以在后面加 `INTO answer` 接收编号。遗漏接收变量会报 `42601`，本次匿名块里的数据写入会撤销。

[验证用例](test-report.md#routine-loop-20261226) · [循环耗时](performance-report-2026-10-30.md#routine-loop-20261226)

<a id="advisory-functions-20261226"></a>

## 避免两个连接同时处理同一任务

假设两个工作进程都想处理编号为 42 的任务。让它们连接同一个数据库，使用同一个整数作为任务编号。先创建下面的函数。

```sql
CREATE FUNCTION claim_task(task_id bigint) RETURNS boolean
LANGUAGE plpgsql AS $$
BEGIN
    RETURN pg_try_advisory_xact_lock(task_id);
END $$;
```

在第一个连接里运行下面两句。先保持事务打开。

```sql
BEGIN;
SELECT claim_task(42);  -- t，可以开始处理
```

在第二个连接里运行下面这条查询。

```sql
SELECT claim_task(42);  -- f，这次跳过
```

在第一个连接执行 `COMMIT;` 或 `ROLLBACK;`，第二个连接就能取到锁。实际处理任务时，请把取锁和业务操作放在同一个事务里。如果只运行一条自动提交的查询，返回结果时锁就已经释放了。顾问锁只约束使用同一约定的程序，其他程序依然能直接修改表。

如果愿意等，第二个连接也可以在第一个连接提交前尝试下面的操作。等待超过 500 毫秒会报 `55P03`。

```sql
SET lock_timeout = '500ms';
DO $$ BEGIN PERFORM pg_advisory_xact_lock(42); END $$;
RESET lock_timeout;
```

`PERFORM` 会丢弃查询结果。`FOUND` 只表示查询是否产生了行。即使尝试加锁返回 `false`，这一行也存在。要判断是否成功，请像 `claim_task` 那样读取布尔返回值。

[锁的种类和释放时机](#顾问锁) · [已知限制](compatibility-contract.md#advisory-functions-20261226) · [测试](test-report.md#advisory-functions-20261226)

<a id="truncate-trigger-20261225"></a>

## 清空表时自动记一笔

下面的例子清空一张普通表。即使表里有很多行，清空一次也只写一条记录。再次清空已经没有数据的表，还会再记一次。

```sql
CREATE TABLE demo_queue(id integer);
CREATE TABLE demo_history(tab text, action text);
CREATE FUNCTION demo_cleared() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    INSERT INTO demo_history VALUES(TG_TABLE_NAME, TG_OP);
    RETURN NULL;
END $$;
CREATE TRIGGER log_clear AFTER TRUNCATE ON demo_queue
    FOR EACH STATEMENT EXECUTE FUNCTION demo_cleared();
INSERT INTO demo_queue VALUES (1), (2);
TRUNCATE demo_queue;
SELECT tab, action FROM demo_history;
```

结果为一行 `demo_queue | TRUNCATE`。要在清空前统计数据，可以改用 `BEFORE TRUNCATE`。触发函数报错时，清空操作和函数写入的记录一起撤销。清空表不会触发 `DELETE` 触发器。

[多表顺序和旧库说明](compatibility-contract.md#truncate-trigger-20261225) · [测试结果](test-report.md#truncate-trigger-20261225) · [耗时对照](performance-report-2026-10-30.md#truncate-trigger-20261225)

<a id="catalog-defaults-20261225"></a>

## 查看和修改列的默认值

下面把运费的默认值从 3 改为 31，再试着删除默认值并回滚。插入包裹时只填编号，数据库会自动填入运费 31。

```sql
CREATE TABLE parcels(id integer, zone integer DEFAULT 2, fee integer DEFAULT 3);
ALTER TABLE parcels ALTER COLUMN fee SET DEFAULT 31;
BEGIN;
ALTER TABLE parcels ALTER COLUMN fee DROP DEFAULT;
ROLLBACK;
ALTER TABLE parcels DROP COLUMN zone;
SELECT adnum, pg_get_expr(adbin, adrelid)
FROM pg_attrdef WHERE adrelid = 'parcels'::regclass ORDER BY adnum;
INSERT INTO parcels(id) VALUES (1) RETURNING id, fee;
DROP TABLE parcels;
```

查询默认值时只返回一行。删除第二列后，运费的列号仍是 3，默认值是 31。最后一条 `DROP TABLE` 会清理示例表。

[重启测试](test-report.md#catalog-defaults-20261225) · [修改默认值的耗时](performance-report-2026-10-30.md#catalog-defaults-20261225)

<a id="sequence-change-20261225"></a>

## 回滚后，自增列从几号继续

每次预留 5 个号码时，取到 1 就已经预留了 2 到 5。在同一个连接里执行下面的语句，期间没有其他连接取号。

```sql
CREATE TABLE parcel(id integer GENERATED ALWAYS AS IDENTITY (CACHE 5));
SELECT nextval('parcel_id_seq');  -- 1
BEGIN;
ALTER TABLE parcel ALTER COLUMN id RESTART WITH 31;
ROLLBACK;
SELECT currval('parcel_id_seq');  -- 1
SELECT nextval('parcel_id_seq');  -- 6
DROP TABLE parcel;
```

回滚撤销了从 31 重新开始的设置。这个连接还记得上次取到的 1，但已经放弃了 2 到 5。其他连接此前预留的号码仍然有效。执行 `TRUNCATE ... RESTART IDENTITY` 再回滚也会有这种跳号。需要连续编号时，不能只靠自增列。

也可以在改变序列类型时把递增改为递减。下面的序列先取到 1，改为每次减 1 后，下一次取到 0。

```sql
CREATE SEQUENCE countdown AS smallint;
SELECT nextval('countdown');  -- 1
ALTER SEQUENCE countdown AS integer INCREMENT -1 NO MINVALUE NO MAXVALUE;
SELECT min_value, max_value FROM pg_sequences
WHERE schemaname = 'public' AND sequencename = 'countdown';  -- -2147483648 和 2147483647
SELECT nextval('countdown');  -- 0
DROP SEQUENCE countdown;
```

[回滚和重启测试](test-report.md#sequence-change-20261225) · [耗时对照](performance-report-2026-10-30.md#sequence-change-20261225)

<a id="sequence-oid-20261225"></a>

## 按编号取号或调整序列

系统表 `pg_class` 用 `oid` 标识对象。应用已经拿到序列编号时，可以把编号直接交给 `nextval`、`currval` 或 `setval`。在同一个连接中运行下面的例子。

```sql
CREATE SEQUENCE payment_no START 100 CACHE 4;
SELECT nextval(oid) FROM pg_class WHERE oid = 'payment_no'::regclass;  -- 100
SELECT currval('payment_no'::regclass::oid);                          -- 100
SELECT setval('payment_no', 500, false);                              -- 500
SELECT nextval('payment_no');                                         -- 500
DROP SEQUENCE payment_no;
```

- `regclass` 用对象编号表示表、视图或序列。序列改名后编号保持不变。删除再重建会得到新编号。用旧编号操作已删除的序列会收到 `XX000`。
- 对内置取号函数，`nextval('12345')` 把纯数字当作编号。要按名称查找名为 `12345` 的序列，请用 `nextval('12345'::text)`。应用把参数声明为文本时同样按名字查找。
- 如果搜索路径中有自定义的 `nextval(text)`，写 `nextval('payment_no')` 可能会调用它。要明确使用内置函数并指定序列所在的模式，可以写 `pg_catalog.nextval('public.payment_no')`。这个调用会实际取走一个号码。
- `setval` 的第二个参数是整数，第三个参数是布尔值。传 `false` 后，下次取号返回指定值，当前连接的 `currval` 暂时不变。省略第三个参数时按 `true` 处理。回滚事务不会撤销已执行的取号或设置操作。

[多连接预留号码](#sequence-cache-20261225) · [测试结果](test-report.md#sequence-oid-20261225) · [性能](performance-report-2026-10-30.md#sequence-oid-20261225)

<a id="sequence-cache-20261225"></a>

## 多个连接怎样分批取号

假设两个收银台共用一个订单号序列。用两个连接打开同一个数据库，按注释中的顺序执行，每条语句自动提交。

```sql
-- 连接 A
CREATE SEQUENCE checkout_no AS integer START 7 INCREMENT 3 CACHE 4;
SELECT pg_sequence_last_value('checkout_no');  -- NULL
SELECT nextval('checkout_no');                 -- 7

-- 连接 B
SELECT nextval('checkout_no');                 -- 19

-- 连接 A
SELECT currval('checkout_no');                 -- 7
SELECT nextval('checkout_no');                 -- 10
SELECT schemaname, sequencename, data_type, cache_size, last_value
FROM pg_catalog.pg_sequences
WHERE sequencename = 'checkout_no' AND schemaname = 'public';
-- public | checkout_no | integer | 4 | 28
DROP SEQUENCE checkout_no;
```

连接 A 先预留 7、10、13、16。连接 B 随后预留 19、22、25、28。`currval` 只看本连接最近取到的值。`pg_sequences.last_value` 和 `pg_sequence_last_value` 显示已经预留到的值，查询本身不会取号。新建序列、执行 `RESTART` 或 `setval(..., false)` 后，在首次取号前这两处都显示 `NULL`。直接[读序列本身](#sequence-read-20261225)时，还能用 `is_called` 区分尚未取号的情况。

- 应用不能依赖号码连续或按请求时间递增。回滚不会收回已经发出的号码。关闭连接、重启服务或执行 `DISCARD SEQUENCES` 会丢弃未用完的号码。
- `setval` 会丢弃调用连接的余号。其他连接仍能用完先前预留的号码。重新设置序列时请考虑仍在取号的连接。
- `pg_sequences` 包括 `IDENTITY` 列使用的序列。只查起始值和步长也可使用[标准视图](#sequence-view-20261225)。如果目录没有记录序列所有者，`sequenceowner` 会显示 `unknown (OID=0)`。
- 对支持的普通派生表查询，外层 `LIMIT 0` 只检查列和表达式，不执行内层取号。`LIMIT 1` 只读取需要的行。但如果内层要按生成的号码排序，数据库仍可能需要为全部输入行取号。

[升级与重启测试](test-report.md#sequence-cache-20261225) · [查询耗时](performance-report-2026-10-30.md#sequence-cache-20261225)

<a id="sequence-view-20261225"></a>

## 查询序列从几号开始

假设票号从 100 开始，每次增加 5。查询序列设置不会分配票号。

```sql
CREATE SEQUENCE ticket_no AS integer START 100 INCREMENT 5 CACHE 4;

SELECT data_type, start_value, increment, cycle_option
FROM information_schema.sequences
WHERE sequence_name = 'ticket_no' AND sequence_schema = 'public';

SELECT nextval('ticket_no');
SELECT data_type, start_value, increment, cycle_option
FROM information_schema.sequences
WHERE sequence_name = 'ticket_no' AND sequence_schema = 'public';
SELECT nextval('ticket_no');
DROP SEQUENCE ticket_no;
```

两次取号分别得到 100 和 105。两次查询设置都返回 `integer`、`100`、`5` 和 `NO`。其中 `start_value` 是声明的起始值。若要查看当前预留的号码，请看[序列状态](#sequence-read-20261225)。

`minimum_value` 和 `maximum_value` 给出取值范围。视图把起始值、上下限和步长返回为字符串，需要做算术运算时可以显式转成 `bigint`。视图列出 `serial` 创建的序列，隐藏 `IDENTITY` 列内部使用的序列和其他连接的临时序列。

如果已经知道序列的对象编号，例如 24576，可执行 `SELECT seqstart, seqincrement, seqcache FROM pg_catalog.pg_sequence WHERE seqrelid = 24576;`。请换成实际编号。删除后用同名重建的序列有新编号。[验证范围](test-report.md#sequence-view-20261225)

<a id="sequence-read-20261225"></a>

## 查序列预留到了哪个号码

`SELECT last_value, is_called FROM 序列名` 可以查看序列的状态。读取不会占用下一个号码。下面的序列从 21 开始，每次加 3，一次预留 4 个号码。

```sql
CREATE SEQUENCE order_no START 21 INCREMENT 3 CACHE 4;
SELECT last_value, is_called FROM order_no;   -- 21  f
SELECT nextval('order_no');                  -- 21
SELECT last_value, is_called FROM order_no;   -- 30  t
SELECT nextval('order_no');                  -- 24
```

第一次取号时，序列预留了 21、24、27、30。因此 `last_value` 显示 30，第二次取到的是 24。`is_called` 为假时，当前值还没有发出。其他连接也可能取号，需要生成新编号时应使用 `nextval`。不要根据查到的值推算下一笔订单号。

`SELECT * FROM order_no` 还会返回 `log_cnt`。本库没有在预留范围之外提前写入额外号码，这一列为 0。PostgreSQL 的值可能不同。故障重启后两库也可能从不同的号码继续。[恢复实测](test-report.md#sequence-read-20261225)

临时序列和能从 `public` 读到的旧视图同名时，无模式名的查询保留原来的视图读取行为。要查临时序列，请明确写出 `pg_temp`，例如 `SELECT last_value FROM pg_temp.order_no`。创建同名临时对象仍有[已知问题](issue-review-r310-temp-view-lifecycle.md)。

### 在系统目录里查看序列的列名

用上面的订单序列查询 `pg_class` 和 `pg_attribute`。前一条返回 3，后一条按顺序显示三列。即使序列声明为 `AS smallint`，前两列仍为 `bigint`，最后一列为 `boolean`。

```sql
SELECT relnatts FROM pg_class WHERE oid = 'order_no'::regclass;
SELECT attname, attnum, atttypid
FROM pg_attribute
WHERE attrelid = 'order_no'::regclass AND attnum > 0
ORDER BY attnum;
```

| 列名 | 列号 | 类型编号 |
| --- | ---: | ---: |
| last_value | 1 | 20 |
| log_cnt | 2 | 20 |
| is_called | 3 | 16 |

旧库如果记录了零列且没有正列号的属性，读取时会在内存中补齐三列。已写入部分列或列定义有误的文件会报 `XX001`。这个兼容处理不消耗序列号，也不改变取号步长。[升级和恢复测试](test-report.md#sequence-columns-20261225)

### 谁可以查看序列

管理员可以授予或收回读取权限。下面假设角色 `report_reader` 已经存在。

```sql
GRANT SELECT ON SEQUENCE public.order_no TO report_reader;
REVOKE SELECT ON SEQUENCE public.order_no FROM report_reader;
```

只授予 `USAGE` 无法直接读取这三列。授权跟随序列本身，改名后仍生效。删除后新建的同名序列需要重新授权。旧版按名称保存的授权无法证明对应哪个序列，升级后请由管理员确认对象和角色，再对需要读取序列的角色重新执行 `GRANT SELECT ON SEQUENCE`。

<a id="array-slices-20261225"></a>

## 读取数组中的一段

货架上的库存按顺序存放在 `stock` 里。要查第二、第三个货架，写 `stock[2:3]`。两个端点都包含在结果内。

```sql
CREATE TABLE shelves(id integer PRIMARY KEY, stock integer[]);
INSERT INTO shelves VALUES (1, ARRAY[4,8,12,16]);
SELECT stock[2:3], stock[id+1:], stock[9:10] FROM shelves;
-- {8,12}   {8,12,16}   {}

SELECT (ARRAY[[1,2,3],[4,5,6]])[1:2][2:3] AS part;
-- {{2,3},{5,6}}
```

省略起点或终点会取到数组对应的边界。切片和数组没有交集时得到空数组 `{}`。明确写入 `NULL` 作为边界时，结果是 SQL 空值。多维数组里只要有一对方括号带冒号，`[n]` 就按 `[1:n]` 处理。要取单个元素，可以在每一维都只写下标。

没有 `FROM` 的查询也会检查排序列。`SELECT 42 AS answer ORDER BY answer` 返回 42。改成 `ORDER BY 2` 会报 `42P10`，因为结果只有一列。

<a id="lateral-columns-20261225"></a>

## 内外两张表都叫 a 时，读取的是哪一列

子查询优先使用自己的表名和别名。下面的 `a.label` 读取 `labels` 表，返回 `parcel`。把内层的 `labels AS a` 改成 `labels AS b`，内层就没有叫 `a` 的表了。此时 `LATERAL` 允许它读取外层订单的 `a.label`，返回 `order`。

```sql
CREATE TABLE orders(id integer, label text);
CREATE TABLE labels(id integer, label text);
INSERT INTO orders VALUES (7, 'order');
INSERT INTO labels VALUES (8, 'parcel');

SELECT a.id, q.label
FROM orders AS a
CROSS JOIN LATERAL (SELECT a.label FROM labels AS a) AS q;
-- 7   parcel
```

两种写法都能用 `q.label` 读取结果。实际业务中建议用不同的别名，让读代码的人一眼看出列来自哪张表。

如果想让子查询返回订单的全部列，可以写 `a.*`。下面的子查询没有自己的 `FROM`，所以 `a` 指向左边的订单表。

```sql
SELECT q.id, q.label
FROM orders AS a
CROSS JOIN LATERAL (SELECT a.*) AS q;
-- 7   order
```

如果只需要订单本身，直接写 `SELECT id, label FROM orders` 更简单。需要在子查询里引用当前订单时，再用 `LATERAL`。

<a id="array-update-20261225"></a>

## 只改数组中的一项或连续几项

假设每个仓库按货架顺序记录库存。第二个货架补了货，只需改第二项。接着盘点前两个货架，可以一次写入两个数字。

```sql
CREATE TABLE shelves (id integer PRIMARY KEY, stock integer[]);
INSERT INTO shelves VALUES (1, '{3,5,7}');
UPDATE shelves SET stock[2] = 9 WHERE id = 1 RETURNING stock;
UPDATE shelves SET stock[1:2] = ARRAY[4,6] WHERE id = 1 RETURNING stock;
UPDATE shelves SET stock[5] = 2 WHERE id = 1 RETURNING stock;
```

三次更新依次得到 `{3,9,7}`、`{4,6,7}` 和 `{4,6,7,NULL,2}`。下标默认从 1 开始。`[1:2]` 包含两端，可以用 `[:2]` 从现有起点写到第二项。一维数组可向前或向后扩展，中间的空位填 `NULL`。已有的多维数组只能在原有范围内修改。

同一条语句可以写 `SET stock[1] = stock[2], stock[2] = stock[1]` 来交换两个值。等号右边读取更新前的值。多次写同一位置时，以最后一次为准。不能同时给同一列整体赋值。切片提供的元素太少会报 `2202E`，整条语句的改动都会撤销。

这组写法适用于直接更新普通表。通过视图、继承表连同子表以及 `UPDATE ... FROM` 更新数组元素仍有限制。若旧表写入较长的整数数组时报 `58030`，请先查看[旧表处理说明](test-report.md#array-update-20261225)。

<a id="stored-domain-elements-20261225"></a>

## 保存每笔订单的件数

一笔订单可以有多种商品。下面把每种商品的件数存在一个数组里，要求每个数字都大于零。`quantity` 是给整数加上这些限制后定义的新类型，SQL 中叫作域。

```sql
CREATE DOMAIN public.quantity AS integer NOT NULL CHECK (VALUE > 0);
CREATE TABLE orders (id integer PRIMARY KEY, pieces public.quantity[]);
INSERT INTO orders VALUES (1, '{2,3}'), (2, NULL);
UPDATE orders SET pieces = '{4,5}' WHERE id = 1 RETURNING pieces;
SELECT pieces[1] FROM orders WHERE id = 1;
```

更新返回 `{4,5}`，最后一条查询返回 `4`。把数组换成 `'{4,0}'` 会报 `23514`，换成 `'{4,NULL}'` 会报 `23502`。两次失败都不会改掉原值。

第二笔订单的整个数组可以留空。要让每笔订单都提供数组，可在列定义里写 `pieces public.quantity[] NOT NULL`。元素类型的默认值也不会自动填进整列。

如果用触发器修改件数，可以在定义触发器时写明函数所属的模式，例如 `EXECUTE FUNCTION inventory.change_qty()`。请先创建对应的函数。旧版本可能没有保存带模式名的调用。升级后请核对这类触发器，若调用缺失，请按原建表脚本中的定义重建触发器。可以在一笔事务中先执行 `DROP TRIGGER 触发器名 ON 表名`，再运行原来的 `CREATE TRIGGER` 语句，验证通过后再提交。

可以用 `UPDATE orders SET pieces[1] = 4 WHERE id = 1` [只改一项](#array-update-20261225)。[二进制复制的检查](test-report.md#stored-domain-elements-20261225)

<a id="domain-arrays-20261225"></a>

## 逐个检查数组里的件数

用 `CREATE DOMAIN` 给整数加上大于零的限制。把数组转换成 `units[]` 时，每个已填写的件数都要符合这个条件。

```sql
CREATE DOMAIN public.units AS integer CHECK (VALUE > 0);
SELECT ARRAY[1, 2, NULL]::public.units[] AS quantities;
SELECT '[0:1]={2,3}'::public.units[] AS quantities;
```

第一条查询返回 `{1,2,NULL}`。如果不允许留空，可以在定义 `units` 时加上 `NOT NULL`。第二条查询返回 `[0:1]={2,3}`，保留了从 0 开始的下标。把其中一个件数改为 0 会报 `23514`。

也可以把 `units[]` 用作[表列类型](#stored-domain-elements-20261225)。如果要限制整个数组的长度，见[给数组设置默认值和约束](#给数组设置默认值和约束)。

<a id="domain-output-20261225"></a>

## 让客户端按数字读取自定义类型

用 `CREATE DOMAIN` 可以给现有类型加上名字和约束。比如用整数表示件数，要求件数大于零。

```sql
CREATE DOMAIN public.item_count AS integer CHECK (VALUE > 0);
SELECT 12::public.item_count AS quantity;
SELECT NULL::public.item_count AS quantity LIMIT 0;
```

第一条查询返回整数 `12`。第二条查询没有数据行，客户端仍能知道 `quantity` 是整数。用 `numeric(8,2)` 创建的域还会保留精度和小数位数。[列类型测试](test-report.md#domain-output-20261225)

<a id="scalar-lookup-20261225"></a>

## 统一英文大小写，计算平方根

```sql
SELECT initcap('hi THERE') AS title, sqrt(81) AS side;
SELECT count(*) FILTER (WHERE true) AS n;
```

第一条返回 `Hi There` 和 `9`。第二条返回 `1`。`FILTER` 用来挑选参与汇总的行，例如只统计已付款的订单。写成 `ascii('abc') FILTER (WHERE true)` 会报 `42809`，因为 `ascii` 每次只处理一个值。

- `initcap` 接受一个文本参数。`initcap(2)` 在没有匹配的自定义函数时会报 `42883`。
- `sqrt(81)` 返回双精度浮点数。需要十进制结果时可以写 `sqrt(81::numeric)`。负数常量 `sqrt(-1)` 在普通查询中会报 `2201F`，即使加上 `LIMIT 0` 也是如此。
- 同名函数的参数类型会影响选择。比如你定义了 `repeat(text, text)`，`repeat('x', '2')` 就可能调用它。要明确选用内置函数，可写 `pg_catalog.repeat('x', 2)`，返回 `xx`。

[函数选择测试](test-report.md#scalar-lookup-20261225) · [查询耗时](performance-report-2026-10-30.md#scalar-lookup-20261225)

<a id="string-transforms-20261225"></a>

## 从路径提取订单号，去掉编号里的短横线

```sql
SELECT split_part('杭州/订单/123', '/', -1) AS order_id,
       translate('A-123-45', '-', '') AS code,
       reverse('订单123') AS reversed,
       repeat('哈', 3) AS repeated;
```

结果依次为 `123`、`A12345`、`321单订`、`哈哈哈`。

- `split_part` 按分隔符取出一段。正数从左数，负数从右数。找不到时返回空字符串，位置为零时报错 `22023`。分隔符从左向右匹配，已用过的字符不能重复使用，所以 `split_part('aaa', 'aa', -1)` 返回 `a`。
- `translate` 按位置逐个替换字符。第二个参数里的字符在第三个参数中没有对应字符时就会被删除。第二个参数有重复字符时，以第一次出现的位置为准。
- `reverse` 对文本按 Unicode 码点反转，对 `bytea` 按字节反转。`repeat` 的次数小于或等于零时返回空字符串。
- 这四个内置函数收到 `NULL` 时返回 `NULL`。次数和位置的参数类型为 `integer`。如果列 `n` 是 `bigint`，可写成 `repeat(v, n::integer)`。转换超出范围会报 `22003`。

[测试结果](test-report.md#string-transforms-20261225) · [查询耗时](performance-report-2026-10-30.md#string-transforms-20261225)

<a id="nested-functions-20261225"></a>

## 截取订单号的前缀和尾号

```sql
SELECT left('订单-123', 2) AS a,
       right('订单-123', 3) AS b,
       length(lower(upper('dbms'))) AS n;
```

结果为 `订单`、`123` 和 `4`。`left` 从左边取字符，`right` 从右边取字符。中文和表情符号按 Unicode 码点计数，组合重音另算一个码点。

- 数量为零时返回空字符串。正数超过字符串长度时返回整个字符串。
- 负数表示去掉另一端的字符。例如 `left('订单-123', -4)` 返回 `订单`，`right('订单-123', -3)` 返回 `123`。
- 传入空值 `NULL` 时返回空值。带引号的 `'NULL'` 是四个字符。
- 第二个参数的类型为 `integer`。内置函数收到 `2147483648` 时找不到匹配的函数，报 `42883`。若写成 `'2147483648'`，转换为整数时会报超出范围的 `22003`。

[测试结果](test-report.md#nested-functions-20261225) · [查询耗时](performance-report-2026-10-30.md#nested-functions-20261225)

<a id="transaction-clock-20261225"></a>

## 在同一笔事务里记录时间

给一批订单写入相同的入库时间，可以使用 `now()`。如果还要记录每条语句开始的时间，可以另存 `statement_timestamp()`。

请逐条发送下面的命令。比如在 `psql` 中，等第一条查询返回后再执行第二条。

```sql
BEGIN;
SELECT now() AS started, statement_timestamp() AS received, clock_timestamp() AS sampled;
SELECT now() AS started, statement_timestamp() AS received, clock_timestamp() AS sampled;
COMMIT;
```

| 表达式 | 取的是什么时间 |
| --- | --- |
| `now()`、`transaction_timestamp()`、`CURRENT_TIMESTAMP` | 本次事务的开始时间。上面两行的 `started` 相同。 |
| `statement_timestamp()` | 服务器收到当前命令的时间。同一条简单查询消息中的多条 SQL 共用这个时间。 |
| `clock_timestamp()` | 执行到函数时的系统时间。同一条查询的不同记录也可能不同。 |
| `CURRENT_DATE`、`CURRENT_TIME`、`LOCALTIME`、`LOCALTIMESTAMP` | 根据连接时区，从事务开始时间取得日期或时间。`LOCALTIME` 和 `LOCALTIMESTAMP` 不附带时区。 |

时间戳保留到微秒。`CURRENT_TIMESTAMP(3)` 和 `LOCALTIME(3)` 四舍五入到毫秒。回到保存点不会改变事务开始时间。`COMMIT AND CHAIN` 和 `ROLLBACK AND CHAIN` 会启动下一笔事务，时间随之更新。

切换时区后，同一时刻可以显示为不同的本地时间。例如加德满都的当地时间比 UTC 快 5 小时 45 分钟。[协议和恢复测试](test-report.md#transaction-clock-20261225) · [查询耗时](performance-report-2026-10-30.md#transaction-clock-20261225)

<a id="scan-estimates-20261225"></a>

## 怎样看懂计数查询的行数

同一次计数可能出现三个不同的数字。下面用一个有 16,384 张配送单的例子来说明。在空数据库里执行以下语句。

```sql
CREATE TABLE stock (id integer PRIMARY KEY, region integer, ticket integer);
INSERT INTO stock SELECT i, i % 2, i + 300
FROM generate_series(0, 16383) AS g(i) ORDER BY i;
CREATE INDEX stock_region ON stock(region);
CREATE INDEX stock_ticket ON stock(ticket);
ANALYZE stock;

EXPLAIN SELECT count(*) FROM stock WHERE region = 1 AND ticket BETWEEN 680 AND 1060;
EXPLAIN (ANALYZE, TIMING OFF, FORMAT JSON)
SELECT count(*) FROM stock WHERE region = 1 AND ticket BETWEEN 680 AND 1060;
SELECT count(*) FROM stock WHERE region = 1 AND ticket BETWEEN 680 AND 1060;
```

| 看到的数字 | 含义 |
| --- | --- |
| 381 | `IntegerSecondaryIndexKeys` 选择 `keyColumn=ticket`，预计读取 381 行。运行后 `heapRowsFetched` 也为 381。 |
| 190 | 检查 `region = 1` 后有 190 行符合条件，这是最后一条查询返回的数值。 |
| 1 | `StoredCount` 的输出只有一行。JSON 中 `rows` 是估计行数，`actualRows` 是实际输出行数。 |

`EXPLAIN` 只展示计划。`EXPLAIN ANALYZE` 会执行这条查询，届时可查看 `usedSecondaryKeys` 是否为 `true`。计划中还列出了索引不可用时可以执行的全表扫描。两条路径的行数不用相加。

统计信息可能过时。大量修改数据后可重新运行 `ANALYZE stock`。目前只对部分整数索引查询保留了选择索引时的估计。只有一个普通索引可用时，计划仍可能显示全表行数。[索引选择示例](#index-choice-20261225) · [性能对照](performance-report-2026-10-30.md#scan-estimates-20261225)

<a id="index-choice-20261225"></a>

## 多个索引都能用时，怎样查看选了哪一个

假设每张配送单都有编号、区域和票号。要在一段编号内查票号，主键和票号索引都可以帮助定位记录。

```sql
CREATE TABLE deliveries (id integer PRIMARY KEY, region integer, ticket integer);
INSERT INTO deliveries VALUES (101, 1, 401), (425, 1, 725), (426, 0, 726);
CREATE INDEX by_region ON deliveries(region);
CREATE INDEX by_ticket ON deliveries(ticket);
ANALYZE deliveries;

SELECT count(*) FROM deliveries WHERE id BETWEEN 100 AND 1400 AND ticket = 725;
EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF)
SELECT count(*) FROM deliveries WHERE id BETWEEN 100 AND 1400 AND ticket = 725;
```

结果为 1。示例只有三行，数据库可能直接扫描整张表。数据多时，`ANALYZE` 收集的统计信息可以帮助估计每个条件会匹配多少行。票号很少重复时，先按票号查找通常更省事。如果只查一个主键，数据库可以直接用主键。

在本库的计划中，`usedPrimaryKeyRange=true` 表示使用了主键，`usedSecondaryKeys=true` 和 `keyColumn=ticket` 表示使用了票号索引。`heapRowsFetched` 表示取回的表记录数。即使票号能直接找到记录，查询仍会检查编号是否在指定范围内。

按票号翻页时，可以先按索引顺序读取，找到足够多符合区域条件的记录后停止。下面的查询从第二条匹配记录开始，最多返回三条。在这张小表中，结果只有 `725`。

```sql
SELECT ticket FROM deliveries
WHERE region = 1 AND ticket BETWEEN 400 AND 800
ORDER BY ticket LIMIT 3 OFFSET 1;
```

[两种表大小的时间和计划](performance-report-2026-10-30.md#index-choice-20261225) · [索引选择测试](test-report.md#index-choice-20261225)

<a id="range-count-20261225"></a>

## 按商品编号统计库存

想知道一段编号内有多少种商品、共剩多少件，可以用 `BETWEEN` 选出范围。它包含起点和终点。

```sql
CREATE TABLE inventory (id integer PRIMARY KEY, qty integer);
INSERT INTO inventory VALUES (420, 8), (424, 5), (430, NULL), (450, 9), (451, 1);
ANALYZE inventory;

SELECT count(*) AS products, count(qty) AS known, sum(qty) AS units
FROM inventory WHERE id BETWEEN 424 AND 450;

EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF)
SELECT count(*) FROM inventory WHERE id BETWEEN 424 AND 450;
```

第一条查询得到 `3、2、14`。三个商品中有两个记录了库存，合计 14 件。`count(*)` 会计入库存未知的商品，`count(qty)` 和 `sum(qty)` 会跳过空值。

示例表只有五行，直接扫描整张表就能完成。普通表以单列有符号整数为主键、查询范围较小时，本库也可以先按编号查找，再读取匹配的行。执行计划中的 `usedPrimaryKeyRange=true` 表示用了主键索引，`heapRowsFetched` 是取回的表记录数。其他筛选条件仍可能排除其中一些记录。

查询涉及太多数据页、内存不足或当前事务需要旧版本时，数据库可以改用逐页扫描。无需改写 SQL。用 `ANALYZE` 更新统计信息有助于选择读取方式，最终计数仍按当前事务能看到的记录计算。

[两种表大小的计时](performance-report-2026-10-30.md#range-count-20261225) · [事务与恢复验证](test-report.md#range-count-20261225)

<a id="heap-batches-20261224"></a>

## 统计商品数量和库存

普通表上的 `count(*)` 可以按页统计当前事务可见的行，不必把商品名称等字段逐行复制出来。需要检查空值、按整数筛选或汇总整数时，数据库可以在一页数据的副本上完成计算。无需更改表结构。

```sql
CREATE TABLE shelf (id integer, qty integer, label text);
INSERT INTO shelf VALUES (1, 5, 'apple'), (2, NULL, 'pear'), (3, 9, 'lime');

SELECT count(*) AS products FROM shelf;
SELECT count(qty) AS known, sum(qty) AS units,
       count(*) FILTER (WHERE qty IS NULL) AS missing
FROM shelf WHERE id BETWEEN 1 AND 3;

EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF) SELECT count(*) FROM shelf;
EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF) SELECT sum(qty) FROM shelf;
```

第一条查询得到 3。第二条得到 `2、14、1`，表示两个商品有库存记录，合计 14 件，还有一个商品的库存未知。

查看本库的执行计划时，`batchMode=visibleCount` 表示只统计可见行。`batchMode=fixedFields` 表示按页检查空值或读取定长整数。[`batchMode=textFields`](#text-batch-20261228) 表示聚合还可以直接取用文本。`heapBatches` 是至少有一行可见的批次数，包括后来被筛选条件排除的行所在的批次。它不表示磁盘读取次数。

这项优化适用于可以直接读取普通表的部分无分组查询。启用行级安全策略、分区或使用其他索引读取方式时，查询可以走其他执行路径。统计仍要判断每个版本对当前事务是否可见。

[计时和复测步骤](performance-report-2026-10-30.md#heap-batches-20261224) · [事务与重启验证](test-report.md#heap-batches-20261224)

<a id="sort-stats-20261224"></a>

## 按时间分页查询

```sql
CREATE TABLE events (id integer PRIMARY KEY, happened_at timestamp(6), note text);
INSERT INTO events VALUES (1, '2026-12-24 12:00:00.000001', '打开'),
                          (2, '2026-12-24 12:00:00.000001', '保存'),
                          (3, '2026-12-24 12:00:01', '关闭');
ANALYZE events;
SELECT id, note FROM events
ORDER BY happened_at DESC, id DESC LIMIT 2 OFFSET 1;
```

跳过最新的一条记录后，依次返回 2、1。两个时间相同的事件用唯一的 `id` 决定顺序。
需要排序并写临时文件时，每批只需保留排在前 `LIMIT + OFFSET` 的候选行。较大的偏移量仍可能增加内存和磁盘开销。
`ANALYZE` 统计微秒精度的时间列时会复用转换后的值，不改变存储精度或查询结果。

[查看测试与限制](test-report.md#regression-20261224)

## numeric 对数（2026-11-08）

`ln`、`log` 和 `log10` 的 numeric 路径使用十进制计算；例如高精度数值可用于查询和 DEFAULT。Numeric 的有效精度和 scale 仍各限 1000 位，部分 PostgreSQL 可表示的结果会返回 `22003`；错误诊断字段与 PostgreSQL 尚不完全一致。[测试范围和限制](test-report.md#numeric-log-decimal-20261108)；[性能测量](performance-report-2026-10-30.md#numeric-log-cost-20261108)。

<!-- CURRENT_ORDINARY_PROJECT_BITMAP_20261106 -->

## 当前行NULL位图复用与按需求捕获（2026-11-06，P30-C2）

普通物理表的直接投影现在按选中列需求，复用当前行已有的完整NULL位图；局部作用域在正常或异常退出时恢复，只选非空物理列时不再复制。既有值提取、虚拟列求值顺序、TOAST处理、文件身份校验函数和暂停范围保持。

正常CMake C++17/O2的最终C2，在固定/单BYTEA/多LOB三类直接完整查询中，墙钟中位数对前后两次旧版降低约9%–32%，服务器CPU降低约11%–35%；这是本机各三样本的有限结果。主键投影负控仍有回退，固定表服务器CPU为+26.19%/+25.84%，单BYTEA主键查询墙钟为+8.03%/+3.65%。跳过多余复制没有消除这些回退，其根因未证，不能据此归因频率、负载或噪声，也不能称全库提速。

原273项仍为22 complete/166 partial/70 unverified/15 deferred_by_user，`IDX-07`保持`unverified`且`evidence=[]`。完整PG参考58/58；三代产品均完成全58目标与4冷控制，目标各53/58，另4冷锚控制仍失败。原9项目录/普通错误帧差异完整保留、没有改为PASS或新增暂缓。仅新增1个正式CPP回归；whole58 known-gap协议草稿未运行、未登记。Goal active，默认程序未替换，无服务重启、分支切换或推送。

完整原始分布、既有差异、许可和验收边界见[本批性能报告](performance-report-2026-10-30.md#ordinary-project-bitmap-20261106)与可逆压缩证据（可选本地文件 `benchmarks/ordinary-project-bitmap-20261106.json.gz`）。以下P29及更早内容为对应代别的历史记录。

<!-- CURRENT_MULTILOB_20261106 -->

## 多个大字段存储与真实命令结果（2026-11-06，P29-C2）

原七列建表同时含两个 BYTEA 和两个 TEXT 时，类型逻辑上限之和会超过堆头的 uint32 字段。现在仅对 format 2 中这种确实含变长列且最小实际元组可装页的溢出定义，将堆头名义宽度记为 0；可表示的旧宽度、列上限、实际变长元组和 TOAST 格式保持。UNLOGGED 初始化分叉在原有维护入口校验自身宽度，不匹配时重建。执行结果另显式标记无 RETURNING 的计数命令，普通 WITH DML 也据实际执行结果发送命令帧。

原19项定义/排序规则诊断在C1及C2均完整通过：每代父进程2154项检查，两个工作进程合计604项（452+152）。原失败发生在旧七列建表前置阶段，不能把它写成19项全已执行。另C1/旧P28C4双代12工作进程共2662项检查、6组真实冷重启RID对照全过；C2正式物理生命周期用例为10工作进程2483项、父进程17809项，覆盖真实大值/NULL/RID、备份恢复、分区、UNLOGGED及维护路径。以上是不同固定夹具和进程角色，不能相加冒充全仓测试数。

固定SimpleQuery文本格式0的37+3条、七列全值/NULL/十六进制BYTEA/列描述七项/命令与Ready检查，PG18.6首次40/40，C1为38/40，C2为40/40；C2自包含正式协议用例另一次同40控制也通过。C1保留的两项是DELETE多发空RowDescription帧，行值/NULL/状态/命令原本正确。C2按真实DML命令角色修正该帧形状，并保留SELECT/RETURNING结果形状；没有靠搜索字符串中的RETURNING判断。PG与本地分别读取真实关系OID进行来源锚定，不要求两个数据库的原始OID或整段原始协议字节相同。

原constraint154协议回归在C2完整通过。独立结果形状mini21参考PG21/21，C1为13/21，C2为19/21，仍保留两个普通缺口：零列一行SELECT缺少一个零列DataRow；零列表RETURNING *的错误代码实际42P01而PG为42601。它们未被改为PASS。

两个产品专属普通WAL角色共实际12条动作：COMMIT确认后强杀与未提交UPDATE确认后强杀，各自退出为预期-9，随后正常Main首先打开同一目录完成恢复并正常退出0；没有由原生读取器抢先恢复，也没有PG崩溃参考。后续在4份正常关闭后的独立副本上运行真实公共HeapScanCursor，34行/238单元/44个NULL和全部真实RID身份检查通过，四观察者均正常0且PID/进程组消失。初始到冷开共同键1..7不变，未提交角色全部8个旧键恢复，提交角色7个未修改旧键保持，实际修改键3及新键使用真实唯一RID。原WAL回执不回写；独立sidecar补充可见性证据，绝不把LP_NORMAL或虚构SQL ctid当可见行。

正常 CMake C++17/O2 固定成本对照已完整执行：旧版—C2—同一旧版各三轮，固定表及单 BYTEA 表各256行，另有C2专属多LOB表128行。168句实际计时、546个响应、24个正常Main及42个只读副本观察者均完成；全值/NULL/来源/冷开与真实RID验证通过。结果不支持本批普遍提速：16个可比操作中，墙钟与服务端CPU各为1项低于两旧、12项高于两旧、3项介于两旧；固定表查询在原双表流程中服务端CPU中位数15.667→30.044→18.536ms，C2增加91.76%/62.08%。全部变慢项、原三样本、长尾及漂移保留。DELETE旧版还多一个空T帧，不能当完全相同协议工作量；新多LOB因旧版建表失败，仅描述新版成本，不计算提速比。

后续固定CPU8的单表、三代正常构建窄诊断另有12次目标观测与24个正常Main；C2查询墙钟中位数22.086ms，对两旧24.181/26.336ms，服务端CPU14.326ms，对两旧15.406/16.605ms；C2相对C1的CPU中位数仍增加4.40%。这个更窄条件未重现原流程的大幅差异，但不能冲销原负向结果、归因于CPU亲和性或证明稳定收益，回退原因仍未确认。四角色用户态CPU采样的512次完整查询均通过，显示共同热点在逐列NULL检查及文件身份核验；采样计时没有混入正常性能表。

最终验证对象是候选C2（SHA `b53f853b356e9c8cf1e8fedf9832201d9bf705cf81d817b35314b4660e334594`），默认安装程序未替换，未推送或切换分支。原53.45MiB性能JSON当前保留为5.70MiB gzip，未压缩基准文件已被Git忽略；本批完整证据同样采用可逐字节还原的gzip归档。只对核验可恢复的生成副本安排清理，Git历史不重写。性能目标继续，不能把功能修复称为全库优化完成。

这是有限的 partial 进展，Goal active。原 273 项状态保持 22 complete/166 partial/70 unverified/15 deferred_by_user；`IDX-07` 仍为 `unverified`、`evidence=[]`。零列行集、零列表和原 TOAST 损坏夹具的普通缺口仍保留，用户暂缓边界保持。本批不证明完整 PostgreSQL 数据类型上限、文件格式、WAL 或协议等价。

完整定义、首轮失败与测试边界见[本批报告](performance-report-2026-10-30.md#multilob-storage-20261106)和可逆压缩证据（可选本地文件 `benchmarks/multilob-storage-20261106.json.gz`）。下方 P28 及更早段落是对应代别的历史记录。

<!-- CURRENT_CONSTRAINT_VALIDATION_20261106 -->

## CHECK/FK NOT VALID 与真实历史验证（2026-11-06，P28-C4）

`ADD CONSTRAINT ... NOT VALID` 仍在真实元数据锁下绑定 CHECK/FK 定义，只跳历史行验证；后续写入仍由原真实约束执行链检查。`VALIDATE CONSTRAINT` 对未验证的 CHECK/FK 扫描真实可见历史行，仅在成功后发布 validated 标记；失败保留定义和未验证状态，已验证约束不重复求值。真实 SQL NULL 与非 NULL 空字符串分别处理。CHECK 的 volatile 函数不因 volatility 标记被一律禁止；定义绑定不执行用户函数，实际验证仍按到达的行求值。

正常候选 C4 为 CMake C++17/O2，程序 SHA256 `5cd5fd9e15f72257d13f2622e180d643e5cc93fffe8a128cbf8e820f64caf539`；before 为 P27-C2 `dd5d9b85…`。原生父测试 4,896 checks/0 failures（含文件快照断言），其中真实 lifecycle worker 779/cold worker 158；两 worker 正常退出，捕获两份当时文件映像，不能将这些层级的计数相加。真实目标 PageAllocator fetch 38 个观测中 18 个为零、20 个为非零 fetch，另有真实读取正对照证明 hook 确实生效；这只说明历史验证访问路径，不代表整句无 I/O。原协议 142 主流程+12 冷控制共154条全部匹配 SQLSTATE、完整值/NULL、真实本地 relation OID 的 T7、tag 和 Ready；58份参数快照、5项保留标志检查通过。修改前同源用例实际83条（56匹配/27差异）及71条 NOTRUN；C3全部154条中有4处不匹配，原失败保留，C4修复后原断言未放宽。独立 append10 全10条通过：已经 validated 的带 nextval CHECK 不再求值，PK/UNIQUE VALIDATE为42809、缺失名42704。新增真实 PostgreSQL18.6 mini20 全20条符合首预测；产品对应19条+6条冷控制全25条、13项真实 `.params` 检查通过，ASCII collation 只比较大小写语义角色，PG使用真实 ICU、本地使用 nocase，不声称 provider/OID/Unicode 等价。mini19 v1接收器在启动前缺少 Path import：0SQL/0owner，原首错误保留后仅修接收器，不称产品重试或产品失败。原159参考的3个预期行快照错误及 reserved RESET 首预测错误都保留，后续 oracle 仅从已记录 PG 离线更正。完整原始帧不是逐字节 PG 等价：mini19主流程12组 raw 相同、7组不同（错误文本字段或真实本地 OID），不抹掉差异。

普通 ADD CHECK/FK 与同样有效数据的旧实现可比较所需验证成本。NOT VALID 可描述去掉不需要的历史扫描，但旧版多做扫描，不能称同扫描工作量提速；旧 VALIDATE 仅改标记，其耗时不是正确验证的性能基线。整个普通 ALTER TABLE 仍有 DDL 物理回滚快照、文件复制/摘要/同步成本，目标 PA fetch=0 不表示整句 O(1)、无堆文件读取或无 I/O。

固定0/128/1024行×三轮before-first/candidate/before-return，27个独立主流程+27次同数据冷重启均正常0；216个ADD/VALIDATE计时点、3024份响应、2384640个完整单元格（157950个NULL）、18360份物理文件映像（其中2700份堆映像）全部独立核对。1,024行时，CHECK NOT VALID wall中位数对前/后旧版分别−63.939%/−61.677%、server CPU −71.962%/−72.695%；FK NOT VALID wall −40.047%/−39.400%、CPU −15.482%/−13.469%，这两项是消除旧版多做的历史扫描。普通ADD CHECK wall −18.399%/−14.808%，CPU +0.124%/−4.360%；普通ADD FK wall −38.575%/−35.423%，CPU −4.131%/−0.022%。补上真实历史检查的CHECK VALIDATE wall +52.762%/+43.290%、CPU +260.317%/+251.282%，属于新增正确性工作成本，不能与旧假验证比较成等价速度。

负结果也保留：空表普通ADD CHECK CPU +29.920%/+35.993%；1,024行已验证FK重复VALIDATE wall对首/返旧版为−36.791%/+51.673%。全样本最长单点17.977415s，旧版wall中位数往返漂移−58.325%～+60.792%，server CPU漂移−28.186%～+4.689%。完整72行metric统计含各角色raw3/min/p50/max、双基准差值与旧版漂移，没有剔除负值/长尾，没有稳定倍数、因果结论或PG速度等价声明。计时是普通socket请求至Ready，包含DDL物理快照成本；process CPU与proc快照非原子、含所有服务线程，不是独占算子成本。

本批四个生产文件、两份新增回归、原登记入口和既有文档在 master 做本地版本管理，使用 `Palpitate-xus <palpitate.xus@outlook.com>`。正常验收程序独立冻结，根目录运行程序仍为 `425165af…`。原始证据只以完整可逆 gzip 入库；53.45MB 的旧 analyze/reindex JSON 已由约5.7MiB gzip替换，旧提交历史未重写。恢复步骤和逐流SHA保存在归档内，构建目录中的原始文件不再直接进入Git。

本批为有限普通约束生命周期的 partial 进展，Goal active。原 273 项状态保持（22 complete/166 partial/70 unverified/15 deferred_by_user）；`IDX-07` 仍是 `unverified`、`evidence=[]`。本批 GiST 页树资料只是未实现研究，不能将 P27 的 batch partial 记录当作 IDX-07 已部分验证。原用户暂缓边界保持。

完整代别、首轮失败、普通成本全表与范围见[本批报告](performance-report-2026-10-30.md#constraint-validation-20261106)和压缩原始证据（可选本地文件 `benchmarks/constraint-validation-20261106.json.gz`）。下方 P27 及更早段落保持历史口径。

<!-- CURRENT_GIST_PROBE_READER_20261106 -->

## GiST 读取开销与空文件回退（2026-11-06，P27-C2）

公开GiST接口和有限端点角色不变。小型V2/V3文件先完整捕获并检查CRC，再按长度借用键字节；借用仅在本次读取内有效。所有范围、RID、条目数和尾部必须合法，晚期失败不会发布早先候选。大于1MiB的文件及非空文本旧格式继续走原路径。V2仍不自动获得V3的空键覆盖保证。

零字节文件缺少有效覆盖证明，会回到原可见堆；截断头和坏CRC同样回退。恢复原V3后索引路径可再次使用。它与全NULL表的正规24字节V3零记录文件不同：后者非空等值查询可得到真实索引空结果，IS NULL仍返回全部真实NULL行。既有MVCC、dirty、文件归属、SSI和完整SQL谓词检查继续保留。

计数器观测显示分配次数下降而累计请求字节增加，不能据此预测所有SQL或RSS。正常程序的完整正负结果见[本轮报告](performance-report-2026-10-30.md#gist-probe-reader-20261106)。本地仍为flat sidecar；下方P26及更早内容为历史记录，原暂缓范围不扩大。

<!-- CURRENT_GIST_EMPTY_BOUNDS_20261106 -->

## GiST 空字符串、边界与 LIKE 检索（2026-11-06，P26-C4）

当前物理heap格式的存储列构建/REINDEX会写GiST V3，覆盖真实非NULL空字符串；NULL仍由真实位图区分。V2编码本来允许零长度，缺陷在旧producer省略空键，V3标记新的覆盖保证。旧V2/文本文件继续严格读取；无法证明覆盖、CRC、文件归属或可见性时交回原堆来源。有限空端点、缺失端点、严格/非严格边界和字面DEL分别表示；最终完整谓词、MVCC、NULL及TOAST仍检查。

公开的新GiSTBounds以optional表示端点是否存在，GiSTBound保存value与inclusive；present空字符串是有限值。tryGiSTSearchOverlap/ContainedBy只返回有证明的候选或nullopt，nullopt由原查询来源回堆；它们不会暗中扫用户堆。旧字符串版giSTSearchOverlap/ContainedBy继续保留空串/DEL的历史哨兵约定。不要把旧接口当作SQL有限空串/DEL查询接口。

LIKE必要字节前缀使用单独的tryGiSTSearchLikePrefix，保留原pattern/escape角色；默认locale下不把字节前缀的权限推广到SQL标量比较。无有效Unicode上界时保留无上界，避免DEL哨兵截断。普通EXPLAIN的>=空串不再独立触发全宽索引遍历；JSON usedIndex仅在真实索引候选读取成功时为true。

V3只表示本项目物理producer的覆盖保证，不表示通用文件归属或PG文件兼容；旧文件不凭解码成功自动升级覆盖保证。查询遇下划线命名歧义、旧快照、自身写入、serializable或文件失效时仍读取原可见堆。

本地GiST仍是flat sidecar，每次候选检索完整校验文件，并非PG的分页GiST树、opclass/KNN/WAL/concurrent全功能。虚拟键仍保留旧覆盖来源；native-only丢失定义、虚拟Bloom NEW NULL、既有missing-memory协议失败及其不完整旧版配对仍开放。下划线文件名歧义现在安全回堆，物理文件命名/关系身份布局仍需后续改造。原用户暂缓范围保持，Goal active；本批为partial。

详见[本轮报告](performance-report-2026-10-30.md#gist-empty-bounds-20261106)。以下 P25 及更早段落均保留当时的实现、计数和未完事项；本轮状态以本节为准。


<!-- CURRENT_REINDEX_ACCESS_METHODS_20261106 -->

## 普通访问方法 REINDEX 与空文本生命周期（2026-11-06）

本批补入普通 `REINDEX TABLE` 的 B-tree/Hash/Bloom/FTI/GIN/GiST/SPGiST/BRIN 重建、物理 Bloom NULL/空文本维护与 UPPER/LOWER 表达式索引 SQL 桥接。有效旧头的 BRIN `pages_per_range` 与 Bloom `k` 保留；`m` 随真实新键集按既有 loader 默认128 bitsPerEntry重算。旧头损坏/缺失时回退宽64/k7。默认程序仍为 `425165…`，没有服务重启或默认升级。

当前统计：2378 测试文件（原2375字节不变加2 CPP及1协议），顶层CPP1115（含链接桩）、总CPP1120/其中子目录5；登记680个driver/660个独立E2E。源248/头177，754 Markdown、725保护记录；24份旧gzip逐字保持，归档总计25份。原273项22/166/70/15及275条历史保持，仅新增partial第276条。

GiST 空文本编码、native-only 丢失定义、虚拟 Bloom NEW NULL 和上述失败均保留普通未完；不关闭原273项。

完整代别、首轮失败、工作量差异与全部成本表见[本批报告](performance-report-2026-10-30.md#普通访问方法-reindex-与空文本生命周期2026-11-06)。以下P24及更早段落保留当时历史，不把旧数字当作当前统计。

下方 P24 及更早段落为历史记录。


<!-- CURRENT_BRIN_OPERATOR_CONSISTENCY_20261106 -->

最新P24-C2将普通BRIN摘要比较改为运算符专用路径；仍校验min<=max、所有文件/CRC/identity/dirty/snapshot fences与完整heap Filter复核，NULL flags不新增求值，legacy timestamp原路径保留。实际功能门禁及全部首次结果、固定9进程的完整维护/查询wall、CPU、长尾、负数与漂移见[性能报告](performance-report-2026-10-30.md)和压缩证据（可选本地文件 `benchmarks/brin-operator-pruning-20261106.json.gz`）；不称完整PG BRIN、所有SQL提速或因果已隔离。性能外层runner因label覆盖退出1、九backend正常0，二者分开记录；原source/plan/complete=false回执保留，后续仅离线finalize，不重采样、不当产品故障。默认425保持，partial、Goal active。旧2374测试逐字不变+1 native=2375；679/659 roster、源248/头177、顶层CPP1113/全部1118、754MD/725保护记录保持，历史275，旧23gzip保持+新24。下方P23及更早段落为历史记录。


<!-- CURRENT_BRIN_MAINTENANCE_OPTIONS_20261106 -->

最新P23-C1修复BRIN在VACUUM FULL、加列、删列和TRUNCATE/reset重建时丢失pages_per_range：健康V3配置在重建前保存，宽度1和SQL默认128均保持；缺失/旧格式/损坏仍沿用64回退。生产只改TableManage.cpp四处捕获/四次传参。新协议42命令/12镜像/4路径检查、25相关原生、6专项协议、3自动统计均正常0；PG18.6共享35SQL/19,327字段、11真实metapage一致；恢复7worker/2477检查。

固定9个正常socket进程测量完整VACUUM FULL及其后7类查询，所有wall/CPU、尾部、控制项和负数见[性能报告](performance-report-2026-10-30.md)及压缩证据（可选本地文件 `benchmarks/brin-maintenance-options-20261106.json.gz`）。该修复保留用户配置，不代表所有操作均提速；REINDEX仅Btree、完整PG BRIN AM/增量维护/WAL、规划重复验证开销、Bloom/GiST非NULL空文本覆盖和P22数组ROLLBACK间歇超时仍开放。前批密集CPU回测+6.64%负面记录保持。本批partial、Goal active。源248/头177，2373旧测试字节不变+1=2374，679注册/659独立E2E；原273item状态不变、历史274；754MD/725保护记录/22旧gzip保持。下方P22及更早段落为历史记录。

用法：`CREATE INDEX events_n_brin ON events USING brin(n) WITH (pages_per_range=1);`；后续普通VACUUM FULL、加/删其他列及TRUNCATE保持有效V3中的宽度。更小范围会增加摘要数量，是否剪枝仍由实际计划和成本决定。


<!-- CURRENT_BRIN_TYPED_SCAN_20261105 -->

最新 P22-C10 修复 BRIN 数值边界/NULL 状态并接入真实候选页扫描，支持普通 SQL/绑定后五类比较和 NULL 谓词、反向常量及 pages_per_range。23页 extent 的原生候选 cursor 实际只 fetch1页；完整谓词仍复核。格式组件 O2/ASan各5588、新原生1834、新协议101命令/25路径断言、真实PG18.6共享73SQL/10490字段及7恢复worker/2477检查通过。有限81原生80正常0+1父代TOAST中止；旧32协议29正常0+3父代相同失败，全部保留。

固定9个正常socket进程、4096×4、七类查询，服务器CPU减少（首轮／同旧回测）：高端窄范围 41.19%／42.36%；低端窄范围 48.68%／49.29%；非主键等值 25.78%／20.13%；不存在的范围 94.22%／94.12%；密集范围控制 -7.44%／-6.64%；主键控制 30.31%／28.42%；无对应索引列控制 7.79%／4.38%。所有wall/CPU/控制负数、原始帧和尾部见[性能报告](performance-report-2026-10-30.md)与压缩证据（可选本地文件 `benchmarks/brin-typed-scan-20261105.json.gz`）。新BRIN文件V3，旧1/2只作兼容读取/安全回堆，旧二进制不能读取V3；当前物理heap2保持，暂缓format2仍指wire/output，NetworkServer.cpp未改。REINDEX尚仅Btree、部分重写配置保存、PG opclass/revmap/增量维护/WAL/concurrent、SSI及特殊类型/来源路径等仍开放，不声称全部数据库操作或PG性能等价。本批partial，Goal active。源248/头177、测试2373，678注册/658独立E2E；原273对象状态不变、历史273，754MD/725保护记录和21旧gzip保持。下方P21及更早段落为历史记录。

用法：`CREATE INDEX events_seq_brin ON events USING brin(seq) WITH (pages_per_range=64);`，seq 为已有表的内置标量列；聚簇范围越小，摘要更细，是否选择 BRIN 仍由实际候选页成本决定。autosummarize、完整 opclass 和特殊比较继续见报告中的开放项。


<!-- CURRENT_INDEX_BUILD_NULL_OWNER_20261105 -->

最新 P21-C1 让索引构建/REINDEX 复用当前行物理 NULL 位图，并修复 BRIN 将真实 SQL 全 NULL 整数摘要写成 `[0,0]` 的问题；空字符串范围保留。新原生13366检查、新协议40命令、真实PG18.6共享35命令/2250字段及7恢复worker/2477检查通过。有限相关79原生78正常0+1父代相同TOAST中止；旧32协议29正常0+3父代相同失败，全部保留。

正常2048行维护9进程、368640字段核对；相对同旧回测CPU中位数减少：Btree 19.30%，复合 19.02%，写事务 45.10%，回滚 47.67%；BRIN -154.76%（退步）。wall波动大且多项变慢，另9进程完整socket查询控制也没有一致提升，详见[性能报告](performance-report-2026-10-30.md)与压缩证据（可选本地文件 `benchmarks/index-build-scan-owner-20261105.json.gz`）。BRIN数值排序及SQL执行算子等仍为普通开放缺口，本批partial，Goal active。当前物理heap版本2保持；暂缓format2指协议/输出所有权。源248/头177、测试2370，677注册/657独立E2E；原273状态不变、历史272，754MD/725保护记录与20旧gzip保持。下方P20及更早段落为历史记录。


<!-- CURRENT_INDEX_CRC32C_20261105 -->

最新P20-C2为共享索引CRC32C加入通用查表和受CPU能力保护的SSE4.2路径，保留完整校验、所有文件字节与C++17基本构建要求。组件44392检查及ASan/UBSan、无SSE4.2模拟35520检查通过；12真实存储worker/3840字段与六类索引旧新双向读写、重建文件逐字节一致。最终68原生67正常0及1项父代相同TOAST中止、旧32协议29正常0及3项父代相同失败全部保留。9正常socket进程wall中位数减少（首轮／回测）：热点前缀 18.62%／-0.48%；热点等值 3.68%／0.90%；低频前缀 11.82%／14.98%；低频等值 -12.80%／-22.17%；不存在等值 6.78%／0.48%；主键控制 -1.07%／-6.83%；控制差异不作因果归因。源248/头177、测试2368，676注册/656独立E2E；原273状态不变、历史271，754MD/725保护记录与19旧gzip保持。Goal active；下方P19及更早段落为历史记录。详见[性能报告](performance-report-2026-10-30.md)。


<!-- CURRENT_GIST_READ_OWNER_20261105 -->

最新P19-C3修正普通当前读事务被GiST误判为重叠写者的问题，并复用可见元组NULL位图。专项1214检查、新39协议、PG18.6共享37命令/1287字段对照通过；候选检索阶段目标堆页fetch由旧版2021降至0，返回行仍正常回表校验。历史/重叠/自身写入/缺失损坏/空文本范围及SERIALIZABLE保留堆后备。旧60原生59正常0和1项父代相同TOAST中止、旧32协议29正常0和3项父代相同严格失败全部保留。9正常socket进程wall中位数减少（首轮／回测）：热点前缀 2.54%／3.42%；热点等值 -0.42%／-1.44%；低频前缀 56.62%／52.19%；低频等值 -12.42%／-10.29%；不存在等值 2.15%／1.44%；主键控制 -6.09%／-3.54%，负数与控制波动也报告。旧GiSTScan/idx_scan只代表算子，不能单独证明底层物理索引访问；下方旧章节按此限制理解。源248/头177、测试2367，676注册/656独立E2E；原273状态不变，历史270，754MD/725保护记录保持，18旧gzip保留并新增1。仍partial，Goal active；详见[性能报告](performance-report-2026-10-30.md)。


<!-- CURRENT_TYPED_PLANNER_STATISTICS_20261105 -->

最新批次 P18-C6 将普通等值与二进制文本 LIKE 扫描成本接入拥有真实身份的 typed ANALYZE 统计，并修正事务内显式分析的两份统计文件回滚。新65条协议/15次扫描、原LIKE123/27、最终原生专项及cold exec、组件O2/ASan/UBSan、7个恢复worker和真实PG18.6共享33命令/6732字段对照通过；相关旧协议29通过、3项父代完全相同严格失败，首次自动数组/range回滚超时及后续原deadline固定旧/新/旧六次通过均保留。完整socket性能中位数减少（首轮／回测）：热点前缀 73.72%／73.25%；热点等值 51.25%／15.72%；低频前缀 58.53%／-8.58%；低频等值 44.30%／38.10%；不存在等值 24.66%／24.31%；主键控制 30.77%／29.00%，负数也保留，只代表该负载。原273与22/166/70/15状态保持，历史269，测试2365，源248/头177，675注册/655独立E2E，754MD/725保护记录、17旧压缩包保持。仍是partial，Goal active；事务内ANALYZE需要临时数据库物理备份，旧统计格式、未转换消费者和用户暂缓模块未整体完成。详见[性能报告](performance-report-2026-10-30.md)与压缩原始证据。


<!-- CURRENT_LITERAL_LIKE_SCAN_20261105 -->

## LIKE前缀的真实索引读取与密集前缀成本（2026-11-05，P17-C6）

普通无参数SELECT中的TEXT/VARCHAR字面量LIKE现在可实际使用已有GiST侧索引。已绑定AST提供真实关系/列身份；前缀范围只筛选候选，原类型化LIKE、AND剩余条件和NULL语义继续复查。转义百分号/下划线、多字节ESCAPE、UTF8上界以及打开前删除索引均有回归。可用ANALYZE的MCV与完整覆盖直方图桶识别密集前缀，按真实表extent和成本参数保留堆扫描；未知探测至少计1行成本。

同一4096行×3列、父代／最终C6／同一父代回测各3进程交错运行；wall中位数变化（正数为减少，相对首轮／回测）：热点前缀（3200行）6.88%／-3.83%；低频前缀（1行）68.01%／67.77%；不存在前缀（0行）69.40%／68.72%；显式ESCAPE前缀（1行）71.84%／71.06%。仅代表本负载；C3热点超过3倍耗时的失败尝试完整保留。

最终C6通过新原生310检查、原13068与独立冷读105检查、37个相关原生入口；纯前缀组件O2和ASan/UBSan各72567检查，启用泄漏检测。新123条协议命令含27次实际扫描断言；32个相关旧协议入口29正常0、3项严格失败与父代完整观察相同。真实PG18.6以两个会话重放共享65条SQL，935个完整字段/NULL/OID逐项相同，3个EXPLAIN ANALYZE实际行数相同；未比较PG的AM路径、成本或速度。

使用已有CREATE INDEX ... USING gist(column)与ANALYZE table_name后查询LIKE字面量；用pg_catalog.pg_stat_tables真实seq/idx增量检查执行。SET random_page_cost影响成本选择；密集前缀保留堆扫描是正常行为。参数、动态模式和其他未支持声明保留既有路径。

详见[性能报告](performance-report-2026-10-30.md)与压缩原始证据（可选本地文件 `benchmarks/like-prefix-scan-20261105.json.gz`）。本批仍为partial，Goal active。


<!-- CURRENT_ORDINARY_QUERY_PROFILE_20261105 -->

## 普通查询的规划元数据与解析开销（2026-11-05，P16-C2）

本批在一次普通查询规划内复用关系schema，并按需各读取一次B-tree/Hash/Bloom/GiST列清单；主键与不可能使用位图/GiST的条件省去无用发现。普通表达式先排除不可能的类型常量前缀，避免对数字、表达式分隔符前的列名做推测类型解析及异常处理。真正的限定/引号/修饰/复合类型常量与显式CAST仍使用原声明语法。

交错的8倍调用补测，父代／最终C2／同一父代回测各3进程；wall中位数变化（正数为减少，相对首轮／回测）为：热点等值（3200行）12.15%／-1.12%；低频等值（1行）15.17%／18.32%；不存在等值（0行）17.94%／14.60%；主键等值（1行）25.52%／19.68%。全部短时及补测的正负结果保留，不能推广为全部操作或PG速度。

最终C2通过原生13068与独立冷读105检查、32个规划/存储入口和14个语法入口；另2个冷目录原生入口保留父代完全相同的严格失败。新65条协议命令含10个实际扫描断言，原有73条等值协议通过；另30个相关旧协议入口27通过、3个严格失败与父代完整观察相同。实际PG18.6的共享25条SQL仍为7331/7331逻辑单元格、9/9行估计一致，8/9路径相同；不是完整兼容验收。

每条新查询重新取得schema/索引信息；正常DDL后继续发出查询即可，无需手动清理规划元数据缓存。使用pg_catalog.pg_stat_tables实际seq/idx差值检查执行路径。常规声明/类型常量用法保持，性能不等于C++标准升级收益。

详见[性能报告](performance-report-2026-10-30.md)与压缩原始证据（可选本地文件 `benchmarks/ordinary-query-profile-20261105.json.gz`）。本批是普通读取partial进展，Goal active。


<!-- CURRENT_EQUALITY_SCAN_COST_20261105 -->

## 普通等值查询的实际扫描选择与完整网络成本（2026-11-05，P15-C7）

本批让普通原生标量堆表查询实际消费基于ANALYZE频率的扫描选择：热点等值可选顺序扫描，低频等值和主键保留索引路径。此前只修改规划器时，无ORDER BY的普通查询仍绕开物理计划；现在结构化输出已接通，并修复无可用索引OR的显示文本合并，以保留重复行、NULL、空串和换行。B-tree、位图AND/OR与GiST在探测前取得语句快照，并在快照不适合当前索引或探测期间提交边界改变时读取完整可见堆候选，再做原条件检查。

这是普通读取的partial进展，使用现有原生 `.stats` 中的MCV/计数；尚未让优化器全面消费新的typed `.analyzed_statistics` 槽。普通EXPLAIN的文本缓存键现包含精确的实时成本设置；没有修改已暂缓的retained/custom/generic规划、参数、portal/format2或mutation/provider生命周期。当前私有普通后端P15-C7 SHA256为 `3ff5f16a9cc3a223d6618db87d8a5bbe85240dfd4c08cfdceafeb6ba49c03d3a`。默认根程序425与既有服务保持；Goal active，PostgreSQL整体功能仍partial。
同一4096行×3列、同一真实SQL与完整网络返回，父代／最终C7／同一父代回测各3进程，固定9个完成测量的进程，不重试计时查询；另两次在基线装载/启动阶段失败、没有计时样本，完整保留。wall中位数相对首轮父代／回测的变化（正值为减少、负值为增加）：热点等值（3200行）12.51%／2.45%；低频等值（1行）-5.57%／-5.47%；不存在等值（0行）77.31%／77.36%；主键等值（1行）-11.11%／9.44%。正负变化均如实保留；仅代表这四个普通读取负载，不能推广为全部操作、通用吞吐或PG速度。

新原生13068检查与独立冷读105检查通过，纯频率组件O2及ASan/UBSan各17检查（启用泄漏检测）。24个相关原生入口实际正常0，含完整7worker恢复1974检查和14份子进程完整输出；这些入口实际链接最终C7的61个核心对象。新73条普通协议命令正常0，验证实际扫描计数、全部行值/NULL及旧快照；26个旧协议入口中23正常0，另3保留与父代一致的严格失败，未称全套通过。真实PG18.6对共享25条命令的7331个逻辑单元格全部逐字相同，9个EXPLAIN行数相同，8个扫描选择相同、1处成本边界扫描选择不同。

已测用法：先建立实际单列B-tree并执行`ANALYZE table_name;`，再查询等值；普通无ORDER BY查询使用已选路径。`SET random_page_cost`与`SET seq_page_cost`影响普通扫描选择及EXPLAIN显示；用`pg_catalog.pg_stat_tables`的实际seq/idx计数验证执行，不能只看EXPLAIN。统计缺失时保留原选择，并非所有索引或类型均完成PG成本模型。

原始测量、失败与独立复核见压缩机器归档（可选本地文件 `benchmarks/equality-scan-cost-20261105.json.gz`）和[性能报告](performance-report-2026-10-30.md)。


<!-- CURRENT_PG_STATS_SOURCE_20261105 -->

## pg_stats 完整基础查询与读取成本（2026-11-05，P14-C6）

本批接通实际 `pg_catalog.pg_stats` 的17列基础SQL查询、参数为零的纯Describe、文本/二进制/混合结果格式，以及实际 owning anyarray 输出；支持已测的过滤、投影、排序、LIMIT、别名、CTE和JOIN。每次查询只读取当前数据库的真实统计与目录，重用本次查询内的关系/属性索引和每关系一次的物理模式校验，减少逐列重复扫描、模式复制和文件散列。

本节更新下方P13当时“17列SQL尚未接通”的结论；下方历史批次保留当时事实，当前状态以本节为准。当前私有普通后端P14-C6为 `9362b02aba17d45038702211ba42a6a1d797ef3580d97edb8ffabce80e0f63b6`。默认根程序425和既有服务未切换，Goal保持active；整体PostgreSQL功能仍为partial。
同功能未索引C2／最终C6／同一C2回测各3进程，每进程先1次不计时完整查询，再计时3次完整17列SQL查询API。16张表×30列×32行，实际512行/15360存储单元格/1696个NULL；每次查询返回480行×17列。wall中位数384.334／245.178／379.841ms，降低36.21%／35.45%；process CPU中位数392.205／254.151／387.508ms，降低35.20%／34.41%。这是该负载的完整原生SQL API对照，不是任意查询、网络端到端、已发布父代或PostgreSQL速度对照。所有9个样本及长尾保留。

新原生109检查与独立冷读90检查、投影组件O2和ASan/UBSan各548检查通过；34个相关原生入口全部正常0，包含完整7worker恢复1974检查及14份完整子进程输出。普通后端新协议26条SQL及旧标量25/数组19/范围19条自动统计协议通过。真实PG18.6同26条协议命令991个字段值：938逐字相同、53处严格差异保留；17列二进制153项中145相同、8处为实际存储宽度差异，六种范围的24个直接二进制值全部相同。另510个有限float4输入的文本和二进制身份均与PG一致。没有全库SAN或整体PG等价结论。

已测用法：`ANALYZE table_name;` 后执行 `SELECT * FROM pg_catalog.pg_stats WHERE tablename='table_name' ORDER BY attname;`，也可只选择attname/null_frac/n_distinct等列。新建空库立即有真实17列描述符；旧库缺失声明需由实际可变初始化拥有者发布，冷SELECT不会创建系统目录。

原始测量、失败及逐字复核见压缩机器归档（可选本地文件 `benchmarks/pg-stats-source-20261105.json.gz`）与[性能报告](performance-report-2026-10-30.md)。


<!-- CURRENT_ANALYZED_RANGE_COLLECTOR_20261105 -->

## 范围统计采集与完整 ANALYZE 成本（2026-11-05，P13-C2）

本批新增六种内置范围类型int4range/int8range/numrange/daterange/tsrange/tstzrange及实际范围域的ANALYZE采集：独立排序下界和上界、保存范围边界与长度直方图、空范围比例、NULL比例和实际存储宽度。边界保留包含关系、无界端点和子类型语义；本次样本局部缓存解析键，避免排序时反复解析。

最终私有普通后端P13-C2为 `3593b23e5e142605fe71149daec3347015003fb7a84d8a2505c80578e4e77a5d`，默认根程序425保持。完整pg_stats目录/17列SQL及output-only anyarray尚未接通，两条实际探针仍严格失败0A000。多范围尚缺真实目录/存储拥有者；本批仍为采集阶段的partial进展，Goal active。
本批同功能未缓存C1／缓存C2／同一C1回测，各3进程；每进程2048行、1个整数和六种范围，先1次不计时预检，再计时3次完整ANALYZE API。process CPU中位数388.224／201.363／391.997ms，降低48.13%／48.63%；wall中位数441.019／250.031／456.067ms，降低43.31%／45.18%。所有9次原始测量均保留；这不是任意SELECT、父代已发布后端或PG速度对照。

原生范围845检查及冷读262通过；组件O2和ASan/UBSan各43检查（启用泄漏检测，非全库SAN）。21个相关原生入口含完整7worker恢复1574检查全部正常0。原数组786+冷读191、标量641+冷读2、范围19条/数组19条/标量25条协议SQL通过。真实PG18.6同一520条SQL对照18列243项：229相同，14处严格差异保留（13处存储宽度、1处numeric NaN长度排序）。没有PG整体通过结论。

普通ANALYZE命令和SET STATISTICS 0/1按原方式使用。当前仍无法通过完整pg_stats SQL读取这些新记录；上面的范围是实际验证范围。

原始测量、失败和复核见压缩机器归档（可选本地文件 `benchmarks/analyzed-range-collector-20261105.json.gz`）及[性能报告](performance-report-2026-10-30.md)。


<!-- CURRENT_ANALYZED_ARRAY_COLLECTOR_20261105 -->

## 数组统计采集与完整 ANALYZE 成本（2026-11-05，P12-C3）

本批把真实数组存储输入接到同一次ANALYZE采样：保存整数组MCV/直方图/相关性，以及常见元素、按非NULL数组计算的成员频率和不同元素数直方图。实际验证integer/text/numeric/boolean/float8数组的NULL、空数组、字面NULL、重复值、多维/下界和冷读；其他元素类型及全部PostgreSQL功能仍需分别验收。

最终私有普通后端P12-C3为 `7d3cc2a1353c105ecac62579a919ec96d088cd325fa74234bc47252061e1029a`，默认根程序425保持。完整pg_stats目录/17列SQL与output-only anyarray尚未接通，两条实际探针仍严格失败0A000；本批是采集阶段的partial进展，Goal active。
完整ANALYZE对照为本批同功能未缓存C2／缓存C3／同一C2回测，各3进程；每进程2048行、1个整数和3类数组，先1次不计时预检，再计时3次完整API。process CPU中位数1243.545／164.180／1296.411ms，降低86.80%／87.34%；wall降低85.86%／86.87%。最终版685.690ms wall长尾保留。此结果限于该负载，未测任意SELECT或PG速度。

原生数组786检查及冷读191通过；计算组件O2和ASan/UBSan各32检查（启用泄漏检测，非全库SAN）；17个相关原生入口含完整7worker恢复1574检查全部正常0。原标量641+冷读2、数组19条协议SQL和原标量25条协议SQL通过。真实PG18.6同一554条SQL对照14列325项：301相同，24处严格差异保留（11宽度、11collation OID、2处相同频率元素的截断选择）。没有PG整体通过结论。

普通ANALYZE继续按原命令使用；SET STATISTICS 0关闭该列、重新分析后不保留其旧数组记录。当前无法通过pg_stats SQL读取新记录，不能据此编写依赖完整视图的示例。

原始测量、失败和复核见压缩机器归档（可选本地文件 `benchmarks/analyzed-array-collector-20261105.json.gz`）及[性能报告](performance-report-2026-10-30.md)。


<!-- CURRENT_ANALYZED_SCALAR_COLLECTOR_20261105 -->

## 标量统计采集与 ANALYZE 优化（2026-11-05，P11-C4）

已接入真实ANALYZE的标量采集和快照发布；旧优化器/原生8列统计保持。普通服务器四条SQL流程与独立快照读回通过，完整pg_stats查询仍有2项0A000失败。PG对照的3处存储宽度及2处collation OID差异仍开放。

本批同功能版本的完整ANALYZE对照（4096行、4类型，每进程计时5次，前/新/回测各3进程）CPU中位数降低51.93%/54.81%，wall降低50.64%/54.17%；9份完整数据/RID/NULL和统计快照逐字一致。对照是本批P11-C2/P11-C4，不是父提交后端或任意SELECT查询提速。

源236/头166；原234生产文件仅TableManage.cpp变更，164旧头和2342旧测试保持。新增3测试后2345（顶层1094 CPP含桩、去桩1093，另5子目录CPP）。原273项22/166/70/15及261条历史保持，仅加1条partial后262；Goal active。

普通`ANALYZE table;`现会额外产生有类型的标量统计快照；旧8列原生API保留。`SELECT * FROM pg_catalog.pg_stats`仍未接通，不应将它写成可用命令。详见[性能报告](performance-report-2026-10-30.md)。

最终C4还修复默认自动分析的可见性：旧C3在批量INSERT达到阈值时生成空列快照；现在普通事务成功COMMIT、清理原命令视图与锁后，按已有改动表集合触发分析。失败/回滚不提前发布；只有分析成功才扣除已统计修改数，保留并发新增计数。维护错误不把已持久提交伪装成失败。25条普通协议SQL验证INSERT55、显式事务提交110、UPDATE110、DELETE50、回滚不改快照、ALTER SYSTEM+reload关闭自动分析后显式分析105，并核对5次EXPLAIN基数；服务器正常0。原恢复入口1574检查及7个worker全部正常0。共享IO/分配失败、两阶段提交的自动统计调度及显式事务内ANALYZE的全部回滚语义仍未完整验收。

按用户清理要求删除93209个旧编译文件，实际空闲增加约658GiB；分区85%→72%、空闲约1.5TiB，项目约111→28GiB。源码、原2342测试、全部已跟踪文件、当前C4/default425及PG18参考工具已核对保持。后续以现有CMake缓存和当前core复用构建，证据归档后清理可重建产物。删除在9样本全部结束后进行；只读du盘点与最终对照的回测段重叠，全部结果保留，不称为无并发负载测量。


<!-- CURRENT_ANALYZED_STATS_SNAPSHOT_20261105 -->

## 完整统计视图的快照基础（2026-11-05，P10）

本批先实现完整pg_stats所需的类型化统计快照内部组件，尚未增加可用的pg_stats SQL入口；完整17列的两个普通查询实际均为0A000。现有ANALYZE执行路径及`.stats`兼容行为保持，普通后端仍为P9-C2。

新快照保留实际类型身份、NULL/空数组差别及统计槽的元数据；旧`.stats`不足以重建这些字段，后续仍需新采集器重分析、真实目录来源和输出通路。实现与剩余门槛见[报告](performance-report-2026-10-30.md#完整统计视图的快照基础2026-11-05p10)及归档（可选本地文件 `benchmarks/analyzed-statistics-snapshot-20261105.json.gz`），默认服务未切换。

原273项仍为22 complete /166 partial /70 unverified /15 deferred_by_user；Goal active。下方旧节保留各批次当时结果。


<!-- CURRENT_STORAGE_LIFETIME_20261105 -->

## 存储退出期生命周期（2026-11-05，P9-C2）

当前源码P9-C2 `30c57ca8…` 保持C++17和原V2表名列表字节格式。版本标记采用无析构的常量存储，维护状态表在每个存储引擎构造完成前初始化，覆盖后台线程的寿命。SQL恢复命令及后台作业使用方式见下方既有说明。

原七阶段恢复及其完整Memcheck本次通过，正常Main数据和冷启动通过，5项元数据检查仍失败；跨服务进程在线恢复准入仍开放。默认425未替换。[报告](performance-report-2026-10-30.md#存储退出期生命周期2026-11-05p9-c2)与机器归档（可选本地文件 `benchmarks/relation-list-engine-lifetime-20261105.json.gz`）区分各版本失败及本次通过。

原273项仍为22 complete /166 partial /70 unverified /15 deferred_by_user，Goal active。下方旧节保留当时版本的结果。


<!-- CURRENT_RESTORE_TRANSACTION_HORIZON_20261105 -->

## 物理恢复事务号水位（2026-11-05，P8-C3）

当前源码P8-C3 `d778afbd…` 在公开 `RESTORE DATABASE` 的发布前读取真实恢复文件的事务号证据，持久推进本机分配器且不回退既有高水位；未改变项目V2清单/V3备份标记。此项目格式与PostgreSQL物理备份格式不同。

普通SQL仍需显式extended模式和管理员权限，通过 `RESTORE DATABASE 数据库 FROM '路径'` 提交后台作业，再用 `SHOW MAINTENANCE JOB 作业号` 查看终态。作业succeeded不等于全部兼容或恢复验收通过：固定22操作的值、NULL、后续INSERT/CREATE与两个正常Main上下文（含冷启动）通过，但5项探针类型描述符/目录身份检查仍失败；最终七阶段原生控制在advance阶段异常退出，后四阶段未执行。

准入屏障仅覆盖当前进程的分配及活动登记窗口；其他实际活动事务号不高于导入水位时保守拒绝恢复。跨服务进程的在线准入仍有缺口。本批未提升默认425或重启现有服务，完整边界与两轮计时见[完整报告](performance-report-2026-10-30.md#物理恢复事务号水位2026-11-05p8-c3)和机器归档（可选本地文件 `benchmarks/restore-transaction-horizon-20261105.json.gz`）。

原273项仍为22 complete /166 partial /70 unverified /15 deferred_by_user；Goal active。下方旧节保留各批次当时结果，不能覆盖本节的失败与范围。


<!-- CURRENT_BACKUP_ANALYZE_20261104 -->

## 备份摘要与 virtual 列统计（2026-11-04，P7-C1）

当前源码 P7-C1 `724c1147…` 的无列列表 `ANALYZE 表名` 统计普通列和STORED生成列，跳过virtual生成列。未选择的溢出或除零virtual表达式仍不应由统计操作求值；真正读取该列仍返回相应错误。ANALYZE列列表及qualified pg_catalog.pg_stats入口尚有差异，详见[测试与性能范围](performance-report-2026-10-30.md)。

物理备份仍使用本项目原V2清单与V3标记，创建端新摘要与旧校验器逐文件兼容；这不是PostgreSQL备份格式。已有较早目标全局状态的恢复探针缺口仍开放，请按[完整报告](performance-report-2026-10-30.md)所列范围验证。二进制分发同时附带[第三方声明](../THIRD_PARTY_NOTICES)，CMake会安装到share/doc/DBMS_C_plus_plus。默认程序仍是425，需构建当前源码获得本批改动。

原273项仍为22 complete /166 partial /70 unverified /15 deferred_by_user；Goal active。下方按批次保留当时记录，当前状态以本节为准。


<!-- CURRENT_GENERATED_DEMAND_20261104 -->

## 虚拟生成列读值需求与完整 SQL 实测（2026-11-04）

本批源码 P6-C8，对应正常程序 SHA256 `45264111…`，保持 0.2.0 / C++17 / GCC 13.3 / O2 / ICU 74.2 / zlib 1.3 / TLS stub。根目录默认程序仍为 `425165af…`，现有服务未重启。

普通虚拟生成列在读取时执行声明赋值；未被读取的列保留其延迟求值。以下SQL的id查询得到40000，读取v返回22003；NOT NULL/CHECK等真实需求仍会要求读值。

```sql
CREATE TABLE demand_demo(id integer, v smallint GENERATED ALWAYS AS(id) VIRTUAL);
INSERT INTO demand_demo(id) VALUES(40000);
SELECT id FROM demand_demo;
SELECT v FROM demand_demo;
```

隐式INSERT按物理前N列对应，生成列位不能被非DEFAULT值占用。字符数组、SQLNULL与缺失OLD/NEW行分别处理。尚未完整兼容来源描述符、运行时错误前缀及所有索引表达式；详见[当前测试与性能范围](performance-report-2026-10-30.md)。

原273项仍为22 complete /166 partial /70 unverified /15 deferred_by_user；Goal active。下方旧批次保留当时事实，当前状态以本节为准。


## ANALYZE 与 REINDEX 成本优化（2026-11-04）

本批源码 P5-C2（a3baaca6…）优化同次 ANALYZE 的类型/locale 比较和真实行 NULL 位图，以及 REINDEX 逻辑 map 保留。C++17、原维护频率/持久化和用户暂缓边界保持。ANALYZE p50 369–403→74 ms，范围 UPDATE 600–650→389 ms；完整 35 操作为4快/28慢/3居间，36组查询为4快/6慢/26居间，整体性能提升尚未验收，默认仍为425，现有服务未重启。

使用本批源码优化需自行构建当前源码；根目录程序仍为425。命令覆盖及PostgreSQL兼容性不因性能控制通过而扩大。

详见[完整性能报告](performance-report-2026-10-30.md)和本批机器归档（可选本地文件 `benchmarks/analyze-reindex-main-costs-20261104.json.gz`）。下方旧批次保留其当时结论，当前以本节与报告首节为准。

## C4功能与完整成本记录（2026-11-04）

当前源码C4（9d85c688…）补入RETURNING纯声明与真实来源元数据、虚拟列拥有值及部分MERGE来源输出。新增123原生控制122通过/1个严格元数据差异，新132协议对照全过，原56项为55通过/1差异；273项状态未变，Goal继续active。

实际35操作为7快/19慢/9居间，范围UPDATE及REINDEX仍慢；36组完整查询25快/2慢/9居间。未通过本机默认程序的整体性能提升验收，默认仍为425（425165af…），现有服务未重启。独立API512行的分配/CPU收益及空表/单行负值分开报告，不能概括为所有数据库操作已提速。

C4支持范围内的目标/OLD/NEW以及MERGE实际USING限定列使用真实值和目录身份。声明API仍有quoted stored extract类型差异；历史数组位图、生成列赋值/按需错误、更多来源名称/星号与类型目录仍开放。Parse名字检查不提前求值修改输入，不能把132控制通过理解为完整DML兼容。

详见[本批报告](performance-report-2026-10-30.md#returning-声明真实行值与操作热路径2026-11-04)及机器归档（可选本地文件 `benchmarks/returning-declarations-hotpaths-20261104.json.gz`）。以下为历史记录。

## RETURNING 拥有值的新增支持（2026-11-03）

根目录本地默认程序现为同批实测C3 `425165af…`，原S3已备份；现有服务未因本次安装重启。

C3 `425165af…` 在原 RETURNING 表达式求值后保留实际 `ExprValue`，按已有请求传递 record 字段、record[] 元素及数组形状、NULL 和引用身份。真实目标行及 OLD/NEW 的非虚拟存储数组在原行绑定处物化一次；已经拥有的值不从显示文本重建。默认关闭捕获时仍使用原文本结果路径；协议格式、描述符匹配规则及暂停的顶层枚举/枚举数组路径不变。

独立辅助求值循环减少分配；公开游标512行的分配不变，单次冷执行CPU从20.750ms升至35.862ms。该负值保留，不能用辅助循环的收益保证实际查询提速。

固定PG18.6参考的56项中，C8有20差异，C3有8差异。DELETE二进制内容与提交后状态已修复，但6项OLD/NEW别名的Statement/Portal Describe仍缺RowDescription，另有虚拟生成数组载荷及历史物理数组NULL位图各1项；不能将这些正例记成通过。新增20项原生控制通过，验证NULL/空值/下界、真实OLD/NEW、零行、volatile每站点一次、原错误回滚及查询对象销毁后的值寿命。其余WHERE/SET输入、目录、typmod和ALTER USING普通缺口保留，见[本批报告](performance-report-2026-10-30.md#内置函数注册与复合-returning2026-11-03)。最终36组查询均低于两次S3中位数，但35类操作仍有2项慢于两次C8对照，不能保证任意SQL提速；独立机器归档见全部原始统计（可选本地文件 `benchmarks/function-registry-returning-20261103.json.gz`）。以下C8/C7使用边界按当时版本保留。

## 复合类型输出与 REGTYPE 使用边界（2026-11-03）

C8 `91d339db…` 仅减少原始类型行物化中的多余来源复制和临时容量分配，类型与操作边界沿用C7。独立512行公开游标的累计分配请求减少，但完整查询36组仍为5快/18慢/13居间，默认安装继续为S3；使用当前源码功能仍需自行构建。全部结果见[本批报告](performance-report-2026-10-30.md#原始类型行物化分配优化2026-11-03)及机器归档（可选本地文件 `benchmarks/owned-datum-primitive-20261103.json.gz`）。以下C7能力与测量记录按原代别保留，不把两批独立时钟拼成C7→C8稳定倍率。

C7 `f135335e…` 在已有真实声明、正确 RowDescription 和完整拥有值的查询路径上补入正常二进制结果输出：保留 record 的实际字段类型及 NULL、record[] 的逐元素记录形状、数组元素/维度/下界和已有位图信息。格式 0 继续使用原文本输出；只有所有格式码合法为 0/1 且确有格式 1 的请求才启用可选结果载体。未知或不匹配的旧描述符，以及暂停的顶层枚举/枚举数组族继续原路径，不能把“客户端请求 binary”理解为任意类型均已支持。

新 REGTYPE 标量按真实 uint32 OID 持久化，SQL NULL 与 OID 0 分开；名字在输入时按实际目录解析，读取保留原 OID 后生成显示文本。REGTYPE[] 同时保留真实元素身份和数组形状；无符号高位值、索引、COPY 与同目录冷重开已有固定控制。普通 UPDATE RETURNING 的原真实行绑定已修正，但其复合 binary 结果捕获、更多 WHERE/SET 输入物化、域/命名复合目录和 ALTER USING 仍开放；旧文本存储也无法恢复全部历史数组位图状态。

严格 68 项物理控制为 57 通过/11 差异，16 项正常文本/二进制参数控制全部通过。功能并不等于全类型、全操作兼容；全部缺口和测试代别见[本批功能与成本报告](performance-report-2026-10-30.md#拥有值的复合类型输出与引用类型存储2026-11-03)。资源55通过，速度对照为4快/23慢/9居间，C7未替换根目录S3。运行本节功能需要按当前源码构建；不沿用旧窗口倍率作为这次输出链的收益。以下旧章节按记录当时解释。

性能优化、35 类操作的耗时对照及复现方法见 [2026-10-30 性能测试报告](performance-report-2026-10-30.md)。
历史测试使用的 benchmark 脚本和原始数据不随仓库分发；原运行环境中的本地副本可用于复核。
报告区分可比较的完整测量窗口、失败记录与剩余瓶颈；下文按版本保留的兼容性结论和暂缓范围继续按各自证据解释。

近期修复与历次验证集中见[审查索引](review-index.md#近期修复与验证记录)，当前实现和性能范围见[状态说明](production-status.md#当前状态与验证范围)。

## 历史记录（以下状态与数量均指记录当时）

## 当前版本：R176有限排序修复，完整矩阵仍有失败

[R176](issue-review-r176-ordinary-aggregate-order-keys.md)的有限源码修复已本地提交`a35658c0`：
保留全局SUM/COUNT真实ORDER键，纯绑定及错误阶段、FILTER/NULL需求、缓存typed排序、
共享参数/重复键和方向身份有native61及完整协议190回归，两侧专项均0。
完整PG190对照0；旧版本190次完整观察59通过131失败，不把这些重复模式称为131个独立缺陷。
工作区完整72入口实际全0；干净版两次完整72均外层1，各71项通过，均在R164入口socket超时，
无完整956成功footer，清理出现延迟响应错位。超时根因未确定，也未证明与R176无关；
保留全部失败，不提高超时、不改持久化、不移除断言，不宣称双侧完整矩阵通过。
每侧35native/34协议/3真实Main顺序及原70断言保留；每侧97对象/39程序及源文件独立核对。
三个Main采用accepted测试体的路径投影及显式私有数据目录，不夹带工作区session测试改动。
Root fresh58、normal wrapper复用当前58链接、repeat零编译/零链接；clean fresh2+56当前header
donor源自独立fresh58 V3，未伪造clean常规build/repeat。提交的2198源文件与tested clean逐blob一致。
跟踪597份MD、917native+564注册Python+3Main=1484入口；工作区600份MD、923+570+3=1496，
原12个未纳入版本的测试入口和三份文档分离保留。这不是1484全量、TLS或整库sanitizer通过声明。
R176的GROUP BY排序、更多类型/算子/参数/query owner边界仍开放；R164超时仍普通未解决，非用户暂缓。
原273仍22 complete /166 partial /70 unverified /15 deferred，总目标未完成。
R173、R156及其他用户暂缓分支不恢复；不push，Actions禁用。

## 历史记录（以下状态与数量均指记录当时）

## 当前接受状态：R170/R171/R172/R174/R175

五项有限修复已分别本地提交，版本对应见[审查索引](review-index.md)。
最终组合在工作区及accepted-only clean各完整70入口（34native、33wire、3真实Main）实际全0；
完整791/314/331/906及原956均0，已接受源2195文件与实际测试clean逐字节对应。
首次Root70实际1的清理超时仍保留、原因未确定，复测0不等于超时根因已修；
源码、58生产对象、server及每端96对象/38程序均独立核对，详见[R170最终证据](issue-review-r170-quoted-unqualified-scalar-projection.md)。
已接受596MD、916native+563已注册Python+3Main=1482；工作区599MD、922+569+3=1494，
原12个未接受入口和三份文档保持分离。这不是1482全量、TLS/整库sanitizer或各中间提交独立全矩阵。
原273仍22 complete /166 partial /70 unverified /15 deferred，总目标未完成。
R173函数签名类型依赖及R176真实聚合排序仍独立开放；R156等用户暂缓模块不恢复，不push，Actions禁用。

## 历史记录（以下状态与数量均指记录当时）

当前接受版本包含[R169组合记录](issue-review-r169-simple-query-raw-syntax.md)所列九项有限修复，已逐项本地提交。
Root和accepted-only clean各完整58入口（26native、29协议、三个真实Main）实际全0；
这是组合定向回归，不是每个中间提交独立全矩阵，也不是全部1478入口运行或TLS/整库sanitizer验收。
已接受589MD、916native+559已注册Python+三个Main=1478；工作区592MD、922+565+3=1490，
原12个未接受入口及三份文档仍分开保留。原273仍22 complete /166 partial /70 unverified /15 deferred，
总目标未完成；R156、R151、R106及其他用户暂缓模块不恢复，不push，Actions保持禁用。
用法与限制见[手册](MANUAL.md)，实际错误、修改方法及日志见各专属报告。
以下旧轮次按原输入保留，历史计数、失败和待办不被本次改写。

[R157 普通SET点号目标](issue-review-r157-dotted-set-target.md)完成独立有限修复：
完整目标先于内建分派，LOCAL/SESSION/transaction相似前缀不改变身份；
引用分量保留原拼写，ColId分类、缺失分量、分隔符与FROM CURRENT边界均验证。
PG1538全0；修复前两端各1538/226失败，native Root3075/474、clean3075/3072失败。
修复后两端3075/1538全0，Root52及accepted-only clean37完整入口、严格输入/归属复核全0。
原search_path_values_grammar夹具未改，两端完整跑到254；R152的5197/1675也重新全过，
R152历史clean30终态1及旧R155断言134仍保留，不把旧输入失败改写成通过。
仅一个Parser CPP：Root正常1O2/repeat0，clean fresh1+57已核对R152生产对象；
六Main源/全头flags/对象核对后复用R152三个真实Main对象，新链接当前57库并隔离运行，
不冒fresh TU。未实现全部通用SET值语法或自定义GUC存储，R140/R151等暂缓项不重开。
[R156 REGTYPE物理常量](issue-review-r156-regtype-physical-constants.md)与R150仍开放；
已接受577MD、909native+548Python+3Main=1460；工作区580MD、915+554+3=1472，
仍有12个未接受入口，无新1460全量/TLS/整库sanitizer。
原273仍22/166/70/15，总清单未完成，不push、Actions禁用。

[R152 REGTYPE 最小引用](issue-review-r152-regtype-identifier-output.md)完成独立显示修复：
精确查找串与显示串分离，quote_ident/format %I/路径列表共用既有 ASCII、关键字引用规则。
PG1675全0；修复前两端各1675/66失败、native5197/1718失败；修复后两端5197/1675全0。
Root45完整相邻入口全0；accepted-only clean30完成29通过、1个旧搜索路径AST断言134，
整批终态1，不称全绿。冻结R155旧版同一未改夹具也在第86行退出134，
另列[R157 普通SET目标](issue-review-r157-dotted-set-target.md)开放，原失败/严格检查器终态1保留。
[R156 REGTYPE物理常量](issue-review-r156-regtype-physical-constants.md)另列开放：
PG/旧已接受版/新clean各34条观察，后两者各14条语义差异，不是34项通过；
OID往返身份丢失、内置呈现与JSON语法身份仍需独立修复，不能用本项显示通过关闭。
共享头改变后两端各正常fresh58生产O2/repeat0、各三个真实Main TU fresh，
新链接各自57当前O2库并隔离执行；输入/提交边界审计通过不代表相邻整批通过。
只接受本项五处源/注册、两个完整夹具及文档；R151继续用户暂缓，不重开R140等专项。
已接受577MD、908native+547Python+3Main=1458；工作区580MD、914+553+3=1470，
仍有12个未接受入口。无新1458全量/TLS/整库sanitizer；原273仍22/166/70/15，
总清单未完成，不push、Actions禁用。

以下各轮摘要保留该轮输入和历史计数；后续状态以本段及各问题文档为准。

[R155 枚举辅助名称归属](issue-review-r155-enum-namespace-owner.md)完成有限修复：
DROP SCHEMA 按真实目录 OID 关联识别解码后的标量枚举名，不再重解析/折叠大小写；
public 带点名称保留实际 owner，竞争身份先报 XX001，旧 native fallback 不变。
PG87全过，旧两端各87/25失败、旧native142/42失败；最终两端142/87全0，
Root24完整入口、独立clean10及归属复核通过。仅私有DDL正常1CPP O2/repeat0；
六Main源/全头flags/对象核对后复用R148三Main对象，新链接57当前O2库并隔离执行，
不冒fresh TU。clean fresh1DDL+56已核对R148对象+当前R149 evaluator，无server stubs。
[R152 REGTYPE显示](issue-review-r152-regtype-identifier-output.md)另记开放：
PG1675全过，旧两端各69失败、native5197/1718失败，夹具/注册未接受，尚无生产修复。
R151按用户要求暂缓、不恢复；R150仍开放。已接受575MD、907+546+3=1456，
工作区578MD、914+553+3=1470仍含14未接受入口；无新1456全量/TLS/整库sanitizer。
原273仍22/166/70/15，总清单未完成，不push、Actions禁用。

[R150阈值重载](issue-review-r150-threshold-width-bucket.md)仍开放；实际PG/Root各完成61条
广泛类型观察，保留非数字类型与XML参考构建能力差异，不冒充61项通过。
[R151枚举数组目录](issue-review-r151-enum-array-catalog.md)按用户“skip it”暂缓：
PG103全过，旧Root/accepted clean各103/86失败，旧native341/280失败；
候选两端native341全0，但完整103协议各仍60失败、四入口终态1。
候选源码、两个夹具及注册原样保留，未验收、未提交；普通继续不恢复本项。
独立REGTYPE名称显示问题可另行复现、修复与提交，不以此重开枚举数组或宣称R150完成。
已接受573MD、906native+545Python+3Main=1454不变；工作区576MD、912+551+3=1466，
另含R151两个未接受入口。原273仍22/166/70/15；无新1454全量/TLS/整库sanitizer。
用户暂缓不重开、不push、Actions禁用。

[R149 WIDTH_BUCKET边界与精度](issue-review-r149-width-bucket-boundaries.md)完成四参数路径修复：
按方向处理包含端点，NUMERIC保持十进制精确商，float8保留自身舍入，
count+1超过int4报22003；已声明重载只归实际builtin，原生同名替换不受影响。
PG804+5全过，冻结旧Root/accepted各804/200失败、旧native515/78失败保留；
最终515/804、Root36、accepted-only clean11及定向执行器UBSan515全0。
首轮Root36两处、clean10一处旧SQLSTATE预期错误均保留终态1；按PG核验
校正预期并补quoted超范围22003断言，没有删断言。生产仅1Evaluator O2/repeat0，
fixture修正后正常0/repeat0；核对六Main源输入、全部头/flags及对象字节后
复用R148真实Main对象，新链接当前57 O2库并隔离执行，不冒本轮fresh TU。
已接受571MD、906native+545Python+3Main=1454；工作区574MD、911+550+3=1464。
原273仍22/166/70/15；二参数阈值重载、完整numeric域与其余缺口仍开放。
无新1454全注册/TLS/整库sanitizer证明；用户暂缓不重开、不push、Actions禁用。

DATE/时间戳加减同时含月份、天数的INTERVAL时，先调整月份并截断到目标月底，
再加天，最后处理微秒和跨日。例如2024-01-30加1月1天得到2024-03-01，
不是2024-02-29。实际表写入、返回值和保存点撤销亦有有限回归；
范围与尚未完成的civil/DST等边界见[R147](issue-review-r147-interval-calendar-order.md)。

日期算术的结果类型按完整已声明的运算决定：DATE加/减INTERVAL为TIMESTAMP，
INTERVAL加DATE或时间戳同样返回对应时间戳；DATE差值为integer，时间戳差值为interval。
SQL NULL和零行结果不改变这些类型，明确类型的text Bind及text/binary结果沿用同一声明。
有限范围及未完成边界见[R148](issue-review-r148-temporal-arithmetic-result-types.md)；
这不等于完整时间类型运算、UNKNOWN重载或所有时区行为已实现。

`SET search_path TO 'a,b'`设置名称为`a,b`的一个schema；
`SET search_path TO a,b`才是两个schema。Sconst内的大小写和引号属于名字数据，
例如`'Upper'`不折成`upper`，空串设置的GUC显示为`""`。
`SET search_path FROM CURRENT`是普通会话赋值：事务中当前LOCAL可见值可由此保留至COMMIT后；
`SET LOCAL search_path FROM CURRENT`仍随事务结束恢复，ROLLBACK撤销普通赋值。
普通DEFAULT重置与带引号的`'default'`名字不同。验证范围见[R145](issue-review-r145-search-path-value-identity.md)。

已实现普通参数的完整双引号名称按GUC大小写无关规则查找，例如
`SET "APPLICATION_NAME" TO 'client'`与`SET application_name TO 'client'`设置同一字段。
事务内`SET LOCAL "search_path" TO pg_catalog`沿用已有搜索路径作用域。
quoted `"@name"`是参数标识符，不是项目`@变量`赋值；完整语法和值域不据此扩展。
验证边界见[R142](issue-review-r142-quoted-set-parameter.md)。

`SHOW application_name`、`SHOW client_encoding`、`SHOW search_path`与
`SHOW lc_monetary`的协议结果为一列text；空串是一行空值，不是零行或SQL NULL，
字符串NULL仍是普通文字。Describe只提供固定结构，不执行查询；路径值中的换行
保留在一个字段里。范围与未完成边界见[R143](issue-review-r143-show-guc-protocol-results.md)。

[R140时区语法候选](issue-review-r140-timezone-set-grammar.md)已按用户要求暂缓，
不能因工作区保留候选就视为发布能力。HEAD仍保留紧贴等号被拒、非法分隔符
被接受等已记录边界；不承诺完整SET语法或事务级LOCAL。本次没有接受代码修复。

> 本手册说明用法，不作为全功能兼容或测试通过的证明。当前边界见[兼容性契约](compatibility-contract.md)，已发现的问题与修复方法见[代码审查索引](review-index.md)。
> 产品版本由 `src/common/version.h` 定义；存储和升级边界见[打包与部署](PACKAGING.md)。

> 数据目录说明：当前版本使用 v2、8 KiB heap page 和当前 schema 格式。读取路径检查heap文件头、页布局、line pointer和checksum，WAL读取还检查记录长度、CRC、8字节对齐和前向链。页压缩、损坏catalog读取和失败回滚已补充专项修复及故障回归；实际范围见[修复清单](review-fixes-2026-10-13.md)，不等于所有损坏和并发组合都已被验证。旧关系数据不会自动迁移；升级前保留备份，在副本上验证SQL导出及新目录重建/导入，不要直接删除唯一副本。WAL的LSN 0是合法首位置，提交先刷COMMIT WAL再刷CLOG；失败回滚会保留待恢复图及图像供显式健康重试，不能据此保证所有故障均已恢复。

> 路由说明：基础 `ALTER TABLE`、RLS enable/disable/force、分区 ATTACH/DETACH、trigger enable/disable、CLUSTER、REPLICA IDENTITY、约束验证/延迟属性、`CREATE TABLE` 分区、RLS 可见性扫描和简单单表视图 `INSTEAD OF` DML 路径由统一执行链处理；ALTER 多子命令失败会恢复整句当前格式快照，DROP/REPLACE 在变更前建立快照，外层 `ROLLBACK` 先恢复对象再撤销行级变更；规范和 legacy DDL 入口在隐式提交失败时都会报告 SQLSTATE 并停止执行；快照已被 DDL 修改后继续执行另一条快照型 DDL、创建或回滚 SAVEPOINT 会 fail-closed；普通事务提交/回滚会清理物理事务备份，DDL CREATE undo 会跨语句外层事务和 SAVEPOINT 回放；触发器函数运行时和完整对象 owner/ACL 组合语义仍未完成。含内存 DDL undo 的事务暂不支持 PREPARE TRANSACTION。RLS 已支持默认 `WITH CHECK`、`PUBLIC` 角色、基础 `PERMISSIVE/RESTRICTIVE` 组合、表 owner 绕过、基于 `pg_authid` 的 `SUPERUSER/BYPASSRLS` 绕过和 `FORCE ROW LEVEL SECURITY`。

---

## 目录

1. [快速开始](#1-快速开始)
2. [数据类型](#2-数据类型)
3. [数据库操作](#3-数据库操作)
4. [表操作](#4-表操作)
5. [数据操作 (DML)](#5-数据操作-dml)
6. [查询 (DQL)](#6-查询-dql)
7. [事务控制](#7-事务控制)
8. [索引](#8-索引)
9. [视图与物化视图](#9-视图与物化视图)
10. [约束](#10-约束)
11. [用户与权限](#11-用户与权限)
12. [角色管理](#12-角色管理)
13. [存储过程与函数](#13-存储过程与函数)
14. [触发器](#14-触发器)
15. [分区表](#15-分区表)
16. [全文搜索](#16-全文搜索)
17. [JSON/JSONB](#17-jsonjsonb)
18. [网络服务](#18-网络服务)
19. [预编译语句](#19-预编译语句)
20. [导入导出](#20-导入导出)
    - [WAL 归档与时间点恢复 (PITR)](#201-wal-归档与时间点恢复-pitr)
21. [pg_hba 访问控制](#21-pg_hba-访问控制)
22. [复制与高可用](#22-复制与高可用)
23. [大对象](#23-大对象)
24. [多进程管理](#24-多进程管理)
25. [GUC 参数配置](#25-guc-参数配置)

---

## 1. 快速开始

### 编译

在 Linux 上先安装编译依赖，再下载并编译主程序。最后一条命令会显示版本号。[编译依赖](PACKAGING.md#编译依赖)

```bash
git clone https://github.com/Palpitate-xus/DBMS_C_plus_plus.git
cd DBMS_C_plus_plus
cmake -S . -B build/cmake
cmake --build build/cmake --target dbms_main --parallel 2
./build/cmake/dbms_main --version
```

也可以运行 `./scripts/build.sh`，它会在源码目录生成 `./dbms_main`。

如需运行全部测试，可以使用 `./scripts/build_tests.sh` 或以下 CMake 命令。

```bash
cmake --build build/cmake --target check
```

也可以用 `ctest --test-dir build/cmake --output-on-failure` 运行。

### 运行

先按部署说明准备数据目录、登录角色和访问配置，再选择启动方式。使用 `./scripts/build.sh` 编译时，把下方的程序路径换成 `./dbms_main`。[部署说明](PACKAGING.md)

```bash
# 交互模式
./build/cmake/dbms_main -D /srv/dbms/main

# 网络服务模式
./build/cmake/dbms_main -D /srv/dbms/main --server 9999
```

### 首次登录

登录后，可以在交互模式下创建并选择数据库。

```sql
CREATE DATABASE mydb;
SET compatibility_mode = extended;
USE DATABASE mydb;
```

<a id="first-query"></a>
### 建表并查询

连接数据库后，可以用下面三条 SQL 创建一张订单表、添加两笔订单，再查出数量至少为 3 的订单。

```sql
CREATE TABLE orders (id integer PRIMARY KEY, quantity integer);
INSERT INTO orders (id, quantity) VALUES (1, 2), (2, 5);
SELECT id, quantity FROM orders WHERE quantity >= 3 ORDER BY id;
```

查询会返回一行，订单编号是 2，数量是 5。

<a id="replace-order-formula"></a>
### 修改已有表的金额公式

先按原价保存订单金额，再把金额改为九折。已经写入的订单也会重新计算。删除公式时，已算好的金额会保留，之后可以手工填写。

```sql
CREATE TABLE discounted_orders (
    id integer PRIMARY KEY,
    price integer,
    amount integer GENERATED ALWAYS AS (price) STORED
);
INSERT INTO discounted_orders (id, price) VALUES (1, 100);
ALTER TABLE discounted_orders ALTER COLUMN amount SET EXPRESSION AS (price * 9 / 10);
SELECT amount FROM discounted_orders WHERE id = 1;
ALTER TABLE discounted_orders ALTER COLUMN amount DROP EXPRESSION;
INSERT INTO discounted_orders (id, price, amount) VALUES (2, 100, 80);
SELECT amount FROM discounted_orders ORDER BY id;
```

第一次查询返回 `90`。第二次查询依次返回 `90` 和 `80`。如果金额列使用 `VIRTUAL`，可更换公式，查询时会按新公式计算。`DROP EXPRESSION` 适用于 `STORED` 列。[支持范围和测试](test-report.md#replace-generation-expression)

<a id="change-delivery-zone-code"></a>
### 一起修改配送区编号和订单

订单的配送区编号必须在配送区表中存在。用 `DEFERRABLE INITIALLY DEFERRED` 声明外键后，可以在同一个事务里先改配送区的编号，再改引用它的订单。

```sql
CREATE TABLE delivery_zones (code integer PRIMARY KEY);
CREATE TABLE delivery_orders (
    id integer PRIMARY KEY,
    zone_code integer REFERENCES delivery_zones(code)
        DEFERRABLE INITIALLY DEFERRED
);
INSERT INTO delivery_zones VALUES (10);
INSERT INTO delivery_orders VALUES (1, 10);

BEGIN;
UPDATE delivery_zones SET code = 20 WHERE code = 10;
UPDATE delivery_orders SET zone_code = 20 WHERE zone_code = 10;
COMMIT;

SELECT id, zone_code FROM delivery_orders;
```

查询返回订单 1 和配送区编号 20。如果事务只改配送区的编号，提交会返回 `23503`，原来的编号与订单仍然保留。也可以在提交前执行 `SET CONSTRAINTS ALL IMMEDIATE`，立即检查已做的修改。[检查规则](compatibility-contract.md#deferred-parent-key-rules)

<a id="change-generated-product-code"></a>
### 修改订单的商品编号公式

订单里的商品编号必须在商品表中存在。下面先用原始编号保存一笔订单，再把公式改成原始编号加 10。

```sql
CREATE TABLE product_codes (code integer PRIMARY KEY);
INSERT INTO product_codes VALUES (10), (20);
CREATE TABLE order_items (
    id integer PRIMARY KEY,
    base_code integer,
    product_code integer GENERATED ALWAYS AS (base_code) STORED REFERENCES product_codes(code)
);
INSERT INTO order_items (id, base_code) VALUES (1, 10);
ALTER TABLE order_items ALTER COLUMN product_code SET EXPRESSION AS (base_code + 10);
SELECT product_code FROM order_items WHERE id = 1;
```

查询返回 `20`。如果再把公式改成 `base_code + 100`，商品表里没有编号 110，修改会报错 `23503`，订单仍使用编号 20。[外键检查的详细规则](compatibility-contract.md#foreign-key-generation-rules)

<a id="order-formula"></a>
### 建表时检查金额公式

订单明细只需填写单价和数量，金额由数据库计算。公式可以引用定义在后面的普通列。

```sql
CREATE TABLE invoice_items (
    unit_price integer,
    amount integer GENERATED ALWAYS AS (unit_price * quantity),
    quantity integer
);
INSERT INTO invoice_items (unit_price, quantity) VALUES (7, 3);
SELECT amount FROM invoice_items;
```

查询返回 `21`。把公式里的 `quantity` 拼成 `quantitty`，就会在创建表或添加列时收到“列不存在”的错误。公式也不能引用另一列计算出来的值。[测试结果](test-report.md#generated-formula-checks)

<a id="generated-minutes"></a>
### 把工时自动换算成分钟

每个班次只填小时数。下面的 `minutes` 列在查询时把小时换算成分钟。修改小时数后，再查就能看到新的分钟数。

```sql
CREATE TABLE shifts (id integer PRIMARY KEY, hours integer,
                     minutes integer GENERATED ALWAYS AS (hours * 60));
INSERT INTO shifts (id, hours) VALUES (1, 2);
SELECT minutes FROM shifts WHERE id = 1;
UPDATE shifts SET hours = 3 WHERE id = 1;
SELECT minutes FROM shifts WHERE id = 1;
```

两次查询依次得到 `120` 和 `180`。如果希望在写入时计算并保存结果，把列定义写成 `minutes integer GENERATED ALWAYS AS (hours * 60) STORED`。升级前创建的列继续按原来的方式计算。[测试结果](test-report.md#generated-kind) · [两种写法的实测耗时](performance-report-2026-10-30.md#generated-kind-cost)

<a id="department-shifts"></a>
### 按工时列出各部门的班次

下面的报表把班次编号合在一行里。先按工时从少到多排列，未填工时的放在最后。工时相同，编号大的排在前面。

```sql
CREATE TABLE shift_log (id integer PRIMARY KEY, department text COLLATE "C", hours integer);
INSERT INTO shift_log VALUES (1, 'A', 2), (2, 'A', NULL), (3, 'A', 2), (4, 'B', 1);
SELECT department, string_agg(id::text, ',' ORDER BY hours NULLS LAST, id DESC) AS shifts
FROM shift_log GROUP BY department ORDER BY department;
```

A 部门的结果是 `3,1,2`，B 部门是 `4`。要把未填工时的班次移到最前面，把 `NULLS LAST` 改成 `NULLS FIRST`。[测试结果](test-report.md#shift-order-range)

<a id="department-filter"></a>
### 按部门数出工时超过一小时的记录

下面的工时表只需填写小时数，查询时会自动换算成分钟。一次查询可以同时列出每个部门的记录总数和超过 60 分钟的记录数。

```sql
CREATE TABLE timesheets (
    department text COLLATE "C",
    hours integer,
    minutes integer GENERATED ALWAYS AS (hours * 60) VIRTUAL
);
INSERT INTO timesheets (department, hours) VALUES ('A', 2), ('A', 1), ('B', NULL);
SELECT department, count(*) AS entries,
       count(*) FILTER (WHERE minutes > 60) AS over_one_hour
FROM timesheets GROUP BY department ORDER BY department;
```

| 部门 | 记录总数 | 超过 60 分钟 |
|---|---:|---:|
| A | 2 | 1 |
| B | 1 | 0 |

B 部门还没有填写工时，它的记录也会出现在报表中。[测试结果与限制](test-report.md#group-filter-values)

<a id="department-minutes"></a>
### 按部门汇总自动换算的分钟数

填报工时时只需写入小时数。`minutes` 是虚拟生成列，查询它时，数据库会根据当前的小时数计算分钟数。

```sql
CREATE TABLE work_log (
    department text COLLATE "C",
    hours integer,
    minutes integer GENERATED ALWAYS AS (hours * 60) VIRTUAL,
    note text
);
INSERT INTO work_log (department, hours, note)
VALUES ('A', 2, '上午'), ('A', NULL, '待补'), ('B', 0, '休息'), ('C', NULL, '待补');
SELECT department, count(minutes), sum(minutes)
FROM work_log GROUP BY department ORDER BY department;
```

| 部门 | 已填工时的记录数 | 总分钟数 |
|---|---:|---:|
| A | 1 | 120 |
| B | 1 | 0 |
| C | 0 | NULL |

零小时算作一条已填写的记录。C 部门没有填写工时，所以合计为空。[测试结果和已知限制](test-report.md#grouped-input-read)

<a id="shift-hour-groups"></a>
### 比较导入的工时和计算出的工时

一张导入的报表有三列。前两列是早班和晚班的工时，第三列是报表自带的合计，列名里有一个加号。下面按“计算值”和“报表值”分别分组，可以看出哪些记录对不上。

```sql
CREATE TABLE shift_hours (morning integer, evening integer, "morning+evening" integer);
INSERT INTO shift_hours VALUES (3,2,4), (2,3,5), (1,3,4);
SELECT morning+evening AS calculated, "morning+evening" AS recorded, count(*) AS shifts
FROM shift_hours
GROUP BY morning+evening, "morning+evening"
ORDER BY morning+evening, "morning+evening";
```

| 计算值 | 报表值 | 班次数 |
|---:|---:|---:|
| 4 | 4 | 1 |
| 5 | 4 | 1 |
| 5 | 5 | 1 |

第二行说明有一个班次算出来是 5 小时，报表上只记了 4 小时。列名中有空格、加号或需要保留的大小写时，用双引号把整个名字括起来。[分组查询测试](test-report.md#grouped-column-identities)

<a id="batch-totals"></a>
### 统计指定批次的订单

一行代表一笔订单。第一条查询统计第 10 批和第 21 批的订单数，另算第 21 批和第 22 批的总件数。第二条查询按每笔订单的件数分组。

```sql
CREATE TABLE batch_orders (batch integer, qty integer);
INSERT INTO batch_orders VALUES (10,2), (10,5), (21,2), (22,8);
CREATE INDEX batch_orders_batch ON batch_orders(batch);
SELECT count(*) FILTER (WHERE batch IN (10,21)) AS orders,
       sum(qty) FILTER (WHERE batch IN (21,22)) AS items
FROM batch_orders;
SELECT qty,count(*) AS orders FROM batch_orders
WHERE batch IN (10,21) GROUP BY qty ORDER BY qty;
```

第一条查询返回 3 笔订单、10 件商品。第二条查询返回两组，买 2 件的有 2 笔，买 5 件的有 1 笔。小表可能直接扫描整表。[大表实测](performance-report-2026-10-30.md#aggregate-secondary-keys-cost-20261212)

<a id="batch-orders-page"></a>
### 找出指定批次里购买件数最多的两笔订单

沿用[上面的订单表](#batch-totals)。只看第 10 批和第 21 批。件数相同时，批次编号小的排在前面。

```sql
SELECT batch, qty FROM batch_orders
WHERE batch IN (10,21)
ORDER BY qty DESC, batch LIMIT 2;
```

结果是第 10 批的两笔订单，分别买了 5 件和 2 件。第 22 批的订单买了 8 件，但不在指定范围内。给查询加上 `OFFSET 2` 就可以看下一页。[查看耗时对照](performance-report-2026-10-30.md#select-secondary-keys-cost-20261212)

<a id="batch-ordered-page"></a>
### 按批次倒序翻页

沿用[上面的订单表](#batch-totals)。先看批次编号最大的订单。同一批中，件数多的排在前面。每页两笔，跳过第一页即可查看第二页。

```sql
SELECT batch, qty FROM batch_orders
WHERE batch <= 22
ORDER BY batch DESC, qty DESC
LIMIT 2 OFFSET 2;
```

第一页是第 22 批的 8 件和第 21 批的 2 件。第二页是第 10 批的 5 件和 2 件。大表上有批次索引时，数据库可以按批次查找。只有符合筛选条件的订单才占用页内名额。[查看实测](performance-report-2026-10-30.md#ordered-secondary-page-cost-20261212)

<a id="batch-gaps"></a>
### 查找下一个有订单的批次

沿用[上面的订单表](#batch-totals)。第 10 批之后是第 21 批。从第 11 批开始查两笔订单，会得到第 21 批的 2 件和第 22 批的 8 件。

```sql
SELECT batch, qty FROM batch_orders
WHERE batch >= 11
ORDER BY batch, qty DESC LIMIT 2;
```

新建的普通单列整数索引可以直接跳过空缺的编号。旧索引仍可读写。若索引由旧版创建，可以在新版中执行 `REINDEX INDEX batch_orders_batch;` 让它按数值排列。新建或重建后，旧版程序无法识别这种索引。小表直接读表也可能更快。[查看大表实测](performance-report-2026-10-30.md#signed-secondary-range-cost-20261212)

<a id="group-range-with-ties"></a>
### 在指定编号范围内找金额最高的订单

下面只看编号 500 到 800、金额至少 100 的订单。如果最高金额相同，就把并列的订单一起返回。

```sql
CREATE TABLE ranked_orders (id integer PRIMARY KEY, amount integer);
INSERT INTO ranked_orders VALUES (500,80), (501,120), (502,120), (801,200);
SELECT id,sum(amount) AS total FROM ranked_orders GROUP BY id
HAVING id BETWEEN 500 AND 800 AND sum(amount)>=100
ORDER BY total DESC FETCH FIRST 1 ROW WITH TIES;
```

查询返回订单 501 和 502，金额都是 120，两笔的先后顺序不限。适用的较大表可以先按主键范围读取，再汇总并排序。[测试结果](test-report.md#grouped-index-range-20261212)

<a id="department-checks"></a>
### 按部门汇总检查记录

下面的表记录了各部门完成的件数、工时和警告标记。标记 1 和 2 表示两类不同的警告。按每小时完成的件数排序时，要先排除工时为零的记录。

```sql
CREATE TABLE inspections (dept integer, jobs integer, hours integer, warnings smallint);
INSERT INTO inspections VALUES (1,8,2,1), (1,9,0,4), (1,6,2,2), (2,3,0,NULL);
SELECT dept, bit_or(warnings ORDER BY jobs / hours) FILTER (WHERE hours > 0) AS warnings
FROM inspections GROUP BY dept ORDER BY dept;
```

部门 1 有两条符合条件的记录，合并警告标记后得到 3。部门 2 的记录全部被排除，汇总值为 NULL。删掉 `FILTER (WHERE hours > 0)` 会遇到除零错误。这个例子用排序演示表达式何时执行。如果只想合并警告标记，可以直接写 `bit_or(warnings)`。[测试结果](test-report.md#grouped-order-checks)

<a id="export-access"></a>
### 按权限标记查找账号

假设应用把查看权限记为 1，导出权限记为 4，两项都有就记为 5。下面的查询只返回账号 2 和 3。账号 1 只能查看，账号 4 的权限为空。

```sql
CREATE TABLE export_access (id integer PRIMARY KEY, flags smallint);
INSERT INTO export_access VALUES (1, 1), (2, 4), (3, 5), (4, NULL);
SELECT id FROM export_access WHERE (flags & 4) = 4 ORDER BY id;
```

用 `|` 给账号 1 加上导出权限，同时保留查看权限。第一条返回 5。第二条把所有账号的标记合起来，也返回 5。

```sql
UPDATE export_access SET flags = flags | 4 WHERE id = 1 RETURNING flags;
SELECT bit_or(flags) FROM export_access;
```

要取消导出权限，可把更新表达式改为 `flags & ~4`。这些数字由应用定义。数据库自身的角色和授权使用 `GRANT` 和 `REVOKE`。[查询、写入和重启测试](test-report.md#integer-bitwise-checks)

<a id="unicode-order-note"></a>
### 在订单备注里写入中文和表情

可以直接写 `'雪😀'`。如果应用生成的 SQL 用字符编码表示同样的文字，下面两种写法也会得到「雪😀」。

```sql
SELECT E'\u96ea\U0001f600' AS note;
SELECT U&'!96ea!+01f600' UESCAPE '!' AS note;
```

第二条用 `!` 标记编码的开头。双引号可以用同样的方法给列起名，例如 `SELECT 1 AS U&"\96ea"` 的列名是「雪」。在 UTF-8 数据库中，零字节不能存进文本。字符编码写错时，查询或写入会报错。[已测试的输入和错误码](test-report.md#unicode-escape-checks)

<a id="continued-order-note"></a>
### 把一段文字分两行写

在 `psql` 里可以把较长的值分开写。下面把两段文字放在相邻两行，写入的订单状态是“待发货”，中间没有空格或换行。

```sql
CREATE TABLE shipment_notes (id integer PRIMARY KEY, note text);
INSERT INTO shipment_notes VALUES (1, '待'
                                      '发货');
SELECT note FROM shipment_notes WHERE id = 1;
```

自带的交互终端每行执行一次。在这个终端里，把 INSERT 写成一行，并把值写成 `'待发货'`。

如果希望值里包含空格，把空格写在引号里面。要让文字本身换行，可以写 `E'待\n发货'`。把两个单引号字符串放在同一行时，可以用 `||` 连接它们。[查询、写入和重启测试](test-report.md#continued-text-checks)

<a id="copy-log-rows"></a>
### 把一张表的查询结果写入另一张表

下面按编号取最早的两条日志，把编号写进另一张表。`RETURNING id` 会同时列出本次写入的编号 1 和 2。

```sql
CREATE TABLE event_log (id integer PRIMARY KEY);
CREATE TABLE copied_ids (id integer);
INSERT INTO event_log VALUES (3), (1), (2);
INSERT INTO copied_ids SELECT id FROM event_log ORDER BY id LIMIT 2 RETURNING id;
SELECT id FROM copied_ids ORDER BY id;
```

<a id="reuse-heap-space"></a>
### 删除旧记录，再写入新记录

`VACUUM` 可以清理其他事务也不再需要的旧记录，让表里的空间可供以后的写入使用。下面删除编号 2，再插入编号 4。最后一条查询会依次返回 1、3 和 4。

```sql
CREATE TABLE parcels (id integer PRIMARY KEY, note text);
INSERT INTO parcels VALUES (1,'寄出'), (2,'已签收'), (3,'待发货');
DELETE FROM parcels WHERE id = 2;
VACUUM parcels;
INSERT INTO parcels VALUES (4,'已签收');
SELECT id FROM parcels ORDER BY id;
```

表文件的大小可能继续增长。能否复用某一页，还取决于这一页的可用空间能否容纳整条新记录。[多连接和重启测试](test-report.md#map-search-checks)

<a id="first-rows-by-id"></a>
### 按编号取前几条记录

订单编号是整数主键时，可以按编号升序或降序取出一批订单。下面的查询会返回编号 103 和 101，订单 101 的备注为空。

```sql
CREATE TABLE delivery_orders (id bigint PRIMARY KEY, note text);
INSERT INTO delivery_orders VALUES (101, NULL), (99, '已签收'), (103, '待发货');
SELECT id, note FROM delivery_orders ORDER BY id DESC LIMIT 2;
```

只取编号时可以写 `SELECT id FROM delivery_orders ORDER BY id LIMIT 2`，结果是 99 和 101。[分页耗时和测试用表](performance-report-2026-10-30.md#integer-index-page-cost)

<a id="decide-prepared"></a>
### 重启后提交或撤销已准备好的修改

有些应用需要协调多项写入，让它们一起生效。它们可以先让数据库保存事务，稍后从另一条连接决定提交或撤销。在决定之前，其他连接读到原来的数据。

```sql
CREATE TABLE deliveries (id integer PRIMARY KEY, boxes integer);
INSERT INTO deliveries VALUES (1, 2);
BEGIN;
UPDATE deliveries SET boxes = 3 WHERE id = 1;
PREPARE TRANSACTION 'delivery_1';
SELECT boxes FROM deliveries WHERE id = 1;  -- 2
COMMIT PREPARED 'delivery_1';
SELECT boxes FROM deliveries WHERE id = 1;  -- 3
```

要撤销，在准备之后执行 `ROLLBACK PREPARED 'delivery_1'`，箱数仍为 2。每个事务只执行一次最终决定。[重启测试](test-report.md#prepared-crash-rows)

<a id="scan-count-summary"></a>
### 把日志条数写进汇总表

```sql
CREATE TABLE visits (id integer PRIMARY KEY, addr inet);
INSERT INTO visits VALUES (1, '192.0.2.7'), (2, NULL), (3, '::1');
CREATE TABLE visit_totals (n bigint);
INSERT INTO visit_totals (n) SELECT count(*) FROM visits RETURNING n;
```

最后一条语句写入并返回 3。改用 `count(addr)` 会写入并返回 2，因为第二条记录没有填地址。[性能报告](performance-report-2026-10-30.md#scan-status-cost)

<a id="count-filled-columns"></a>
### 统计总记录数和已填写的地址数

`count(*)` 计算记录总数，`count(列名)` 只数这一列有值的记录。下面的查询会返回 3 条访问记录，其中 2 条填了地址。文字列中的空字符串也算一个值，SQL NULL 会被跳过。

```sql
CREATE TABLE count_example (id integer PRIMARY KEY, addr inet);
INSERT INTO count_example VALUES (1, '192.0.2.7'), (2, NULL), (3, '::1');
SELECT count(*) AS visits, count(addr) AS with_address FROM count_example;
```

同一个计数可以加 `WHERE addr IS NULL`，只看漏填地址的记录。[计数性能测试](performance-report-2026-10-30.md#mixed-column-count-cost-20261129)

<a id="receive-query-rows"></a>
### 查询多行，或只取前几行

继续用上面的订单表。第一条语句返回两笔订单，第二条只返回编号最小的一笔。用 `psql` 或其他 PostgreSQL 客户端运行时，数据库会自动把多行结果一起发送。

```sql
SELECT id, quantity FROM orders ORDER BY id;
SELECT id, quantity FROM orders ORDER BY id LIMIT 1;
```

一次读取上千行和只取几行各用多久，见[性能测试](performance-report-2026-10-30.md#data-row-cost-20261129)。

---

## 2. 数据类型

### 数值类型
| 类型 | 说明 | 示例 |
|------|------|------|
| `INT` / `INTEGER` | 32位整数 | `42` |
| `BIGINT` | 64位整数 | `9999999999` |
| `SMALLINT` | 16位整数 | `100` |
| `FLOAT` / `REAL` | 单精度浮点 | `3.14` |
| `DOUBLE PRECISION` | 双精度浮点 | `3.1415926535` |
| `NUMERIC(p,s)` / `DECIMAL(p,s)` | 精确数值 | `NUMERIC(10,2)` |
| `MONEY` | 货币类型 | `$100.50` |
| `SERIAL` | 自增整数 (同 IDENTITY) | |

<a id="numeric-result-digits"></a>
#### 在查询前查看小数位数

假设订单表 `orders` 有一列金额 `amount`。在 `psql` 里输入下面的查询，然后用 `\gdesc` 查看结果列。即使筛选条件匹配零行，也会显示列名 `price` 和类型 `numeric(5,2)`。这里的 5 是总位数，2 是小数位数。

```sql
SELECT CAST(amount AS numeric(5,2)) AS price FROM orders WHERE false
\gdesc
```

#### 数字的几种写法

SQL 数字可以用下划线分隔相邻数位，例如 `1_000`、`12.3_4` 和 `1e1_0`。整数还可以用 `0x`、`0o` 和 `0b` 分别表示十六进制、八进制和二进制。这些前缀之后也可以加一个下划线，例如 `0x_FF`。

```sql
SELECT 1_000, 0x20, 0o75, 0b101;
SELECT '1_000.5_0'::numeric, '0x20'::numeric;
```

这两条查询分别返回 `1000, 32, 61, 5` 和 `1000.50, 32`。客户端用文本传递 `numeric` 参数，或用 `COPY FROM STDIN` 导入该类型时，也可以使用这些写法。连续的下划线和结尾的下划线会报错。为列设置了精度和小数位数时，仍按列定义舍入并检查结果。

客户端使用 PostgreSQL 的二进制格式传递 `numeric` 时，数据库也会保留小数位数。例如，客户端发送 `0.5` 并指定 1000 位小数，普通 `numeric` 会保留后面的 999 个零。小数位数和有效位数各最多 1000。 [测试报告](test-report.md#numeric-binary-wire-20261127)

### 字符串类型
| 类型 | 说明 |
|------|------|
| `VARCHAR(n)` | 变长字符串，最大 n 字符 |
| `CHAR(n)` | 定长字符串 |
| `TEXT` | 长文本 |

长度函数的输入签名和验证范围见[R107](issue-review-r107-string-length-signatures.md)。
`char_length`/`character_length`接收TEXT或CHAR，按字符计数；`octet_length`
按字节计数，`bit_length`按位计数，后两者还接收BYTEA和BIT。UTF8文本`你好é`
分别为3字符、8字节、64位；CHAR的字符数忽略末尾填充，OCTET_LENGTH的CHAR
重载计入填充，BIT_LENGTH则经TEXT转换去除填充。整数/BOOL等不能因可转为
可打印文本就直接调用这些函数，应显式转换为适当输入类型。

具名数组输入省略长度时，`pg_catalog.bpchar[]` 和 `pg_catalog.bit[]` 保留
元素原长度；例如 `CAST('{abcd}' AS pg_catalog.bpchar[])` 返回 `{abcd}`。
普通 SQL 关键字 `CHARACTER[]` / `BIT[]` 仍默认长度 1，显式 `(n)` 仍生效；
协议数组参数声明只有 OID，没有隐含长度 1。边界和回归见
[R112](issue-review-r112-unconstrained-named-array-input.md)。

#### 把文字转换为名称

```sql
SELECT '北京'::name, ARRAY['京', '北京']::name[];
```

`name` 类型最多保留 63 字节。SQL 文字和文本参数超过这个长度时，会在完整的 UTF-8 字符处截断。用客户端二进制格式传入时，超长的名称返回 `42622`。名称数组中的每个元素遵循同样的规则。 [测试报告](test-report.md#name-input-20261127)

### 日期时间类型
| 类型 | 说明 | 特殊值 |
|------|------|--------|
| `DATE` | 日期 | `'2024-01-01'`, `infinity`, `-infinity` |
| `TIME` | 时间 | `'14:30:00'` |
| `TIMETZ` | 一天中的时间与 UTC 偏移 | `'14:30:00.125+05:30'` |
| `TIMESTAMP` | 日期时间 | `'2024-01-01 14:30:00'` |
| `TIMESTAMPTZ` | 带时区时间戳 | `'2024-01-01 14:30:00+08'` |
| `INTERVAL` | 时间间隔 | `'1 year 2 months'`, `'90 minutes'` |

`TIMETZ(p)`（也可写作 `TIME(p) WITH TIME ZONE`）将一天中的时间舍入到小数点后 `p` 位，支持 0 到 6 位。转换保留明确写出的 UTC 偏移，包括秒，例如 `-00:00:07`。接近午夜的值舍入后可得到 `24:00:00`。

```sql
SELECT '14:30:00.125+05:30'::timetz(2);  -- 14:30:00.13+05:30
```

<a id="timetz-zones"></a>

输入地区名时，请同时给出日期。纽约冬天和夏天的 8 点半，对应的 UTC 偏移相差一小时。

```sql
SELECT '2024-01-01 08:30 America/New_York'::timetz;  -- 08:30:00-05
SELECT '2024-07-01 08:30 America/New_York'::timetz;  -- 08:30:00-04
```

只给时间时，数据库使用当前连接的时区。若没有给日期，需要根据夏令时判断偏移时，使用输入时当地的日期。`EST` 等固定缩写全年使用相同偏移。普通数字偏移 `+05:30` 表示当地时间比 UTC 快 5 小时 30 分钟。POSIX 写法 `UTC+05:30` 的方向相反，得到 `-05:30`。建议直接写数字偏移来避免混淆。

新建的 `TIMETZ` 列保存本地时钟和 UTC 偏移。写入时按列声明的小数位数舍入，读取、筛选和排序时保留原偏移。排序先比较换算成 UTC 的时钟，再比较向西偏移的秒数。数据库支持文本与二进制查询结果，声明为 `TIMETZ` 的标量参数也可用这两种格式发送。

```sql
CREATE TABLE check_ins (id integer PRIMARY KEY, local_time timetz(2));
INSERT INTO check_ins VALUES (1, '14:30:00.125+05:30');
SELECT local_time FROM check_ins WHERE id = 1;  -- 14:30:00.13+05:30
```

查询某个带偏移的时间时，普通表可以用该列的主键或单列 B 树索引定位。匹配按列中实际保存的值进行。查询条件的小数位数独立于列的声明，需要舍入条件时可写 `CAST(... AS timetz(2))`。

```sql
CREATE INDEX check_ins_local_time_idx ON check_ins (local_time);
SELECT id FROM check_ins WHERE local_time = '14:30:00.13+05:30';
SELECT id FROM check_ins
WHERE local_time >= '14:30:00+05:30' AND local_time < '14:31:00+05:30';
```

同一列上的范围比较和 `BETWEEN` 也可以用单列索引。`BETWEEN` 包含两端。比较先按换算后的 UTC 时钟排序，时钟相同再按偏移区分，因此小数秒或偏移不同的值可能落在边界两侧。 [范围查询验证](test-report.md#timetz-range-20261123)

只取按时间排序的一小页时，数据库可以从索引的一端开始，读够就停。下面的查询只找最近的 10 条有效时间。 [排序分页验证](test-report.md#timetz-page-20261123)

```sql
SELECT id, local_time FROM check_ins
WHERE local_time IS NOT NULL
ORDER BY local_time DESC LIMIT 10;
```

如果第 10 条之后还有排序值相同的记录，可以用 `WITH TIES` 一起取回。数据库可以借助单列索引，读到第一条不同的记录时停止。空值可能参与分页、并列记录很多或存在更多排序列时，数据库可以回到常规查询路径。 [并列分页验证](test-report.md#timetz-ties-20261123)

```sql
SELECT id, local_time FROM check_ins
WHERE local_time IS NOT NULL
ORDER BY local_time DESC FETCH FIRST 10 ROWS WITH TIES;
```

日期和地区名仅用于确定偏移，不随列值保存。固定缩写、日期格式和数组输入尚未覆盖 PostgreSQL 的全部用法。详见[时区测试](test-report.md#timetz-zones-20261212)。旧表的迁移边界见[打包与部署](PACKAGING.md#时间列存储与版本边界)和[测试报告](test-report.md#timetz-storage-20261123)。

### 二进制类型
| 类型 | 说明 |
|------|------|
| `BYTEA` | 二进制数据，支持 hex (`\xDEADBEEF`) 和 escape 格式 |
| `BLOB` | 大字节对象 (MySQL 兼容) |

<a id="array-cast-20261224"></a>

#### 把一列文本转成数组

如果订单表把一批编号保存成了文本，可以在读取时把它转成整数数组。下面两条查询返回相同的结果 `{101,102,NULL}`。

```sql
CREATE TABLE orders (id integer PRIMARY KEY, codes text);
INSERT INTO orders VALUES (1, '{101,102,NULL}');
SELECT codes::integer[] FROM orders;
SELECT CAST(codes AS pg_catalog.int4[]) FROM orders;
```

文本中的 `NULL` 表示空值。要在文本数组中保留这四个字母，需要用双引号写成 `"NULL"`。如果你自己的模式里也有名为 `text` 的类型，可以写 `pg_catalog.text[]` 指定内置文本数组。[查询耗时](performance-report-2026-10-30.md#array-cast-20261224)

<a id="binary-array-params-20261224"></a>

#### 在客户端传入二进制数组

查询可以用一个参数接收整个数组。例如，`SELECT $1::boolean[] AS flags` 接收三个状态，依次为真、未知、假。下面的 C++ 函数用 PostgreSQL 的 `libpq` 发送这个数组。参数类型编号 `1000` 表示布尔数组，数组中的元素类型编号 `16` 表示布尔值。

```cpp
#include <libpq-fe.h>

PGresult* readFlags(PGconn* conn) {
    const unsigned char data[] = {
        0,0,0,1, 0,0,0,1, 0,0,0,16, 0,0,0,3, 0,0,0,1,
        0,0,0,1,1, 255,255,255,255, 0,0,0,1,0
    };
    const Oid types[] = {1000};
    const char* values[] = {reinterpret_cast<const char*>(data)};
    const int sizes[] = {sizeof(data)}, formats[] = {1};
    return PQexecParams(conn, "SELECT $1::boolean[] AS flags", 1,
                        types, values, sizes, formats, 0);
}
```

调用方检查 `PQresultStatus` 是否为 `PGRES_TUPLES_OK`。成功时，`PQgetvalue(result, 0, 0)` 返回 `{t,NULL,f}`。把最后一个参数改为 `1` 可以读回 34 字节的二进制数组。处理完要调用 `PQclear(result)`。通常由驱动程序编码数组，只有直接使用二进制接口时才需要构造这些字节。

本次核对了 35 种数组。下表列出元素类型，每种类型后面加 `[]` 就是数组类型。

| 类别 | 元素类型 |
| --- | --- |
| 数字和标识符 | `smallint`、`integer`、`bigint`、`real`、`double precision`、`numeric`、`money`、`oid`、`uuid`、`pg_lsn` |
| 文字和二进制 | `text`、`varchar`、`bpchar`、`boolean`、`bytea`、`bit`、`varbit`、`jsonb` |
| 日期和时间 | `date`、`time`、`timetz`、`timestamp`、`timestamptz`、`interval` |
| 网络地址 | `inet`、`cidr`、`macaddr`、`macaddr8` |
| 几何 | `point`、`lseg`、`path`、`box`、`polygon`、`line`、`circle` |

可以使用一到六维数组，也可以传空数组。数组本身为空值、空数组和含有空值的数组是三种不同的输入。同一条 `Bind` 消息中的二进制数组转成内部文本后合计最多 32 MiB。超过限制时返回 `54000`。日期和数值仍受本库的年份和精度限制。[完整测试与限制](test-report.md#binary-array-params-20261224)

#### 类型信息和存储格式

CHAR/VARCHAR与数组共存时，SELECT *仍应保留字符列声明长度；普通表、TEMP、
空结果和NULL不应改变typmod或真实列来源。修复和边界见[R115](issue-review-r115-scalar-alias-projection-metadata.md)。

DATE/TIME/TIMETZ/INTERVAL对外逻辑长度分别为4/8/12/16，数组为-1；这不等于
本引擎内部存储槽宽度。已知旧目录在读取模型中升级，冷读不发布文件，显式目录
持久化后才落盘。细节与尚存独立目录/视图问题见[R114](issue-review-r114-physical-attribute-length.md)。

INTERVAL二进制结果为网络字节序int64微秒、int32天、int32月，共16字节，
日历字段不会折成总秒；正负无限使用对应三个字段全最大/最小值。INTERVAL[]
保留维度、下界和 NULL，也可作为[二进制参数](#binary-array-params-20261224)传入。
详见[R113](issue-review-r113-interval-binary-result.md)。

普通非物化视图的CREATE、CREATE TEMP/TEMPORARY和CREATE OR REPLACE语法
均以CREATE VIEW命令标签完成；合法注释不改变对象类型。Simple和Extended行为
一致，修复及边界见[R116](issue-review-r116-view-command-tags.md)，不据此声称物化/CTAS完成。

视图/派生结果内部的DATE/TIME/TIMETZ/TIMESTAMP/TIMESTAMPTZ列应使用真实
存储布局，不能只把VARCHAR列改名为时态类型；NULL也遵守codec布局。内部宽度
12/4/4/8/8不同于对外逻辑长度，修正范围与验收见[R118](issue-review-r118-temporal-view-materialization.md)。
这不代表已有TIME整秒物理格式已升级到完整微秒存储。

TIME二进制结果为网络字节序int64微秒，范围0至86400000000（含24:00:00）；
TIME[]元素使用同一真实codec，保留维度/下界/NULL。修复与有限验证见
[R117](issue-review-r117-time-binary-result.md)。这不同于binary Bind接收、文本输入规范化
和现有4字节整秒标量heap；这些边界不由发送器自动补齐。

共享民用日期逆换算在现有1–9999年域内使用有界Gregorian周期分解，闰年年初
和400年边界不得产生非法月份；独立全域枚举与SQL跨日验证见
[R120](issue-review-r120-date-cycle-inverse.md)。这不等于完整PostgreSQL BC/大年份支持。

TIMESTAMP/TIMESTAMPTZ的binary结果是相对2000年epoch的网络字节序int64微秒；
正负infinity为max/min，真实数组元素使用同一codec。TIMESTAMP忽略已校验offset、
TIMESTAMPTZ按offset转UTC，不能把整秒parser的失败值发作日期；见
[R119](issue-review-r119-timestamp-binary-result.md)。输入/typmod、既有秒heap和BC/大年份范围仍有边界。

默认TIME的基本clock文本输入按整数微秒校验及规范化，真实TIME/TIME[]的
text Bind也须在Bind阶段拒绝坏输入；短时钟、半偶舍入/进位和24时见
[R121](issue-review-r121-time-input-normalization.md)。显式精度/完整grammar/cast eligibility、
旧4字节整秒heap及binary Bind仍有边界，输入修复不迁移既有表行。

表上的NULL::timetz应作为CAST表达式返回SQL NULL或空结果，不能被误判为
列名42703；其声明为TIMETZ、逻辑长度12，表达式不借同名列的来源。路由修正
和验证范围见[R124](issue-review-r124-timetz-postfix-projection.md)，不表示非NULL TIMETZ
binary发送、完整时区/转换资格或物理精度已经支持。

TIME/TIMETZ/TIMESTAMP/TIMESTAMPTZ及数组列的合法precision会保存到schema、
目录和真实列结果描述中，省略仍为-1、显式0与6分别保留；空结果和NULL不改变
声明。Legacy列的modifier可保存在0x4442000c扩展；显式微秒codec的schema-D
同时保存ITM1和TCM1，不能把precision或槽宽当成单位标记。
旧声明没有保存的precision无法从值推回；备份后按可信原DDL
在副本验证重建/导入。边界见[R123](issue-review-r123-temporal-column-precision.md)，
列元数据本身不完成值转换；合法TIME精度转换后续见下方R125，旧整秒heap仍未升级。

显式TIME(p)（0–6）的基本clock转换会先按整数微秒规范输入，再按声明
precision单独舍入；例如0.500000在p=0为1秒，0.0004996先成为500微秒、
在p=3再成为1000微秒。NULL、空结果和Describe也保留实际声明precision，
不从首行或同名列猜元数据。验证及边界见[R125](issue-review-r125-time-precision-value.md)，
这不升级旧4字节整秒heap；语法/通知和完整转换资格仍有未完项。

未引号、未限定schema的TIME关键字precision须为一个无符号32位整数token；
允许0x/0b/0o及合法数字分隔符，负数/负零、+号、小数、多参数、引号、NULL和
超int32范围在解析阶段报42601。qualified/quoted类型保留具名语法区别，详见
[R126](issue-review-r126-time-precision-grammar.md)。

直接SELECT投影声明中，合法整数精度超过6时按有效6归一化text并描述结果；
Simple Q或Extended Parse各对真实声明发送一次WARNING/22023，Describe、Bind、
重复Execute及多行不重复通知。NULL和空结果也保留有效6，scalar/array均适用。
边界见[R127](issue-review-r127-time-excess-precision.md)：不表示DDL、SQL PREPARE、嵌套或
其他表达式、消息过滤GUC、其他时态类型和完整转换资格已完成；旧heap不升级。

实际声明OID1083的TIME参数支持八字节大端整数微秒binary Bind，范围
0–86400000000（包含24:00:00）；保留完整微秒后再由实际SQL声明执行0–6舍入。
不足八字节报08P01、越界22008，合法前八字节后有多余字节报22P03；错误后
连接可继续使用。范围优先于尾部检查，详见[R128](issue-review-r128-time-binary-parameter.md)。
这仅修接收codec，不迁移旧4字节TIME表行；不要据此认为旧表可保存全部微秒，
TIME[]、TIMETZ及时间戳微秒binary接收也不由此项声明完成。

TIMESTAMPTZ已支持的整秒binary参数按UTC时刻解释，不再被会话TimeZone二次
偏移；普通TIMESTAMP仍保留无时区时钟值，infinity/NULL行为保持。六时区、
text对照及named rebind的158控制见[R131](issue-review-r131-timestamptz-binary-timezone.md)。
R131只验收整秒时区，后续fractional输入的有限支持见下。

实际OID1114/1184的binary参数在基础civil范围（1..9999）支持精确整数微秒；
负epoch向下拆成整秒和正余数，`-1µs`仍是前一秒加999999µs，1184保持UTC时刻。
三时区/正负微秒/跨日/边界及named rebind验证见[R133](issue-review-r133-timestamp-binary-microseconds.md)。
这不迁移旧整秒heap，也不声明所有BC/大年份、typmod或错误状态边界完成。

基础TIMESTAMPTZ标量的DML RETURNING会按语句执行时会话TimeZone呈现时间和偏移，
同批后续SET不追溯修改先前结果；binary保持UTC时刻，NULL/infinity及TIMESTAMP/
TEXT对照不变。有限范围见[R135](issue-review-r135-timestamptz-returning-timezone.md)。
新SQL普通表的TIME/TIMESTAMP/TIMESTAMPTZ标量使用显式TemporalMicros列codec，
支持小数秒INSERT/UPDATE；TIME是八字节微秒（含24:00:00），timestamp是相对2000年
epoch的有符号微秒，epoch0不是NULL。声明precision在标量写入时舍入，TSTZ按UTC保存、
按会话时区显示；比较/索引查询不把查询值重新舍入到列precision。方法、证据与限制见
[R136](issue-review-r136-temporal-microsecond-storage.md)。

旧schema9/A/B/C列及既有native工厂继续使用Legacy秒codec，不自动迁移旧行。
同SQL类型的ALTER也会重写被转换列，不能只改标签后按微秒解释旧八字节；操作前备份，
在副本上验证。新表的TCM1单位扩展不能由旧程序读取；TIMETZ、数组precision、
BC/完整大年份及所有日期函数输入不由此声明完成。上方各R117–R133描述保留各自范围。

通用`SET TimeZone TO 'Asia/Shanghai'`支持TO分隔符，也保留等号和专用
`SET TIME ZONE 'Asia/Shanghai'`写法。TO在引号内仍是值的一部分，无效设置
不会改变原时区。Simple/Extended及六时区验证见[R132](issue-review-r132-timezone-set-to.md)。
显式`SET SESSION TimeZone TO 'Asia/Shanghai'`、等号及`SET SESSION TIME ZONE`
复用相同时区处理，见[R138](issue-review-r138-session-timezone.md)的224协议与真实前端验证。
合法的TimeZone `TO DEFAULT`、`= DEFAULT`及`TIME ZONE DEFAULT`（含SESSION）
恢复已保存默认值；专用`SET TIME ZONE LOCAL`也重置，而通用`SET TimeZone TO LOCAL`
仍报22023。带引号的DEFAULT/LOCAL不是关键字。RESET TimeZone/TIME ZONE/ALL按
已保存时区恢复名称和offset，见[R139](issue-review-r139-timezone-default.md)。
严格语法仍有R140已知问题：紧贴参数名的等号写法被拒，缺分隔符或专用等号
可能被错误接受，DEFAULT也存在两条非法语法放行，不能据上述功能宣称完整兼容。
事务级SET LOCAL、其它SESSION参数、非UTC startup和完整GUC事务语义仍有限。

### 对象编号

`oid` 可以保存表等数据库对象的编号，范围是 0 到 4,294,967,295。每个非空值占 4 字节。用 `NULL` 表示缺失的编号。

```sql
CREATE TABLE migration_log (id integer PRIMARY KEY, source_table oid);
INSERT INTO migration_log VALUES (1, 4294967295), (2, NULL), (3, 0);
CREATE INDEX migration_log_source ON migration_log(source_table);
SELECT id FROM migration_log WHERE source_table = '4294967295';
SELECT id FROM migration_log WHERE source_table >= '4294967290' AND source_table <= '4294967295';
```

两条查询都返回编号为 1 的迁移记录。索引可以查指定编号，也可以在较小范围内查找。查询涉及较多记录或使用较早的事务快照时，会改为扫描表。当前支持单个 `oid` 值，`oid[]` 列仍待实现。 [范围查询测试](test-report.md#oid-range-20261124) · [升级说明](PACKAGING.md#对象编号列的表定义)

索引还可以按编号顺序读够几行就停。下面的查询取原表编号最大的两条迁移记录，把编号空缺的记录排在最后。

```sql
SELECT id FROM migration_log ORDER BY source_table DESC NULLS LAST LIMIT 2;
```

小页查询可配合 `OFFSET` 或 `FETCH ... WITH TIES`，也可在同一列上指定编号范围。数据库会在需要读取空值、使用其他列筛选或按多列排序时改用原有查询方式。 [分页测试](test-report.md#oid-page-20261124)

应用通过 PostgreSQL 扩展查询协议连接时，可以准备下面的语句，每次传入要取的行数和要跳过的行数。符合前面条件的小页仍可利用索引。

```sql
SELECT id FROM migration_log ORDER BY source_table LIMIT $1 OFFSET $2;
```

直接用于这些位置且未声明类型的参数通常按 `bigint` 读取。`LIMIT` 传空值表示不限行数，`OFFSET` 传空值表示从第一条开始。带参数的 `FETCH … WITH TIES` 也可翻页，空值表示返回偏移之后的全部记录。两个位置的负数会在执行时返回错误。 [带参数的分页测试](test-report.md#bound-row-count-20261124)

在 `psql` 里也可以准备并复用同一条分页语句。

```sql
PREPARE migration_page AS
  SELECT id FROM migration_log ORDER BY source_table LIMIT $1 OFFSET $2;
EXECUTE migration_page(1, 1);
EXPLAIN (ANALYZE, FORMAT JSON) EXECUTE migration_page(1, 1);
DEALLOCATE migration_page;
```

`EXECUTE` 先计算实参，再运行查询。同一个参数在查询里用到多次时，拿到的是同一个值。`EXPLAIN` 会显示这一次分页所用的计划，加上 `ANALYZE` 会实际读取并统计行数。 [SQL 分页验证](test-report.md#sql-bound-page-20261124)

### 其他类型
| 类型 | 说明 |
|------|------|
| `BOOLEAN` | true/false |
| `UUID` | 全局唯一标识符，如 `'550e8400-e29b-41d4-a716-446655440000'` |
| `JSON` / `JSONB` | JSON 数据，插入时自动验证 |
| `INET` | IPv4/IPv6 地址，如 `'192.168.1.1'` |
| `CIDR` | 网络地址，如 `'192.168.0.0/24'` |
| `MACADDR` | MAC 地址，如 `'08:00:2b:01:02:03'` |
| `MACADDR8` | 八字节EUI地址，如 `'08:00:2b:01:02:03:04:05'` |
| `ARRAY` | 数组，如 `INT[]` |
| `POINT` | 几何点 |
| `LINE` / `LSEG` / `BOX` / `PATH` / `POLYGON` / `CIRCLE` | 几何类型 |
| `TSVECTOR` / `TSQUERY` | 全文搜索 |
| `COMPOSITE` | 复合类型 (CREATE TYPE) |
| `ENUM` | 枚举类型 (CREATE TYPE ... AS ENUM) |
| `RANGE` | 范围类型，如 `INT4RANGE` |
| `DOMAIN` | 域类型 |
| `OID` | 数据库对象的编号，如系统目录中的表编号 |

`DROP DOMAIN [IF EXISTS] schema.name [RESTRICT|CASCADE]`保留限定及quoted标识符，按实际选中的域身份执行。
当前只支持单目标；逗号多目标在事务和任何修改前报`0A000`，所有目标保留，不能当作PG多目标实现。
依赖对象的CASCADE仍有限，详见[R167](issue-review-r167-domain-drop-targets.md)。

新SQL composite定义在同一原子`.types`记录内保存decoded schema/localName及字段；
`DBMS_COMPOSITE_V2:`版本记录用hex封装身份和字段，不是heap格式升级、完整pg_type登记或通用wire复合值codec。
旧无点号physical-only记录可证明归public；旧带点号记录无法区分public."s.t"与s.t，
破坏性操作对歧义报`XX001`，不拆点号猜owner或自动迁移。先备份，在副本上确认真实身份；
不能保证导出或新建目录会自动解决歧义。两种SQL身份共用同一物理键的冲突仍不承诺支持。
原生`StorageEngine::CompositeType.name`仍是精确物理键；schema/localName须同时为空或同时合法，
同时为空只表示旧physical-only语义。详见[R168](issue-review-r168-composite-namespace-owner.md)。

`array_position(array, needle [, start])`返回首个匹配元素的真实下标，未找到时
为INTEGER SQL NULL（不是0）；显式数组下界保留，start必须匹配INTEGER声明。
查找按共同元素类型比较，`array_position('{1.00,2}'::numeric[],1::numeric)`
返回1，TEXT中的01/1仍不同。CHAR填充、精确数值、浮点NaN/±0、JSONB/range等
已验证范围及NULL/start顺序见[R108](issue-review-r108-array-position-typed-equality.md)。
非空JSON/几何数组的非NULL查找没有默认相等操作符，不能把任意文本比较当作
实现。用户同名重载保留真实返回声明；明确需要builtin可使用`pg_catalog.array_position`。

原生SelectExpr/queryExpr同样依赖真实数组列声明，不能把序列化数组的TEXT列
当作INTEGER[]。用TypeRegistry的resolveColumnType创建数组列可保留isArray；
四处原生投影类型提示修复及永久验证见[R129](issue-review-r129-native-array-projection-types.md)。
起点裸2147483648是BIGINT，按签名拒绝42883；显式INTEGER转换溢出为22003。

`pg_typeof(expr)`返回声明类型的regtype，包括typed NULL；分析/Describe不执行
参数，真正求值仍执行参数一次并保留其错误。原生AST的resolvedResultType不能
被opaque回调的unknown回退覆盖；真实builtin/stored声明优先，同名原生替换
不继承builtin固定类型。有限范围及验证见[R130](issue-review-r130-native-result-hint-precedence.md)。
ABS/LENGTH/UPPER/LOWER也按实际callback拥有签名；C++ registerFunction同名替换
不继承被替换函数的arity/参数转换/结果类型。未声明结果为UNKNOWN，显式AST
结果提示保留，分析不执行callback；有限验证见[R134](issue-review-r134-core-native-callback-ownership.md)。
`array_positions(array,needle)`收集全部匹配下标，返回INTEGER[]；例如
`array_positions('{1.00,2,1.0}'::numeric[],1::numeric)`得到`{1,3}`。无匹配/空
输入为`{}`，SQL NULL数组输入仍为SQL NULL，不提供start参数。真实Bind、数据
行与同名callee的验证范围见[R109](issue-review-r109-array-positions.md)。
通用复合/域多态和完整binary I/O仍未完成，已确认的数组binary结果与ARRAY
构造器规划问题也在该记录中列为独立待修复项。

<a id="network-address-text"></a>
### 把 IP 地址写成文字

直接查看一个主机地址时，结果可以省略末尾的前缀长度。转换成文字后，IPv4 主机地址会带上 `/32`，IPv6 主机地址会带上 `/128`。如果原来指定了其他前缀长度，转换后会保留它。

```sql
CREATE TABLE access_log (id integer PRIMARY KEY, address inet);
INSERT INTO access_log VALUES (1, '192.0.2.7'), (2, '::1'), (3, '192.0.2.7/24');
SELECT address, address::text AS address_text FROM access_log ORDER BY id;
```

| address | address_text |
|---|---|
| 192.0.2.7 | 192.0.2.7/32 |
| ::1 | ::1/128 |
| 192.0.2.7/24 | 192.0.2.7/24 |

`CAST(address AS varchar(10))` 先加上前缀长度，再保留前十个字符。第一行会得到 `192.0.2.7/`。 [测试结果](test-report.md#network-address-text-20261129)

<a id="text-function-address"></a>
#### 用 text() 导出地址

继续用上面的 `access_log` 表。下面两列都会依次返回 `192.0.2.7/32`、`::1/128` 和 `192.0.2.7/24`。地址是 NULL 时，两列也都是 NULL。

```sql
SELECT text(address) AS address_text, pg_catalog.text(address) AS builtin_text
FROM access_log ORDER BY id;
```

如果数据库中还有名为 `text` 的自定义函数，参数类型和 `search_path` 会影响选中哪一个。需要固定使用内置函数时，用上例第二列的写法。 [测试结果](test-report.md#text-function-address-20261129)

网络类型的格式、CAST源类型和协议验收范围见[R102输入检查](issue-review-r102-network-input-notation.md)
与[R101 MAC检查](issue-review-r101-macaddr-input-and-widths.md)，不能据类型存在
推断整个PostgreSQL网络函数族已完成。INET无掩码要求完整IPv4地址，`'10/8'`
是带掩码缩写；CIDR文本输入不允许非零host bits，`'10.1'`表示`10.1.0.0/16`。
MACADDR8接受六字节EUI-48时会插入FF:FE，而不是在末尾补零。文本列/参数可
通过显式CAST输入，typed TEXT不能直接当作网络列的隐式赋值。NAME→MAC源
身份已由[R103](issue-review-r103-macaddr-name-input.md)独立修复；typed
INET→CIDR及网络赋值/共同值转换已按[R104](issue-review-r104-network-value-conversions.md)
独立修复并经649/原738及41邻接验收；typed INET按掩码清除host bits，
共同型优选INET，反向边只用于explicit/assignment，不扩为普通隐式转换。
限定NAME→INET/CIDR已按独立[R105](issue-review-r105-network-name-input.md)
修复并验证；NAME同样只能显式CAST，不能直接隐式赋给网络列。整族兼容未完成。

---

## 3. 数据库操作

```sql
-- 创建数据库
CREATE DATABASE dbname;

-- 使用数据库
SET compatibility_mode = extended;
USE DATABASE dbname;

-- 删除数据库
DROP DATABASE dbname;

-- 删除数据库 (级联)
DROP DATABASE dbname CASCADE;

-- 查看所有数据库
SHOW DATABASES;
```

### schema 改名

管理员可以给空 schema 或只包含普通表、索引、普通视图和序列的 schema 改名。通过新名字访问其中的对象。自增列会继续生成编号，原来通过序列对象编号保存的默认值和视图也能继续使用。

```sql
ALTER SCHEMA sales RENAME TO sales_archive;
SELECT * FROM sales_archive.orders;
```

包含用户定义的类型或例程，以及有受影响的物化视图时，数据库会拒绝改名。如果旧视图只写了序列名，数据库又无法确定它原来引用的是哪一个序列，先用 `CREATE OR REPLACE VIEW` 保存带 schema 的序列名。显式转换成 `text` 的参数仍按查询时的名称查找，`search_path` 也继续使用会话原来的设置。回滚会恢复旧名称，已经取出的编号仍会保留。[兼容范围](compatibility-contract.md#schema-rename-contract) · [序列恢复验证](test-report.md#schema-rename-sequences-20261122)

---

## 4. 表操作

### 建表

普通表最多支持 1,600 列，实际能用多少列还取决于数据类型以及每行占用的空间。数据库把空值也算入固定宽度列的存储空间，因此很多宽列仍可能超出 8 KiB 数据页能容纳的行宽。使用 1,600 个 `INTEGER` 列已通过建表和读写测试。旧版只能打开最多 30 列的表定义，打开超过 30 列的表需要新版。每张表的外键数量和[每个外键的列数](#fk-count-20261226)分开计算。[宽表验证](test-report.md#wide-table-20261120)

在自动提交模式下，`CREATE TABLE IF NOT EXISTS` 发现已有表时直接跳过。新表的填充比例等设置也会先检查。需要创建新表时，数据库会在写入表文件或创建自增列的序列之前做好事务备份。[行为和性能对照](test-report.md#create-validate-before-backup-20261119)

显式事务里，普通建表会保存需要撤销的目录记录。如果还没提交就意外退出，重启会清理这个事务留下的新表，并保留先前已提交的数据。部分特殊建表仍使用整库事务备份。事务未结束期间，同一数据库里冲突的目录写入可能需要等待或在事务结束后重试。[恢复验证](test-report.md#ordinary-create-durable-undo-20261120)

如果待清理的新表位于外部表空间，而表空间里的数据库子目录不可用，启动会报错并保留新表的定义和清理记录。恢复原来的存储目录后再次启动，数据库会继续清理。[外部表空间恢复测试](test-report.md#external-create-recovery-20261120)

建表的恢复记录用完后，数据库会另存一份清理凭据。如果删除记录的过程被打断，下次启动会用凭据找回剩余文件并继续清理。已经提交或回滚的事务结果保持原样。[清理测试](test-report.md#create-undo-cleanup-20261120)

```sql
-- 基本建表
CREATE TABLE users (
    ID INT PRIMARY KEY,
    NAME VARCHAR(50) NOT NULL,
    EMAIL VARCHAR(100) UNIQUE,
    AGE INT DEFAULT 0,
    ACTIVE BOOLEAN DEFAULT TRUE
);

-- 自增列
CREATE TABLE items (
    ID INT GENERATED ALWAYS AS IDENTITY,
    LABEL TEXT
);

-- 或使用 SERIAL (兼容语法)
CREATE TABLE items (
    ID SERIAL PRIMARY KEY,
    LABEL TEXT
);

-- 临时表
CREATE TEMPORARY TABLE tmp_data (X INT, Y INT);
-- 临时表仅在当前连接可见，断开连接后自动清理；支持 ON COMMIT
-- PRESERVE ROWS/DELETE ROWS/DROP，完整 pg_temp schema/catalog/search_path
-- 语义尚未实现。服务器重启时会清理异常退出遗留的临时物理文件。

-- Unlogged 表 (不写 WAL)
CREATE UNLOGGED TABLE cache (KEY TEXT, VALUE TEXT);

-- 分区表
CREATE TABLE events (
    ID INT,
    EVENT_TIME TIMESTAMP
) PARTITION BY RANGE (EVENT_TIME);

-- List 分区
CREATE TABLE logs (
    ID INT,
    REGION TEXT
) PARTITION BY LIST (REGION);

-- Hash 分区
CREATE TABLE hash_tbl (
    ID INT,
    HASH_KEY TEXT
) PARTITION BY HASH (HASH_KEY);

-- OF type (typed table)
CREATE TABLE typed_tbl OF some_composite_type;

-- LIKE 复制表结构
CREATE TABLE users_copy (LIKE src INCLUDING ALL);
CREATE TABLE users_defaults (LIKE src INCLUDING DEFAULTS);
CREATE INDEX users_indexes (LIKE src INCLUDING INDEXES);
CREATE TABLE users_constraints (LIKE src INCLUDING CONSTRAINTS);
CREATE TABLE users_identity (LIKE src INCLUDING IDENTITY);

-- 建表时为后续更新留出页内空间
CREATE TABLE t (ID INT) WITH (FILLFACTOR = 90);
```

普通表建表时可指定 `FILLFACTOR`，范围是 10 到 100，默认是 100。比如 `90` 会给以后的更新预留约 10% 的页内空间。这个值会随表保存，重启后仍用于插入。已有表可用 `ALTER TABLE ... SET (FILLFACTOR = 90)` 修改，用 `RESET (FILLFACTOR)` 恢复默认值。这些操作影响后续写入，已经写好的页保持原来的布局。[填充比例测试](test-report.md#create-table-fillfactor-20261119)

临时表只在创建它的连接中使用。实例异常退出后，如果恢复日志能确认旧临时表的归属，启动时会跳过它的页数据并清理遗留文件。恢复后可以用同一个名字建表，已提交的普通表数据可以继续读取。[崩溃恢复测试](test-report.md#temporary-table-crash-recovery-20261119)

`pg_temp` 指向当前连接的临时模式。第一次创建临时对象并生效前，查询 `'pg_temp.orders'::text::regclass` 会返回 `3F000`。临时模式已有时，找不到表会返回 `42P01`，包括删掉最后一张临时表之后。撤销首次创建会让临时模式重新变成不可用。 [临时模式测试](test-report.md#lazy-temp-namespace-20261126)

执行 `SET search_path = pg_temp, public` 后，`SELECT current_schema` 会按需创建当前连接的临时模式并返回名称。把 `public` 放在前面时，查询返回 `public`。回滚首次初始化的事务会撤销这次创建。 [当前模式测试](test-report.md#current-schema-temp-20261126) · [回滚与重启测试](test-report.md#temp-schema-scoped-publication-20261126)

用 `SELECT pg_catalog.pg_my_temp_schema()` 查询当前连接的临时模式编号。尚未启用时返回 0。下面的语句列出可保留的模式，包括当前连接自己的临时模式。 [验证记录](test-report.md#temp-schema-inspection-20261126)

```sql
SELECT nspname FROM pg_catalog.pg_namespace
WHERE NOT pg_catalog.pg_is_other_temp_schema(oid)
ORDER BY nspname;
```

### 查看对象注释

用 `COMMENT ON` 保存说明，再用 `obj_description` 查模式、表、索引、视图、序列或类型的注释。用 `col_description` 按表编号和列号查列注释，列号可从 `pg_attribute.attnum` 取得。未设置注释时返回 `NULL`，用 `IS NULL` 或空字符串 `IS ''` 可以清除已有注释。 [测试报告](test-report.md#object-description-20261126)

```sql
CREATE SCHEMA shop;
COMMENT ON SCHEMA shop IS '存放订单和商品数据';

SELECT pg_catalog.obj_description(oid, 'pg_namespace') AS note
FROM pg_catalog.pg_namespace
WHERE nspname = 'shop';
```

也可以从只读的 `pg_catalog.pg_description` 读取已保存的对象编号、所属目录编号、子对象编号和注释。表注释的子对象编号为 0，列注释使用该列的编号。

可以用 `regclass` 确认实际查询的目录，也可以查看它的执行计划。

```sql
SELECT 'pg_catalog.pg_description'::regclass::oid;  -- 2609

EXPLAIN (COSTS OFF)
SELECT description
FROM pg_catalog.pg_description
WHERE objoid = 'shop.orders'::regclass::oid;
```

上例假设已经创建 `shop.orders`。需要避开同名的用户表时，写全 `pg_catalog.pg_description`。 [测试报告](test-report.md#description-relation-20261126)

如果想统计某张表和它的列一共有多少条注释，可以在同一次查询中分别统计。`classoid = 1259` 将查询限定在表等关系对象的注释上。

```sql
SELECT count(*) AS total,
       count(description) FILTER (WHERE objsubid > 0) AS column_notes
FROM pg_catalog.pg_description
WHERE objoid = 'shop.orders'::regclass::oid AND classoid = 1259;
```

`EXPLAIN` 中的 `Catalog Count` 表示数据库可以直接统计可见的注释记录。 [测试报告](test-report.md#description-count-20261126)

### 修改表

<a id="inherited-order-formulas"></a>
#### 总表和地区表使用不同的金额公式

下面这笔订单存放在地区表。金额是查询时计算的列（`VIRTUAL`），总表按小计加 10，地区表按小计加 20。

```sql
CREATE TABLE orders_total (
    subtotal integer, amount integer GENERATED ALWAYS AS (subtotal + 10) VIRTUAL
);
CREATE TABLE orders_east (
    amount integer GENERATED ALWAYS AS (subtotal + 20) VIRTUAL
) INHERITS (orders_total);
INSERT INTO orders_east (subtotal) VALUES (2);
SELECT amount FROM orders_total;  -- 12
SELECT amount FROM orders_east;   -- 22
```

如果两处定义都改用 `STORED`，写入地区表时就会存下 22，两条查询都返回 22。如果子表继承的两个父表给同一列定义了不同公式，请在建子表时明确写出公式。[对照测试](test-report.md#inherited-generation-dec01)

<a id="group-inherited-orders"></a>
#### 从总表按地区统计订单

下面五笔订单分散在总表、地区表和门店表。查总表时，相同地区的订单会合并计数。地区 1 和 2 各有两笔，还有一笔没有填写地区。

```sql
CREATE TABLE group_sales (id integer, region integer);
CREATE TABLE group_east () INHERITS (group_sales);
CREATE TABLE group_port () INHERITS (group_east);
INSERT INTO group_sales VALUES (1,1);
INSERT INTO group_east VALUES (2,2),(3,1);
INSERT INTO group_port VALUES (4,2),(5,NULL);

SELECT region, count(*) FROM group_sales GROUP BY region ORDER BY region NULLS LAST;
```

只统计直接写入总表的订单时，把 `FROM group_sales` 换成 `FROM ONLY group_sales`，结果只有地区 1 的一笔。需要先选定地区再计数时，可以在 `GROUP BY` 前写 `WHERE region = 1`。如果要保留地区 1，以及其他至少有两笔订单的地区，可以在分组后使用 `HAVING`。

```sql
SELECT region, count(*) FROM group_sales
GROUP BY region
HAVING region = 1 OR count(*) >= 2
ORDER BY region NULLS LAST;
```

这里返回地区 1 和地区 2，各两笔。分组时未填地区的订单会单独成组，判断它可以用 `HAVING region IS NULL`。[分组后筛选测试](test-report.md#inherited-having-dec01)

<a id="inherited-group-thresholds"></a>
#### 用各地区自己的最低笔数筛选

在上面的例子里，可以把最低笔数另存一张表。地区 1 至少要有两笔，地区 2 至少要有三笔。先按地区数订单，再从门槛表读取该地区的最低笔数。

```sql
CREATE TABLE group_targets (region integer PRIMARY KEY, min_orders integer);
INSERT INTO group_targets VALUES (1, 2), (2, 3);

SELECT s.region, count(*) FROM group_sales AS s
GROUP BY s.region
HAVING count(*) >= (
    SELECT t.min_orders FROM group_targets AS t WHERE t.region = s.region
)
ORDER BY s.region;
```

结果只留下地区 1 的两笔。未填写地区的订单找不到门槛，结果也不保留那一组。如果一个地区找到多条门槛，单值子查询会报错。该查询可直接运行，带这类子查询的继承分组暂不能用 `EXPLAIN` 检查。[子查询测试](test-report.md#inherited-having-subqueries-dec01)

<a id="inherited-order-rollups"></a>
#### 把总计放在地区统计后面

用同一张订单总表统计地区和总计。地区没填的一笔订单和最后五笔的总计，地区列都为空。用 `GROUPING` 排序时，两行会放在正确的位置。

```sql
SELECT s.region, count(*) FROM group_sales AS s
GROUP BY ROLLUP(s.region)
ORDER BY GROUPING(s.region), s.region NULLS LAST;
```

结果依次是地区 1 的两笔、地区 2 的两笔、未填地区的一笔，以及总计五笔。这里不必把 `GROUPING(s.region)` 写进结果。想在列表中标出总计，可以加一列 `GROUPING(s.region) AS is_total`，总计这一行是 1，其他行是 0。末尾加 `LIMIT 2 OFFSET 2` 会跳过两个已填写的地区，只返回未填地区和总计。[排序和分页测试](test-report.md#inherited-rollup-order-dec01)

<a id="inherited-group-sort-work-mem"></a>
#### 控制订单统计排序用多少内存

可以在事务里给排序设置一个临时的内存额度。下面的查询仍然按同样的顺序返回各地区和总计。事务结束后会恢复之前的设置。

```sql
BEGIN;
SET LOCAL work_mem = '64kB';
EXPLAIN (ANALYZE, FORMAT JSON, COSTS OFF, TIMING OFF)
SELECT s.region, count(*) FROM group_sales AS s
GROUP BY ROLLUP(s.region)
ORDER BY GROUPING(s.region), s.region NULLS LAST;
COMMIT;
```

这个小例子里，排序步骤显示 `"sortMethod": "memory"`。结果较大且超出额度时，排序会分批写临时文件，计划显示 `"sortMethod": "external merge"`。普通 `EXPLAIN` 不执行查询，不会创建这些文件。这个额度约束的是排序步骤，不是整个查询的内存总量。读表和汇总本身仍可能使用额外内存。[内存和磁盘对照](test-report.md#inherited-group-spill-dec01)

查询写出的临时文件不是表数据。正常结束或取消查询会关闭这些文件。新版优先使用无名文件，强制退出后由操作系统释放。[临时文件与重启](PACKAGING.md#query-scratch-cleanup)

<a id="disk-sort-pages"></a>
#### 只取一页时，减少排序写临时文件

例如在上面的排序语句后加 `LIMIT 4 OFFSET 13`，排序只需要前 17 行。如果必须使用临时文件，每批数据、每次合并都只留最靠前的 17 行，因为更靠后的行不可能进入全体前 17 行。数据库仍会读完该读的数据并计算排序值。没有指定取多少行，或要求保留和末行并列的结果时，不能这样缩短每批数据。[分页实测](test-report.md#disk-sort-page-prefix)

<a id="explain-inherited-groups"></a>
#### 查看按地区统计时用了哪些表

用上面的订单表运行这条命令，会执行统计并显示计划。这个例子读取五笔订单，得到三组，然后跳过第一组并返回一组。

```sql
EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF)
SELECT region, count(*) FROM group_sales
GROUP BY region
ORDER BY region NULLS LAST
LIMIT 1 OFFSET 1;
```

`Append` 列出参与统计的表，`GroupAggregate` 显示分页前有三组，末尾的 `Actual rows: 1` 表示查询实际返回一组。只查看计划时可以去掉 `ANALYZE`，这时不会读取订单或执行筛选里的序列函数。[验证结果与适用范围](test-report.md#explain-inherited-groups-dec01)

<a id="zero-column-writes"></a>
#### 没有列的表怎样写入数据

删除最后一列会保留已有记录。下面先写入两条记录，删掉最后一列，再写入一条。最后的查询返回 3。

```sql
CREATE TABLE visits (note text);
INSERT INTO visits VALUES ('first'), ('second');
ALTER TABLE visits DROP COLUMN note;
INSERT INTO visits DEFAULT VALUES;
SELECT count(*) FROM visits;
```

也可以直接用 `CREATE TABLE visits ()` 创建这样的表。`INSERT INTO visits SELECT FROM other_table` 会为来源查询的每一行写入一条记录。`DELETE FROM visits RETURNING 1 AS removed` 每删除一行就返回一个 1。对没有列的表单写 `RETURNING *` 会报错，因为没有可以返回的列。

<a id="dropped-column-numbers"></a>
#### 删列后查看剩下的列

例如，订单表原来有订单号、备注和金额三列。删除备注，再用同名列存放新备注，可以执行下面的 SQL。

```sql
CREATE TABLE orders_example (id integer, note text, amount integer DEFAULT 0);
ALTER TABLE orders_example DROP COLUMN note;
ALTER TABLE orders_example ADD COLUMN note text;
SELECT attnum, attname FROM pg_catalog.pg_attribute
WHERE attrelid = 'orders_example'::regclass AND attnum > 0 AND NOT attisdropped
ORDER BY attnum;
```

结果依次是 `(1, id)`、`(3, amount)`、`(4, note)`。金额沿用自己的默认值。普通查询只返回现有的列，查询系统目录时可以用 `attisdropped` 找到已删除的位置。一张表最多编号到 1,600，其中包括已经删除的位置。升级前已经被旧版本重新编过号的列，会沿用升级时已有的编号。

如需回到旧版，请恢复升级前的备份。实测旧程序在新库上加列会重新编号，保留有数组列的测试库还会在旧程序启动时被拒绝。

用 `ALTER TABLE IF EXISTS shop.orders ADD COLUMN archived boolean` 加列时，如果 `orders` 不存在，数据库会发出提示并跳过。删列时也可以用 `ALTER TABLE shop.orders DROP COLUMN IF EXISTS archived` 跳过不存在的列。 [修改表测试](test-report.md#alter-if-exists-20261126)

用 `ALTER TABLE IF EXISTS shop.orders RENAME TO archived_orders` 改表名。原表不存在时会发出提示并跳过。新名字已被占用时仍会报错。新名字只写表名，表继续留在原来的模式里。改表名需要单独一条语句。临时表可写成 `ALTER TABLE pg_temp.orders RENAME TO archived_orders`。 [改表名测试](test-report.md#rename-name-checks-20261126)

用 `ALTER TABLE ... RENAME COLUMN` 改列名时，已有的检查约束和生成列表达式会使用新列名。比如把 `"数量"` 改成 `"订购数量"` 后，正数检查和用数量计算的列仍会生效。双引号保留大小写，`"D"` 和 `d` 可以是不同的列。[改名和回滚测试](test-report.md#rename-quoted-column-references-20261122)

```sql
-- 添加列
ALTER TABLE users ADD COLUMN PHONE VARCHAR(20);
ALTER TABLE users ADD COLUMN SCORE INT DEFAULT 0;

-- 添加列 (IF NOT EXISTS)
ALTER TABLE users ADD IF NOT EXISTS PHONE VARCHAR(20);

-- 删除列
ALTER TABLE users DROP COLUMN PHONE;
ALTER TABLE users DROP IF EXISTS PHONE;

-- 修改列类型
ALTER TABLE users ALTER COLUMN AGE TYPE BIGINT;
ALTER TABLE users ALTER COLUMN AGE SET DATA TYPE VARCHAR(10);

-- 设置/删除默认值
ALTER TABLE users ALTER COLUMN AGE SET DEFAULT 18;
ALTER TABLE users ALTER COLUMN AGE DROP DEFAULT;

-- 设置/删除 NOT NULL
ALTER TABLE users ALTER COLUMN AGE SET NOT NULL;
ALTER TABLE users ALTER COLUMN AGE DROP NOT NULL;

-- 重命名列
ALTER TABLE users RENAME COLUMN AGE TO USER_AGE;
ALTER TABLE users RENAME COLUMN AGE TO USER_AGE; -- IF EXISTS

-- 重命名表
ALTER TABLE users RENAME TO app_users;

-- 添加约束
ALTER TABLE users ADD CONSTRAINT CHK_AGE CHECK (AGE >= 0);
ALTER TABLE users ADD PRIMARY KEY (ID);
ALTER TABLE users ADD UNIQUE (EMAIL);
ALTER TABLE users ADD FOREIGN KEY (DEPT_ID) REFERENCES depts(ID);
ALTER TABLE users ADD CONSTRAINT EXCL_EMAIL EXCLUDE USING btree (EMAIL WITH =);

-- 删除约束
ALTER TABLE users DROP CONSTRAINT CHK_AGE;
ALTER TABLE users DROP CONSTRAINT IF EXISTS CHK_AGE;
ALTER TABLE users DROP CONSTRAINT EXCL_EMAIL;

-- 重命名约束
ALTER TABLE users RENAME CONSTRAINT CHK_AGE TO CHK_USER_AGE;

-- SET / RESET storage 参数
ALTER TABLE users SET (FILLFACTOR = 80);
ALTER TABLE users RESET (FILLFACTOR);

-- 修改 replica identity
ALTER TABLE users REPLICA IDENTITY DEFAULT;
ALTER TABLE users REPLICA IDENTITY FULL;
ALTER TABLE users REPLICA IDENTITY USING INDEX idx_name;

-- CLUSTER ON / SET WITHOUT CLUSTER
ALTER TABLE users CLUSTER ON idx_name;
ALTER TABLE users SET WITHOUT CLUSTER;

-- ENABLE/DISABLE TRIGGER
ALTER TABLE users DISABLE TRIGGER trigger_name;
ALTER TABLE users ENABLE TRIGGER trigger_name;

-- ROW LEVEL SECURITY
ALTER TABLE users ENABLE ROW LEVEL SECURITY;
ALTER TABLE users FORCE ROW LEVEL SECURITY;

-- SET SCHEMA
ALTER TABLE users SET SCHEMA new_schema;

-- SET TABLESPACE
-- 先执行 CREATE TABLESPACE name LOCATION 'absolute/path'
ALTER TABLE users SET TABLESPACE my_space;

-- SET LOGGED / UNLOGGED
ALTER TABLE users SET LOGGED;
ALTER TABLE users SET UNLOGGED;

-- ALTER COLUMN SET STATISTICS
ALTER TABLE users ALTER COLUMN AGE SET STATISTICS 500;

-- INHERIT / NO INHERIT (表继承)
ALTER TABLE child INHERIT parent;
ALTER TABLE child NO INHERIT parent;

-- ATTACH / DETACH PARTITION
ALTER TABLE events ATTACH PARTITION events_p2024 FOR VALUES FROM ('2024-01-01') TO ('2025-01-01');
ALTER TABLE events DETACH PARTITION events_p2024;

-- SET DEFAULT VALUES
ALTER TABLE users ALTER COLUMN ID SET DEFAULT 42;
```

普通非分区表的单列文本主键允许多个值共享长前缀，所测外键按完整值接受或拒绝引用。R137 的原候选及其专项验证仍暂缓。[单列文本主键测试](test-report.md#long-text-primary-keys-20261123) · [R137 历史记录](issue-review-r137-foreign-key-full-value.md)

<a id="alter-indexed-array-type"></a>
### 扩大整数清单的取值范围

已有整数清单时，可以换成能存更大整数的类型，索引会跟着更新。下面第一条记录的下标仍从 `0` 开始，中间的空项也保留。

```sql
CREATE TABLE sensor_readings (id integer PRIMARY KEY, samples integer[]);
CREATE INDEX sensor_samples ON sensor_readings (samples);
INSERT INTO sensor_readings VALUES (1, '[0:2]={4,NULL,7}');
ALTER TABLE sensor_readings ALTER COLUMN samples TYPE bigint[];
INSERT INTO sensor_readings VALUES (2, ARRAY[2147483648::bigint]);
SELECT id, samples FROM sensor_readings ORDER BY id;
```

如果现在改回 `integer[]`，第二条里的数字放不下，转换会失败，表仍为 `bigint[]`。修改需要重写受影响的表和索引。[测试范围](test-report.md#indexed-array-rewrite-20261211)

### 用多列一起区分记录

在普通非分区表上，可以用店铺编号和订单号一起区分订单。不同店铺可以使用相同的订单号。插入或修改订单时，两个编号都相同才会触发主键重复错误。

```sql
CREATE TABLE shop_orders (
    shop_code text,
    order_number integer,
    PRIMARY KEY (shop_code, order_number)
);
INSERT INTO shop_orders VALUES ('north', 42), ('south', 42);
SELECT * FROM shop_orders WHERE shop_code = 'north' AND order_number = 42;
```

主键各列为 `text`、`varchar` 或有符号整数，且查询给出每一列的等值条件时，数据库可以先用索引缩小范围，再核对完整键和其他条件。

如果最后一列是有符号整数，在前面每列都给出等值条件时，查询可以只读最后一列的一段范围。只给前面的等值条件时，也可以定位这组记录。命中较多时根据扫描成本选择读表。使用忽略大小写的比较规则或读取旧事务快照时回到表扫描。旧库可运行 `REINDEX TABLE shop_orders;` 获得范围查询所需的索引格式。[索引格式](PACKAGING.md#复合主键索引格式) · [查询测试](test-report.md#composite-primary-range-20261123)

```sql
SELECT * FROM shop_orders
WHERE shop_code = 'north' AND order_number BETWEEN 100 AND 110
ORDER BY order_number;
```

当查询只按主键最后一列排序，且前面的主键列都有等值条件时，可以直接使用该组记录的索引顺序。比如下面的查询可以从最大订单号开始找，读够七条后跳过前两条。店里有几千笔订单时也可以这样找。

```sql
SELECT order_number FROM shop_orders
WHERE shop_code = 'north'
ORDER BY order_number DESC LIMIT 5 OFFSET 2;
```

如果订单表还有 `note` 备注列，像 `AND length(note) > 2` 这样的筛选可以在按订单号读取时完成。前一批订单不够凑成一页时，数据库可以从刚读过的位置继续找。找到一页或读到这家店的最后一笔后便结束。当订单分散在很多地方、继续查找的成本过高，或者查询使用旧事务快照时，数据库仍可扫描表并排序。[筛选和分页验证](test-report.md#composite-primary-refill-20261123)

扫描普通表时，`length(note) > 2 AND order_number > 0` 这类条件可以在组装查询结果前检查。比如 `SELECT count(*)` 仍会查看所有对当前事务可见的记录，只有符合条件的行才进入计数。[筛选验证](test-report.md#ordinary-stored-predicate-20261123)

### 删除表

```sql
DROP TABLE users;
DROP TABLE IF EXISTS users;
DROP TABLE users CASCADE;
```

普通继承表可以一起删除。比如 `DROP TABLE orders, regional_orders` 同时指定父表和它唯一的子表，两张表都能删除。只写父表并加上 `CASCADE` 会连同继承它的各层子表一起删除。请留意依赖这些表的视图也会删除，其他表中引用它们的外键会解除。[删除与恢复测试](test-report.md#drop-inherited-group)

### 截断表

```sql
TRUNCATE TABLE users;
TRUNCATE TABLE users, logs, cache;
TRUNCATE ONLY users;
TRUNCATE TABLE parent RESTRICT;
TRUNCATE TABLE parent RESTART IDENTITY CASCADE;
```

`RESTRICT` 是默认行为：如果有外键依赖，语句会在任何表修改前失败；`CASCADE` 会递归截断外键依赖表。`RESTART IDENTITY` 重置被截断表的 identity 序列，`ONLY` 不扩展到继承子表。

比如订单明细表用外键引用订单表，而归档明细表只继承明细表的列。执行 `TRUNCATE orders CASCADE` 会清空订单和明细，归档明细会保留。可以对每张表单独指定范围。例如 `TRUNCATE ONLY orders, shipments *` 只清空订单表本身，同时清空发货表及其各层子表。如果误选普通视图、物化视图、序列或索引，命令会返回 `42809`，同一命令选中的表也会保留数据。`TRUNCATE ONLY` 不能单独清空分区父表。[继承表测试](test-report.md#truncate-cascade-inheritance) · [对象类型测试](test-report.md#truncate-table-kinds)

子表仍继承某一列时，直接删除或改名该列会返回 `42P16`。给表增加父表时，直接或间接继承自身会返回 `42P07`。删除仍有子表的父表时，`DROP TABLE ... RESTRICT` 会返回 `2BP01`。[继承关系示例与测试](test-report.md#inheritance-parent-ddl)

清空父表和子表前，数据库会检查保存的继承关系。如果同一条关系重复，或两个父表占用同一个父表编号，命令会返回 `XX001` 并保留数据。[恢复测试](test-report.md#truncate-inheritance-graph-recovery)

<a id="grant-table-truncate-privilege"></a>
#### 只授权清空指定表

示例让值班角色清空导入暂存表，不授予查询或逐行删除权限。最后撤销授权。

```sql
CREATE TABLE import_staging (id int);
INSERT INTO import_staging VALUES (1);
CREATE ROLE import_cleaner;
GRANT TRUNCATE ON TABLE import_staging TO import_cleaner;
SET ROLE import_cleaner;
TRUNCATE TABLE import_staging;
RESET ROLE;
REVOKE TRUNCATE ON TABLE import_staging FROM import_cleaner;
```

显式列出的表和由外键 `CASCADE` 加入的表都要有清空权限。自动包含的继承子表不另查它自己的权限。如果还要用 `RESTART IDENTITY` 重置编号，执行角色还要拥有相应序列。`TRUNCATE` 也可以作为新建表的默认权限授予角色。[测试范围](test-report.md#truncate-privilege-20261211)

### 清理表占用的空间

`VACUUM` 清理删除或更新留下的空间，供这张表后续写入时复用。没有额外存放长值时，可以省掉查找这些值的第二遍扫描。有外置长值时，数据库检查哪些值还被引用，再清理失去引用的值。

普通插入和更新复用一整块空闲页时，先通过页分配器取出该页，再进行首次写入。 [复用及重启测试](test-report.md#heap-page-reclaim-20261127)

常用的写入位置放不下记录时，可以在查找旧页前直接从空闲清单取出一页。没有可取的空页时，数据库会跳过本次运行已确认空间不足的页，再检查其他页，之后才考虑扩展文件。重新打开旧库时，仍可检查没有记录剩余空间的页。 [缓冲区读取测试](test-report.md#direct-reclaimed-page-write-20261127) · [旧库复用测试](test-report.md#observed-heap-space-20261127)

```sql
CREATE TABLE vacuum_example (id integer PRIMARY KEY, note text);
INSERT INTO vacuum_example VALUES (1, '保留'), (2, '删除'), (3, NULL);
DELETE FROM vacuum_example WHERE id = 2;
VACUUM vacuum_example;
SELECT id, note FROM vacuum_example ORDER BY id;
```

这个查询返回 `1, 保留` 和 `3, NULL`。[验证范围](test-report.md#vacuum-empty-toast-20261118)

### 分开清理主表和长值

普通 `VACUUM` 默认处理主表和单独存放的长值。可以关闭任一阶段。如果只清理长值，数据库仍可能读取主表来确认哪些值在使用，但只回收长值占用的空间。两个阶段都关闭时，仍可用 `ANALYZE` 更新查询统计。

```sql
VACUUM (PROCESS_TOAST FALSE) vacuum_example;
VACUUM (PROCESS_MAIN FALSE) vacuum_example;
VACUUM (PROCESS_MAIN FALSE, PROCESS_TOAST FALSE, ANALYZE) vacuum_example;
```

`VACUUM FULL` 默认重写主表、已有的长值文件及相应索引，回收删除或更新空出来的磁盘空间。两组文件在同一次事务中替换。可用第二条命令只整理长值文件。

```sql
VACUUM FULL vacuum_example;
VACUUM (FULL, PROCESS_MAIN FALSE) vacuum_example;
```

`FULL` 要求 `PROCESS_TOAST` 保持开启。`PARALLEL 0` 可以和 `FULL` 一起使用，指定正数则会在开始整理前报错。普通清理接受 0 到 1,024 的并行工作数，实际工作数取决于可扫描的数据页。如果表没有长值文件，只整理长值的命令会正常结束。重写需要独占目标表，清理应在事务块之外运行。一个数据目录由一个服务端进程管理。[部署说明](PACKAGING.md#服务端部署形态) · [普通清理测试](test-report.md#vacuum-process-options-20261118) · [合并重写测试](test-report.md#vacuum-combined-full-20261119)

重写时，数据库会记录新文件中各页剩余的空间，按原有的页号顺序选择第一个够用的页。遇到较短的记录，仍能把它放回前面有空位的页。

### 只更新指定列的统计

改动集中在某些列时，可以在表名后写出列名。查询用的其他列统计会保留。如果要在清理表之后更新统计，在 `VACUUM` 中打开 `ANALYZE`。

```sql
ANALYZE vacuum_example (note);
VACUUM (ANALYZE) vacuum_example (id, note);
```

一条命令可接多个以逗号分隔的表。每张表可指定自己的列，省略列名就更新全表列统计。若 `VACUUM (FULL, ANALYZE)` 中某个列名有误，重写阶段仍可能已完成。需要统计多列组合起来的值时，可以用项目扩展 `ANALYZE TABLE ... COLUMNS`。[测试报告](test-report.md#vacuum-target-columns-20261119)

### 查看表维护进度

普通清理、统计更新和重写分别在三个视图中显示。可以在另一个连接执行下面的查询。命令完成后，对应行会消失。

```sql
SELECT pid, relid, phase, heap_blks_total, heap_blks_scanned
FROM pg_catalog.pg_stat_progress_vacuum;

SELECT pid, relid, phase, child_tables_total, child_tables_done,
       sample_blks_total, sample_blks_scanned
FROM pg_catalog.pg_stat_progress_analyze;

SELECT pid, relid, command, phase, heap_tuples_written
FROM pg_catalog.pg_stat_progress_cluster;
```

`VACUUM FULL` 在第三个视图显示。发起命令的角色、拥有该角色权限的用户、管理员及有 `pg_read_all_stats` 权限的用户可查看详情。其他用户看到进程号和数据库名。项目暂时没有数据库编号，`datid` 返回 SQL `NULL`。可用 `SELECT *`、列投影和简单 `WHERE` 查看这些视图。

扫描分区表时，`ANALYZE` 的阶段显示为 `acquiring inherited sample rows`。`child_tables_total` 和 `child_tables_done` 是本次要读取和已读完的分区数。两列采样页数统计在开始读取下一个分区时重新计数。项目通过父表管理这些分区文件，`current_child_table_relid` 显示为 `0`。

---

## 5. 数据操作 (DML)

### 插入

```sql
INSERT INTO users (ID, NAME, AGE) VALUES (1, 'Alice', 25);
INSERT INTO users (ID, NAME) VALUES (2, 'Bob');
INSERT INTO users VALUES (3, 'Charlie', 30);

-- 多行插入
INSERT INTO users (ID, NAME) VALUES
    (4, 'Dave'),
    (5, 'Eve'),
    (6, 'Frank');

-- INSERT INTO ... SELECT
INSERT INTO users_backup SELECT * FROM users WHERE AGE > 20;

-- ON CONFLICT (UPSERT；当前 AST 路径为显式匹配单列/复合主键或 UNIQUE 约束 target + 常量或只引用 excluded 的受限标量表达式 SET/WHERE)
INSERT INTO users (ID, NAME, AGE) VALUES (1, 'Alice Updated', 26)
    ON CONFLICT (ID) DO UPDATE SET NAME = 'Alice Updated', AGE = 26;

-- DEFAULT VALUES
INSERT INTO users DEFAULT VALUES;

-- OVERRIDING
INSERT INTO users (ID, NAME) OVERRIDING SYSTEM VALUE VALUES (10, 'Test');

-- RETURNING
INSERT INTO users (ID, NAME) VALUES (100, 'New') RETURNING ID, NAME;
```

批量 `INSERT` 和 `COPY FROM STDIN` 可以在一条语句里沿用同一份表定义。每行仍单独填入默认值并检查约束。此后修改列定义或自定义类型的默认值，下一条写入会读取更新后的定义。 [批量写入测试](test-report.md#batch-insert-schema-20261127)

### 向分区表写入

对于已准备好各个分区的持久表，可以对父表执行 `INSERT`。数据库按分区键把每行写入对应的分区。单独执行的插入会自动提交，也可以用 `BEGIN`、`COMMIT`、`ROLLBACK` 和 `ROLLBACK TO SAVEPOINT` 管理一批写入。一行找不到匹配的范围或列表分区，且没有默认分区时，整条插入语句失败并返回 `23514`。

目前适用于记录写入日志且无索引、主键、唯一约束、外键、排斥约束或可延迟约束的分区表。独立子表的 `CREATE TABLE ... PARTITION OF` 和含分区写入的两阶段提交仍待支持。[插入测试](test-report.md#transactional-partition-insert-20261122) · [修改分区表中的记录](#修改分区表中的记录) · [删除分区表中的记录](#删除分区表中的记录)

<a id="default-function-scope"></a>
#### 给每笔订单填默认值，查询时再统计订单总数

下面省略了两笔订单的数量。每笔会自动填 1，最后的查询会返回 2 笔订单、共 2 件商品。

```sql
CREATE TABLE shop_orders (id integer PRIMARY KEY, quantity integer DEFAULT 1);
INSERT INTO shop_orders (id) VALUES (1), (2);
SELECT count(*) AS orders, sum(quantity) AS items FROM shop_orders;
```

普通列的默认值需要能为一行提供一个值。写 `DEFAULT count(*)` 会在建表时收到错误 42803，写 `DEFAULT row_number() OVER ()` 会收到 42P20，写 `DEFAULT generate_series(1, 3)` 会收到 0A000。已有表执行 `ADD COLUMN` 或 `ALTER COLUMN … SET DEFAULT` 时也会检查。同名的自定义普通函数可以用明确的模式名调用。更多写法及仍待支持的函数见测试报告。 [测试结果](test-report.md#default-functions-20261128)

<a id="skip-existing-column"></a>
#### 重复运行加列命令

如果更新脚本可能运行多次，可以写 `ADD COLUMN IF NOT EXISTS`。下面的订单表已经有数量列，再次添加时会收到一条提示。插入订单后，返回的数量仍是原来设定的 5。

```sql
CREATE TABLE migration_order (id integer, qty integer DEFAULT 5);
ALTER TABLE migration_order ADD COLUMN IF NOT EXISTS qty integer DEFAULT 8;
INSERT INTO migration_order (id) VALUES (1) RETURNING qty;
```

要让以后的订单默认购买 8 件，可以执行 `ALTER TABLE migration_order ALTER COLUMN qty SET DEFAULT 8`。

<a id="column-default-inputs"></a>
#### 默认值和计算列怎么选

不给某一列赋值时，可以用 `DEFAULT 7` 填入固定数量，也可以用 `DEFAULT CURRENT_DATE` 填入当天的日期。默认值不能读取同一行的数量、单价或子查询。`CREATE TABLE`、`ADD COLUMN` 和 `ALTER COLUMN … SET DEFAULT` 遇到这种定义会报错 `0A000`。

订单金额需要读取同一行的数量和单价，可以这样建表。

```sql
CREATE TABLE order_total (
    quantity integer,
    unit_price integer,
    amount integer GENERATED ALWAYS AS (quantity * unit_price) STORED
);
INSERT INTO order_total (quantity, unit_price) VALUES (3, 7) RETURNING amount;
```

返回的金额是 21。已经声明为自动编号或计算列的字段，不能再设置或删除普通默认值。 [验证范围与已知差异](test-report.md#column-default-rules-20261128)

<a id="expression-defaults"></a>
#### 用算式填写默认值

插入一行时，数据库先用 `3+4` 填入默认数量，再把数量加一存进计算列。第二列的名字恰好是星号，引用它时要加双引号。

```sql
CREATE TABLE stock_example (
    id integer PRIMARY KEY,
    "*" integer DEFAULT (3+4) CHECK ("*" > 0),
    next_number integer GENERATED ALWAYS AS ("*"+1) STORED
);
INSERT INTO stock_example (id) VALUES (1) RETURNING "*", next_number;
```

返回的两列分别是 7 和 8。把星号列改为 9 后，计算列会变成 10。一次写入很多个算式默认值的耗时见[性能报告](performance-report-2026-10-30.md#expression-default-cost-20261128)。

<a id="literal-column-defaults"></a>
#### 一次写入多个固定默认值

用 `DEFAULT` 为列指定固定值后，插入时可以只写有变化的列。例如下面的语句只给订单号赋值，数量和备注会自动填入。

```sql
CREATE TABLE supply_order (id integer, qty integer DEFAULT 7, note text DEFAULT '');
INSERT INTO supply_order (id) VALUES (41) RETURNING id, qty, note;
```

结果中的数量是 7，备注是空字符串。直接给可空列写入 `NULL` 会保留空值。在多列都使用固定整数默认值的测试中，写入耗时明显下降。具体耗时见[性能报告](performance-report-2026-10-30.md#literal-default-cost-20261128)。

### 插入时如何找空位

插入记录时，数据库先尝试空闲空间记录推荐的页。推荐页忙或空间不够时，会尝试下一个推荐页和表的最后一页。这些尝试不会等待页锁，拿到锁后会核对实际空间和 `fillfactor` 要为更新预留的空间。找不到合适的页时，继续逐页查找，必要时增加数据页。[锁页与恢复测试](test-report.md#insert-page-choice-20261119)

确定记录的页号和槽号后，数据库把它们连同新记录写入恢复日志，再更新共享缓冲页。如果日志写入失败，原数据页和主键索引保留原样。 [插入故障与恢复测试](test-report.md#heap-tuple-insert-20261127)

### 更新

```sql
UPDATE users SET AGE = 26 WHERE ID = 1;
UPDATE users SET AGE = AGE + 1 WHERE NAME LIKE 'A%';
UPDATE users SET NAME = 'Bob Updated', AGE = 31 WHERE ID = 2;

-- UPDATE FROM (多表更新)
UPDATE users SET AGE = orders.derived_age
FROM orders WHERE users.ID = orders.user_id;

-- RETURNING
UPDATE users SET AGE = 18 WHERE AGE < 18 RETURNING *;
```

<a id="update-and-delete-inherited-records"></a>
#### 修改总表和子表里的记录

一笔订单可以存在地区子表里。对总表执行更新或删除时，默认也会处理子表。加上 `ONLY`，就只处理命令里写明的那张表。

```sql
CREATE TABLE shipment_orders (id integer, quantity integer);
CREATE TABLE east_shipments (district text) INHERITS (shipment_orders);
INSERT INTO shipment_orders VALUES (1, 2);
INSERT INTO east_shipments VALUES (2, 4, 'east');

UPDATE shipment_orders SET quantity = quantity + 1
WHERE id = 2 RETURNING id, quantity;

DELETE FROM ONLY shipment_orders WHERE id = 2;
DELETE FROM shipment_orders WHERE id = 2 RETURNING id;
```

更新返回订单 2，数量从 4 改成 5。第一条删除返回 `DELETE 0`，因为订单 2 不在总表里。第二条删除返回订单 2。子表即使同时继承多个上级，每笔记录也只处理一次。若某张子表的检查条件拒绝修改，前面已改过的记录也会撤销。[验证范围](test-report.md#inherited-table-writes-20261201)

<a id="write-by-primary-key"></a>

带 `WITH` 的更新和删除也可以按整数主键范围找目标行。下面假定 `orders.id` 是整数主键。

```sql
WITH adjustment AS (SELECT 1 AS delta)
UPDATE orders
SET quantity = quantity + (SELECT delta FROM adjustment)
WHERE id BETWEEN 21 AND 28
RETURNING id, quantity;
```

通过 SQL `PREPARE` 和 `EXECUTE` 修改具有复合主键的表时，受支持的完整主键等值条件也能用索引定位。数据库仍按本次传入的值核对条件，旧快照等情形会读表核对记录。 [测试报告](test-report.md#bound-mutation-key-20261128)

如果订单表的主键由 `shop` 和 `id` 组成，数据库可以按这两列找到订单，再核对状态。像 `status = 'pending'` 这样的简单条件写在主键条件前后都可以。用 `DELETE` 删除时也支持这种写法。 [测试报告](test-report.md#composite-mutation-filter-20261128)

```sql
UPDATE orders SET status = 'shipped'
WHERE shop = 'north' AND id = 42 AND status = 'pending';
```

参考另一张表时也可先查找这个目标。下面从修正表取数量，并用完整主键定位订单。`DELETE ... USING` 同样支持。在当前事务快照下，如果索引确认这个订单不存在，数据库只需检查表中是否还有一笔可见订单。有可见订单时仍会读取修正清单，包括清单中可能报错的计算。空表会跳过只读的清单查询。如果清单由带 `INSERT` 的 `WITH` 子句生成，即使外层删除零行，插入也会随事务提交或回滚。 [测试报告](test-report.md#joined-composite-miss-20261128)

```sql
UPDATE orders AS t SET quantity = s.quantity FROM order_corrections AS s
WHERE t.shop = 'north' AND t.id = 42 AND s.shop = t.shop AND s.id = t.id;
```

<a id="describe-write-results"></a>

客户端可以在执行写入前询问会返回哪些列。例如，按修正清单更新订单时，下面这条语句返回订单号和修正后的数量。即使清单没有命中任何订单，客户端也可以先取得这两列的名称和类型。仅询问列信息不会更新订单，也不会执行返回值里的取号函数。

```sql
UPDATE orders AS t SET quantity = s.quantity
FROM order_corrections AS s
WHERE t.shop = s.shop AND t.id = s.id
RETURNING t.id, s.quantity AS corrected_quantity;
```

通过 PostgreSQL 扩展查询协议使用 `Describe` 时，已准备的语句提供列说明，已绑定的语句还会注明每列采用文本或二进制格式。直接返回表列时可取得来源表和列号，计算列的来源编号为零。[协议用例](test-report.md#returning-describe-20261128)

如果修正清单本身包含店铺和订单号，可以按清单一次更新多笔订单。下例把订单数量改为清单里的数量，跳过数量为负的修正。每笔订单最多修改一次。如果要求每次都采用同一条修正，应让每个店铺的每个订单号在清单中只出现一次。

```sql
UPDATE orders AS t SET quantity = s.quantity
FROM order_corrections AS s
WHERE t.shop = s.shop AND t.id = s.id AND s.quantity >= 0;
```

主键中的一部分也可以写成固定值。当前快照能使用完整复合主键索引、比较采用受支持的文本或整数相等规则时，可以按清单定位。数据库按 `work_mem` 估算能保存多少个键和匹配位置。超过这个数量、清单里的键含有 SQL NULL，或需要先执行可能报错的条件时，数据库会按原有顺序逐行检查。 [测试报告](test-report.md#joined-source-key-20261128)

更新普通表时，已经单独存放的大字段只要内容完全相同，新旧记录就可以共用原来的值。例如给文章增加一次阅读量时，数据库可以保留已经保存的正文。SQL 写法和事务行为与一般更新相同。 [测试报告](test-report.md#toast-update-reuse-20261127)

对普通表执行 `UPDATE articles SET views = views + 1 WHERE id = 42 RETURNING views` 时，如果语句和表的约束都无需读正文，数据库可以直接沿用已经存放的大段 `text`。使用 `RETURNING body` 时会正常读取正文。CHECK、外键、生成列、触发器和逻辑复制仍能获取它们需要的完整数据。 [测试报告](test-report.md#projected-update-toast-20261127) · [性能报告](performance-report-2026-10-30.md#projected-update-toast-cost-20261127)

`UPDATE ... RETURNING` 可以返回修改前后的值。例如用 `RETURNING OLD.n, NEW.n` 查看计数变化。收集更新结果时，数据库可以复用已经读取的未改动大字段。 [测试报告](test-report.md#toast-update-result-20261127)

更新生成的新记录与旧记录位于同一页时，数据库在一份日志页镜像中保存两处变化。新记录移到另一页时，两页分别记录。 [恢复验证](test-report.md#same-page-update-wal-20261127)

### 修改分区表中的记录

已有范围、列表或哈希分区的部分持久表可以执行单表 `UPDATE`。修改分区键后，数据库会把记录移到对应的分区。找不到目标分区时，整条语句回滚并返回 `23514`。假如 `events` 已经按 `bucket` 建好分区，可以用下面的语句修改编号为 7 的记录，并查看修改前后的分区键。

```sql
UPDATE events SET bucket = 15 WHERE id = 7
RETURNING OLD.bucket AS previous_bucket, NEW.bucket AS bucket;
```

`UPDATE ONLY events` 只指定父表，返回零行。更新及移动都可以回滚到保存点。并发写入等待了另一笔更新时，同分区的修改在默认的 `READ COMMITTED` 下会用新值重新检查条件。遇到已提交的跨分区移动会返回 `40001`。

此路径要求记录写入日志，且没有索引、主键、唯一约束、外键、排斥约束、可延迟约束、生成列或身份列。需要应用行级访问规则或相关触发器的表、使用自定义域的表、发布更新、`UPDATE ... FROM` 和含分区写入的 `PREPARE TRANSACTION` 仍有限制。[测试范围](test-report.md#partition-update-20261122)

### 查询时锁住分区表记录

`SELECT ... FOR SHARE` 让多个连接同时锁住同一条记录，更新和删除这条记录会等持锁的事务结束。`SELECT ... FOR UPDATE` 请求排他锁。两种方式都按记录实际所在的分区加锁。以下查询即使在两个分区内找到相同页槽的位置，也能分别锁定各自的记录。

```sql
BEGIN;
SELECT id, bucket FROM events WHERE id = 7 FOR SHARE;
COMMIT;
```

`NOWAIT` 在碰到冲突时立即返回 `55P03`。`SKIP LOCKED` 跳过冲突的记录，并继续读取后面的记录。有限的 `LIMIT` 只锁住查询取到的记录，`OFFSET` 越过的记录也会加锁。`LIMIT 0` 不访问记录。这一用法适用于符合条件的现有持久分区表的单表列查询。需要应用行级访问规则时会返回 `0A000`。[行锁测试](test-report.md#partition-share-20261122)

持有共享锁的事务仍可尝试更新同一行。等待写锁时，原共享锁继续生效。如果在保存点之后的升级超时，回滚到保存点会保留先前的共享锁。升级成功后回滚到保存点，则撤销更新并恢复共享锁。[锁升级对照](test-report.md#row-lock-upgrade-20261122)

### 更新时如何选择写入位置

事务中的 `UPDATE` 会保留旧记录，并优先把新版本写在旧记录所在的页。原页放不下时，会参考空闲空间记录，在锁住推荐页后再次检查能否容纳新版本。原页或推荐页忙时，先继续尝试其他方式。找不到合适的页才增加数据页。新版本的物理页号和槽号由实际写入位置决定。[锁页与恢复测试](test-report.md#update-version-placement-20261119)

### 按整数主键更新或删除

在默认表空间的普通表上，事务的首次写入可以通过单列整数主键定位目标。数据库先查询主键索引，再检查找到的行是否对该语句可见。

```sql
UPDATE items SET label = '已复核' WHERE id = 42 RETURNING id, label;
DELETE FROM items WHERE id = 43 RETURNING id;
```

这一查找方式要求可用的新版主键索引和仍能使用当前索引的语句快照，适用于符合条件的 `READ COMMITTED` 或 `REPEATABLE READ` 事务。单行等值查找未命中时，数据库会继续检查表数据。 [测试范围](test-report.md#integer-primary-key-mutation-20261119)

普通单表更新和删除也可通过整数主键范围查找，例如 `UPDATE items SET label='已复核' WHERE id BETWEEN 42 AND 49`。同一主键上的几段范围可以用 `OR` 连接。数据库先确定完整的候选行，再核对原条件、锁行和写入。需要读取过半表页、超出工作内存、使用旧索引、使用旧快照或同一事务已经写入时会扫描表。 [范围测试](test-report.md#key-range-mutations-20261126)

范围之外还有筛选时也可以使用索引，例如 `WHERE id BETWEEN 42 AND 49 AND label='待复核'`。索引先找这段编号，更新时仍检查 `label`。两段范围各自带筛选时，也可以先查两段编号。无法证明提前筛选会保留原条件的调用和错误行为时，按原顺序扫描。 [附加筛选测试](test-report.md#filtered-key-mutations-20261126)

必须扫描表时，符合条件的普通单表写入仍可先检查整数编号。数据库按当前事务可见的行逐条检查，只有编号在目标范围内的行才进入完整条件检查。其他整数列的简单等值筛选也可在扫描时完成初筛。 [扫描回退测试](test-report.md#heap-range-mutations-20261126)

带来源表的 `UPDATE ... FROM` 和 `DELETE ... USING` 也可用这个查找方式。条件开头需用同类型的整数值和目标表的主键作等值比较。核实索引命中后，数据库仍计算来源和完整条件。索引未命中时沿用原来的查找方式。[带来源表的测试](test-report.md#joined-primary-key-target-20261119)

```sql
UPDATE items AS t SET label = s.label FROM proposed_labels AS s
WHERE t.id = 42 AND t.id = s.item_id;
```

### 按复合主键修改或删除

给出主键每一列的等值条件时，普通表的首次写入可以用索引定位目标。支持 `text`、`varchar` 和有符号整数的组合。旧库可先运行 `REINDEX TABLE shop_orders;` 重建索引。索引命中后会核对各列，等待行锁后会按事务规则重新检查条件。旧事务快照或同一事务已写入时沿用表扫描。

```sql
UPDATE shop_orders SET order_number = 43
WHERE shop_code = 'north' AND order_number = 42 RETURNING order_number;
DELETE FROM shop_orders
WHERE shop_code = 'north' AND order_number = 43 RETURNING order_number;
```

[协议与恢复测试](test-report.md#composite-primary-mutation-20261123)

### 同时修改同一行

两个连接更新或删除同一行时，先拿到锁的连接先执行。在默认的 `READ COMMITTED` 下，后一个连接等到锁后，用最新已经提交的版本重新检查 `WHERE`。如果先前的修改已回滚，后一个连接从原值继续。记录已被删除或不再符合条件时，受影响行数为零。例如两个连接都执行 `UPDATE items SET n = n + 1 WHERE id = 42 RETURNING n`，第二个连接会在第一个提交后的值上加一。

常用的 `UPDATE ... FROM` 和 `DELETE ... USING` 也会重查。重查时只用一开始匹配的来源记录。假如有两条来源原先都匹配，第一条失效后还能检查第二条。来源记录在等待期间被修改时，赋值和 `RETURNING` 仍使用原来读到的来源值。[带来源表的并发验证](test-report.md#joined-row-writes-20261119)

使用 `REPEATABLE READ` 或 `SERIALIZABLE` 时，如果该行已被其他事务提交修改，语句返回 `40001`，可以回滚后重试。部分写法仍用旧的执行方式，如带来源的 `UPDATE ONLY` 和 `SET DEFAULT`。这类写法遇到冲突时也可能返回 `40001`。[并发和重启验证](test-report.md#same-row-writes-20261119)

### 删除

数字常量和带双引号的列名含义不同。`WHERE id = 7` 按数字 7 筛选，`WHERE id = "7"` 则比较同一行里的两列。普通表按有符号整数值删行时，数据库可在扫描时筛掉不匹配的行，符合条件的行仍会完成加锁、外键和触发器处理。[删除测试](test-report.md#narrow-delete-20261121)

```sql
DELETE FROM users WHERE ID = 1;
DELETE FROM users WHERE AGE < 18;

-- DELETE USING
DELETE FROM users USING orders WHERE users.ID = orders.user_id;

-- RETURNING
DELETE FROM users WHERE ACTIVE = FALSE RETURNING ID;
```

普通表一次删除同一数据页的多条记录时，可以把该页的改动合成一条恢复日志。返回的行、撤销和提交后的恢复规则不变。带逐行删除触发器的表仍走原有路径。[故障和重启测试](test-report.md#heap-delete-page-batch-20261201)

### 删除分区表中的记录

已有范围、列表或哈希分区的普通持久表可以执行单表 `DELETE`。例如，若 `events` 已建好分区，可以删除编号为 7 的记录，并显示删掉的列值。

```sql
DELETE FROM events WHERE id = 7 RETURNING id;
```

事务提交前可以撤销删除，也可以撤销到保存点。`DELETE FROM ONLY events` 只指定父表自身，受影响行数为零。需要应用行级访问规则、删除触发器、分区索引、外键引用或逻辑发布等未贯通的操作会返回 `0A000`。同样的错误也适用于分区表上的 `DELETE USING` 及含分区写入的 `PREPARE TRANSACTION`。[测试范围](test-report.md#partition-delete-20261122)

### MERGE

可以用查询挑出要合并的数据。例如，只处理已确认的入库单。

```sql
MERGE INTO inventory AS t
USING (SELECT id, quantity FROM incoming_stock WHERE confirmed) AS s
ON t.id = s.id
WHEN MATCHED THEN UPDATE SET quantity = s.quantity
WHEN NOT MATCHED THEN INSERT (id, quantity) VALUES (s.id, s.quantity)
RETURNING t.id, s.quantity;
```

如果记录已经在手头，可以直接在命令里列出。

```sql
MERGE INTO inventory AS inventory_row
USING (VALUES (101, 4), (102, 9)) AS incoming(id, quantity)
ON inventory_row.id = incoming.id
WHEN MATCHED THEN UPDATE SET quantity = incoming.quantity
WHEN NOT MATCHED THEN INSERT (id, quantity) VALUES (incoming.id, incoming.quantity)
RETURNING inventory_row.id, incoming.quantity;
```

每条记录按书写顺序检查 `WHEN`，执行第一条符合条件的分支。支持 `UPDATE`、`INSERT`、`DELETE`、`DO NOTHING` 和返回目标及来源列。 [MERGE 分支测试](test-report.md#merge-values-20261127)

<a id="merge-with-source"></a>

也可以把本次要处理的记录放到前置 `WITH` 中。下面先给两个商品指定库存数量，再更新已有商品或写入新商品。

```sql
WITH receipt(id, quantity) AS (VALUES (101, 8), (202, 12))
MERGE INTO inventory AS t
USING receipt AS s ON t.id = s.id
WHEN MATCHED THEN UPDATE SET quantity = s.quantity
WHEN NOT MATCHED THEN INSERT (id, quantity) VALUES (s.id, s.quantity)
RETURNING t.id, t.quantity;
```

`WITH` 可以先插入入库记录，再用这些记录的 `RETURNING` 结果合并库存。如果合并失败，这条语句里的入库写入也会回滚。[测试结果](test-report.md#with-merge-20261212)

<a id="merge-with-lookup"></a>

也可以在更新数量时读取另一份清单。下面将两种商品的补货数量分别加到已有库存上。

```sql
WITH selected(id) AS (VALUES (101), (202)),
     arrivals(id, quantity) AS (VALUES (101, 3), (202, 5))
MERGE INTO inventory AS t
USING selected AS s ON t.id = s.id
WHEN MATCHED THEN UPDATE SET quantity = (
  SELECT t.quantity + a.quantity FROM arrivals AS a WHERE a.id = s.id
)
RETURNING t.id, t.quantity;
```

补货清单里的每个编号在这个例子中只对应一行。子查询查到多行时，整条命令报错并回滚。查不到时，赋值结果是 SQL 空值。[测试结果](test-report.md#with-merge-assignment-20261212)

<a id="merge-function-parameters"></a>

函数可把参数直接交给 `MERGE`。下面的函数接收商品编号和库存数量，更新已有商品，或添加新商品，然后返回写入后的数量。

```sql
CREATE TABLE product_stock (id integer PRIMARY KEY, quantity integer);

CREATE FUNCTION save_stock(product_id integer, new_quantity integer)
RETURNS integer LANGUAGE plpgsql AS $$
DECLARE saved_quantity integer;
BEGIN
  MERGE INTO product_stock AS t
  USING (VALUES (product_id, new_quantity)) AS s(id, quantity)
  ON t.id = s.id
  WHEN MATCHED THEN UPDATE SET quantity = s.quantity
  WHEN NOT MATCHED THEN INSERT (id, quantity) VALUES (s.id, s.quantity)
  RETURNING t.quantity INTO saved_quantity;
  RETURN saved_quantity;
END;
$$;

SELECT save_stock(101, 8);
SELECT save_stock(101, 12);
```

如果函数变量和可见的表列同名，可以用表别名限定列名，或用函数名限定参数名。[测试结果](test-report.md#plpgsql-merge-variables-20261212)

更新分支可以用 `SET 列名 = DEFAULT`。例如下面把 101 号商品的数量改回建表时设好的值，并取回修改前后的数量。没有默认值的普通列会写入 SQL 空值。自动编号列获得下一个编号，按公式生成的列会根据更新后的数据计算。 [默认值测试](test-report.md#merge-update-default-20261128)

```sql
MERGE INTO inventory AS t
USING (VALUES (101)) AS s(id)
ON t.id = s.id
WHEN MATCHED THEN UPDATE SET quantity = DEFAULT
RETURNING OLD.quantity AS previous_quantity, NEW.quantity AS quantity;
```

可以把多个目标列写在一组括号里。例如 `SET (quantity, reserved) = (t.reserved, t.quantity)` 交换两个数量。右边也可以写成 `ROW(t.reserved, DEFAULT)`，让第二列使用默认值。两边各项按位置对应，所有表达式都读取修改前的行。 [多列赋值测试](test-report.md#merge-row-assignment-20261128)

右侧也可以是一个子查询。例如 `SET (quantity, note) = (SELECT r.quantity, r.note FROM restock AS r WHERE r.id = t.id)`，按商品编号取回数量和备注。查询返回一行就写入对应的列，查不到就写入 SQL 空值，查到多行则整条命令回滚。用于相关查询的目标列来自修改前的行。 [子查询测试](test-report.md#merge-assignment-query-20261128)

插入分支可以省略列名。比如表的前两列是 `id` 和 `quantity`，`INSERT VALUES (s.id)` 会填入 `id`，其余列按表定义补值。可以用 `INSERT (id, quantity) VALUES (s.id, DEFAULT)` 让指定列用默认值，也可以写 `INSERT DEFAULT VALUES` 让整行由表定义补齐。`OVERRIDING SYSTEM VALUE` 可以把指定值写入自动编号列，`OVERRIDING USER VALUE` 让数据库重新编号。 [默认值与身份列测试](test-report.md#merge-insert-actions-20261128)

`USING` 可以直接接普通表、普通视图、已有数据的物化视图或受支持的内连接和交叉连接，也可以接括号中的 `VALUES` 或 `SELECT`。已验证来源查询的筛选、排序、整数行数限制、左连接、只读 `WITH`、按普通列分组求和及 `UNION ALL`。带 `WITH RECURSIVE` 或写入型 `WITH` 的来源查询会报错。 [来源查询测试](test-report.md#merge-select-20261128)

<a id="merge-inherited-inventory"></a>

#### 从各仓库的子表合并库存

如果各仓库的数据存在同一张来源表的子表里，用 `USING` 指定父表就能读取父表和各级子表里的记录。下面将北仓的一笔记录写入总库存。匹配时同时核对仓库编号和商品编号。

```sql
CREATE TABLE incoming_stock_by_warehouse (warehouse int, sku bigint, quantity int);
CREATE TABLE incoming_stock_north () INHERITS (incoming_stock_by_warehouse);
CREATE TABLE warehouse_inventory (warehouse int, sku bigint, quantity int,
                                  PRIMARY KEY (warehouse, sku));
INSERT INTO incoming_stock_north VALUES (1, 101, 4);

MERGE INTO warehouse_inventory AS t
USING incoming_stock_by_warehouse AS s
ON t.warehouse = s.warehouse AND t.sku = s.sku
WHEN MATCHED THEN UPDATE SET quantity = s.quantity
WHEN NOT MATCHED THEN INSERT VALUES (s.warehouse, s.sku, s.quantity);
```

写成 `USING ONLY incoming_stock_by_warehouse AS s` 就只读取父表中的记录。`RETURNING s.*` 按父表定义返回来源列。[支持范围](compatibility-contract.md#merge-inherited-source-scope) · [测试与耗时](test-report.md#merge-inherited-source-20261211)

<a id="merge-update-warehouse-tables"></a>

#### 合并时更新子表里已经存在的库存

如果总库存表有各仓库的子表，`MERGE INTO` 指定父表会匹配父表和子表中的已有记录。更新和删除发生在记录所在的表，新记录写入指定的父表。下面的例子会把子表里的 101 号商品数量改为 8，再把新的 202 号商品写入父表。

```sql
CREATE TABLE warehouse_stock (sku bigint, quantity int);
CREATE TABLE warehouse_stock_north () INHERITS (warehouse_stock);
INSERT INTO warehouse_stock_north VALUES (101, 4);

MERGE INTO warehouse_stock AS t
USING (VALUES (101, 8), (202, 3)) AS s(sku, quantity)
ON t.sku = s.sku
WHEN MATCHED THEN UPDATE SET quantity = s.quantity
WHEN NOT MATCHED THEN INSERT VALUES (s.sku, s.quantity);
```

`MERGE INTO ONLY warehouse_stock` 只匹配父表里的记录。写成 `MERGE INTO warehouse_stock *` 会明确包含各级子表。[支持范围](compatibility-contract.md#merge-inherited-target-scope) · [测试与耗时](test-report.md#merge-inherited-target-20261211)

<a id="merge-audit-stock-changes"></a>

#### 合并后记录本次改动了多少库存

在普通目标表上，`MERGE` 会按命令中声明的动作调用语句级触发器。触发器可以读取本次插入、删除或更新的记录。沿用上面的 `warehouse_stock`，下面的例子会把更新的行数写进审计表。`changed` 只含本次更新后的行。

```sql
CREATE TABLE inventory_audit (changed_rows bigint);
CREATE FUNCTION audit_inventory_updates() RETURNS integer LANGUAGE plpgsql AS $$
BEGIN
    INSERT INTO inventory_audit SELECT count(*) FROM changed;
    RETURN NULL;
END $$;

CREATE TRIGGER inventory_updated AFTER UPDATE ON warehouse_stock
    REFERENCING NEW TABLE AS changed
    FOR EACH STATEMENT EXECUTE FUNCTION audit_inventory_updates();

MERGE INTO warehouse_stock AS t
USING (VALUES (101, 10)) AS s(sku, quantity)
ON t.sku = s.sku
WHEN MATCHED THEN UPDATE SET quantity = s.quantity;

SELECT changed_rows FROM inventory_audit;
```

执行含更新分支的合并时，即使没有记录实际更新，审计表也会收到一条计数为 0 的记录。目标有继承子表时，父表触发器看到本次在各级子表完成的更新。[支持范围](compatibility-contract.md#merge-trigger-scope) · [测试](test-report.md#merge-trigger-events-20261211)

<a id="before-insert-stock-rules"></a>

#### 新增库存前补齐数量或跳过记录

给普通库存表安装 `BEFORE INSERT` 触发器后，可以在写入前逐条处理数据。`NEW` 是待写入的记录。修改 `NEW` 后用 `RETURN NEW` 保存修改，遇到需要跳过的编号时用 `RETURN NULL`。

```sql
CREATE TABLE received_stock (sku int PRIMARY KEY, quantity int NOT NULL);
CREATE FUNCTION check_received_stock() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.sku = 0 THEN RETURN NULL; END IF;
    NEW.quantity := coalesce(NEW.quantity, 1);
    RETURN NEW;
END $$;
CREATE TRIGGER receive_stock BEFORE INSERT ON received_stock
    FOR EACH ROW EXECUTE FUNCTION check_received_stock();

INSERT INTO received_stock VALUES (101, NULL), (0, 5) RETURNING sku, quantity;
```

示例只写入 101 号商品，数量为 1。`MERGE` 的插入分支以及 `COPY FROM STDIN` 也可以用这类规则。[支持范围](compatibility-contract.md#before-insert-trigger-result) · [测试](test-report.md#before-insert-trigger-result-20261211)

<a id="before-update-stock-rules"></a>

#### 更新库存前补齐数量

`BEFORE UPDATE` 触发器可以读取修改前的 `OLD` 和待保存的 `NEW`。下面沿用前面的 `received_stock`。收到空值时，取原来的库存数量。收到负数时跳过这次更新。

```sql
CREATE FUNCTION check_stock_change() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.quantity < 0 THEN RETURN NULL; END IF;
    NEW.quantity := coalesce(NEW.quantity, OLD.quantity);
    RETURN NEW;
END $$;
CREATE TRIGGER check_stock_change BEFORE UPDATE ON received_stock
    FOR EACH ROW EXECUTE FUNCTION check_stock_change();

UPDATE received_stock SET quantity = NULL WHERE sku = 101 RETURNING sku, quantity;
UPDATE received_stock SET quantity = -1 WHERE sku = 101 RETURNING sku, quantity;
```

第一条更新返回 101 号商品和数量 1。第二条更新返回零行。这类规则也能用于 `MERGE` 的更新分支，改动仓库子表时执行该子表的行级触发器。[支持范围](compatibility-contract.md#before-update-trigger-result) · [测试](test-report.md#before-update-trigger-result-20261211)

<a id="merge-skip-first-stock-change"></a>

#### 合并时继续处理同编号的下一条输入

沿用上例的库存表和触发器。第一条输入给出负数，触发器会跳过它。第二条把同一个商品的数量改为 7。`RETURNING` 会返回商品编号、保存的数量以及实际采用的输入行号。

```sql
MERGE INTO received_stock AS t
USING (SELECT * FROM (VALUES (101, -1, 1), (101, 7, 2)) AS v(sku, quantity, line) ORDER BY line) AS s
ON t.sku = s.sku
WHEN MATCHED THEN UPDATE SET quantity = s.quantity
RETURNING t.sku, t.quantity, s.line;
```

结果是 101 号商品、数量 7、来源第 2 行。第一条输入已写入同一条库存记录时，第二次尝试改动该记录会使整条合并报错。[支持范围](compatibility-contract.md#merge-repeated-trigger-target) · [测试](test-report.md#merge-repeated-trigger-target-20261211)

如果已有 `confirmed_stock` 视图，可以把第一条示例的来源改成 `USING confirmed_stock AS s`。普通视图按合并语句开始时可见的数据计算。物化视图读取上次刷新保存的结果，底表变动后可以用 `REFRESH MATERIALIZED VIEW` 更新它。用 `WITH NO DATA` 创建且尚未填充的物化视图返回 `55000`。 [视图来源测试](test-report.md#merge-view-source-20261128)

`RETURNING s.*` 可以一次取回来源的所有列，其中 `s` 是来源别名。查询中有两个同名的输出列时，星号仍会按位置返回两列。普通的 `BY SOURCE` 动作没有配对来源，各来源列返回 SQL 空值。`RETURNING *` 先返回来源列，再返回目标列。只需要目标列时写 `RETURNING t.*`，其中 `t` 是目标别名。 [返回列测试](test-report.md#merge-returning-star-20261128)

像示例这样按整数编号匹配时，数据库可以先按编号找出候选行，再检查完整的 `ON` 条件。普通目标表可以用单列整数主键索引，也可以用覆盖整张表的单列整数 B-tree 索引，例如 `CREATE INDEX inventory_code ON inventory (product_code)`。普通索引允许多条记录使用同一个编号。合并只涉及少量编号且索引适用于当前快照时，会通过索引找候选行。涉及较多记录、含 `WHEN NOT MATCHED BY SOURCE`、使用旧快照或需要执行行级访问规则时会扫描目标表。 [主键测试](test-report.md#merge-primary-key-20261128) · [普通索引测试](test-report.md#merge-secondary-keys-20261128) · [性能报告](performance-report-2026-10-30.md#merge-secondary-keys-cost-20261128)

`MERGE` 与其他写入命令一样，达到 `auto_analyze_threshold` 时可在提交后更新查询规划使用的统计信息。默认阈值是 50 条已提交的记录变动。关闭 `auto_analyze` 后仍可以手动执行 `ANALYZE inventory`。 [测试报告](test-report.md#merge-auto-analyze-20261128)

扫描当前格式的普通持久表时，`MERGE` 可以先比较 `ON` 开头的整数等值条件，再读取可能匹配的记录详情。含 `WHEN NOT MATCHED BY SOURCE` 时，目标表中没有来源匹配的记录也可能需要处理，因此会读全。带额外匹配条件时，SQL 空值可能还需要参与条件求值。 [测试报告](test-report.md#merge-heap-filter-20261128) · [性能报告](performance-report-2026-10-30.md#merge-heap-filter-cost-20261128)

在当前存储格式且未开启行级限制的普通持久表上，`MERGE` 可以分别更新或删除内容完全相同的多行，即使表没有主键。例如用 `UPDATE SET serial_no=nextval('item_seq')` 可以给实际匹配的各行分配不同编号。多个来源行试图修改同一条目标记录时，整条命令会以 `21000` 失败。 [重复行测试](test-report.md#merge-unkeyed-target-20261128)

在这些表上，默认隔离级别下，`MERGE` 如果要改的行被另一笔事务锁住，会等它结束。若对方提交了修改，命令会用新版本重新检查匹配条件和对应的 `WHEN`。原来的匹配消失时，可以按相应的未匹配分支更新、删除或插入。该目标行的 `RETURNING` 仍可读到最初与它配对的来源值。在 `REPEATABLE READ` 下，这类并发修改会返回 `40001`。 [并发测试](test-report.md#merge-lock-recheck-20261128) · [无主键并发测试](test-report.md#merge-unkeyed-target-20261128)

### REPLACE INTO (MySQL 兼容)

仅在显式 `extended` 兼容模式下可用；默认 `postgresql18` 模式返回
`42601` 并提示使用 `INSERT ... ON CONFLICT`。冲突替换按主键、列/表级
UNIQUE 及独立唯一索引查找所有冲突行，删除和插入属于同一语句事务，任一
行失败会整体回滚。

```sql
REPLACE INTO users (ID, NAME) VALUES (1, 'New Alice');
-- 等价于: DELETE + INSERT (冲突时)
```

---

## 6. 查询 (DQL)

<a id="table-sample"></a>

### 从表里抽取一部分数据

```sql
SELECT id FROM orders TABLESAMPLE SYSTEM (5) REPEATABLE (17) WHERE id > 100;
SELECT count(*) FROM orders TABLESAMPLE BERNOULLI (10);
```

括号里的数字是百分比，可以取 0 到 100。`SYSTEM` 按数据页抽样，未抽中的页可以直接跳过。同一页上的订单可能同时入样，实际抽到的行数会随数据分布变化。`BERNOULLI` 会逐页读取，每行独立参与抽样。`WHERE` 只筛选抽样结果。

加上同一个 `REPEATABLE` 数值，可以在表内容和存储布局未变时重复取样。可对普通表和已经填充的物化视图使用抽样。省略 `ONLY` 时，受支持的继承子表和已配置分区也会参与抽样。[验证范围](test-report.md#table-sample-20261212) · [分区配置](#15-分区表)

<a id="table-column-alias-list"></a>

### 在查询里临时给表列改名

```sql
SELECT o.order_number
FROM orders AS o(order_number)
ORDER BY o.order_number LIMIT 5;
```

`order_number` 是这条查询对 `orders` 第一列的临时名称。可以按表中可见的列顺序再给几列起名，未列出的列保留原名。已经改名的列在本次查询里用新名引用。`SELECT *` 也会显示新名，列类型和表本身不变。给两列起同一个名字后，单独引用这个名字会报歧义错误。[协议测试](test-report.md#table-column-alias-list-20261211)

<a id="table-query"></a>

### 读取整张表

`TABLE stock` 和 `SELECT * FROM stock` 都会读取库存表的所有列。加上 `ONLY` 可以只读取表本身的数据，省略继承子表。可以用排序和行数限制选出需要的记录。

```sql
TABLE stock;
TABLE ONLY stock ORDER BY id DESC LIMIT 10;
WITH current_stock AS (TABLE ONLY stock)
    SELECT id FROM current_stock ORDER BY id;
```

要直接筛选行，请用 `SELECT … WHERE …`，也可以在外层查询中筛选 `FROM (TABLE stock) AS s`。 [测试范围](test-report.md#table-query-root-20261128)

`TABLE` 也能读取已经填充的物化视图。假设 `stock_snapshot` 保存了上次刷新时的库存，`TABLE stock_snapshot` 就会读取那份库存。执行 `REFRESH MATERIALIZED VIEW … WITH NO DATA` 后，需要重新填充才能查询。

用 `EXISTS` 可以检查有没有记录。如果来源只有一列，也可以检查某个值是否存在、取出一个值或把结果放进数组。

```sql
SELECT EXISTS (TABLE stock);
SELECT 42 IN (TABLE product_ids);
SELECT (TABLE product_ids ORDER BY id LIMIT 1);
SELECT ARRAY(TABLE product_ids ORDER BY id);
```

上面的例子假设 `product_ids` 只有 `id` 一列。取一个值时，零行返回 SQL 空值，多于一行会报错。用 `IN` 检查时，如果未找到相等的值而来源包含 SQL 空值，结果为 SQL 空值。`TABLE … FOR UPDATE` 仍有兼容差距。 [测试范围](test-report.md#table-query-expressions-20261128)

<a id="row-subquery"></a>

### 同时比较多个字段

```sql
SELECT (42, 7) IN (SELECT product_id, warehouse_id FROM stock);
SELECT (42, 7) NOT IN (TABLE reserved_pairs);
```

`reserved_pairs` 应该只有商品编号和仓库编号两列，顺序与左侧一致。两项都相等才算匹配。有一项不同就能排除该行。其余字段相等且至少一项是 SQL 空值时，这一行的比较结果是 SQL 空值。若没有匹配而仍有这样的行，则 `IN` 和 `NOT IN` 都返回 SQL 空值。空查询的 `IN` 返回假，`NOT IN` 返回真。 [测试范围](test-report.md#row-subquery-20261128)

用 `=`、`<>` 或大小比较符时，也可以直接与查询选出的一行比较。两边的列数必须一致。查询返回零行时结果为空值，返回两行或更多时会报错。大小比较从左到右进行，第一项不同的字段决定结果。如果比到空值时还无法确定大小，结果为空值。

```sql
SELECT (42, 7) = (
    SELECT product_id, warehouse_id FROM stock WHERE id = 123
);
```

[单行比较测试](test-report.md#direct-row-subquery-20261128)

<a id="parenthesized-subquery"></a>

### 先从各组取值，再合并结果

下面的查询从第一组取最小值，从第二组取最大值，再从合并结果中取最大值。结果是 `4`。

```sql
SELECT (
    (VALUES (2), (1) ORDER BY 1 LIMIT 1)
    UNION ALL
    (VALUES (3), (4) ORDER BY 1 DESC LIMIT 1)
    ORDER BY 1 DESC FETCH FIRST ROW ONLY
) AS result;
```

组内的排序和条数限制只作用于该组。写在两组之后的排序和条数限制会作用于合并结果。 [测试范围](test-report.md#parenthesized-subquery-20261128)

<a id="derived-set-query"></a>

### 在合并结果里查找

假设 `product_ids` 只有 `id` 一列。下面先给它的查询结果加上商品编号 `42`，再从合并结果里挑出编号至少为 `42` 的记录。`AS products(id)` 为合并后的结果和它的列取名。

```sql
SELECT products.id
FROM ((TABLE product_ids) UNION ALL VALUES (42)) AS products(id)
WHERE products.id >= 42
ORDER BY products.id;
```

`UNION ALL` 会保留两边的重复记录。也可以在外层将合并结果与别的表连接。 [测试范围](test-report.md#derived-set-query-20261128)

<a id="standalone-values"></a>

### 直接返回几行数据

用 `VALUES` 可以直接写出要返回的行。每行的列数应相同。同一列里的值会转换成共同类型，例如把下面的 `'2'` 转成整数。也可以返回数组。

```sql
VALUES (1, ARRAY[10, 20]), ('2', ARRAY[30, NULL]), (3, NULL);
```

用 `COLLATE` 指定文字的比较规则时，同一列里不能同时显式指定两条不同规则。即使这一列包含空值，或查询里没有 `ORDER BY`，冲突也会报错。

如果一列的值都是未指定类型的字符串或空值，`VALUES` 会返回内置 `text`。若搜索路径中有自定义的同名类型，可以显式写 `::pg_catalog.text` 指定内置类型。选用自定义枚举时，文字必须是该枚举已定义的值。

<a id="literal-values-limit"></a>

用 `LIMIT` 指定最多返回几行，用 `OFFSET` 跳过开头的几行。以下查询会返回第二行的编号、名称和状态。

```sql
VALUES (1, '铅笔', true), (2, '橡皮', false), (3, '直尺', NULL) LIMIT 1 OFFSET 1;
```

<a id="explain-values"></a>

#### 查看读了多少行

`EXPLAIN VALUES` 显示数据库打算怎样读取这些行。加上 `ANALYZE` 会执行语句，报告实际读取和返回了多少行。下面的语句读两行，跳过第一行，最后返回一行。

```sql
EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF)
VALUES (1, '铅笔'), (2, '橡皮'), (3, '直尺') LIMIT 1 OFFSET 1;
```

报告中的 `ValuesScan` 是读取清单的步骤。普通 `EXPLAIN` 仍会检查语句和计算部分常量。加上 `ANALYZE` 后，读到 `nextval()` 时也会推进序列。可以用 `FORMAT JSON` 取得结构化报告。 [测试报告](test-report.md#explain-values-20261128)

<a id="values-functions-and-locking"></a>

`VALUES` 可以加 `FOR READ ONLY`，语句照常返回行。`FOR UPDATE` 和 `FOR SHARE` 等行锁要求报错。要把求和结果写成一行，可以在 `VALUES` 里面加一条独立的 `SELECT`。把 `sum()` 或 `row_number() OVER (...)` 直接写到一行的值里会报错。

```sql
VALUES (1, '现有库存') FOR READ ONLY;
VALUES ((SELECT sum(quantity) FROM stock));
```

<a id="set-collation"></a>

<a id="sort-order-status"></a>
### 按发货流程列出订单

先按业务顺序定义状态。执行下面的查询时，数据库会依次列出待发货、已发货和已签收的订单。同一状态内按订单号排序，尚未填写状态的订单放在最后。

```sql
CREATE SCHEMA shipping_demo;
CREATE TYPE shipping_demo.stage AS ENUM ('待发货', '已发货', '已签收');
CREATE TABLE shipping_demo.parcels (id integer PRIMARY KEY, stage shipping_demo.stage);
INSERT INTO shipping_demo.parcels VALUES (1, '已签收'), (2, NULL), (3, '待发货'), (4, '已发货');
SELECT id, stage FROM shipping_demo.parcels ORDER BY stage NULLS LAST, id;
```

返回的订单号依次是 3、4、1、2。需要按文字排列时，可以在最后一行改用 `ORDER BY stage::text COLLATE "C", id`。按状态分组统计后再排序仍有已知差异。[测试结果](test-report.md#sort-order-status-20261129)

<a id="reverse-order-status"></a>
### 按订单号或发货状态倒序查询

继续使用上面的订单表。要查看编号最大的两笔订单，可以从主键索引的末尾往回读。这个例子会返回 4 和 3。

```sql
SELECT id FROM shipping_demo.parcels ORDER BY id USING > LIMIT 2;
```

如果想先看已签收的订单，再看已发货、待发货的订单，可以按状态倒序查询。下面的结果按订单号依次是 1、4、3、2，尚未填状态的订单排在最后。

```sql
SELECT id, stage FROM shipping_demo.parcels
ORDER BY stage USING > NULLS LAST, id;
```

这条查询也可以写成 `ORDER BY stage DESC NULLS LAST, id`。如果状态列声明成了基于枚举的域，显式使用大于号前需要先转换成基础枚举，例如 `ORDER BY stage::shipping_demo.stage USING >`。

### 指定合并结果的文字排序规则

下面用 `"C"` 按字节排列合并后的名称，先返回 `A`，再返回 `z`。

```sql
SELECT 'z' COLLATE "C" AS name
UNION
SELECT 'A'
ORDER BY name;
```

`"C"` 和 `pg_catalog."C"` 指向同一条规则。对应列如果显式指定了不同规则，查询会报错。对于从表列继承的不同规则，`UNION ALL` 可以直接返回记录。如果还要排序，可以先为对应列指定一致的规则。 [测试范围](test-report.md#set-collation-20261128)

<a id="table-star-results"></a>
### 一次查询返回表中的所有列和计算结果

假设 `orders` 表依次有 `id` 和 `amount` 两列。下面的查询返回三列，依次是订单编号、原金额和保留两位小数的金额。

```sql
SELECT o.*, CAST(o.amount AS numeric(8,2)) AS price
FROM orders AS o
ORDER BY o.id;
```

在同一条查询里，`o.*` 取出表的全部列，`o."*"` 读取一列名字恰好叫 `*` 的数据。重复写 `o.*` 会在相应位置再次返回整组列。[测试范围](test-report.md#table-star-20261128)

### 基础查询

`WHERE id BETWEEN 1000 AND 1100` 包含两端，起点大于终点时没有匹配。普通表使用单列整数主键，范围命中的记录较少且集中时，查询可以直接用主键查找。按主键排序并限制行数时，数据库可以在范围内取够就停。 [测试与范围](test-report.md#integer-between-range-20261123)

`WHERE id BETWEEN SYMMETRIC 1100 AND 1000` 会包含 1000 到 1100 的编号，两端的书写顺序可以交换。`BETWEEN ASYMMETRIC` 等同于普通 `BETWEEN`，保留书写顺序。两种写法都可以在 `BETWEEN` 前加 `NOT`。 [示例和空值规则](test-report.md#explicit-between-20261123)

`WHERE id NOT BETWEEN 1000 AND 1100` 会排除 1000 到 1100 号记录，包括两端。两端都为非空整数时，数据库可以直接比较整数。对普通表的单列整数主键，数据库可以用索引读取排除后留下的少量记录，也可以按主键顺序读取一页。已有的整数范围分区表也可以根据 `BETWEEN` 和 `NOT BETWEEN` 跳过无关分区。 [普通表测试](test-report.md#disjoint-integer-primary-20261123) · [分区测试](test-report.md#integer-not-between-20261123)

`WHERE id BETWEEN 1000 AND 1100 OR id BETWEEN 5000 AND 5100` 可以一次查出两段编号。`id` 是单列整数主键而候选记录较少且集中时，数据库可以用索引读取各段。重叠区间会先合并，带 `ORDER BY id` 的分页可以读够指定行数就停。 [测试范围与回退条件](test-report.md#integer-primary-or-20261123)

应用可以准备 `SELECT $1 BETWEEN 1 AND 10`，执行时再传实际值。客户端省略参数类型时，数据库会从第一项比较确定 `$1` 是整数。用 `SELECT B'10' BETWEEN $2 AND $1` 查询时，两个参数会按 SQL 编号报告为 `bit`。 [整数和位串参数测试](test-report.md#between-bind-types-20261123)

用单列整数主键排序并限制行数时，同一表页上的候选记录可以一起读取，再按主键顺序返回。这样可以减少插入顺序与编号顺序不同时的重复取页。 [分散读取测试](test-report.md#ordered-heap-pages-20261123)

例如，`SELECT order_id FROM orders ORDER BY order_id LIMIT 20` 只需要订单号。数据库用单列整数主键索引读取这一页时，可以跳过另存的长备注。用来返回、筛选或排序的列仍会按查询需要读取。同一查询改为 `SELECT *` 后会读取所有返回列。 `EXPLAIN ANALYZE` 的 `projectedColumns` 表示该索引读取需要的列数。 [长文本测试](test-report.md#primary-key-projection-20261123)

`SELECT FROM users WHERE active IS NOT NULL LIMIT 3` 可以返回最多三行，每行没有字段值。单独执行 `SELECT` 返回一条这样的行。使用 `DISTINCT` 时需要写出要比较的列或表达式。只从普通表读取零列结果且没有筛选或排序时，可跳过读取大字段。[测试](test-report.md#zero-width-read-20261123) · [性能](performance-report-2026-10-30.md#zero-width-read-cost-20261123)

在 `WHERE id = 7` 中，`7` 是数字。在 `WHERE id = "7"` 中，`"7"` 是列名，查询比较同一行中的两列，即使表上有索引也是如此。[查询测试](test-report.md#narrow-select-20261121)

列名也可以直接写成 `WHERE id = peer_id`。每行使用自己的 `id` 和 `peer_id`，并按列的类型比较。例如两个不相等的大整数仍可区分，文本 `'01'` 和 `'1'` 也分别保留。普通 `=` 比较中，任意一列为 `NULL` 的行不会满足条件。[测试报告](test-report.md#same-row-select-20261121)

可以给当前比较指定文本规则，例如 `WHERE title COLLATE "C" < 'm'`，也可以把 `COLLATE` 写在右侧的文本后面。指定的规则优先于列声明的规则。`pg_catalog."C"` 和 `"C"` 可以指向同一个内置规则。两侧显式指定不同对象时会报错。通过 `CREATE COLLATION` 建立的 libc 规则可写成 `schema.规则名`。[测试报告](test-report.md#explicit-collation-filter-20261121)

在普通单表筛选中，两列若各自声明了不同的规则，实际比较非空值时会报 `42P22`。例如 `a` 使用 `"C"` 而 `b` 使用 `"POSIX"`，可写 `WHERE a < b COLLATE "C"` 选定比较规则。默认规则可以和非默认规则一起用，此时比较采用非默认规则。空表和 `LIMIT 0` 无需比较，仍可正常查询。[测试报告](test-report.md#implicit-collation-filter-20261121)

普通表内比较 `TEXT` 或 `VARCHAR` 列时，如果选用按字节排序的规则，筛选可以直接比较两个文字值。例如一列声明为 `"C"`，另一列使用默认规则，左右互换仍按 `"C"` 比较。两种文本类型都保留尾部空格。定长 `CHAR` 比较时忽略填充空格。[测试报告](test-report.md#declared-binary-comparison-20261121)

```sql
SELECT * FROM users;
SELECT NAME, AGE FROM users;
SELECT * FROM users WHERE AGE > 20;
SELECT * FROM users WHERE AGE > 20 AND NAME LIKE 'A%';
SELECT * FROM users WHERE ID IN (1, 2, 3);
SELECT * FROM users WHERE AGE BETWEEN 18 AND 65;
SELECT * FROM users WHERE NAME IS NULL;
SELECT * FROM users WHERE ACTIVE IS NOT NULL;

-- DISTINCT
SELECT DISTINCT DEPT FROM users;
SELECT DISTINCT ON (DEPT) NAME, SALARY FROM employees
ORDER BY DEPT, SALARY DESC, NAME;

-- LIMIT/OFFSET
SELECT * FROM users LIMIT 10;
SELECT * FROM users LIMIT 10 OFFSET 20;
SELECT * FROM users FETCH FIRST 5 ROWS ONLY;
SELECT * FROM users FETCH FIRST 5 ROWS WITH TIES;

-- ORDER BY
SELECT * FROM users ORDER BY AGE DESC;
SELECT * FROM users ORDER BY AGE ASC, NAME DESC;
SELECT * FROM users ORDER BY AGE NULLS FIRST;
```

裸 ORDER BY 输出名字遇到不同表达式的同名列时返回 42702；同一已分析
表达式允许重复名字，并共享实际排序输出值。需要明确选择不同输出时可用
序号（例如 ORDER BY 2）。这与 ORDER BY 表达式中按输入列解析名字不同，
详见[重复别名规则](issue-review-o05-order-by-duplicate-alias.md)。

在普通单表查询中，`upper`、`lower`、`length` 和 `replace` 接受完整的表达式。例如，`upper('prefix:' || name)` 会逐行拼接并转成大写。`name` 为 `NULL` 时结果仍为 `NULL`。在 `replace(name, ...)` 中，从表里读到的空值不会跳过其他参数，因此其他参数仍可能推进序列或报错。直接传入能提前确定的 `NULL` 时，严格函数可以在执行前化简。查询准备时仍会检查参数里的名称、类型和受支持的常量错误。[查询测试](test-report.md#scalar-string-arguments-20261120)

#### 用函数生成一组值

`generate_series` 可以在 `FROM` 中提供一组值。步长默认为 1，范围包含能走到的终点。下面的查询依次返回 `5` 和 `3`，旁边的行号是 `1` 和 `2`。

```sql
SELECT value, position
FROM generate_series(5, 1, -2) WITH ORDINALITY AS series(value, position)
LIMIT 2;
```

若步长无法朝终点前进，或任一参数为 `NULL`，结果为零行。实际读取时，零步长会报错。支持整数、小数和时间序列。[测试报告](test-report.md#series-source-20261123) · [性能报告](performance-report-2026-10-30.md#series-source-cost-20261123)

#### 把数组展开成行

`unnest` 可以在 `FROM` 中展开一个或多个数组。每个数组各占一列，多维数组按原顺序展开。下面的查询返回 `1` 和 `3`，对应原来的第 1 行和第 3 行。第 3 行的 `label` 是 `NULL`。

```sql
SELECT id, label, position
FROM unnest(ARRAY[1, 2, 3], ARRAY['甲', '乙'])
WITH ORDINALITY AS items(id, label, position)
WHERE position <> 2
ORDER BY position;
```

`WITH ORDINALITY` 在筛选和排序前增加从 1 开始的行号。空数组或值为 `NULL` 的数组自身提供零行。并排展开时，行数以最长的数组为准。空字符串和文字 `'NULL'` 保留原值。可以用 `pg_catalog.unnest` 展开一个数组；直接并排展开多个数组时写 `unnest`。[测试报告](test-report.md#unnest-from-20261123) · [性能报告](performance-report-2026-10-30.md#unnest-from-cost-20261123)

用 `smallint`、`integer` 和 `bigint` 构造或转换数组时，可以直接使用已知的内置类型。元素仍按原顺序求值，并检查输入格式和数值范围。[整数数组性能](performance-report-2026-10-30.md#integer-array-cast-cost-20261123)

数组展开的结果可以和其他查询合并。下面的 `UNION` 去掉重复的 `2`，按顺序返回 `1`、`2`、`6`。用 `UNION ALL` 可以保留重复行。

```sql
SELECT id FROM unnest(ARRAY[2, 2, 1]) AS items(id)
UNION SELECT 6
ORDER BY id;
```

整数数组与 `SELECT NULL` 合并时，`NULL` 可以直接作为整数列里的空值。数字字符串也可以按该列的类型转换。例如，把上例的 `SELECT 6` 改成 `SELECT '6'`，结果仍是整数。格式不符合目标类型的字符串会报错。[集合运算验证](test-report.md#set-input-types-20261123)

#### 并排读取多组函数结果

`ROWS FROM` 按行把多个函数的结果放在一起。较短的一组用 `NULL` 补齐。下面的查询返回 `(1,'甲',1)`、`(2,'乙',2)` 和 `(3,NULL,3)`，最后一列是从 1 开始的行号。

```sql
SELECT id, label, position
FROM ROWS FROM (generate_series(1, 3), unnest(ARRAY['甲', '乙']))
WITH ORDINALITY AS pairs(id, label, position);
```

返回单个值的函数贡献一行，即使这个值是 `NULL`。可以用外层 `WHERE` 筛选补出的空值，或用 `LIMIT` 只读取前几行。当前支持每个成员返回一列的用法。引用同级其他表列、为函数声明多列输出等用法仍待补齐。[测试报告](test-report.md#rows-from-20261123) · [性能报告](performance-report-2026-10-30.md#rows-from-cost-20261123)

只从一个函数来源中选列时，可以直接返回已有的值。例如把上面的查询改为 `SELECT label, id, id AS repeated_id`，会按指定顺序返回这三列，并保留空字符串和 SQL 空值的区别。[测试报告](test-report.md#function-projection-20261123) · [性能报告](performance-report-2026-10-30.md#function-projection-cost-20261123)

#### 查询继承表

父表名可以带 schema。即使多个 schema 里有同名表，下面的子表也只继承 `live.orders`。已有的表可以用 `ALTER TABLE … INHERIT live.orders` 加入，用 `ALTER TABLE … NO INHERIT live.orders` 移除关系。 [继承验证](test-report.md#qualified-inheritance-20261123)

```sql
CREATE SCHEMA live;
CREATE SCHEMA archive;
CREATE TABLE live.orders (id integer, note text);
CREATE TABLE archive.orders_2025 () INHERITS (live.orders);
INSERT INTO archive.orders_2025 VALUES (1, '历史订单');
SELECT id, note FROM live.orders;
```

系统目录 `pg_catalog.pg_inherits` 可以查询普通表的直接继承关系。`inhrelid` 是子表编号，`inhparent` 是父表编号，`inhseqno` 是父表顺序。解除某个父表后，其他父表的序号保持不变。普通继承的 `inhdetachpending` 始终为 `false`，分区关系仍待支持。下面用 `pg_class` 把编号换成表名。 [目录验证](test-report.md#pg-inherits-20261123)

```sql
SELECT child.relname AS child_table, parent.relname AS parent_table, i.inhseqno
FROM pg_catalog.pg_inherits AS i
JOIN pg_catalog.pg_class AS child ON child.oid = i.inhrelid
JOIN pg_catalog.pg_class AS parent ON parent.oid = i.inhparent
WHERE child.relname = 'orders_2025'
ORDER BY i.inhseqno;
```

查询普通的父表时，可以读取父表、子表以及更深层后代表中的记录。即使同一张表有多条继承路径，也只读取一次。查询按父表的列名读取各表的数据，再对全部结果排序和分页。`ONLY` 只读取指定的表。

```sql
SELECT id, upper(name) FROM products ORDER BY id LIMIT 10;
SELECT count(*) FROM products;
SELECT count(*) FROM ONLY products;
```

这里的 `products` 是通过 `INHERITS` 建立继承关系的父表。第一个查询从父表和后代表的全部记录中按 `id` 取前十行。第二个查询计入后代中的记录，第三个查询只统计父表本身。也可以写作 `FROM ONLY (products)`。[适用范围](compatibility-contract.md#inherited-table-source) · [查询测试](test-report.md#inherited-table-source-20261120)

<a id="inherited-table-lookups"></a>

重复查询同一张表不需要调整 SQL。普通继承关系没有变化时，数据库会重复使用已读取的关系，只查找该表的子表。增加、解除或改名后会重新读取，撤销事务时也会看到恢复后的关系。`ONLY` 和临时表的可见范围不变。[测试报告](test-report.md#inheritance-adjacency-20261211)

<a id="session-local-inheritance"></a>

临时子表只加入创建它的连接所做的继承查询和写入。比如一个连接把待清点的货物放进自己的临时子表后，可以从总表一起查询。其他连接查询总表不会看到那批待清点货物。异常重启后，已消失的临时表不再占用继承关系，可以再次用原名字建表。`ONLY` 仍只操作指定表。显式 `LOCK TABLE` 是另一件事，不带 `ONLY` 时仍按已登记的父子关系锁表。[测试报告](test-report.md#inherited-session-visibility-20261211)

在连接和子查询里，`ONLY` 也只限制紧跟着的表。例如，下面的 `p` 读取父表及其后代，`base` 只读取父表本身。

```sql
SELECT p.id, p.name, base.name AS parent_name
FROM products AS p LEFT JOIN ONLY products AS base ON p.id = base.id
ORDER BY p.id;
```

在受支持的 `FULL JOIN` 中，可以用 `USING` 指定等值列，也可以在 `ON` 中用等值条件连接两侧，再加其他筛选条件。`ON 1=1` 允许所有行配对，`ON ... AND FALSE` 保留两侧各自的行并补空值。只有不等式的受测写法返回 `0A000`。[连接和子查询验证](test-report.md#nested-inherited-tables-20261120)

#### 按整数主键翻页

没有过滤条件时，普通单表查询可以从整数主键索引中找出分页需要的记录。

```sql
CREATE TABLE example_pk_page (id bigint PRIMARY KEY, note text);
INSERT INTO example_pk_page VALUES (-10,'a'),(-2,'b'),(2,NULL),(10,'d');
SELECT id, note FROM example_pk_page ORDER BY id LIMIT 2 OFFSET 1;
```

结果为 `-2, b` 和 `2, NULL`。升序和降序都按数值排列。默认表空间的新主键索引可以取够记录就停。已有索引仍可继续用，也可以用 `REINDEX TABLE example_pk_page;` 更新其格式。查询需要读取事务早些时候的数据、存在未完成的写入或内存不足时，可以走普通表扫描和排序。[索引格式](PACKAGING.md#整数主键索引格式) · [测试范围](test-report.md#signed-primary-key-prefix-20261118)

#### 从上页主键继续读取

上页最后一个编号是 `-2` 时，把它写成查询条件，直接从下一条记录开始。

```sql
SELECT id, note FROM example_pk_page WHERE id > -2 ORDER BY id LIMIT 2;
```

结果为 `2, NULL` 和 `10, d`。按降序翻页可改用 `<` 和 `ORDER BY id DESC`。用 `EXPLAIN (ANALYZE, FORMAT JSON)` 可以查看是否按范围定位，字段为 `indexKeyRange`。[测试范围](test-report.md#integer-primary-key-range-20261118)

#### 重复执行带参数的分页

用同一条查询翻页时，把上一页最后一个主键作为参数传入。

```sql
PREPARE example_page_after(bigint) AS
    SELECT id, note FROM example_pk_page WHERE id > $1 ORDER BY id LIMIT 2;
EXECUTE example_page_after(-2);
EXECUTE example_page_after(2);
DEALLOCATE example_page_after;
```

第一次返回 `2, NULL` 和 `10, d`，第二次只返回 `10, d`。通过客户端执行时，同样可以传入 `smallint`、`integer` 或 `bigint` 参数，文本和二进制传输都支持。数据库按每次传入的整数查找下一页。[适用条件与测试](test-report.md#prepared-integer-primary-key-range-20261118)

#### 翻页时跳过空值

只想显示有备注的记录时，可以分页筛选 `note IS NOT NULL`。

```sql
SELECT id, note FROM example_pk_page
WHERE id > -10 AND note IS NOT NULL
ORDER BY id LIMIT 2 OFFSET 1;
```

符合条件的是 `-2, b` 和 `10, d`。`OFFSET 1` 跳过第一条，查询返回 `10, d`。选择 `IS NULL` 可以只找没有备注的记录。用 `EXPLAIN (ANALYZE, FORMAT JSON)` 查看实际读取量，`heapRowsFetched` 包含检查过但被筛掉的记录。[适用条件与测试](test-report.md#integer-primary-key-null-filter-20261118)

#### 查看分页是否复用索引顺序

主键页已经按请求的顺序取得时，查询可以直接沿用这个顺序。

```sql
EXPLAIN (ANALYZE, COSTS FALSE, TIMING FALSE, FORMAT JSON)
SELECT id, note FROM example_pk_page ORDER BY id DESC LIMIT 2;
```

上面的查询按顺序返回 `10, d` 和 `2, NULL`。执行计划中，`TypedSort` 的 `presortedInput` 为 `true` 表示复用了输入顺序，`spilled` 表示是否使用临时文件存放这些行。[适用条件与测试](test-report.md#presorted-integer-primary-key-page-20261118)

2026-11-02 起，类型化执行器中的普通有序 `LIMIT` 优先使用最多 `LIMIT+OFFSET` 个候选的有界堆，
覆盖执行阶段可接入的单表查询及参数化查询，保留多列方向、NULL 顺序、类型值和原始同行顺序。
所有必要排序键仍对全部输入求值；不参与排序的 volatile 输出按实际输出需求求值。
`DISTINCT`、`WITH TIES`、聚合/分组及边界溢出的路径不使用这个普通候选上限。
候选超过 `work_mem` 预算时转为有序段与外部归并，仍返回同一批前 `LIMIT+OFFSET` 行；
转换前已淘汰的行不必重新保留。排序键及原有提前投影仍对必要输入求值，不能因候选被淘汰而跳过原本应发生的副作用或错误。
候选数量与排序预算只约束排序节点：普通非分区 `TableScanOp` 已按页供给，分区/RLS、并行扫描及其他旧分流仍可能全量物化。
测量与适用范围见[Top-N 性能记录](performance-report-2026-10-30.md#有界排序-top-n2026-11-02)。

#### 排序后再转换数组

以下查询按整数主键排序，只需要第一行的数组。

```sql
CREATE TABLE example_ordered_arrays (id integer PRIMARY KEY, raw text);
INSERT INTO example_ordered_arrays VALUES (10, '[0:1]={4,NULL}'), (20, 'invalid');
SELECT raw::integer[] AS values_array
FROM example_ordered_arrays
ORDER BY id
LIMIT 1;
```

查询返回 `[0:1]={4,NULL}`。如果改用 `ORDER BY values_array`，排序需要先转换数组。加上 `OFFSET 1` 也会读到第二行。这两种情况下会报告 `22P02`。[测试范围](test-report.md#ordered-projection-20261118)

按页扫描为现有类型化消费者保留固定 MVCC 视图及打开时的堆页范围，每次只保留一页未展开的行，
释放页锁和 pin 后才执行表达式/展开当前行 TOAST。提前停止时统计实际交付行数，只有读到 EOF 才更新完整行数估计。
这不表示每种 SELECT 都已进入同一执行器；随后补充的普通单表 `SELECT id FROM t LIMIT 1` 已与数组等投影共用按需执行，
可支持形状之外的 JOIN、分组、视图和 LIMIT 表达式等仍按各自既有路径解释，见[普通 LIMIT 实测](performance-report-2026-10-30.md#普通-limit-按需执行与错误前缀2026-11-02)。

普通 LIMIT 路径保留真实投影需求：LIMIT 0 不打开输入；OFFSET 跳过的行仍可计算投影并产生副作用；
未被请求的后续行不会额外执行 WHERE/投影函数。DISTINCT 和聚合仍先完成各自所需输入，不把 LIMIT 下推为错误的输入截断。
支持的顶层类型化 SELECT 若在输出期间发生 SQL 错误，Simple Query 及不限 portal 行数的 Extended Execute 会先返回已产生的类型化行，再发送 ErrorResponse，不发送成功标签。
这不是网络端完全流式或有限行数 portal 的完成声明；R303/R304/R305 仍遵守[暂缓边界](deferred-scope.md)。
回归使用固定堆夹具观察行顺序；没有 ORDER BY 的生产查询不承诺固定的结果子集。

普通物理 `SortOp` 现在按 `dbms.conf` 中的 `work_mem_kb`（默认 4096 KiB）限制排序批次，
超预算时生成有序段并作临时文件归并；内存内完成时不创建排序文件。文件立即取消目录链接，最多使用两个文件描述符，
关闭、异常、取消及进程退出时释放。最终一轮归并随输出需求执行，提前关闭不再读后继记录；排序读取失败会立即释放其执行资源。
预算控制排序工作数据，单个超大行和有限的归并读头可超出预算；不是全进程 RSS 上限。

普通单表、单个物理列 ORDER BY 的受支持内置整数、浮点、字符及日期/时间键，在 Simple Query 或不限 portal 行数的 Execute 中可接入该路径；
能够解析到真实列的输出别名、ORDER BY 序号，以及普通 AND 筛选也可接入。保留 NULL、空串、文本 NULL、类型元数据与列顺序。
这条单键物理快路径继续保留。普通 `TypedSort` 另按打开时的有效 `work_mem` 限制排序批次，
覆盖已经接入类型化执行器的多个键、表达式键及 `SourceContexts` 逻辑/连接输入；
排序继续使用原有类型比较；NUMERIC、数组/对象身份和显式排序 COLLATE 等值的类型与元数据不会因临时往返丢失，
但不扩展这些类型原有的算子支持范围。
每个临时快照保留完整 `ExprValue` 的类型、NULL、collation、对象/数组 OID 与递归 record 字段，
以及行上下文的 SQL 值、名称值、参数值和绑定列值；缓存的键与提前投影值直接往返，不重新执行表达式。
同一个值内部若反复使用同一份类型说明，例如清单中的多个同类型包裹，临时文件可以只写下一份说明，再引用它。类型不同或字段布局不同的值不会混用说明。表文件不变。[实测](performance-report-2026-10-30.md#typed-sort-type-sharing-cost-20261211)
排序以原始输入 ordinal 作为同行的最终次序，跨批次和归并保持稳定；`WITH TIES` 判断同行时只比较原有键，不把 ordinal 当作 SQL 键。
已接入的普通 `DISTINCT`/`WITH TIES` 可使用该排序预算，但 DISTINCT 自身保留状态不因此获得预算。
普通类型化比较描述按键惰性缓存，NULL 放置和浮点 NaN 等仍由原有类型规则决定，不提前触发原本没有比较需求的错误。

真实 Main 入口还接入了普通无 LIMIT 单表查询中的多键、表达式键及不能使用单键物理快路径的受支持类型；
单键物理快路径不为此改走类型化排序。这项入口扩展仍受现有类型化查询形状约束，不表示所有 SQL 都会进入同一排序器。
虚拟生成列、有限行数 portal，以及未接入的 OR/其他旧分流仍按各自既有路径解释。
已接入的 `UNION ALL` 全局 `SetSort` 也使用相同的会话预算、完整类型快照和匿名段归并；
静态计数或每次执行求出的非零有限计数，在没有 WITH TIES 且 LIMIT+OFFSET 加法安全时保留有界候选。
动态上限在每次打开或重开时重新设置，计数变为 NULL 时撤销上次上限；有序查询仍计算两个分支所需的全部输入。
浮点 NaN/Infinity/float4 精度和枚举次序使用实际绑定的比较规则；同行的输入 ordinal 只用于稳定输出。
已绑定为内置 `smallint`、`integer`、`bigint` 的集合排序键可在求值后缓存精确 int64 值，
比较仅在两侧原类型相同、缓存有效且没有枚举比较绑定时使用该值；NULL、升降序和同行规则保持。
解析失败、越界、域、OID、NUMERIC、浮点及其他类型仍使用原比较器，不新增提前校验或扩展类型转换规则。
缓存随完整行通过临时文件往返，独立校验缓存数量，不重复保存输出键；其向量容量计入排序预算。
普通集合查询如果所有排序键都是非整数类型，不为这项优化另分配整数缓存；VALUES 隐藏键复用原有缓存槽位。
原表达式比较仍使用每次调用自己的 owning 参数上下文，减少 initializer_list 引起的重复深拷贝，不跨比较保留 datum 或参数帧。
实现与完整新旧速度、分配请求和边界见[集合整数键与比较参数报告](performance-report-2026-10-30.md#集合整数键缓存与比较参数复制2026-11-02)。
聚合、GROUP BY/HAVING、其他未接入的集合分流、窗口、哈希、JOIN 本身及结果接收器的完整内存治理仍开放；
即使 JOIN 输出接入普通 `TypedSort`，预算也只约束其下游排序快照。
普通类型化排序同样允许单个超大行与固定数量归并读头超出预算；分配器开销和批次稳定排序的临时工作区也不在拥有值的容量估算内。
该估算约束批次及固定读头，不是全查询或全进程 RSS 上限。
完整快照只保存值，不改动实际执行、参数帧、相关子查询 provider 或 cursor 的 owner/lifecycle，
R303/R304/R305 继续遵守既有[暂缓边界](deferred-scope.md)。普通类型化排序的实现与性能证据见
[普通类型化排序报告](performance-report-2026-10-30.md#普通类型化排序的预算与比较缓存2026-11-02)。

普通 `VALUES` 查询支持自身的 ORDER BY 表达式及 LIMIT/OFFSET/FETCH 子句。输入各列先按共同类型绑定，
排序表达式随后看到真实的 `column1`、`column2` 等输出列；这些名称不因此在 VALUES 输入表达式中可见。
排序键可引用本层输出或通过标量子查询关联，复用实际执行上下文；落盘保留已经求值的隐藏键，WITH TIES 不重新执行键表达式。
LIMIT/OFFSET 支持有实际声明类型的参数与表达式，转换为 bigint，每次执行先求 OFFSET 再求 LIMIT；
OFFSET NULL 按零行处理，LIMIT NULL 表示不限行数；OFFSET/LIMIT 负数分别报 `2201X`/`2201W`。
本层输出列不能作为计数变量，报 `42P10`；外层关联和子查询自身的局部列分别按真实作用域绑定。
LIMIT 零仍先求计数表达式，不打开行源或排序器；已接入排序的动态计数也使用上述逐次更新的 Top-N 上限。

普通 `UNION ALL` 的全局 LIMIT/OFFSET 也支持表达式、参数和真实标量子查询，括号与未括号集合根使用同一计数路径。
全局计数没有集合输出列或任一分支 FROM 的本层命名空间；只存在于集合输出中的别名报 `42703`，引用不可见的分支限定名报 `42P01`。
真实祖先引用仍可关联，子查询自己的局部列可遮蔽祖先同名列；分支括号内的局部计数与全局计数分别生效。
执行使用该集合查询原有的实际上下文，每次重开先更新上下文，再按 OFFSET、LIMIT 顺序求值一次。
OFFSET 失败不会继续求 LIMIT；计数失败或为零时不打开两个分支。无排序时保持按需读取，有排序时保留全部输入表达式的原有需求。

已接入的 VALUES/集合根支持 `FETCH FIRST|NEXT` 的参数、函数调用、括号表达式等 `c_expr` 及带符号数字字面量；省略计数时为 1。
FETCH 的任意算术表达式应加括号，例如 `FETCH FIRST (1+1) ROWS ONLY`；`FETCH FIRST 1+1 ROWS ONLY` 报 `42601`。
带 ROW/ROWS 后缀的 OFFSET 使用相同的简单值表达式语法；普通 LIMIT/OFFSET 不带该后缀时可使用完整表达式。
裸 NULL（包括只加括号的 NULL）配合 FETCH WITH TIES 在分析时报 `2201W`；
`(NULL::bigint)`、CASE 或参数等表达式在执行时得到 NULL 则不限行数，WITH TIES 也不把它改成零或错误。
WITH TIES 仍要求 ORDER BY，判断同行只使用真实排序键，并取消普通 Top-N 截断。

未指定类型 OID 的参数已支持按实际选中的计数、算术、CAST、CASE/COALESCE 等上下文推导输入声明，
同一参数的多处引用保持实际身份与槽位；计数结果为 bigint 不表示每个输入都声明为 bigint。
这仍是普通元数据分析的有限子集，完整函数签名推导和任意多处参数组合继续开放。
受支持的合法窗口标量子查询（例如计数中的 `SELECT row_number() OVER()`）已进入真实类型化窗口宿主，
可使用自身的行源、过滤和最终子句；关联值及重开继续沿用实际查询上下文。
本层计数直接使用窗口函数经真实 AST 分析报 `42P20`；聚合和集合返回函数也按各自真实角色拒绝，
子查询自身的合法角色不因此被当作本层调用。普通 SELECT 的动态计数及其他未接入组合仍未完整覆盖。
这些扩展不改变保留计划、参数帧、provider、portal 或无效结果格式的既有边界，QRY-06 与原 273 项不因此关闭。

```sql
VALUES (3, 'c'), (1, 'a'), (2, 'b')
ORDER BY column1 + 1 DESC LIMIT 1 OFFSET 1;

(VALUES (3), (1), (2) UNION ALL VALUES (4))
ORDER BY 1 LIMIT (1+1) OFFSET (1-1);

VALUES (3), (1), (1), (2)
ORDER BY column1 FETCH FIRST (1+0) ROWS WITH TIES;
```

查询结果中的实际绑定描述符继续携带枚举类型 OID、长度和 typmod，正常 text/binary 输出使用枚举标签；
SQL NULL、空标签和文本 `NULL` 区分。该支持不等于枚举数组二进制输入/输出、任意自定义类型编解码或有限行数 portal 完成。
预算排序和枚举结果描述符的历史实测见[集合排序与 VALUES 报告](performance-report-2026-10-30.md#集合排序预算与-values-查询子句2026-11-02)；
全局计数与 FETCH 的本轮验证进度、实际性能和开放项以[性能报告](performance-report-2026-10-30.md)的后续记录为准。

会话 `SET [SESSION|LOCAL] work_mem` 现在驱动上述普通物理、普通类型化及已接入的 UNION ALL/VALUES 排序路径，支持 DEFAULT、FROM CURRENT、SHOW、RESET/RESET ALL/DISCARD ALL 与启动 options。
SQL 值范围为 64..2147483647 kB，支持 B/kB/MB/GB/TB（单位区分大小写）及按 PostgreSQL 规则舍入。
普通 SET 在提交后保留，回滚取消；LOCAL 在事务结束时恢复，保存点回滚也恢复。块外 LOCAL 警告 25P01 且无持久效果，非法值仍报错。
没有显式覆盖时跟随最新实例重载，启动 options 的重置默认值保留，FROM CURRENT 成为显式覆盖。排序打开后不改变其已截取的预算。

```sql
SET work_mem = '16MB';
SHOW work_mem;
BEGIN;
SET LOCAL work_mem = '64kB';
SELECT * FROM users ORDER BY AGE;
COMMIT;
RESET work_mem;
```

`pg_settings.setting/unit` 与现有 EXPLAIN SETTINGS 观察有效会话值；目录仍是已有有限列子集。
`current_setting`/`set_config`、函数 SET 子句和内部例程 GUC 完整作用域尚未实现/验收；上述范围以外的排序/算子完整预算也保持开放。
实例 `work_mem_kb` 仍保留项目原生的微型测试预算，区别于 PG SQL 的 64 kB 下限。验证及性能见[会话工作内存报告](performance-report-2026-10-30.md#会话工作内存与实际排序预算2026-11-02)。

最新按需归并的验证、性能与仍开放的资源边界见[最终归并报告](performance-report-2026-10-30.md#最终归并按需输出与排序绑定恢复2026-11-02)。
排序中断仍按 [R185](issue-review-r185-sort-interrupt-propagation.md)及本批报告所列实际范围解释，不据此宣称完整 PostgreSQL cancel 语义；
[R197 COPY 响应/中断归属](issue-review-r197-copy-response-interrupt-scope.md)仍依照其专属记录，不由普通排序资源修复关闭。

### 聚合

`COUNT(*)` 统计当前查询可见且符合条件的行。`COUNT(列名)` 只统计该列值非 `NULL` 的行，空字符串也计入。可以用 `FILTER` 为每个计数指定单独的条件。

```sql
SELECT COUNT(*) FROM users;
SELECT COUNT(*) AS all_orders,
       COUNT(note) FILTER (WHERE quantity > 0) AS orders_with_note
FROM orders;
SELECT COUNT(DISTINCT DEPT) FROM users;
SELECT MAX(SALARY), MIN(SALARY), AVG(SALARY) FROM employees;
SELECT SUM(AMOUNT) FROM orders;

-- GROUP BY
SELECT DEPT, COUNT(*) FROM employees GROUP BY DEPT;
SELECT DEPT, AVG(SALARY) FROM employees GROUP BY DEPT HAVING AVG(SALARY) > 50000;
SELECT DEPT, COUNT(*) FROM employees GROUP BY ROLLUP (DEPT);
SELECT DEPT, TEAM, COUNT(*) FROM employees GROUP BY CUBE (DEPT, TEAM);
SELECT DEPT, COUNT(*) FROM employees GROUP BY GROUPING SETS ((DEPT), ());
```

<a id="group-joined-rows"></a>

### 用两张表算小计和总计

假设 `orders` 记录每笔订单的商品和数量，`products` 记录商品类别，可以直接统计每类商品的订购量，再加一行总计。

```sql
SELECT p.category, sum(o.quantity) AS units, GROUPING(p.category) AS is_total
FROM orders AS o
JOIN products AS p ON p.id = o.product_id
GROUP BY ROLLUP(p.category)
ORDER BY is_total, p.category NULLS LAST;
```

`WHERE` 先筛掉不计入报表的记录，`HAVING` 再筛掉不符合条件的小计。有些连接记录的类别本来就是空值，`is_total` 仍只在总计行显示 1。没有 `FROM` 的查询先从一行开始，`WHERE false` 可以把它筛掉。空分组 `()` 仍能返回一行总计，例如 `SELECT count(*) WHERE false GROUP BY ()` 返回 0。[测试报告](test-report.md#composed-grouping-20261211)

<a id="joined-group-work-mem"></a>

### 分组很多时分批计算

连接或子查询送来很多不同的组时，这条执行路径会参考当前连接的 `work_mem`。先在内存中统计放得下的组，再从临时文件逐批读取其余组的输入。同一条查询不用拆开写，分批与否不会改变按明确顺序返回的结果。

```sql
SET work_mem = '64kB';
EXPLAIN (ANALYZE, FORMAT JSON)
SELECT p.category, sum(o.quantity) AS units
FROM orders AS o JOIN products AS p ON p.id = o.product_id
GROUP BY p.category;
```

实际执行计划里的 `groupMethod` 会显示 `hash memory`（组没分批）或 `hash batches`（写临时文件后分批算）。`groupSpillBytes` 是分批累计写入量，`groupPeakBytes` 是分组节点估算的峰值，不是服务器进程总内存。[测试结果](test-report.md#composed-group-spill-20261211)

<a id="joined-group-integer-reductions"></a>

### 整数总和与平均值可以边读边算

在这条分组路径中，整数列的 `SUM` 和 `AVG` 不用保存每条记录的数值，仅更新总和和计数。空值不参加统计。像 `SUM(DISTINCT o.quantity)` 这样先去重再统计的整数查询，当不同的值在内存中放不下时，可以分批排序再去重，无须让分组本身也分批。

实际计划中的 `integerDistinctSort` 显示是否使用 `external merge`（临时文件归并）。`integerDistinctSpoolRows` 统计交给这道排序处理的记录，可能包含重复值，并不是最终不同值的个数。其他类型、仍需保留输入顺序的汇总函数和其他执行路径不一定有同样的内存限制。[测试结果](test-report.md#prepared-integer-reductions-20261211) · [性能报告](performance-report-2026-10-30.md#prepared-integer-reductions-cost-20261211)

<a id="date-trunc"></a>

### 按当地日期汇总日志

假设 `occurred_at` 是 `timestamptz`，下面的查询按纽约的当地日期统计日志。

```sql
SET TIME ZONE 'America/New_York';

SELECT date_trunc('day', occurred_at, 'America/New_York') AS day_start,
       count(*) AS events
FROM event_log
GROUP BY day_start
ORDER BY day_start;
```

用 `'hour'` 或 `'minute'` 可以统计每小时或每分钟的记录。带时区的输入省略第三个参数时，按当前连接设置的时区划分。输出也按当前连接的时区显示。`timestamp` 输入按原来的日期和时钟划分，返回 `timestamp`。[测试结果](test-report.md#date-trunc-20261211)

生成列的值需要独立于当前连接的设置。对于本身就是 `timestamptz` 的列，可以在生成列表达式中指定时区，例如 `date_trunc('day', occurred_at, 'America/New_York')`。使用连接时区的写法，以及先把无时区时间按连接时区解释的写法，都会在建表时报错。[生成列测试](test-report.md#date-trunc-fold-20261211)

<a id="compare-local-and-zoned-time"></a>

### 比较当地时间和带时区的时间

将 `timestamp` 与 `timestamptz` 比较时，数据库按当前连接的时区解释 `timestamp`。如果其中一侧是 `date`，则从该日的当地零点开始比较。

```sql
SET TIME ZONE 'America/New_York';

SELECT timestamp '2000-01-01 00:00:00'
       = timestamptz '2000-01-01 05:00:00+00' AS same_instant;
```

该查询在纽约时区返回 `true`，将连接时区改为 UTC 后返回 `false`。如果一条业务规则永远按某地的时间执行，可用 `AT TIME ZONE 'America/New_York'` 明确指定时区。[测试结果](test-report.md#mixed-timestamp-comparison-20261211)

<a id="mixed-timestamp-index"></a>

### 用索引查找当地时间对应的记录

直接比较一个时间列和固定时间时，可使用该列已有的普通索引。例如，`occurred_at` 是 `timestamptz` 列，下列查询会按连接时区解释指定的当地时间，并可用 `events(occurred_at)` 上的索引定位少量记录。

```sql
SET TIME ZONE 'America/New_York';

SELECT id FROM events
WHERE occurred_at = timestamp '2024-03-10 02:30:00';
```

如果索引列存的是当地时间，同一个实际时刻可能匹配多个当地时间。纽约开始夏令时的那天，当地的 `02:30` 和 `03:30` 都会匹配 UTC 的 `07:30`。数据库先从索引读取可能匹配的记录，再按 SQL 条件核对。[测试结果](test-report.md#mixed-timestamp-index-20261211)

<a id="date-column-index"></a>

### 用时间查找日期列

`date` 列存的是日期。和 `timestamp` 比较时，把日期当成当天零点。和 `timestamptz` 比较时，先按连接时区确定当地零点对应的实际时刻。

```sql
SET TIME ZONE 'America/New_York';
CREATE INDEX orders_day_idx ON orders (order_day);

SELECT id FROM orders
WHERE order_day = timestamptz '2000-01-01 05:00:00+00';
```

在纽约时区，这条查询找的是 `2000-01-01` 那天的记录。日期索引会统一 `2000-1-1` 和 `2000-01-01` 的写法。旧版创建的索引可以用 `REINDEX INDEX orders_day_idx` 重建，日期主键可用 `REINDEX TABLE orders` 重建。[测试结果](test-report.md#date-column-index-20261211)

<a id="date-trunc-index-range"></a>

### 用时间列的索引查找一个时间段

假设 `occurred_at` 是 `timestamp`。下面的查询可以让数据库先到时间索引里找 `08:15` 到 `08:16` 之间的记录，再核对查询条件。

```sql
CREATE INDEX event_log_time_idx ON event_log (occurred_at);

SELECT *
FROM event_log
WHERE date_trunc('minute', occurred_at) = timestamp '2026-12-11 08:15:00';
```

筛选能命中少量记录时，这个索引最有用。时间列是 `timestamptz` 时，这条索引读取路径支持 `date_trunc` 的第三个参数明确写为 `'UTC'`。[验证](test-report.md#date-trunc-index-range-20261211)

<a id="date-trunc-expression-index"></a>

### 给按当地日期查日志的条件建索引

假设 `occurred_at` 是 `timestamptz`。下面的索引保存每条日志所属的纽约日期的起点。查询使用同一个写法，可以找到纽约当地 2024 年 3 月 10 日的日志。当天进入夏令时，零点是 UTC 05:00，次日零点是 UTC 04:00。

```sql
CREATE INDEX event_log_ny_day_idx ON event_log
    (date_trunc('day', occurred_at, 'America/New_York'));

SELECT * FROM event_log
WHERE date_trunc('day', occurred_at, 'America/New_York')
      = timestamptz '2024-03-10 05:00:00+00';
```

如果列的类型是 `timestamp`，可以写 `date_trunc('day', occurred_at)`。对于 `timestamptz` 列，建索引必须指定固定时区，省略时区会返回 `42P17`。数据库在写入和修改记录时更新索引，可用 `REINDEX INDEX event_log_ny_day_idx` 重建。索引适合只命中少量记录的查询。[验证范围](compatibility-contract.md#date-trunc-expression-index-scope) · [测试结果](test-report.md#date-trunc-expression-index-20261211)

<a id="date-bin"></a>

### 按固定时长汇总记录

```sql
SELECT date_bin('15 minutes', occurred_at, timestamp '2026-01-01 00:02:30') AS bucket,
       count(*) AS events
FROM event_log
GROUP BY bucket
ORDER BY bucket;
```

假设 `occurred_at` 是 `timestamp`，这条查询按 15 分钟统计，边界是 00:02:30、00:17:30、00:32:30 等。每行的 `bucket` 是所在时间段的开始时间。起点之前的数据也按相同间隔向前划分。

时长必须大于零，不能包含月或年。如果用带时区的时间，这里的“一天”固定为 24 小时，不一定恰好跨到当地的下一天零点。[测试结果](test-report.md#date-bin-20261211)

<a id="degree-trigonometry"></a>
### 直接用角度算三角函数

`sind`、`cosd`、`tand` 和 `cotd` 的输入是角度。`asind`、`acosd`、`atand` 和 `atan2d(y, x)` 返回角度。普通的 `sin`、`cos` 等函数仍用弧度。

```sql
SELECT sind(30), cosd(90), tand(45), atan2d(1, -1);
```

这条查询返回 0.5、0、1、135。结果是双精度浮点数，非特殊角度仍是近似值。反正弦和反余弦的输入在 -1 到 1 之外会报错。任一参数是 `NULL` 时，结果是 `NULL`。[测试结果](test-report.md#degree-trigonometry-20261211)

<a id="constant-logarithms"></a>
### 对固定数字求对数

如果一列结果都是同一个固定数字的对数，数据库可以直接复用算好的值。用表里的字段作为参数时，仍按行计算。

```sql
SELECT ln(2::numeric) AS natural_log;
SELECT log(2, 8) AS base_two_log;
SELECT ln(-1::numeric);
```

前两条返回 `0.6931471805599453` 和 `3.0000000000000000`。最后一条会先报错，不返回表头。对固定的负数取对数，即使加上 `LIMIT 0`，也会报这个错。[测试结果](test-report.md#numeric-log-planning-20261211)

<a id="trim-decimal-zeros"></a>
### 去掉小数末尾多余的零

如果只想去掉 `numeric` 小数末尾的零，又希望结果仍能继续计算，可以用 `trim_scale()`。

```sql
SELECT trim_scale(8.4100) AS amount, trim_scale(8.4100) + 0.005 AS total;
```

这两列分别返回 `8.41` 和 `8.415`。函数不会四舍五入，也不会改变原列里保存的内容。需要固定保留两位的小数时，不要使用这个函数。[测试结果](test-report.md#numeric-trim-scale-20261211)

<a id="joined-group-numeric-reductions"></a>

### 小数总和与平均值也能边读边算

同一条分组路径遇到 `numeric` 列时，`SUM` 和 `AVG` 用十进制累计，不把金额转换成近似的浮点数。相同的值即使小数位数不同也只记一次，例如 `COUNT(DISTINCT amount)` 会把 `1.00` 和 `1` 看成相同金额。`SUM(DISTINCT amount)` 和 `AVG(DISTINCT amount)` 也先去重再算。

实际计划中的 `numericDistinctSort` 表示一次去重是在内存里完成，还是使用了临时文件。`numericDistinctSpoolRows` 是交给排序的记录数，包含重复值。该路径不改变 `numeric` 的存储格式和结果精度上限。浮点数、`money` 及其他统计函数不属于本次优化。[测试结果](test-report.md#prepared-numeric-reductions-20261211) · [性能报告](performance-report-2026-10-30.md#prepared-numeric-reductions-cost-20261211)

<a id="window-after-grouping"></a>

### 给分组后的结果排名或算累计

`OVER` 读取经过 `GROUP BY` 和 `HAVING` 的结果，不再读取每笔订单。下面按类别汇总销量，只有至少卖出十件的类别才参加排名。用类别名称打破销量相同的情况。

```sql
SELECT p.category,
       sum(o.quantity) AS units,
       row_number() OVER (ORDER BY sum(o.quantity) DESC, p.category) AS position
FROM orders o JOIN products p ON p.id = o.product_id
GROUP BY p.category
HAVING sum(o.quantity) >= 10
ORDER BY position;
```

同样可以在 `OVER` 里对各组的总量做累计，例如 `sum(sum(o.quantity)) OVER (ORDER BY p.category ROWS UNBOUNDED PRECEDING)`。`ROLLUP` 的小计和真实空值可用 `GROUPING()` 区分。分组可以根据 `work_mem` 分批，后面的窗口步骤也可独立决定是否暂存整行。[窗口行的内存设置](#window-row-work-mem) · [测试结果](test-report.md#grouped-window-20261211)

<a id="distinct-grouping-sets"></a>

多套小计规则可以放在同一个 `GROUP BY` 中。如果它们都生成部门小计，`GROUP BY DISTINCT` 可以只算一次。

```sql
SELECT dept, team, GROUPING(dept, team) AS subtotal_kind, count(*) AS n
FROM employees
GROUP BY DISTINCT ROLLUP(dept), ROLLUP(dept, team);
```

这条查询仍分别返回团队小计、部门小计和总计。`GROUP BY ALL` 或省略修饰词会保留重复规则。`GROUP BY DISTINCT` 不等同于 `SELECT DISTINCT`，不同规则即使算出一样的值也各保留一行。实际为 `NULL` 的分组值可用 `GROUPING()` 和小计补出的 `NULL` 区分。[测试报告](test-report.md#distinct-grouping-sets-20261211)

<a id="order-number-range"></a>
要查订单编号的范围，可以在一条查询中取最小值和最大值。下面的例子只看编号大于等于 100、小于 200 的订单。

```sql
CREATE TYPE delivery_step AS ENUM ('queued', 'working', 'done');
CREATE TABLE deliveries (id bigint PRIMARY KEY, step delivery_step);
INSERT INTO deliveries VALUES (91, 'done'), (138, 'queued'), (117, 'working');
SELECT min(id), max(id) FROM deliveries WHERE id >= 100 AND id < 200;
SELECT min(DISTINCT step), max(DISTINCT step) FROM deliveries;
```

第一条查询返回 117 和 138。编号是整数主键，数据库可以从索引的两端查找。第二条返回 `queued` 和 `done`，先后顺序取自建表前的状态声明。没有符合条件的记录时，两列都返回 `NULL`。[测试结果](test-report.md#order-number-range-20261128)

<a id="delivery-stage-order"></a>
如果订单状态还需要额外约束，可以在枚举上定义一个域。下面的域要求每条记录都填写状态。查询时，把状态转回枚举，便可以按“排队、处理中、完成”的顺序取最小值和最大值。

```sql
CREATE TYPE parcel_stage AS ENUM ('queued', 'working', 'done');
CREATE DOMAIN required_stage AS parcel_stage NOT NULL;
CREATE TABLE parcels (id integer PRIMARY KEY, stage required_stage);
INSERT INTO parcels VALUES (1, 'done'), (2, 'queued'), (3, 'working');
SELECT min(stage::parcel_stage), max(stage::parcel_stage) FROM parcels;
```

结果是 `queued` 和 `done`。直接写 `min(stage)` 会报 42883，因为这个函数要求传入枚举本身。若要找出走得最远的一步，单写 `max(stage::parcel_stage)` 即可。[测试结果](test-report.md#delivery-stage-order-20261129)

<a id="sum-integer-quantities"></a>
假设订单表的 `quantity` 列是整数。下面的查询合计所有订单的件数，跳过数量为空的订单。表为空或所有数量都为空时，结果为 `NULL`。即使总数超过 32 位整数范围，`SUM(integer)` 和 `SUM(smallint)` 也可以用 `bigint` 返回结果。

```sql
SELECT SUM(quantity) AS total_items FROM orders;
```

<a id="distinct-products"></a>
同一种商品可能出现在多笔订单里。用 `COUNT(DISTINCT product_id)` 可以统计出现过的商品种类。用 `AVG(DISTINCT price)` 可以计算不同价格的平均值，每种价格只算一次。

```sql
CREATE TABLE order_lines (product_id bigint, price integer);
INSERT INTO order_lines VALUES (101, 2), (101, 2), (102, 10), (NULL, NULL);
SELECT count(DISTINCT product_id) AS products FROM order_lines;
SELECT avg(DISTINCT price) AS average_price FROM order_lines;
```

第一条查询返回 2，第二条返回 6。缺失的价格会跳过。如果所有价格都缺失，平均值为 NULL。按整数编号去重时可以区分相邻的 64 位整数，包括超过 9,007,199,254,740,992 的编号。[测试结果](test-report.md#distinct-products-20261128)

<a id="ordered-prices"></a>
用上面的订单明细计算平均价时，也可以指定输入价格的顺序。对于这些整数价格，升序和降序都得到 6。浮点数相加时可能有舍入误差，换个顺序有时会改变平均值。

```sql
SELECT avg(DISTINCT price ORDER BY price DESC) AS average_price FROM order_lines;
```

去重和排序一起用时，排序表达式必须出现在函数的参数中。例如，去重价格时按商品编号排序会报错。只需要平均价时，直接写 `avg(DISTINCT price)` 即可。[测试结果](test-report.md#ordered-prices-20261128)

<a id="aggregate-key-filter"></a>
一个查询也可以合计一批订单的件数，同时统计另一批订单的笔数。假设订单编号 `id` 是整数主键，每个 `FILTER` 只筛选它前面的那项统计。

```sql
SELECT SUM(quantity) FILTER (WHERE id BETWEEN 1 AND 17) AS items,
       COUNT(*) FILTER (WHERE id BETWEEN 81 AND 87) AS orders
FROM orders;
```

两个编号范围很小时，数据库可以通过主键直接找到相关订单。范围重叠时，同一笔订单只读一次，各项统计仍各算各的。若还要计算全表的 `COUNT(*)`，就需要读取其余订单。[执行计划与测试](test-report.md#aggregate-key-filter-20261128)

在受支持的普通表上，多个计数可以共用一次扫描。`EXPLAIN ANALYZE` 中 `StoredCount` 下直接显示 `TableScan` 时，数据库读取每条可见记录后直接累计数目。适用的筛选包括空值检查、受支持的文本比较、文字长度和整数比较。[测试](test-report.md#ordinary-stored-count-20261123) · [性能](performance-report-2026-10-30.md#ordinary-stored-count-cost-20261123)

如果比较条件无法同时成立，例如 `quantity > 10 AND quantity < 5`，受支持的计数可以在读取表行前确定结果为 `0`。`EXPLAIN ANALYZE` 会在 `StoredCount` 上显示 `emptyInput=true`。每个 `FILTER` 都会与 `WHERE` 一起检查，有其他计数需要读表时，它们仍共用一次扫描。[测试](test-report.md#ordinary-count-constraints-20261123) · [性能](performance-report-2026-10-30.md#ordinary-count-constraints-cost-20261123)

### JOIN

```sql
SELECT * FROM users INNER JOIN orders ON users.ID = orders.USER_ID;
SELECT * FROM users LEFT JOIN orders ON users.ID = orders.USER_ID;
SELECT * FROM users RIGHT JOIN orders ON users.ID = orders.USER_ID;
SELECT * FROM users FULL OUTER JOIN orders ON users.ID = orders.USER_ID;
SELECT * FROM users CROSS JOIN orders;

-- NATURAL JOIN
SELECT * FROM users NATURAL JOIN user_profiles;

-- JOIN USING
SELECT * FROM users JOIN orders USING (ID);

-- 多表 JOIN
SELECT u.NAME, o.AMOUNT, p.PRODUCT_NAME
FROM users u
JOIN orders o ON u.ID = o.USER_ID
JOIN products p ON o.PRODUCT_ID = p.ID;

-- FOR UPDATE
SELECT * FROM users WHERE ID = 1 FOR UPDATE;
SELECT * FROM users WHERE ID = 1 FOR SHARE;
SELECT * FROM users WHERE ID = 1 FOR NO KEY UPDATE;
SELECT * FROM users WHERE ID = 1 FOR KEY SHARE;
SELECT * FROM users WHERE ID = 1 FOR UPDATE NOWAIT;
SELECT * FROM users WHERE ID = 1 FOR UPDATE SKIP LOCKED;
```

#### 整数等值连接

对于使用同类型 `SMALLINT`、`INTEGER` 或 `BIGINT` 做等值判断的受支持连接，例如 `ON users.id = orders.user_id`，执行器可以重用已经读过的右侧记录。第一次读完右侧后，如果编号按读取顺序连续递增或递减，且没有空值，就能用编号直接算出记录的位置。直接定位只需记下起点、方向和行数。遇到间隔、重复或空值时，可以按 `work_mem` 上限建立有序查找表，空间不足时继续顺序比较。

每条候选记录仍需满足原连接条件，外连接也会保留该输出的未匹配行。如果 `LIMIT` 在第一次扫描结束前已经取够行，就会提前停止。`EXPLAIN (ANALYZE, FORMAT JSON)` 对已启用查找的节点会显示 `integerKeyLookupMode` 为 `direct`（直接定位）或 `sorted`（有序查找表）。[执行计划和测试](test-report.md#integer-join-direct-20261120)

### 子查询

```sql
-- IN 子查询
SELECT * FROM users WHERE ID IN (SELECT USER_ID FROM orders);

-- EXISTS 子查询
SELECT * FROM users u WHERE EXISTS (SELECT 1 FROM orders o WHERE o.USER_ID = u.ID);

-- ANY/ALL
SELECT * FROM employees WHERE SALARY > ANY (SELECT SALARY FROM managers);
SELECT * FROM employees WHERE SALARY > ALL (SELECT SALARY FROM interns);

-- 标量子查询
SELECT NAME, (SELECT COUNT(*) FROM orders o WHERE o.USER_ID = u.ID) AS order_count FROM users u;

-- 派生表
SELECT * FROM (SELECT ID, NAME FROM users WHERE AGE > 20) AS adults;
```

### UNION / INTERSECT / EXCEPT

```sql
SELECT NAME FROM active_users
UNION
SELECT NAME FROM archived_users;

SELECT NAME FROM active_users
UNION ALL
SELECT NAME FROM archived_users;

SELECT A FROM t1 INTERSECT SELECT A FROM t2;
SELECT A FROM t1 EXCEPT SELECT A FROM t2;
```

普通查询合并时，无类型的 `NULL` 和字符串字面量可以按同一列的类型转换。下面的查询返回 `NULL`、`7` 和 `8`，列类型为整数。串联多个 `UNION` 时，每一对查询分别确定共同类型。括号可以改变合并顺序。[协议与类型验证](test-report.md#ordinary-set-20261123)

```sql
SELECT 7 AS id UNION SELECT NULL UNION SELECT '8' ORDER BY id NULLS FIRST;
```

### CTE (公用表表达式)

```sql
WITH vip_users AS (SELECT ID, NAME FROM users WHERE VIP = 1)
SELECT vip_users.NAME, orders.AMOUNT
FROM vip_users JOIN orders ON vip_users.ID = orders.USER_ID;

-- RECURSIVE CTE
WITH RECURSIVE cte AS (
    SELECT 1 AS n UNION ALL SELECT n + 1 FROM cte WHERE n < 100
)
SELECT * FROM cte;
```

只读 `WITH` 或 `FROM (SELECT ...)` 从普通表读取并传递列或字面值时，外层查询可以逐行取数。例如 `WITH q AS (SELECT id, quantity FROM orders) SELECT id, quantity * 2 FROM q LIMIT 5` 取够五条就可以结束。筛选或排序仍按各自需要读取数据。计算出错时，已完成的结果继续按普通查询规则返回。[测试](test-report.md#logical-read-demand-20261123) · [性能](performance-report-2026-10-30.md#logical-read-demand-cost-20261123)

在 `WITH` 中写入数据时，其他查询只能读取 `RETURNING` 返回的列。例如，`WITH changed AS (UPDATE orders SET quantity = 2 WHERE id = 7 RETURNING id) SELECT id FROM changed` 会返回更新的订单编号。没有 `RETURNING` 的写入仍会执行，前提是语句其余部分没有把它当表读取。普通查询在写入前检查这种引用，即使外层有 `LIMIT 0`。[测试](test-report.md#cte-command-visibility-20261123)

### 窗口函数

2026-11-03，基于源码 `9f019ffa` 的前批最终 C9 程序 `c696d3b2` 已将受支持的普通窗口查询接入
Main、Core 和 SQL 子查询共用的类型化 WindowAgg。它执行真实行源、WHERE、窗口计算、投影及最终子句；
支持已接入的 derived table、CTE、实际 Main/SourceContexts JOIN 和关联子查询，
同一算子图重开时保留真实外层上下文与拥有值的类型、NULL 和对象元数据。
这不代表通用 Core JOIN 已完成 lowering，也不扩大保留计划或参数帧的既有职责。

支持命名窗口及合法继承、ROWS/GROUPS 和数值排序键的 RANGE、合法空帧及
EXCLUDE CURRENT ROW/GROUP/TIES/NO OTHERS。frame offset 按原始 OVER/WINDOW 子句的实际 stage 初始化；
共享排序键不合并独立 frame 的初始化。带 offset 的 DATE/INTERVAL RANGE 仍缺少完整 temporal in_range 支持。
排名、NTILE、LAG/LEAD、FIRST/LAST/NTH_VALUE 使用真实窗口行与帧；
聚合支持已绑定签名的 COUNT/SUM/AVG/MIN/MAX、BOOL_AND/BOOL_OR/EVERY、标量 ARRAY_AGG、
TEXT/BYTEA STRING_AGG 及整数/BIT 的 BIT_AND/BIT_OR/BIT_XOR。

每行按需求只求值一次的完整分区/排序键可供后续 stage 和匹配的投影子树、窗口参数及 FILTER 复用；
frame offset 不使用这种输入值复用。241 项输入键协议控制与 PG 18.6 的规范化值、计数及消息字节一致。
参数、LAG/LEAD 默认值和聚合 FILTER 的实际求值需求保留，FILTER 先于被过滤行的聚合参数。
仅在实际窗口生产者保证最终 ORDER BY 为已有顺序的兼容前缀时省去最终 Sort；
方向、表达式或分区顺序不兼容时仍排序。窗口 WITH TIES 使用已有键值判断同行，
仍读取首个非同行边界行，OFFSET 跳过的行及边界行保留相应求值和错误需求；LIMIT 0 不打开输入。

AVG 使用实际声明的结果类型；NUMERIC 保留精确十进制，受支持的 INTERVAL 除法及窗口 AVG
已补月到日、日到微秒的余数换算与舍入，未据此宣称完整 interval 运算兼容。
统计窗口聚合（方差/标准差、相关/协方差、回归）的合法签名仍报 `0A000`；
window DISTINCT、聚合内部 ORDER BY、数组值 ARRAY_AGG 及完整聚合族仍未完成。

<a id="window-row-work-mem"></a>

窗口计算需要回头查前面的行或提前查后面的行时，已接入的类型化窗口步骤会按当前会话的 `work_mem` 管理保存的整行数据。放不下时，把整行写入临时文件，需要时按原来的行号取回。最近读过的少量行会留在内存，回读本身不会重新扫描表或再算已求值的排序键。

`EXPLAIN (ANALYZE, FORMAT JSON)` 的 `windowRowStorage` 显示整行数据保留在 `memory` 还是 `disk`。`windowPayloadPeakBytes` 是整行数据的内存估算，`windowPayloadSpillBytes` 是写入的行数据大小，`windowPayloadReadRows` 是从临时文件重新读出的次数，可能大于行数。排序键、分组与同行位置、临时文件偏移、累计结果和其他算子内存不计在内。单条特别宽的记录仍须能在内存中读取。[验证](test-report.md#window-row-spill-20261211) · [性能报告](performance-report-2026-10-30.md#window-row-spill-cost-20261211)

随后基于 `b04db801` 的 C1 程序 `56d06bca`，只在窗口私有实现 `85aef835` 中增加整数键缓存。
仅当实际比较已遇到非 NULL、无枚举比较绑定的两个键，原始类型同为 `smallint`、`integer` 或 `bigint`，
且真实已绑定 OID 分别为 21、23 或 20 时，才在该 stage 拥有的键单元首次比较时解析并缓存精确整数。
OID 为 0、真实 domain、仅有类型显示名而缺少权威 OID 的别名/隐藏表达式，以及未完整解析或越界的文本，
继续交原比较器处理；缓存覆盖范围不足不会新增 SQL 拒绝。原 NULL 方向、同行、参数来源、frame/provider、
Main、共享比较器及 R185 排序 helper 均未改动，重开不复用上次执行的解析值。

缓存有内存代价：所有缓冲 Input 行都增加 vector 头和外层容量占用，含纯回退类型；
行内整数 payload 和 stage 类型元数据按实际比较需求分配。close 释放行内 payload 和类型元数据，
外层缓冲容量仍可保留至算子图销毁；这既不是窗口 work_mem/spill 支持，也不是 RSS 降低的证据。
额外 18 个进程的 162 次 allocator 快照全部完成：1,000 行整数控制首/末行的 uordblks 中位差为 +68,160 B，
文本回退为 +22,544 B、单行为 +48 B；这些进程分配器快照不是精确 live 对象或真实峰值测量。
该 C1 批次的 71 个 native 入口全部通过（新增 36 项控制）；61 个协议入口为 56 通过、5 失败。
新增 143 项协议控制保留 14 项与 C9 完全相同的既有差异，其余四个失败入口的观察也未变化。
共同八类查询的 public cursor 独立执行阶段进程 CPU p50 降低 41.85–61.90%，C++ 分配请求减少 53.89–63.96%。
另行完成的整 SQL 24 组对照中，4 MB/16 MB 的 16 项 p50 均比两次 C9 低 22.3–39.1%；
64 kB 只有 2 项比两旧都快，3 项比两旧都慢（partition_lag、running_sum、partition_full_sum），其余混合。
64 kB 的 C9 首/回测漂移为 +13.2% 至 +75.8%，仍无统一加速结论，也不重写前批对 old58 的七类慢项或 PG 倍率。
前批 35 项数据正确、但停机失败的记录继续保留，本批未重跑。
缓存证据与限制见[窗口整数键缓存报告](performance-report-2026-10-30.md#窗口整数键缓存与实际执行成本2026-11-03)。

基于 `d7793044` 的中间候选 S2 程序 `779617cb` 补入受支持形状的窗口结果共享，以下 S2 测量按原代别保留。
同一真实窗口定义中，等价且非 volatile 的窗口调用可以复用结果；是否 volatile 按实际函数声明及参数/FILTER 判断。
含 volatile 参数的调用不会全局合并：只有实际最终 Sort 保留下层排序输入投影时，最后一个实际需要的窗口 stage
才按“先保留必须提前计算的完整目标，再抽取可推迟目标中的窗口节点”的规则共享等价完整结果。
对这种 volatile 排序投影复用，没有最终 Sort、已由窗口顺序省去 Sort、不同窗口定义或独立 SQL 子查询站点继续保留各自需求；
保留包装表达式内的窗口子节点也不等于已有独立结果，普通标量调用不会因此共享。
每次打开算子从实际需要的别名中选代表，每行计算后向各原结果列分发拥有值，保留类型、NULL、record/OID/数组元数据；
新增共享只向该行分发，不以跨行或跨重开结果缓存替代后续求值，也不替换原参数 frame/provider。

S2 的准备期 v4 只按必要候选构造身份，并在本次准备内复用同一原 AST 的元数据字符串；没有新增表达式求值或 SQL 重写。
固定新 220 项在 PG 18.6、S2 均无差异，前版 C1 的 27 项差异全部消除；原 143 项的失败从 14 降至 8，原四个失败入口的 1641 项观察不变。
72 个 native 入口通过。首次完整 62 个协议入口为 56/6，其中一个入口在连接启动时失败、尚未执行其 190 项 SQL；
保留该记录后，同源 S2 独立复核完整采集 190 项、0 预期差异，最终 62 个独立入口为 57 通过、5 保留失败。
512 行真实 heap 的已绑定游标成本控制中，重复两份/四份 LAG 的累计 C++ 分配请求分别减少 44.65%/69.70%，
单份 LAG 仍多 1 次请求、8 B；这不代表 SQL 速度、峰值内存或 RSS 改善。
另行完成的资源 55 项全部符合预期，包括 40 次完整读取、一次预期终止及 14 项 SET；40,000 行、118,000 单元值校验通过。
64 kB 的最终 TypedSort 最多观察到两个临时 FD，EOF 后无残留且同目录重开成功；这不证明窗口内存受预算限制，也不关闭旧停机失败。
三预算整 SQL 对照保留 1296 次计时、324 次预热和 18 项 SET/SHOW，共 1,638 次请求、1,620,000 行和 4,725,000 单元，均符合固定值预期。
速度没有全面改善：共同八类的 24 项中，17 项的 S2 p50 高于两次 C1；重复两份/四份 LAG(length) 的三预算控制则较两旧分别降低 37.95–41.66%/64.46–66.16%。
全部 36 项、旧版漂移、规则及剩余范围见[窗口结果共享报告](performance-report-2026-10-30.md#窗口结果共享与排序投影2026-11-03)。
窗口内存治理、完整已分析表达式等价及复合 binary 输出等仍有缺口，原 273 项及旧停机失败记录不因本批通过而关闭。

当前 S3 程序 `aa52b5fe` 保留同一共享规则，只让结果映射和调用顺序均未变化的 stage 使用原类型化需求检查和 owning move 循环。
任何可能共享、隐藏 ORDER 重排或仅别名被需求的组继续走原 S2 通用路径；实际参数 frame/provider、窗口键、帧和普通 Core 规划职责不变。
S3 的 72 个 native 入口通过，完整 62 个协议入口首轮为 57 通过、5 保留失败。
新 220 项及原 143 项的全部原始观察与 S2 相同；原四个失败入口的 1641 项也保持原响应。
190 项此次首轮完整通过，服务端原始帧与 S2 独立复核逐项相同；随机私有命名使请求日志不同，S2 原启动失败仍保留。
512 行公开游标控制中，单份 LAG 的分配请求恢复为与 C1 相同的 226489 次；两份/四份 LAG 的请求仍分别减少 44.65%/69.70%。
S3 同范围资源 55 项独立通过，仍不证明窗口预算、任意写入恢复或旧停机问题已完成。
S3 三预算整 SQL 对照已完成 1296 次计时、324 次预热及 18 项 SET/SHOW，共 1,638 次请求；1,620,000 行/4,725,000 单元均符合固定预期。
共同八类的 24 项按 p50 数值为 3 项低于两次 C1、16 项高于两旧、5 项居间；64 kB 的共同八项全部高于两旧，不能称整体提速。
重复两份/四份 LAG(length) 的三预算控制较两旧分别降低 37.94–40.83%/63.65–66.34%。这些是独立 C1/S3/C1 窗口，
上面的 S2 全部 36 项、慢值和诊断继续保留，不将两轮结果当作同窗 S3/S2 速度比；完整样本与漂移见[窗口结果共享报告](performance-report-2026-10-30.md#窗口结果共享与排序投影2026-11-03)。

最新暂存容量优化的两版候选均未接受，当前程序仍为S3；减少分配不代表查询稳定提速。
完整三预算对照、冷/热执行成本及尚未接受的类型输出提案见[本批报告](performance-report-2026-10-30.md#窗口暂存分配与类型输出调研2026-11-03)。
SQL接口和C++17标准不因这轮研究变化，未宣称补齐record/array二进制输出或窗口内存预算。

前批宿主证据与性能边界见[类型化窗口宿主报告](performance-report-2026-10-30.md#类型化窗口宿主与有序输出复用2026-11-03)；
历次专项保留在[逐项修复进度](review-fixes-2026-10-13.md)和[frame 说明](issue-review-r04-window-frame-boundaries.md)。
以下示例展示已支持语法的使用方式，不代表完整 PostgreSQL 窗口兼容。

```sql
SELECT NAME, ROW_NUMBER() OVER (ORDER BY SCORE DESC) FROM users;
SELECT NAME, RANK() OVER (ORDER BY SCORE DESC) FROM users;
SELECT NAME, DENSE_RANK() OVER (ORDER BY SCORE DESC) FROM users;
SELECT NAME, LAG(NAME, 1) OVER (ORDER BY AGE) FROM users;
SELECT NAME, LEAD(NAME, 1) OVER (ORDER BY AGE) FROM users;
SELECT NAME, FIRST_VALUE(NAME) OVER (ORDER BY SCORE) FROM users;
SELECT NAME, LAST_VALUE(NAME) OVER (ORDER BY SCORE) FROM users;
SELECT NAME, NTILE(4) OVER (ORDER BY SCORE) FROM users;
SELECT NAME, PERCENT_RANK() OVER (ORDER BY SCORE) FROM users;
SELECT NAME, CUME_DIST() OVER (ORDER BY SCORE) FROM users;

-- PARTITION BY + ORDER BY
SELECT NAME, DEPT, ROW_NUMBER() OVER (PARTITION BY DEPT ORDER BY SALARY DESC)
FROM employees;

-- 聚合参数也可以是表达式，结果保留声明类型和 SQL NULL
SELECT NAME, SUM(SALARY + 100) OVER (
    PARTITION BY DEPT ORDER BY AGE ROWS BETWEEN 1 PRECEDING AND CURRENT ROW
) AS total FROM employees;

-- EXCLUDE CURRENT ROW / GROUP / TIES / NO OTHERS
SELECT NAME, AVG(SALARY) OVER (ORDER BY AGE ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING EXCLUDE CURRENT ROW)
FROM employees;
```

### EXPLAIN

```sql
EXPLAIN SELECT * FROM users WHERE ID = 1;
EXPLAIN (ANALYZE) SELECT * FROM users WHERE AGE > 20;
EXPLAIN (ANALYZE, BUFFERS) SELECT * FROM users;
EXPLAIN (FORMAT JSON) SELECT * FROM users;
```

<a id="explain-timing"></a>

要省去逐步计时，可以加 `TIMING OFF`。数据库仍会执行语句并报告各步骤的实际行数。需要缓存访问统计时可加 `BUFFERS ON`。

<a id="explain-summary"></a>

`SUMMARY` 控制整份报告末尾的计划与执行耗时。普通 `EXPLAIN` 默认省略汇总，`SUMMARY ON` 可查看生成计划的耗时。`EXPLAIN ANALYZE` 默认显示计划与执行耗时。下例省去逐步计时、缓存统计和耗时汇总，保留实际行数。

```sql
EXPLAIN (ANALYZE, TIMING OFF, BUFFERS OFF, SUMMARY OFF)
SELECT id FROM users WHERE age > 20;
```

对两张表直接按列等值连接的 `SELECT *`，再次执行普通 `EXPLAIN` 时会重新核对表与连接列。如果上次显示的计划仍可用，就无需再次构建计划。更改表结构后，相关查询会重新生成计划。[缓存和表结构变更验证](test-report.md#legacy-join-explain-reuse-20261120)

受支持的同类型整数等值连接，可以直接查看带筛选、排序或分页的执行计划。下面的例子按用户编号连接，并取排序后的前五条订单。去掉 `ANALYZE` 可以只看计划，保留它则会实际执行并报告各步骤处理的行数。

```sql
EXPLAIN (ANALYZE, FORMAT JSON, TIMING FALSE)
SELECT u.id, o.id AS order_id
FROM users AS u JOIN orders AS o ON u.id = o.user_id
WHERE u.id > 0
ORDER BY o.id
LIMIT 5;
```

此处的连接键为同类型的 `SMALLINT`、`INTEGER` 或 `BIGINT`。范围包括普通源表与简单派生表的内连接和外连接。[验证范围](test-report.md#integer-join-explain-20261120)

---

## 7. 事务控制

```sql
BEGIN;
BEGIN TRANSACTION;
BEGIN TRANSACTION ISOLATION LEVEL REPEATABLE READ;
BEGIN READ ONLY;
BEGIN TRANSACTION READ WRITE;

-- DML 操作...
COMMIT;
ROLLBACK;

-- AND CHAIN / AND NO CHAIN
COMMIT AND CHAIN;
COMMIT AND NO CHAIN;
ROLLBACK AND CHAIN;
ROLLBACK AND NO CHAIN;

-- SAVEPOINT
SAVEPOINT sp1;
ROLLBACK TO SAVEPOINT sp1;
RELEASE SAVEPOINT sp1;

-- PREPARE TRANSACTION / COMMIT PREPARED
PREPARE TRANSACTION 'txn_001';
COMMIT PREPARED 'txn_001';
ROLLBACK PREPARED 'txn_001';
```

包含跨语句 DDL CREATE undo 的事务暂不支持 `PREPARE TRANSACTION`；请先完成 `COMMIT` 或 `ROLLBACK`。

事务访问临时表后，`PREPARE TRANSACTION` 会返回 `0A000`，并回滚整个事务。受支持的子查询在语句准备阶段引用临时表时，也会记录这次访问。回滚到保存点后，外层事务仍保留该记录。 [临时表与事务测试](test-report.md#temp-prepare-subqueries-20261123)

正常启动时，如果数据库需要用事务备份撤销未提交的表结构修改，仍存在的序列会保留已经发出的编号。恢复备份失败时，数据库会停止启动并保留备份，以便排除故障后重试。普通 `CREATE TABLE` 在显式事务中尚有一项限制。如果进程在提交建表前异常退出，重启后可能还留有一张空表。[重启验证](test-report.md#ddl-image-sequence-recovery-20261119)

<a id="redo-schema-20261224"></a>

### 异常停机后重新连接

服务器启动时会自动恢复数据。在检查点之后反复改写少数表的工作负载中，恢复时可以复用已经读过的表结构，减少重新接受连接之前的等待。无需修改配置或重建表。实际用时还取决于日志量、涉及的表数、磁盘速度和需要重建的索引。

[两次强制重启的数据核对](test-report.md#redo-schema-20261224) · [重连计时](performance-report-2026-10-30.md#redo-schema-20261224)

### 在事务里锁住一张表

`ACCESS SHARE` 可与其他事务的普通读写并存，`ACCESS EXCLUSIVE` 会阻挡其他事务访问该表。省略模式时请求排他锁。可以在已持有共享表锁的事务里请求排他锁。

```sql
BEGIN;
LOCK TABLE orders IN ACCESS SHARE MODE;
SAVEPOINT before_write;
LOCK TABLE orders IN ACCESS EXCLUSIVE MODE NOWAIT;
```

如果碰到冲突，`NOWAIT` 立即返回 `55P03`。回滚到 `before_write` 会保留原来的共享锁。即使升级成功，再回滚到该保存点也能恢复共享模式。示例中的新写法用于单表，并要求处于事务内。旧的简写 `SHARE` 和 `EXCLUSIVE` 仍分别对应本项目的共享和排他模式。[测试范围](test-report.md#table-page-lock-upgrade-20261122)

### 顾问锁

顾问锁按数据库和编号区分。一个 64 位整数和一对 32 位整数分别对应两组锁。多个连接可以同时持有同一编号的共享锁，排他锁会阻止其他连接取到该编号的锁。

- 会话锁可以重复申请。每申请一次就要释放一次。`pg_advisory_unlock_all()`、`DISCARD ALL`、切换数据库和断开连接会释放会话锁。
- 事务锁随事务提交或回滚释放。回滚到保存点会撤销在该保存点之后取得的事务锁。
- `pg_try_*` 会立即报告能否获得顾问锁。其他加锁函数在发生冲突时等待。可以设置[等待时间](#advisory-functions-20261226)。解锁时若当前连接没有相应的会话锁，返回 `false` 并发出警告。

```sql
SELECT pg_advisory_lock(42);                 -- void
SELECT pg_try_advisory_lock(42);             -- boolean
SELECT pg_advisory_unlock(42);               -- boolean
SELECT pg_advisory_lock_shared(1, 2);
SELECT pg_try_advisory_lock_shared(1, 2);
SELECT pg_advisory_unlock_shared(1, 2);

BEGIN;
SELECT pg_advisory_xact_lock(-42);
SELECT pg_try_advisory_xact_lock_shared(7, 9);
COMMIT;

SELECT pg_advisory_unlock_all();             -- void
```

函数也接受显式 `pg_catalog.` 限定名和输出列别名。在 `pg_locks` 中可以查看锁的编号、类型和等待状态。可用的列与 PostgreSQL 仍有差别，详见[功能清单](postgresql-18-gap-audit.md)。

### LISTEN / NOTIFY

```sql
LISTEN job_finished;
NOTIFY job_finished, 'job 42';
SELECT pg_notify('job_finished', 'job 43');
SELECT pg_listening_channels();
SELECT pg_notification_queue_usage();
UNLISTEN job_finished;
UNLISTEN *;
```

订阅变更和通知都服从事务边界：COMMIT 后生效，ROLLBACK（包括回滚到
SAVEPOINT）丢弃对应变更；接收端处于事务中时，已经提交的通知保留到该事务
结束后发送。相同事务内 channel/payload 完全相同的通知会合并。channel 是
identifier，按 UTF-8 安全边界限制为 63 bytes；payload 必须短于 8000 bytes，
不能包含零字节。通知按数据库和 backend 隔离，以 PostgreSQL
`NotificationResponse` 帧异步发送，同一角色的不同连接拥有各自队列。

队列容量由启动参数 `max_notify_queue_pages` 控制；提交前会预留容量，队列满
返回 `54000` 并保持事务可回滚。含 LISTEN/UNLISTEN/NOTIFY 动作的事务不能
`PREPARE TRANSACTION`，返回 `0A000`。

---

## 8. 索引

<a id="text-order-code"></a>
### 按文本编号查询订单

订单编号可能包含前缀和前导零。把它保存为 `varchar` 或 `text` 后，可以用 GiST 索引查一个编号或一段编号。

```sql
CREATE TABLE orders (id integer PRIMARY KEY, code varchar(40));
INSERT INTO orders VALUES (1, 'item-0042'), (2, 'item-0043'), (3, NULL);
CREATE INDEX orders_code ON orders USING gist(code);
ANALYZE orders;
SELECT id FROM orders WHERE code = 'item-0042';
SELECT id FROM orders WHERE code >= 'item-0042' AND code < 'item-0044' ORDER BY id;
```

第一条查询返回 1，第二条按顺序返回 1 和 2。比较大小写和重音字符时，索引按列的默认排序规则筛选。空字符串可以用 `code = ''` 查找，缺失的编号用 `code IS NULL` 查找。范围覆盖大部分订单时，数据库可以改为顺序读表。[正确性测试](test-report.md#text-order-code-20261128) · [耗时](performance-report-2026-10-30.md#text-order-code-cost-20261128)

### 其他索引用法

B 树索引可服务主键点查、范围查询和按索引顺序取行。搜索时可复用缓存中的节点，减少复制索引数据的开销。读取分块保存的长字段也会使用这一机制。旧版建立的索引可直接读取。 [性能报告](performance-report-2026-10-30.md#btree-shared-node-cost-20261127)

```sql
-- B+ 树索引
CREATE INDEX idx_name ON users (NAME);
CREATE UNIQUE INDEX idx_email ON users (EMAIL);

-- 复合索引
CREATE INDEX idx_name_age ON users (NAME, AGE);

-- Hash 索引
CREATE INDEX idx_email_hash ON users USING HASH (EMAIL);
CREATE INDEX idx_body_gin ON users USING GIN (BODY);
CREATE INDEX idx_id_gist ON users USING GiST (ID);
CREATE INDEX idx_id_brin ON users USING BRIN (ID);
CREATE INDEX idx_id_spgist ON users USING SPGIST (ID);

-- 覆盖索引 (INCLUDE)
CREATE INDEX idx_name_include ON users (NAME) INCLUDE (AGE, EMAIL);

-- 部分索引
CREATE INDEX idx_active ON users (NAME) WHERE ACTIVE = TRUE;

-- 表达式索引
CREATE INDEX idx_upper_name ON users ((UPPER(NAME)));

-- 带排序方向
CREATE INDEX idx_age_desc ON users (AGE DESC NULLS LAST);

-- 并发创建
CREATE INDEX CONCURRENTLY idx_name ON users (NAME);

-- 删除索引
DROP INDEX idx_name;
DROP INDEX IF EXISTS idx_a, idx_b CASCADE;

-- 重索引
REINDEX TABLE users;
REINDEX INDEX idx_name;

-- 查看索引信息
SHOW INDEX FROM users;
```

<a id="rebuild-one-index"></a>
### 只重建一个索引

表上有多个索引时，`REINDEX INDEX` 按索引名重建其中一个。例如，`REINDEX INDEX public.idx_name;` 只重建 `public` 里的 `idx_name`。省略架构名时，按当前搜索路径找索引。要重建同一张表上的所有索引，用 `REINDEX TABLE users;`。

重建会等待目标表的写入事务结束。独立重建正在等待时，已经执行过 `PREPARE TRANSACTION` 的事务仍可提交或撤销。单独重建普通索引时，其他表通常可以继续查询和写入，包括最后替换文件时。需要更新系统目录，或维护含虚拟列的表上的索引时，仍可能等待。目标表的读写仍可能被挡住，事务内重建以及带表达式或条件的索引仍采用原有方式。暂不支持并发重建或重建整个分区索引。[换文件时的读写测试](test-report.md#reindex-publication-writes-20261210) · [索引选择测试](test-report.md#reindex-single-target-20261210)

对没有虚拟列的表，单独执行一条不涉及索引表达式或筛选条件的 `REINDEX INDEX` 时，不会先备份整个数据库。数据库仍先生成并同步新索引，再替换旧文件。事务内重建、一次请求中共用事务的多条语句，以及需要计算索引表达式或筛选条件的重建，继续保留原来的事务备份。[崩溃恢复测试](test-report.md#standalone-reindex-recovery-20261210)

### 写入后的索引维护

全文、GIN、GiST、SP-GiST 和 BRIN 索引由数据库维护。检查这些索引文件时，数据库把目录遍历合并成一次。下面的 BRIN 索引随表数据变化更新，查询返回 `1, 15`。

```sql
CREATE TABLE example_index_maintenance (id integer PRIMARY KEY, score integer);
CREATE INDEX example_score_brin ON example_index_maintenance USING BRIN (score) WITH (pages_per_range = 1);
INSERT INTO example_index_maintenance VALUES (1, 10), (2, 20);
UPDATE example_index_maintenance SET score = 15 WHERE id = 1;
DELETE FROM example_index_maintenance WHERE id = 2;
SELECT id, score FROM example_index_maintenance WHERE score >= 15 ORDER BY id;
```

提交后能查到更新的值，回滚后能查到原有值。表重写和清空保留受支持的索引定义。[测试范围](test-report.md#specialized-index-discovery-20261118)

### 重写表后的 BRIN 查询

`VACUUM FULL` 重写表后，会用新表标识生成 BRIN 摘要。索引继续使用原来的范围宽度。在上面的示例表中，重写后查询仍返回 `1, 15`。

```sql
VACUUM FULL example_index_maintenance;
SELECT id, score FROM example_index_maintenance WHERE score >= 15 ORDER BY id;
```

对较大的表，可用 `EXPLAIN (ANALYZE, FORMAT JSON)` 查看范围查询是否使用 BRIN。较宽的查询可能按代价选择扫描表。旧版重写过的表也可通过 `REINDEX TABLE` 重建摘要。[验证范围](test-report.md#brin-vacuum-full-generation-20261118)

---

## 9. 视图与物化视图

用 `ALTER VIEW sales.monthly RENAME TO monthly_report` 给普通视图改名。新名字仍在原来的模式里。依赖它的普通视图会继续读取它，注释和已有的触发器也会保留。原视图可能不存在时，使用 `ALTER VIEW IF EXISTS sales.monthly RENAME TO monthly_report`，数据库会提示并跳过不存在的对象。 [改名与回滚测试](test-report.md#alter-view-rename-20261126)

用 `ALTER VIEW sales.monthly RENAME COLUMN qty TO quantity` 修改普通视图对外提供的列名。`COLUMN` 可以省略，也可以用 `IF EXISTS` 跳过缺失的视图。底表保留原列名，已登记依赖的普通视图也保留各自的结果列名。执行者需要拥有视图并能访问所在模式。 [列改名与回滚测试](test-report.md#alter-view-rename-column-20261126)

给普通表改名或用 `ALTER TABLE ... SET SCHEMA` 移动它时，数据库会更新已记录依赖的普通视图。视图继续读取原来的表，并保留结果列名。例如，把 `sales.orders` 移到 `archive` 后，读取该表的视图会随之改读 `archive.orders`。[对照与恢复](test-report.md#view-table-rename-20261122)

用 `ALTER VIEW sales.monthly SET SCHEMA archive` 把普通视图移到同一个数据库内已有的 `archive` 模式。移动后可通过 `archive.monthly` 查询。它仍然使用原来的数据表，注释、触发器和依赖它的普通视图也会保留。执行者需要拥有视图、能访问源模式，并有权在目标模式创建对象。`IF EXISTS` 可跳过缺失的视图。 [迁移与回滚测试](test-report.md#alter-view-set-schema-20261126)

新建或替换普通视图时，数据库会记录它读取的表所在的 schema。比如创建报表视图时选中了 `sales.orders`，后来连接优先查找 `archive`，报表仍读 `sales.orders`。同名临时表也不会改变这个选择。旧视图可用写明 schema 的查询重新定义。[对照与恢复测试](test-report.md#view-source-identity-20261122)

查询可以把普通视图与表或另一普通视图连接起来。例如 `SELECT v.total, o.status FROM order_totals v JOIN orders o ON v.id = o.id` 会按订单号匹配金额和状态。受支持的连接视图可以直接输出查询结果，省去写临时表的步骤。[验证范围](test-report.md#join-ordinary-views-20261122)

直接查询受支持的普通视图，包括逐层读取其他视图的定义，可以使用保存的查询直接返回行。列名、空值和数组类型会保留。例子是 `SELECT amount FROM order_prices WHERE id = 10`。部分复杂定义仍使用原来的执行方式。 [测试与范围](test-report.md#view-read-and-empty-writes-20261126)

受支持的非递归 `WITH` 和子查询读取普通视图时，psql 可以用 `\gdesc` 查看结果的列名和类型。输入查询后，用 `\gdesc` 代替直接执行，查询中的序列调用不会因此取新值。 [协议验证](test-report.md#nested-view-columns-20261126)

<a id="ordinary-view-column-origin"></a>

客户端还可以从列描述中识别直接引用的视图列。例如，`SELECT total AS amount FROM order_totals` 的列名是 `amount`，来源仍是 `order_totals` 的 `total` 列，并不是底表。若改查 `SELECT total + 1 AS amount FROM order_totals`，这个新算出来的结果不标记为某个现有列。[协议测试](test-report.md#ordinary-view-column-origin-20261211)

受支持的只读视图查询会逐行把数据交给上一层。需要排序、连接或反复使用同一个 `WITH` 时，相关步骤仍会保存需要的行。`EXPLAIN ANALYZE` 的 `retainedInputRows` 显示对应的数据源额外保留了几行，排序和 `WITH` 的工作区由各自的步骤管理。 [验证范围](test-report.md#forward-view-inputs-20261126)

用 `SELECT qty FROM active_orders WHERE order_number = 10` 查询时，如果 `order_number` 直接对应底表的单列整数主键，且每层视图都只是选列和做受支持的简单筛选，数据库可以从底表索引找到这笔订单，再检查它是否符合各层视图的条件。给主键列取别名也可以使用这条路径。用 `EXPLAIN (ANALYZE, FORMAT JSON)` 查看读取步骤和底表取行数。 [验证范围](test-report.md#indexed-view-reads-20261126)

同样的视图可以用 `WHERE order_number BETWEEN 100 AND 115 ORDER BY order_number DESC LIMIT 2` 找到符合条件且编号最大的两笔订单。支持整数比较、`BETWEEN` 和用 `OR` 连接的编号区间。数据库会先判断能否借助底表索引缩小读取范围，再按原条件筛选、排序和分页。 [范围查询测试](test-report.md#view-primary-key-ranges-20261126)

较大的整数主键范围也可以使用这条路径。数据库分批读取索引，按原表中实际涉及的数据页和 `work_mem` 判断能否从索引拿齐数据。涉及超过一半的数据页或装不进这项操作的内存时，会回退到表扫描。 [宽范围测试](test-report.md#view-wide-key-ranges-20261126)

普通表改列名后，受支持的普通视图仍读取同一列，也保留创建视图时的输出列名。比如订单表的 `quantity` 改成 `order_quantity` 后，查询原视图仍可使用 `quantity`。这也适用于受测的 `SELECT *` 子查询、公用表表达式、`JOIN USING` 和 `NATURAL JOIN`。如果无法核实改名仍引用原来的列和连接键，数据库会撤销这次改名。 [早期验证](test-report.md#rename-dependent-views-20261122) · [星号与连接验证](test-report.md#rename-view-star-and-join-20261126)

可以用 `INSERT`、`UPDATE` 和 `DELETE` 操作已识别为可写、直接读取一张表的普通视图。按视图的列名和顺序提供数据，数据库会找到其对应的表列。`UPDATE` 和 `DELETE` 也会应用视图里的 `WHERE`，`RETURNING` 输出视图的列名。改过表列名或调整连接的 `search_path` 后，写入仍使用视图原先选择的表和列。 [写入与回滚测试](test-report.md#writable-view-projection-20261126)

普通视图还可以带计算列。例如，下列语句按金额筛选订单，给匹配的订单各加一件，再返回修改前后的金额。可以修改 `qty`，金额随之重新计算。直接给 `amount` 赋值会报错。 [计算列测试](test-report.md#computed-view-writes-20261126)

```sql
CREATE VIEW order_prices AS SELECT id, qty, qty * 2 AS amount FROM orders;
UPDATE order_prices SET qty = qty + 1 WHERE amount > 20
RETURNING id, old.amount AS previous_amount, new.amount AS current_amount;
```

汇总、去重、取前几行和带窗口函数的视图默认只读。向这些视图写入时会收到 `55000`，底表数据保持原样。有对应 `INSTEAD OF` 触发器的直接写入仍可由该触发器处理。 [只读视图测试](test-report.md#read-only-view-writes-20261126)

直接读取表列的普通视图改列名后，受支持的写入用新名称关联原表列。对直接从单表或逐层从单个视图读取列的定义，`INSERT` 和 `UPDATE` 会应用 `WITH CHECK OPTION`。例如，只显示正数的视图可以拒绝把零或负数写进表里。检查读取实际要存入的数据，包括表默认值。一次写多行时，一行失败会撤销整条语句。 [写入检查](test-report.md#view-check-option-20261126)

`WITH LOCAL CHECK OPTION` 检查本层的条件，下层自己设置的检查也会执行。`WITH CASCADED CHECK OPTION` 继续检查所有下层视图的条件，省略 `LOCAL` 或 `CASCADED` 时使用后一种。检查可以使用下层视图的计算列，也适用于受测的带 `WITH` 的写入。分区表、通过视图触发器写入时的级联检查、`MERGE` 和 `ON CONFLICT` 仍有缺口。 [功能范围](postgresql-18-gap-audit.md)

创建视图时，也可以把 `WITH (check_option = local)` 或 `WITH (check_option = cascaded)` 写在 `AS` 前面。已有视图可以用 `ALTER VIEW sales.monthly SET (check_option = cascaded)` 开启或切换检查，用 `ALTER VIEW sales.monthly RESET (check_option)` 关闭本层的检查。下层视图自己开启的检查仍会执行。执行者需要拥有视图并能访问它所在的模式。带 `IF EXISTS` 可以跳过不存在的视图。 [设置与回滚测试](test-report.md#alter-view-check-option-20261126)

普通视图的 `CREATE OR REPLACE` 保留既有列名、类型和类型修饰符，允许末尾追加
列；不兼容替换返回 `42P16` 并保留旧定义。创建时静态绑定输出，不提前执行
查询或消耗序列。物化视图的支持范围独立于普通视图替换。

```sql
-- 视图
CREATE VIEW vip_users AS SELECT * FROM users WHERE VIP = 1;
CREATE OR REPLACE VIEW active_users AS SELECT * FROM users WHERE ACTIVE = TRUE;

-- WITH CHECK OPTION
CREATE VIEW young_users AS SELECT * FROM users WHERE AGE < 30 WITH CHECK OPTION;

-- 删除视图
DROP VIEW vip_users;

```

<a id="materialized-view"></a>

### 物化视图

物化视图保存一次查询的结果。下面的例子保存已确认订单的金额。查询中的 `AS` 可以给计算列取名，也可以在视图名之后按顺序写出列名。列类型来自查询。已保存的数据在刷新前保持原样。

```sql
CREATE MATERIALIZED VIEW confirmed_order_amounts AS
    SELECT id, quantity::bigint * unit_price AS amount
    FROM orders
    WHERE confirmed;

REFRESH MATERIALIZED VIEW confirmed_order_amounts;
```

可写 `CREATE MATERIALIZED VIEW IF NOT EXISTS confirmed_order_amounts AS ...`。如果同名关系已存在，数据库会提示并跳过，保留已有结果。查询中引用的表和列仍需有效。

如果要保存一张表的所有列，可以用 `AS TABLE`。

```sql
CREATE MATERIALIZED VIEW saved_stock AS TABLE stock;
REFRESH MATERIALIZED VIEW saved_stock;
```

有继承表时，`AS TABLE ONLY stock` 只读取 `stock` 自己的数据。也可以在来源表后写 `ORDER BY` 和 `LIMIT`，例如只保存编号最大的十条记录。 [测试范围](test-report.md#matview-table-query-20261128)

定义末尾加 `WITH NO DATA` 可以只建结构，稍后再填充。底表名称按创建时选中的模式保存。刷新失败会保留已保存的结果。分组查询和 `REFRESH MATERIALIZED VIEW CONCURRENTLY` 仍待支持。 [测试范围](test-report.md#matview-projection-20261128)

---

## 10. 约束

```sql
-- CHECK 约束 (支持多个命名)
CREATE TABLE products (
    ID INT PRIMARY KEY,
    PRICE INT CONSTRAINT POSITIVE CHECK (PRICE > 0),
    CONSTRAINT MAX_PRICE CHECK (PRICE < 10000)
);

-- 表级约束全名约束名
ALTER TABLE products ADD CONSTRAINT CHK_PRICE_RANGE CHECK (PRICE > 0 AND PRICE < 10000);

-- 外键级联
CREATE TABLE orders (
    ID INT PRIMARY KEY,
    USER_ID INT REFERENCES users(ID) ON DELETE CASCADE ON UPDATE SET NULL
);
```

<a id="skip-duplicate-work-order-codes"></a>
### 导入工单时跳过已占用的编号

如果工单编号必须唯一，`ON CONFLICT (code) DO NOTHING` 会跳过编号已经占用的工单。下面的导入里，第二张工单的编号 10 已经存在，只有第三张工单会保存。

```sql
CREATE TABLE imported_work_orders (id int PRIMARY KEY, code int UNIQUE);
INSERT INTO imported_work_orders VALUES (1, 10);
INSERT INTO imported_work_orders VALUES (2, 10), (3, 20)
    ON CONFLICT (code) DO NOTHING RETURNING id, code;
```

`RETURNING` 只返回 `(3, 20)`。如果另一笔事务还没确认同一个编号，默认隔离级别会等待。另一笔事务提交后跳过这条记录，撤销后便可继续插入。可重复读或可串行化事务如果发现编号属于自己看不到的较新记录，会收到 `40001`，需要重试整笔事务。其他列的约束仍会检查，例如编号可用但主键重复时会报错。[测试范围](test-report.md#targeted-conflict-ignore-tests)

### 导入工单时有条件地更新已有记录

下面的导入按唯一工单编号匹配，只在传入的数量更大时更新。`RETURNING` 返回旧数量 7 和新数量 9。

```sql
CREATE TABLE order_quantities (id int PRIMARY KEY, code int UNIQUE, quantity int);
INSERT INTO order_quantities VALUES (1, 10, 7);
INSERT INTO order_quantities VALUES (2, 10, 9)
    ON CONFLICT (code) DO UPDATE SET quantity = excluded.quantity
    WHERE order_quantities.quantity < excluded.quantity
    RETURNING old.quantity, new.quantity;
```

如果另一笔事务还在修改编号 10 对应的记录，未启用行级权限的普通表在默认隔离级别下会等对方完成，再用当前数量判断条件。[并发测试](test-report.md#upsert-current-unique-row)

在普通表中，若另一笔事务仍在改动主键，使用该编号的写入会等到对方提交或撤销。例如，另一笔事务把订单 `id` 从 10 改为 20 时，普通 `INSERT` 或 `UPDATE` 想使用 10 会先等待。对方提交后可以使用 10，对方撤销时原订单仍占用 10。[主键用例](test-report.md#primary-key-concurrent-writes)

<a id="swap-work-order-codes"></a>
### 对调两张工单的编号

用 `DEFERRABLE INITIALLY IMMEDIATE` 让数据库在语句结束时检查编号是否重复。下面一条 `UPDATE` 就能对调编号 1 和 2。

```sql
CREATE TABLE work_orders (
    id int PRIMARY KEY,
    code int,
    CONSTRAINT work_order_code UNIQUE (code) DEFERRABLE INITIALLY IMMEDIATE
);
INSERT INTO work_orders VALUES (1, 1), (2, 2);
UPDATE work_orders SET code = 3 - code WHERE code IN (1, 2);
SELECT id, code FROM work_orders ORDER BY id;
```

查询返回 `(1, 2)` 和 `(2, 1)`。如果语句结束时仍有重复编号，数据库会报错并撤销这次修改。需要用多条语句换编号时，可以在事务中先执行 `SET CONSTRAINTS work_order_code DEFERRED`，把检查推迟到提交时。[测试范围](test-report.md#deferrable-unique-statements)

### 把查询结果收进数组

用 `ARRAY(SELECT ...)` 把子查询的一列收进数组。用子查询里的 `ORDER BY` 指定元素顺序。

```sql
SELECT ARRAY(SELECT v FROM (VALUES (3), (1), (2)) AS sample(v) ORDER BY v);
```

这条查询返回 `{1,2,3}`。如果子查询返回零行，结果是空数组。标量列的 `NULL` 会保留为数组元素。子查询返回数组列时，每行数组必须具有相同的维度和下标范围，结果会再加一维。

### 给数组设置默认值和约束

用 `CREATE DOMAIN` 定义可在多张表里使用的类型。下面的类型为整个数组提供默认值，并要求数组最多包含三项。

```sql
CREATE DOMAIN small_numbers AS integer[] DEFAULT '{1,2}' CHECK (cardinality(VALUE) <= 3);
CREATE TABLE example_scores (id integer PRIMARY KEY, scores small_numbers);
INSERT INTO example_scores(id) VALUES (1);
SELECT scores FROM example_scores WHERE id = 1;
```

查询返回 `{1,2}`。插入四项的数组会报 `23514`。域检查里的 `VALUE` 代表整个数组，`cardinality` 也会计算值为 NULL 的元素。[测试范围](test-report.md#array-domains-20261118)

### 从子查询读取和复制数组

继续使用上一例的 `example_scores`。查询和写入都可以使用子查询生成的数组值。

```sql
SELECT q.scores FROM (SELECT scores FROM example_scores WHERE id = 1) AS q;
INSERT INTO example_scores(id, scores)
SELECT 2, q.scores FROM (SELECT scores FROM example_scores WHERE id = 1) AS q;
SELECT scores FROM example_scores WHERE id = 2;
```

两次查询都返回 `{1,2}`。子查询已经读出的同一域的值带有原检查结果。把一个普通数组写入域列时，目标列仍会检查它。[测试范围](test-report.md#derived-arrays-20261118)

可以按元素值排序和去重。比如以下查询依次返回 `{2}` 和 `{10}`。

```sql
SELECT DISTINCT q.a
FROM (VALUES (ARRAY[10]), (ARRAY[2]), (ARRAY[2])) AS q(a)
ORDER BY q.a;
```

### 用数组列连接表

沿用 `small_numbers` 和 `example_scores`，用 `USING(scores)` 连接两张表。

```sql
CREATE TABLE example_score_labels (label text, scores small_numbers);
INSERT INTO example_score_labels VALUES ('示例', '{1,2}');
SELECT a.id, b.label, scores
FROM example_scores AS a JOIN example_score_labels AS b USING (scores)
WHERE a.id = 1;
```

结果为 `1`、`示例`、`{1,2}`。合并后的 `scores` 仍属于 `small_numbers`。如果两列使用同一基础数组类型上的不同域，合并结果使用普通数组。不同的基础数组类型需要先转换成同一种类型。[测试范围](test-report.md#array-using-20261118)

当所有 `USING` 列都是可直接读取的整数数组时，数据库在读完右侧后可以用临时查找表跳过不匹配的行。新建的查找表受当前会话的 `work_mem` 限制，空间不足时继续逐行查找。[测试范围](test-report.md#array-lookup-20261118)

外联接未找到匹配行时，会给那一侧补上 NULL。这个 NULL 保有原列的类型，可以原样写入同一个数组域，即使域声明了 `NOT NULL`。如果目标列本身声明 `NOT NULL`，写入仍会报 `23502`。这一规则适用于所测普通 `INSERT … SELECT`。[测试范围](test-report.md#integer-array-join-20261118)

#### 从包含表连接的子查询写入

继续使用上面的两张表。把内层查询的匹配结果写入新的表。

```sql
CREATE TABLE example_scores_backup (id integer PRIMARY KEY, scores small_numbers);
INSERT INTO example_scores_backup
SELECT q.id, q.scores
FROM (
    SELECT a.id, a.scores
    FROM example_scores AS a JOIN example_score_labels AS b USING (scores)
    WHERE a.id = 1
    OFFSET 0
) AS q
LIMIT 1;
SELECT id, scores FROM example_scores_backup;
```

结果为 `1`、`{1,2}`。达到 `LIMIT` 后结束取数。如果前面的排序等操作需要全部输入，就先完成这些操作。已有数组类型和检查结果随实际值交给写入操作。[测试范围](test-report.md#nested-insert-20261118)

---

## 11. 用户与权限

```sql
-- 创建用户
CREATE USER alice WITH PASSWORD 'secret';

-- 创建超级用户
CREATE USER admin WITH PASSWORD 'change-this-password' SUPERUSER;

-- 删除用户
DROP USER alice;

-- 权限管理
GRANT SELECT ON users TO alice;
GRANT SELECT, INSERT, UPDATE ON users TO alice;
GRANT ALL PRIVILEGES ON DATABASE mydb TO admin;
GRANT SELECT (ID, NAME) ON users TO alice;  -- 列级权限
GRANT SELECT ON ALL TABLES IN SCHEMA public TO alice;
GRANT ALL ON users TO alice WITH GRANT OPTION;

-- 撤销权限
REVOKE SELECT ON users FROM alice;
REVOKE ALL PRIVILEGES ON DATABASE mydb FROM admin;
REVOKE GRANT OPTION FOR INSERT ON users FROM alice CASCADE;

-- ALTER DEFAULT PRIVILEGES
ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT SELECT ON TABLES TO alice;
ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT SELECT, INSERT ON TABLES TO alice, bob;
ALTER DEFAULT PRIVILEGES IN SCHEMA public REVOKE SELECT ON TABLES FROM alice;
```

当前仅支持表级 `TABLE`/`TABLES` 默认权限。规则只影响之后创建的表，重复 GRANT 不会重复写入；`WITH GRANT OPTION`、`GRANT OPTION FOR` 以及 sequence/function 等对象类型会明确报错。

<a id="manage-table-privilege-lists"></a>
### 一次授权或撤销多张表的权限

示例把两张表的读写权限交给两个角色，然后只撤销修改权限。两人仍可以查看数据。若只允许查看某些列，参见[按列授权](#mixed-grants-20261226)。

```sql
CREATE TABLE order_review (id int);
CREATE TABLE shipment_review (id int);
CREATE ROLE order_reader;
CREATE ROLE shift_reader;
GRANT SELECT, UPDATE ON TABLE order_review, shipment_review TO order_reader, shift_reader;
REVOKE UPDATE ON TABLE order_review, shipment_review FROM order_reader, shift_reader;
```

列表支持表级 `SELECT`、`INSERT`、`UPDATE`、`DELETE` 和 `TRUNCATE`。可以用 `WITH GRANT OPTION` 让接收者再授权，也可以用 `REVOKE GRANT OPTION FOR` 只收回再授权的资格。已有下游授权时，默认拒绝撤销，指定 `CASCADE` 则一并收回。普通事务和保存点可撤回受测的列表更改。同一权限来自多个授权人，或从旧版 `ALL` 授权中只扣除其中一项，仍不支持。现有权限文件也不能保存含空白或 `|` 的表名和角色名。[测试范围](test-report.md#table-privilege-lists-20261211) · [清空权限示例](#grant-table-truncate-privilege)

---

<a id="table-grant-scope-20261224"></a>
### 从查看一列改为查看整张表

例如，先让某人查看商品编号，后来允许查看整张表。用同一个授权人执行以下语句。

```sql
CREATE ROLE item_reader;
CREATE TABLE items (id integer, note text);
GRANT SELECT(id) ON items TO item_reader;
GRANT SELECT ON items TO item_reader;
REVOKE SELECT(id) ON items FROM item_reader;
```

此时 `item_reader` 仍能查看两列，因为它有整表权限。要将权限缩小到编号这一列，先收回整表权限，再授予单列权限。

```sql
REVOKE SELECT ON items FROM item_reader;
GRANT SELECT(id) ON items TO item_reader;
```

当前权限文件无法同时保存整表读取权限和单独一列的转授权资格。遇到这种组合会返回 `0A000`。[授权与回滚测试](test-report.md#array-cast-20261224)

---

<a id="partly-available-table-privileges"></a>
### 只有一部分权限可以转授时

示例先允许值班角色把查看权限转授给别人。它试图同时授予查看和修改时，只有查看生效，客户端会收到警告 `01007`。

```sql
CREATE TABLE reviewed_order (id int);
CREATE ROLE order_duty;
CREATE ROLE order_viewer;
GRANT SELECT ON reviewed_order TO order_duty WITH GRANT OPTION;
SET ROLE order_duty;
GRANT SELECT, UPDATE ON reviewed_order TO order_viewer;
RESET ROLE;
```

每张表挑一个能处理最多请求权限的角色，不把不同角色的资格合起来。如果只持有普通访问权限，没有转授资格，命令不会改动权限，也会给出警告。如果完全没有表权限，返回 `42501`。撤销中的相应表级警告为 `01006`。本节不包括 PostgreSQL 额外逐列发出的撤销警告，也不改变角色继承方式或同一权限来自多个授权人的限制。[测试范围](test-report.md#table-grant-authority-20261211)

---

## 12. 角色管理

[批量分配和撤销角色](#role-batches-20261227)介绍如何管理多人的访问权限，以及回滚后哪些权限仍然有效。

[查看团队成员的列权限示例](#role-access-20261227)，了解自动继承和切换角色的区别。

```sql
-- 创建角色
CREATE ROLE readonly_role;
CREATE ROLE dev WITH CREATEDB LOGIN CONNECTION LIMIT 100;

-- 创建用户 (用户的特殊形式)
CREATE USER bob WITH PASSWORD 'secret' LOGIN IN ROLE readonly_role;

-- 授予/撤销角色
GRANT readonly_role TO bob;
GRANT readonly_role TO bob WITH ADMIN OPTION;
REVOKE ADMIN OPTION FOR readonly_role FROM bob;
REVOKE readonly_role FROM bob;

-- 修改角色属性
ALTER ROLE bob WITH SUPERUSER CREATEROLE REPLICATION BYPASSRLS;
ALTER ROLE bob WITH PASSWORD 'new_secret' VALID UNTIL '2026-12-31';
ALTER ROLE bob CONNECTION LIMIT 50;
ALTER ROLE bob NOLOGIN;
ALTER ROLE bob RENAME TO robert;
```

---

## 13. 存储过程与函数

<a id="send-order-status"></a>
### 用 PostgreSQL 客户端发送发货状态

下面的状态允许空字符串和“已发货”。客户端即使用二进制格式，也直接发送标签的 UTF-8 字节。类型编号可以从当前数据库查出。

```sql
CREATE SCHEMA shop;
CREATE TYPE shop.stage AS ENUM ('', '已发货');
CREATE TABLE shipments (stage shop.stage);
SELECT 'shop.stage'::regtype::oid;
```

C 客户端使用 `libpq` 时，下面的函数接收已连接的 `PGconn *`、上一步查出的类型编号和状态。调用方检查返回结果是否为 `PGRES_COMMAND_OK`，读完后调用 `PQclear`。

```c
#include <libpq-fe.h>
#include <string.h>

static PGresult *insert_status(PGconn *db, Oid type_oid, const char *status) {
    int length = status ? (int)strlen(status) : 0;
    int binary = 1;
    return PQexecParams(db, "INSERT INTO shipments (stage) VALUES ($1)",
                        1, &type_oid, &status, &length, &binary, 0);
}
```

传入 `"已发货"` 会写入该状态。传入 `""` 会写入已声明的空标签，传入空指针才会写入 SQL 的 `NULL`。如果传入没有声明的“已退货”，会收到 `22P02`。[客户端测试](test-report.md#send-order-status-20261129)

<a id="fallback-order-status"></a>
### 没有实际发货状态时，显示计划状态

`COALESCE(reported, planned)` 先看实际状态。如果实际状态是 `NULL`，就取计划状态。两列都是 `NULL` 时，结果也是 `NULL`。

```sql
CREATE TYPE parcel_state AS ENUM ('待发货', '已发货');
CREATE DOMAIN reported_state AS parcel_state;
CREATE TABLE shipments (id integer PRIMARY KEY, reported reported_state, planned parcel_state);
INSERT INTO shipments VALUES (1, NULL, '待发货'), (2, '已发货', '待发货');
SELECT id, COALESCE(reported, planned) AS stage FROM shipments ORDER BY id;
```

结果是订单 1“待发货”、订单 2“已发货”。这里实际状态的类型 `reported_state` 和计划状态的类型 `parcel_state` 共用同一组状态，查询的结果类型是 `parcel_state`。如果两个候选值都是 `reported_state`，在 SQL 里用 `pg_typeof` 检查会得到 `reported_state`。[测试结果](test-report.md#fallback-order-status-20261129)

<a id="composite-function-declaration"></a>
### 在函数里使用多字段类型

`CREATE TYPE ... AS (...)` 可以把几个字段放在一个类型里。先用 `ROW(...)` 按声明顺序给出字段，再用 `::类型名` 转换。下面的 SQL 函数把这个值原样返回，得到 `(7,已发货)`。

```sql
CREATE SCHEMA example_types;
CREATE TYPE example_types.item_info AS (item_id integer, note varchar(12));
CREATE FUNCTION example_types.pass_item(p example_types.item_info)
RETURNS example_types.item_info LANGUAGE SQL AS $$SELECT p$$;

SELECT example_types.pass_item(ROW(7, '已发货')::example_types.item_info);
```

字段已删除时，`ROW(...)` 不必为它留空。直接删除仍被函数引用的类型会报错。可先删除函数，或在受支持的简单依赖情况下用 `DROP TYPE example_types.item_info CASCADE` 一并删除。把任意文本或客户端传入的整个二进制复合值解析成这种类型，仍不在本次支持范围。[字段转换和二进制结果](test-report.md#named-row-values-20261210) · [类型编号、撤销和重启](test-report.md#composite-type-catalog-20261210)

<a id="read-composite-field"></a>
### 只读取函数结果中的一个字段

沿用上面的商品信息类型和函数。如果只要商品编号，在函数调用外加一对括号，再写 `.item_id`。

```sql
SELECT (example_types.pass_item(ROW(7, '已发货')::example_types.item_info)).item_id;
```

结果是整数 `7`。这个写法也能从 `ROW(...)::类型` 读取字段，不需要额外定义函数。带空格或需要保留大小写的字段名用双引号，例如 `(值)."商品 编号"`。如果整个值是 SQL 空值，读取其中一个字段也得到空值。[验证范围](test-report.md#composite-field-read-20261210)

<a id="expand-composite-fields"></a>
### 把函数返回的一组值显示成多列

如果希望商品编号和备注各占一列，把 `.item_id` 换成 `.*`。

```sql
SELECT (example_types.pass_item(ROW(7, '已发货')::example_types.item_info)).*;
```

结果有 `item_id` 和 `note` 两列，分别是 `7` 和 `已发货`。如果是在查询里直接用 `ROW(...)` 组合一组值，也可以用同样的写法。用 `.*` 展开函数调用时，函数可能对每列运行一次。如果函数会修改数据或分配编号，不能把这条查询当成只调用一次。[测试与限制](test-report.md#composite-expansion-20261210)

<a id="expand-fields-in-values-and-row"></a>
### 把一组值放进 `VALUES` 或另一组 `ROW`

`VALUES` 可以直接写出几行查询结果。下面第一行从一组值拆出商品编号和备注，第二行直接写这两列。每行展开后的列数必须一样。

```sql
VALUES ((ROW(7, '已发货'::text)).*), (8, '待发货'::text);
```

如果还想加上是否发货，可以把拆出的两项放进新的 `ROW`。下面这条查询返回一组值，里面依次是商品编号、备注和 `true`。

```sql
SELECT ROW((ROW(7, '已发货'::text)).*, true);
```

无名 `ROW` 中的字符串建议写明类型，例如上面的 `::text`，避免展开到 `VALUES` 时因类型不明报错。这里介绍的是查询中的 `VALUES`。`INSERT … VALUES` 和 `RETURNING` 中直接使用 `.*` 不在此次支持范围。[测试与限制](test-report.md#composite-list-expansion-20261210)

<a id="compare-composite-fields"></a>
### 比较或排序一组值

沿用上面的商品信息类型。下面的比较先看商品编号，`2` 小于 `10`，所以结果是真。如果编号一样，才看备注。

```sql
SELECT ROW(2, NULL)::example_types.item_info
     < ROW(10, '已发货')::example_types.item_info;

SELECT id, note
FROM (VALUES (10, '已发货'::text), (2, NULL), (2, '待发货')) AS items(id, note)
ORDER BY ROW(id, note)::example_types.item_info;
```

升序时，编号 `2` 的两行都排在 `10` 前面。同一编号下，没填备注的行排在有备注的行后面。整个值是 `NULL` 时，比较结果仍是 `NULL`。没有指定类型、直接用两组 `ROW(...)` 作比较时，空字段按 SQL 的空值规则处理，结果可能不同。[验证范围](test-report.md#composite-comparison-20261210)

<a id="store-composite-fields"></a>
### 把一组值保存到表里

先用 `CREATE TYPE` 给商品编号和备注这一组值起名，再把它用作表的一列。写入时用 `ROW(...)::类型名`，读取时可以用 `(列名).字段名` 或 `(列名).*`。

```sql
CREATE TYPE saved_item_info AS (item_id integer, note text);
CREATE TABLE saved_items (id integer PRIMARY KEY, info saved_item_info);

INSERT INTO saved_items VALUES
    (1, ROW(10, ' 已发货 ')::saved_item_info),
    (2, ROW(2, '')::saved_item_info),
    (3, ROW(2, NULL)::saved_item_info);

SELECT id, (info).item_id, (info).note FROM saved_items ORDER BY info, id;
```

输出的 `id` 依次是 `2`、`3`、`1`。空字符串排在 `NULL` 之前，第一条写入记录的备注仍带两端的空格。旧版如果已经把空字符串改成 `NULL` 或删掉了空格，读取时无法补回原来的内容。[验证范围](test-report.md#stored-composite-values-20261210)

<a id="update-composite-field"></a>
### 只改其中一个字段

沿用上面的表。`SET info.note` 只更新备注，商品编号仍是 `10`。不用在 `ROW(...)` 里把其他字段抄一遍。

```sql
UPDATE saved_items SET info.note = '已签收'
WHERE id = 1
RETURNING id, (info).item_id, (info).note;
```

如果整组值原来是 `NULL`，只写入备注时，其他字段仍是 `NULL`。一次修改多个字段时，等号右边读取的是修改前的值。这里介绍的是直接更新普通表，暂不包括通过视图更新、`UPDATE … FROM` 或把单个字段设成 `DEFAULT`。[测试范围](test-report.md#composite-field-update-20261210)

<a id="input-composite-text"></a>
### 从文本读入一组值

如果已经有一段按字段写好的文本，可以用 `CAST` 或 `::` 转成自定义类型。下面用前面的商品信息类型。商品编号会按整数读取，所以 `007` 会变成 `7`。

```sql
SELECT CAST('(007,"待发货,已核对")' AS saved_item_info) AS info;
INSERT INTO saved_items VALUES (4, '(8,"")'), (5, '(9,)');
SELECT id, (info).item_id, (info).note FROM saved_items WHERE id >= 4 ORDER BY id;
```

第一条查询返回 `(7,"待发货,已核对")`。写入的两行分别是编号 `8`、空备注，以及编号 `9`、未填备注。含逗号的备注用双引号围起来。字段长度或类型不对会报错，例如整数不能填成 `abc`。还没写成文本时，直接用 `ROW(...)` 通常更容易读。[测试范围](test-report.md#named-record-input-20261210)

<a id="rename-composite-attribute"></a>
### 给已存数据的字段改名

沿用前面的商品表。把 `item_id` 改名为 `product_id` 后，可以用新名字查到原来的编号。列里的内容没有改变。

```sql
ALTER TYPE saved_item_info RENAME ATTRIBUTE item_id TO product_id;
SELECT id, (info).product_id FROM saved_items WHERE id = 1;
```

已被表使用的类型可以改字段名，符合下列条件的表也支持追加和删除字段。直接改变已存字段的类型仍不支持。没有被表引用的类型可以调整字段。`CREATE TYPE placeholder AS ()` 建立没有字段的类型，`'()'::placeholder` 是一个存在但没有字段的值，不等于 `NULL`。[测试范围](test-report.md#composite-layout-ddl-20261210)

<a id="append-stored-composite"></a>
### 给已有数据追加字段

下面的订单已经存入表。新增发货时间后，旧记录里的编号和备注不变，发货时间是 `NULL`。

```sql
CREATE TYPE dispatch_info AS (order_id int, note text);
CREATE TABLE dispatch_records (id int PRIMARY KEY, info dispatch_info);
INSERT INTO dispatch_records VALUES (1, ROW(42, '待发货')::dispatch_info);
ALTER TYPE dispatch_info ADD ATTRIBUTE shipped_at timestamp;
SELECT (info).order_id, (info).note, (info).shipped_at FROM dispatch_records;
```

可以在一条命令里追加多个字段。旧行不需要重写，但新写入的值必须按新的字段数填写。当前支持持久的普通表，且没有相关的额外索引、视图、默认值、约束表达式或触发器。清单里的记录可以按下文示例修改，域暂不支持。[测试范围](test-report.md#stored-composite-append-20261210) · [修改清单项](#change-record-array-fields)

<a id="drop-stored-composite"></a>
### 删除旧字段或换成一个同名空字段

沿用上面的订单表。下面把旧备注去掉，再增加一个同名字段。查询仍返回原来的编号 `42`，但新备注是 `NULL`，不会带回「待发货」。

```sql
ALTER TYPE dispatch_info DROP ATTRIBUTE note, ADD ATTRIBUTE note text;
SELECT (info).order_id, (info).note FROM dispatch_records;
```

如果不需要新备注，单写 `DROP ATTRIBUTE note` 即可。删除不会立即擦除旧数据文件中的字节。支持的表与上面的追加相同，依赖视图和索引的自动清理尚未支持。[测试范围](test-report.md#stored-composite-drop-20261210)

<a id="change-nested-composite"></a>
### 增删内层字段

一条包裹记录可以包含一组收件人信息。给收件人加电话、删掉旧备注再加一个同名备注后，姓名仍在，电话和新备注都留空。

```sql
CREATE TYPE dispatch_contact AS (name text, note text);
CREATE TYPE dispatch_package AS (recipient dispatch_contact, label text);
CREATE TABLE dispatch_nested_records (id int PRIMARY KEY, info dispatch_package);
INSERT INTO dispatch_nested_records VALUES
    (1, ROW(ROW('王敏', '旧备注')::dispatch_contact, '纸箱')::dispatch_package);
ALTER TYPE dispatch_contact DROP ATTRIBUTE note, ADD ATTRIBUTE note text, ADD ATTRIBUTE phone text;
SELECT ((info).recipient).name, ((info).recipient).note, ((info).recipient).phone
FROM dispatch_nested_records;
```

支持在已存的多层记录中操作，表的限制与普通字段增删相同。清单里的记录见下方示例，放入域的记录暂不支持这样改。[测试范围](test-report.md#stored-composite-nested-20261211) · [修改清单项](#change-record-array-fields)

<a id="read-record-array-item"></a>
### 读取清单里某一项的字段

订单里存了一张包裹清单。下面的查询只要第一个包裹的备注，不需要把清单里的每个包裹都列出来。

```sql
CREATE TYPE shipping_line AS (number integer, note text);
CREATE TABLE order_packages (id integer PRIMARY KEY, items shipping_line[]);
INSERT INTO order_packages VALUES
    (1, ARRAY[ROW(1, '玻璃杯')::shipping_line, ROW(2, '纸箱')::shipping_line]);
SELECT (items[1]).note FROM order_packages WHERE id = 1;
```

查询返回「玻璃杯」。这里的清单从 `1` 开始编号。若没有这一项，或这项的备注本来就为空，则返回 `NULL`。[测试范围](test-report.md#stored-record-array-subscript-20261211)

直接从普通表的清单列按下标取一项，数据库仍检查清单格式，但只为选中的记录整理字段，即使清单的字段定义改过也一样。查询整列、先做切片或从另一组记录内取得清单时，仍可能读全。[测试结果](test-report.md#stored-array-projection-demand-20261211) · [查询耗时](performance-report-2026-10-30.md#stored-array-projection-demand-cost-20261211)

<a id="change-record-array-fields"></a>
### 给清单里的每一项增删字段

下面的清单从 `0` 开始编号。删掉旧备注、重新加上同名备注并新增重量后，旧包裹的编号仍是 `7`，其余三列是 `NULL`。

```sql
CREATE TYPE parcel_list_item AS (number integer, note text);
CREATE TABLE parcel_lists (id integer PRIMARY KEY, items parcel_list_item[]);
INSERT INTO parcel_lists VALUES (1, '[0:1]={"(7,旧备注)",NULL}');
ALTER TYPE parcel_list_item
    DROP ATTRIBUTE note, ADD ATTRIBUTE note text, ADD ATTRIBUTE weight integer;
SELECT (items[0]).number, (items[0]).note, (items[0]).weight, (items[1]).number
FROM parcel_lists WHERE id = 1;
```

原下标、顺序和空项都保留。也可以改放在普通多字段记录内部的清单。表有引用它的视图、默认值或检查约束时，本库仍拒绝此类修改。已经存在的字段不能用此办法更改数据类型。旧程序不支持读取采用新布局的目录，不要拿旧版程序打开变更后的数据目录。[测试范围](test-report.md#stored-record-array-evolution-20261211)

<a id="change-record-fields-with-indexes"></a>
### 保留不使用清单的索引

沿用上面的 `parcel_list_item`。下面的索引用运单号查找，与包裹的内容无关。给清单新增体积字段后，无需重建这个索引。

```sql
CREATE TABLE parcel_dispatch (id int PRIMARY KEY, tracking_no int, items parcel_list_item[]);
CREATE UNIQUE INDEX parcel_dispatch_tracking ON parcel_dispatch(tracking_no);
INSERT INTO parcel_dispatch VALUES (1, 189, ARRAY[ROW(7, '纸箱', 2)::parcel_list_item]);
ALTER TYPE parcel_list_item ADD ATTRIBUTE volume int;
SELECT (items[1]).number, (items[1]).volume FROM parcel_dispatch WHERE tracking_no = 189;
```

查询返回 `7` 和 `NULL`。如果索引用该清单或记录作为查找键、附带列，或索引条件依赖它，数据库仍会拒绝修改。不能判断是否无关的条件也会被拒绝。[测试范围](test-report.md#stored-record-index-dependencies-20261211)

<a id="read-whole-record-array"></a>
### 让应用程序读回整张清单

沿用上面建好的 `parcel_lists`，用 `SELECT items FROM parcel_lists WHERE id = 1` 读取整张包裹清单。`psql` 仍按文字显示。如果应用程序的数据库驱动支持自定义类型，并请求二进制结果，服务端会按原类型发送清单和每项的字段。编号仍是整数，空清单、空项和整列为 `NULL` 仍可区分。旧项按现在的字段定义返回，下标从 `0` 开始时也会保留。此处只涉及读取结果，不表示客户端可以用二进制格式上传同样的数据。[测试范围](test-report.md#stored-record-array-binary-20261211)

<a id="compare-whole-record-arrays"></a>
### 比较整张包裹清单

清单里的重量是数值。`1.0` 和 `1.00` 看起来不同，但比较时相等。

```sql
CREATE TYPE weighed_parcel AS (weight numeric, label text);
CREATE TABLE weighed_orders (id int PRIMARY KEY, items weighed_parcel[]);
INSERT INTO weighed_orders VALUES
    (1, '{"(1.0,纸箱)"}'), (2, '{"(1.00,纸箱)"}'),
    (3, '{"(10,布袋)"}'), (4, '{"(2,布袋)"}');
SELECT id FROM weighed_orders WHERE items = '{"(1.00,纸箱)"}' ORDER BY id;
SELECT id FROM weighed_orders ORDER BY items, id;
```

第一条查询返回 `1, 2`，第二条返回 `1, 2, 4, 3`。数据库依次比较清单里的记录和每条记录的字段，内容相同时还会区分清单的大小、维数和下标。受测查询及 `UPDATE`、`DELETE` 条件使用实际字段比较，不把已有索引里的文本键当成结果。查询仍不能用相关索引直接得到清单的排列顺序。[测试范围](test-report.md#stored-record-array-comparison-20261211)

<a id="order-inline-record-arrays"></a>
### 按查询里临时拼出的清单排序

不必先创建一种包裹类型。下例把重量和编号放进一条记录，再把记录放进数组作为排序键。

```sql
SELECT id
FROM (VALUES (1, 10), (2, 2), (3, NULL)) AS parcels(id, weight)
ORDER BY ARRAY[ROW(weight, id)];
```

结果是 `2, 1, 3`。先比较重量，再比较编号。记录中缺失的重量排在已填写的重量之后。整个数组为 `NULL` 时，才由外层的 `NULLS FIRST` 或 `NULLS LAST` 决定它的位置。内容相同的数组还会比较长度、形状和起始下标。这个写法不需要把记录拼成字符串，也不支持用字符串还原没有声明字段的记录。[排序测试](test-report.md#anonymous-record-array-sort-20261211)

<a id="list-events-without-body"></a>
### 日志列表只显示编号和时间

日志列表不需要显示整段正文时，写出页面真正需要的列，点开具体日志后再查正文。

```sql
CREATE TABLE log_entries (id integer PRIMARY KEY, created_at timestamp NOT NULL, body text);
CREATE INDEX log_entries_created_at ON log_entries(created_at);
INSERT INTO log_entries VALUES
  (1, '2025-01-01 09:00:00', repeat('第一条日志。', 3000)),
  (2, '2025-01-01 09:00:01', repeat('第二条日志。', 3000));

SELECT id, created_at FROM log_entries ORDER BY created_at DESC LIMIT 1;
SELECT body FROM log_entries WHERE id = 2;
```

第一条查询返回编号 `2` 和时间 `2025-01-01 09:00:01`。如果这次查询使用时间索引读取少量记录，它不需要读单独保存的正文。需要正文、按正文排序或写 `SELECT *` 时，数据库仍会读取相应内容。[验证范围](test-report.md#ordered-page-projection-20261211)

<a id="filtered-event-pages"></a>
### 只看某台设备的日志

设备编号是整数时，可以筛选设备，并接着上一页的时间和编号往下查。其他设备的日志不会计入 `LIMIT`。

```sql
CREATE TABLE device_logs (id integer PRIMARY KEY, device integer, occurred_at timestamptz NOT NULL);
INSERT INTO device_logs VALUES
  (6, 8, '2024-03-10 09:00:00.000003+00:00'), (5, 7, '2024-03-10 09:00:00.000003+00:00'),
  (4, 7, '2024-03-10 09:00:00.000003+00:00'), (3, 8, '2024-03-10 09:00:00.000002+00:00'),
  (2, 7, '2024-03-10 09:00:00.000002+00:00'), (1, 7, '2024-03-10 09:00:00.000001+00:00');
CREATE INDEX device_logs_by_time ON device_logs(occurred_at);

SELECT id FROM device_logs
WHERE device = 7 AND (occurred_at, id) < ('2024-03-10 09:00:00.000003+00:00', 5)
ORDER BY occurred_at DESC, id DESC
LIMIT 2;
```

结果是 `4, 2`。编号 `3` 属于另一台设备，所以不会占据第二条。如果要找的设备很少出现，数据库可能选择扫描表。[验证范围](test-report.md#filtered-btree-page-20261211)

<a id="seek-page-after-cursor"></a>
### 用上一页最后一条继续查

按时间和编号倒序显示日志时，记下上一页最后一条的时间和编号。下一页用两个值一起比较，不必告诉数据库已经翻过多少行。

```sql
SELECT id, occurred_at FROM event_pages
WHERE (occurred_at, id) < ('2024-03-10 09:00:00.000003+00:00', 4)
ORDER BY occurred_at DESC, id DESC
LIMIT 2;
```

用下一节的样例数据，编号 `4` 后面会返回 `3, 2`。编号 `3` 和 `4` 的时间一样，所以只比较时间会漏掉 `3`。正序翻页时用 `>` 并将两列改成正序。用唯一编号作为第二个排序条件，能让同一时刻的记录也有确定的先后。[验证范围](test-report.md#row-cursor-page-20261211)

<a id="page-events-with-ties"></a>
### 时间相同的日志，按编号分出先后

只按时间排序时，同一时刻的日志没有固定顺序。用唯一编号作为第二个排序条件，即使时间相同，翻页时也有明确顺序。已有时间索引的普通表可以用它先缩小读取范围，不必另外建一个双列索引。

```sql
CREATE TABLE event_pages (id integer PRIMARY KEY, occurred_at timestamptz NOT NULL);
INSERT INTO event_pages VALUES
  (4, '2024-03-10 09:00:00.000003+00:00'), (5, '2024-03-10 09:00:00.000003+00:00'),
  (3, '2024-03-10 09:00:00.000003+00:00'), (2, '2024-03-10 09:00:00.000002+00:00'),
  (1, '2024-03-10 09:00:00.000001+00:00');
CREATE INDEX event_pages_by_time ON event_pages(occurred_at);

SELECT id FROM event_pages
ORDER BY occurred_at DESC, id DESC
LIMIT 2 OFFSET 2;
```

结果是 `3, 2`。数据库会先保留页边界上时间相同的记录，再按编号挑出这一页。页很深或同一时间的记录太多时，仍可能扫描整表。[验证范围](test-report.md#ordered-prefix-page-20261211)

<a id="latest-events-with-index"></a>
### 不用读完整张表，查最近几条日志

给日志表的时间列建索引，再按时间从新到旧取几条。如果这列允许空值，可以用 `IS NOT NULL` 排除没有记录时间的日志。

```sql
CREATE INDEX event_logs_by_time ON event_logs(occurred_at);

SELECT id, occurred_at FROM event_logs
WHERE occurred_at IS NOT NULL
ORDER BY occurred_at DESC
LIMIT 5;
```

`event_logs` 的建表和样例数据见下一节。如果不需要在同一时刻的事件中间断页，可以用 `occurred_at <` 上一页最后一个时间来查询更早的记录。如果还要区分同一时刻的事件，可以加编号作为第二个排序条件，具体写法见上一节。[验证范围](test-report.md#temporal-index-page-20261211)

<a id="sort-by-event-time"></a>
### 按发生时间排日志

直接用时间列排序，不必先把它转成文字。时间相同时，可以再按记录编号排序。

```sql
CREATE TABLE event_logs (id integer PRIMARY KEY, occurred_at timestamptz);
INSERT INTO event_logs VALUES
  (1, '2024-03-10 09:00:00.000002+00:00'),
  (2, '2024-03-10 09:00:00.000001+00:00'),
  (3, NULL);

SELECT id FROM event_logs
ORDER BY occurred_at NULLS LAST, id;
```

结果是 `2, 1, 3`。前两条只差一微秒，缺少时间的记录最后显示。带时区的时间戳按实际发生的时刻比较，不按显示出来的时钟比较。[测试范围](test-report.md#temporal-order-20261211)

<a id="zoned-window-range"></a>
### 当地的一天和固定 24 小时

按带时区的时间戳统计时，先选当地时区。下面同时数出从当地前一天同一时刻开始的记录，以及过去固定 24 小时的记录。纽约换钟的那几天，两列可能不同。

```sql
SET TIME ZONE 'America/New_York';
SELECT id,
       count(*) OVER (ORDER BY occurred_at RANGE BETWEEN
         INTERVAL '1 day' PRECEDING AND CURRENT ROW) AS calendar_count,
       count(*) OVER (ORDER BY occurred_at RANGE BETWEEN
         INTERVAL '24 hours' PRECEDING AND CURRENT ROW) AS elapsed_count
FROM (VALUES (1, '2024-03-09 17:00:00+00:00'::timestamptz),
             (2, '2024-03-10 17:00:00+00:00'::timestamptz))
     AS events(id, occurred_at)
ORDER BY id;
```

第 2 行的 `calendar_count` 是 `1`，`elapsed_count` 是 `2`。两个时间点正好相隔 24 小时，但在纽约已经从周六中午走到了周日下午一点，周六中午不在当地前一天同一时刻之后。

如果排序列是只有时钟和偏移的 `TIME WITH TIME ZONE`，范围沿时钟计算，不跨午夜绕回。相同的换算时刻如果保留了不同偏移，仍按不同排序值处理。[验证范围](test-report.md#zoned-window-range-20261211)

<a id="calendar-window-range"></a>
### 按日期算最近七天的销量

每笔订单都可以显示当天和前六天的总销量。按日期划分范围，所以缺少订单的日期不用补数据，同一天的订单也不会因为编号不同而被分开。

```sql
SELECT id, sale_day,
       sum(quantity) OVER (ORDER BY sale_day RANGE BETWEEN
         INTERVAL '6 days' PRECEDING AND CURRENT ROW) AS recent_quantity
FROM sales
ORDER BY sale_day, id;
```

`DATE` 和不带时区的 `TIMESTAMP` 可用月份、天和更小的时间单位。按 `TIME` 排序时，范围只比较时钟部分，不会绕过午夜。不带时区的时间点和日历日期并不等同于跨时区的天数计算。[验证范围](test-report.md#temporal-window-range-20261211)

<a id="nearby-window-rows"></a>
### 统计附近有多少条记录

下面查出每笔订单前后各两笔中，有多少笔可以拿来对照。本身这笔订单不计入。如果在开头或结尾凑不满两笔，就只数实际存在的记录。

```sql
SELECT id, count(*) OVER (
  ORDER BY id ROWS BETWEEN 2 PRECEDING AND 2 FOLLOWING EXCLUDE CURRENT ROW
) AS nearby_orders
FROM orders
ORDER BY id;
```

`ROWS` 按行算，`GROUPS` 按排序值相同的组算，`RANGE` 可以按数值距离算。`EXCLUDE GROUP` 跳过当前行及同组行，`EXCLUDE TIES` 则保留当前行，只跳过同组的其他行。[测试范围](test-report.md#window-indexed-frames-20261211)

<a id="order-by-computed-text"></a>
### 按拼接后的文字排序

先把联系人的姓和名拼起来，再按拼好的名字排序。

```sql
SELECT last_name || ', ' || first_name AS display_name, id
FROM contacts
ORDER BY display_name, id;
```

也可以写 `ORDER BY 1, id`，意思是先按第一列排，名字相同时再按编号排。如果同名输入列和输出别名同时存在，`ORDER BY display_name` 指的是输出。要按表中的原列排，可以写 `ORDER BY contacts.display_name`。如果要严格按字节顺序排，可以在整个名字表达式后写 `COLLATE "C"`。[测试范围](test-report.md#projected-text-order-20261211)

<a id="first-row-per-group"></a>
### 每组只取一条

下面选出每位客户的最新订单。按客户分组后，先比较下单时间，再用订单编号打破时间相同的情况。

```sql
SELECT DISTINCT ON (customer_id) customer_id, id, ordered_at
FROM orders
ORDER BY customer_id, ordered_at DESC NULLS LAST, id DESC;
```

`ORDER BY` 必须把分组用的列或表达式放在其他排序条件之前。如果不写 `ORDER BY`，数据库仍每组返回一条，但不保证是哪一条。也可以用查询列的别名或编号指定分组，或按查询里构造的 `ARRAY[ROW(...)]` 分组。[测试范围](test-report.md#ordered-distinct-on-20261211)

<a id="deduplicate-inline-record-arrays"></a>
### 合并清单时忽略金额写法的差别

两张清单有相同的包裹数量，金额分别写作 `1.0` 和 `1.00`。合并后只有一条，因为金额相等。

```sql
SELECT ARRAY[ROW(1.0, 2)] AS items
UNION
SELECT ARRAY[ROW(1.00, 2)];
```

`SELECT DISTINCT`、`INTERSECT` 和 `EXCEPT` 也按字段比较。用 `ALL` 时仍按各边实际出现的次数计算。空清单、清单里的空项、字段没填和整份清单为 `NULL` 不混为一谈。内容相同但起始下标不同的数组仍不同。[测试范围](test-report.md#anonymous-compound-equality-20261211)

<a id="unique-record-arrays"></a>
### 不允许重复的包裹清单

沿用上面的 `weighed_orders`。这里的两条清单只差重量写法，第一条命令会被拒绝。删除确认不需要的重复行后，才可以建立唯一索引。

```sql
CREATE UNIQUE INDEX weighed_orders_unique_items ON weighed_orders(items);

DELETE FROM weighed_orders WHERE id = 2;
CREATE UNIQUE INDEX weighed_orders_unique_items ON weighed_orders(items);
INSERT INTO weighed_orders VALUES (5, '{"(1.000,纸箱)"}');
```

最后一条也会返回重复错误 `23505`。整列为 `NULL` 的两行仍可同时存在，含空项的清单则按清单本身比较。若升级前已有唯一索引和重复数据，`REINDEX INDEX` 会拒绝重建并保留原索引，先确认并处理重复数据再试。此处仅说明普通表的单列或多列唯一约束及显式唯一索引，不涵盖清单主键、外键、部分索引或利用索引直接筛选或排序。[测试范围](test-report.md#stored-record-array-unique-20261211)

使用旧索引时，写入查重可以先找出候选行。旧索引查不到不代表没有重复，数据库还会检查表中的值。数字相同也不代表整张清单相同，备注、其他包裹和下标仍会检查。[测试范围](test-report.md#record-array-key-probe-20261211)

<a id="record-array-disk-keys"></a>
### 让同值清单在索引里查到一起

像上面的 `weighed_orders_unique_items` 这类单列显式唯一索引，新建时会按清单的实际值记录查找信息。已有的旧索引可以继续使用，也可用下一条命令升级，索引名称和表内数据不变。

```sql
REINDEX INDEX weighed_orders_unique_items;
```

此方式适用于首字段为整数或 `numeric`，其余字段为受支持的整数、`numeric`、布尔值或普通文本的扁平记录清单。不包括嵌套字段、显式排序规则、多列键或带附加列的索引。索引命中仍要核对整张清单。数据库确认视图未变化且没有并发事务影响时，未命中可结束查重。普通查询仍不能借此按清单排序或按范围查找。新版索引文件不能直接用旧程序打开。[测试范围](test-report.md#record-array-disk-keys-20261211)

<a id="find-order-by-record-array"></a>
### 按包裹清单查找订单

沿用上例的 `weighed_orders_unique_items`。直接用一张清单作等值条件，可以用新版索引找订单。下面的查询返回订单 `1`，即使当时保存的重量写作 `1.0`。

```sql
SELECT id FROM weighed_orders WHERE items = '{"(1.00,纸箱)"}';
```

比较仍按原值和下标进行，能区分空清单、清单内的空项和整列 `NULL`。此方式适用于普通单表查询，用整列与清单字面量直接比较。有并发写入影响视图、查询使用旧快照或旧索引、需要按行权限筛选时，数据库仍走原来的读取路径。范围查询和按索引排序不使用这项改进。[测试范围](test-report.md#record-array-point-20261211)

<a id="lock-order-by-record-array"></a>
### 找到订单后锁住这一行

下面在事务里查找并锁定订单 `1`。持有锁期间，其他事务不能修改这行。将 `FOR UPDATE` 换成 `FOR SHARE`，可以允许其他事务取得共享锁。

```sql
BEGIN;
SELECT id FROM weighed_orders WHERE items = '{"(1.00,纸箱)"}' FOR UPDATE;
COMMIT;
```

在默认的 `READ COMMITTED` 隔离级别，等锁期间若有人修改了订单，数据库检查新版本。仍符合条件才返回，被删的行不返回。`NOWAIT` 遇到行锁冲突立即报错，`SKIP LOCKED` 跳过已锁定的行。这里覆盖普通单表上的清单值比较，不包括联接、清单子查询、分区清单或启用行级安全的表。直接与未显式转换类型的清单字面量比较时，可用新版的唯一索引定位候选行。[测试范围](test-report.md#record-array-lock-20261211)

<a id="find-orders-by-record-array-list"></a>
### 一次用多张清单找订单

沿用上面的 `weighed_orders`。下面的查询返回订单 `1` 和 `4`。同一张清单在条件里出现几次，匹配的订单仍只返回一次。

```sql
SELECT id FROM weighed_orders
WHERE items IN ('{"(1.00,纸箱)"}', '{"(2.000,布袋)"}', '{"(1.0,纸箱)"}')
ORDER BY id;
```

如果没找到相等的值，但括号里有 `NULL`，`IN` 和 `NOT IN` 的结果都不是确定的真或假，在 `WHERE` 中不会选中该行。对于同一列上的少量清单常量，`IN` 和用 `OR` 连接的等值条件可以合用新版索引。条件引用别的列、旧快照可能看到旧版本或候选太多时，数据库会查表。这里不包括子查询形式的 `IN`，也不表示 `NOT IN` 能用这项索引加速。[测试范围](test-report.md#record-array-list-20261211)

<a id="change-orders-by-record-array"></a>
### 按包裹清单修改或删除订单

继续使用已建立唯一索引的 `weighed_orders`。更新示例返回 `4`，删除示例返回 `1` 和 `4`。两段示例都撤回改动，便于重新运行。

```sql
BEGIN;
UPDATE weighed_orders SET items = '{"(3,布袋)"}'
WHERE items = '{"(2.0,布袋)"}' RETURNING id;
ROLLBACK;

BEGIN;
DELETE FROM weighed_orders
WHERE items IN ('{"(1.00,纸箱)"}', '{"(2.000,布袋)"}') RETURNING id;
ROLLBACK;
```

普通单表写入也可以用新版索引初筛。数据库仍会锁定命中的行，核对原条件，并检查权限与约束。在默认隔离级别，如果等锁期间订单发生变化，还是检查修改后的订单。旧索引、旧快照、前面已写过的事务，以及需要行级权限的写入使用原路径。本节不涉及带 `FROM` 的更新、带 `USING` 的删除或分区写入。[测试范围](test-report.md#record-array-mutation-20261211)

<a id="batch-composite-attributes"></a>
### 一次添加、删除和修改字段

这个类型还没有被表使用。可以在一条命令里添加金额，删掉旧备注，并把编号改成大整数。

```sql
CREATE TYPE order_note_draft AS (code integer, note text);
ALTER TYPE order_note_draft
    ADD ATTRIBUTE amount numeric(8,2),
    ALTER ATTRIBUTE code SET DATA TYPE bigint,
    DROP ATTRIBUTE note;
SELECT '(42,19.95)'::order_note_draft;
```

查询返回 `(42,19.95)`。数据库先处理删除，再处理类型变更，最后添加新字段。如果有一项失败，整个定义不变。字段改名仍需要单独一条命令。[测试范围](test-report.md#composite-attribute-batch-20261210)

<a id="order-status-functions"></a>
### 用同名函数显示两种订单状态

下面有两种状态列，都可以存“排队”和“完成”。第二种要求必须填写。可以给它们各写一个叫 `label` 的函数，让数据库根据传入列的类型选择显示方式。

```sql
CREATE SCHEMA shipping;
CREATE TYPE shipping.stage AS ENUM ('排队', '完成');
CREATE DOMAIN shipping.required_stage AS shipping.stage NOT NULL;
CREATE TABLE parcels (id integer PRIMARY KEY, stage shipping.required_stage);
INSERT INTO parcels VALUES (1, '完成');

CREATE FUNCTION shipping.label(s shipping.stage) RETURNS text
LANGUAGE SQL AS $$ SELECT '普通状态 ' || s::text $$;
CREATE FUNCTION shipping.label(s shipping.required_stage) RETURNS text
LANGUAGE SQL AS $$ SELECT '必填状态 ' || s::text $$;

SELECT shipping.label(stage), shipping.label(stage::shipping.stage) FROM parcels;
```

第一列得到“必填状态 完成”。第二列用 `::shipping.stage` 把同一个值转成普通状态，得到“普通状态 完成”。[测试和已知差异](test-report.md#order-status-functions-20261129)

### 其他函数示例

用 `模式名.函数名` 可以指定调用哪个模式下的函数。数据库根据参数和返回值的声明向客户端说明结果类型。带引号的内置函数名、复合类型和多种参数写法的支持范围见各项测试记录。[函数名称](issue-review-r161-qualified-projection-routine-identity.md) · [参数类型](issue-review-r162-generic-stored-signatures.md) · [自定义类型](issue-review-r164-routine-custom-type-declarations.md) · [角度函数](issue-review-r158-angle-conversion-range.md) · [常量表达式](issue-review-r160-angle-constant-demand.md)

```sql
-- 创建函数
CREATE FUNCTION add_one(INT) RETURNS INT AS 'return $1 + 1;' LANGUAGE sql;

CREATE FUNCTION greet(NAME VARCHAR) RETURNS VARCHAR AS
'BEGIN RETURN ''Hello, '' || NAME || ''!''; END;' LANGUAGE plpgsql;

-- 多参数函数
CREATE FUNCTION add(INT, INT) RETURNS INT AS 'return $1 + $2' LANGUAGE sql;

-- 聚合函数
CREATE AGGREGATE my_sum(INT) (SFUNC = INT4PLUS, STYPE = INT4, INITCOND = '0');

-- 存储过程
CREATE PROCEDURE transfer(INT, INT, NUMERIC) AS $$
BEGIN
    UPDATE accounts SET balance = balance - $3 WHERE id = $1;
    UPDATE accounts SET balance = balance + $3 WHERE id = $2;
END;
$$ LANGUAGE plpgsql;

-- 调用
SELECT add_one(5);
CALL transfer(1, 2, 100);

-- 删除
DROP FUNCTION add_one(INT);
DROP PROCEDURE transfer;
```

---

## 14. 触发器

```sql
-- 创建触发器
CREATE TRIGGER update_modified
    BEFORE UPDATE ON users
    FOR EACH ROW
    EXECUTE FUNCTION update_modified_column();

CREATE TRIGGER check_age
    BEFORE INSERT ON users
    FOR EACH ROW
    WHEN (NEW.age < 0)
    EXECUTE FUNCTION reject_negative_age();

-- 删除触发器
DROP TRIGGER update_modified ON users;
```

<a id="keep-protected-orders"></a>
### 清理订单时保留受保护的记录

保护标记为真时，写入前触发器返回 `NULL`，当前订单会留下。其他订单返回 `OLD` 并继续删除。计数、`RETURNING` 和删除后归档只包含实际删掉的订单。

```sql
CREATE TABLE cleanup_orders (id integer PRIMARY KEY, protected boolean NOT NULL);
INSERT INTO cleanup_orders VALUES (101, true), (102, false);

CREATE FUNCTION keep_protected_orders() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF OLD.protected THEN
        RETURN NULL;
    END IF;
    RETURN OLD;
END
$$;

CREATE TRIGGER keep_protected_orders BEFORE DELETE ON cleanup_orders
    FOR EACH ROW EXECUTE FUNCTION keep_protected_orders();

DELETE FROM cleanup_orders WHERE id IN (101, 102) RETURNING id;
SELECT id FROM cleanup_orders;
```

删除结果返回订单 102，接下来的查询仍能查到订单 101。[支持范围](compatibility-contract.md#before-delete-trigger-result)

<a id="log-deleted-orders-without-notes"></a>
### 记下被删除且没有备注的订单

这个例子从总表删除记录，但只为地区子表里没有备注的订单写一条记录。备注写成文字 `'NULL'` 或空字符串时，都不算空值。

```sql
CREATE TABLE dispatch_orders (id integer, note text);
CREATE TABLE east_dispatch_orders () INHERITS (dispatch_orders);
CREATE TABLE deleted_order_log (id integer);
INSERT INTO east_dispatch_orders VALUES (1, NULL), (2, 'NULL'), (3, '');

CREATE FUNCTION log_unnoted_order() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    INSERT INTO deleted_order_log VALUES (OLD.id);
    RETURN OLD;
END
$$;

CREATE TRIGGER log_unnoted_order
    AFTER DELETE ON east_dispatch_orders
    FOR EACH ROW WHEN (OLD.note IS NULL)
    EXECUTE FUNCTION log_unnoted_order();

DELETE FROM dispatch_orders;
SELECT id FROM deleted_order_log;
```

删除会处理三条订单，查询只返回订单 1。数据库在删掉一行后立即检查这一行的 `WHEN`，在整条删除语句结束时才执行通过条件的函数。此处验证的是从普通总表删除并访问子表的路径。[测试范围](test-report.md#inherited-delete-trigger-when-20261201)

<a id="archive-deleted-orders"></a>
### 一次记下这次删掉的所有订单

`OLD TABLE` 让触发器在删除完成后看到这条语句删掉的所有行。下面用一次插入把它们存到记录表，空值仍是空值。

```sql
CREATE TABLE active_orders (id integer PRIMARY KEY, note text);
CREATE TABLE archived_orders (id integer, note text);
INSERT INTO active_orders VALUES (1, NULL), (2, 'NULL'), (3, 'keep');

CREATE FUNCTION archive_removed_orders() RETURNS integer LANGUAGE plpgsql AS $$
BEGIN
    INSERT INTO archived_orders SELECT id, note FROM removed_orders;
    RETURN 0;
END
$$;

CREATE TRIGGER archive_removed_orders
    AFTER DELETE ON active_orders
    REFERENCING OLD TABLE AS removed_orders
    FOR EACH STATEMENT
    EXECUTE FUNCTION archive_removed_orders();

DELETE FROM active_orders WHERE id < 3;
SELECT id, note, note IS NULL AS missing_note FROM archived_orders ORDER BY id;
```

结果中订单 1 的 `missing_note` 为真，订单 2 为假。没有删到记录时，函数仍运行，但 `removed_orders` 没有行。撤销删除也会撤销写入记录表的内容。

`removed_orders` 只在这次触发的函数内可读，不是真实表。即使有一张同名普通表，函数里写 `removed_orders` 也只读本次删除的记录。要访问实际的表，请写出它的模式名，例如 `public.removed_orders`。

对普通父表执行删除时，整批记录也可包含子表中实际删掉的行。若在父表上使用 `FOR EACH ROW`，通过 `WHEN` 条件的每次调用仍可读到整批记录，不只当前一行。普通继承子表不能声明带 `OLD TABLE` 的逐行触发器，但仍可使用逐语句触发器。当前受测的写法和限制见[兼容说明](compatibility-contract.md#trigger-change-sets-20261201)。

如果 `archived_orders` 本身也有插入触发器，它可以用自己的 `NEW TABLE` 读取刚归档的这批订单。它不会借用删除触发器的 `OLD TABLE` 名字。如果归档表上的触发器报错，这次删除和已经写入的归档记录都会撤销。[嵌套写入测试](test-report.md#nested-insert-trigger-change-set-20261201)

<a id="record-stock-adjustments"></a>
### 把整批库存改动记到一张表

更新前的行在 `OLD TABLE` 中，更新后的行在 `NEW TABLE` 中。这个例子只改数量，所以可以按不会变化的商品编号配对。

```sql
CREATE TABLE stock (id integer PRIMARY KEY, qty integer);
CREATE TABLE stock_changes (id integer, was integer, now_qty integer);
INSERT INTO stock VALUES (1, 8), (2, 6);

CREATE FUNCTION record_stock_changes() RETURNS integer LANGUAGE plpgsql AS $$
BEGIN
    INSERT INTO stock_changes
        SELECT o.id, o.qty, n.qty
        FROM stock_before o JOIN stock_after n ON o.id = n.id;
    RETURN 0;
END
$$;

CREATE TRIGGER record_stock_changes
    AFTER UPDATE ON stock
    REFERENCING OLD TABLE AS stock_before NEW TABLE AS stock_after
    FOR EACH STATEMENT
    EXECUTE FUNCTION record_stock_changes();

UPDATE stock SET qty = qty + 3;
SELECT * FROM stock_changes ORDER BY id;
```

结果为 `(1, 8, 11)` 和 `(2, 6, 9)`。插入记录时可用 `REFERENCING NEW TABLE` 读取本次真正插入的行。若这条语句改动零行，触发器仍运行，但这批记录是空的。

计算后保存到表里的列可从这批记录读取。不保存的虚拟计算列在这批记录中为空，直接查询实际表时仍按公式计算。[测试范围](test-report.md#insert-update-trigger-change-sets-20261201)

---

## 15. 分区表

下面的语句声明父表的分区方式。当前可通过原生接口准备父表管理的数据分区。用 `CREATE TABLE ... PARTITION OF` 定义独立子表，或者用 `ALTER TABLE ... ATTACH PARTITION` 挂载已有表时，数据库会返回 `0A000`。[原生分区示例](../tests/partition_test.cpp) · [插入](#向分区表写入) · [更新](#修改分区表中的记录) · [删除](#删除分区表中的记录)

```sql
-- RANGE 分区
CREATE TABLE events (
    ID INT, EVENT_TIME TIMESTAMP
) PARTITION BY RANGE (EVENT_TIME);

-- LIST 分区
CREATE TABLE logs (
    ID INT, REGION TEXT
) PARTITION BY LIST (REGION);

-- HASH 分区
CREATE TABLE h (
    ID INT, K TEXT
) PARTITION BY HASH (K);
```

### 查询分区归属

`pg_partition_ancestors` 接收表名或表编号。分区根表会返回自身。旧库中已有明确归属记录的子分区，从子表开始逐层返回父表。普通表、普通继承表、空值或已不存在的表编号返回零行。

```sql
SELECT relid, ordinality
FROM pg_catalog.pg_partition_ancestors('events') WITH ORDINALITY;
```

通过父表保存的分区文件不单独分配表编号。独立子表的创建、挂载和分区索引仍待实现。 [测试范围](test-report.md#partition-ancestors-20261124)

### 查询分区数据

查询父表时，`OR` 可以匹配不同分区中的记录。多个条件同时匹配同一条记录时，这条记录只返回一次。不同记录即使显示成相同的值，也会各自返回。可以按未出现在结果里的列排序，并指定空值排在前面还是后面。

```sql
SELECT id FROM events
WHERE id = 4 OR id = 9
ORDER BY event_time NULLS LAST;
```

对于按 `SMALLINT`、`INT` 或 `BIGINT` 列划分范围的表，直接筛选该列时，数据库可以跳过确定没有匹配行的分区。例如，若订单按 `order_no` 划分范围，`WHERE order_no >= 100 AND order_no < 200 ORDER BY order_no` 只读取可能包含 100 到 199 号订单的分区。组合条件和空值检查也可以缩小读取范围。默认分区在条件可能匹配未被其他分区覆盖的值或空值时参加查询。需要应用行级访问策略、显式锁行，或者旧数据的分区位置无法从边界推断时，数据库会保留可能含有结果的分区。[测试范围](test-report.md#integer-range-pruning-20261122)

一次查询需要扫描多个分区时，可以共用已读取的表结构和数据目录。查询仍按行级访问规则筛选结果，并核对实际分区文件。[测试范围](test-report.md#partition-scan-reuse-20261122)

通过数据库服务查询一张分区表的普通列时，`LIMIT` 可以让数据库取够匹配行后停止读取。没有排序或去重，也无需显式行锁或执行行级访问策略的查询可以使用这个优化。例如 `LIMIT 2 OFFSET 5` 会取至多七条符合筛选条件的记录，再跳过前五条。需要固定的分页顺序时，可以用 `ORDER BY` 加上能区分每一行的列。[测试范围](test-report.md#partition-limit-prefix-20261122)

符合条件的分区查询使用 `ORDER BY id LIMIT 10 OFFSET 100` 时，可以在排序后先跳过前 100 条，再读取当前页的长字段。排序仍读取需要参与查询的分区中的排序列。用长文本作排序键时，数据库需要读取它们才能比较。[分页测试](test-report.md#partition-offset-output-20261122)

---

## 16. 全文搜索

```sql
-- TSVECTOR 列
CREATE TABLE docs (ID INT PRIMARY KEY, CONTENT TEXT, TSV TSVECTOR);

-- 生成 TSVECTOR
SELECT TO_TSVECTOR('english', 'The quick brown fox');

-- TSQUERY
SELECT * FROM docs WHERE TSV @@ TO_TSQUERY('english', 'fox & quick');

-- RANK
SELECT TS_RANK(TSV, TO_TSQUERY('english', 'fox')) FROM docs;
```

---

## 17. JSON/JSONB

```sql
CREATE TABLE configs (ID INT PRIMARY KEY, DATA JSONB);

INSERT INTO configs VALUES (1, '{"name":"Alice","age":25,"tags":["admin","user"]}');

-- 提取
SELECT DATA->>'name' FROM configs;
SELECT JSONB_EXTRACT_TEXT(DATA, '$.name') FROM configs;
SELECT JSONB_PRETTY(DATA) FROM configs;

-- 包含
SELECT * FROM configs WHERE DATA @> '{"age":25}';
SELECT JSONB_CONTAINS(DATA, '{"admin"}') FROM configs;
```

---

## 17b. 运行时性能参数（环境变量）

```bash
# 堆表缓冲池帧数（每帧 8 KiB，默认 256 = 2 MiB/关系）
export DBMS_BUFFER_FRAMES=1024

# 索引缓冲池帧数（默认 128）
export DBMS_INDEX_BUFFER_FRAMES=256
```

两个变量均接受 16..4096 范围内的整数；未设置、空值、无法完整解析或越界时，
分别回退到 256 / 128 帧，不会夹取到上下限。每个值在进程首次创建相应缓冲池时读取并缓存；
修改后需重启进程，`SET` 或 `pg_reload_conf()` 不会改变已缓存的帧数。
堆池按关系、索引池按索引实例独立创建，帧内存约为各池帧数 × 8 KiB 的总和，另有管理开销。
`dbms.conf` 的 `buffer_pool_frames` 当前没有接入这些池的容量，详见第 25 节。
堆页完整性校验（Fletcher-16 + 结构校验）在从磁盘加载时执行，缓冲命中不重复校验；
新格式 B+Tree 页使用 CRC32C，格式与旧页限制见[部署说明](PACKAGING.md)。

---

## 18. 网络服务

```bash
# 生产服务端：证书和私钥必须预先准备好
export DBMS_TLS_CERT=/etc/dbms/tls/server.crt
export DBMS_TLS_KEY=/etc/dbms/tls/server.key
./dbms_main -D /srv/dbms/main --server 9999

# 仅限本地开发的明文模式（生产环境禁止）
./dbms_main -D /srv/dbms/main --server 9999 --insecure

# 客户端连接（libpq/psql）
psql "host=localhost port=9999 dbname=info user=admin sslmode=require"

# 连接监控
SHOW CONNECTIONS;
SHOW PROCESSLIST;
SHOW STATUS;
SHOW LOCKS;
SHOW DEADLOCKS;
```

服务端默认 fail-closed：OpenSSL 不可用、证书/私钥缺失或 TLS 初始化失败时不会启动明文监听。证书路径也可以保留默认值 `server.crt` / `server.key`。

`psql` 18.6 可通过本地 TCP 的 `SCRAM-SHA-256` 认证执行查询。服务端以连接时提供的用户名选择账户，并验证该账户的密码证明。TLS 通道绑定由 `SEC-03` 跟踪。 [验证记录](test-report.md#scram-libpq-20261124)

服务进程收到 `SIGINT` 或 `SIGTERM` 后会停止接收新连接，关闭活动连接并等待客户端 worker 退出；监听端口失败会以非零退出码结束。`--insecure` 仅用于本地开发。

StartupMessage 支持 wire 3.0，并对 3.x 的更高 minor（含 PostgreSQL 18
使用的 3.2）返回标准 NegotiateProtocolVersion 和未知 `_pq_.` option 列表。
未给 `database` 时按 PostgreSQL 规则使用用户名。`application_name`、UTF-8
`client_encoding`、常规连接模式、`options` 中的 `-c/--name=value` 以及当前
实现的会话超时参数会成为真实会话默认值；未知参数、畸形 options、复制连接和
非 UTF-8 编码会在 startup 阶段明确失败，不会静默忽略。复制协议和非 UTF-8
连接转码分别仍由 PROTO-10、PROTO-11 清单项覆盖。[COPY 的数据编码](#copy-encoding-20261224)可以单独指定。

认证成功后服务端发送 PostgreSQL 18 的 15 项 ParameterStatus、BackendKeyData，
最后发送 idle ReadyForQuery。应用名、编码、搜索路径、时区、session authorization
或有效角色的 superuser 状态变化时，会在一个 Simple Query 或 Extended Sync
周期结束前至多发送一次最终 ParameterStatus；事务状态由 ReadyForQuery 的
`I/T/E` 精确表示。BackendKeyData 的 secret 每次连接随机生成；标准 16-byte
CancelRequest 只有在 PID/secret 同时匹配且目标正在执行查询时才设置共享中断
令牌，辅助连接无论匹配与否都不返回消息。当前中断点覆盖表/行/页锁等待、heap
逐页/逐行扫描、`generate_series` 展开以及 parallel scan/group/hash-join/
GatherMerge worker 的安全汇合，取消返回 `57014` 并保持原连接可复用。不可中断
的单次内核文件 I/O、单次类型比较内部以及尚未接入统一检查的遗留长循环
仍由 PROTO-07 覆盖。执行器的 12 处排序已增加开始、结束和周期性的比较边界检查，
具体范围见 [R185](issue-review-r185-sort-interrupt-propagation.md)；该有限修复不代表完整 PostgreSQL cancel 语义。

Simple Query 的一个 `Q` 消息可以包含多条顶层分号分隔语句；分句器识别
普通/escape 字符串、quoted identifier、dollar quote、行注释和嵌套块注释。
没有显式事务控制的多语句消息属于同一个 implicit transaction，遇到首个错误
即停止后续语句并回滚；显式事务则保留 `T/E` ReadyForQuery 状态。每条已执行
语句各自产生准确的 RowDescription/DataRow/CommandComplete，整个消息只发送
一次 ReadyForQuery。空串、纯注释或只有分号的消息返回一次
EmptyQueryResponse，不伪造 command tag。

受支持的只读查询在执行中出错时，数据库先向客户端发出列说明和已经算出的行，再返回错误与事务状态。比如前两条记录的除法正常、第三条除以零时，前两条仍在响应中。语法、列绑定和常量规划出错时，直接返回错误。客户端应以错误和事务状态判断语句是否成功。[协议示例与测试](test-report.md#simple-query-runtime-result-20261123)

执行首句前的原始语法预检目前仅证明词法错误、不可能命令头和严格DROP DOMAIN目标语法；
其他已知命令仍交原接收者，不是完整SQL raw grammar。CREATE-then-use及到达执行阶段的语义错误
不提前猜拒绝，不能仅因42601就将错误前移。范围见[R169](issue-review-r169-simple-query-raw-syntax.md)。

Extended Query 的 named statement/portal 禁止被同名 Parse/Bind 覆盖，空名称仍按
协议替换。Parse 只接受一条语句；发生错误后丢弃消息直到 Sync。关闭不存在的
statement/portal 仍返回 CloseComplete。一个 Sync group 内的 Execute 共用隐式
事务，Sync 统一提交或回滚并释放事务级 portal；需要分页的 portal 必须在 Sync
前继续 Execute。空 prepared query 的 Execute 返回 EmptyQueryResponse。
当前 Describe 的结果列分析和大型 portal 的真正流式执行仍未完成，因此客户端
不应把这一子集当作完整的 PostgreSQL Extended Query 实现。

客户端发送扩展查询消息时，服务端可在本条消息内共用原 SQL 的解析结果，减少检查语法和字段说明的重复工作。用多行 `VALUES` 或包含许多 `WHEN` 分支的 `CASE` 准备语句时，收益更明显。 [性能报告](performance-report-2026-10-30.md#extended-query-syntax-cost-20261123)

[R163](issue-review-r163-qualified-parse-validation.md)在发布statement前纯绑定受支持的已知签名标量形状；
不是任意SQL的完整Parse分析，也不为取描述执行callee。
[R166](issue-review-r166-scalar-protocol-parameter-inference.md)只对source-free、无ORDER/LIMIT/OFFSET/FETCH等容器的
整式标量调用中直接$n从真实输入声明推断OID，保留显式OID及冲突/编号缺口错误。
带表、排序、分页和跨表达式统一推断仍开放；额外八条范围外收集不是兼容通过。

### 列出数据库角色

在 `psql` 中输入 `\du` 列出数据库角色，或用 `\du app_*` 按名称筛选。也可以直接查询 `pg_roles`。

```sql
SELECT oid, rolname, rolcanlogin, rolconnlimit, rolvaliduntil
FROM pg_catalog.pg_roles
ORDER BY rolname;
```

角色编号和属性来自当前实例的共享目录，因此连接到不同数据库可以查到同一个角色。`rolpassword` 始终显示 `********`。当前未保存角色级的默认配置，`rolconfig` 返回 SQL `NULL`。 [测试范围](test-report.md#roles-view-20261124)

### 按名称查找表

原版 `psql` 18.6 可用 `\dt` 列出普通表，显示所属模式、表名、类型和所有者。`\dt orders*` 按名称筛选，`\dt sales.*` 列出 `sales` 模式的表。

以下查询查找当前搜索路径下可以直接用名称引用的 `orders` 表，返回表编号和所属模式。

```sql
SELECT c.oid, n.nspname, c.relname
FROM pg_catalog.pg_class c
LEFT JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
WHERE c.relname = 'orders'
  AND pg_catalog.pg_table_is_visible(c.oid)
ORDER BY n.nspname, c.relname;
```

`psql` 的 `\d orders` 能查找表并读取列信息。完整输出还需要索引目录、规则目录和更多约束类型。下面的 SQL 可以单独查看相应信息。 [验证记录](test-report.md#collation-catalog-20261124)

### 查询表和索引的访问方式

可以查询表或索引实际采用的存储和查找方式。以下示例按名称查找 `orders` 与 `orders_customer_idx`，显示所属模式和访问方式。

```sql
SELECT n.nspname, c.relname, am.amname
FROM pg_catalog.pg_class c
JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
LEFT JOIN pg_catalog.pg_am am ON am.oid = c.relam
WHERE c.relname IN ('orders', 'orders_customer_idx')
ORDER BY 1, 2;
```

`pg_am` 可以查询 `oid`、`amname` 和 `amtype`。其中 `t` 代表表，`i` 代表索引。处理函数字段 `amhandler` 仍未开放，请在查询中列出需要的字段。 [验证记录](test-report.md#pg-access-method-20261124)

### 按表查询索引

`pg_catalog.pg_index` 可以列出由 `CREATE INDEX` 登记的索引和普通表的主键索引。下面的查询返回每个索引的编号、列数、键列数和唯一性。附带列计入总列数。

```sql
SELECT indexrelid, indnatts, indnkeyatts, indisunique
FROM pg_catalog.pg_index
WHERE indrelid = 'public.orders'::regclass::oid
ORDER BY indexrelid;
```

也可以在 `psql` 中输入 `\di 模式名.*` 查看索引列表。部分索引的所有者一栏可能显示未知。唯一约束自动创建的索引仍有缺口。查看键列、附带列和表达式的方法见[索引示例](#index-vectors-20261225)。 [测试报告](test-report.md#pg-index-20261124)

### 查询主键索引

`indisprimary` 可区分主键索引与普通索引。下面的查询返回 `orders` 的主键索引定义。

```sql
SELECT pg_catalog.pg_get_indexdef(indexrelid)
FROM pg_catalog.pg_index
WHERE indrelid = 'public.orders'::regclass::oid AND indisprimary;
```

普通非临时表的主键索引有独立编号。表、列或主键约束改名会保留编号。主键列从 `integer` 改成 `bigint`，或删除主键后重新添加，会分配新编号。原版 `psql` 的 `\di` 可以列出主键索引和所有者。旧库如果已有其他对象占用主键索引的名称，可以先给主键约束改名，再查询主键索引。 [测试报告](test-report.md#primary-index-20261124)

### 查询主键和外键使用的索引

`pg_constraint` 记录普通非临时表的主键定义及其索引编号 `conindid`。下面的查询返回 `orders` 的主键定义和索引名称。

```sql
SELECT conname, pg_catalog.pg_get_constraintdef(oid), conindid::regclass AS index_name
FROM pg_catalog.pg_constraint
WHERE conrelid = 'public.orders'::regclass::oid AND contype = 'p';
```

外键引用已登记主键的整组列时，查询它的 `conindid` 会得到被引用表的主键索引。其他唯一键的索引关联仍待补齐，当前会返回 SQL 空值。 [测试报告](test-report.md#primary-constraint-20261124)

### 查询索引的定义

用索引名称或编号查出它建在哪张表、索引了哪些列。下面的查询可以显示普通表上显式创建的 B 树索引或哈希索引。

```sql
SELECT pg_catalog.pg_get_indexdef('public.orders_customer_idx'::regclass::oid);
```

也可以传入 `索引编号, 列序号, true`，只查看索引中的某一列。序号从 1 开始，附带列排在索引键之后。传入 `0, true` 查看整个定义，并在表名可直接使用时省略模式名。支持读取 `date_trunc` 以及文本和 `varchar` 上的 `lower`、`upper` 索引定义。

### 用 psql 查看索引的列

在 `psql` 输入下面的命令，可以查看普通表上用列名创建的 B 树和哈希索引。

```text
\d public.orders_customer_idx
```

输出包括列名、类型和定义。`Key?` 表示这一列是否用来查找。用 `INCLUDE` 附带的列排在键列后面，显示为 `no`。表列改名后，索引列名保留创建时的名称，定义列显示当前表列名。 [测试报告](test-report.md#index-attributes-20261124)

<a id="query-with-partial-index"></a>

### 在未发货的订单里按编号查找

假设 `orders.order_no` 是整数，`shipped` 是布尔值。下面的索引只记录发货标记为 `false` 的订单。

```sql
CREATE INDEX orders_waiting_idx ON orders (order_no) WHERE shipped = false;

SELECT order_no
FROM orders
WHERE order_no = 420 AND NOT shipped;
```

如果查询只写 `order_no = 420`，结果还可能包含已经发货的订单，数据库需要从能覆盖这些订单的来源查找。发货标记为空的订单也和标记为 `false` 的订单分开处理。[支持范围](compatibility-contract.md#partial-btree-query-scope) · [测试结果](test-report.md#partial-btree-scan-20261211)

<a id="unique-partial-index"></a>

### 同一编号只允许一笔未发货订单

假设 `orders.order_no` 是整数，`shipped` 是布尔值。下面的索引只对 `shipped` 为 `false` 的订单检查编号。

```sql
CREATE UNIQUE INDEX orders_one_waiting ON orders (order_no) WHERE NOT shipped;
```

如果编号 420 已有一笔未发货订单，新增同编号的未发货订单或把同编号订单改回未发货都会收到 `23505`。已发货或发货状态为空的订单可以重复使用该编号。未发货订单的编号为空时也可以保留多条。这个索引可以和同一列上的普通索引一起使用。[支持范围](compatibility-contract.md#unique-partial-index-scope) · [测试结果](test-report.md#unique-partial-index-20261211)

<a id="partial-conflict-target"></a>

### 重新导入时更新同编号的未发货订单

假设 `orders` 表还用 `note` 列保存备注。建好 `orders_one_waiting` 索引后，可以重复导入同一笔未发货订单并更新备注。

```sql
INSERT INTO orders (order_no, shipped, note)
VALUES (420, false, '等待确认地址')
ON CONFLICT (order_no) WHERE NOT shipped
DO UPDATE SET note = excluded.note;
```

如果编号 420 的未发货订单已经存在，这条语句会更新它的备注。如果没有，就会插入一笔未发货订单。`ON CONFLICT` 后的 `WHERE` 用来选择索引。要让符合条件的重复记录保持原样，可以把最后一行改成 `DO NOTHING`。[支持范围](compatibility-contract.md#partial-conflict-target-scope) · [测试结果](test-report.md#partial-conflict-target-20261211)

<a id="partial-unique-integer-probe"></a>

### 用索引检查新订单编号

如果 `orders_one_waiting` 是在旧版本创建的，可以重建它，让数据库在导入新编号时少做一次查表。

```sql
REINDEX INDEX orders_one_waiting;
```

这项优化适用于只用一个整数列作唯一键的部分索引。在能安全确认当前记录的情况下，数据库用索引判断新编号是否已存在。遇到并发写入或索引无法确认覆盖范围时，会继续查表。[支持范围](compatibility-contract.md#partial-unique-integer-probe-scope) · [耗时对照](performance-report-2026-10-30.md#partial-unique-integer-probe-cost-20261211)

<a id="partial-unique-batch-inserts"></a>

### 一次导入多笔新订单

例如，建一张订单表，让数据库只检查未发货订单的编号，再用一条 `INSERT` 导入三笔新订单。

```sql
CREATE TABLE waiting_orders (id integer, order_no bigint, shipped boolean);
CREATE UNIQUE INDEX waiting_orders_number ON waiting_orders(order_no) WHERE NOT shipped;

INSERT INTO waiting_orders VALUES
    (1, 80101, false), (2, 80102, false), (3, 80103, false);
```

也可以用 `COPY waiting_orders FROM STDIN` 导入。如果同一批里的两个未发货订单用了同一个编号，数据库会撤销这一批写入。使用 `COPY` 时也会撤销已写入的行。[支持范围](compatibility-contract.md#partial-unique-batch-inserts-scope) · [测试与耗时](test-report.md#partial-unique-batch-inserts-20261211)

### 查看部分索引的条件

部分索引只收录满足 `WHERE` 条件的记录。先查询 `orders_stock_idx` 的索引编号，再将第二条查询中的编号换成查到的值。

```sql
SELECT 'public.orders_stock_idx'::regclass::oid;

SELECT pg_catalog.pg_get_expr(indpred, indrelid, true)
FROM pg_catalog.pg_index
WHERE indexrelid = '12345';
```

支持普通 B 树索引中的整数比较、布尔列、`AND`、`OR`、`NOT` 和空值判断。`pg_get_indexdef` 也可显示这些条件。完整索引的 `indpred` 为 SQL 空值。目录暂不支持转换文本比较、函数调用等条件，会返回 `0A000`。 [测试报告](test-report.md#index-predicate-20261124)

### 查询列的类型

查询 `public.orders` 的列名、类型、长度和精度。结果可能包括 `integer`、`character varying(12)` 和 `numeric(10,2)`。

```sql
SELECT a.attname, pg_catalog.format_type(a.atttypid, a.atttypmod) AS declared_type
FROM pg_catalog.pg_attribute a
JOIN pg_catalog.pg_class c ON c.oid = a.attrelid
JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
WHERE n.nspname = 'public' AND c.relname = 'orders'
  AND a.attnum > 0 AND NOT a.attisdropped
ORDER BY a.attnum;
```

`format_type` 根据类型编号和列中保存的长度或精度生成类型名。也可以传入 `NULL` 作为第二个参数，只查看该类型的名称。类型被搜索路径中的同名类型挡住时，返回的名称会带上所属模式。 [验证记录](test-report.md#format-type-20261124)

应用程序也可以把表名作为文本参数传入，例如 `public.orders`。把表名的等值条件放在第一项，可以让数据库先找到对应的表。

```sql
SELECT a.attname, pg_catalog.format_type(a.atttypid, a.atttypmod) AS declared_type
FROM pg_catalog.pg_attribute a
WHERE a.attrelid = $1::text::regclass
  AND a.attnum > 0 AND NOT a.attisdropped
ORDER BY a.attnum;
```

未指定模式时，按当前搜索路径查找表名。 [参数查询测试](test-report.md#catalog-runtime-key-20261126)

### 从文本列查找表的编号

假设 `tracked_tables` 的文本列 `table_name` 保存了表名。下面的查询会返回表名和编号。

```sql
SELECT table_name, table_name::pg_catalog.regclass::oid AS table_number
FROM tracked_tables;
```

如果有同名表，可以在数据里写 `public.orders`。连接的数据库叫 `shop` 时，也可以写 `shop.public.orders`。文本 `007` 会查找名为 `"007"` 的表。想直接使用表编号 7 时，可写 `7::pg_catalog.regclass`。 [名称和错误码测试](test-report.md#regclass-qualified-database-20261126) · [文本列测试](test-report.md#regclass-runtime-20261126)

### 查询列的默认值

以下查询按列号显示 `public.orders` 已登记的默认值。受支持的值包括常见的整数、布尔值、文本和对象编号。显示默认值时不会执行表达式。

```sql
SELECT d.adnum, pg_catalog.pg_get_expr(d.adbin, d.adrelid) AS default_value
FROM pg_catalog.pg_attrdef d
WHERE d.adrelid = 'public.orders'::regclass
ORDER BY d.adnum;
```

例如，默认为数字 `7` 时显示 `7`，默认是空字符串时显示 `''::text`。普通的 `DEFAULT NULL` 和未填写默认值的列没有目录记录。普通运算式、序列调用和引用其他列的生成表达式仍需进一步支持。 [验证记录](test-report.md#column-default-expression-20261124)

### 查询列的排序规则

查询 `public.orders` 使用的排序规则。对于整数这样的非文本类型，右侧名称为空。文本列没有另行指定规则时，通常显示 `default`。

```sql
SELECT a.attname, c.collname
FROM pg_catalog.pg_attribute a
LEFT JOIN pg_catalog.pg_collation c ON c.oid = a.attcollation
WHERE a.attrelid = 'public.orders'::regclass
  AND a.attnum > 0 AND NOT a.attisdropped
ORDER BY a.attnum;
```

目录可查 `C`、`POSIX`、`ucs_basic`、`default` 及项目自己的 `nocase`、`reverse`、`C.utf8`。用户自行创建的排序规则仍需单独登记到目录。 [验证记录](test-report.md#collation-catalog-20261124)

客户端同时查类型和排序规则时，可以用外层行的编号与 `pg_type.oid`、`pg_collation.oid` 匹配。对于以这些等值条件开头、只读取这两张系统表的子查询，数据库可先缩小读取范围。编号为空、需要计算编号或条件使用 `OR` 时，数据库仍按原条件求值。 [性能测试](performance-report-2026-10-30.md#catalog-oid-lookup-cost-20261124)

### 查询表的外键

对已登记的普通表，可以用 `pg_constraint` 读取外键的编号、名称、引用目标、两侧的列号，以及是否已经验证旧数据。

```sql
SELECT oid, conname, confrelid::regclass AS referenced_table,
       conkey, confkey, condeferrable, condeferred, convalidated
FROM pg_catalog.pg_constraint
WHERE conrelid = 'public.orders'::regclass AND contype = 'f'
ORDER BY conname;
```

查询哪些表引用了 `public.orders` 时，把筛选中的 `conrelid` 换成 `confrelid`，并在结果中查看 `conrelid::regclass`。组合外键的 `conkey` 和 `confkey` 按定义顺序一一对应。外键或表改名后仍可用原约束编号查询。 [验证记录](test-report.md#foreign-key-catalog-20261124)

用 `pg_get_constraintdef` 显示普通表外键的定义。输出使用当前的表名和列名，并显示显式动作、延后检查和 `NOT VALID`。

```sql
SELECT conname, pg_catalog.pg_get_constraintdef(oid) AS definition
FROM pg_catalog.pg_constraint
WHERE conrelid = 'public.orders'::regclass AND contype = 'f'
ORDER BY conname;
```

新建外键的默认动作是 `NO ACTION`，显示定义时会省略这个默认动作。旧库中已经保存为 `RESTRICT` 的动作仍显示 `RESTRICT`。更新或删除被引用行时，两种动作的延期检查行为仍待完善。 [验证范围](test-report.md#foreign-key-definition-20261124)

---

## 19. 预编译语句

```sql
PREPARE stmt AS SELECT * FROM users WHERE ID = $1;
EXECUTE stmt USING (1);
DEALLOCATE PREPARE stmt;
```

---

## 20. 导入导出

`LOAD DATA INFILE` 仅是 `extended` 模式中的严格 `COPY table FROM file`
语法糖，复用相同权限、CSV 解码、SQLSTATE 和整语句回滚；它不会猜测表头或
静默跳过坏行。默认 `postgresql18` 模式返回 `42601`，应直接使用 `COPY`。
`SELECT ... INTO OUTFILE` 在两种模式中都返回 `42601`；它不会劫持 PostgreSQL
的 `SELECT ... INTO table` 建表语法。服务端 CSV 导出统一使用 `COPY ... TO`。

```sql
-- CSV 导入
LOAD DATA INFILE 'data.csv' INTO TABLE users;

-- COPY
COPY users FROM 'data.csv';
COPY users TO 'output.csv';

-- 以下维护命令仅在 extended 模式可用，立即返回 job_id/status
DUMP DATABASE mydb TO 'mydb.sql' RATE 10240;
BACKUP DATABASE mydb TO 'mydb.bak' RATE 10240;
RESTORE DATABASE mydb FROM 'mydb.bak' RATE 10240;
SHOW MAINTENANCE JOBS;
SHOW MAINTENANCE JOB 1;
CANCEL MAINTENANCE JOB 1;
```

<a id="copy-binary"></a>

### 用二进制格式和 PostgreSQL 交换数据

`FORMAT binary` 使用 PostgreSQL 的二进制复制格式。**文件不保存列名和列类型**，请在接收端先建表，并确保所选列顺序、类型和长度限制相符。例如，导出列是 `integer` 时，不能直接按 `bigint` 读取。

```sql
CREATE TABLE events (id integer PRIMARY KEY, payload bytea, created_at timestamptz);
COPY events (id, payload, created_at) TO '/tmp/events.bin' (FORMAT binary);

CREATE TABLE events_copy (id integer PRIMARY KEY, payload bytea, created_at timestamptz);
COPY events_copy (id, payload, created_at) FROM '/tmp/events.bin' (FORMAT binary);
```

路径由服务器访问，文件操作需要管理员权限。目标文件已存在时会被覆盖。通过客户端传输时，用支持二进制复制的驱动发送下面的语句。直接导出表不保证记录顺序，需要排序时用带 `ORDER BY` 的查询。

```sql
COPY (SELECT id, payload, created_at FROM events ORDER BY id) TO STDOUT (FORMAT binary);
COPY events_copy (id, payload, created_at) FROM STDIN (FORMAT binary);
```

- 支持的标量包括 `boolean`、`smallint`、`integer`、`bigint`、`oid`、`real`、`double precision`、`numeric`、`text`、`char(n)`、`varchar(n)`、`bytea`、`uuid`、`pg_lsn`、`jsonb`、`date`、`time`、`timetz`、`timestamp`、`timestamptz` 和 `interval`。仍受本库已有的数值精度、日期范围及列定义限制。
- 普通表可以指定部分列，省略的列按表定义取默认值。二进制字段的长度为 -1 表示 SQL 空值，长度为零可以表示空字符串或空字节串。
- 单行数据上限为 16 MiB，含行内字段数和各字段长度。[自定义域列](#copy-binary-domain)按基础类型传输。不能同时使用 `HEADER MATCH`、`DELIMITER`、`NULL`、`DEFAULT` 或 `ON_ERROR ignore`。文件头、字段或约束出错会撤销整批导入。

[两库交换文件的测试](test-report.md#copy-binary-20261212) · [文本与二进制的耗时和传输量](performance-report-2026-10-30.md#copy-binary-cost-20261212)

<a id="copy-binary-domain"></a>

#### 复制带有自定义规则的列

域是带有约束的类型。比如，把库存数量声明为正整数后，多个表可以共用一条规则。下面的例子用服务器文件复制库存，目标文件已存在时会被覆盖。

```sql
CREATE DOMAIN quantity AS integer NOT NULL CHECK (VALUE > 0);
CREATE TABLE stock (id integer, qty quantity);
INSERT INTO stock VALUES (1, 5);
COPY stock TO '/tmp/stock.bin' (FORMAT binary);
CREATE TABLE stock_copy (id integer, qty quantity);
COPY stock_copy FROM '/tmp/stock.bin' (FORMAT binary);
SELECT id, qty FROM stock_copy;
```

结果为 `1` 和 `5`。文件只保存基础类型的值，不包含建表语句或域定义。导入前要在接收端建好相应的域和表。若接收列只声明为 `integer`，导入时不会自动检查源表的正数规则。

可以用已支持的标量或数组作为域的基础类型。例如，`CREATE DOMAIN pair AS integer[] CHECK (cardinality(VALUE) = 2)` 限制整个数组必须有两个元素。也可以[分别约束每个元素](#stored-domain-elements-20261225)。对于已支持二进制复制的基础类型，导出时数组头会写入元素所属域的类型编号。导入时按接收列的定义读取和检查各项，两端的自定义编号可以不同。

在同一次 `COPY` 中，系统会复用能够安全复制的域检查表达式。每个值都按自己的类型和空值状态重新检查，下一次导入会重新解析规则。[导入性能测试](performance-report-2026-10-30.md#domain-syntax-20261224)

[约束、回滚和恢复](test-report.md#copy-domain-20261215) · [写入耗时](performance-report-2026-10-30.md#copy-domain-20261215)

<a id="copy-binary-network"></a>

#### 交换 IP 地址、网段和 MAC 地址

二进制 `COPY` 支持 `inet`、`cidr`、`macaddr`、`macaddr8` 及其数组。下例通过服务器文件复制一条设备记录。目标文件已存在时会被覆盖。

```sql
CREATE TABLE hosts (addr inet, subnet cidr, mac macaddr8);
INSERT INTO hosts VALUES ('192.0.2.93/25', '192.0.2.0/25', '00:11:22:33:44:55');
COPY hosts TO '/tmp/hosts.bin' (FORMAT binary);
CREATE TABLE hosts_copy (addr inet, subnet cidr, mac macaddr8);
COPY hosts_copy FROM '/tmp/hosts.bin' (FORMAT binary);
SELECT addr, subnet, mac FROM hosts_copy;
```

返回 `192.0.2.93/25`、`192.0.2.0/25` 和 `00:11:22:ff:fe:33:44:55`。`inet` 可以保留主机地址，`cidr` 要求网段之外的主机位全部为零。向 `macaddr8` 写入六字节地址时，系统会在中间补上 `ff:fe`。

接收表的列顺序和类型应与导出时一致。客户端也可用 `TO STDOUT` 和 `FROM STDIN` 传输数据。

[文件互换和恢复测试](test-report.md#copy-network-20261213) · [传输量和耗时](performance-report-2026-10-30.md#copy-network-20261213)

<a id="copy-binary-geometry"></a>

#### 交换坐标和路径

二进制 `COPY` 可导入和导出点、线段、路径、矩形、多边形、直线和圆，也支持这些类型的数组。下面的例子将起点和一条开放路径写到服务器文件，再导入另一张表。目标文件会被覆盖。

```sql
CREATE TABLE routes (start_point point, route path);
INSERT INTO routes VALUES ('(1,2)', '[(1,2),(3,4)]');
COPY routes TO '/tmp/routes.bin' (FORMAT binary);
CREATE TABLE routes_copy (start_point point, route path);
COPY routes_copy FROM '/tmp/routes.bin' (FORMAT binary);
SELECT start_point, route FROM routes_copy;
```

结果为 `(1,2)` 和 `[(1,2),(3,4)]`。方括号表示开放路径，圆括号表示闭合路径。矩形的两个角会按右上、左下的顺序输出。

文件使用 PostgreSQL 内置几何类型的二进制格式。接收表必须使用匹配的类型和列顺序。当前 `point` 和 `point[]` 的坐标必须是有限数值，不能含 `NaN` 或无穷大。点索引只适用于单个 `point` 列。

[两个数据库之间的文件互换](test-report.md#copy-geometry-20261213) · [传输量和耗时](performance-report-2026-10-30.md#copy-geometry-20261213)

<a id="copy-binary-arrays"></a>

#### 导入带下标的数组

下面的 `samples` 数组从 0 开始编号。`labels` 的第一个元素是字符串 `"NULL"`，第二个元素是 SQL 空值。

```sql
CREATE TABLE readings (samples integer[], labels text[]);
INSERT INTO readings VALUES ('[0:2]={8,NULL,13}', '{"NULL",NULL,"a,b"}');
COPY readings TO '/tmp/readings.bin' (FORMAT binary);
CREATE TABLE restored (samples integer[], labels text[]);
COPY restored FROM '/tmp/readings.bin' (FORMAT binary);
SELECT samples[0], samples[2], labels[1], labels[2] IS NULL FROM restored;
```

结果依次是整数 `8`、整数 `13`、文本 `NULL` 和真值。交换文件时请在接收端按原列顺序建表。

二进制复制支持下列 29 种元素类型的数组，可有一至六维，也可为空数组。

| 类别 | 元素类型 |
| --- | --- |
| 整数和数值 | `smallint`、`integer`、`bigint`、`real`、`double precision`、`numeric` |
| 日期和时间 | `date`、`time`、`timetz`、`timestamp`、`timestamptz`、`interval` |
| 网络地址 | `inet`、`cidr`、`macaddr`、`macaddr8` |
| 几何 | `point`、`lseg`、`path`、`box`、`polygon`、`line`、`circle` |
| 其他 | `boolean`、`text`、`bytea`、`uuid`、`pg_lsn`、`jsonb` |

同一行中，数组和几何字段解码成文本后的长度合计也不能超过 16 MiB。数值的小数位和字节串的十六进制表示都可能让文本变长。超出限制会报 `54000` 并撤销这一批导入。普通表仍不能声明 `oid[]`。二进制复制也不接受 `char(n)[]`、`varchar(n)[]`、枚举数组或以自定义域为元素的数组。

[数组往返与恢复测试](test-report.md#copy-binary-arrays-20261213) · [查询和导入耗时](performance-report-2026-10-30.md#copy-binary-array-cost-20261213)

<a id="copy-output"></a>

### 导出时间和坐标

导出文本或 CSV 时，`timestamptz` 会按当前连接的时区显示。需要统一为 UTC 时，在导出前运行 `SET TIME ZONE 'UTC'`。文件里会保留偏移量，换时区导入同类型的列后，时间点保持不变。

```sql
CREATE TABLE places (visited_at timestamptz, location point);
INSERT INTO places VALUES ('2023-07-04 14:15:16.123+00', '(1,2)');
SET TIME ZONE 'America/New_York';
COPY places TO STDOUT (FORMAT csv, HEADER);
```

```csv
visited_at,location
2023-07-04 10:15:16.123-04,"(1,2)"
```

坐标中有逗号，CSV 会用双引号把整个坐标括起来。换成 `COPY (SELECT * FROM places) TO STDOUT (FORMAT csv, HEADER)` 会得到相同的内容。管理员也可以将 `STDOUT` 换成服务器上的绝对路径。示例改变了会话时区，执行完可用 `RESET TimeZone` 恢复默认设置。

[跨时区读回与恢复测试](test-report.md#copy-output-20261213) · [长短文本导出耗时](performance-report-2026-10-30.md#copy-output-20261213)

<a id="copy-query-file"></a>

### 把查询结果保存到服务器

管理员可以把查询放在括号里，用 `TO` 指定服务器上的绝对路径。下面的例子先筛选用户，再按编号排序，最后写出带列名的 CSV。目录需要事先存在，数据库进程需要有写入权限。

```sql
COPY (SELECT id, name FROM public.users WHERE id > 0 ORDER BY id)
    TO '/tmp/users-sorted.csv' WITH (FORMAT csv, HEADER);
```

- 默认写出制表符分隔的文本，用 `\N` 表示空值，不写列名。旧式整表导出的 CSV 默认值只适用于表。也可指定 [`FORMAT binary`](#copy-binary)。
- 可以使用查询执行器支持的只读 `SELECT` 和 `VALUES`。暂不支持修改数据或锁定结果行的查询。单行上限为 16 MiB。
- **已有文件会被覆盖，回滚事务也不会恢复文件。** 打开文件前会检查列名和格式。写入过程中出错，文件可能变空或只写入部分结果。
- 成功时客户端收到实际行数，例如 `COPY 20`。如需把结果保存在客户端，请使用 [`TO STDOUT`](#用客户端复制数据)。

[文件内容和回滚测试](test-report.md#copy-query-file-20261213) · [导出耗时](performance-report-2026-10-30.md#copy-query-file-20261213)

<a id="copy-csv-files"></a>

### 复制服务器上的 CSV 文件

管理员可以把服务器上的 CSV 文件导入普通表（默认使用 UTF-8），再按指定列顺序导出。路径由数据库进程访问。下面的输入文件首行应为 `name,id`。

```sql
COPY users (name, id) FROM '/tmp/users.csv' WITH (FORMAT csv, HEADER MATCH);
COPY users (id, name) TO '/tmp/users-out.csv' WITH (FORMAT csv, HEADER);
```

`HEADER MATCH` 核对首行的列名和顺序。`HEADER` 在导入时跳过首行，在导出时写出列名。显式指定 `FORMAT csv` 时，默认没有列名行。未加引号的空字段表示 SQL 空值，`""` 表示空字符串。字段含逗号或换行时用双引号包起来，字段内的双引号写两次。

- 只写列清单或指定 `FORMAT text` 时，默认以制表符分隔，用 `\N` 表示空值。文件和客户端都能使用[文本表头检查](#copy-text-input)。
- 为兼容旧脚本，省略列清单和所有选项的 `COPY users FROM 'data.csv'` 按逗号分隔，跳过空白行，把 `NULL` 读作空值，把 `"NULL"` 读作文字。对应的导出会写列名，重新导入前要移除首行。
- 目标文件已存在时，导出会覆盖文件。参数和列名在打开文件前检查。写入中途失败时，文件可能只有部分内容。

[文件读写测试](test-report.md#copy-csv-files-20261212) · [导出耗时](performance-report-2026-10-30.md#copy-csv-files-cost-20261212)

<a id="copy-text-input"></a>

### 导入带表头的文本文件

如果文件第一行是 `id`、制表符和 `name`，可以用下面的命令检查列名和顺序，再导入其余行。

```sql
COPY users (id, name) FROM '/tmp/users.tsv' WITH (FORMAT text, HEADER MATCH);
COPY users (id, name) FROM STDIN WITH (FORMAT text, HEADER MATCH);
```

第一条命令读取服务器文件。第二条由客户端发送数据。只想跳过第一行时写 `HEADER`。空文件在 `HEADER MATCH` 下会报错，在 `HEADER` 下返回 `COPY 0`。

文本格式默认用制表符分隔列。字段内的制表符写成 `\t`，换行写成 `\n`，反斜杠写成 `\\`。未转义的 `\N` 表示空值，`\\N` 表示文字 `\N`。一个文件内可统一使用 LF、CRLF 或 CR 换行，混用会报错。最后一条普通记录可以没有换行符。

**单独一行 `\.` 会结束文本导入**，后面的记录不会写入。要导入文字 `\.`，请写成 `\\.`。通过协议传输时仍须发送 `CopyDone`。CSV 格式的反斜杠没有这个特殊含义。

[文本导入测试](test-report.md#copy-text-input-20261212) · [导入耗时](performance-report-2026-10-30.md#copy-text-cost-20261212)

<a id="copy-encoding-20261224"></a>

### 指定 CSV 和文本的编码

如果输入文件用 Windows-1252 保存，第一行是 `id,label`，第二行是 `1,café 5 €`，可以这样导入。路径由数据库服务器访问，输出文件请用新路径。

```sql
CREATE TABLE price_tags (id int, label text);
COPY price_tags FROM '/tmp/prices.csv'
    WITH (FORMAT csv, HEADER MATCH, ENCODING 'WIN1252');
SELECT label FROM price_tags WHERE id = 1;
COPY price_tags TO '/tmp/prices-out.csv'
    WITH (FORMAT csv, HEADER, ENCODING 'WIN1252');
```

数据库内部仍用 UTF-8。`ENCODING` 只影响这条 `COPY` 的数据，适用于服务器文件、`FROM STDIN`、`TO STDOUT` 以及查询结果导出。省略时使用 UTF-8。客户端发送 SQL 时仍要用 UTF-8。二进制复制保留原格式。

支持的单字节编码有 `LATIN1` 至 `LATIN10`、`ISO_8859_5` 至 `ISO_8859_8`、`WIN1250` 至 `WIN1258`、`WIN866`、`WIN874`、`KOI8R` 和 `KOI8U`。系统需要提供对应的 iconv 转换。中文、日文和韩文文件可参考下方的编码表。指定 `SQL_ASCII` 仍会检查输入是否为合法的 UTF-8。

请根据数据来源指定编码。比如 `LATIN1` 无法表示欧元符号，导出上例会返回 `22P05`。遇到没有对应字符的输入字节时，`ON_ERROR ignore` 也不会跳过该行，整批导入会失败。CSV 每条记录转成 UTF-8 后仍受 16 MiB 上限约束。

[编码与回滚测试](test-report.md#copy-encoding-20261224) · [导入导出耗时](performance-report-2026-10-30.md#copy-encoding-20261224)

<a id="copy-gb-20261224"></a>

### 导入 GBK 文件并按 GB18030 导出

假设 `/tmp/stock.csv` 是 GBK 文件，第一行是 `id,label`，第二行是 `1,库存商品`。用以下语句导入，检查中文，再把它写到新的 GB18030 文件。

```sql
CREATE TABLE stock_labels (id int, label text);
COPY stock_labels FROM '/tmp/stock.csv'
    WITH (FORMAT csv, HEADER MATCH, ENCODING 'GBK');
SELECT label FROM stock_labels WHERE id = 1;
COPY stock_labels TO '/tmp/stock-out.csv'
    WITH (FORMAT csv, HEADER, ENCODING 'GB18030');
```

| 文件的实际编码 | `COPY` 中使用的名称 | 注意事项 |
| --- | --- | --- |
| GBK | `GBK`、`WIN936` 或 `Windows-936` | 无法表示的字符会让导出失败，例如 😀。 |
| GB18030 | `GB18030` | 支持四字节字符。为便于和 PostgreSQL 18.6 交换文件，采用 GB18030-2000 的映射。新版标准对少数字节的解释不同。 |
| GB 2312 | `EUC_CN` | `GB2312` 本身不是 PostgreSQL 接受的编码名。 |

文本格式和客户端传输也可使用这些名称。如果文件的最后一个字符只写了一半，导入会报 `22021`。字节完整但没有对应字符时会报 `22P05`。导入失败会撤销本条语句已写入的行。连接和 SQL 语句仍使用 UTF-8。

[中文文件测试](test-report.md#copy-gb-20261224) · [导入导出耗时](performance-report-2026-10-30.md#copy-gb-20261224)

<a id="copy-east-asia-20261224"></a>

### 把 Shift JIS、Big5 或韩文 CSV 文件转成 UTF-8

假设服务器上的 `/tmp/items.csv` 是 Shift JIS 文件，第一行为 `id,label`，第二行为 `1,商品表ｱ`。先按原编码读入，再导出为 UTF-8，便于在其他系统中打开。

```sql
CREATE TABLE items (id int, label text);
COPY items FROM '/tmp/items.csv'
    WITH (FORMAT csv, HEADER MATCH, ENCODING 'SJIS');
SELECT label FROM items WHERE id = 1;
COPY items TO '/tmp/items-utf8.csv'
    WITH (FORMAT csv, HEADER, ENCODING 'UTF8');
```

其他文件可替换第一条 `COPY` 里的编码名。文本文件、客户端导入和导出也支持这些名称。

| 文件编码 | `ENCODING` 可用名称 |
| --- | --- |
| 日文 Shift JIS | `SJIS`、`Shift_JIS`、`MS_Kanji`、`WIN932`、`Windows932` |
| 繁体中文 Big5 | `BIG5`、`WIN950`、`Windows950` |
| 韩文 EUC-KR | `EUC_KR`、`EUC-KR` |
| 韩文 Windows-949 | `UHC`、`WIN949`、`Windows949` |

**如需保留原始字节，请保留源文件。** 同一个字符可能有多种写法，导出时数据库会按 PostgreSQL 18.6 的规则选择其中一种。比如 Shift JIS 中 `87 54` 和 `FA 4A` 都能读成 `Ⅰ`，导出时使用 `FA 4A`。日元符号 `¥` 和上划线 `‾` 导出为 Shift JIS 后，再读入会分别得到反斜杠和 `~`。需要保留这两个符号时请导出为 UTF-8。

`Shift_JIS_2004` 是另一种编码，目前尚未支持。`WIN950` 使用 PostgreSQL 的 Big5 映射，部分 Windows 扩展字符无法直接使用。[测试结果](test-report.md#copy-east-asia-20261224) · [转换耗时](performance-report-2026-10-30.md#copy-east-asia-20261224)

<a id="copy-pages-20261224"></a>

### 批量导入时减少日志写入

在 `psql` 里可以直接执行下面的例子。服务器返回 `COPY 3`，第三行的商品代码为空值。

```sql
CREATE TABLE stock_load(id integer NOT NULL, sku text);
COPY stock_load FROM STDIN WITH (FORMAT csv);
1,A-17
2,B-35
3,
\.
SELECT * FROM stock_load ORDER BY id;
```

普通表可以把同一批中能放进一个数据页的多行一起写入，不需要新开关。程序逐行转换和检查输入，累计到 1,000 行或 65,535 字节时写一批，结束时写完剩余的行。这里的字节数按转换后的行计算。客户端分几次发送数据不影响分批。整条命令仍在同一个事务里，后续出错可以撤销已经写入的批次。

适用于常规文本、CSV 和二进制导入，也适用于可以直接比较整数范围的 `WHERE` 条件。除[单列整数主键](#copy-keys-20261224)外，含其他主键、额外索引、行触发器、转换表、默认值、生成列、外键或自定义检查等的表仍逐行写入。需要单独存储的大字段会先让前面的行写完，再单独写这一行。旧式不带选项的文件导入仍用原来的处理方式。

这项改进与 [`wal_compression`](#wal-pglz-20261224) 可以一起使用。即使关闭压缩，减少同一页反复写入日志的次数也能节省空间。[测试和限制](test-report.md#copy-pages-20261224) · [用时和日志大小](performance-report-2026-10-30.md#copy-pages-20261224)

<a id="copy-keys-20261224"></a>

### 导入带整数主键的表

下面的 `psql` 示例中，商品编号不能重复。成功后会显示 `COPY 3`，按编号查询时能看到三种商品。

```sql
CREATE TABLE goods_load(id integer PRIMARY KEY, sku text);
COPY goods_load FROM STDIN WITH (FORMAT csv);
2,B-35
1,A-17
3,C-56
\.
SELECT * FROM goods_load ORDER BY id;
```

再次导入相同内容会收到主键冲突错误 `23505`。本次新写的行会一起撤销，第一次的三行仍在。使用显式事务时，如果要在失败后继续，应在导入前建立保存点，出错后回滚到该保存点。

在默认表空间用当前格式创建的普通表，如果主键只有一列且类型为 `smallint`、`integer` 或 `bigint`，满足[按页写入的其他条件](#copy-pages-20261224)时可以使用这项优化。每一行仍要更新主键索引。每批先转换输入，再检查重复键，所以同一批里的非法整数可能先于重复键报错。不同批次、单独存储的长字段和逐行写入的表可能有不同的报错顺序。

[测试](test-report.md#copy-keys-20261224) · [耗时和日志用量](performance-report-2026-10-30.md#copy-keys-20261224)

<a id="copy-where-20261224"></a>

### 导入时筛选行

在 `psql` 中运行下面的示例。导入三行商品，只有编号 2 的库存大于零。服务器返回 `COPY 1`。

```sql
CREATE TABLE stock(id integer, units integer);
COPY stock FROM STDIN WITH (FORMAT csv, HEADER) WHERE units > 0;
id,units
1,0
2,5
3,
\.
SELECT id, units FROM stock;
```

服务器上的文件也可以用同样的条件。例如 `COPY stock FROM '/data/stock.csv' (FORMAT csv, HEADER) WHERE units > 0;`。执行者还需要相应的服务器文件权限。

数据库先转换每个字段并填入默认值，再计算条件。结果为假或空值的行不会触发行级触发器，也不计入导入行数。`WHERE` 无法挡住格式错误。例如数量为 `abc` 时，即使写了 `WHERE false`，默认也会报错。要跳过可忽略的字段转换错误，可以在选项中加 `ON_ERROR ignore`。

需要对写入列有 `INSERT` 权限，对筛选时读取的列有 `SELECT` 权限。条件中不能引用生成列、子查询、聚合函数或窗口函数。当前支持普通表。导出时要筛选，请用 `COPY (SELECT ... WHERE ...) TO STDOUT`。[测试结果](test-report.md#copy-where-20261224) · [导入耗时](performance-report-2026-10-30.md#copy-where-20261224)

<a id="copy-triggers-20261224"></a>

### 每次导入后自动记录行数

例如，仓库需要知道每批商品有多少行成功入库。可以给普通表添加一个 `AFTER INSERT` 触发器。`FOR EACH STATEMENT` 让它在整批导入结束后执行一次，`accepted` 是本次实际插入的行。

```sql
CREATE TABLE shipment(id int, units int);
CREATE TABLE import_log(loaded int);

CREATE FUNCTION record_import() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    INSERT INTO import_log SELECT count(*)::int FROM accepted;
    RETURN NULL;
END $$;

CREATE TRIGGER log_shipment AFTER INSERT ON shipment
REFERENCING NEW TABLE AS accepted
FOR EACH STATEMENT EXECUTE FUNCTION record_import();
```

在 `psql` 中粘贴以下内容，最后用单独一行 `\.` 结束输入。

```text
COPY shipment FROM STDIN (FORMAT csv);
1,20
2,30
\.
```

运行 `SELECT loaded FROM import_log;` 会看到一条记录，值为 `2`。空批次记为 `0`。触发器跳过的行和 `ON_ERROR ignore` 忽略的转换错误都不计入。导入失败时，这次写入的商品和日志会一起撤销。

服务器文件导入也会触发这条规则。直接用 `INSERT` 写入该表时，同样会记一条日志。[测试结果](test-report.md#copy-triggers-20261224)

<a id="copy-batch"></a>

### 用客户端复制数据

`COPY ... FROM STDIN` 和 `COPY ... TO STDOUT` 通过当前连接传输数据。表名可以写出所属模式。`pg_type` 有同名表时，`COPY` 按 `search_path` 选择系统、用户或当前连接的临时表。在只读事务中，导入只能写到实际选中的临时表。

```sql
COPY public.users (id, name) FROM STDIN;
COPY pg_catalog.pg_type (oid, typname) TO STDOUT;
```

用 `COPY ... TO STDOUT` 导出文本、CSV 或二进制时，服务器会把多条短消息放在 8 KiB 缓冲区里一起发送。每行仍是单独一条 `CopyData` 消息，超过缓冲区大小的消息会单独发送。客户端按协议长度读消息即可，一次读取可能得到多行或一行的一部分。

导出过程中如果有一行计算失败，客户端可能已经收到了前面的行。需要完整文件时，请在导出命令成功后再使用文件。[错误处理测试](test-report.md#copy-send-20261224) · [实测耗时](performance-report-2026-10-30.md#copy-send-20261224)

一次导入可以分多条网络消息发送。即使最后一行主键重复，也会撤销这次导入的全部记录。在显式事务中，可以先执行 `SAVEPOINT before_load`，导入出错后执行 `ROLLBACK TO SAVEPOINT before_load`，保留保存点之前的修改。

客户端和服务器文件复制成功后，客户端会收到实际行数，例如 `COPY 320`。导入时，筛选条件或触发器跳过的行不计入这个数字。导出时，列名行不计入结果。[回滚与重启测试](test-report.md#copy-batch-20261212) · [导入耗时](performance-report-2026-10-30.md#copy-batch-cost-20261212)

导出系统 `pg_type` 时需要列出受支持的列。函数引用列、整张系统表导出以及系统表导入仍不支持。服务器文件复制遵循同一选表顺序，系统表文件复制会在打开文件前报错。[验证范围](test-report.md#copy-relation-selection-20261122)

需要筛选、排序或计算列时，可以把查询放在括号内，将结果按文本发给客户端。

```sql
COPY (SELECT id, name FROM public.users WHERE id > 0 ORDER BY id) TO STDOUT;
```

可以用 `WITH (DELIMITER '|', NULL 'NUL')` 自定义字段分隔符和空值标记。默认用制表符分隔字段，用 `\N` 表示 SQL 空值。查询没有结果时仍会返回列数，结束时报告 `COPY 0`。[查询导出测试](test-report.md#copy-query-stdout-20261122)

给整张表或查询结果加上 `WITH (FORMAT csv, HEADER)`，客户端就会收到带列名的 CSV。

```sql
COPY (SELECT id, name FROM public.users WHERE id > 0 ORDER BY id)
    TO STDOUT WITH (FORMAT csv, HEADER);
```

CSV 默认用逗号分隔字段。SQL 空值写成空字段，空字符串写成 `""`。包含逗号、引号或换行的字段会加引号。可用 `DELIMITER`、`NULL`、`QUOTE` 和 `ESCAPE` 调整格式，`FORCE_QUOTE (name)` 可给 `name` 列的非空值加引号。`HEADER` 生成的列名行不计入 `COPY` 返回的行数，也可以用于默认文本格式。[CSV 导出测试](test-report.md#copy-csv-out-20261122)

客户端可以把 CSV 导入普通表。默认使用 UTF-8，也可以[指定数据编码](#copy-encoding-20261224)。`HEADER MATCH` 会核对首行的列名和顺序，`HEADER` 则跳过首行。

```sql
COPY public.users (id, name) FROM STDIN WITH (FORMAT csv, HEADER MATCH);
```

字段里的换行需要放在引号内。默认把未加引号的空字段读成 SQL 空值，把 `""` 读成空字符串。可以用 `NULL` 更改标记，用 `FORCE_NULL (name)` 将加引号的标记也读成空值，或用 `FORCE_NOT_NULL (name)` 保留未加引号的标记。格式或数据出错时，整次导入会撤销。[CSV 导入测试](test-report.md#copy-csv-in-20261122)

CSV 或文本导入可以用 `DEFAULT` 指定默认值标记。例如，若 `name` 列已定义默认值，下面的命令会用它替换 CSV 中未加引号的 `USE_DEFAULT`。加引号的 `"USE_DEFAULT"` 仍是普通文本。文本格式按输入字段的原始字节比较标记，再处理反斜杠转义。标记落在没有默认值的列时会报错。[默认值导入测试](test-report.md#copy-default-marker-20261122)

```sql
COPY public.users (id, name) FROM STDIN WITH (FORMAT csv, DEFAULT 'USE_DEFAULT');
```

如果表用身份列自动编号，文本和 CSV 导入可以直接写入已有编号，包括 `GENERATED ALWAYS AS IDENTITY` 的列。省略整列时，序列会为每行取号。在列清单里包含该列时，也可以在单个字段中使用 `DEFAULT` 标记取号。导入显式编号后，序列仍从它自己的当前位置取号。显式空值会触发身份列的非空约束。[例子和回滚测试](test-report.md#copy-identity-input-20261122)

一行里有多个默认值标记时，按导入列清单的顺序求值。在遇错停止模式下，后面的字段出错时，已取过的序列编号仍然保留，这次导入的记录会撤销。[对照测试](test-report.md#copy-default-evaluation-order-20261122)

客户端文本和 CSV 导入可以用 `ON_ERROR ignore` 跳过无法转换的行，例如整数列里写了文字。`REJECT_LIMIT` 接受正整数，超过上限时整批撤销。默认返回跳过的行数，`LOG_VERBOSITY verbose` 还会报告行号、列名和截短的原值，`LOG_VERBOSITY silent` 隐藏这些提示。字段格式错误、表约束失败和默认表达式报错时，导入会按错误处理。[测试范围](test-report.md#copy-ignore-bad-rows-20261122)

```sql
COPY public.users (id, name) FROM STDIN WITH (FORMAT csv, ON_ERROR ignore, REJECT_LIMIT 10);
```

如果列使用带约束的自定义类型（域），导入会在读取字段时检查该类型的规则。比如用 `CREATE DOMAIN positive_quantity AS INT CHECK (VALUE > 0)` 定义正整数后，输入 `-1` 的行可由 `ON_ERROR ignore` 跳过。检查表达式自身报错或默认值违反域约束时，这批导入会撤销。[自定义类型对照](test-report.md#copy-domain-input-20261122)

### 备份与恢复作业

`DUMP` 产生逻辑 SQL 文件；`RESTORE DATABASE` 只接受 `BACKUP DATABASE`
产生的物理备份，不能读取 DUMP 文件。后台作业状态持久化为
`queued/running/succeeded/failed/cancelled`，进程异常退出时遗留的 running
作业会在下次启动重新排队。维护 mutation 需要管理员权限且不能在事务块内执行；
可选 `RATE` 的单位为 KiB/s。逻辑 dump 和物理备份只在完整成功后原子发布目标，
取消不会发布半成品。

物理恢复持有数据库排他锁。目录真正替换时，`SHOW MAINTENANCE JOB`所需的
管理员目录读取可能暂时返回`55P03`（cold catalog read conflict）；这不是
任务完成或失败。客户端应在原有总期限内稍后重试，并等待实际终态。不要因
该冲突重复提交RESTORE，也不要忽略其他错误。会话参数的协议状态观察不应
因此终止服务；普通数据访问仍遵守数据库锁与事务规则。

---

## 20.1 WAL 归档与时间点恢复 (PITR)

新版 WAL 会省略确认全为零的页内空闲区间，重放时会完整还原。归档中有这种记录时，请使用支持新格式的程序执行恢复。回到旧版时使用升级前的备份和对应归档。 [格式兼容说明](compatibility-contract.md#heap-wal-page-format)

<a id="wal-pglz-20261224"></a>

### 压缩写入日志中的数据页

如果需要减少归档或传输的数据量，可以让管理员在写入前开启压缩。下面的设置只对当前连接生效。

```sql
SHOW wal_compression;
SET wal_compression = pglz;
SHOW wal_compression;
-- 在这里执行 INSERT、UPDATE、DELETE 或 COPY FROM
RESET wal_compression;
```

默认值是 `off`。`on` 和 `pglz` 效果相同。只想压缩一个事务的日志时，在 `BEGIN` 后执行 `SET LOCAL wal_compression = pglz`。管理员也可以在 `dbms.conf` 中设置 `wal_compression=pglz`。

压缩只影响随后写入的普通表数据页镜像，不会缩小已有日志或表文件。每页先省略确认全为零的空闲区，压缩后连同记录头至少再省 8 字节才采用新格式。重复文本通常更省空间，压缩和恢复都要消耗额外的 CPU 时间。[实测结果](performance-report-2026-10-30.md#wal-pglz-20261224)

**启用前请保存备份，并升级所有需要恢复这批日志的程序。** 新版可以混合读取新旧格式。如果要回到不支持压缩的旧版，先停服并保留当前数据和配置的完整副本，再分别检查两项。

- **日志与数据**　旧版不能恢复含压缩记录的日志和归档。关闭压缩不会转换已写出的记录。用启用前的备份和对应的旧格式日志恢复时，备份和日志范围外的后续写入不会保留。
- **配置文件**　新版通过 `ALTER SYSTEM` 保存配置时会写入 `wal_compression`，旧版连 `wal_compression=off` 也无法识别。恢复原配置，或从给旧版使用的 `dbms.conf` 副本中删掉这一项。只改配置不能解决日志格式不兼容的问题。

### 查看日志位置

```sql
SELECT pg_current_wal_lsn(), pg_current_wal_insert_lsn(), pg_current_wal_flush_lsn();
SELECT pg_wal_lsn_diff('1/0', '0/FFFFFFFF');  -- 返回 1
```

三个函数都返回 `pg_lsn`。前两个函数返回当前数据库已写到的位置，共用同一个写入计数。`pg_current_wal_flush_lsn()` 返回当前服务已确认保存到磁盘的位置，同一服务进程中的其他连接也能看到它。写入位置可能领先于已保存的位置。计算差值时，将后一次的日志位置放在前面，就能得到这段时间写入的字节数。[写入位置测试](test-report.md#wal-position-20261127) · [保存位置测试](test-report.md#wal-flush-position-20261127)

SQL 和 PL/pgSQL 自定义标量函数可以使用 `pg_lsn` 作为参数类型或返回类型。下面的函数接收上次记录的位置，返回到现在多写了多少字节。

```sql
CREATE FUNCTION log_bytes_since(start_lsn pg_catalog.pg_lsn)
RETURNS numeric LANGUAGE SQL STRICT AS $$
    SELECT pg_catalog.pg_wal_lsn_diff(pg_catalog.pg_current_wal_lsn(), start_lsn)
$$;
```

如果库里有同名的自定义类型，可以在声明或转换中写全名 `pg_catalog.pg_lsn`。 [函数与客户端测试](test-report.md#wal-routine-types-20261127)

### 按字节计算日志位置

```sql
SELECT '0/FFFFFFFF'::pg_lsn + 1;                 -- 1/0
SELECT '1/0'::pg_lsn - 1;                        -- 0/FFFFFFFF
SELECT '1/0'::pg_lsn - '0/FFFFFFFF'::pg_lsn;      -- 1
```

两个日志位置相减得到带正负号的字节差，类型为 `numeric`。加减指定字节数会返回一个新的 `pg_lsn`。字节数带小数时，先计算位置，再四舍五入到整字节。结果超出 `0/0` 至 `FFFFFFFF/FFFFFFFF` 时返回错误。[测试报告](test-report.md#wal-position-arithmetic-20261127)

### 在日志位置和文字之间转换

```sql
SELECT CAST('0000/f'::text AS pg_lsn);
SELECT '0000/f'::pg_lsn::text, '0000/f'::pg_lsn::char(6);
```

第一条返回 `0/F`。第二条把同一个位置转为普通文字和长度为 6 的字符值，后者在末尾补三个空格。文字也可以从 `varchar`、`char` 或 `name` 显式转换成日志位置。输入必须符合位置格式，源文字中的空格会导致报错。

直接把日志位置转换为普通数字会报告类型不匹配。想计算写了多少字节，可以用两个位置相减。 [按字节计算日志位置](#按字节计算日志位置)

### 按日志位置排序

把记录下来的位置存到 `pg_lsn` 列，就可以用 `ORDER BY` 按位置的大小排序。例如，下面的查询先显示 `0/F`，再显示 `0/10`。

```sql
CREATE TABLE saved_positions (id int PRIMARY KEY, position pg_catalog.pg_lsn);
INSERT INTO saved_positions VALUES (1, '0/10'), (2, '0/F');
SELECT id, position FROM saved_positions ORDER BY position, id;
```

想先看靠后的位置，可以写 `ORDER BY position DESC NULLS LAST, id`。调整排序方向后，没记录位置的行仍放在最后。[测试报告](test-report.md#wal-position-sort-20261127)

### 保存一组日志位置

用 `pg_lsn[]` 把多次记录的日志位置保存在一列里。下面的数组从 0 开始编号，第二个位置留空。查询返回 `0/F` 和 `NULL`。

```sql
CREATE TABLE position_batches (id int PRIMARY KEY, positions pg_lsn[]);
INSERT INTO position_batches VALUES (1, '[0:1]={0/f,NULL}');
SELECT positions[0], positions[1] FROM position_batches WHERE id = 1;
```

也可以用 `ARRAY['0/F'::pg_lsn, '0/10'::pg_lsn]` 建立一个从 1 开始编号的数组。比较两组位置时，从第一个元素开始依次比较；例如，`{0/F}` 排在 `{0/10}` 前。应用程序可以用 PostgreSQL 协议的文本或二进制格式传入整组位置。 [测试报告](test-report.md#wal-position-array-20261127)

### 用同一个值填满数组

用 `array_fill(值, 长度数组)` 生成指定大小的数组。例如，给出两行三列，就会得到六个相同的值。想从 0 开始编号，可以用第三个参数指定起始下标。

```sql
SELECT array_fill(7, ARRAY[2, 3]);             -- {{7,7,7},{7,7,7}}
SELECT array_fill('待处理'::text, ARRAY[2]);  -- {待处理,待处理}
SELECT array_fill(NULL::integer, ARRAY[2], ARRAY[0]);  -- [0:1]={NULL,NULL}
SELECT cardinality(array_fill(7, ARRAY[2, 3]));      -- 6
```

纯文字和空值要标明元素类型。长度和起始下标用整数表示。任何一个维度的长度为 0 时，结果为空数组。`cardinality` 统计所有位置，包含值为 `NULL` 的位置。 [测试报告](test-report.md#array-fill-20261127)

### 给数组里的值排序

`array_sort` 默认从小到大排，把空值放在最后。第二个参数传 `true` 可以改为从大到小，空值默认放在最前面。第三个参数指定空值的位置，`true` 放在前面，`false` 放在后面。

```sql
SELECT array_sort(ARRAY[3, NULL, 1, 2]);              -- {1,2,3,NULL}
SELECT array_sort(ARRAY[3, NULL, 1, 2], true, false); -- {3,2,1,NULL}
SELECT array_sort(ARRAY[[3, 1], [2, 4]]);            -- {{2,4},{3,1}}
```

多维数组会整组移动第一层的子数组，每组里面的顺序和原来的起始下标都保留。可以排序的类型包括整数、小数、文字、日期和日志位置。 [测试报告](test-report.md#array-sort-20261127)

### 给一组区间排序

数组里的每个值也可以是一段数值范围或时间范围。`array_sort` 先比较区间的起点，再比较终点。默认升序时，空区间排最前面，`NULL` 元素排最后面。

```sql
SELECT array_sort(ARRAY['[10,12)'::int4range, '[2,6)'::int4range, 'empty'::int4range]);
-- {empty,"[2,6)","[10,12)"}
```

支持 `int4range`、`int8range`、`numrange`、`daterange`、`tsrange` 和 `tstzrange`。端点相同时，是否包含端点也会影响顺序。 [测试报告](test-report.md#array-range-sort-20261127)

这六种区间的数组可以直接写入已有表。例如下面的查询把 512 个区间保存在同一个值中。

```sql
CREATE TABLE event_windows (id int PRIMARY KEY, windows int4range[]);
INSERT INTO event_windows VALUES (1, array_fill('[2,6)'::int4range, ARRAY[512]));
SELECT cardinality(windows) FROM event_windows WHERE id = 1;
```

读取新版写入的大区间数组需要使用新版程序。 [测试报告](test-report.md#range-array-storage-20261127)

### 按日志位置查记录

接着使用上面的表，再存一条位置同为 `0/F` 的记录。下面两种查询都会返回编号 2 和 3。

```sql
INSERT INTO saved_positions VALUES (3, '0/f');
SELECT id FROM saved_positions WHERE position = '0/F' ORDER BY id;
SELECT id FROM saved_positions WHERE position < '0/10' ORDER BY id;
```

没有记录位置的行可以用 `WHERE position IS NULL` 查找。[测试报告](test-report.md#wal-position-filter-20261127)

### 按日志位置去重和统计

在上面的表中，编号 2 和 3 都指向同一个位置。去重查询会显示一次 `0/F`。统计查询会在该位置返回计数 2。

```sql
SELECT DISTINCT position FROM saved_positions ORDER BY position;
SELECT position, count(*) AS records FROM saved_positions
GROUP BY position ORDER BY position;
```

用 `UNION` 合并查询时，相同位置只返回一次。想保留每条记录，可以用 `UNION ALL`。[测试报告](test-report.md#wal-position-grouping-20261127)

### 保存日志位置时的输入规则

`pg_lsn` 的两个部分各包含 1 到 8 个十六进制数字，中间用 `/` 隔开。可以用小写字母或补前导零，也可以用 SQL 的 `NULL` 表示没有记录位置。

```sql
INSERT INTO saved_positions VALUES (4, '0000/f');
INSERT INTO saved_positions VALUES (5, 'bad');  -- 22P02，整条写入失败
UPDATE saved_positions SET position = '0/10' WHERE id = 4;
```

如果输入来自文本列，需要显式写 `text_column::pg_lsn`。使用 `COPY FROM STDIN` 导入时，默认有一行格式出错就撤销这次导入。需要跳过格式错误的行时，可指定 `ON_ERROR ignore`。[测试报告](test-report.md#wal-position-write-20261127)

### 配置归档

`dbms.conf` 中设置 `archive_command`（单引号值,可含空格和 `=`）:

```
# 内建安全模式: 段被原子复制到目录 (无 shell)
archive_command='dir:/var/dbms/archive'

# 外部命令形式已保留 (dir: 前缀以外的值暂不执行)
```

归档触发在 checkpoint 边界: 完整写满的段先标记 `archive_status/<seg>.ready`,
复制成功后翻转为 `.done`; 失败保留 `.ready`,后台维护循环后续重试。

普通重启会跨过日志段尾的零填充，继续读取后续记录。如果已结束的改表事务留下备份，数据库可用连续的同一条归档历史核对提交或回滚结果。需要核对的归档缺失或校验失败时，数据库会停止启动并保留事务备份。[恢复测试](test-report.md#wal-switch-terminal-recovery-20261119)

### 强制切换段 (pg_switch_wal)

小负载不会自然填满 16 MiB 段。要在关键时刻确保 WAL 已归档:

```sql
PG_SWITCH_WAL;   -- 当前段零填充关闭, 后续记录写入新段
CHECKPOINT;      -- 关闭的段此刻被归档
```

### 时间点恢复

数据库先在独立目录里合并基础备份和归档日志。归档缺失、同一日志段内容冲突或日志校验失败时，作业报告失败，当前数据仍可使用。恢复所用日志按基础备份选中的时间线读取。归档目录须独立于要替换的数据库或外部表空间，可以使用本数据库的 `.archive` 目录。[恢复测试](test-report.md#pitr-stage-archive-20261120)

```sql
-- 1. 基础备份
BACKUP DATABASE mydb TO '/backup/mydb_base';
SHOW MAINTENANCE JOB 1; -- 等待 succeeded

-- 2. (持续运行中) 事务不断写入并被归档

-- 3. 灾难发生: 恢复到过去某一时刻
RESTORE DATABASE mydb FROM '/backup/mydb_base'
    PITR '2026-08-23 12:34:56' ARCHIVE '/var/dbms/archive';

-- 4. 等待 restore job succeeded，然后重启进程：恢复重放归档 WAL
```

语义:

- 恢复目标时刻**含**该时刻: 恰在目标时刻提交的事务保留。
- 目标之后提交的事务按未提交处理,其 before-image 被恢复(等于这些写入从未发生)。
- 恢复目标是单次的: 重放成功后切换到一个未使用的新 WAL 时间线,再消费 `recovery_target`; 后续重启只恢复新时间线,不会重新提交被目标排除的旧事务。
- 提交时间戳以 v2 格式写在 WAL 提交记录里; 旧格式记录按"无限制"重放。
- 归档回填当前仍只读取时间线 1; 成功恢复后的时间线分叉已经持久化,完整的多时间线归档选择仍是差距(见 feature-gaps.md)。

---

## 21. pg_hba 访问控制

系统支持类 PostgreSQL 的 `pg_hba.conf` 访问控制：

```
# TYPE  DATABASE  USER      ADDRESS        METHOD
local   all       all                      trust
host    all       all       127.0.0.1/32    md5
host    all       all       192.168.0.0/16  scram-sha-256
hostssl all       admin     10.0.0.0/8      cert
host    all       all       0.0.0.0/0       reject
```

解析器识别 `trust`, `md5`, `scram-sha-256`, `password`, `ident`, `peer`, `cert`, `pam`, `ldap`, `radius`, `reject`。
网络运行时当前实际执行 `trust`、`password`、`scram-sha-256`、使用 SCRAM verifier 的 `md5`、以及 `reject`；其他方法 fail-closed 返回未实现错误。支持首条匹配、`hostssl`/`hostnossl`、IPv4/IPv6 CIDR、`sameuser`、`samerole`/`samegroup` 和 `+role`。

---

## 22. 复制与高可用

用 `CREATE PUBLICATION shipping FOR TABLE east.orders` 可以选择东区的订单表。省略模式名时，数据库按当前连接的搜索顺序选表。要查看这条规则正在同步哪些表和列，可以运行下面的查询。

```sql
SELECT schemaname, tablename, attnames
FROM pg_catalog.pg_publication_tables
WHERE pubname = 'shipping'
ORDER BY schemaname, tablename;
```

<a id="publication-inherited-orders"></a>
### 把订单表和地区子表一起加入同步名单

如果各地区的订单表用 `INHERITS (orders)` 继承总表，写父表名会把当时已有的子表和更下层的表一起加入。只想同步总表时，可以写 `ONLY orders`。新建地区子表后，要把它加入已有名单，可以单独执行下面的第二条命令。

```sql
CREATE PUBLICATION order_feed FOR TABLE orders;
ALTER PUBLICATION order_feed ADD TABLE ONLY north_orders;
```

这个例子里，`north_orders` 是在第一条命令执行后才建的子表。两张地区表共同拥有的子表只会加入一次。用 `ALTER PUBLICATION order_feed SET TABLE orders` 可以按执行当天的继承关系列出整组表，替换原有名单。[复制测试](test-report.md#publication-inherited-members-dec01)

修改名单的连接可以立即看到自己的修改。其他连接要等到提交后才看到新名单。回滚或回到保存点会撤销相应的修改。两阶段事务执行 `PREPARE TRANSACTION` 后仍使用原名单，直到有连接执行 `COMMIT PREPARED`。[双连接测试](test-report.md#publication-membership-session-visibility)

本项目可以在本机预览已提交的表改动。用发布规则选择表和操作，再用复制槽读取结果。可用的预览格式为 `dbms_test_decoding` 和 `dbms_pgoutput_preview`。跨服务器传输、订阅端自动写入和同步确认仍待实现。[复制模块说明](../src/replication/README.md) · [兼容性说明](compatibility-contract.md)

两个人同时修改同一条同步规则时，后来的修改会等待。若给当前连接设置了 `lock_timeout`，等待超时会返回 `55P03`。只读事务不能修改同步规则。撤销预备事务会保留原来的同步名单。[测试结果](test-report.md#publication-name-writers)

<a id="pause-publication"></a>
### 暂停记录一张表的改动

下面在空数据库中为订单建一条发布规则。先把要记录的操作设为空，再写入第一笔订单。第一次查看预览会得到零行。随后开启新增记录，再写入第二笔订单，预览中只会出现编号 2。最后查询订单表，两笔订单都在。

```sql
SET compatibility_mode = extended;
CREATE TABLE orders_to_copy (id integer PRIMARY KEY);
CREATE PUBLICATION order_changes FOR TABLE orders_to_copy WITH (publish = '');
CREATE REPLICATION SLOT order_preview LOGICAL dbms_test_decoding;
INSERT INTO orders_to_copy VALUES (1);
SHOW LOGICAL CHANGES FOR SLOT order_preview;
ALTER PUBLICATION order_changes SET (publish = 'insert');
INSERT INTO orders_to_copy VALUES (2);
SHOW LOGICAL CHANGES FOR SLOT order_preview;
SELECT id FROM orders_to_copy ORDER BY id;
```

暂停要写两个单引号 `''`。写成两个双引号 `""` 会收到语法错误，原规则继续生效。可以选择 `insert`（新增）、`update`（修改）、`delete`（删除）和 `truncate`（清空整张表）。例如，`publish = 'insert, update'` 记录新增和修改。多条规则匹配同一张表时，任何一条启用了某项操作，预览里就会出现它。发布规则保存在磁盘上，供预览的改动记录保存在内存中。[暂停、恢复与重启测试](test-report.md#publication-action-checks)

---

## 23. 大对象

```sql
-- 大对象通过 LargeObjectManager API 管理
-- 创建/读取/写入/截断/删除/导入/导出
-- 存储在 {db}/.lobjects/ 目录中
```

---

## 24. 多进程管理

`ProcessManager` 当前提供后端信息的登记、列举和关闭标记接口。`spawnBackend()`
只添加内存记录，`pid` 为内部编号，不会创建操作系统进程或线程。其类别枚举包括：

```cpp
// BackendType: ClientBackend, WalWriter, BgWriter, Checkpointer,
//             AutoVacuumLauncher/Worker, ReplicationSender, Archiver,
//             StatsCollector, LogicalLauncher/Worker
```

枚举存在不代表已有对应的独立进程运行时。网络服务当前在一个服务端进程中为每个
客户端创建工作线程；存储引擎另行启动后台维护线程。这些线程不是由 `ProcessManager`
派生的 PostgreSQL 式多进程后端池。部署形态见[打包与部署说明](PACKAGING.md#服务端部署形态)。

---

## 25. GUC 参数配置

### 查询当前设置

`pg_catalog.pg_settings` 提供设置名称 `name`、当前值 `setting` 和单位 `unit`。这三列都可以用于筛选、表达式、排序及与其他表连接。设置值以文本返回，需要按数值比较时可显式转换类型。

```sql
SELECT name, setting::integer AS milliseconds
FROM pg_catalog.pg_settings
WHERE name IN ('statement_timeout', 'lock_timeout')
ORDER BY milliseconds;
```

查询读取当前连接的有效设置，包括事务内临时生效的 `SET LOCAL`。仍有部分 PostgreSQL 字段和查询方式待支持，例如 `category`、`SELECT *` 和带 `GROUP BY` 的聚合。[兼容范围](compatibility-contract.md#pg-settings-expressions-contract)

### 修改设置

```sql
-- 当前连接参数
SET timezone = 'Asia/Shanghai';
SET statement_timeout = 30000;
SET lock_timeout = 1000;
SET deadlock_timeout = 1000;

-- 重置
RESET search_path;
RESET ALL;

-- 查询当前实现支持的 pg_settings 列（完整视图仍未实现）
SELECT name, setting, unit FROM pg_settings;

-- 配置文件位于显式 data directory 的 dbms.conf；修改后由管理员请求重新加载
SELECT pg_reload_conf();

-- 事务隔离级别
SET TRANSACTION ISOLATION LEVEL READ COMMITTED;
SET TRANSACTION ISOLATION LEVEL REPEATABLE READ;
SET TRANSACTION ISOLATION LEVEL SERIALIZABLE;

-- ALTER SYSTEM 只持久化，不立即改当前进程或会话
ALTER SYSTEM SET work_mem = 65536;
SELECT pg_reload_conf();                 -- 应用可 reload 参数
ALTER SYSTEM SET max_connections = 128; -- 启动参数，重启后生效
-- 当前版本只支持 ALTER SYSTEM SET；如需恢复默认值请删除/修改 dbms.conf

-- extended 模式中的 SET GLOBAL 是 ALTER SYSTEM SET 的持久化别名；
-- 同样需要 reload 或重启，且不能在事务中执行
SET compatibility_mode = extended;
SET GLOBAL AUTO_VACUUM = ON;
SET GLOBAL AUTO_VACUUM_THRESHOLD = 1000;
SHOW VARIABLES;                          -- 仅 extended 模式提供

-- 兼容模式（DIV 框架；会话开始处受限，事务中不可更改）
SHOW compatibility_mode;                     -- 默认 postgresql18
SET compatibility_mode = extended;           -- 显式启用项目扩展层
SET compatibility_mode = postgresql18;       -- 回到 PostgreSQL 18 语义
SHOW dbms.extensions;                        -- 审计当前会话启用的偏移
```

### 查找与系统表同名的 `pg_type`

如果当前连接有临时 `pg_type` 表，默认先查这张表，否则查系统的 `pg_catalog.pg_type`。若在 `search_path` 中明确写出 `pg_temp` 或 `pg_catalog`，就按写出的位置查找。查找时遇到的第一张同名表决定可用的列和写入目标。也可以写全名直接指定一张表。

```sql
SELECT oid, typname FROM pg_catalog.pg_type WHERE oid = 23;

CREATE TABLE public.pg_type (id integer);
SET search_path = public, pg_catalog;
INSERT INTO pg_type VALUES (13);
SELECT id FROM pg_type;
RESET search_path;

DROP TABLE public.pg_type;
```

系统 `pg_type` 仍只支持已实现的列，`SELECT *` 和改写系统表会返回 `0A000`。用 `INSERT`、`UPDATE`、`DELETE` 或 `MERGE` 写入时，请确认选中的是自己的表。查询中的 `WITH` 同名结果可以作为读取来源，写入目标仍按查找顺序选取实际的表。[测试范围](test-report.md#pg-type-search-path-20261122)

### 在事务里临时调整超时

`statement_timeout` 限制一条语句的执行时间。`lock_timeout` 限制一次锁等待的时间。`deadlock_timeout` 决定等待多久后检查是否有事务互相等待，修改它需要管理员权限。数字按毫秒处理，也可写带单位的字符串，例如 `'150ms'` 或 `'2s'`。前两个参数设为 `0` 会关闭对应的超时。

开始事务或查询时，如果需要等其他连接保存表结构，也会遵守 `lock_timeout`，超过时间返回 `55P03`。[并发测试](test-report.md#begin-catalog-contention-20261122)

`SET` 在提交后继续生效，事务回滚会撤销它。`SET LOCAL` 只在当前事务里有效。`ROLLBACK TO` 恢复保存点时的设置。`RESET`、`SET ... DEFAULT`、`RESET ALL` 和 `DISCARD ALL` 可以恢复连接的默认值。连接通过 `options` 指定的值优先于服务器默认值。重新加载服务器配置后，继承服务器默认值的连接会在接收后续请求时采用新值。

```sql
SET lock_timeout = '2s';
BEGIN;
SET LOCAL lock_timeout = '150ms';
SAVEPOINT before_change;
SET lock_timeout = '5s';
ROLLBACK TO before_change;
SHOW lock_timeout;                       -- 150ms
COMMIT;
SHOW lock_timeout;                       -- 2s
```

### 在 SQL 表达式里读取和修改设置

使用 `current_setting()` 读取 `work_mem`、`lock_timeout`、`statement_timeout` 或 `deadlock_timeout`。结果以文本显示，例如 `150ms` 或 `0`。第二个参数为 `true` 时，查找不到的名称返回 SQL `NULL`。使用 `set_config()` 修改同一组设置，传入 `NULL` 代表恢复默认值。第三个参数为 `true` 时，这次修改只在当前事务中有效。单独执行时，它会在语句结束后恢复。与普通 `SET` 一样，持久到连接的修改也会随失败的事务撤销。

```sql
SELECT current_setting('lock_timeout');
BEGIN;
SELECT set_config('lock_timeout', '150ms', true);
SELECT current_setting('lock_timeout');  -- 150ms
COMMIT;
SELECT set_config('work_mem', NULL, false);
```

两个函数可以带 `pg_catalog` 限定，也可以使用查询参数。更改 `deadlock_timeout` 需要管理员权限。[测试范围](test-report.md#session-setting-functions-20261122)

单独查询一个带 `pg_catalog` 限定的设置函数时，可以直接处理连接设置。这条路径支持文本、布尔值、空值和相应的绑定参数。另一连接正在修改表结构时，这类查询也可完成。设置会按事务提交或撤销。包含表数据或复合表达式的查询经常规路径分析和加锁。[并发与耗时测试](test-report.md#session-setting-path-20261122)

### 配置值与实际运行资源的边界

参数能写入配置或出现在 `pg_settings` 中，并不表示已实现 PostgreSQL 的同名调度或资源语义。
当前两项需特别区分：

| 项目 | 当前实现 |
| --- | --- |
| `buffer_pool_frames` | 配置默认 16，可保存、加载，并显示为 `pg_settings.shared_buffers`（单位 `8kB`）；reload 保留启动值。当前没有传给堆/索引池，不代表实际池容量。实际容量由第 17b 节的两个环境变量决定。 |
| `checkpoint_interval` | 默认 30，合法范围 1..1000000；控制交互式 CLI 主循环的语句计数阈值，达到阈值后尝试 checkpoint。网络查询不走该计数器。存储引擎后台 checkpoint 的默认检查间隔另为 300000 毫秒（5 分钟），此配置未接入该间隔。 |

`pg_settings.checkpoint_timeout` 当前将 `checkpoint_interval` 显示为单位 `s`；这是尚未修正的映射/单位问题，
不能据此推断后台 checkpoint 每 30 秒执行。后台检查也可能因事务或维护状态跳过，5 分钟不是完成期限。
修改配置后，可 reload 的字段需管理员执行 `SELECT pg_reload_conf()`；启动字段须重启。
`ALTER SYSTEM SET` 和 extended 模式的 `SET GLOBAL` 都只负责持久化。

### 25.1 兼容模式与能力门控（0A000）

默认 `postgresql18` 模式下，以下命令**没有真实运行时**，一律返回
`feature_not_supported`（SQLSTATE `0A000`），不再写入兼容对象记录后假报成功：

- `CREATE/ALTER/DROP EXTENSION、OPERATOR [CLASS/FAMILY]、RULE、LANGUAGE、
  AGGREGATE、TRANSFORM、ASSERTION、ACCESS METHOD、EVENT TRIGGER、
  SERVER、FOREIGN DATA WRAPPER、FOREIGN TABLE、USER MAPPING、
  SUBSCRIPTION、TEXT SEARCH CONFIGURATION/DICTIONARY/PARSER/TEMPLATE`
- `IMPORT FOREIGN SCHEMA`（无 FDW 运行时）
- `LOAD 'library'`（无动态加载运行时）

其中 `ASSERTION` 在两种模式下都返回 `0A000`（PostgreSQL 18 本身也未实现
SQL assertion）。显式 `SET compatibility_mode = extended` 只启用已有真实运行时的
项目 SQL 扩展；上述没有运行时的对象命令仍返回 `0A000`。旧的兼容对象记录层及其
SHOW 入口已经删除。该模式是会话级设置，进入事务后不可切换。

普通SET按完整参数名分派，不从值内容识别模式。例如
`SET application_name TO 'compatibility_mode=extended'`只设置应用名称；
`SET search_path TO compatibility_mode`只设置schema查找路径。
`compatibility_mode_extra`及`compatibility_mode.extra`都不是模式参数。
TO值中的等号仍是数据。这里不承诺完整GUC语法/参数域或事务级LOCAL，
模式值示例沿用已支持的不带引号写法；有限修复见[R141](issue-review-r141-set-parameter-identity.md)。

同一批门控的项目语法（`postgresql18` 模式下的行为）：

- `USE [DATABASE]`（DIV-01）→ 默认模式返回 `42601` 并提示重连；extended
  模式仅在无事务、临时表、LISTEN、cursor/portal 时允许切换。目标不存在返回
  `3D000` 且保持原数据库；成功后清理 prepared statement、`currval` 和项目会话变量，
  并为新数据库重建锁命名空间
- `REPLACE INTO`（DIV-02）→ `42601`，提示 `INSERT ... ON CONFLICT`
- `LOAD DATA INFILE`（DIV-03）→ `42601`，提示 `COPY ... FROM`
- `SELECT ... INTO OUTFILE`（DIV-04）→ 两种模式均返回 `42601`，提示
  `COPY ... TO`；PostgreSQL 的 `SELECT ... INTO table` 建表语义保持可用
- `DESC/DESCRIBE`、`VIEW TABLE/DATABASE`、`SHOW USERS/ROLES/POOLS`（DIV-05）→
  默认模式分别返回 `42601`/`42704`，提示查询
  `information_schema`/`pg_catalog`/`pg_roles`；extended 模式将它们作为只读
  catalog 视图返回 typed rows 和 SQL NULL，`DESC`/`VIEW` 按表 ACL 过滤，
  `SHOW USERS/ROLES` 不暴露口令字段
- `CREATE/DROP REPLICATION SLOT` SQL 形式与 `SHOW LOGICAL/REPLICATION SLOTS`
  （DIV-09）→ 默认模式返回 `42601`，提示使用 replication protocol 或
  `pg_*_replication_slot()` 函数；extended 模式仅把真实 logical slot API 暴露为
  typed wrapper，创建、确认、删除不能在事务块内执行。没有物理复制运行时，
  `CREATE REPLICATION SLOT ... PHYSICAL` 在 extended 模式仍返回 `0A000`
- `SET GLOBAL`（DIV-11）→ `42601`，提示 `ALTER SYSTEM`
- MySQL/SQL Server 类型别名 `TINYINT`、`LONG`、`DATETIME`、`BLOB`、
  `BINARY/VARBINARY`、`NCHAR/NVARCHAR`（DIV-06）→ `42704` 类型错误，
  错误信息给出等价的 PostgreSQL 类型（`smallint`/`bigint`/`timestamp`/
  `bytea`/`char`/`varchar`）；列属性 `AUTO_INCREMENT`、`UNSIGNED` →
  `42601`，分别提示使用 identity 和 `CHECK`。只有显式 `extended` 模式
  保留这些别名与属性，CREATE/ALTER TABLE 使用相同规则
- `CREATE/DROP FULLTEXT INDEX`、`CREATE HASH INDEX`（DIV-07）→ `42601`，
  提示 `CREATE INDEX ... USING gin (to_tsvector(col))`、
  `CREATE INDEX ... USING hash` 与 `DROP INDEX`。显式 `extended` 模式下，
  快捷语法走统一的 typed index、目录命名和物理生命周期；创建后也可由
  标准 `DROP INDEX name` 删除
- `DUMP`、`BACKUP/RESTORE DATABASE`、`CLEAR PLAN CACHE` 以及
  `SHOW/CANCEL MAINTENANCE JOB`（DIV-10）→ 默认模式返回 `42601` 并提示
  PostgreSQL 的 `pg_dump`、base backup/restore 工具或 project extension；
  extended 模式只提交持久化后台作业并返回 typed job id/status，支持管理员权限、
  非事务边界、`RATE` 限速、取消、状态查询和 crash resume
- 项目连接池（DIV-12）：默认模式的 `SHOW POOLS` 返回 `42704`，
  `pool_mode`/`pool_size`/`max_client_conn` 在默认 `SHOW ALL`/`pg_settings` 中隐藏，
  单独 `SHOW` 返回 `42704`。显式 extended 模式提供只读 `SHOW POOLS`、
  池参数 `SHOW` 和 `pg_settings` 展示；池运行配置由服务器配置入口管理。
  池等待、生命周期和停机的已知问题见[审查报告](code-review-2026-10-13.md)。
- TDE（DIV-12）：`SHOW TDE STATUS` 返回 `0A000`；该专项仍按[用户暂缓范围](deferred-scope.md)处理，本轮未重新验收。
- `CREATE ASSERTION`（DIV-08）→ 两种模式都返回 `0A000`（PostgreSQL 18
  同样未实现 SQL assertion）
- 启动标识（DIV-13）：服务端 banner 标明自身版本与兼容模式，并明确
  提示“这不是 PostgreSQL server cluster”；`server_version` 参数上报
  `18.0 DBMS-C++ 0.2.0`：前导主版本供 PostgreSQL 客户端解析，后缀标识
  实际产品版本；该字段不是 PostgreSQL 18 兼容认证。所有正常启动必须用
  `-D/--data-dir` 或 `DBMS_DATA_DIR` 显式选取数据根；首次启动写入 V3
  `DBMS_CONTROL`，其中包含 control/catalog/heap format version、8 KiB block size、
  16 MiB WAL segment size、
  native byte order、feature flags、随机 system identifier 和 CRC32C。控制文件
  限定为小型普通文件并拒绝符号链接。正常启动不会自动升级旧格式：
  `--check-data-directory` 只读检查，`--upgrade-data-directory` 当前仅显式支持
  V1/V2→V3 control 升级并保留 system identifier；该操作不迁移 catalog、heap
  或索引数据。损坏或未知 control、不匹配的
  format/block size/byte order、非空无标识目录，以及含 `PG_VERSION` 的
  PostgreSQL cluster 会在全局存储对象构造前被拒绝。服务端
  无默认端口，必须显式 `--server PORT`

会话默认模式可由环境变量 `DBMS_COMPATIBILITY_MODE=extended|postgresql18`
设定（默认 `postgresql18`），CLI 与网络会话一致生效。

### 25.2 差分兼容测试（P0-16）

`tests/compat/pg_diff_runner.py` 将 `tests/compat/cases/*.sql` 中的同一组
语句分别发往 PostgreSQL 18.6 参考实例（默认读取 Docker 容器 `pgref` 的
连接信息，也可设置 `PGREF_HOST` / `PGREF_PORT` / `PGREF_PASSWORD`）和本
DBMS。两端都使用 wire protocol，比较无损行数据、NULL、列名/type OID、
SQLSTATE 和 command tag。运行器在启动本地 DBMS 前读取参考端
`server_version_num`，仅接受 `180006`；旧版本结果不能充当 18.6 验收。
当前运行器无 allowlist，任何差异都会直接报错。

参考库应使用 `en_US.utf8` 数据库排序规则，并将 `lc_monetary` 设为
`en_US.utf8`；当前项目的默认文本排序与货币符号测试按这组设置比较。
若参考库使用 `C.UTF-8`，大小写排序和 `to_char(..., 'L9999')` 会因区域
设置产生差异，不能当作内核回归。2026-09-23 使用官方 18.6 源码构建的
临时参考实例，设置 `PGREF_HOST`、`PGREF_PORT`、`PGREF_USER`、
`PGREF_DATABASE`、`PGREF_PASSWORD` 后，129 组差分为 `failed=0`。
`version()` 的产品/构建身份由本项目 E2E 单独验证，不做逐字跨产品比较。
这组用例不覆盖 273 项总清单的完整语义。

当前覆盖（129 个用例文件）：算术、字符串函数、布尔/NULL 三值逻辑
（含 `NOT NULL`→NULL 三值逻辑、`NULL::text IS NULL` 的 `::` 后缀 cast
与 postfix `IS NULL` 解析修复、`NULL = NULL IS NULL` 的比较级 IS 绑定、
bool_and/bool_or/every 表达式参数聚合以 t/f 渲染、存储 NULL 语义（物理 NULL 经由
heap null bitmap + NullRowBinding/TableScanOp 绑定：`SELECT *`、`count(v)` NULL 跳过、
`min/avg` 空值语义、`v + 1`/`v::text` NULL 传播、ORDER BY NULLS LAST/FIRST（ASC/DESC）、
DISTINCT NULL 语义、GROUP BY 空 NULL 组键（groupAggregate 逐行 NullRowBinding）全部与
PG 一致；语句起始统一 unbindNullRow 防止排序重绑定跨语句泄漏）、pg_views 目录视图
（schemaname/viewname/viewowner/definition，会话库视图、限定与非限定名一致，definition 内部空白以下划线渲染——表格 wire 格式的已知限制）、concat/concat_ws 跳过 NULL 参数（concat(a,NULL,b)→ab、列路径 concat_ws 注册）、
current_database()/current_schema()/pg_typeof() 会话伪函数、generate_series 选择列 SRF 展开
（升降序/步长/多列重复）、WHERE 中括号表达式
`(v > 5) IS [NOT] NULL` 的常量折叠语义、输出列命名 `?column?`/cast 列名/类型名
（`(v+1)::text`→text、`v::text`→v、`CAST(2 AS int)`→int4 的 figure_colname 规则，
且差分运行器现已逐语句比较 RowDescription 输出列名：函数名列（to_char/round/
trim→btrim/ltrim）、CASE→case、AT TIME ZONE→timezone、OVERLAPS→overlaps、负数字面量
与字符串字面量→?column?、JOIN `SELECT *` 的无限定列名等全部对齐））、
整数/numeric 除法（含 PG `select_div_scale` 的 16/20 位小数规则）、
CASE 表达式、聚合（sum/count/avg/min/max、GROUP BY、FILTER 子句、
聚合间算术 `count(*) - count(v)`/`sum(v)/count(*)`/`avg(v)*2` 单行求值）、
显式/隐式类型转换（CAST(x AS t) 前缀语法、`::` 后缀语法、舍入与
布尔规则）、有状态 DDL/DML 往返、JOIN（inner/left/right/cross 及
join 上的纯聚合）、子查询（WHERE 标量子查询、IN/NOT IN、HAVING、
无 FROM 投影中的标量子查询、相关 EXISTS/NOT EXISTS —— 单等值
相关条件经半连接（SemiJoinOp）下推执行、相关标量聚合
子查询 v > (SELECT min(v) ... WHERE g = s.g) —— 按相关值分组
一次性物化内表聚合，再逐行比较）、错误面（除零 22012、非法整型输入
22P02、缺失表/函数）、窗口函数（row_number/rank/dense_rank/lag/lead/first_value/
last_value/sum/avg/min/max/count、PARTITION BY 与 ORDER BY 组合、
命名窗口 WINDOW 子句、ntile/lag(v,n) 带偏移量、ROWS/RANGE/
GROUPS 帧含无 ORDER BY 的 PARTITION 帧、EXCLUDE CURRENT ROW/
GROUP/TIES 排除子句、表头别名或裸函数名、avg 的 PG
select_div_scale 精确数值语义）、ROLLUP 分组集（含关键字后带
空格的 ROLLUP (g) 写法与总计行的 NULL 键）、CUBE 多列与 GROUPING SETS
（空键单元格在结果行中保持其位置，排序时空键居末）、NULL 排序（ASC 时
NULLS LAST、DESC 时 NULLS FIRST，PG 默认语义）与 NULL 单元格
的协议空值显示、投影列序（SELECT 列表顺序而非表定义顺序，
含别名投影，重复列（SELECT a, b, a）按列表重复输出）、聚合输出上的 ORDER BY（按别名、聚合表达式或
分组列排序，含 DESC 与 NULL 语义）、INTERSECT/EXCEPT/UNION 集合运算
（尾部 ORDER BY/LIMIT 作用于整个集合结果，含 UNION ALL）、CAST 列头
按目标类型命名（float8/text/bpchar 等）与一元正负号投影
（SELECT -v，头为 ?column?），数值转整数按 PG 四舍五入，裸小数
字面量按 NUMERIC 精确运算、除法精确性判定与 select_div_scale 的
20 位宽结果规则（1.5/1、2.2/2 与 PG 逐位一致）、GROUP BY 选择
列表中的相关标量子查询（按分组值相关求值，列头取子查询自身的
输出列名）、EXISTS/NOT EXISTS 的多列相关（复合键半连接/反连
接，含相关列与内表同名的歧义消解）、混合等值/范围相关谓词的
EXISTS/NOT EXISTS 逐行求值、GROUP BY 选择列表中
"sum(id) + (select ...)" 聚合与相关标量子查询的算术组合
（逐组求值聚合与子查询后按 Numeric 精确运算，列头 ?column?）、SELECT 列表中普通列与算术表达式混合
（修复公共列序重排误删表达式列：重排仅在纯普通列查询执行）、字符串连接 ||（列/字面量/内联 ::text 转换/函数调用操作数，顶层切分保留嵌套括号）、函数调用与算术组合（coalesce(a,b)+1 等，顶层运算符切分、NULL 传播、数值字面量与一元符号处理、全 NULL 行经协议保留）、日期函数（EXTRACT year/month/day/dow/doy 的 FROM 参数形式与 NULL、日期 ± 整数天返回日期、日期 − 日期返回天数、DATE '...' 类型字面量）、区间运算与 age（date ± interval 'N day/week/month/year' 返回时间戳、age(t, s) 按 PG 格式 "N years M mons K days" 借位渲染、类型字面量参数）、LIKE/ILIKE 谓词（LIKE 区分大小写、ILIKE 折叠大小写、NOT 变体、下划线通配符）、LIKE ESCAPE 子句（normalize 阶段将 esc+X 编码为 0x01+字面量，匹配器解编码）、负整数（parseInt 支持符号、定长整数解码符号扩展、% 与 int/int 截断除法向零取整）、numeric 标度渲染（+− 取最大标度、* 标度相加、/ 精确十进制长除法 16 位小数、整数无小数点）、round/trunc（round 负数位、trunc(x)/trunc(x,n) 向零截断含负 n 位）、div(x,y) 整数商向零截断（mod 已对齐）、gcd/lcm（绝对值运算、lcm=|ab|/gcd）、width_bucket（trunc((op-lb)*cnt/(ub-lb))+1，越界 0/cnt+1）、类型化 numeric 转换（v::numeric(4,2) 重写为 cast、十进制半进位、按标度渲染）、left/right/repeat（负 n 分别去尾/去头、n=0 空串）、btrim/ltrim/rtrim（trim 字符集合、单参 btrim 去空白；lpad/rpad 已对齐）、strpos（1 基找不到 0）与 overlay（placing/from/for 语法重写为位置参数）、translate（from→to 逐字符映射，to 较短删除、to 较长忽略多余；字面量路径原本已通，列路径补路由+处理器）、to_char 数值模式（未用 9 位渲染空格、全零整数无 0 模式渲染空、0 位补零、G 千分位逗号、D 小数点、MI/PL/SG/PR/L 符号与货币模式）、to_number（符号/数字/单小数点提取，分组与模板字符跳过；求值器与引擎双路径）、to_date（YYYY/MM/DD 模式解析双路径，字面量分隔符逐字符对齐）、to_timestamp（YYYY/MM/DD+HH24/MI/SS 模式双路径，渲染 +00 时区）、日期 to_char（Mon/Day/Dy 模式；typed literal `date '...'` 在表达式解析前解包）、组合算术中的 typed cast（`v::numeric(4,2) + 1`；`::` 修饰符在求值器中规范化、嵌套 cast AS 形式在算术操作数中拆分，+/- 结果 scale 取操作数文本 scale 的最大值）、关键字 CAST（解析器 CAST(expr AS type) 类型名循环停在 `(`，修饰符正确落入 typeMods → numeric(p,s)/varchar(n) 精确求值）、to_char MI 符号位（前缀/后缀位置感知：负数减号、正数空格、FM 抑制空格；引擎列路径新增数字模板渲染；另修复 find_first_of 多字符常量 '90' 的老 bug → 改为字符串 "90"）、to_char S 符号位（`S` 与数字相邻、在填充区内：`S9999` -42 → `  -42`；`9999S` 后缀；FM 保留符号只去空格；`SG` 前缀仍走默认分支渲染 `- 482`）、to_char TH/V/RN 模板（TH 序数后缀随模板大小写：`9999TH`→`   42ND`、`9999th`→`    1st`；V 小数点移位 `9V99` 4.2→` 420`，溢出渲染 `###`；RN 罗马数字右对齐宽 15：`RN` 42→`           XLII`；求值器与引擎列路径双实现，列路径数字模板识别扩展到 RN）、to_char EEEE 科学计数法（有效位数 = 模板 9 数；PG 风格 `4.20e-03`，负号占符号槽、正数空槽、指数至少 2 位；双路径实现）、to_char 时间戳模板扩展（HH12/MI AM、HH24:MI:SS、Dy 组合已覆盖，新增 J 儒略日：`2026-08-15` → `2461268`，公式 jd = d + (153m+2)/5 + 365y + y/4 − y/100 + y/400 + 1721119，m 为从三月起的月序）、justify_hours/justify_days/justify_interval（双路径：求值器 lambda + 引擎处理器；`25 hours`→`1 day 01:00:00`、`70 days`→`2 mons 10 days`、混合符号 `-2 mons -3 days 04:05:06`→`-2 mons -2 days -19:54:54`；顺带修复 parseIntervalText 不支持负号分量 token、负数分量用复数 `days` 的 PG 规则）、trunc 数值渲染（单参整数值输出 `3` 而非 `3.000000`；双参裁剪尾零 `trunc(3.14159,2)`→`3.14`）、make_interval（命名参数 years/months/weeks/days/hours/mins/secs — 求值器读取 FunctionCallExpr::namedArgs，此前解析器产物从未被求值；`make_interval(days=>3, hours=>2)`→`3 days 02:00:00`）、overlay 关键字语法（`overlay(s placing r from st for n)`：列路径在 main.cpp 投影层重写为位置参数；无 FROM 标量路径在求值器 lambda 内过滤空关键字参数 — 该路径中 placing/from 产生空值参数、for 被丢弃，过滤后 [s,r,st,n] 正确计算；字面量与列双路径 PG 精确一致）、trim 关键字形式（`trim(both|leading|trailing [chars] from s)`：解析器在 parsePrimaryExpr 内把 both/leading/trailing 重写为带引号的方向字面量、from 重写为逗号（通过 const_cast 别名修改调用方 token 缓冲）；overlay 的 placing/from/for 与 extract 的 from 同机制归一为位置参数；求值器 trim lambda 识别方向字执行 both/leading/trailing 三种裁剪；顺带修复此前 overlay 解析器补丁因 const tokens 无法编译被静默丢弃的问题）、杂项算子（`position(x in y)`、`x SIMILAR TO y` 已有覆盖；新增正则匹配算子 `~`、`~*`、`!~`、`!~*`：tokenizer 支持 `!~*` 三字符折叠、parseComparisonExpr 接受这四个符号、求值器以 std::regex 判定并渲染 t/f；`timestamp AT TIME ZONE 'zone'`：naive 输入按该时区读取墙钟换算为 UTC 并追加 `+00` 后缀（shift 方向取负），parseTimeZoneOffset 增加常见命名时区固定偏移表如 Asia/Tokyo=+9、America/New_York=-5）、集合与数组算子（`substring(x from n [for m])` 关键字形式已有覆盖；新增 `(a,b) OVERLAPS (c,d)`：tokenizer 后处理将行值形式重写为 `overlaps(a,b,c,d)` 函数调用（修正后向括号扫描把行闭括号误计为嵌套的缺陷），求值器实现 PG 半开区间点/区间边界规则；数组 `@>`/`<@` 沿用现有包含判定，`&&` 重叠算子补全解析层（JSON 算子级接受）与求值（元素集合相交判定）；CLI 标量与列两路选择列表切分器及 splitTopLevelComma 均跟踪方括号深度，`array[1,2,3]` 不再被逗号拆裂——期间误改 VALUES 行解析器的括号分支已回滚）、数组函数与正则类（POSIX 字符类 `[[:alpha:]]`、`w` 转义在 `~` 算子下与 PG 一致；`array || array` 现按数组语义合并外层花括号（原为文本直连渲染 `{1,2}{3,4}`）；新增 `array_dims` 渲染 `[1:n]`，`array_position`/`array_length`/`array_upper`/`array_lower`/`string_to_array`/`array_to_string`/`cardinality` 一并纳入差分覆盖与 isScalarFunc 路由）、format 与引号折叠（发现并修复求值器 `unquote()` 不折叠 SQL 双写单引号的通用缺陷：`'it''s'` 此前求值为 `it''s`，现按 SQL 标准折叠为 `it's`，连带修正 `format('%L', ...)` 的双重转义；`regexp_replace` g 标志、`format` 的 %s/%I/%L/%% 均与 PG 逐字符一致）、文本函数与 regexp_matches（`initcap`/`ascii`/`chr`/`to_hex`/`octet_length`/`bit_length`/`md5`/`split_part` 越界空串/`substr` 负起点/`reverse`/`repeat`/`concat_ws` 已有覆盖；新增 `regexp_matches(text, pattern[, flags])`：std::regex 首个匹配按捕获组渲染 `{g1,g2}` 文本数组（无组则整匹配），flags 支持 i 忽略大小写并按被匹配文本原大小写输出，差分含 `{a,b}`、icase `{B}` 两类探针）、字符串边界与多字节（新增 utf8CharCount/utf8ByteAt 辅助：`left`/`right` 支持负偏移（丢弃对应端字符）且按字符而非字节计数，`position`/`strpos` 命中位置由字节偏移换算为字符序号，`héllo` 类多字节探针与 PG 一致；`regexp_split_to_array`、`starts_with` 已有覆盖）、数值舍入语义（PG numeric 为半上舍入、float8 为半偶舍入：修复 `divideByPowerOf10` 在全部数位被丢弃时直接归零不做进位的缺陷（`round(0.5::numeric)`→0）；`isNumericTypeName` 收窄为精确十进制类型、未定型小数字面量按 `numeric` 求值，float 走双精度路径 `std::nearbyint`（`round(2.5::float8)`→2）；ceil/floor 等一元数学函数整值结果渲染为裸整数而非 `-2.000000`）、power 的 numeric 呈现（PG `power(numeric,numeric)` 语义：两参均整且结果精确时渲染裸整数（`power(2,10)`→1024），否则按 16 位小数呈现并以 long double `powl` 复刻 PG 早期 exp/ln 的第 16 位舍入有限样本（`power(2,0.5)`→1.4142135623730950、`power(2.5,2)`→6.2500000000000000，逐字符与 PG 一致）；`trunc` 保留位数、`mod`/`%` 负数取模语义已有覆盖）、exp/ln/log/sqrt 的 numeric 呈现（`exp(numeric)` 采用十进制计算并按 PostgreSQL 的标度和中间舍入方式处理；整数及浮点参数使用 float8 重载。Numeric 当前有效精度和 scale 上限均为 1000；其他高精度超越函数仍有限制，具体见测试报告）、三角/双曲/浮点函数的 float8 最短表示（新增 `float8Text`：按 15→17 位有效数字尝试并回解析校验的最短往返渲染，接入 `sin/cos/tan/asin/acos/atan/atan2/cbrt/sinh/cosh/tanh/asinh/acosh/atanh/degrees/radians/cot/pi/pow`，与 PG 的 Ryu 风格 dtoa 逐字符一致，如 `sin(1)`→0.8414709848078965、`degrees(1)`→57.29577951308232、`pi()`→3.141592653589793）、数值函数的列路径（engine）一致性（`applyScalarFunc` 对 round/ceil/floor/trunc/power/exp/ln/log/sqrt/三角等 30+ 数学函数统一委托给表达式求值器，列引用以 `cast(值 as 列类型)` 形式携带类型信息（float8 列走银行家舍入、numeric 列走半上舍入），函数实参中的裸算术（`ceil(x - 2.8)`）在 `getVal` 中按左结合折叠求值；`round(x, 负数)` 补齐向十/百位舍入（修复 `withScale` 负标度导致的越界字节输出，如 `12z9`），`trunc(numeric, n)` 文本截断且补齐到 n 位小数（`trunc(42.4, 2)`→42.40、绝不四舍五入），`power` 的 17 位有效数字显示标度（`17-整数位数`：`power(2.5,2)`→6.2500000000000000、`power(42.4382,2)`→1801.0008192400000，整数指数用 `Numeric` 精确乘幂）、DIV 差异命令的线上错误语义（DIV-01～14：`USE DATABASE`/`DESC`/`SHOW USERS`/`CLEAR PLAN CACHE`/`CREATE REPLICATION SLOT`/`BACKUP DATABASE` 等返回 0A000 feature-not-supported 并附 PG 替代指引，`SET GLOBAL`/`LOAD DATA INFILE`/`INTO OUTFILE` 返回 42601；修复线上层 `substr(6)` 只剥 `ERROR:` 前缀导致 `SQL syntax error:` 消息被截成 `ntax error` 的缺陷——现在按 `ERROR:`/`SQL syntax error:`/`SQL error:` 前缀完整剥离，线上携带与 PG 一致的裸消息）））））。运行：`python3 tests/compat/pg_diff_runner.py
[--only NAME]`（需要 docker 参考库）。

差分驱动已修复的语义：`CASE` 生成真正的 `CaseExpr`；`NULL AND/OR x`
三值逻辑；`IS [NOT] DISTINCT FROM`；一元负号保留整数类型（`-7/2 = -3`）；
`SUBSTRING(s FROM n FOR m)`/`TRIM(... FROM s)` 关键字调用语法；float8
字面量算术输出最短可回环十进制表示；`avg()` 用 numeric 精确除法（不再
丢失小数位，`avg(10.5)` 常量参数可求值）；numeric/decimal 列在聚合器中
按数值而非词法聚合；`CAST(expr AS type)` 前缀表达式解析（此前仅支持
`::`）；无 FROM 投影的 `AS` 别名只在顶层括号深度切分（`cast(1 as text)`
不再被截断）；int 转换按 PG 舍入（`3.7→4`，`-3.7→-4`，`true→1`）；
date 输出 ISO 零填充格式（`2020-01-02`）；聚合/函数投影列头按 PG 规则
命名（函数名或 `?column?`，防止多词表头撑爆协议列数）。

---

## 测试验证

完整测试套件运行方式：

```bash
./scripts/build.sh              # 编译生产二进制
./scripts/run_all_tests_fast.sh # 同一注册回归的安静输出入口
./scripts/build_tests.sh        # 自包含地构建并运行完整输出的规范测试入口
```

`build_tests.sh` 是唯一负责生产二进制、生产对象编译、测试链接、桩对象选择和 E2E 调度的测试实现；即使项目根目录没有 `dbms_main`，它也会先通过共享构建逻辑生成当前二进制。`run_all_tests_fast.sh` 只是它的安静输出外壳，成功时输出计数，失败时保留完整诊断。上述 shell 入口共享 `scripts/build_common.sh` 的编译配置；`scripts/build_one_test.sh <test_name>` 可用于单测试增量编译，编译配置变化会自动使对象缓存失效。

“完整”指该入口注册的集合：原生测试由 `tests/*_test.cpp` 枚举，真实 frontend 测试另行调用，
Python 测试取自 `build_common.sh` 的列表。目录里存在测试文件不等于已注册；当前遗漏和实际运行结果见[审查报告](code-review-2026-10-13.md)。

每个 C++ 测试都在独立的临时目录中执行，E2E 服务端还显式传入独立
`--data-dir`；测试结束后自动删除，因此 `.txnid`、WAL、catalog、日志和
`__t_*` 数据库不会跨测试共享或落入启动 CWD。
