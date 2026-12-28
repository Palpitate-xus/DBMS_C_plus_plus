# PostgreSQL 18 功能差距审计

<a id="aggregate-dispatch-20261228"></a>

## 2026-12-28 · 普通查询使用按页聚合

`531db2a2` 让符合条件的独立 `min`、`max`、`avg` 查询使用已有的按页统计方式，并补上文本平均长度查询的扫描统计。`OPT-07` 和 `OPT-10` 仍为部分实现。完整扫描节点、按内存预算转存临时文件等要求仍待验证。

273 项中 22 项完成、178 项部分实现、73 项待验证、0 项暂停。[测试](test-report.md#aggregate-dispatch-20261228) · [性能](performance-report-2026-10-30.md#aggregate-dispatch-20261228)

<a id="aggregate-read-20261228"></a>

## 2026-12-28 · 单列整数统计和长文本分块读取

`257be631` 增加单列整数聚合的直接读取方式，并让普通表按页聚合复用当前页的长文本文件和索引。`OPT-07`、`OPT-10`、`STO-04` 和 `STO-06` 仍为部分实现。尚未覆盖全部扫描节点、通用内存限制与溢写、缓冲区管理及 PostgreSQL 行外存储格式和压缩策略。

273 项中 22 项完成、178 项部分实现、73 项待验证、0 项暂停。[支持范围](compatibility-contract.md#aggregate-read-20261228) · [测试](test-report.md#aggregate-read-20261228) · [性能对照](performance-report-2026-10-30.md#aggregate-read-20261228)

<a id="text-batch-20261228"></a>

## 2026-12-28 · 文本聚合按页读取

`04d13e4c` 验证了普通表的无分组文本聚合、独立的 `FILTER` 条件和执行计划中的 `batchMode=textFields`。`OPT-07`、`OPT-10` 和 `OPT-16` 保持部分实现。其他扫描节点、通用内存限制及临时文件处理、完整执行计划选项仍待补齐。

273 项中 22 项完成、178 项部分实现、73 项待验证、0 项暂停。[支持范围](compatibility-contract.md#text-batch-20261228) · [回归测试](test-report.md#text-batch-20261228) · [耗时对照](performance-report-2026-10-30.md#text-batch-20261228)

<a id="page-filter-20261228"></a>

## 2026-12-28 · 验证顺序扫描和执行统计

`ecdb9a4e` 可以直接从页副本筛选普通表的可见记录，保留物理行号、空值和事务快照。`OPT-07` 从待验证改为部分实现。本轮验证的是顺序扫描，其他扫描节点仍需分项检查。`OPT-16` 增加读取页数和复制前排除的行数，完整的执行计划选项仍待补齐。

273 项中 22 项完成、178 项部分实现、73 项待验证、0 项暂停。下文保留各版本当时的计数。[支持范围](compatibility-contract.md#page-filter-20261228) · [回归测试](test-report.md#page-filter-20261228) · [耗时对照](performance-report-2026-10-30.md#page-filter-20261228)

<a id="boolean-filter-20261228"></a>

## 2026-12-28 · 判断跨列条件与空分支

`4ecd2f13` 将部分嵌套 `AND` 和 `OR` 条件提前到普通表扫描阶段判断。排序和聚合仅处理匹配行。`OPT-03` 仍为部分实现，复杂条件间的推导、跨表常量传播和连接简化尚未全部覆盖。

273 项中 22 项完成、177 项部分实现、74 项待验证、0 项暂停。[支持范围](compatibility-contract.md#boolean-filter-20261228) · [测试结果](test-report.md#boolean-filter-20261228) · [性能对照](performance-report-2026-10-30.md#boolean-filter-20261228)

<a id="or-text-20261228"></a>

## 2026-12-28 · 带单列排序的 OR 查询

`dbfeb059` 在普通表的受测查询中统一筛选、排序，并支持直接读取变长文本进行等值和不等值比较。`QRY-10` 和 `OPT-03` 仍为部分实现。多列或任意表达式排序、完整条件推导和连接简化尚未全部覆盖。

273 项中 22 项完成、177 项部分实现、74 项待验证、0 项暂停。[支持范围](compatibility-contract.md#or-text-20261228) · [测试结果](test-report.md#or-text-20261228) · [耗时和扫描次数](performance-report-2026-10-30.md#or-text-20261228)

<a id="heap-ranges-20261228"></a>

## 2026-12-28 · 普通表上的范围交集

`999218d9` 将同一整数列的条件合并，排除不可能命中的分支。对可识别的整数列表，执行前只解析一次。`OPT-03` 仍为部分实现，尚未覆盖完整的条件推导、跨表常量传播和连接简化。

273 项中 22 项完成、177 项部分实现、74 项待验证、0 项暂停。[支持范围](compatibility-contract.md#heap-ranges-20261228) · [测试结果](test-report.md#heap-ranges-20261228) · [性能报告](performance-report-2026-10-30.md#heap-ranges-20261228)

<a id="cast-plan-20261228"></a>

## 2026-12-28 · 转换目录和视图的执行计划

`9f493df8` 修复了查看 `pg_cast` 查询计划时误报表不存在的问题，也能查看经普通视图分组的受测查询。`CAT-03` 和 `OPT-16` 仍为部分实现。其他系统目录、视图组合、计划字段及对恒假条件的简化尚未全面验证。273 项中 22 项完成、177 项部分实现、74 项待验证、0 项暂停。

[支持范围](compatibility-contract.md#cast-plan-20261228) · [测试结果](test-report.md#cast-plan-20261228) · [性能对照](performance-report-2026-10-30.md#cast-plan-20261228)

<a id="cast-catalog-20261228"></a>

## 2026-12-28 · 内置类型转换目录

`87c9e9c5` 增加 `pg_catalog.pg_cast` 的六列和 235 条内置记录。目录查询和部分表达式求值共享转换方法。`CAT-03` 仍缺用户定义的转换和其他系统目录。`SQL-08` 仍需补齐 `CREATE CAST` 的执行、赋值与隐式转换选择。两项均保留为部分实现。

273 项中有 **22 项完成、177 项部分实现、74 项待验证、0 项暂停**。

[支持范围](compatibility-contract.md#cast-catalog-20261228) · [测试记录](test-report.md#cast-catalog-20261228) · [性能对照](performance-report-2026-10-30.md#cast-catalog-20261228)

<a id="cast-input-20261228"></a>

## 2026-12-28 · 显式转换的目标类型

`12ec7b1a` 修复了交替求值时重新按当前搜索路径解释类型的问题，同时减少多行查询中的目录访问。`SQL-08` 仍为部分实现。还需让 `CREATE CAST` 定义参与转换选择，并区分赋值、隐式和显式转换。此次没有扩大跨执行的计划缓存范围。

273 项中有 **22 项完成、177 项部分实现、74 项待验证、0 项暂停**。

[适用范围](compatibility-contract.md#cast-input-20261228) · [测试记录](test-report.md#cast-input-20261228) · [性能对照](performance-report-2026-10-30.md#cast-input-20261228)

<a id="text-order-20261227"></a>

## 2026-12-27 · 自定义排序规则与外部归并

`a9a9379c` 在普通查询中保留列对应的实际语言环境，复用排序比较器。内存和外部归并都验证了显式覆盖、升降序、空值、尾空格和分页。`QRY-10` 保持部分实现，任意表达式、用户定义的排序运算符及其他提供者仍需独立核对。

273 项中有 **22 项完成、177 项部分实现、74 项待验证、0 项暂停**。

[适用范围](compatibility-contract.md#text-order-20261227) · [测试记录](test-report.md#text-order-20261227) · [性能对照](performance-report-2026-10-30.md#text-order-20261227)

<a id="sort-slots-20261227"></a>

## 2026-12-27 · 多列排序的内存使用

`bad4665c` 避免把相同的排序键和输出值存两遍，已验证内存排序、临时文件归并、分页和读写错误。`OPT-10` 仍是部分实现。哈希、聚合、窗口和连接的内存上限需要分别验证。

273 项中有 **22 项完成、177 项部分实现、74 项待验证、0 项暂停**。

[功能范围](compatibility-contract.md#sort-slots-20261227) · [测试记录](test-report.md#sort-slots-20261227) · [性能对照](performance-report-2026-10-30.md#sort-slots-20261227)

<a id="datum-sort-20261227"></a>

## 2026-12-27 · 按单个结果值排序

`e50ad574` 减少了相同的排序键和结果列占用的空间。`OPT-10` 保持部分实现，内存排序、临时文件归并和读写失败已验证。哈希、聚合、窗口和连接仍需各自核对预算。大范围查询仍需读取表页，`OPT-08` 保持待验证。

273 项中有 **22 项完成、177 项部分实现、74 项待验证、0 项暂停**。

[功能范围](compatibility-contract.md#datum-sort-20261227) · [测试记录](test-report.md#datum-sort-20261227) · [性能对照](performance-report-2026-10-30.md#datum-sort-20261227)

<a id="forward-rows-20261227"></a>

## 2026-12-27 · 逐行读取和连接输入的复用

`3eb12871` 让部分单表排序可以省去原始输入行。`OPT-10` 仍为部分实现，哈希、聚合、窗口和连接的内存管理仍有缺口。

`OPT-11` 从待验证调整为部分实现。内连接、左连接和右连接均已核对重复值、空值和实际扫描次数，证实 `Materialize` 允许重复读取内表。仍需验证更完整的重扫语义、超出内存后的处理，以及清单中的其他执行节点。

273 项中有 **22 项完成、177 项部分实现、74 项待验证、0 项暂停**。下文各版本保留当时的计数。

[适用范围](compatibility-contract.md#forward-rows-20261227) · [测试结果](test-report.md#forward-rows-20261227) · [耗时对比](performance-report-2026-10-30.md#forward-rows-20261227)

<a id="ordered-batches-20261227"></a>

## 2026-12-27 · 已排序的数据和临时文件

`4261c205` 为 `OPT-10` 增加了按批检查顺序和合并相邻有序段的能力。测试覆盖有序、逆序、中途乱序和跨批重复值。排序仍可能需要临时文件。哈希、聚合、窗口和连接的内存预算、数据倾斜处理仍需分别验证，`OPT-10` 保持部分实现。

273 项中有 **22 项完成、176 项部分实现、75 项待验证、0 项暂停**。

[适用范围](compatibility-contract.md#ordered-batches-20261227) · [测试结果](test-report.md#ordered-batches-20261227) · [耗时对比](performance-report-2026-10-30.md#ordered-batches-20261227)

<a id="plain-key-ranges-20261227"></a>

## 2026-12-27 · 整数主键的范围查询

`7f9778af` 让普通查询和执行计划都能为简单的主键上下界选择范围扫描。上轮用一万行表复现的查询只需读取十条索引记录和十行表数据。这些查询的估算行数也会考虑主键范围和列统计。`IDX-03`、`OPT-01` 和 `OPT-05` 仍为部分实现。执行器仍按涉及的数据页和可用内存判断能否使用索引，索引并发行为、选择率估算和多种候选计划的成本比较仍有差距。

273 项中有 **22 项完成、176 项部分实现、75 项待验证、0 项暂停**。

[适用范围](compatibility-contract.md#plain-key-ranges-20261227) · [测试结果](test-report.md#plain-key-ranges-20261227) · [耗时对比](performance-report-2026-10-30.md#plain-key-ranges-20261227)

<a id="catalog-reuse-20261227"></a>

## 2026-12-27 · 系统目录复用

`78ce3c49` 减少了重复解析表、列和类型定义的开销，也减少了内置类型没有变化时的重复序列化。验证了目录变更、回滚和异常重启。`CAT-01` 和 `CAT-07` 仍为部分实现。系统目录仍使用独立文件，尚未覆盖所有目录与数据文件的原子提交和恢复场景。

273 项中有 **22 项完成、176 项部分实现、75 项待验证、0 项暂停**。

[验证范围](test-report.md#catalog-reuse-20261227) · [实现说明](postgresql-comparison.md#catalog-reuse-20261227) · [性能变化](performance-report-2026-10-30.md#catalog-reuse-20261227)

<a id="role-batches-20261227"></a>

## 2026-12-27 · 批量分配和撤销角色

`70d8d243` 修复了批量分配角色时返回 `XX000`、回滚后仍保留新角色的问题。已经核对发给多人的管理资格、不同授予人的独立授权、循环授权、级联撤销、保存点和意外重启。另修复了维护进度视图的间接继承判断，以及持有行锁的连接升级数据库锁时可能一直等待的问题。`SEC-05`、`P0-13`、`TXN-07` 仍为部分实现。剩余工作包括每条成员关系的 `INHERIT` 和 `SET` 选项、在其他数据库的显式事务中变更角色、完整的授权依赖及对象所有权清理。

273 项中有 **22 项完成、176 项部分实现、75 项待验证、0 项暂停**。下文保留各版本当时的计数。

[使用方法](MANUAL.md#role-batches-20261227) · [测试结果](test-report.md#role-batches-20261227) · [性能变化](performance-report-2026-10-30.md#role-batches-20261227)

<a id="role-access-20261227"></a>

## 2026-12-27 · 间接继承与权限检查

`05c38498` 验证普通角色的间接继承、中间角色的 `NOINHERIT`、单独授予的另一条继承路径及跨连接撤销。`SEC-05` 从待验证调整为部分实现。按每条成员关系保存选项、一次分配或撤销多个成员、完整授权依赖和所有者变更仍需补齐。`SEC-06` 与 `P0-13` 仍为部分实现。

273 项中有 **22 项完成、176 项部分实现、75 项待验证、0 项暂停**。下文保留各版本当时的计数。

[权限限制](compatibility-contract.md#role-access-20261227) · [正确性与恢复测试](test-report.md#role-access-20261227) · [耗时对照](performance-report-2026-10-30.md#role-access-20261227)

<a id="mixed-grants-20261226"></a>

## 2026-12-26 · 普通表的授权与回滚

`c4f6a455` 和补充测试 `be4eb739` 通过了普通表混合授权、列访问、按列级联撤销和角色回滚测试。`SEC-06` 与 `P0-13` 从待验证调整为部分实现。前者还缺多种对象的授权规则，后者仍需逐一核对函数、视图、触发器等执行环境的身份与访问权限。

273 项中有 **22 项完成、175 项部分实现、76 项待验证、0 项暂停**。下文保留各版本当时的计数。

[适用范围](compatibility-contract.md#mixed-grants-20261226) · [协议与恢复测试](test-report.md#mixed-grants-20261226) · [性能对照](performance-report-2026-10-30.md#mixed-grants-20261226)

<a id="scope-resumed-20261226"></a>

## 2026-12-26 · 恢复全部待办事项

按用户要求，先修复全量测试发现的问题，再继续性能优化和功能开发。[此前暂停的工作](deferred-scope.md)全部恢复。统一权限检查（`P0-13`）、透明数据加密（`STO-08`）和安全相关的 13 项（`SEC-01` 至 `SEC-13`）在[进度表](gap-progress.json)中改为待验证。其余 258 项状态不变。

本次调整后，273 项中有 **22 项完成、173 项部分实现、78 项待验证、0 项暂停**。没有新增完成项。下文历次记录中的暂停范围和计数按当时的情况保留。

<a id="xact-tail-20261226"></a>

## 2026-12-26 · 读入事务状态和保存并发修改

`b6155dae` 减少了读取事务状态文件时的空白数据。已验证跳过尾部后仍能看到其他进程写在远处的状态，回到文件开头失败不会覆盖已有文件。`TXN-03` 和 `WAL-07` 仍为部分实现，完整可见性规则和跨文件系统的断电恢复仍需验证。273 项中 22 项完成、173 项部分实现、78 项待验证、0 项暂停。

[并发与恢复](test-report.md#xact-tail-20261226) · [实现比较](postgresql-comparison.md#xact-tail-20261226) · [性能报告](performance-report-2026-10-30.md#xact-tail-20261226)

<a id="write-errors-20261226"></a>

## 2026-12-26 · 更新、导入和提交时的错误信息

`3082394b` 在普通表的 `UPDATE`、`ON CONFLICT DO UPDATE`、`COPY FROM STDIN` 和延迟唯一检查中返回冲突的对象信息。受测的 48 组权限与角色切换结果与 PostgreSQL 18.6 一致。`PROTO-08`、`DML-06` 和 `CONS-01` 保持部分实现。尚需核对更多数据类型、分区表、其他错误及上下文字段。

本次还确认两处独立差异。`FUNC-06` 尚未正确执行受测的 PL/pgSQL 嵌套异常处理。表级和列级授权写在同一条 `GRANT` 中时，本库拒绝了 PostgreSQL 接受的语句。详见[复现说明](test-report.md#write-errors-20261226)。

清单共 273 项，22 项完成、173 项部分实现、78 项待验证、0 项暂停。

<a id="insert-errors-20261226"></a>

## 2026-12-26 · 重复键错误和唯一约束改名

`8ea41189` 补齐了上轮 14 个插入失败用例中的模式名、表名、约束名和详情。简单查询和扩展查询都验证了错误消息及 SQLSTATE。启用行级安全策略且当前角色受限，或缺少任一键列的读取权限时，省略整个键值详情。普通表上自动命名的列级唯一约束可以改名，约束编号保持不变。

`PROTO-08` 和 `CONS-01` 仍为部分实现。[后续测试](#write-errors-20261226)补充了更新、批量导入和推迟检查。更多数据类型的显示方式以及分区表约束仍需验证。273 项中 22 项完成、173 项部分实现、78 项待验证、0 项暂停。

[协议和恢复测试](test-report.md#insert-errors-20261226) · [性能对照](performance-report-2026-10-30.md#insert-errors-20261226)

<a id="early-unique-20261226"></a>

## 2026-12-26 · 及早发现重复键和减少目录检查

`CONS-01` 和 `TXN-08` 保持部分实现。验证了 42 个唯一键的表在分组边界遇到重复值、等待期间冲突转移、预备事务重启后持有键锁的情况。尚未证明所有分区约束、`NULLS NOT DISTINCT` 组合和行锁模式都与 PostgreSQL 等价。

`96f2b2a4` 在简单查询和扩展查询各七个重复键用例中只返回了正确的 SQLSTATE，缺少模式名、表名、约束名和详情。见[后续修复](#insert-errors-20261226)。

[协议和恢复测试](test-report.md#early-unique-20261226) · [性能对照](performance-report-2026-10-30.md#early-unique-20261226)

<a id="unique-insert-20261226"></a>

## 2026-12-26 · 多个唯一键的插入检查

`CONS-01` 仍为部分实现。普通表上的多个整数唯一键可以共用一次读表，已验证并发冲突时的等待顺序、保存点回退和恢复后重复值检查。本轮没有覆盖全部分区表、`NULLS NOT DISTINCT` 和延迟约束组合。

[适用条件](compatibility-contract.md#unique-insert-20261226) · [测试结果](test-report.md#unique-insert-20261226) · [性能对照](performance-report-2026-10-30.md#unique-insert-20261226)

<a id="catalog-sort-20261226"></a>

## 2026-12-26 · 查询约束和查看排序方式

[PostgreSQL 18.6 的 namecmp](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/utils/adt/name.c#L135-L145)在 C 排序规则下直接比较名称字节。[SQLite](https://www.sqlite.org/optoverview.html#using_co_routines_to_defer_work_until_after_the_sorting)介绍了如何将部分表达式推迟到排序之后求值。[DuckDB](https://duckdb.org/2025/09/24/sorting-again)区分排序键和随行数据。

`781fa879` 在默认排序规则下直接比较 `name`。对于已取得且不需要重新绑定参数的行，排序后的输出可以直接读取当前记录。延迟求值的表达式仍在原有阶段执行。普通排序完成后，执行计划可以显示是否使用临时文件。

`CAT-03`、`OPT-10` 和 `OPT-16` 保持部分实现。系统目录仍有缺项，排序步骤的报告也不能证明所有算子均满足内存限制，或所有执行计划都与 PostgreSQL 相同。

[查询示例](MANUAL.md#catalog-sort-20261226) · [测试结果](test-report.md#catalog-sort-20261226) · [读写耗时](performance-report-2026-10-30.md#catalog-sort-20261226)

<a id="unique-catalog-20261226"></a>

## 2026-12-26 · 从系统目录读取唯一约束

[PostgreSQL 18.6](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/catalog/pg_constraint.c)给约束分配对象编号，用列号数组保存键的顺序。[SQLite](https://www.sqlite.org/pragma.html#pragma_index_list)可以区分由唯一约束产生的索引、主键索引和独立创建的索引。[DuckDB](https://github.com/duckdb/duckdb/blob/main/src/function/table/system/duckdb_constraints.cpp)根据约束种类和表结构列出参与约束的列。

`b040663a` 保存约束编号和名称，查询时从所属表读取约束定义，用当前列信息还原列号。普通表中的独立唯一索引不计入约束。测试中五个唯一约束的名称和延迟检查属性全部匹配，六张表中两张的整个结果与 PostgreSQL 一致。缺少隐式索引编号、检查约束和非空约束等信息，`CAT-03`、`CONS-01`、`CONS-02` 仍为部分实现。

[支持范围](compatibility-contract.md#unique-catalog-20261226) · [测试结果](test-report.md#unique-catalog-20261226) · [耗时](performance-report-2026-10-30.md#unique-catalog-20261226)

<a id="constraint-names-20261226"></a>

## 2026-12-26 · 按名称查找约束和验证单列外键

[PostgreSQL 18 的具名约束规则](https://www.postgresql.org/docs/18/sql-set-constraints.html)要求在搜索路径中选择首个命中模式，处理其中全部同名约束。[18.6 的实现](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/commands/trigger.c#L5848-L5917)按模式和名称查目录。外键检查还会[查找可复用的执行计划](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/utils/adt/ri_triggers.c#L324-L347)。[SQLite](https://github.com/sqlite/sqlite/blob/master/src/fkey.c#L1099-L1122)为新旧记录分别生成父键查找操作。[DuckDB 1.4](https://github.com/duckdb/duckdb/blob/v1.4.0/src/storage/data_table.cpp#L496-L545)按一批记录检查外键，并区分已提交与事务内的数据。

本库利用已有的事务表结构快照查找名称，仍按当前搜索路径检查各张表。单列主键查找直接生成索引键，保留父记录的锁、可见性和实际列值检查。遇到多个可能匹配的索引项时，还需核对候选行。

具名检查命令与 PostgreSQL 一致的由 17/26 增至 23/26。六张表的约束目录查询仍有差异。`CONS-01`、`CONS-02` 和 `CAT-03` 均保持部分实现。

[范围和限制](compatibility-contract.md#constraint-names-20261226) · [测试](test-report.md#constraint-names-20261226) · [耗时](performance-report-2026-10-30.md#constraint-names-20261226)

<a id="fk-count-20261226"></a>

## 2026-12-26 · 约束个数与复合键列数

[PostgreSQL 18 的限制](https://www.postgresql.org/docs/18/limits.html)将普通表的列数与索引键的列数分开。[18.6 的外键代码](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/commands/tablecmds.c#L13372-L13376)也按单个外键检查列数。[SQLite](https://github.com/sqlite/sqlite/blob/master/src/build.c#L3653)把同一张表上的外键串成链表。[DuckDB 1.4](https://github.com/duckdb/duckdb/blob/v1.4.0/src/parser/transform/statement/transform_create_table.cpp#L107-L117)逐项收集建表时声明的约束。本库沿用原来的计数字段，按实际读取的记录增加存储空间，避免损坏的计数触发巨额预分配。

[PostgreSQL 18.6](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/commands/trigger.c#L5848-L5917)用约束名和模式查目录，保留命中对象的编号。本库已修正跨模式同名外键互相影响的问题，但按名称查找仍需遍历相关模式中的表。`CONS-01`、`CONS-02` 和 `CAT-03` 均保持部分实现。273 项的完成数未变。

[支持范围](compatibility-contract.md#fk-count-20261226) · [对照测试](test-report.md#fk-count-20261226) · [性能报告](performance-report-2026-10-30.md#fk-count-20261226)

<a id="fk-operators-20261226"></a>

## 2026-12-26 · 外键的比较运算符和对象编号

[PostgreSQL 18 的目录说明](https://www.postgresql.org/docs/18/catalog-pg-constraint.html)规定了三组相等比较的方向。[18.6 的建表实现](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/commands/tablecmds.c#L9759-L9806)先查父键索引使用的运算符族。若没有直接的跨类型运算符，但两端都能隐式转换为父键索引的输入类型，三组比较使用相同的运算符。`7822f6ef` 按这个顺序推导受支持的内置运算符编号。

[SQLite 的 foreign_key_list](https://www.sqlite.org/pragma.html#pragma_foreign_key_list)和 [DuckDB 1.4 的 duckdb_constraints](https://github.com/duckdb/duckdb/blob/v1.4.0/src/function/table/system/duckdb_constraints.cpp#L274-L301)都提供外键指向的表和列。本库保留 PostgreSQL 的列号顺序，额外返回比较方向和运算符编号。目录读取复用同一版本的表结构，只为本次查询涉及的表和索引整理列信息。

`CAT-03` 和 `CONS-02` 保持部分实现。尚缺自定义运算符族和更多对象类型。当时第 31 个外键会报 `54000`。[后续版本](#fk-count-20261226)已解除限制。

[示例](MANUAL.md#fk-operators-20261226) · [差异和测试](test-report.md#fk-operators-20261226) · [查询耗时](performance-report-2026-10-30.md#fk-operators-20261226)

<a id="fk-oid-20261226"></a>

## 2026-12-26 · 整数外键引用对象编号

[PostgreSQL 18.6 的类型转换表](https://github.com/postgres/postgres/blob/REL_18_6/src/include/catalog/pg_cast.dat#L103-L112)允许从整数隐式转换为 `oid`。[八字节整数的转换函数](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/utils/adt/int8.c#L1311-L1321)检查范围。[更新外键的检查](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/utils/adt/ri_triggers.c#L1386-L1405)还区分本事务写入的行和已提交的行。

[SQLite](https://www.sqlite.org/foreignkeys.html#fk_basics)比较外键前按父列的类型偏好处理子值。[DuckDB 1.4](https://github.com/duckdb/duckdb/blob/v1.4.0/src/planner/binder/statement/bind_create_table.cpp#L471-L480)要求两端类型相同。本库按 PostgreSQL 的转换方向处理这三种整数。`6b45a41e` 在写入、验证已有行和查找引用时使用相同的编号。级联更新按子列类型写回。

`CONS-02` 保持部分实现。此次覆盖普通表，未穷举分区、数组、自定义类型和所有跨类型比较。

[转换规则](compatibility-contract.md#fk-oid-20261226) · [事务测试](test-report.md#fk-oid-20261226) · [性能](performance-report-2026-10-30.md#fk-oid-20261226)

<a id="fk-parent-20261226"></a>

## 2026-12-26 · 外键列类型和父记录查找

[PostgreSQL 18.6 的建表代码](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/commands/tablecmds.c#L9771-L9809)先在索引的运算符族中查找跨类型比较方法，必要时再看是否允许[隐式转换](https://github.com/postgres/postgres/blob/REL_18_6/src/include/catalog/pg_cast.dat#L15-L80)。本库此前对所有数值组合都放行。`12f72f7d` 按实测的七种标量类型修正了新外键定义。

[PostgreSQL 18.6](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/utils/adt/ri_triggers.c#L341-L399)查父表时会锁住引用的键。[SQLite](https://github.com/sqlite/sqlite/blob/master/src/fkey.c#L365-L420)用父键索引确认记录是否存在。[DuckDB](https://github.com/duckdb/duckdb/blob/v1.4.0/src/storage/data_table.cpp#L496-L551)分别检查已存储的数据和本事务的写入。本库在键锁等待结束后取得可见的数据版本，使用同一个版本核对索引候选行和表内记录。

`CONS-02` 保持部分实现。当时发现的三种整数引用 `oid` 的差异[已在后续版本修正](#fk-oid-20261226)。分区表和其他类型仍需验证。

[类型表](compatibility-contract.md#fk-parent-20261226) · [测试](test-report.md#fk-parent-20261226) · [性能](performance-report-2026-10-30.md#fk-parent-20261226)

<a id="fk-probes-20261226"></a>

## 2026-12-26 · 检查父记录是否仍被引用

[PostgreSQL 18.6 的外键触发器](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/utils/adt/ri_triggers.c#L2403-L2409)在只需确认存在时取一行，级联修改则处理所有匹配行。[PostgreSQL 18](https://www.postgresql.org/docs/18/ddl-constraints.html#DDL-CONSTRAINTS-FK)把是否给引用列建索引留给用户。[SQLite](https://www.sqlite.org/foreignkeys.html#fk_indexes)也建议给子表的外键列建索引。[DuckDB](https://duckdb.org/docs/stable/sql/constraints#foreign-keys)自动为外键创建 ART 索引。

本库 `882d330c` 复用已有索引，不自动增加子表索引。找到一条有效引用即可拒绝删除。索引查不到时仍会读表确认，所以没有引用的删除仍有优化空间。`CONS-02` 保持部分实现，分区表和更多类型组合仍待核对。

[适用范围](compatibility-contract.md#fk-probes-20261226) · [测试](test-report.md#fk-probes-20261226) · [性能](performance-report-2026-10-30.md#fk-probes-20261226)

<a id="catalog-lookup-20261226"></a>

## 2026-12-26 · 查找列信息与读取约束的继承标记

[PostgreSQL 18.6](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/utils/cache/inval.c#L861-L892)通过失效消息处理其他事务的目录变更。[SQLite](https://www.sqlite.org/pragma.html#pragma_schema_version)执行语句时检查数据库结构版本。[DuckDB](https://github.com/duckdb/duckdb/blob/main/src/catalog/catalog_set.cpp#L528-L548)按事务可见性选择目录记录。

本库用现有共享锁和目录版本限定复用范围。`pg_attribute` 至少有 64 行且重复查找达到第 4 次时，按表编号记录各列的位置。列记录变更后重建。原生接口一旦返回可被调用方直接修改的列记录，就退回逐行查找，直到成功重载目录。

`CAT-02` 和 `CAT-03` 保持部分实现。普通表主键和外键的 `connoinherit` 已按 [PostgreSQL 18 目录定义](https://www.postgresql.org/docs/18/catalog-pg-constraint.html)核对。其他对象的约束和全部系统关系仍需逐项验证。[用法](MANUAL.md#catalog-lookup-20261226) · [测试](test-report.md#catalog-lookup-20261226) · [耗时](performance-report-2026-10-30.md#catalog-lookup-20261226)

<a id="fk-match-20261226"></a>

## 2026-12-26 · 外键空值规则与复合主键查找

[PostgreSQL 18](https://www.postgresql.org/docs/18/ddl-constraints.html#DDL-CONSTRAINTS-FK)要求 `MATCH FULL` 的复合外键全部为空才能免查父表。其[触发器实现](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/utils/adt/ri_triggers.c#L261-L315)区分全部为空、部分为空和完整键。[SQLite](https://www.sqlite.org/foreignkeys.html#fk_unsupported)接受 `MATCH` 语法，但按 `MATCH SIMPLE` 执行。[DuckDB](https://duckdb.org/docs/lts/sql/constraints#foreign-keys)会为外键自动建立自适应基数树索引。

本库复用父表的复合主键索引。即使外键按另一顺序列出引用列，也按主键顺序构造查找值。命中后核对可见记录的每一列。索引缺项或仅有不匹配的候选行时继续查表。删除或更新父键时，对符合条件的复合整数键可以按页检查子表，无需逐列重复取行。

`CONS-02` 和 `CAT-03` 仍为部分实现。`MATCH PARTIAL` 依照[PostgreSQL 18 的支持范围](https://www.postgresql.org/docs/18/sql-createtable.html)明确拒绝。分区外键、复杂循环依赖和目录中其他字段仍有缺口。[测试](test-report.md#fk-match-20261226) · [耗时](performance-report-2026-10-30.md#fk-match-20261226)

<a id="fk-delete-columns-20261226"></a>

## 2026-12-26 · 复合外键的删除动作

[PostgreSQL 18.6 的约束检查](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/commands/tablecmds.c#L10005-L10070)要求指定的列属于外键。[执行删除动作](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/utils/adt/ri_triggers.c#L1183-L1205)时，查找子行和选择赋值列是两个步骤。[系统目录](https://www.postgresql.org/docs/18/catalog-pg-constraint.html)用 `confdelsetcols` 保存列号。[SQLite 的外键说明](https://www.sqlite.org/foreignkeys.html#fk_actions)介绍了整组列置空和取默认值的行为。[DuckDB 的存储实现](https://github.com/duckdb/duckdb/blob/main/src/storage/data_table.cpp#L823-L953)分别处理插入和删除时的外键检查。

本库按完整旧键匹配子行。对符合条件的复合整数键，先对旧键排序，再按页读取可见行并查找匹配项。处理后重新检查是否还有行指向已删除的键。分区外键、复杂循环引用和完整的约束目录仍有缺口。`CONS-02` 和 `CAT-03` 继续列为部分实现。

[测试结果](test-report.md#fk-delete-columns-20261226) · [耗时对照](performance-report-2026-10-30.md#fk-delete-columns-20261226)

<a id="fk-default-20261226"></a>

## 2026-12-26 · 删除或改键时使用列默认值

[PostgreSQL 18 的外键说明](https://www.postgresql.org/docs/18/ddl-constraints.html#DDL-CONSTRAINTS-FK)规定默认值也要满足外键约束。其 [18.6 实现](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/utils/adt/ri_triggers.c#L1113-L1292)在子表更新后重新检查旧键，避免默认值仍指向已删除的行。[SQLite](https://www.sqlite.org/foreignkeys.html#fk_actions)也给出了缺少默认目标时拒绝删除的例子。[DuckDB](https://duckdb.org/docs/stable/sql/statements/create_table#foreign-key-constraints)对级联删除等动作有不同的支持范围。

本库在父表改动完成后按旧键查找仍然匹配的子行，逐行计算默认值并检查结果。对普通表的单列整数键，在索引无法证明有匹配行时仍核对实际行，同一页的行可复用事务状态读取结果。串行化事务保留原有读取跟踪。

`CONS-02` 仍为部分实现。删除时指定部分引用列的功能已在[后续版本](#fk-delete-columns-20261226)补上。分区外键和更复杂的循环引用仍需补齐。[并发与重启](test-report.md#fk-default-20261226) · [耗时对照](performance-report-2026-10-30.md#fk-default-20261226)

<a id="incoming-keys-20261226"></a>

## 2026-12-26 · 外键检查与事务结束的先后顺序

[PostgreSQL 18.6 的外键检查](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/utils/adt/ri_triggers.c#L347-L399)用 `FOR KEY SHARE` 保护被引用的行。[PostgreSQL 文档](https://www.postgresql.org/docs/18/ddl-constraints.html#DDL-CONSTRAINTS-FK)和 [SQLite 文档](https://www.sqlite.org/foreignkeys.html#fk_indexes)都说明了子表索引对删除父行的作用。[DuckDB 的实现](https://github.com/duckdb/duckdb/blob/main/src/storage/data_table.cpp#L823-L953)分别处理添加引用和删除被引用键时的检查。

本库使用事务已有的约束键锁，并在等待结束后重新检查引用。单个整数键可先查子表索引。批量删除时，在 `work_mem` 允许的范围内给整数键排序、去重，用二分查找判断子行是否匹配。

`CONS-02`、`TXN-06`、`TXN-08` 仍为部分实现。已覆盖普通表的这几种外键冲突和预备事务重启。完整的行锁模式、分区和复杂比较规则、预备事务的其他恢复行为仍需验证。[回归测试](test-report.md#incoming-keys-20261226) · [耗时对比](performance-report-2026-10-30.md#incoming-keys-20261226)

<a id="index-writeback-20261226"></a>

## 2026-12-26 · 索引所属的表和写入持久性

[PostgreSQL 18 的建表说明](https://www.postgresql.org/docs/18/sql-createtable.html)规定 `UNLOGGED` 表的索引也不记日志。[18.6 源码](https://github.com/postgres/postgres/blob/REL_18_6/src/include/utils/rel.h#L583-L598)按关系的持久性和创建状态判断是否需要写日志。本库 `f6cdce09` 通过缓存中的表名识别所属表，并核对存储目录。只提交部分表时，跳过与这些表无关的结构读取。

[SQLite](https://www.sqlite.org/atomiccommit.html)区分日志和数据库文件的同步时机。[DuckDB](https://github.com/duckdb/duckdb/blob/main/src/common/local_file_system.cpp#L788-L810)在支持的平台上使用 `fdatasync`。[Linux 手册](https://man7.org/linux/man-pages/man2/fsync.2.html)说明该调用仍同步读取数据所需的元数据，包括文件长度。本库 `55e50183` 在普通 B+ 树数据页上使用它，保留原有提交顺序。

`WAL-01`、`IDX-03` 和 `STO-04` 仍为部分实现。现有测试只覆盖指定索引、写回失败和进程异常退出。完整的按页重放、共享缓冲管理和断电恢复仍需单独验证。[测试报告](test-report.md#index-writeback-20261226) · [写入耗时](performance-report-2026-10-30.md#index-writeback-20261226)

<a id="database-locks-20261226"></a>

## 2026-12-26 · 导入错误、数据库名称锁和事务号读取

[PostgreSQL 的 COPY 协议](https://www.postgresql.org/docs/18/protocol-flow.html#PROTOCOL-COPY)规定，服务端发现导入错误后退出导入模式，客户端可能已经发出更多数据。[18.6 的消息处理代码](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/tcop/postgres.c)会忽略这些迟到的消息。本库已验证普通查询和扩展查询的不同结束条件。`PROTO-06` 仍为部分实现，双向复制流和慢客户端下的全部行为仍待验证。

[PostgreSQL 18.6](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/commands/dbcommands.c#L2821-L2894)先找到数据库编号，加锁后再确认名称仍然匹配。[SQLite](https://www.sqlite.org/fileformat.html#schema_cookie)用模式版本判断预备语句是否需要重新编译。[DuckDB](https://github.com/duckdb/duckdb/blob/main/src/main/prepared_statement_data.cpp)检查目录标识和版本。这里要解决的是路径别名和目录增删，所以本库在每次取锁时确认当前路径，不跨请求缓存目录是否存在。

[PostgreSQL 的事务号](https://www.postgresql.org/docs/18/transaction-id.html)可以延迟到写入时分配。本库仍在文件锁内读取最新计数，减少重复的路径检查，保留跨进程分配与恢复检查。

`CAT-08`、`TXN-01` 和 `TXN-07` 仍为部分实现。建库选项、逐语句快照和完整的锁冲突与排队规则仍需继续验证。[测试](test-report.md#database-locks-20261226) · [耗时](performance-report-2026-10-30.md#database-locks-20261226)

<a id="integer-ranges-20261226"></a>

## 2026-12-26 · 从整数条件提取索引范围

[PostgreSQL 的 B 树](https://www.postgresql.org/docs/18/indexes-types.html)支持范围和等值条件。索引顺序符合[排序和行数限制](https://www.postgresql.org/docs/18/indexes-ordering.html)时，数据库可以提前停止读取。[SQLite](https://www.sqlite.org/optoverview.html#the_between_optimization)会分析 `BETWEEN` 的两个边界，也会识别同列等值条件组成的 `OR`。[DuckDB](https://duckdb.org/docs/stable/guides/performance/indexing)会考虑对等值和 `IN` 使用单列 ART 索引。

本库复用已有的整数 B 树。查询入口把普通 `IN` 列表交给执行器检查。执行器只提取能证明安全的整数边界，合并重叠范围并保留原条件。空值处理遵循 [PostgreSQL 的 IN 和 NOT IN 规则](https://www.postgresql.org/docs/18/functions-comparisons.html)。更新和删除也能用这些范围查找候选行。

`OPT-01`、`OPT-03`、`IDX-03`、`QRY-10`、`DML-01` 和 `OPT-16` 仍为部分实现。通用计划选择、完整的索引页管理和全部写入路径需要继续验证。[测试报告](test-report.md#integer-ranges-20261226) · [性能对照](performance-report-2026-10-30.md#integer-ranges-20261226)

<a id="bound-query-20261226"></a>

## 2026-12-26 · 预备查询何时需要重新检查

[PostgreSQL 的 PREPARE 文档](https://www.postgresql.org/docs/18/sql-prepare.html)说明，变更相关对象或搜索路径可能触发重新分析。[扩展查询协议](https://www.postgresql.org/docs/18/protocol-flow.html)把准备语句、绑定参数和执行分开。18.6 的 [计划缓存](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/utils/cache/plancache.c)会检查结果类型，[PortalStart](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/tcop/pquery.c)为普通查询启动执行器并设置快照。

[SQLite](https://www.sqlite.org/c3ref/prepare.html) 的新版准备接口保留原始 SQL，允许在结构变化后重新编译。[DuckDB](https://github.com/duckdb/duckdb/blob/main/src/main/prepared_statement_data.cpp) 会检查参数、搜索路径和目录版本。本库目前在单条协议消息内复用语法树和表定义。下一次绑定重新判断结果兼容性，已绑定的普通单表查询则保留自身的表标识和行可见范围。

`SQL-13`、`PROTO-03`、`PROTO-04`、`TXN-01`、`TXN-02`、`TXN-05` 和 `OPT-06` 等仍为部分实现。[支持范围](compatibility-contract.md#bound-query-20261226) · [测试记录](test-report.md#bound-query-20261226) · [性能报告](performance-report-2026-10-30.md#bound-query-20261226)

<a id="query-fixes-20261226"></a>

## 2026-12-26 · 预备查询、类型和存储函数

- 查阅 [PostgreSQL 的预备语句规则](https://www.postgresql.org/docs/18/sql-prepare.html)和[协议交互说明](https://www.postgresql.org/docs/18/protocol-flow.html)。通过逐条发送解析、绑定、描述和执行请求，核对错误发生阶段、列信息和取号次数。单独检查每次执行最多返回一行的场景。
- [PostgreSQL 的 PL/pgSQL 分支](https://www.postgresql.org/docs/18/plpgsql-control-structures.html)区分没有匹配分支和空的 `ELSE`。[SQLite 的 CASE 表达式](https://sqlite.org/lang_expr.html#the_case_expression)与 [DuckDB 的分支求值实现](https://github.com/duckdb/duckdb/blob/main/src/execution/expression_executor/execute_case.cpp)同样会跳过已匹配值的后续分支。本库用序列计数检查哪些表达式实际执行。
- 参考 [PostgreSQL 的数值类型](https://www.postgresql.org/docs/18/datatype-numeric.html)和本地 18.6 源码的 `numeric_fac`，分开处理显式列精度和阶乘的返回范围。用独立的大整数计算核对输出。还按[临时视图规则](https://www.postgresql.org/docs/18/sql-createview.html)验证不同连接使用同名视图时的可见性。

本批没有新增完成项。[运行示例](MANUAL.md#query-fixes-20261226) · [测试结果](test-report.md#query-fixes-20261226) · [耗时对照](performance-report-2026-10-30.md#query-fixes-20261226)

<a id="routine-loop-20261226"></a>

## 2026-12-26 · 循环变量、带标签的跳转和查询排序

[PostgreSQL 的块结构](https://www.postgresql.org/docs/18/plpgsql-structure.html)把参数和 `FOUND` 放在函数的外层作用域。[循环规则](https://www.postgresql.org/docs/18/plpgsql-control-structures.html)规定整数 `FOR` 声明独立的计数变量。根据 [18.6 的语法](https://github.com/postgres/postgres/blob/REL_18_6/src/pl/plpgsql/src/pl_gram.y)和[循环执行逻辑](https://github.com/postgres/postgres/blob/REL_18_6/src/pl/plpgsql/src/pl_exec.c)，本库在解析时确定 `EXIT` 和 `CONTINUE` 所指向的块或循环。每次调用分别保存变量值和跳转状态，内层循环不能改写外层参数。详见[使用示例](MANUAL.md#routine-loop-20261226)。

[PostgreSQL](https://www.postgresql.org/docs/18/plpgsql-implementation.html) 可以复用函数中的语句分析结果。[SQLite](https://www.sqlite.org/c3ref/reset.html) 重置语句后保留绑定值，[DuckDB](https://duckdb.org/docs/2.0/clients/c/prepared.html) 允许绑定新参数后再次执行。循环中必须区分可复用的语句结构和每次都可能变化的输入。本库沿用原有的语句复用机制，每次执行仍重新取值。此次减少的是构造查询计划时与排序有关的工作。没有 `ORDER BY` 时不再为输出表达式逐一生成用于匹配排序项的标识。没有排序键时不再为了决定哪些列要在排序前计算而重复查找函数。`DISTINCT ON` 生成的隐式排序键仍会参与判断。

[PostgreSQL 的匿名块](https://www.postgresql.org/docs/18/sql-do.html)按一次性的无参函数执行。现在本库把整个块交给 PL/pgSQL 解释器，统一处理变量、诊断和[结果接收](https://www.postgresql.org/docs/18/plpgsql-statements.html)。这修复了遗漏接收变量时错误提交写入的问题。插入操作报告重复键等错误时，也保留对应的错误码。

`FUNC-06` 仍为部分实现。此次验证的是整数循环、条件循环、普通循环以及带标签的块，不涵盖查询结果循环、游标、完整异常处理等其他语法。[测试](test-report.md#routine-loop-20261226) · [性能](performance-report-2026-10-30.md#routine-loop-20261226)

<a id="advisory-functions-20261226"></a>

## 2026-12-26 · 在函数、匿名代码块和触发器里加锁

[PostgreSQL 的顾问锁函数](https://www.postgresql.org/docs/18/functions-admin.html#FUNCTIONS-ADVISORY-LOCKS)可以接收一个 64 位整数或两个 32 位整数。[18.6 源码](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/utils/adt/lockfuncs.c)给两种键分配不同标记，并区分会话锁和事务锁。[PERFORM](https://www.postgresql.org/docs/18/plpgsql-statements.html) 执行查询并丢弃结果。[DO](https://www.postgresql.org/docs/18/sql-do.html) 执行一次匿名函数。

[SQLite](https://www.sqlite.org/appfunc.html) 通过参数个数和回调注册 SQL 函数。[DuckDB](https://duckdb.org/docs/lts/clients/c/api) 可以把函数标为每行都需要重新执行。这里借鉴了函数注册与执行方式。本库将 11 个顾问锁函数登记为有副作用的函数，检查参数类型时不加锁。简单整数调用直接读取已解析的参数。出现同名函数、表达式或筛选条件时，先按 SQL 规则解析函数和参数。

[PostgreSQL 的表达式求值规则](https://www.postgresql.org/docs/18/sql-expressions.html#SYNTAX-EXPRESS-EVAL)允许省略不会影响结果的调用。[18.6 的布尔简化代码](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/optimizer/util/clauses.c)会在遇到决定结果的常量时停止。现在两端都能触发这条规则。测试也检查参数类型错误和左侧常量除零。

[PostgreSQL 的死锁检测](https://www.postgresql.org/docs/18/runtime-config-locks.html)通常在等待达到设定时间后检查。[同一把锁升级时](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/storage/lmgr/proc.c)，两个持有者互相阻塞的情况可以立即报告。[SQLite](https://www.sqlite.org/c3ref/busy_handler.html) 在识别到死锁风险时可能直接返回忙碌错误。[DuckDB](https://duckdb.org/2024/10/30/analytics-optimized-concurrent-transactions) 对数据修改使用乐观并发控制。这里的应用需要显式等待某个任务编号，因此本库保留等待队列，并在等待达到 `deadlock_timeout` 后检查顾问锁持有者是否相互阻塞。

`FUNC-06` 和 `TXN-07` 保持部分实现。尚未实现涉及行锁与顾问锁的混合死锁检测，等待队列的公平性也有待完善。`TXN-10` 的会话锁、事务锁及释放范围没有扩大到完整死锁检测或重启后恢复两阶段事务持有的锁。[使用示例](MANUAL.md#advisory-functions-20261226) · [回归结果](test-report.md#advisory-functions-20261226) · [性能](performance-report-2026-10-30.md#advisory-functions-20261226)

### 中断备份清理后的恢复

[PostgreSQL 的可靠性说明](https://www.postgresql.org/docs/18/wal-reliability.html)解释了存储设备缓存对写入持久性的影响。[SQLite 的回滚日志](https://www.sqlite.org/atomiccommit.html)在数据库写入完成并同步后才删除。[DuckDB 的文件说明](https://duckdb.org/docs/2.0/operations_manual/footprint_of_duckdb/files_created_by_duckdb)指出，异常退出时要保留 WAL 以完成恢复。这三种实现都要求明确区分恢复需要的文件和可以删除的文件。

本库重启时根据表清单和备份标记识别数据库。删除已核实归属的物理备份前，先删除其中的表清单并同步目录。若同步失败，保留备份标记。重启时即使之后的清理被打断，也不会因为备份标记先消失而把这一份备份当作数据库。此前版本留下的残缺目录可能缺少归属证据，不能仅凭名称认定为备份。`WAL-05` 和 `CAT-18` 仍为部分实现。[故障注入与停机测试](test-report.md#advisory-functions-20261226)

<a id="truncate-trigger-20261225"></a>

## 2026-12-25 · 清空表时调用触发器

[PostgreSQL 18 的 TRUNCATE](https://www.postgresql.org/docs/18/sql-truncate.html) 有单独的触发事件。[18.6 的实现](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/commands/tablecmds.c)先执行整组表的清空前触发器，再清表、重置要求重启的序列，最后执行清空后触发器。[同一父表的子表](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/catalog/pg_inherits.c)和[每轮新加入的外键引用表](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/catalog/heap.c)分别按对象编号排序。

[SQLite](https://www.sqlite.org/lang_delete.html) 在没有触发器等条件下可以直接清空整张表来加速删除。[DuckDB](https://duckdb.org/docs/current/sql/statements/delete) 把清表当作无条件删除。这里采用 PostgreSQL 的独立事件语义。没有匹配触发器的普通清表仍可只为目标表准备回滚文件。需要执行触发器时保留整个库的回滚数据，以覆盖触发器对其他表的写入。

`CAT-18` 保持部分实现。已测普通表、继承、外键级联、嵌套清表、报错和进程重启。仍需验证更多分区和递归场景，补齐按更新列选择触发器、延迟触发器等功能。

[操作示例](MANUAL.md#truncate-trigger-20261225) · [支持范围](compatibility-contract.md#truncate-trigger-20261225) · [测试](test-report.md#truncate-trigger-20261225) · [性能](performance-report-2026-10-30.md#truncate-trigger-20261225)

<a id="catalog-defaults-20261225"></a>

## 2026-12-25 · 列默认值和依赖关系

在 PostgreSQL 里，[pg_attrdef](https://www.postgresql.org/docs/18/catalog-pg-attrdef.html)记录表达式所属的表和列，[pg_depend](https://www.postgresql.org/docs/18/catalog-pg-depend.html)记录删除对象时需要检查的依赖。本库现在按表号和列号查找列，按默认值编号检查归属关系。普通默认值和生成列要求的依赖类型不同。遇到缺失、重复、指向不存在的默认值或格式错误的依赖记录，加载会失败，已有的有效目录仍能使用。

[PostgreSQL 的预写日志](https://www.postgresql.org/docs/18/wal-intro.html)、[SQLite 的回滚日志](https://www.sqlite.org/atomiccommit.html)和 [DuckDB 的撤销缓冲区](https://duckdb.org/2024/10/30/analytics-optimized-concurrent-transactions)对写入与恢复的处理各不相同。本次保留了本库原有的备份和文件版本检查。保存时可以复用未改变的默认值文件内容，新增、替换、删除默认值或删除所属列时都会重新生成。

`CAT-02`、`CAT-06`、`CAT-07` 仍为部分实现。对照测试覆盖默认值的变更、回滚和进程重启。其他系统表的一致性、所有对象的级联删除以及掉电恢复仍需单独验证。

[运行示例](MANUAL.md#catalog-defaults-20261225) · [测试](test-report.md#catalog-defaults-20261225) · [性能](performance-report-2026-10-30.md#catalog-defaults-20261225)

<a id="sequence-change-20261225"></a>

## 2026-12-25 · 改变序列类型和回滚自增列设置

[PostgreSQL 18 的 ALTER SEQUENCE 文档](https://www.postgresql.org/docs/18/sql-altersequence.html)说明，旧边界恰好是旧类型的极值时，改变类型会采用新类型的极值。[18.6 的序列实现](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/commands/sequence.c)还区分了连接预留的号码、连接上次取到的号码和持久化的序列位置。修改序列或重置自增列会放弃本连接的剩余号码。之后回滚不恢复这批号码。

[SQLite 的 AUTOINCREMENT](https://www.sqlite.org/autoinc.html)按表记录已提交的最大行号。[DuckDB 的序列实现](https://github.com/duckdb/duckdb/blob/main/src/catalog/catalog_entry/sequence_catalog_entry.cpp)在锁内检查计数器加法是否溢出和是否越界。这里的连接行为采用 PostgreSQL 18.6 的实际响应作为依据。

- 使用 `AS` 改类型时，保存文件和检查 SQL 使用一致的极值规则。反转步长并同时写 `NO MINVALUE NO MAXVALUE` 时也适用。显式数值优先。底层接口也拒绝上下限相等的创建和修改。
- 修改自增列、变更其类型和 `TRUNCATE ... RESTART IDENTITY` 按序列编号清除当前连接未用的号码，保留 `currval` 和 `lastval`。仅切换生成方式不会使其他连接的缓存失效。
- [序列类型语法](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/parser/gram.y)不接受数组后缀。扩展协议在解析时返回 `42601`。内置类型关键字可直接解析，其他名字使用包含当前模式和类型的目录信息。

`CAT-15` 仍为部分实现。跨进程并发、日志重放和真实掉电恢复尚未全面验证。[手册](MANUAL.md#sequence-change-20261225) · [测试](test-report.md#sequence-change-20261225) · [性能](performance-report-2026-10-30.md#sequence-change-20261225)

<a id="sequence-cost-20261225"></a>

## 2026-12-25 · 取号时如何选择同名函数

[PostgreSQL 18 的函数选择规则](https://www.postgresql.org/docs/18/typeconv-func.html)要求先找出可能匹配的函数，再比较参数类型。单引号里的名字还没有指定类型时，接受文本的自定义函数可能优先于内置的 `nextval(regclass)`。[PostgreSQL 18.6 源码](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/catalog/namespace.c#L1224-L1225)先按函数名查系统缓存。[DuckDB](https://github.com/duckdb/duckdb/blob/main/src/function/function_binder.cpp)会比较参数隐式转换的代价。[SQLite](https://www.sqlite.org/appfunc.html)还允许按参数个数和文本编码注册同名函数。

本库在事务持有数据库锁时，先检查搜索路径各模式里是否可能存在同名函数，包括旧格式文件。对直接写出序列名的常见调用，如果确认没有自定义候选，就省去查找这些模式的步骤。遇到可能的候选、文件检查出错或缺少事务锁，仍按原流程解析。每次调用都会重新检查，不跨语句保存“没有同名函数”的结论。

客户端查询返回列的类型时，已确定要完整检查表达式的函数不再额外查询一次同名函数。只有可能返回多行的函数名才需要再次确认由哪个函数生成多行结果。保留 `unnest`、`generate_series` 等函数的同名重载检查。

`CAT-15` 和 `FUNC-05` 仍为部分实现。本次只验证了下列测试覆盖的调用形式，不涉及长期保存计划、跨进程协调和完整日志恢复。[使用示例](MANUAL.md#sequence-oid-20261225) · [测试结果](test-report.md#sequence-cost-20261225) · [查询耗时](performance-report-2026-10-30.md#sequence-cost-20261225)

<a id="sequence-oid-20261225"></a>

## 2026-12-25 · 按序列编号读取和设置号码

[PostgreSQL 序列函数](https://www.postgresql.org/docs/18/functions-sequence.html)以 `regclass` 接收序列标识。[对象编号说明](https://www.postgresql.org/docs/18/datatype-oid.html)区分直接写的字符串常量和运行时提供的文本。[18.6 源码](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/commands/sequence.c)按对象编号查找连接内的取号记录，再检查物理存储是否被替换。[DuckDB](https://duckdb.org/docs/sql/statements/create_sequence)也有独立序列和列默认值。相比之下，[SQLite 的 AUTOINCREMENT](https://sqlite.org/autoinc.html)在 `sqlite_sequence` 中按表记录最大行号。

本库按内置函数的参数类型检查调用，保留同名自定义函数的选择规则。在已确定调用内置函数的查询中，可以复用直接字符串常量解析出的编号。来自文本列的名称仍按每行的值查找。已知编号时，直接按编号查对象及其模式。自增列生成号码时也省去了一次目录查找。每次取号仍检查序列文件和存储版本。没有 SQL 会话的原生调用可以继续使用未登记到系统目录的文件序列。

`CAT-15` 保持部分实现。测试覆盖单条语句的参数识别、改名后显式传入原编号、会话缓存和强制重启。没有验证长期保留的计划在改名后能否保持原绑定，也未覆盖跨进程共享数据目录和完整的日志恢复。[暂缓范围](deferred-scope.md)保持不变。

[示例](MANUAL.md#sequence-oid-20261225) · [协议及恢复测试](test-report.md#sequence-oid-20261225) · [性能测试](performance-report-2026-10-30.md#sequence-oid-20261225)

<a id="sequence-cache-20261225"></a>

## 2026-12-25 · 各连接分别预留号码

[PostgreSQL 的 CACHE 说明](https://www.postgresql.org/docs/18/sql-createsequence.html)规定各连接分别预留号码。[pg_sequences](https://www.postgresql.org/docs/18/view-pg-sequences.html)列出序列设置和最后预留的值。[18.6 源码](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/commands/sequence.c)在修改序列时丢弃当前连接的余号，在取号时检查序列存储是否已被替换。[DuckDB](https://github.com/duckdb/duckdb/blob/main/src/function/table/system/duckdb_sequences.cpp)通过表函数读取序列目录。[SQLite](https://sqlite.org/autoinc.html)在 `sqlite_sequence` 中记录自增表的行号进度。

本库先把下一批的起点或用尽标记写入文件，再返回本批的第一个号码。SQL 连接按序列编号保存余号，每次请求检查存储版本。改变步长或执行 `RESTART` 会替换版本。`OWNED BY` 只修改依赖，当前连接仍会放弃余号。无 SQL 连接的原生调用继续使用原有游标。缓存命中时仍读文件验证版本。

`pg_sequences` 的 11 个字段按系统目录登记，包含 `regtype` 类型标识、缓存数量和可空的末值。按名称查询时可先从目录找到同名对象，再打开匹配的序列文件。查全部序列仍会逐个读取。视图与 `pg_sequence_last_value(regclass)` 都按现有会话和权限读取。未登记所有者的序列仍显示 `unknown (OID=0)`，尚未补齐角色和权限差异。未改变[用户暂缓的范围](deferred-scope.md)。

`CAT-15` 保持部分实现。尚未验证多服务进程共享同一数据目录取号、备库读取、完整的预写日志及断电恢复语义。`QRY-01` 也保持部分实现。这次按需取行只覆盖现有执行器支持、外层有行数限制的普通非 LATERAL 派生表，不包括所有关联子查询和窗口用法。

[用法](MANUAL.md#sequence-cache-20261225) · [测试](test-report.md#sequence-cache-20261225) · [性能](performance-report-2026-10-30.md#sequence-cache-20261225)

<a id="sequence-view-20261225"></a>

## 2026-12-25 · 序列的声明与当前取值

[PostgreSQL 18 的 sequences 视图](https://www.postgresql.org/docs/18/infoschema-sequences.html)返回 12 列。[18.6 的视图定义](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/catalog/information_schema.sql#L1680-L1702)通过对象编号连接 [pg_sequence](https://www.postgresql.org/docs/18/catalog-pg-sequence.html)、关系和模式。它排除内部依赖和其他会话的临时序列，并检查可见性。[DuckDB 的 duckdb_sequences](https://duckdb.org/docs/lts/sql/meta/duckdb_table_functions#duckdb_sequences) 也提供起始值和循环设置。[SQLite 的 sqlite_sequence](https://sqlite.org/autoinc.html) 记录自增表的行号进度。查声明和查取号状态要区分开来。

本库的 `information_schema.sequences` 从同一份目录中读取关系、模式和依赖。声明参数由现有序列文件提供。`pg_depend.deptype = 'i'` 的内部序列不列出，`'a'` 的自动依赖仍列出。视图沿用现有会话和序列权限检查。和前一项 `attributes` 一样，协议使用基础类型。四个序列参数按字符串返回，`cycle_option` 按 `varchar(3)` 返回。

按 `seqrelid` 查 `pg_sequence` 时，直接写在首项的十进制编号等值条件可以按目录编号定位。交换等号两边也可以。按 `sequence_name` 查标准视图时，先筛选关系名，再读文件。两条路径都保留原始 SQL 条件。OR、依赖其他列的比较、非常量表达式和先出现的其他条件不会使用这次优化。

[PostgreSQL 的锁设置](https://www.postgresql.org/docs/18/runtime-config-locks.html)用 `deadlock_timeout` 控制开始检查死锁的时间。本库同一进程中的行锁等待也按连接的设置延后检查，页锁仍立即检查。`TXN-07` 保持部分实现，尚未覆盖跨进程检测或通过重排等待队列解除死锁。

`CAT-15` 与 `MON-02` 保持部分实现。缓存预留之外的日志与故障恢复语义、完整的标准视图和域类型仍有差距。权限、角色继承和所有者可见性未作完整对照，[暂缓范围](deferred-scope.md)不变。[使用示例](MANUAL.md#sequence-view-20261225) · [测试报告](test-report.md#sequence-view-20261225) · [性能对照](performance-report-2026-10-30.md#sequence-view-20261225)

<a id="info-attributes-20261225"></a>

## 2026-12-25 · 查询独立复合类型的字段

[PostgreSQL 的 attributes 视图](https://www.postgresql.org/docs/18/infoschema-attributes.html)只列出独立复合类型的字段。普通表也有行类型，但它的列应从 `columns` 查询。[18.6 的视图定义](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/catalog/information_schema.sql#L288-L373)按关系类型、字段编号和删除标记筛选，再按角色和类型权限控制可见性。[辅助函数](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/catalog/information_schema.sql#L59-L175)根据基础类型及其声明计算长度和精度。

[DuckDB](https://duckdb.org/docs/lts/sql/meta/information_schema) 提供标准信息视图，也提供[读取内部目录的表函数](https://duckdb.org/docs/current/sql/meta/duckdb_table_functions)。[SQLite 的 table_xinfo](https://sqlite.org/pragma.html#pragma_table_xinfo) 会列出普通列之外的生成列和隐藏列。它们的列范围不同。本库从同一份目录快照读取关系、字段和类型，根据 `relkind = 'c'` 选出复合类型，忽略系统字段与已删除的字段。

直接按 `udt_name` 比较或写常量 `IN` 列表时，可以先按名称找到所有同名类型，再生成结果行。仍要遍历字段记录并执行原始条件。遇到截短名称的转换、不确定的比较规则或需要先求值的其他条件时，使用常规查询。

**MON-02 部分实现。** 新增视图的 31 列使用 `name`、`integer` 和 `varchar` 返回数据。尚未建立 PostgreSQL 的 `sql_identifier`、`cardinal_number`、`character_data` 和 `yes_or_no` 域，也未实现按角色筛选可见类型。角色视图和权限范围仍按[暂缓清单](deferred-scope.md)处理。[使用示例](MANUAL.md#info-attributes-20261225) · [回归结果](test-report.md#info-attributes-20261225) · [查询耗时](performance-report-2026-10-30.md#info-attributes-20261225)

<a id="class-text-20261225"></a>

## 2026-12-25 · 一次查多个表名和比较不同类型的字符串

[PostgreSQL 18.6 的 IN 处理](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/parser/parse_expr.c#L1152-L1248)会为多个不含列引用的列表项选择共同类型。选择时先考虑左侧，但只将右侧列表转为该类型的数组。[类型转换规则](https://www.postgresql.org/docs/18/typeconv-union-case.html)和[内置转换表](https://github.com/postgres/postgres/blob/REL_18_6/src/include/catalog/pg_cast.dat#L285-L321)说明了为什么顺序有影响。比如 `varchar` 可以隐式转成 `name`，反过来只能在赋值或显式转换时使用。已声明为 `varchar` 的左侧仍按完整文本比较。

[SQLite](https://www.sqlite.org/optoverview.html#where_clause_analysis) 可以用等值和 IN 条件查索引。[DuckDB](https://duckdb.org/docs/stable/guides/performance/indexing) 也能对单列使用这两种条件。对本库的 `pg_class`，直接将名称转为不限长的内置文本类型会保留名称内容。这与 PostgreSQL 的 [name 转 text](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/utils/adt/varlena.c#L3502-L3511) 和 [C 排序规则下的比较](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/utils/adt/varlena.c#L2703-L2722)一致，所以这些比较可以复用上轮按名称建立的查找表。

本库先核实列的来源和比较规则，再按转换后的名称去重。找到的记录按目录原顺序交给执行器，继续检查原条件。不同模式下的同名对象都会保留。只处理排在最前面的等值或 IN 条件。列表包含空值、函数或列引用，转换有长度限制，或者未指定模式的类型名可能指向用户定义的类型时，都继续按原流程执行。

`CAT-02` 和 `TYPE-21` 仍为部分实现。这里仅覆盖已验证的文字列表和内置字符串转换。复杂表达式、子查询和[暂缓的名称列存储](deferred-scope.md)没有计入本次结果。[测试结果](test-report.md#class-text-20261225) · [性能对照](performance-report-2026-10-30.md#class-text-20261225)

<a id="class-lookup-20261225"></a>

## 2026-12-25 · 按名称和编号查找表

[PostgreSQL 18.6 的 pg_class](https://github.com/postgres/postgres/blob/REL_18_6/src/include/catalog/pg_class.h#L158-L163) 分别按对象编号、名称与模式的组合建立唯一索引。[SQLite](https://www.sqlite.org/optoverview.html#where_clause_analysis) 将 AND 连接的条件拆开，判断哪些能用索引。[DuckDB](https://duckdb.org/docs/stable/guides/performance/indexing) 可以对单列索引使用等值和 IN 查询。

本库在第一次按名称或编号读取某一版目录时建立两张内存查找表。不同模式里的同名对象会按原顺序全部保留。只有确认条件直接比较 `pg_class.relname` 和未指定类型的字符串，并且它是第一个判断时，才按名称缩小查找范围。之后仍会检查原条件。使用 OR、函数或显式类型转换时走原来的查询流程。第一次建立查找表仍要遍历目录，正在使用的每版目录都会占用额外内存。

[PostgreSQL 的运算符选择规则](https://www.postgresql.org/docs/18/typeconv-oper.html)和 [name 的输入处理](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/utils/adt/name.c#L48-L61)解释了为什么同一串文字加上 `::text` 后比较结果会变。多项 IN 还要按[列表中常量的共同类型](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/parser/parse_expr.c#L1125-L1211)判断。本轮处理了直接比较、单项和多项文字列表、BETWEEN 及 NULLIF 的长名称。复杂表达式列表没有全面验证。

`CAT-02` 和 `TYPE-21` 仍是部分实现。按名查找仅限上述条件，普通表中声明和保存 `name` 列的工作仍按[原范围暂缓](deferred-scope.md)。[测试结果](test-report.md#class-lookup-20261225) · [耗时](performance-report-2026-10-30.md#class-lookup-20261225)

<a id="catalog-sharing-20261225"></a>

## 2026-12-25 · 多次查询共用同一版表结构

[PostgreSQL 18.6](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/utils/cache/inval.c#L1-L45) 在语句结束、事务提交和回滚时处理目录缓存的失效通知。[SQLite](https://www.sqlite.org/fileformat2.html#schema_cookie) 用文件头中的版本号判断表结构是否改变。[DuckDB](https://github.com/duckdb/duckdb/blob/main/src/catalog/catalog_set.cpp#L518-L544) 沿目录对象的版本记录寻找当前事务可见的定义。

本库每次先检查数据库目录、事务归属和磁盘上的文件是否变化，再从当前事务可读的目录中取出一份只读数据。查询可以共用模式、表、列、类型、函数和枚举标签。改动这些定义后，后续读取会重新生成这份数据。正在使用旧版本的查询可以继续读完。旧接口交出行指针后，调用方可能直接改动那一行，此时暂停共用，直到目录重新加载成功。

`CAT-02` 仍为部分实现。默认值和依赖关系继续按需单独读取。数据库首次从磁盘读取时仍需加载文件。每个活跃目录会多保留一份定义，长查询还可能延长旧版本的存活时间。本轮没有改变磁盘格式，也没有给系统表增加完整的多版本并发控制。[正确性测试](test-report.md#catalog-sharing-20261225) · [计时方法](performance-report-2026-10-30.md#catalog-sharing-20261225)

<a id="index-vectors-20261225"></a>

## 2026-12-25 · 识别索引键、附带列和表达式

[PostgreSQL 的 pg_index](https://www.postgresql.org/docs/18/catalog-pg-index.html) 用表中的原列号标识索引列，表达式位置记为 0。附带列只进入列号列表。[SQLite 的 index_xinfo](https://www.sqlite.org/pragma.html#pragma_index_xinfo) 也能分辨键列和辅助列，并分别给出降序标记和排序规则。[DuckDB 的 duckdb_indexes()](https://duckdb.org/docs/stable/sql/meta/duckdb_table_functions.html#duckdb_indexes) 提供显式索引的建索引语句。这里同时验证结构化列信息和可读的建索引语句，避免客户端需要自行解析 SQL。

本库按查询需要读取索引定义、原表属性和类型。返回列顺序与 PostgreSQL 的 21 列一致。`int2vector` 和 `oidvector` 的文本用空格分隔，二进制按下标从 0 开始的一维数组返回，参照 [PostgreSQL 18.6 的 int2vector 实现](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/utils/adt/int.c#L284)。表达式测试包括 `date_trunc`、`lower(text)` 和 `upper(varchar)`，后者还核对转换为文本的步骤。

`CAT-03` 和 `PROTO-04` 仍为部分完成。这里验证了索引目录的输出。独立的向量输入与类型目录、任意表达式、显式排序规则和操作符类、唯一约束生成的索引以及混合方向的有序扫描仍有差距。[测试结果](test-report.md#index-vectors-20261225) · [耗时对照](performance-report-2026-10-30.md#index-vectors-20261225)

<a id="toast-catalog-20261225"></a>

## 2026-12-25 · 普通表的大字段存储和索引

[PostgreSQL 18.6 的堆表实现](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/access/heap/heapam_handler.c#L2039-L2083)根据列类型、最大长度、空值位图和字节对齐判断一行是否可能超过阈值。[建表代码](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/catalog/toasting.c)登记分块表、索引和依赖。[SQLite](https://sqlite.org/fileformat.html#cell_payload_overflow_pages)将溢出的内容存入相连的页面。[DuckDB 的字符串存储](https://github.com/duckdb/duckdb/blob/v1.4.0/src/storage/compression/string_uncompressed.cpp)也会单独处理过长的字符串。

本库保留已有的分块文件和 B+ 树，按 PostgreSQL 的目录规则给两者分配编号。普通表、行类型、数组、辅助表和辅助索引有各自的身份。按顺序创建整型表、含文本列的表和整型表，两库现在都得到 16384、16387、16392。上轮四组协议测试中的 105 条来源表编号差异消失。[测试与恢复](test-report.md#toast-catalog-20261225) · [性能对照](performance-report-2026-10-30.md#toast-catalog-20261225)

**仍有差距**　辅助表登记覆盖普通的非临时堆表，大小估算按 UTF-8 和 8 KiB 页计算。实际分块格式、压缩和存储策略仍有[已知差异](issue-sto-06-toast-format-audit.md)。尚未实现通过 SQL 直接扫描所有分块。索引向量列已在[后续更新](#index-vectors-20261225)中补充。带主键的表还会因约束对象分配顺序不同而出现编号差异。跨数据库的编号分配和完整的导出恢复仍待验证。`CAT-04`、`PROTO-04` 和 `STO-06` 均保持部分完成。

<a id="table-types-20261225"></a>

## 2026-12-25 · 普通表的类型和外键列数

[PostgreSQL 的行类型](https://www.postgresql.org/docs/18/rowtypes.html)和表同名。其[建表代码](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/catalog/heap.c#L1279-L1308)先分配数组编号，再登记行类型。[改名代码](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/catalog/pg_type.c#L718-L787)还处理名称被自动数组占用的情况。本库现在为普通表登记两条类型记录和两条内部依赖。改名、跨模式移动及删表会处理这些记录。建表崩溃恢复也会还原类型文件。

前一轮依次建 `narrow(i integer)`、`wide(i integer,t text)` 和 `tail(i integer)` 的对照中，本库编号为 16384、16385、16386。现在是 16384、16387、16390。前两张表与 PostgreSQL 18.6 相同。第三张在 PostgreSQL 是 16392，因为还创建了存放大字段的表和索引。支持目录查找后，整行表达式、复合值输入输出及大字段对象的完整登记仍需验证。`CAT-04`、`PROTO-04` 继续跟踪。

[SQLite](https://www.sqlite.org/foreignkeys.html#fk_composite)要求子表和父表的外键列数相等。[DuckDB](https://github.com/duckdb/duckdb/blob/main/src/planner/binder/statement/bind_create_table.cpp)在绑定建表语句时检查列数、唯一键和类型。[PostgreSQL 18.6](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/commands/tablecmds.c#L9694-L9700)也检查引用两端的列数。本库现在把列定义、表约束和 `ALTER TABLE` 中所有被引用列交给同一个解析函数，保留顺序，再由已有的外键定义检查返回错误码。分区表、并发约束检查等仍属于 `CONS-02` 的剩余范围。[完整测试记录](test-report.md#table-types-20261225)

## 2026-12-25 · 恢复后怎样给新表分配编号

[PostgreSQL 18.6 的编号范围](https://github.com/postgres/postgres/blob/REL_18_6/src/include/access/transam.h)把初始化阶段的起点 10000 与普通对象的起点 16384 分开。[分配代码](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/access/transam/varsup.c)在初始化后抬高计数器，并提前将后续编号范围写入日志。[DuckDB 的表清单](https://github.com/duckdb/duckdb/blob/main/src/function/table/system/duckdb_tables.cpp)分别返回库、模式和表的编号。[SQLite 的 rootpage](https://www.sqlite.org/schematab.html)记录表或索引的根页位置，不能直接充当 PostgreSQL 客户端识别来源表的编号。

本库完成系统目录初始化后再启用普通编号范围。装载可写目录时，检查现存对象编号、持久化计数器和本进程已分配的范围，保留三者要求的最大起点。忽略旧的回收列表。只读加载不会改写文件。同一进程内使用同一计数文件的分配器共享进度。

**当时的结果**　[后续版本已补上行类型和数组](#table-types-20261225)。在旧版空库先建 `src(i integer, s text)` 再建 `dst(j integer)`。首表均为 16384，第二张表在本库是 16385，在 PostgreSQL 是 16389。PostgreSQL 为首表建立了[数组类型和行类型](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/catalog/heap.c#L1279-L1308)，还有[存放大字段的 TOAST 表](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/catalog/toasting.c)及其索引。本库首表的 `reltype`、`reltoastrelid` 均为 0，按表名查 `regtype` 返回 `42704`。后续应补齐这些对象的创建、改名和删除依赖，不能靠跳过几个编号来模拟。

`CAT-04` 和 `PROTO-04` 保持部分完成。本库按数据库分配，未实现集群统一分配、多进程协调或 PostgreSQL 的预写日志策略。计数文件丢失时只能从现有对象恢复下限，无法还原所有已经删除或回滚的历史编号。[协议与恢复结果](test-report.md#normal-oid-20261225) · [性能对照](performance-report-2026-10-30.md#normal-oid-20261225)

## 2026-12-25 · 序列列名和事务提交耗时

[PostgreSQL 18.6 的序列定义](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/commands/sequence.c)为每个序列创建三列，均不允许空值。现在本库在创建普通、临时和标识列序列时也会登记三列。查询序列和查询系统目录使用同一份列定义。旧库读取时只兼容完整的旧格式。[测试和恢复](test-report.md#sequence-columns-20261225)

[PostgreSQL 的提交日志](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/access/transam/clog.c)每个事务用两位记录状态，可在一次加锁期间更新多笔事务。[SQLite 的原子提交说明](https://www.sqlite.org/atomiccommit.html)解释了回滚日志和数据库文件的写入顺序。[DuckDB 的事务实现](https://duckdb.org/2024/10/30/analytics-optimized-concurrent-transactions)说明了提交时同步预写日志的成本。本库本轮只优化提交状态文件中全零块的判断，保留原来的锁、状态合并、文件和目录同步。[分项耗时](performance-report-2026-10-30.md#sequence-columns-20261225)

`CAT-15` 仍缺少一致的提前写日志和故障恢复行为。`TXN-04` 所需的完整子事务管理仍未完成。

## 2026-12-25 · 直接查询序列和预留号码

[PostgreSQL 18](https://www.postgresql.org/docs/18/sql-createsequence.html) 允许将序列当作单行关系读取。缓存大于 1 时，预留位置可以超过已经交给应用的号码。[权限](https://www.postgresql.org/docs/18/sql-grant.html)按实际序列区分。[SQLite](https://www.sqlite.org/autoinc.html) 用 `sqlite_sequence` 保存自增列的历史位置。[DuckDB](https://github.com/duckdb/duckdb/blob/main/src/function/table/system/duckdb_sequences.cpp) 通过 `duckdb_sequences()` 返回序列状态，尚未取过号时将 `last_value` 置空。

本库按 PostgreSQL 的直接查询方式返回 `last_value`、`log_cnt` 和 `is_called`。查询先按模式搜索路径解析对象，再核对编号和读取权限。只在执行时读取序列文件。尚未取过号时，返回起始值和 `false`。最后一批号码不足时，预留到按步长能取到的最后一个号码。修改步长后从该值继续计算。

**仍有差距**　[PostgreSQL 18.6 的序列实现](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/commands/sequence.c)会在写前日志中提前记录一批号码。本库持久化取号位置和预留范围，`log_cnt` 为 0，故障后继续取号的结果也可能不同。当时系统目录缺少三列，已在[后续复测](test-report.md#sequence-columns-20261225)中补齐。`CAT-15` 和 `PROTO-04` 保持部分实现。[序列会话状态](issue-review-r312-sequence-session-state-deferred.md)继续暂缓。

[使用和升级说明](MANUAL.md#sequence-read-20261225) · [验证范围](test-report.md#sequence-read-20261225) · [性能](performance-report-2026-10-30.md#sequence-read-20261225)

## 2026-12-25 · LATERAL 子查询需要读几次

[PostgreSQL 的执行计划](https://www.postgresql.org/docs/18/using-explain.html)展示了如何把内表结果保存起来供多次读取。[SQLite](https://www.sqlite.org/eqp.html#subqueries)区分需要外层值的子查询和可以独立求值的子查询。[DuckDB](https://duckdb.org/2023/05/26/correlated-subqueries-in-sql)介绍了如何把相关子查询改写为联表查询。

本库按列实际来自哪张表来判断。左边是单表，右边只取普通列时，独立的右表可以只读一次。如果还要输出左表的列，就逐行填入左表的原值。没有内表且只取左表列时，部分简单查询可以直接从左表返回结果。排序用的列可能和输出别名冲突时，保留两边各自的列。带关联筛选、锁定、抽样或函数调用的子查询不套用这项优化。

`QRY-02`、`QRY-03` 和 `PROTO-04` 保持部分实现。空表下避免调用函数的修复只覆盖已验证的相关表达式。当时读取序列报 `42P01`，已在[后续复测](test-report.md#sequence-read-20261225)中修复。本次未改动序列的会话状态。[测试结果](test-report.md#lateral-20261225) · [耗时和复测方法](performance-report-2026-10-30.md#lateral-20261225)

## 2026-12-25 · 数组切片、排序和查询结果的来源

[PostgreSQL 的切片](https://www.postgresql.org/docs/18/arrays.html#ARRAYS-ACCESSING)使用数组自身的下界。只要有切片，其他维度的单个下标也表示一段范围。[DuckDB 的列表](https://duckdb.org/docs/current/sql/functions/list)允许用负数从末尾计数。[SQLite 的 JSON 路径](https://www.sqlite.org/json1.html#path_arguments)从 0 开始。这里按 PostgreSQL 处理，保留原数组的实际下界进行计算，非空切片结果的每一维从 1 开始。

[PostgreSQL 的排序列](https://www.postgresql.org/docs/18/queries-order.html)、[SQLite 的排序规则](https://www.sqlite.org/lang_select.html#orderby)和 [DuckDB 的排序规则](https://duckdb.org/docs/current/sql/query_syntax/orderby)都支持用序号选取输出列。本库对没有 `FROM` 的普通标量查询也检查序号和别名，排序表达式出错时不会先执行输出中的写入函数。

[PostgreSQL 的 RowDescription](https://www.postgresql.org/docs/18/protocol-message-formats.html#PROTOCOL-MESSAGE-FORMATS-ROWDESCRIPTION)包含来源表编号和实际列号。现用绑定后的列追溯直接投影，覆盖同名局部查询、空结果和保持相同类型及长度的部分转换。跨库复核时，另外检查编号是否指向各自目录中的同一张表。

[PostgreSQL 的 LATERAL 子查询](https://www.postgresql.org/docs/18/queries-table-expressions.html#QUERIES-LATERAL)可以引用左边的表。PostgreSQL 18.6 在 `parse_clause.c` 里控制左表何时可见，在 `parse_target.c` 里从输出列追溯来源。[DuckDB](https://duckdb.org/docs/stable/sql/query_syntax/from#lateral-joins)还能自动识别这种引用。[SQLite 的列来源接口](https://www.sqlite.org/c3ref/column_database_name.html)区分直接读出的列和表达式。这里按 PostgreSQL 的规则，只在写了 `LATERAL` 的右侧子查询中加入左表，用实际引用的表和列生成客户端说明。已检查左侧是单表的 `CROSS JOIN LATERAL`，没有覆盖全部嵌套联表。

`TYPE-16`、`TYPE-19`、`QRY-01`、`PROTO-04` 保持部分实现。相关子查询、扩展协议报错时机和部分列信息仍有差异。参见[测试范围和失败记录](test-report.md#array-slices-20261225)及[性能对照](performance-report-2026-10-30.md#array-slices-20261225)。

## 2026-12-25 · 数组下标、切片和大数组写入

[PostgreSQL 18 的数组赋值](https://www.postgresql.org/docs/18/arrays.html#ARRAYS-MODIFYING)允许扩展一维数组。[切片实现](https://github.com/postgres/postgres/blob/REL_18_STABLE/src/backend/utils/adt/arrayfuncs.c)按行依次读取替换元素。[SQLite 的 json_set](https://www.sqlite.org/json1.html#jins)依次编辑 JSON 路径，[DuckDB 的 list_transform](https://duckdb.org/docs/current/sql/functions/list)对列表的每个元素应用表达式。本库采用 PostgreSQL 的下标和切片规则。同一列的多次写入依次生效，右侧表达式读原行。修改已有整数和字符数组中的单个值时，只重新编码这一个值。

[PostgreSQL 的 TOAST](https://www.postgresql.org/docs/18/storage-toast.html)为可能需要单独存放大字段的表准备关联存储。[SQLite](https://www.sqlite.org/fileformat2.html#pages)用溢出页存放过长的内容。本库在类型检查完成后判断是否创建大字段文件，沿用现有文件格式。固定宽度的整数也能组成长度可变的数组。

`TYPE-16`、`TYPE-19`、`STO-06` 均保持部分实现。跨表更新、嵌套域数组、清除最后一个空值后的二进制标记以及缺少大字段文件的旧表仍有限制。[结果和升级说明](test-report.md#array-update-20261225) · [计时](performance-report-2026-10-30.md#array-update-20261225)

## 2026-12-25 · 数组列中每个元素的类型和约束

[PostgreSQL 18 的数组](https://www.postgresql.org/docs/18/arrays.html)可用域作为元素类型。[列目录](https://www.postgresql.org/docs/18/catalog-pg-attribute.html)记录列的类型和数组维度信息。[二进制输入实现](https://github.com/postgres/postgres/blob/REL_18_STABLE/src/backend/utils/adt/arrayfuncs.c)只有在收发两端都是内置类型时才要求元素编号相同。[DuckDB 的列表](https://duckdb.org/docs/current/sql/data_types/list)也为所有元素指定共同类型。[SQLite 的存储类型](https://www.sqlite.org/datatype3.html)没有对应的域数组。

本库用 `pg_attribute.atttypid` 标识数组类型，通过 `pg_type.typelem` 找到域，再按基础类型存取每个值。整列的默认值和空值限制与元素的规则分开。二进制 `COPY` 使用接收端的基础类型解码，并执行接收端的约束。

在触发器中，[PostgreSQL 允许指定函数名称](https://www.postgresql.org/docs/18/sql-createtrigger.html)，[目录保存函数编号](https://www.postgresql.org/docs/18/catalog-pg-trigger.html)。[SQLite 的触发器](https://www.sqlite.org/lang_createtrigger.html)直接包含 SQL 语句。本库会保存显式给出的模式名，查找和复用触发器函数时区分不同模式的同名函数。仍按名称查找，尚未实现 PostgreSQL 的完整函数依赖管理。`CAT-18` 和 `FUNC-06` 保持部分实现。

普通表已支持按下标更新单个元素。把以数组为基础的域再组成数组仍有差距。`TYPE-16` 和 `TYPE-19` 保持部分实现。[测试结果](test-report.md#stored-domain-elements-20261225) · [读写对照](performance-report-2026-10-30.md#stored-domain-elements-20261225)

## 2026-12-25 · 以域为元素的数组

[PostgreSQL 创建域时登记对应的数组类型](https://github.com/postgres/postgres/blob/REL_18_STABLE/src/backend/commands/typecmds.c)，[转换数组时分别处理元素](https://github.com/postgres/postgres/blob/REL_18_STABLE/src/backend/parser/parse_coerce.c)。[DuckDB 的列表转换](https://github.com/duckdb/duckdb/blob/main/src/function/cast/list_casts.cpp)也把元素的转换与列表结构分开处理。[SQLite 的五类存储值](https://www.sqlite.org/datatype3.html)没有可直接对应的域数组。

本库为以常用内置标量为基础的域登记数组类型。在一次数组转换中复用基础类型的定义，每个元素仍单独检查约束。最初支持查询和返回二进制结果，后续已支持以标量域为元素的数组列。`TYPE-16` 和 `TYPE-19` 保持部分实现。[测试范围](test-report.md#domain-arrays-20261225) · [性能对照](performance-report-2026-10-30.md#domain-arrays-20261225)

## 2026-12-25 · 域的结果类型

[PostgreSQL 18](https://github.com/postgres/postgres/blob/REL_18_STABLE/src/backend/access/common/printtup.c) 发送列信息时取得域的基础类型和精度。[SQLite 的声明类型接口](https://www.sqlite.org/c3ref/column_decltype.html)主要用于直接读取表列，[DuckDB 的 C 接口](https://github.com/duckdb/duckdb/blob/main/src/include/duckdb.h)可以读取结果列的逻辑类型。

本库优先使用已经确定的列声明。若表达式只保留了带模式名的类型名称，则核对完整名称，从同一份类型定义读取基础类型、长度和精度。`TYPE-19` 保持部分实现。[当时的测试结果](test-report.md#domain-output-20261225) · [查询耗时](performance-report-2026-10-30.md#domain-output-20261225)

## 2026-12-25 · 选择函数和检查调用方式

[PostgreSQL 的选择规则](https://www.postgresql.org/docs/18/typeconv-func.html)先考虑参数类型完全匹配的函数，对尚未指定类型的字符串常量优先选择字符串类别。[模式查找顺序](https://www.postgresql.org/docs/18/ddl-schemas.html)决定相同声明中哪个可见。[SQLite](https://github.com/sqlite/sqlite/blob/master/src/callback.c)按名字和参数个数等条件比较函数。[DuckDB](https://github.com/duckdb/duckdb/blob/main/src/catalog/catalog_entry/schema_catalog_entry.cpp)通过模式中的目录项查找对象。

- 本库先读当前连接的查找顺序。若 `pg_catalog` 排在首位，指定的内置函数能完全匹配已知类型，且所有无类型的引号常量都对应首选类型 `text`，就能直接选中它。需要隐式转换、可能有更合适的同名函数或用户模式排在前面时，仍会查找并比较候选。枚举同名函数时直接构造目录路径，读取记录仍检查文件名、内容和参数声明。
- `initcap(text)` 和 `sqrt(numeric)`、`sqrt(double precision)` 按实际声明处理。已声明的标量函数在选出匹配项之后检查聚合或窗口语法。`sqrt` 仅在确认属于内置函数、不可变且输入为常量时才参与原有的常量计算。同名用户函数不参与这一步。
- `real`、`double precision`、`numeric` 及其数组的标准关键字不需要重新读取类型目录。调用方提供的类型声明仍优先。带引号的类型名、`float8` 等物理名称、限定名称和带精度的写法仍走原有查找流程。

`FUNC-01`、`FUNC-04`、`FUNC-05` 仍为部分实现。当时的域类型和数组问题见[测试记录](test-report.md#scalar-lookup-20261225)。[性能对照](performance-report-2026-10-30.md#scalar-lookup-20261225)

## 2026-12-25 · 字符串函数的参数和长文本处理

对照 [PostgreSQL 18 的字符串函数](https://www.postgresql.org/docs/18/functions-string.html)，为 `repeat`、`reverse`、`split_part`、`translate` 补充内置参数和结果类型。列类型尚未确定时，保留同名自定义函数的候选资格。确定类型后若没有匹配的函数，返回 `42883`。

- [PostgreSQL 的拆分实现](https://github.com/postgres/postgres/blob/REL_18_STABLE/src/backend/utils/adt/varlena.c)从左向右确定分隔符。取倒数第几段时，本库先检查分隔符的首字节是否在自身后面再次出现。若没有，匹配之间无法重叠，可以从末尾搜索。其他情况仍从左向右匹配。
- [PostgreSQL 的重复实现](https://github.com/postgres/postgres/blob/REL_18_STABLE/src/backend/utils/adt/oracle_compat.c)先检查结果大小。[DuckDB](https://github.com/duckdb/duckdb/blob/main/extension/core_functions/scalar/string/repeat.cpp)针对单字节直接填充，较长输入可复制已生成的内容。本库检查长度后一次分配输出空间，逐次复制已写入的前缀。
- [SQLite 的 replaceFunc](https://github.com/sqlite/sqlite/blob/master/src/func.c)在输入中查找要替换的子串。本库 `translate` 按单个字符替换。纯 ASCII 映射使用直接查表，其他映射先按首字节筛选，再比较完整字符，连续未修改的内容一起复制。

`FUNC-01`、`FUNC-04` 保持部分实现。其他函数的选择规则和求值时机仍需检查。[测试范围](test-report.md#string-transforms-20261225) · [长短文本对照](performance-report-2026-10-30.md#string-transforms-20261225)

## 2026-12-25 · 嵌套函数的返回类型和字符串截取

[PostgreSQL 的函数选择规则](https://www.postgresql.org/docs/18/typeconv-func.html)考虑可见模式和参数类型。[解析器](https://github.com/postgres/postgres/blob/REL_18_STABLE/src/backend/parser/parse_func.c)在同一调用上记录函数编号和结果类型。[SQLite](https://github.com/sqlite/sqlite/blob/master/src/resolve.c)按名称和参数个数查找函数。[DuckDB](https://github.com/duckdb/duckdb/blob/main/src/planner/binder/expression/bind_function_expression.cpp)先处理子表达式，再用其类型选择外层函数。

本库在一次解析中同时取得函数身份和结果类型。处理外层函数时，如果内层函数的声明已经确定，并且没有额外类型提示或独立的列类型信息，就直接使用该声明。不会为推断类型而执行函数，也不会在连接或语句间共享这次选择。

按照 [PostgreSQL 字符串函数说明](https://www.postgresql.org/docs/18/functions-string.html)检查 `left`、`right` 的参数，按截取方向寻找字符边界。测试涵盖普通 SQL、二进制参数、同名自定义函数和原生接口。[验证范围](test-report.md#nested-functions-20261225) · [计时方法](performance-report-2026-10-30.md#nested-functions-20261225)

`FUNC-01`、`FUNC-04` 保持部分实现。其他函数的参数匹配和执行时机仍需逐项核对。

## 2026-12-25 · 事务时间、命令时间和实时时间

[PostgreSQL 18](https://www.postgresql.org/docs/18/functions-datetime.html#FUNCTIONS-DATETIME-CURRENT)分别提供事务开始、命令开始和当前系统时间。[简单查询协议](https://www.postgresql.org/docs/18/protocol-flow.html)允许一条消息携带多条 SQL，消息内的 `statement_timestamp()` 保持一致。[DuckDB](https://duckdb.org/docs/2.0/sql/functions/timestamptz)也以事务开始时刻计算 `now()`。[SQLite](https://www.sqlite.org/lang_datefunc.html)则保证同一次 `sqlite3_step()` 内多次使用 `now` 取得相同值。

本库在接收命令时保存时间，嵌套执行沿用外层命令的时间。同一笔事务内的多个求值器读取相同的事务起点。`clock_timestamp()` 在真正执行时读取系统时钟。普通的内置函数可以共用注册信息。调用序列函数时仍读取当前求值器选择的数据库，用户自己注册的函数仍只在相应求值器上生效。

`FUNC-01` 和 `FUNC-04` 仍为部分实现。这里验证了指定时间函数的类型、时间来源和调用时机。没有覆盖全部日期时间函数、所有时间字面量和所有自定义函数属性。没有命令上下文的 C++ 调用仍使用构造求值器时保存的秒级 UTC 时间作为稳定值。[使用示例](MANUAL.md#transaction-clock-20261225) · [测试结果](test-report.md#transaction-clock-20261225)

## 2026-12-25 · 区分索引扫描和计数结果的行数

[PostgreSQL 18 的 EXPLAIN](https://www.postgresql.org/docs/18/sql-explain.html)区分节点的预计输出与执行时统计。[SQLite 的查询计划](https://www.sqlite.org/eqp.html)指出使用的索引和查找条件。[DuckDB](https://duckdb.org/docs/2.0/guides/meta/explain_analyze.html)在执行后列出各节点实际输出的行数。三者都能帮助判断查询在哪一步减少了数据量。

本库比较同一张表上的多个索引时，一次读取相关列的 `ANALYZE` 统计。每列仍分别检查类型、比较操作、可见性和表的版本。统计缺失或不可用时保留原来的选择规则。没有引入跨查询的执行计划缓存。

在已经估算过的整数索引路径上，文本和 JSON 计划沿用选择索引时计算的行数和代价。没有分组的 `StoredCount` 和 `StoredIntegerAggregate` 预计输出一行。运行后再报告索引是否生效。`OPT-05` 与 `OPT-16` 仍为部分实现。单独的普通索引可以跳过代价比较，多个条件的相关性、分页提前结束和分组数量还没有统一估算。计划格式也与 PostgreSQL 不同。[手册](MANUAL.md#scan-estimates-20261225) · [测试](test-report.md#scan-estimates-20261225) · [耗时](performance-report-2026-10-30.md#scan-estimates-20261225)

## 2026-12-25 · 比较多个整数索引

[PostgreSQL 18](https://www.postgresql.org/docs/18/row-estimation-examples.html)分别估算常见值和直方图覆盖的行数。[SQLite](https://www.sqlite.org/queryplanner.html)在多个索引可用时利用 `ANALYZE` 结果判断哪个索引通常能把查找范围缩得更小。[DuckDB](https://duckdb.org/docs/2.0/guides/performance/indexing.html)还按估计行数限制索引扫描，并建议查看实际执行计划。

本库对普通整数索引的范围条件分开计算常见值与剩余非空值，在直方图相邻分界值之间按整数区间覆盖比例估算。多个区间不能重复计算公共端点。候选索引的代价包括估计读取的行数和需要查找的键或范围数量。适用的无分组汇总可以比较整数主键范围和普通索引，直接按主键等值查询时仍优先使用主键。

带排序和行数限制的查询会保留完整范围。为旧格式索引预先列出的键最多 256 个。超过这个数量时，规划器会用原始范围估算代价。读取时仍检查全部条件，并读完排序键相同的一组记录。旧格式索引尝试完这批键后若仍找不到足够的匹配项，会改用完整扫描。

`OPT-05` 仍为部分实现。这一轮改进了整数范围估算，取代了上轮仅统计落入范围的直方图分界值的办法。统计缺失时保留原先的选择规则。这一版的 `EXPLAIN` 仍可能显示表的总行数，后续已改进[有代价估计的扫描](MANUAL.md#scan-estimates-20261225)。多个条件之间的相关性、数据在物理页上的分布和其他类型仍需改进。[使用示例](MANUAL.md#index-choice-20261225) · [对照数据](performance-report-2026-10-30.md#index-choice-20261225)

## 2026-12-25 · 按整数主键范围计数和汇总

[PostgreSQL 的 B 树](https://www.postgresql.org/docs/18/indexes-types.html)可以处理等值和范围条件。它还可以[先收集位置，再按表页读取](https://www.postgresql.org/docs/18/using-explain.html)。[SQLite](https://www.sqlite.org/queryplanner.html)说明了查到起点后如何顺序读取相邻索引项。[DuckDB](https://duckdb.org/docs/2.0/guides/performance/indexing.html)则根据预估的匹配数量判断是否考虑索引扫描。

本库现在可以先通过单列整数主键找出候选行，再按表中位置读取并汇总。对新增加的计数路径，如果统计直方图中至少一半的分界值落在查询范围内，会跳过这次范围查找。这个判断只用于选择读取方式。真正读取时还会检查内存预算、访问页数和事务可见性。不同汇总各有 `FILTER` 时，只有它们都约束同一列才能用这组条件缩小范围。读取后仍分别判断各个条件。

[`271c778f` 的计时](performance-report-2026-10-30.md#range-count-20261225)和[验证](test-report.md#range-count-20261225)覆盖部分无分组查询。`OPT-05` 和 `OPT-10` 仍为部分完成。仍需比较多个可用索引的代价，改善统计信息缺失时的选择，并支持更多输入类型。

## 2026-12-24 · 按页汇总和独立检查点

[PostgreSQL 18 的精确计数](https://www.postgresql.org/docs/18/functions-aggregate.html)需要扫描表或覆盖所有行的索引。[仅扫描索引](https://www.postgresql.org/docs/18/indexes-index-only-scans.html)时，能否跳过表页取决于事务可见性。[SQLite 的 Count 指令](https://www.sqlite.org/opcode.html#Count)区分精确计数与估计。[DuckDB](https://duckdb.org/docs/2.0/internals/vector.html)把一批值交给运算符处理。

本库使用现有的页扫描、快照和可串行化读取记录。在普通表上，纯计数可以按页累加可见行数，部分整数汇总和筛选可以共用同一页的副本。`OPT-10` 仍为部分实现，尚未统一分组、连接和窗口运算的批处理与内存管理。[操作示例](MANUAL.md#heap-batches-20261224) · [计时](performance-report-2026-10-30.md#heap-batches-20261224)

扩展协议单独执行 [`CHECKPOINT`](https://www.postgresql.org/docs/18/sql-checkpoint.html) 时，执行入口不再为它自动开启事务。存储层仍拒绝在同库存在活动用户事务时建立检查点。未改变既有事务，也没有补齐 PostgreSQL 的检查点并发和权限规则。`PROTO-03` 和 `WAL-05` 保留现有状态。[日志位置和回滚](test-report.md#heap-batches-20261224)

## 2026-12-24 · 减少查询前的重复解析

[PostgreSQL 18.6 的查询入口](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/tcop/postgres.c)先解析输入，再逐条分析和改写。[DuckDB](https://duckdb.org/docs/2.0/internals/overview.html)也将生成语法树和确定表名、列名及类型分开。[SQLite](https://www.sqlite.org/c3ref/prepare.html)把编译后的语句交给后续执行步骤。

本库在一次执行中共用未绑定的语法树，供系统表、集合运算、分组和窗口等检查读取。变量替换改变了语句时，按替换后的文本解析。出错的解析结果也只保留到这次执行结束。绑定器仍单独生成并持有自己的语法树。`SQL-01` 保持部分实现，协议层、条件表达式和部分按文本拆解语句的路径仍会重复解析。[协议与回滚测试](test-report.md#select-syntax-20261224) · [解析次数和响应时间](performance-report-2026-10-30.md#select-syntax-20261224)

## 2026-12-24 · 启动时复用表结构

[PostgreSQL 18.6](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/access/transam/xlogutils.c) 通过物理文件标识、文件分支和块号定位需要恢复的页。[SQLite](https://www.sqlite.org/fileformat2.html#walformat) 根据页号和提交位置查找有效页面。[DuckDB](https://github.com/duckdb/duckdb/blob/main/src/storage/wal_replay.cpp) 在回放时记录当前表，后续对该表的修改可以使用已有的目录项。

本库仍先核对表的物理编号和生命周期，再按恢复目标的当前表名复用表结构。每个数据库的回放最多保留 32 张表的定义，达到上限后下次遇到新表会清空再加载。大量表交替写入时收益可能较小。没有改变页面校验、日志格式、撤销顺序或索引重建规则。`WAL-05` 仍为部分实现。[恢复测试](test-report.md#redo-schema-20261224) · [计时](performance-report-2026-10-30.md#redo-schema-20261224)

## 2026-12-24 · COPY 写入单列整数主键

[PostgreSQL 18.6](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/commands/copyfrom.c) 在 `CopyMultiInsertBufferFlush` 中先写一批行，再逐行维护索引。[唯一性检查](https://www.postgresql.org/docs/18/index-unique-checks.html)与索引插入一起完成。[SQLite 的 ABORT](https://www.sqlite.org/lang_conflict.html) 撤销当前语句已写入的行。[DuckDB 的 ART 索引](https://duckdb.org/docs/2.0/guides/performance/indexing.html)也用于执行主键约束，批量导入时维护索引会增加开销。

本库为符合条件的整数主键保留逐键事务锁，在 B+ 树的同一次加锁内判断是否重复并插入。失败时只移除指向本次写入行的索引记录。仍按数据页记录日志，按行维护索引。缓冲字节的计算方式以及加锁时机与参考库不同。复合主键、文本主键和额外索引等仍需逐行写入。`DML-06` 和 `WAL-02` 保持部分实现。[验证范围](test-report.md#copy-keys-20261224) · [性能](performance-report-2026-10-30.md#copy-keys-20261224)

## 2026-12-24 · COPY 按页写入多行

[PostgreSQL 18.6 的 COPY](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/commands/copyfrom.c) 同时限制缓冲的行数和字节数，并在逐行触发器或易变表达式需要时逐行写入。[堆表写入代码](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/access/heap/heapam.c) 为同一页上的多条记录生成多行插入日志。[SQLite 的回滚日志](https://www.sqlite.org/atomiccommit.html) 保存修改前的页面，先在内存中修改副本。[DuckDB 的 Appender](https://github.com/duckdb/duckdb/blob/main/src/main/appender.cpp) 将输入积累到一定数量再写出。

本库在一份私有页副本中放入连续多行，先记录日志再发布修改。行位置、校验和、回滚和事务统计沿用既有规则。[测试](test-report.md#copy-pages-20261224)包括碎片页、写入中断和恢复。本库仍使用整页镜像，部分表和筛选条件需要逐行处理，不支持 PostgreSQL 的多行插入日志格式。`DML-06` 与 `WAL-02` 保持部分实现。

## 2026-12-24 · 减少数据页写入日志的字节数

[PostgreSQL 18](https://www.postgresql.org/docs/18/runtime-config-wal.html#GUC-WAL-COMPRESSION) 默认关闭压缩。[18.6 的写入代码](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/access/transam/xloginsert.c)在尝试压缩前可去掉页内空闲区，并比较额外记录头的开销。[SQLite](https://www.sqlite.org/fileformat2.html#walformat) 的每个 WAL 帧包含 24 字节头和一整页数据。[DuckDB](https://duckdb.org/docs/current/sql/statements/checkpoint) 可以根据日志大小自动执行检查点。后两种做法都没有直接解决本库同一数据页反复写入日志的问题。

本库提供可选的 PGLZ 压缩，保留原有的写入次数和恢复顺序。`WAL-02` 仍为部分实现。检查点后的首次整页写入规则、并发写入和日志文件格式仍有差异。[格式与限制](issue-wal-02-insertion-segments-audit.md) · [测试](test-report.md#wal-pglz-20261224)

## 2026-12-24 · 连接断开时清理临时表

[PostgreSQL 的临时表](https://www.postgresql.org/docs/18/sql-createtable.html)默认在会话结束时删除。[退出处理代码](https://github.com/postgres/postgres/blob/REL_18_STABLE/src/backend/catalog/namespace.c)先终止未完成事务，再启动清理事务。[SQLite](https://www.sqlite.org/tempfiles.html) 在关闭连接时删除临时数据库，[DuckDB](https://duckdb.org/docs/sql/statements/create_table) 在连接结束时删除该连接的临时表。

本库在回滚后释放[会话持有的应用锁](https://www.postgresql.org/docs/18/explicit-locking.html)，再取得数据库共享锁和目录写入权，避免清理临时表与创建普通表互相覆盖。同一个数据库的连接同时断开时，依次更新目录。[回归](../tests/disconnect_temp_ddl_protocol_e2e_test.py)检查临时表记录、普通表、未提交的插入和重启结果。`CAT-13` 保持部分支持。未恢复临时视图模块。[验证范围](test-report.md#disconnect-temp-20261224)

## 2026-12-24 · 批量导入时筛选行

[PostgreSQL 18 的 COPY](https://www.postgresql.org/docs/18/sql-copy.html) 允许用目标列筛选输入。[导入代码](https://github.com/postgres/postgres/blob/REL_18_STABLE/src/backend/commands/copyfrom.c)先转换字段并计算默认值，再检查条件，最后执行行级触发器。[SQLite 的 CSV 虚拟表](https://www.sqlite.org/csv.html)可以作为查询来源。[DuckDB](https://duckdb.org/docs/current/guides/file_formats/csv_import) 支持用 `INSERT ... SELECT` 读取 CSV。本库沿用 PostgreSQL 的执行顺序，直接在写入前筛选，不需要建立中间表。

`08db3ffd` 为普通表的客户端和文件导入增加 `WHERE`，并复用查询执行器对单个整数列的范围判断。`DML-06` 仍为部分支持，`PROGRAM`、`FREEZE` 和分区表导入仍有缺口。未改动[用户暂缓的响应与中断处理](deferred-scope.md)。[测试](test-report.md#copy-where-20261224) · [耗时](performance-report-2026-10-30.md#copy-where-20261224)

## 2026-12-24 · 内置数组转换与表权限回归

[PostgreSQL 的数组输入函数](https://github.com/postgres/postgres/blob/REL_18_STABLE/src/backend/utils/adt/arrayfuncs.c)按元素类型编号选择输入函数。[SQLite](https://www.sqlite.org/c3ref/get_auxdata.html)允许标量函数复用与参数相关的计算结果。[DuckDB](https://duckdb.org/docs/stable/internals/vector)把列表元素放在子向量里。本库现在只在一次数组转换中复用已确定的内置类型，避免把别的会话或后续查询的类型选择带进来。`PROTO-05` 保持部分支持。[测量结果](performance-report-2026-10-30.md#array-cast-20261224)

根据 PostgreSQL 的 [GRANT](https://www.postgresql.org/docs/18/sql-grant.html) 和 [REVOKE](https://www.postgresql.org/docs/18/sql-revoke.html) 规则，同一授权人先授予某一列的读取权限，随后授予整表读取权限，接收者应能读到所有列。本库复用现有权限文件和事务恢复流程，验证保存点和异常重启。`TXN-05` 保持部分支持。未扩展到多授权人或所有对象的权限存储。[测试范围](test-report.md#array-cast-20261224)

## 2026-12-24 · 查询参数中的二进制数组

在同一组 35 种内置数组中，可以通过二进制参数传入并原样读回的类型从 8 种增加到 35 种。多维数组、下标、空值和错误码已与 PostgreSQL 18.6 对照。`PROTO-05` 仍为部分支持，自定义类型和完整的日期、数值范围尚未验证。[示例](MANUAL.md#binary-array-params-20261224) · [测试](test-report.md#binary-array-params-20261224) · [计时](performance-report-2026-10-30.md#binary-array-params-20261224)

[PostgreSQL 的数组接收函数](https://github.com/postgres/postgres/blob/REL_18_STABLE/src/backend/utils/adt/arrayfuncs.c)先读取维度、下标和元素编号，再按声明逐个解码。[SQLite 的参数接口](https://www.sqlite.org/c3ref/bind_blob.html)能绑定一段二进制数据，[DuckDB 的列表向量](https://duckdb.org/docs/current/clients/c/vector)用偏移量、长度和子向量定位元素。本库在读取 PostgreSQL 消息时直接引用当前元素的字节，保留原有的 SQL 类型转换和结果输出。

## 2026-12-24 · 批量导入与触发器

普通表导入数据时，触发器可以在整批结束后读取所有成功写入的行。客户端和文件导入都已对照 PostgreSQL 18.6。客户端导入分区表仍不支持，`DML-06`、`CAT-18`、`PROTO-06` 保留部分完成。[示例](MANUAL.md#copy-triggers-20261224) · [测试](test-report.md#copy-triggers-20261224) · [耗时](performance-report-2026-10-30.md#copy-triggers-20261224)

[PostgreSQL 的导入实现](https://github.com/postgres/postgres/blob/REL_18_STABLE/src/backend/commands/copyfrom.c)在读取数据前调用语句级触发器，读完后处理排队的事件。本库沿用普通插入的处理顺序。[SQLite](https://www.sqlite.org/lang_createtrigger.html)只支持行级触发器。[DuckDB 的 Appender](https://duckdb.org/docs/current/data/appender)可以缓冲多行写入，本次只复用读取视图和触发器定义，仍逐行检查约束和写入。

## 2026-12-24 · Shift JIS、Big5 和韩文文件

`COPY` 可通过文件和客户端读写 SJIS、BIG5、EUC_KR 和 UHC。逐个对照 PostgreSQL 18.6 验证映射、反向编码选择和错误码。EUC_JP、EUC_TW、SHIFT_JIS_2004 等编码仍未支持，连接编码协商和 SQL 转码函数没有改变。`DML-06` 和 `PROTO-06` 仍为部分支持。[使用示例](MANUAL.md#copy-east-asia-20261224) · [测试](test-report.md#copy-east-asia-20261224) · [性能](performance-report-2026-10-30.md#copy-east-asia-20261224)

## 2026-12-24 · 客户端导出的写入次数

`COPY ... TO STDOUT` 可以在一次网络写入中发送多条完整消息。对照 PostgreSQL 18.6 核对文本、CSV、二进制和中途报错的逐行结果。`DML-06` 和 `PROTO-06` 仍为部分支持。`COPY BOTH`、`PROGRAM` 等功能未在这次补齐。[用法](MANUAL.md#copy-batch) · [测试](test-report.md#copy-send-20261224) · [性能](performance-report-2026-10-30.md#copy-send-20261224)

## 2026-12-24 · 中文文件导入导出

`COPY` 的文本和 CSV 格式新增 GBK、GB18030 和 EUC_CN。服务器文件和客户端传输均在 PostgreSQL 18.6 上交叉验证。`DML-06` 和 `PROTO-06` 保持部分支持。连接编码协商和 SQL 转码函数不在这次改动内。[用法](MANUAL.md#copy-gb-20261224) · [测试](test-report.md#copy-gb-20261224) · [性能](performance-report-2026-10-30.md#copy-gb-20261224)

## 2026-12-24 · 指定复制数据的编码

文本和 CSV 支持 27 种单字节编码。已核对文件、协议传输、错误回滚与重启恢复。多字节编码仍有缺口，`DML-06` 和 `PROTO-06` 保持部分支持。连接启动时的编码协商未变，`PROTO-11` 状态不变。[用法](MANUAL.md#copy-encoding-20261224) · [测试](test-report.md#copy-encoding-20261224) · [性能](performance-report-2026-10-30.md#copy-encoding-20261224)

## 2026-12-24 · 分页排序和时间列统计

已对照 PostgreSQL 18.6 检查长短行混排、空值顺序、偏移量、二进制结果和保存点回滚。
时间列统计另与修改前的完整统计文件逐字节比较。`OPT-04` 和 `OPT-10` 仍为部分支持。
[全量回归及失败清单](test-report.md#regression-20261224) · [耗时和临时文件写入量](performance-report-2026-10-30.md#sort-stats-20261224)

## 2026-12-24 · 批量导入时复用域检查表达式

文本、CSV 和二进制导入可在同一条语句内复用域检查表达式。不同整数位宽、空值、数组和带序列调用的检查已与 PostgreSQL 18.6 对照。`DML-06` 和 `PROTO-06` 仍为部分支持。[测试](test-report.md#domain-syntax-20261224) · [性能](performance-report-2026-10-30.md#domain-syntax-20261224)

## 2026-12-15 · 二进制复制自定义域

`COPY` 已支持以整数、文本和整数数组为基础类型的域，并验证了继承约束、同一行多个错误的报告顺序和重启恢复。以域为元素的数组和 XML 等类型仍有差距。`DML-06` 和 `PROTO-06` 保持部分支持。[手册](MANUAL.md#copy-binary-domain) · [测试](test-report.md#copy-domain-20261215) · [耗时](performance-report-2026-10-30.md#copy-domain-20261215)

## 2026-12-13 · 网络地址的二进制复制

`inet`、`cidr`、`macaddr`、`macaddr8` 及其数组已通过与 PostgreSQL 18.6 的双向文件测试。二进制 `COPY` 支持的数组元素类型从 25 种增加到 29 种。当时自定义域和 XML 列还不支持二进制复制，`DML-06` 和 `PROTO-06` 仍为部分支持。[用法](MANUAL.md#copy-binary-network) · [测试](test-report.md#copy-network-20261213) · [性能](performance-report-2026-10-30.md#copy-network-20261213)

## 2026-12-13 · 几何数据的二进制复制

二进制 `COPY` 已覆盖七种内置几何类型及其数组。有限点坐标、开放和闭合路径、指定下标的数组均有文件和协议测试。非有限点坐标、自定义域和其他尚未支持的列类型仍有差距。`DML-06` 和 `PROTO-06` 仍为部分支持。[用法](MANUAL.md#copy-binary-geometry) · [正确性](test-report.md#copy-geometry-20261213) · [性能](performance-report-2026-10-30.md#copy-geometry-20261213)

## 2026-12-13 · 表和查询导出的时间与几何数据

整表导出文本和 CSV 时，时间使用会话时区，点坐标保留括号。已与 PostgreSQL 18.6 对照七种几何类型、夏令时与跨时区读回。几何类型的二进制复制和其他未覆盖的类型仍有缺口，`DML-06`、`PROTO-06` 保持部分支持。[测试](test-report.md#copy-output-20261213) · [性能](performance-report-2026-10-30.md#copy-output-20261213)

## 2026-12-13 · 查询结果写入服务器文件

管理员可将只读查询以文本、CSV 或二进制格式写入绝对路径。已核对文件内容、普通和预编译请求、错误码、事务回滚和重启后的数据。修改数据并返回行的查询、锁定行的查询和更多二进制类型仍待支持。`DML-06`、`PROTO-06` 仍为部分支持。[用法](MANUAL.md#copy-query-file) · [测试](test-report.md#copy-query-file-20261213) · [耗时](performance-report-2026-10-30.md#copy-query-file-20261213)

## 2026-12-13 · 查询多维数组

普通表的整数和文本数组可以直接按元素输出二进制结果。读取时保留下标、空值和转义字符。实测 18 种内置数组的 2,304 行数据与 PostgreSQL 18.6 一致。其他类型和用户自定义类型的完整输入输出仍待核对，`PROTO-05` 维持部分完成。[测试](test-report.md#stored-array-query-20261213) · [查询耗时](performance-report-2026-10-30.md#stored-array-query-20261213)

## 2026-12-13 · 带数组的二进制复制

普通表和客户端可交换 18 种内置数组，查询可以按二进制格式导出到客户端。已检查多维下标、空值、字段长度、失败回滚与重启恢复。其他元素类型、自定义域、`PROGRAM`、`FREEZE` 和完整双向复制仍有差距。`DML-06` 和 `PROTO-06` 保持部分完成。[类型与限制](MANUAL.md#copy-binary-arrays) · [测试](test-report.md#copy-binary-arrays-20261213) · [性能](performance-report-2026-10-30.md#copy-binary-array-cost-20261213)

## 2026-12-12 · 二进制复制

普通表可在服务器文件和客户端之间传输所支持的标量，查询结果可以按二进制格式导出到客户端。该版本尚未支持数组。自定义域、更多类型、`PROGRAM`、`FREEZE` 及完整双向复制仍有差距。`DML-06` 与 `PROTO-06` 保持部分完成。[类型与限制](MANUAL.md#copy-binary) · [测试](test-report.md#copy-binary-20261212) · [性能](performance-report-2026-10-30.md#copy-binary-cost-20261212)

## 2026-12-12 · 文本导入核对列名

服务器文件和客户端都能在文本导入时核对列名和顺序，识别跨消息的换行、转义和结束标记。`DML-06` 与 `PROTO-06` 保持部分完成，更多字符编码和完整的双向复制仍未支持。[测试](test-report.md#copy-text-input-20261212) · [性能](performance-report-2026-10-30.md#copy-text-cost-20261212)

## 2026-12-12 · 复制服务器上的 CSV 文件

`DML-06` 和 `PROTO-06` 保持部分完成。普通表的文件复制可以指定列顺序、CSV 或文本格式，导入 CSV 时可以核对列名、处理默认值和限制跳过的坏行数。省略选项和列清单时沿用本库原有格式。仍不支持执行外部程序或把查询结果直接写入服务器文件。[示例](MANUAL.md#copy-csv-files) · [测试](test-report.md#copy-csv-files-20261212) · [性能](performance-report-2026-10-30.md#copy-csv-files-cost-20261212)

## 2026-12-12 · 批量导入与失败回滚

`COPY FROM STDIN` 和服务器文件导入沿用整条语句的回滚机制，减少重复复制事务锁的开销。服务器文件复制也会给客户端返回实际行数。二进制复制、服务器文件格式和完整保存点语义仍有差距。`DML-06`、`TXN-05`、`PROTO-06` 保持部分完成。[测试](test-report.md#copy-batch-20261212) · [性能](performance-report-2026-10-30.md#copy-batch-cost-20261212)

## 2026-12-12 · 带地区名的时间输入

`TYPE-06` 和 `PROTO-04` 保持部分完成。现在可以用带日期的地区时间查询 `TIMETZ` 列，传入文本参数，或在当前连接的时区下写入。仍缺少完整的 PostgreSQL 时区缩写表、日期输入语法和超大 POSIX 偏移支持。[测试与差异](test-report.md#timetz-zones-20261212) · [查询耗时](performance-report-2026-10-30.md#timetz-zones-cost-20261212)

## 2026-12-12 · 按数值查找相隔很远的编号

普通单列整数索引支持按数值查找区间，正向或反向读完同一编号的全部记录。范围很宽但实际记录很少时，可跳过不存在的编号。按批次翻页仍需为下一批重新查找索引。大范围的成本估计、跨列索引组合和一般排序计划选择仍有差距。`IDX-03`、`OPT-01` 保持部分实现。[测试](test-report.md#signed-secondary-range-20261212) · [性能](performance-report-2026-10-30.md#signed-secondary-range-cost-20261212)

## 2026-12-12 · 按整数顺序查找足够的记录

第一排序列有完整的单列整数索引时，可以按数值顺序查找，读完满足翻页要求的最后一组。支持正序和倒序、附加筛选、同一编号再按其他列排序以及保留并列结果。在 `309e3727` 中，索引仍按十进制文本存放编号，尚不能直接沿索引按数值顺序跳过大段空缺。通用的排序计划选择也仍有差距。`IDX-03`、`OPT-01` 保持部分实现。[测试](test-report.md#ordered-secondary-page-20261212) · [性能](performance-report-2026-10-30.md#ordered-secondary-page-cost-20261212)

## 2026-12-12 · 按指定编号筛选、排序和翻页

普通单表查询可以从 `IN`、短范围和每个 `OR` 分支都限定的整数列中找出需要读取的编号，通过完整的单列索引取回记录。多个分支涉及同一编号时只读取一次，仍按原条件筛选。此时仍缺任意条件推导及跨列索引组合。`IDX-03`、`OPT-01`、`OPT-03` 保持部分实现。[测试](test-report.md#select-secondary-keys-20261212) · [性能](performance-report-2026-10-30.md#select-secondary-keys-cost-20261212)

## 2026-12-12 · 通过整数索引找出各项统计需要的记录

普通单表可以按一个整数列筛选，直接算合计或按其他列分组。适用的无分组统计可合并各项 `FILTER` 所需的编号。多个索引都有列统计时，会比较预计匹配行数和查找次数。通用的索引组合、跨列相关性与完整成本估算仍有差距。`QRY-07`、`IDX-03`、`OPT-01`、`OPT-05` 保持部分实现。[测试](test-report.md#aggregate-secondary-keys-20261212) · [耗时](performance-report-2026-10-30.md#aggregate-secondary-keys-cost-20261212)

## 2026-12-12 · 用普通索引查找待汇总的批次

普通单表可以通过完整的单列整数 B 树查找小批编号，再汇总同一编号的重复行。支持适用的 `IN`、短范围和可安全提前判断的编号条件。小计缺少编号、条件匹配真实空值、快照或资源不适用时走常规路径。非唯一整数索引上的连续有序扫描和通用索引组合仍有差距。`QRY-07`、`IDX-03` 和 `OPT-01` 保持部分实现。[测试](test-report.md#grouped-secondary-keys-20261212) · [耗时](performance-report-2026-10-30.md#grouped-secondary-keys-cost-20261212)

## 2026-12-12 · 扫描时筛选整数分组编号

适用的单表扫描可以在确认行可见后、读长字段前执行简单的整数分组条件。重复值、空值及含有同一个分组键的小计继续使用原有汇总。非唯一索引上的有序分组、其他类型和一般表达式的提前筛选仍有差距。`QRY-07`、`OPT-01`、`STO-06` 保持部分实现。[测试](test-report.md#grouped-heap-filter-20261212) · [耗时](performance-report-2026-10-30.md#grouped-heap-filter-cost-20261212)

## 2026-12-12 · 按编号范围读取后再汇总

适用的单列整数主键分组可以完整读取指定范围，再判断合计及处理排序、偏移和截取。数据页覆盖过广、超过工作内存或索引与快照无法核对时回到表扫描。非唯一索引上的有序分组和通用查询成本选择仍有差距。`QRY-07` 和 `OPT-01` 保持部分实现。[测试](test-report.md#grouped-index-range-20261212) · [耗时](performance-report-2026-10-30.md#grouped-index-range-cost-20261212)

适用的普通单表分组也支持 `FETCH FIRST ... WITH TIES`。按合计排序时，如果几组和最后选中的组并列，会一起返回。该能力属于 `QRY-06`，仍为部分实现。[测试](test-report.md#grouped-index-range-20261212)

## 2026-12-12 · 整数分组条件与索引分页

支持在汇总前应用简单整数分组键条件。单列整数主键的适用分页查询可以同时利用 `WHERE` 和 `HAVING` 中的范围。通用表达式、更多数据类型和非唯一键的有序流式分组仍有差距，`QRY-07` 和 `OPT-01` 保持部分实现。[测试](test-report.md#grouped-integer-having-20261212) · [耗时](performance-report-2026-10-30.md#grouped-integer-having-cost-20261212)

## 2026-12-12 · 分组布尔条件及其参数

受支持的普通分组现在处理布尔列、空值和常量条件，并在 Parse 时推断可确定的布尔参数。适用的布尔分组键可以在汇总前筛选。通用表达式和多种分组规则的提前筛选仍有差距，`QRY-07` 和 `PROTO-04` 保持部分实现。[测试](test-report.md#grouped-boolean-having-20261212) · [耗时](performance-report-2026-10-30.md#grouped-boolean-having-cost-20261212)

## 2026-12-12 · 分组筛选保留整数类型

混合时间类型的检查会推迟到可以确定列类型时。适用的 `HAVING` 整数算式从分组键或汇总结果取值，按声明的宽度计算。通用的分组筛选提前执行仍有差距。`QRY-07` 和 `FUNC-02` 保持部分实现。[测试](test-report.md#grouped-arithmetic-20261212) · [耗时](performance-report-2026-10-30.md#grouped-arithmetic-cost-20261212)

## 2026-12-12 · 只读取需要返回的主键分组

受支持的单表分组可按一个整数主键读取排序所需的前几组。涉及 `HAVING`、分组小计或索引无法安全服务当前快照时，仍使用常规分组。多列和非唯一分组的通用有序执行尚有缺口，`QRY-07`、`OPT-01` 保持部分实现。[测试](test-report.md#grouped-primary-page-20261212) · [耗时](performance-report-2026-10-30.md#grouped-primary-page-cost-20261212)

## 2026-12-12 · 完整主键分组与字段读取

适用的主键分组可以在结果、`HAVING`、相关子查询中使用同一行的字段。满足条件的普通整数主键分组可以省去多余的分组比较，并跳过查询用不到的长文本。延迟主键、视图依赖和通用唯一索引判断仍有缺口，`QRY-07` 和 `OPT-01` 保持部分实现。[测试](test-report.md#grouped-primary-key-20261212) · [耗时](performance-report-2026-10-30.md#grouped-primary-key-cost-20261212)

## 2026-12-12 · 扫描复用已确认的列位置

适用的物理扫描、分组和延后取列的排序把列选择移到扫描启动时。读取多个变长列时复用同一行的目录检查。`QRY-01`、`QRY-07` 和 `STO-06` 保持部分实现。PostgreSQL 的变长值布局和通用投影仍有差距。[测试](test-report.md#bound-row-projection-20261212) · [耗时](performance-report-2026-10-30.md#bound-row-projection-cost-20261212)

## 2026-12-12 · 单表整数分组采用列投影

普通单表上，仅用有符号整数列的适用分组可以避开同一行中未使用的变长值。已有的分组批次和临时文件支持在 `work_mem` 较小时继续使用。`QRY-07` 和 `FUNC-02` 保持部分实现。通用分组仍按行求值，和 PostgreSQL 的计划选择以及 DuckDB 的批量执行都有差距。[测试](test-report.md#stored-group-projection-20261212) · [耗时](performance-report-2026-10-30.md#stored-group-projection-cost-20261212)

## 2026-12-12 · 整数算式可随单表汇总求值

普通单表的适用汇总可以直接计算有符号整数算式，例如 `SUM(qty*price)`，并按每个运算的声明类型检查范围。`FUNC-02` 和 `QRY-07` 保持部分实现。分组、窗口、去重和需要通用类型转换的汇总还有各自的执行成本。[测试](test-report.md#stored-integer-expression-20261212) · [耗时](performance-report-2026-10-30.md#stored-integer-expression-cost-20261212)

## 2026-12-12 · 直接扫描可汇总文本长度

受支持的单表汇总能读取所需文本列，按内置函数规则计算字符数或字节数。同名自定义函数、其他输入类型和行级策略交给现有执行器。`FUNC-02` 和 `QRY-07` 保持部分实现。外置文本的字节长度还需要取回文本，任意表达式仍由通用汇总计算。[测试](test-report.md#stored-text-length-20261212) · [耗时](performance-report-2026-10-30.md#stored-text-length-cost-20261212)

## 2026-12-12 · 整数汇总直接读取物理列

普通单表的全表汇总可以在已有的扫描、行可见性检查和计数逻辑上归约整数。普通和扩展查询均可使用。类型、空值、过滤及错误由对照测试复核。`FUNC-02` 和 `QRY-07` 保持部分实现，普通分组和任意表达式仍使用通用执行器。[测试](test-report.md#stored-integer-aggregate-20261212) · [耗时](performance-report-2026-10-30.md#stored-integer-aggregate-cost-20261212)

## 2026-12-12 · 数据页可以成组计算 Fletcher-16

新实现保留自有数据页校验格式，并用 SSE2 成组计算字节和及位置加权和。已核对边界、损坏判定及两版本互读。`STO-03` 和 `WAL-06` 保持部分实现。PostgreSQL 页格式及在线校验覆盖还有差距。[测试](test-report.md#heap-page-fletcher-20261212) · [耗时](performance-report-2026-10-30.md#heap-page-fletcher-cost-20261212)

## 2026-12-12 · B 树索引使用快速 CRC32C

索引页按已有格式和范围计算校验，使用计算能力适合当前机器的实现。逐字节对照覆盖仅校验页内容的格式和计入页号的格式。`WAL-06` 保持部分实现。其他元数据的校验覆盖、在线校验和切换工具还待完成。[测试](test-report.md#btree-page-checksum-20261212) · [耗时](performance-report-2026-10-30.md#btree-page-checksum-cost-20261212)

## 2026-12-12 · 事务写入后仍可按整数主键读取关联子查询

已绑定的等值子查询可先用整数主键索引定位，再按当前读视图检查记录。索引无法确认时，回到同一读视图扫描。覆盖 `MERGE ... RETURNING`、此前事务写入、较早的读视图、空值、长文本和恢复。`DML-04`、`DML-05` 和 `OPT-06` 保持部分实现。任意关联条件改写为连接和按键缓存结果还待完成。[测试](test-report.md#merge-returning-index-20261212) · [耗时](performance-report-2026-10-30.md#merge-returning-index-cost-20261212)

## 2026-12-12 · 合并返回列表可执行标量子查询

普通 `MERGE ... RETURNING` 可执行受测的关联子查询，子查询可引用旧值、新值、来源列和动作名。对照覆盖数组子查询、零行与多行结果、数据写入型 `WITH`、子查询权限、读视图、两种协议及重启恢复。合并写入视图和分区目标仍有差距。`DML-04`、`DML-05`、`QRY-13` 和 `FUNC-06` 保持部分实现。[测试](test-report.md#merge-returning-subquery-20261212) · [耗时](performance-report-2026-10-30.md#merge-returning-subquery-cost-20261212)

## 2026-12-12 · 合并的操作名称可参与返回表达式计算

普通 `MERGE ... RETURNING` 的受测标量函数、条件表达式和数组可读取当前结果的动作名。零行结果也可在执行前声明类型。已核对普通与扩展协议、动作之间的隔离、返回表达式报错后的原子回滚和重启恢复。`DML-04`、`DML-05` 和 `FUNC-06` 保持部分实现。[测试](test-report.md#merge-action-expression-20261212) · [耗时](performance-report-2026-10-30.md#merge-action-expression-cost-20261212)

## 2026-12-12 · 逐条读取没有匹配来源的合并目标

普通持久目标及普通继承目标的 `WHEN NOT MATCHED BY SOURCE` 已接入函数的按需读取。通过来源为空、匹配但跳过更新、索引转为扫描、并发改值、保存点和重启恢复对照。`DML-04`、`DML-05` 和 `FUNC-06` 保持部分实现。[测试](test-report.md#merge-by-source-demand-20261212) · [耗时](performance-report-2026-10-30.md#merge-by-source-demand-cost-20261212)

分区目标另行复测。PostgreSQL 18.6 可通过 `CREATE TABLE ... PARTITION OF` 创建分区，并通过父表的合并移动、删除和新增记录。本库的相同建表语句返回 `0A000`，因为独立子表还不能共享父表持有的分区数据。普通继承表的读取优化只适用于其父子表各有存储的布局。[PostgreSQL 分区表](https://www.postgresql.org/docs/18/ddl-partitioning.html)

本条对照时，返回动作名支持独立的 `RETURNING merge_action()`。随后将该动作名接入了返回表达式求值。[更新的测试](test-report.md#merge-action-expression-20261212)

## 2026-12-12 · 函数中的合并可按索引查找继承表的目标

普通继承目标的每张表可独立使用整数主键或完整的普通整数索引，也可改用快照扫描。已验证父表与子表的同值记录、没有索引的子表、部分索引、扫描前已处理的记录、`ONLY` 和并发改键。范围连接和分区目标仍有差距。`DML-04`、`DML-05` 和 `FUNC-06` 保持部分实现。[测试](test-report.md#merge-inherited-index-20261212) · [耗时](performance-report-2026-10-30.md#merge-inherited-index-cost-20261212)

## 2026-12-12 · 函数中的合并可提早停止读取继承表

函数可在普通父表和子表上按需读取合并目标。通过多重继承、父子表同值记录、子表生成列、并发加锁及恢复对照。分区目标仍有差距。`DML-04`、`DML-05` 和 `FUNC-06` 保持部分实现。[测试](test-report.md#merge-inherited-demand-20261212) · [耗时](performance-report-2026-10-30.md#merge-inherited-demand-cost-20261212)

## 2026-12-12 · 函数中的合并可提早停止目标表扫描

普通持久目标表可按需扫描，包括索引查找退回扫描和一般连接条件。读完目标后，后续来源复用同一个快照。通过跳过行、重复目标、并发改键和恢复对照。密集索引范围逐条读取和分区目标的按需扫描仍有差距。`DML-04`、`DML-05` 和 `FUNC-06` 保持部分实现。[测试](test-report.md#merge-heap-demand-20261212) · [耗时](performance-report-2026-10-30.md#merge-heap-demand-cost-20261212)

## 2026-12-12 · 函数中的合并可按普通整数列索引查找一组目标

主键之外的整数等值条件可通过完整的普通 B 树索引定位一组目标，按语句快照过滤并保留重复值的全部候选。索引覆盖范围大、并发写入导致索引与快照不同、以及需要扫描空值的场景仍使用快照扫描。`DML-04`、`DML-05` 和 `FUNC-06` 保持部分实现。[测试](test-report.md#merge-secondary-demand-20261212) · [耗时](performance-report-2026-10-30.md#merge-secondary-demand-cost-20261212)

## 2026-12-12 · 函数中的合并可直接确认部分缺失编号

目标整数主键在当前索引中缺失时，如果能证明索引覆盖语句读视图，合并可跳过目标表扫描。当前事务改写的旧编号由修改记录定位，再验证旧行可见性。较旧读视图、重叠事务和无法确认的索引结果仍使用快照扫描。`DML-04`、`DML-05` 和 `FUNC-06` 保持部分实现。[测试](test-report.md#merge-missing-key-20261212) · [耗时](performance-report-2026-10-30.md#merge-missing-key-cost-20261212)

## 2026-12-12 · 函数中的合并按需查找目标主键

目标使用单个整数主键、来源按需读取且无 `WHEN NOT MATCHED BY SOURCE` 分支时，已验证可以直接读取语句开始时可见的目标。一般连接、并发事务修改的旧版本与非主键的逐条查找仍有差距。`DML-04`、`DML-05` 和 `FUNC-06` 保持部分实现。[测试](test-report.md#merge-target-demand-20261212) · [耗时](performance-report-2026-10-30.md#merge-target-demand-cost-20261212)

## 2026-12-12 · 函数中的合并按需读取多张来源表

直接用普通持久表做内连接或交叉连接时，函数收到第二条合并结果后停止读取。已核对多层连接、空来源、行级安全、并发事务读视图、保存点与重启恢复。带行级策略的来源和混合查询来源仍走原有读取路径。`DML-04`、`DML-05` 和 `FUNC-06` 保持部分实现。[测试](test-report.md#merge-join-demand-20261212) · [耗时](performance-report-2026-10-30.md#merge-join-demand-cost-20261212)

## 2026-12-12 · 函数中的合并按需读取直接引用的来源表

当前格式的普通持久来源表可以逐条读取，合并结果达到两条即关闭游标。已核对来源数组、行级安全策略、并发事务读视图和重启恢复。逐条读取随后也覆盖了符合条件的多张来源表。`DML-04`、`DML-05` 和 `FUNC-06` 保持部分实现。[测试](test-report.md#merge-table-demand-20261212) · [耗时](performance-report-2026-10-30.md#merge-table-demand-cost-20261212)

## 2026-12-12 · 函数中的合并按需读取单个查询来源

受测的普通持久表可以逐条消费直接子查询或外层 `WITH` 的结果。来源第三行报错时，已有两条合并结果的调用先报多行错误。写入型 `WITH` 仍执行所有写入。随后又支持直接引用的普通来源表多行报错时提前结束读取。`DML-04`、`DML-05`、`QRY-13` 和 `FUNC-06` 保持部分实现。[测试](test-report.md#merge-source-demand-20261212) · [耗时](performance-report-2026-10-30.md#merge-source-demand-cost-20261212)

## 2026-12-12 · 合并按需生成 `RETURNING INTO` 的结果

可按行加锁的持久表已接入按需匹配和写入，包括受测的 `WITH` 来源、混合动作和没有匹配来源的删除。结果达到两条时停止加锁、动作与返回值计算。来源和候选目标仍在执行前准备，临时表和行级安全策略等执行路径仍有差距。`DML-04`、`DML-05`、`CAT-18` 和 `FUNC-06` 保持部分实现。[测试](test-report.md#merge-returning-demand-20261212) · [耗时](performance-report-2026-10-30.md#merge-returning-demand-cost-20261212)

当时用 `generate_series(1,4)` 调用序列的对照，旧版计算四行来源并执行两次合并动作。PostgreSQL 18.6 的嵌套循环计划各执行两次。受测的单个查询来源已在随后补齐按需读取。[来源测试](test-report.md#merge-source-demand-20261212)

## 2026-12-12 · 触发器中的查询按自身要求读完结果

修复外层 `RETURNING INTO` 限制触发器内独立查询的问题。已对照插入、更新和删除的行级触发器、单行更新的语句级触发器、显式 `LIMIT` 和 `SELECT INTO`。`CAT-18` 与 `FUNC-06` 保持部分实现。[测试](test-report.md#nested-trigger-read-demand-20261212) · [耗时](performance-report-2026-10-30.md#nested-trigger-read-demand-cost-20261212)

## 2026-12-12 · 直接插入和更新在读完结果后执行语句级 `AFTER`

修复普通表直接插入和单表更新的提前结束行为。函数收到第二条结果时只处理已排队的行级触发器。读完结果时，语句级触发器可访问完整的改动记录。`CAT-18`、`DML-05` 和 `FUNC-06` 保持部分实现。冲突转更新的语句级事件和带来源连接的写入仍有缺口。[测试](test-report.md#returning-trigger-end-20261212) · [耗时](performance-report-2026-10-30.md#returning-trigger-end-cost-20261212)

## 2026-12-12 · 单表删除按需生成 `RETURNING INTO` 结果

未启用行级安全策略的普通非分区表已将直接删除接入两行读取。测试覆盖已处理与未处理行上的外键、并发行锁、删除后用同一主键写入，以及行级和语句级触发器。`DML-05` 和 `FUNC-06` 保持部分实现。带 `USING` 的删除、跨分区或继承表的删除、视图和行级安全策略仍需接入这一规则。[测试](test-report.md#delete-returning-demand-20261212) · [耗时](performance-report-2026-10-30.md#delete-returning-demand-cost-20261212)

同轮还用三个输入分别复测了直接插入和更新。两种操作均报 `P0003`，本库当时分别执行一次语句级 `AFTER` 触发器，PostgreSQL 18.6 两种操作均未执行。该行为已在随后修复。[插入和更新回归](test-report.md#returning-trigger-end-20261212)

## 2026-12-12 · 单表更新按需生成 `RETURNING INTO` 结果

普通目标表的直接 `UPDATE` 在第二条返回记录后停止筛选、加行锁和写入。已验证另一个事务锁住第三条记录时可以先报 `P0003`。支持范围包括未启用行级安全策略的非分区表。`DML-05` 和 `FUNC-06` 保持部分实现，带来源连接的更新及其他执行路径仍有待接入。该次对照复现的单表删除外键错误顺序已在随后修复。[测试](test-report.md#update-returning-demand-20261212) · [耗时](performance-report-2026-10-30.md#update-returning-demand-cost-20261212)

## 2026-12-12 · 直接插入的 `RETURNING INTO` 只需求两条结果

普通表直接插入已按需读取 `VALUES` 和查询来源，并在第二条实际返回记录后停止。已对照冲突动作、行级触发器、序列及返回表达式错误。`DML-01` 和 `FUNC-06` 保持部分实现。函数内 `EXCEPTION` 处理块仍有差距，新旧本库都会将 `P0003` 向外传播。[测试](test-report.md#insert-returning-demand-20261212) · [耗时](performance-report-2026-10-30.md#insert-returning-demand-cost-20261212)

## 2026-12-12 · 按主键定位后执行同一子查询的其他条件

普通单表的相关子查询可用同类型整数等值定位单列主键，原有筛选器继续核对数量和状态等条件。已验证普通、扩展协议以及参数和较早的事务读视图。通用的相关子查询改写及按键保存结果仍有待实现，`OPT-06` 保持部分实现。[测试](test-report.md#correlated-filter-20261212) · [耗时](performance-report-2026-10-30.md#correlated-filter-cost-20261212)

## 2026-12-12 · 空编号跳过主键查找

同类型整数等值子查询可跳过空编号导致的表读取。查非空编号时，已有的关系锁和表结构可以直接交给索引读取，仍会核对快照和匹配行。`OPT-06` 保持部分实现，通用的相关子查询改写及按键保存结果仍有待实现。[测试](test-report.md#correlated-null-key-20261212) · [耗时](performance-report-2026-10-30.md#correlated-null-key-cost-20261212)

## 2026-12-12 · 同一执行内重用按整数主键查找的子计划

普通单表的整数主键等值查询可换用新的外层值重开原有计划。每次打开时仍检查快照是否允许查索引。此项覆盖简单输出和受测的 `EXISTS`，任意相关子查询改写和结果记忆仍有待实现。`OPT-06` 保持部分实现。[测试](test-report.md#correlated-reuse-20261212) · [耗时](performance-report-2026-10-30.md#correlated-reuse-cost-20261212)

## 2026-12-12 · 删除旧版遗留定义时保留其他函数

普通标量函数已验证目录行缺失和编号复用后的按签名删除，以及在目录归属明确时刷新过时的函数体和属性。仍需处理无法确认归属的记录及更广的依赖关系。`CAT-03`、`FUNC-05` 和 `TXN-05` 保持部分实现。[测试](test-report.md#routine-old-catalog-20261212) · [耗时](performance-report-2026-10-30.md#routine-old-catalog-cost-20261212)

## 2026-12-12 · 函数的系统目录随事务保存和恢复

普通标量函数的创建、替换、改名、移到其他模式和删除均已核对正常提交及异常重启后的目录。还核对了保存点恢复和从旧版文件迁移后的删除。任意函数依赖和完整的系统目录查询仍有缺口。`CAT-03`、`FUNC-05` 和 `TXN-05` 保持部分实现。[测试](test-report.md#routine-catalog-recovery-20261212) · [性能](performance-report-2026-10-30.md#routine-drop-cost-20261212)

## 2026-12-12 · 创建或替换函数时检查重复的参数名

普通 SQL 和 PL/pgSQL 函数已核对参数名冲突、同名不同类型的定义、替换失败后的保存点和异常重启。替换时按输入类型直接定位函数文件。函数体的定义时校验、默认参数和通用调用仍有缺口，`FUNC-05` 保持部分实现。[测试](test-report.md#routine-parameter-names-20261212) · [性能](performance-report-2026-10-30.md#routine-replace-cost-20261212)

## 2026-12-12 · 扩展协议保留标量子查询结果的类型

受测的普通读查询从绑定结果生成列描述，核对了表列来源、整数二进制值、类型修饰和行级权限。上个版本记录的整数结果误标为 `text` 已修复。`PROTO-03` 和 `PROTO-04` 保持部分实现。[协议对照](test-report.md#scalar-subquery-descriptor-20261212)

## 2026-12-12 · 单表主键查找直接读取实际表

受测的普通整数等值子查询可直接接到物理表的读取计划上，已核对整表或列授权下的行级规则。`OPT-06` 保持部分实现，每个编号仍独立准备子计划。该版本发现整数结果误标为 `text`，后续版本已修复受测场景。[测试](test-report.md#correlated-select-setup-20261212) · [性能](performance-report-2026-10-30.md#correlated-select-setup-cost-20261212) · [列类型修正](test-report.md#scalar-subquery-descriptor-20261212)

## 2026-12-12 · 普通查询用外层编号查主键

普通 `SELECT` 的物理表读取接收当前外层行的已绑定整数。同类型等值条件可以查单列主键，快照与行权限决定是否可以直接查索引。已用实际扫描计数和 PostgreSQL 18.6 核对。`OPT-06` 仍为部分实现，任意相关条件、通用连接改写和结果缓存仍缺。[测试](test-report.md#correlated-select-lookup-20261212) · [性能](performance-report-2026-10-30.md#correlated-select-lookup-cost-20261212)

## 2026-12-12 · 用当前行的编号查主键

这一版让已绑定的物理游标取当前编号，在可使用索引的事务中查单列整数主键。合并在索引不能代表事务所见数据时仍扫描表，先比较存储的整数以减少后续求值。`DML-04` 和 `OPT-06` 保持部分实现。上一版测试中的普通查询在后续变更中也接入了按编号查找。[测试](test-report.md#correlated-primary-lookup-20261212) · [性能](performance-report-2026-10-30.md#correlated-primary-lookup-cost-20261212) · [普通查询实测](performance-report-2026-10-30.md#correlated-select-lookup-cost-20261212)

## 2026-12-12 · 合并更新可查询外层 `WITH`

受测的合并更新可接收外层 `WITH` 的读结果和前置写入的 `RETURNING`。测试覆盖相关引用、非相关结果复用、行数和列数错误、保存点及异常重启。`DML-04` 和 `QRY-13` 保持部分实现，`EXPLAIN WITH ... MERGE` 仍有缺口。[测试](test-report.md#with-merge-assignment-20261212) · [性能](performance-report-2026-10-30.md#with-merge-assignment-cost-20261212)

## 2026-12-12 · 用前置查询或写入结果合并记录

普通表合并可读本条语句已绑定的 `WITH` 来源。`WITH` 中的合并也可提供 `RETURNING` 行。已核对共用来源、同一命令的读取快照、写入失败回滚、函数参数和异常重启。`DML-04`、`QRY-13`、`FUNC-06` 保持部分实现。[测试](test-report.md#with-merge-20261212) · [性能](performance-report-2026-10-30.md#with-merge-cost-20261212)

## 2026-12-12 · 函数可以在合并语句中引用参数

受测的 `MERGE` 来源、匹配条件、动作和返回列可以引用过程变量。同名列按分支可见性检查，错误发生在执行来源之前。`FUNC-06` 仍为部分实现。[测试](test-report.md#plpgsql-merge-variables-20261212) · [性能](performance-report-2026-10-30.md#plpgsql-merge-variables-cost-20261212)

当时用三条匹配记录复测。更新表达式和返回表达式分别调用序列，第三次计算返回值时触发除零。旧版执行三次更新与三次返回值计算，最终报告 `22012`。PostgreSQL 18.6 执行两次更新与两次返回值计算，最终报告 `P0003`。两库均恢复全部原始记录。受测场景已在随后修复。[合并回归](test-report.md#merge-returning-demand-20261212)

## 2026-12-12 · 函数可按实际写入行数更新状态

受测的普通表插入、更新、删除和合并把执行结果交给 PL/pgSQL，主命令的真实行数决定 `FOUND`。`RETURNING INTO` 可接收单行，部分写入遇到行数错误后会一起撤销。`FUNC-06` 保持部分实现。[测试](test-report.md#plpgsql-mutation-found-20261212) · [性能](performance-report-2026-10-30.md#plpgsql-mutation-found-cost-20261212)

## 2026-12-12 · 函数里的字符串输出可交给变量转换

函数内的 `SELECT` 在读取前将未确定类型的输出归为文本，随后通过原有的赋值规则转换成目标类型。`PERFORM` 查询完成后据实际行数设置 `FOUND`。测试区分无行、多行、SQL 空值和真实文本，并核对失败前写入的回滚。`FUNC-06` 仍为部分实现。[测试](test-report.md#plpgsql-literal-assignment-20261212) · [性能](performance-report-2026-10-30.md#plpgsql-literal-assignment-cost-20261212)

该版本发现函数内写入没有更新 `FOUND`，后续版本已修复并对照验证。[修复结果](test-report.md#plpgsql-mutation-found-20261212)

## 2026-12-12 · 自动提交结束时恢复函数里的临时搜索路径

简单协议单条命令和批次、扩展协议 `Sync`、显式事务提交及保存点回滚均已对照。已有的搜索路径机制也用于普通 `SET` 和 `RESET` 的提交与失败清理。`SQL-05` 保持部分实现，仍需补齐更广泛的对象解析和命名空间规则。[测试](test-report.md#routine-search-path-scope-20261212) · [性能](performance-report-2026-10-30.md#routine-search-path-scope-cost-20261212)

## 2026-12-12 · 在同一条命令中复用函数查询的准备结果

普通函数查询在目录锁保护下可复用解析和绑定结果，执行使用当前参数及行数据。已核对递归调用、搜索路径变化、替换表、保存点回滚和崩溃恢复。`FUNC-06` 保持部分实现，跨命令计划复用、通用计划选择和完整依赖管理仍需实现。[测试](test-report.md#plpgsql-repeated-read-20261212) · [性能](performance-report-2026-10-30.md#plpgsql-repeated-read-cost-20261212)

该版本发现自动提交命令里的函数运行 `SET LOCAL search_path` 后会遗留设置，已在后续版本修正。[修复对照](test-report.md#routine-search-path-scope-20261212)

## 2026-12-11 · 减少重复执行触发函数时的读取和解析

同一条命令持有目录锁时复用已经读取的触发函数定义，定义变化后重新查找。后端按完整函数体文本复用已解析的结构，调用本身持有运行中的函数体并绑定实际参数。`CAT-18`、`FUNC-06` 和 `QRY-13` 保持部分实现。函数内部语句的计划缓存和依赖管理仍待补齐。[测试](test-report.md#plpgsql-body-reuse-20261211) · [性能](performance-report-2026-10-30.md#plpgsql-body-reuse-cost-20261211)

## 2026-12-11 · 删除前可以按规则保留一条记录

普通表、继承目标以及合并删除分支支持删除前跳过当前行。结果、归档及外键动作使用实际删除的记录。`CAT-18`、`DML-03`、`DML-04` 和 `QRY-13` 仍为部分实现。[测试](test-report.md#before-delete-trigger-result-20261211) · [性能](performance-report-2026-10-30.md#before-delete-trigger-cost-20261211)

## 2026-12-11 · 合并跳过一条候选后可继续处理同一目标

合并按实际写入确定是否已修改同一目标，同一条记录可以先跳过更新再被更新或删除。已对照语句回滚、赋值和返回表达式的执行、继承目标并发重查。`DML-04`、`CAT-18` 和 `QRY-13` 仍为部分实现。[测试](test-report.md#merge-repeated-trigger-target-20261211) · [性能](performance-report-2026-10-30.md#merge-repeated-trigger-cost-20261211)

## 2026-12-11 · 更新前触发器可修改、还原或跳过一行

普通持久表的 `BEFORE UPDATE` 支持返回修改过的 `NEW` 或 `OLD`，也可跳过一行。普通更新、合并更新和冲突转更新以实际写入行数为准。存储生成列表达式使用触发器处理后的数据。`CAT-18`、`DML-01`、`DML-02`、`DML-04` 和 `QRY-13` 保持部分状态。[测试](test-report.md#before-update-trigger-result-20261211) · [性能](performance-report-2026-10-30.md#before-update-trigger-cost-20261211)

## 2026-12-11 · 写入前触发器可返回修改后的库存记录

普通持久表接受 PL/pgSQL `RETURNS trigger`。行级 `BEFORE INSERT` 可返回修改过的 `NEW`，也可跳过本行。普通插入、流式导入和合并插入均以实际写入行数为准。`CAT-18`、`DML-01`、`DML-04`、`DML-06` 和 `QRY-13` 保持部分状态。[测试](test-report.md#before-insert-trigger-result-20261211) · [性能](performance-report-2026-10-30.md#before-insert-trigger-cost-20261211)

## 2026-12-11 · MERGE 按动作触发并提供变更记录

普通持久目标或受支持的普通继承目标可执行按动作区分的语句级触发器与写入后行级触发器。变更表按事件隔离，持续使用外层命令的读取视图。触发器诊断与行值按连接隔离。`DML-04`、`QRY-13` 和 `CAT-18` 维持部分状态。[测试](test-report.md#merge-trigger-events-20261211) · [性能](performance-report-2026-10-30.md#merge-trigger-cost-20261211)

## 2026-12-11 · MERGE 在普通继承目标中修改实际所在表的记录

按父表及其各级子表做一次统一匹配，按实际所在的表和行位置获取写锁。新增行写入父表，`ONLY` 可限定目标匹配范围。已核对匹配改变、父表定义的默认值、实际写入表的约束、查询返回列和中断后恢复。`DML-04`、`QRY-12` 保持部分实现。[测试](test-report.md#merge-inherited-target-20261211) · [性能](performance-report-2026-10-30.md#merge-inherited-target-cost-20261211)

## 2026-12-11 · MERGE 按普通来源表的继承关系读取，并按多个整数列匹配

直接指定来源父表时读取当前语句可见的各级子表，用 `ONLY` 限于父表。共用父表的多个分支不会让同一后代被重复处理。整数等值组合可用于缩小候选，更新和删除仍使用原有锁与完整条件重查。`DML-04`、`QRY-12` 保持部分实现。[测试](test-report.md#merge-inherited-source-20261211) · [性能](performance-report-2026-10-30.md#merge-inherited-source-cost-20261211)

## 2026-12-11 · 批量插入可连续通过索引检查新整数键

普通持久表在读已提交下可复用已完整写入的插入记录，继续用有覆盖标记的单列整数部分唯一索引检查新键。多行 `INSERT`、`COPY FROM STDIN` 和按条件处理冲突的插入均在核对范围内。索引未完成写入或事务视图无法确认时继续查表。`CONS-01`、`DML-02`、`DML-06` 和 `IDX-15` 维持部分状态。[测试](test-report.md#partial-unique-batch-inserts-20261211) · [性能](performance-report-2026-10-30.md#partial-unique-batch-inserts-cost-20261211)

## 2026-12-11 · 新整数键可以通过部分唯一索引查重

新建和重建的普通单列整数部分唯一索引，在当前事务视图稳定时，可以用有完整覆盖的索引确认新键尚未使用。已核对旧格式升级、索引内容错配、未提交事务、准备事务、强制重启和恢复后的重复检查。并发下的索引空结果证明、已有写入的批内复用和其他键类型仍需扩展，`CONS-01`、`IDX-15`、`DML-02` 保持部分实现。[验证](test-report.md#partial-unique-integer-probe-20261211) · [耗时](performance-report-2026-10-30.md#partial-unique-integer-probe-cost-20261211)

## 2026-12-11 · 按部分唯一索引处理导入冲突

普通表可以用冲突目标的 `WHERE` 选择部分唯一索引，并按已选索引的实际行条件执行跳过或更新。受测的范围包含多个同时匹配的索引、不同索引的独立冲突、并发事务、重建与强制重启。`DML-02`、`IDX-10` 和 `CONS-01` 保持部分实现。任意表达式、指定排序规则、分区和完整的并发推测插入仍待补齐。[验证](test-report.md#partial-conflict-target-20261211) · [耗时](performance-report-2026-10-30.md#partial-conflict-target-cost-20261211)

## 2026-12-11 · 唯一 B 树可以只覆盖符合条件的记录

普通列可组合成部分唯一键。创建、重建及写入时，只对索引条件为真的记录检查重复。单列索引可以与同列普通索引共存，覆盖条件成立时可用于受支持的查找。`CONS-01`、`IDX-10` 和 `IDX-15` 保持部分实现。表达式唯一键、`NULLS NOT DISTINCT` 和并发创建仍待补齐。[验证](test-report.md#unique-partial-index-20261211) · [耗时](performance-report-2026-10-30.md#unique-partial-index-cost-20261211)

## 2026-12-11 · 查询满足条件时使用部分 B 树

单列有符号整数等值、受支持的时间范围和单键 `date_trunc` 查询，可以从满足索引覆盖条件的部分 B 树读取候选行。推导按真实列绑定处理整数和布尔比较、空值与支持的逻辑组合。`IDX-10`、`IDX-03` 和 `OPT-04` 仍为部分实现。一般表达式、多列查询的索引覆盖判断，以及部分索引的有序分页仍待完成。[验证](test-report.md#partial-btree-scan-20261211) · [耗时](performance-report-2026-10-30.md#partial-btree-scan-cost-20261211)

## 2026-12-11 · 为固定时区的 `date_trunc` 结果建索引

普通单键 B 树可以保存本地时间或指定时区的时间段起点。索引表达式参与写入、回滚和重建，并在系统目录中提供定义、键类型及原列依赖。受支持的谓词按结果查找少量候选。将 `IDX-10` 更新为部分实现，`IDX-03`、`OPT-04` 和 `CAT-03` 仍为部分实现。后续已加入受支持的部分索引条件推导。任意表达式、唯一索引、完整目录投影和跨类型的表达式范围仍待验证或实现。[验证](test-report.md#date-trunc-expression-index-20261211) · [耗时](performance-report-2026-10-30.md#date-trunc-expression-index-cost-20261211)

## 2026-12-11 · 日期列支持混合时间类型的索引查找

为普通单列日期索引统一键格式，使用同一个日期范围规划器处理时间、带时区时间和日期常量。新建索引和重建索引可以按日期定位，旧索引继续提供原有查询路径。`TYPE-06`、`IDX-03`、`OPT-04` 仍为部分实现。公元前、日期列的无穷值、多列索引和任意时间表达式索引仍待补齐。[验证](test-report.md#date-column-index-20261211) · [耗时](performance-report-2026-10-30.md#date-column-index-cost-20261211)

## 2026-12-11 · 普通时间索引可处理混合时间类型

把时间列与另一种时间类型固定值的比较转成已有索引的范围。偏移发生变化时，索引覆盖可能匹配的当地时间，再核对原条件。`TYPE-06`、`IDX-03` 和 `OPT-04` 仍为部分实现。后续补入了单列日期索引。表达式索引、多列索引的跨类型范围和完整的日期范围仍待补齐。[验证](test-report.md#mixed-timestamp-index-20261211) · [耗时](performance-report-2026-10-30.md#mixed-timestamp-index-cost-20261211)

## 2026-12-11 · 混合时间类型比较使用连接时区

已核对两种输入顺序的 `date`、`timestamp` 与 `timestamptz` 比较，覆盖普通筛选、受支持的连接和分组、保存点及重启。新的生成列不能直接使用依赖连接时区的比较。`TYPE-06`、`QRY-03`、`QRY-07`、`CONS-05` 和 `PROTO-04` 仍为部分实现。超出现有日期范围的输入仍需验证。后续已补入普通时间列的索引查找。[验证](test-report.md#mixed-timestamp-comparison-20261211) · [耗时](performance-report-2026-10-30.md#mixed-timestamp-comparison-cost-20261211)

## 2026-12-11 · 时间截断条件可以导航到普通 B 树范围

受支持的条件按时间段反推原列边界，使用现有的时间微秒索引定位候选行。等值、自左或自右比较及适用的多个范围条件使用同一套边界。`IDX-03`、`OPT-04`、`TYPE-06` 和 `QRY-07` 仍为部分实现。后续已增加了固定时区的独立表达式索引。[验证](test-report.md#date-trunc-index-range-20261211) · [耗时](performance-report-2026-10-30.md#date-trunc-index-range-cost-20261211)

## 2026-12-11 · 区分依赖连接时区的 `date_trunc` 调用

普通查询在读表前计算可确定的 `date_trunc` 调用，核对固定参数错误的报文顺序。生成列拒绝依赖连接时区的调用及受测的显式和隐式时间转换。`FUNC-01`、`TYPE-06`、`QRY-07`、`CONS-05` 和 `PROTO-04` 均为部分实现。现有日期范围、完整表达式索引规则及计划复用仍需独立验证。[验证](test-report.md#date-trunc-fold-20261211) · [耗时](performance-report-2026-10-30.md#date-trunc-fold-cost-20261211)

## 2026-12-11 · 普通时间列按日历截断并保留结果类型

普通查询、分组与预编译查询使用 `date_trunc` 的实际时间参数和返回类型。支持本库日期范围内的微秒、ISO 周、日历年及带时区的日期边界，时区可由连接设置或显式指定。`FUNC-01`、`TYPE-06`、`QRY-07` 和 `PROTO-04` 仍为部分实现。公元前及超出本库日期范围的时间、按重载判定生成列表达式能否使用此函数，以及错误报文的完整等价仍待核对。[验证](test-report.md#date-trunc-20261211) · [耗时](performance-report-2026-10-30.md#date-trunc-cost-20261211)

## 2026-12-11 · 原生固定时长分桶

实现 `date_bin` 的两种时间类型，保持起点之前的向下取整、微秒、无穷与空值的区分。普通查询和预编译查询的分组结果保留实际时间类型，不转成文字列。未改变现有时间范围、日期解析、`date_trunc` 或保留计划策略。`FUNC-01`、`TYPE-06` 和 `QRY-07` 保持部分实现。[验证](test-report.md#date-bin-20261211) · [耗时](performance-report-2026-10-30.md#date-bin-cost-20261211)

## 2026-12-11 · 普通表的列别名列表使用实际列绑定

普通表上受支持的 `FROM t AS r(a,b)` 查询，以绑定后的列位置执行读取和生成列说明。头部可见列可临时换名，删过的列不占别名位置但保留后续真实列号。旧式宽表的列说明减少重复的名称和类型查找。没有扩大到任意连接别名或改变预编译游标策略。原总账中 `QRY-01`、`PROTO-04`、`CAT-02` 保持部分实现。[验证](test-report.md#table-column-alias-list-20261211) · [耗时](performance-report-2026-10-30.md#wide-table-description-cost-20261211)

## 2026-12-11 · 普通视图的结果列带上实际来源

直接引用的视图列取视图本身在当前目录中的对象编号和列号。支持的子查询、非递归 `WITH` 和连接使用绑定后的来源。只在当前列描述中复用同一关系的列号映射，删列时保留原本的列号间隔。暂缓的浮点输出调查不在本项范围。更一般的表达式来源及其他目录行为仍有差距，`PROTO-04` 和 `CAT-02` 保持部分实现。[验证](test-report.md#ordinary-view-column-origin-20261211) · [耗时](performance-report-2026-10-30.md#ordinary-view-column-origin-cost-20261211)

## 2026-12-11 · 新增直接使用角度的三角函数

补齐八个角度制函数的 SQL 调用和双精度浮点结果。核对普通及预编译查询、空表的报错、同名函数、事务回退和强制重启。常用角度有精确值，未要求一般角度跨平台逐位一致。这里只关闭这八个函数本身的缺口，`FUNC-01`、`OPT-03` 和 `PROTO-04` 仍为部分实现；不改变保留计划和游标的生命周期。[验证](test-report.md#degree-trigonometry-20261211) · [耗时](performance-report-2026-10-30.md#degree-trigonometry-cost-20261211)

## 2026-12-11 · 对数常量由查询规划处理

内置 `ln`、`log` 和 `log10` 的固定参数可以在执行前计算。保留空值、精确小数和浮点重载，逐行计算仍返回实际执行到错误前的结果。`OPT-03` 和 `SQL-11` 保持部分实现。没有接入任意不可变函数，也没有统一扩展协议 Bind 和 Execute 的规划阶段。[验证](test-report.md#numeric-log-planning-20261211) · [耗时](performance-report-2026-10-30.md#numeric-log-planning-cost-20261211)

## 2026-12-11 · `trim_scale` 直接返回精确小数

新增 `trim_scale(numeric)`，只去掉小数末尾的零，仍以 `numeric` 输出。覆盖标量、表列、组合算式、预编译参数和保存的默认值。`TYPE-01`、`FUNC-01` 继续列为部分实现，未扩大现有精度上限或变更数值存储格式。[验证](test-report.md#numeric-trim-scale-20261211) · [耗时](performance-report-2026-10-30.md#numeric-trim-scale-cost-20261211)

## 2026-12-11 · 小页读取复用可见表行的空值标记

时间与 OID 索引先定位候选行，再在一次持页读取中复制已经核对可见性的字段内容及空值标记。不改变索引完整性、事务可见性、磁盘页布局或不能使用索引时的回退。`IDX-03` 和 `STO-04` 仍为部分实现，这不是 PostgreSQL 的可见性图或通用只读索引扫描。[验证](test-report.md#ordered-page-null-bitmap-20261211) · [耗时](performance-report-2026-10-30.md#ordered-page-null-bitmap-cost-20261211)

## 2026-12-11 · 小页查询跳过不用的长字段

时间、带时区的时刻及 OID 索引小页可按查询引用列读取单独存储的长字段，仍核对表行可见性和首排序键，不是只读索引，也不改变长字段的文件格式。查询计划（`OPT-01`）及长字段存储（`STO-06`）仍为部分实现。普通范围扫描、全表扫描和 PostgreSQL 对长字段按片段读取的能力不在本轮范围内。[验证](test-report.md#ordered-page-projection-20261211) · [耗时](performance-report-2026-10-30.md#ordered-page-projection-cost-20261211)

## 2026-12-11 · 窗口节点的整行数据可按预算暂存

支持的类型化窗口节点可以在超出会话 `work_mem` 时将整行数据存到匿名文件，仍可按原来的位置向前或向后读取。测试覆盖计算后的分组键、二进制数组、生成列与取消恢复。排序键、分区索引和统计状态仍不在本次预算内，`QRY-08`、`OPT-10` 继续列为部分实现。[测试](test-report.md#window-row-spill-20261211) · [性能报告](performance-report-2026-10-30.md#window-row-spill-cost-20261211)

## 2026-12-11 · 排名和累计读取分组结果

受支持的窗口函数可读取从单表、连接、派生表及无表查询得到的小计。`HAVING` 先于窗口计算，窗口排序可直接引用汇总值或 `GROUPING()`，扩展协议使用实际绑定类型。窗口内存分批、通用集合聚合以及所有排序键的比较行为仍有缺口。`QRY-07`、`QRY-08` 均保持部分实现。[验证](test-report.md#grouped-window-20261211) · [性能报告](performance-report-2026-10-30.md#grouped-window-cost-20261211)

## 2026-12-11 · 精确累计及去重十进制金额

已接入的连接和派生分组计划可以边读边算 `numeric` 的 `SUM` 和 `AVG`。这两项与 `COUNT` 的小数去重在数据较多时可分批写入临时文件。仍不具备 PostgreSQL 的完整数值范围、所有类型的聚合内排序和去重，`QRY-07` 继续为部分实现。[验证](test-report.md#prepared-numeric-reductions-20261211) · [性能报告](performance-report-2026-10-30.md#prepared-numeric-reductions-cost-20261211)

## 2026-12-11 · 分组后的整数累计和去重减少内存使用

已接入的连接和派生查询能边读边算整数总和与平均值。受支持的整数统计需要去重时，可在一个组内分批排序。空集合返回值、整数边界和过滤条件与 PostgreSQL 18.6 对照。`QRY-07` 仍为部分实现，其他类型的排序去重、保留全部聚合输入的函数和通用并行聚合不在本次范围。[验证](test-report.md#prepared-integer-reductions-20261211) · [性能报告](performance-report-2026-10-30.md#prepared-integer-reductions-cost-20261211)

## 2026-12-11 · 组合分组可以分批写盘

连接及派生查询上的类型化分组根据 `work_mem` 让新的组分批写入临时文件。无论哈希能否把键分开，都能保留按实际 SQL 键分组的结果。还不等同于 PostgreSQL 的通用分组计划、临时磁带额度管理和所有类型、累计值的内存约束。`QRY-07` 仍为部分实现。[验证](test-report.md#composed-group-spill-20261211) · [性能报告](performance-report-2026-10-30.md#composed-group-spill-cost-20261211)

## 2026-12-11 · 连接及无表查询的分组

受测连接、派生表和无表输入可与实际分组运算组成同一份执行计划。聚合用原始输入，只有缺少分组键的小计才补上空值。仍未覆盖通用连接分组后的窗口函数、全部聚合例程及分组键类型。当时的分组状态还不能在内存不足时分批写盘，这一缺口由上面的分批路径部分补齐。`QRY-07` 保持部分实现。[PostgreSQL 聚合实现](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/executor/nodeAgg.c) · [验证](test-report.md#composed-grouping-20261211) · [耗时](performance-report-2026-10-30.md#composed-grouping-cost-20261211)

## 2026-12-11 · 分组规则组合支持 `DISTINCT` 和 `ALL`

组合和嵌套的分组定义经过同一套语法及展开，`DISTINCT` 用绑定后的表达式去掉重复定义。空分组仍计算总计，按所有实际分组共同保留的主键判断其他列能否直接使用。`QRY-07` 仍为部分实现，未声明任意来源和所有聚合组合等价。[验证](test-report.md#distinct-grouping-sets-20261211) · [耗时](performance-report-2026-10-30.md#distinct-grouping-sets-cost-20261211)

## 2026-12-11 · 按父表复用未变化的继承关系

普通查询和写入无需为每次展开重读完整关系文件。按文件身份识别替换，并用文件写入通知识别时间戳未变的原地改写。事务保存点回退、提交和启动恢复使用当前文件，临时表仍按连接过滤。`CAT-12`、`QRY-12` 保持部分实现，不代表继承与分区已经在通用查询规划器中统一。[验证](test-report.md#inheritance-adjacency-20261211) · [耗时](performance-report-2026-10-30.md#inheritance-adjacency-cost-20261211)

## 2026-12-11 · 普通继承只读写当前连接的临时子表

按当前连接筛选临时子表，再决定扫描范围。普通读写不会打开其他连接的临时表，显式锁表和结构检查仍使用已登记的关系。旧临时子表的重启清理不影响保留的普通父子表。`CAT-12`、`QRY-12`、`QRY-11` 和 `WAL-08` 仍为部分实现。[验证](test-report.md#inherited-session-visibility-20261211) · [耗时](performance-report-2026-10-30.md#inherited-session-visibility-cost-20261211)

## 2026-12-11 · 普通表的 `TRUNCATE` 权限和外键检查

显式授予、转授、撤销和默认清空权限接入受测普通表。按显式目标、继承子表和外键级联目标分别检查，重置时核对序列所有权。外键规划仍读取实际表定义，但不加载无关列的逻辑信息。`CAT-12` 和 `CONS-02` 仍是部分实现，原总账的 `SEC-06` 和 `SEC-07` 仍按用户要求暂缓。[验证](test-report.md#truncate-privilege-20261211) · [耗时](performance-report-2026-10-30.md#truncate-privilege-cost-20261211)

## 2026-12-11 · 普通表权限按单一授权角色裁剪

受测 `GRANT` 和 `REVOKE` 按表选择一个最合适的授权角色，允许部分权限并返回正确的表级警告。复用一次权限扫描和角色关系读取。`PROTO-08` 仍为部分实现，`SEC-06` 仍暂缓。尚未覆盖撤销的逐列警告、完整的成员选项和多个独立授权来源。[验证](test-report.md#table-grant-authority-20261211) · [耗时](performance-report-2026-10-30.md#table-grant-authority-cost-20261211)

## 2026-12-11 · 普通表级权限列表

显式表级读写权限可以同时指定多张表和多个角色。受测的回滚、保存点、级联和重启使用现有元数据恢复流程，合并写入没有改变原有权限文件格式。原总账的 `SEC-06` 仍暂缓。其他对象种类、混合列级授权、多个独立授权来源以及更细的锁仍有差距。[验证](test-report.md#table-privilege-lists-20261211) · [耗时](performance-report-2026-10-30.md#table-privilege-lists-cost-20261211)

## 2026-12-11 · 更新和删除用少量清单值找行

普通表的受测 `UPDATE`、`DELETE` 可用新版单列清单索引找候选，并按原条件与当前可修改的行版本复核。旧索引、先前写入、冲突快照、行级权限及无法核对的索引项走原路径。恢复在真正创建或升级系统目录前就能读取已有类型定义。`DML-02`、`DML-03`、`IDX-15`、`TXN-06`、`WAL-01` 保持部分实现。[验证](test-report.md#record-array-mutation-20261211) · [耗时](performance-report-2026-10-30.md#record-array-mutation-cost-20261211)

## 2026-12-11 · 清单成员条件可按实际值比较和合并查找

普通表中的受测命名记录数组可使用列表形式的 `IN`、`NOT IN`。同一列少量常量的正向条件合并查找，并在稳定视图下复核实际行。快照不稳定、不同列、物理位置有误或超过读取上限都会使用表扫描。`QRY-06`、`IDX-15`、`TYPE-16`、`TYPE-17` 保持部分实现。[验证](test-report.md#record-array-list-20261211) · [耗时](performance-report-2026-10-30.md#record-array-list-cost-20261211)

## 2026-12-11 · 普通表锁定清单时重新判断更新后的行

锁定读取保留单表表达式中的清单字段类型。初次找候选和等锁后核对使用同一条件。受测 `NOWAIT`、`SKIP LOCKED`、可重复读和等待后的可见性已经对照。`TXN-02`、`TXN-06`、`QRY-06`、`TYPE-16`、`TYPE-17` 保持部分实现。未审完所有锁模式、查询来源、隔离与恢复组合。[验证](test-report.md#record-array-lock-20261211) · [耗时](performance-report-2026-10-30.md#record-array-lock-cost-20261211)

## 2026-12-11 · 单表清单等值查询可用新版索引

受支持的清单列可与常量比较并用现有的候选索引，仍以可见行和原 SQL 条件为准。检查索引前后不仅要确认事务编号没有进展，还要排除事务已领到编号却尚未登记的时段。`QRY-06`、`IDX-15`、`TYPE-16`、`TYPE-17` 保持部分实现。完整类型排序键、范围、多列和旧快照的索引读取仍有缺口。[验证](test-report.md#record-array-point-20261211) · [耗时](performance-report-2026-10-30.md#record-array-point-cost-20261211)

## 2026-12-11 · 单列清单唯一索引持久保存同值查找键

支持的扁平清单按字段类型、空值、尺寸和下标生成持久候选键。提示相同不代表数据相同，仍要读表核对。升级重建沿用原有索引切换流程。稳定视图下可以用完整候选证明没有重复。`CONS-01`、`IDX-15`、`TYPE-16`、`TYPE-17` 保持部分实现。完整类型排序键、相关多列索引、并发未命中的快速判断及普通查询使用该索引仍有缺口。[验证](test-report.md#record-array-disk-keys-20261211) · [耗时](performance-report-2026-10-30.md#record-array-disk-keys-cost-20261211)

## 2026-12-11 · 清单查重可以利用已有索引和前导数字

显式唯一索引可给普通写入提供有限的候选位置。只接受事务视图下完整数据已证明的冲突，不把旧文本索引的未命中当成不存在。受支持的数字前导记录可以少构造用于比较的值。`CONS-01`、`IDX-15`、`TYPE-16`、`TYPE-17` 保持部分实现。此项只针对旧索引的命中，未提供范围查询与按索引排序。[测试范围](test-report.md#record-array-key-probe-20261211) · [写入耗时](performance-report-2026-10-30.md#record-array-key-probe-cost-20261211)

## 2026-12-11 · 唯一约束按清单字段检查

用有内存上限的排序检查已有数据，写入用实际字段比较，并在现有事务锁内等待同一键。普通唯一索引重建会发现旧目录中的重复项。通用约束、索引及记录类型等价尚未完成，`CONS-01`、`IDX-15`、`TYPE-16`、`TYPE-17` 保持部分实现。仍需完成可直接按字段顺序读取的持久索引键、相关主键和外键、部分或表达式索引以及有依赖索引时的字段重建。[验证](test-report.md#stored-record-array-unique-20261211) · [耗时](performance-report-2026-10-30.md#stored-record-array-unique-cost-20261211)

## 2026-12-11 · 清单写入排序临时文件时减少重复

每个排序值最多保留 16 份可复用的类型说明，只引用完全相同的说明，超过上限仍按原方式单独写入。`QRY-06` 仍为部分实现。这项优化缩小了受测查询的低内存耗时，不代表与 PostgreSQL 的通用排序、并行或索引能力等价。[验证](test-report.md#typed-sort-type-sharing-20261211) · [同一 SQL 的前后对照](performance-report-2026-10-30.md#typed-sort-type-sharing-cost-20261211)

## 2026-12-11 · 命名记录数组按字段比较和排序

普通表的受测 `SELECT`、`UPDATE`、`DELETE` 比较实际的数组及记录字段，而非显示字符串。排序可复用已解码的比较键并在实际写入临时文件后正确合并。`TYPE-16`、`TYPE-17`、`QRY-06` 保持部分实现。仍需解决持久索引的键格式和类型变更重建。[验证](test-report.md#stored-record-array-comparison-20261211) · [耗时](performance-report-2026-10-30.md#stored-record-array-comparison-cost-20261211)

## 2026-12-11 · 普通表有无关索引时也能改变记录字段

合并同一命名类型在普通列、清单和内层记录中的全部实际使用位置，再检查各索引的键、附带列和条件。无关索引的对象编号、文件和查询结果不变。索引实际使用变更列，或条件无法证明无关时仍拒绝。`TYPE-16`、`TYPE-17`、`CAT-02`、`CAT-07` 保持部分实现。相关索引重建、依赖视图、域和字段类型变更未完成。[验证](test-report.md#stored-record-index-dependencies-20261211) · [耗时](performance-report-2026-10-30.md#stored-record-index-dependencies-cost-20261211)

## 2026-12-11 · 普通表的记录数组可返回整列二进制结果

客户端按二进制读取普通表的命名记录数组时，保留实际类型、数组维度、起始下标、空项及记录字段。覆盖改过字段的老行、嵌套数组、实际磁盘排序和两种旧目录升级。`TYPE-16`、`TYPE-17`、`PROTO-04` 保持部分实现。二进制输入、域、编解码能力不足的字段、任意来源和依赖索引仍有缺口。[验证](test-report.md#stored-record-array-binary-20261211) · [耗时](performance-report-2026-10-30.md#stored-record-array-binary-cost-20261211)

## 2026-12-11 · 普通查询按需读取列和清单项

算术和受测普通表达式在需要值时才读列。普通单表中，直接下标读取已改字段的记录数组时不再整理其他项。实际类型编号、空值、边界和二进制单项输出已对照 PostgreSQL 18.6。排序强制用到磁盘时也核对全部结果。复杂来源、改变索引键定义及任意展开仍未完成。`QRY-01`、`TYPE-16`、`TYPE-17` 的原状态不变。[验证](test-report.md#stored-array-projection-demand-20261211) · [耗时](performance-report-2026-10-30.md#stored-array-projection-demand-cost-20261211)

## 2026-12-11 · 已存数组的命名记录可以增删字段

按目录中的真实类型和字段位置整理数组元素，包括内外层使用不同旧定义的情况。验证保留边界、空项、数组类型编号、提交和崩溃撤销，且已有表文件内容不变。直接依赖受影响记录的索引和域仍未完成。`TYPE-16`、`TYPE-17`、`CAT-02`、`CAT-07`、`STO-03`、`PROTO-04` 原状态不变。[示例](MANUAL.md#change-record-array-fields) · [测试](test-report.md#stored-record-array-evolution-20261211)

## 2026-12-11 · 带索引的普通表修改数组列类型

在改表前取得当前事务能写的目录版本。表文件采用新定义后，重建索引和写回数据都使用新列声明。测试核对数组边界、二进制输出、索引声明以及提交、撤销和强制重启。`CAT-07`、`CAT-02` 和 `TYPE-16` 原状态不变。[测试结果](test-report.md#indexed-array-rewrite-20261211)

## 2026-12-11 · 从已存数组选出单条记录的字段

新建列在目录中采用实际数组类型。旧列按原目录中的元素和数组关系读回，不改原文件。`TYPE-16`、`TYPE-17`、`CAT-02`、`PROTO-04` 原状态不变。带依赖对象的字段定义修改和部分数组展开查询仍有差距。[测试结果](test-report.md#stored-record-array-subscript-20261211)

## 2026-12-11 · 普通表的多层记录可改变内层字段

按实际类型编号读取内层记录，分别处理旧的表列、旧的内层记录和新写入的记录。`TYPE-17`、`CAT-02`、`CAT-07`、`STO-03` 仍未完成。数组与域中的布局变化、相关索引及视图的自动处理、其他存储格式均未包含。[示例](MANUAL.md#change-nested-composite) · [测试](test-report.md#stored-composite-nested-20261211)

## 2026-12-10 · 从普通表的已存值里删除字段

普通表直接使用的类型可删除字段，重新添加同名字段时分配新的位置。测试覆盖旧的未标记行、新版本行、删光全部字段、保存点、升级和重启。`TYPE-17`、`CAT-02`、`CAT-07`、`STO-03` 尚未完成。剩余工作包括按字段处理依赖、复合索引、数组和域中的布局变化，以及其他存储格式。[示例](MANUAL.md#drop-stored-composite) · [测试](test-report.md#stored-composite-drop-20261210)

## 2026-12-10 · 普通表的已存值可以在末尾加字段

普通表直接存入的多字段值，按保存过的字段数读取旧行并补空值。共享测试与 PostgreSQL 18.6 对照，覆盖旧版本数据升级、删除过的字段位置、新旧行混合、保存点、提交和未提交状态的重启。`TYPE-17`、`CAT-02`、`STO-03` 仍未完成。相关索引和视图的自动处理及数组和域内的布局变化仍待补齐。[示例](MANUAL.md#append-stored-composite) · [测试](test-report.md#stored-composite-append-20261210)

## 2026-12-10 · 一条命令里的多项字段修改

未被依赖列使用的类型支持在一条 `ALTER TYPE` 中新增、删除和改类型。受测的执行顺序、删后重加的新位置、失败时不留半套定义，以及输出的字段类型与 PostgreSQL 18.6 一致。`TYPE-17` 与 `CAT-02` 仍是部分实现。已存值的布局演进、显式字段排序规则和一般依赖处理仍未补齐。[示例](MANUAL.md#batch-composite-attributes) · [测试](test-report.md#composite-attribute-batch-20261210)

## 2026-12-10 · 字段改名与改变字段类型分开处理

字段改名保持字段位置及类型编号。改变字段类型时，按实际目录身份检查表列是否直接或通过其他类型使用它。没有依赖表的类型能调整形状，也能创建和保存不含字段的值。带依赖对象时给类型本身改名，以及完整依赖清理仍有差距。`TYPE-17`、`CAT-02` 保持部分实现。[示例](MANUAL.md#rename-composite-attribute) · [测试](test-report.md#composite-layout-ddl-20261210)

## 2026-12-10 · 按实际类型读入 SQL 中的复合文本

受测的显式转换和普通写入能按字段验证并读回文本，覆盖嵌套值、整数数组和普通枚举字段。客户端结果保留实际类型编号。两库都拒绝把文本读成未给出布局的 `record`。复合域的输入规则、对象引用字段以及客户端 Bind 的复合值输入仍未补齐。`TYPE-17`、`PROTO-04` 和 `PROTO-05` 仍为部分实现。[示例](MANUAL.md#input-composite-text) · [测试](test-report.md#named-record-input-20261210)

## 2026-12-10 · 普通表的内部字段可以单独更新

普通表接受受测的 `UPDATE … SET 列.字段`，包括嵌套字段、整组为空时写入单个字段，以及顺序更新同一列的多个字段。`TYPE-17` 仍为部分实现。通过视图修改、`UPDATE … FROM`、数组下标组合、带约束的复合域、其他写入语句及所有字段转换尚未覆盖。[示例](MANUAL.md#update-composite-field) · [测试](test-report.md#composite-field-update-20261210)

## 2026-12-10 · 普通表中的复合值保留字段和类型

受测的普通表用现有变长列格式保存复合值。读取时用实际目录定义还原各字段，不把字符串的样子当成类型依据。旧的反斜杠表示和新版写入可以在同一表共存。对象引用字段、任意复合值输入、复合索引和依赖表的类型变更仍有差距。`TYPE-17`、`PROTO-04` 和 `PROTO-05` 保持部分实现。[使用示例](MANUAL.md#store-composite-fields) · [测试](test-report.md#stored-composite-values-20261210)

## 2026-12-10 · 按类型比较自定义多字段值

本库用字段值和实际类型编号实现受测的六种普通比较运算及普通 `ORDER BY`。检查类型或列数的错误只在比较确实需要时发生。不同数值、文字、空值及嵌套用途已对照 PostgreSQL 18.6。尚未覆盖所有复合字段类型、强制二进制表示比较、直接构造且删除槽位不同的 `IS DISTINCT FROM`、记录索引和分组排序。`TYPE-17`、`QRY-10`、`PROTO-04` 仍为部分实现。[使用示例](MANUAL.md#compare-composite-fields) · [测试](test-report.md#composite-comparison-20261210)

## 2026-12-10 · 把复合值展开成多列

普通 `SELECT` 支持 `(表达式).*`，按声明顺序展开受测的自定义类型或无名 `ROW`。客户端读取到的是各列的实际名称、类型和长度限制。直接写出的 `ROW` 按字段求值，不组装整行。一般的计算结果按 PostgreSQL 18.6 的展开规则为各输出列独立求值。[使用示例](MANUAL.md#expand-composite-fields) · [测试](test-report.md#composite-expansion-20261210) · [耗时](performance-report-2026-10-30.md#composite-expansion-cost-20261210)

查询 `VALUES` 和 `ROW(...)` 内也能按实际字段数展开，即使一行没有任何字段。给外层 `ROW` 指定类型时，已经匹配的内置标量可直接使用，类型或长度限制不同时仍要转换。写入用的 `VALUES`、`RETURNING`、字段赋值及任意 `record` 的推导仍有差距，`TYPE-17`、`PROTO-04` 和 `PROTO-05` 保持部分实现。[使用示例](MANUAL.md#expand-fields-in-values-and-row) · [测试](test-report.md#composite-list-expansion-20261210) · [耗时](performance-report-2026-10-30.md#composite-list-expansion-cost-20261210)

## 2026-12-10 · 读取自定义类型的一个字段

`(表达式).字段` 现在可以从受测的自定义类型值、查询结果和 SQL 函数返回值读取字段。字段在准备查询时按当前定义查找，保留输出类型、长度限制和空值。普通 `ROW` 构造的字段可以通过 `f1`、`f2` 等名称读取。任意 `record` 类型和依赖对象的变更规则仍有差距，`TYPE-17`、`PROTO-04` 和 `PROTO-05` 的状态不变。[读取示例](MANUAL.md#read-composite-field) · [读取测试](test-report.md#composite-field-read-20261210) · [读取耗时](performance-report-2026-10-30.md#composite-field-cost-20261210) · [后续写入测试](test-report.md#composite-field-update-20261210)

## 2026-12-10 · 用 `ROW` 构造自定义复合值，并在 SQL 函数之间传递

按目录有效字段的顺序转换 `ROW(...)`，保留真实类型编号和各字段内容。SQL 函数传递实际字段值，二进制结果不从打印文本重新拼装。已核对普通查询、驱动请求结果类型、二进制字段、保存点和强制重启。客户端复合输入、整套赋值与比较规则仍有差距，`TYPE-17`、`PROTO-04`、`PROTO-05` 原状态不变。[测试](test-report.md#named-row-values-20261210) · [耗时](performance-report-2026-10-30.md#named-row-value-cost-20261210) · [后续文本输入验证](test-report.md#named-record-input-20261210)

## 2026-12-10 · 复合类型登记真实字段和编号，供函数声明引用

独立 `CREATE TYPE ... AS (...)` 同时保存字段文件和系统目录，函数的参数和返回声明不再查不到这类类型。受测的 `ALTER TYPE` 保留类型编号和未删除字段的序号，保存点和冷启动核对了这些记录。带有依赖对象时的完整变更规则和任意类型的数组仍有差距，`CAT-02`、`TYPE-16` 与 `TYPE-17` 原状态不变。[测试结果](test-report.md#composite-type-catalog-20261210) · [实现对照与耗时](performance-report-2026-10-30.md#composite-type-catalog-cost-20261210)

## 2026-12-10 · 类型和函数定义未变化时，复用已有文件内容

保存前仍核对系统目录文件的状态，但类型和函数定义没变时不再逐条转换成磁盘格式。另一连接替换目录文件时，仍区分可以刷新与本地有未保存修改的情况。没有引入跨连接的目录变更通知，也没有改变 PostgreSQL 类型、函数或系统目录的兼容性标记。[回归测试](test-report.md#type-routine-images-20261210) · [实现对照与耗时](performance-report-2026-10-30.md#type-routine-image-cost-20261210)

## 2026-12-10 · 普通读写不再重写未变的编号文件

记录上一次成功保存的编号以及实际写入文件的状态。普通事务只在两者均未变化时省去重写，不改变分配、回收或回滚规则。文件缺失、被替换或编号前进时仍走原保存流程。已检查回滚和强制重启后的受测表编号，`CAT-04` 的现有状态不变。[回归测试](test-report.md#oid-counter-receipt-20261210) · [SQL 性能对照](performance-report-2026-10-30.md#oid-counter-receipt-cost-20261210)

## 2026-12-10 · 替换索引文件时不再挡住普通表写入

独立重建普通索引在核对文件归属后，只保护被替换的文件，不再把同步恢复记录及改名都放在全库共用的缓存锁里。其他表读写和维护现有普通 BRIN 索引仍能完成，需要写入系统目录或维护虚拟列时仍可能等待。没有放宽目标表读锁，也未实现并发或分区重建，`IDX-15` 保持部分支持，`IDX-13` 状态不变。[同步暂停与故障恢复](test-report.md#reindex-publication-writes-20261210)

## 2026-12-10 · 单索引重建的扫描阶段不再挡住其他表写入

不求值用户表达式的独立 `REINDEX INDEX` 在扫描和生成索引文件期间只排除目标表的读写。替换文件前核对索引归属、定义和文件身份，替换时仍保留已有保护。与 PostgreSQL 18.6 相比，目标表读锁、更换文件时其他表的等待、并发重建及分区重建仍有差距。`IDX-15` 保持部分支持，`IDX-13` 状态不变。[重叠写入及超时对照](test-report.md#reindex-other-table-writes-20261210)

## 2026-12-10 · 重建等待不再挡住目标表的已准备事务

独立的 `REINDEX INDEX` 等目标表时，不再占用完成两阶段事务所需的元数据写权限。取到表锁后重新确认索引归属，再重建指定索引。同库其他表仍可能受数据库锁影响，`IDX-15` 保持部分支持，`IDX-13` 状态不变。[新旧版与 PostgreSQL 对照](test-report.md#reindex-prepared-wait-20261210)

## 2026-12-10 · 普通单索引重建省去整库备份

数据库仍持有排除并发修改的锁，且只在独立执行、不会求值索引表达式或条件、目标表没有虚拟列时，用既有物理文件换代流程完成重建。事务内以及需要表达式求值的路径继续使用事务备份。两条路径均核对了强制退出后的行为。`IDX-15` 保持部分支持，本次不改变 `IDX-13` 的状态。[测试范围](test-report.md#standalone-reindex-recovery-20261210)

## 2026-12-10 · 重建单个已登记索引

新增普通 `REINDEX INDEX` 的索引名解析和重建路径，保持原有 `REINDEX TABLE`。只生成和替换所选索引，不因重建一个索引而清除整张表的特殊索引恢复标记。已检查协议、保存点、锁等待及重启。本库与 PostgreSQL 的锁范围仍不同，未实现并发重建和分区索引重建。`IDX-15` 保持部分支持，`IDX-13` 的原状态不变。[功能测试](test-report.md#reindex-single-target-20261210)

## 2026-12-02 · 日志追加少查一次当前文件的状态

写入同一段日志时，复用同一次文件状态查询，仍校验已打开文件的身份、下一段文件和实际读写结果。受测的同长度文件被替换时，不能继续用旧记录链或旧同步位置。末尾诊断为损坏后，也不会继续追加撤销记录。此改动不更改磁盘格式，也不增加 PostgreSQL 的共享日志缓冲区和日志回收机制。`WAL-02`、`WAL-07` 保持部分实现。[原生测试](test-report.md#wal-tail-stat-checks-20261202) · [性能对照](performance-report-2026-10-30.md#wal-tail-stat-cost-20261202)

## 2026-12-02 · 批量写入减少对特殊索引文件的查找

经验证没有需要重建的特殊索引时，批量插入和更新可复用目录查找结果。元数据修改期间不复用，仍为每行检查已有恢复标记。核对了有 BRIN 索引、在批内新建索引、回滚和重启恢复。本次没有改变索引格式与持久化协议，`IDX-15` 保持部分支持。[功能验证](test-report.md#specialized-index-directory-20261202) · [目录读取次数](performance-report-2026-10-30.md#specialized-index-directory-cost-20261202)

## 2026-12-02 · 未配置复制的批量写入少扫目录

受测的批量插入可以复用第一次确认没有发布规则的结果。仍核对第二个连接提交规则、保存点、两阶段提交、损坏文件和重启后的实际记录。此改动不增加发布列清单、行筛选或跨服务器复制能力。`DML-01` 和 `REPL-08` 保持部分支持。[测试范围](test-report.md#empty-publication-insert-20261202) · [目录读取次数](performance-report-2026-10-30.md#empty-publication-insert-cost-20261202)

## 2026-12-01 · 批量修改复用当前的 Bloom 索引定义

受测的批量更新不再为每行重复打开定义文件。若触发器在批内建索引，更新会用实际的旧键清理刚建立的索引，回滚和重启后仍核对实际文件。PostgreSQL 会拒绝在当前正在更新的表上做同类索引创建。本库这次修复没有消除该差异，`IDX-15` 保持部分支持。[测试范围](test-report.md#update-bloom-definition-batch-20261201) · [定义读取次数](performance-report-2026-10-30.md#update-bloom-definition-cost-20261201)

## 2026-12-01 · 批量插入复用当前的 Bloom 索引定义

在受测的批量写入中，同一批记录复用索引列名。批内触发器创建或删除索引时，后续记录使用新定义。已核对不同连接、保存点、强制重启以及实际索引文件。这是本库的写入优化，不增加 PostgreSQL Bloom 扩展功能。`DML-01` 保持部分支持。[功能测试](test-report.md#insert-bloom-definition-batch-20261201) · [定义读取次数](performance-report-2026-10-30.md#insert-bloom-definition-cost-20261201)

## 2026-12-01 · 删除或更新被引用的键时，减少重复读取表定义

普通表的删除、被引用键的更新，以及受测的继承写入，可以利用事务已读取的外键定义排除无关表。真正引用目标的表保持原有的锁和行检查。已核对阻止写入、级联改号、级联删除、置空、自引用，以及改名、同名重建、回滚和重启。分区、并发改表以及按索引查找引用行仍未由本次改动解决。`CONS-02`、`DML-02` 和 `DML-03` 保持部分支持。[测试范围](test-report.md#incoming-foreign-key-tables-20261201)

## 2026-12-01 · 普通继承删除按行检查触发器条件

对从普通父表删除且涉及子表的操作，已经核对 `OLD` 列的真实空值、空字符串、同名文字和不同列顺序。每行删除后立即判断 `AFTER` 条件，条件为真的函数留到语句结束时运行。后续专项覆盖了用 `BEFORE` 函数返回空值跳过单表或继承删除。分区表及外键动作与触发器的完整顺序仍待验证。`DML-03`、`DML-05` 保持部分支持。[当时的验证](test-report.md#inherited-delete-trigger-when-20261201) · [删除前保留记录](test-report.md#before-delete-trigger-result-20261211)

## 2026-12-01 · 普通表按页合并批量删除日志

已验证每页只写一次改动后的页记录，保留逐行撤销信息，并通过三种写入失败与提交前后重启。带逐行删除触发器的表保留原路径，没有改变分区表或写入不同页时的日志格式。`DML-03`、`TXN-05` 与 `WAL-01` 保持部分支持。[故障与恢复](test-report.md#heap-delete-page-batch-20261201)

## 2026-12-01 · 更新和删除普通继承表

更新和删除总表时，现在会处理受测的子表记录。已核对同一子表只处理一次、`ONLY`、返回列、子表检查失败、多表回滚和重启恢复。更新触发器可按实际修改前后的值判断条件。该版删除触发器的差异后来部分修正，完整的触发器函数声明和更多权限组合仍待补齐。 `CAT-12`、`DML-02`、`DML-03` 和 `DML-05` 保持部分支持。[验证范围](test-report.md#inherited-table-writes-20261201)

## 2026-12-01 · 磁盘排序仅保留当前页所需的候选行

普通查询、集合查询和已接入的继承分组排序，在行数上限明确时不再把一定进不了结果的行写入中间临时文件。已核对输入错误、并列值、空值、文本和二进制结果，以及重启前后的分页。不改变汇总阶段的内存管理，也不将需要同列值并列结果的查询缩短到固定行数。`OPT-10` 与 `OPT-16` 保持部分支持。[测试与性能](test-report.md#disk-sort-page-prefix)

## 2026-12-01 · 继承分组可用临时文件整理排序结果

继承分组后的排序会读取对应连接的 `work_mem`。内存放得下的小页仍不写盘。需要分批处理时，行值、空值和排序次序保持一致，已核对两个连接、保存点、取消、磁盘失败和强制结束后的结果。汇总本身的内存管理还未改变，更广泛的 `EXPLAIN` 选项仍有缺口。`OPT-10` 和 `OPT-16` 保持部分支持。[测试与限制](test-report.md#inherited-group-spill-dec01)

## 2026-12-01 · 按小计标记整理订单统计

普通继承表可以按指定顺序显示未填地区的一组和总计。可按别名和列号排序，也可使用仅供排序的小计标记。分页时无需在排序步骤保留全部分组。已对照受测的小计查询、错误码、协议类型、执行计划和重启结果。未显示的一般汇总表达式、分组阶段的内存限制和更多计划选项仍有缺口。`CAT-12`、`QRY-07`、`OPT-10`、`OPT-16` 保持部分支持。[功能测试](test-report.md#inherited-rollup-order-dec01)

## 2026-12-01 · 继承分组可以按每组自己的门槛筛选

普通继承表的直接查询可以在 `HAVING` 中读取另一张表。受测用法包括单值门槛、`EXISTS`、`ANY`／`ALL`、多列比较，以及分组小计中的空值。已与 PostgreSQL 18.6 核对错误码、按列授权、两种隔离级别和保存点。带子查询的执行计划、将一般的相关子查询改成连接，以及小计中直接用限定列名排序仍有缺口。`CAT-12`、`QRY-04`、`QRY-07` 保持部分支持。[功能测试](test-report.md#inherited-having-subqueries-dec01)

## 2026-12-01 · 继承分组的计划显示实际行数

普通继承表分组的受测查询在文本和 JSON 计划中显示真实结果数。已核对多重继承、分页、空值小计、执行时错误及事务内关系变化。分组筛选里的两种 `CASE` 写法也已修复，带子查询的计划及更多 `EXPLAIN` 选项仍待支持。`CAT-12`、`QRY-07` 与 `OPT-16` 保持部分支持。[功能测试](test-report.md#explain-inherited-groups-dec01)

## 2026-12-01 · 从总表按地区统计，再用 HAVING 筛选

对普通继承表分组后，可以按地区、笔数或总额过滤。已经与 PostgreSQL 18.6 核对真实空值、分组小计、只有筛选才用到的汇总值，以及文本和二进制参数。该版本对带子查询和部分带 `CASE` 的筛选仍有差异，`CAT-12` 和 `QRY-07` 继续列为部分支持。[测试与限制](test-report.md#inherited-having-dec01)

## 2026-12-01 · 总表按地区统计时合并子表订单

`9c0c2842` 可从同一个总表统计多层地区表的订单。同一张表继承多个父表时，每笔订单只参与一次分组。普通列、计算列、只查总表、小计及保存点撤销已与 PostgreSQL 18.6 核对。该版本用 `HAVING` 直接按地区筛选时仍有差异，`CAT-12` 和 `QRY-07` 继续列为部分支持。[查询示例](MANUAL.md#group-inherited-orders) · [测试结果与限制](test-report.md#inherited-groups-dec01)

## 2026-12-01 · 普通父子表的生成列

`392bf3ab` 支持父子表为同一列使用不同的公式。总表查询可读取多层子表的记录，按查询指定的表计算虚拟列。使用 `STORED` 时读取写入时保存的结果。该版本按地区分组时会漏算子表记录，目录与生成列两项继续列为部分支持。[建表与查询测试](test-report.md#inherited-generation-dec01) · [性能测试](performance-report-2026-10-30.md#inherited-generation-cost)

## 2026-12-01 · 同步普通父表及其已有子表

`81cb46e3` 可按普通表继承关系建立或修改发布名单，支持 `ONLY` 和表名后的 `*`。已对照实际复制记录、名单变化、锁持续时间和重启后的提交或撤销。按列发布、按行筛选和跨服务器订阅仍有缺口，`REPL-08` 保持部分实现。该版本更新或删除时仍会漏掉子表，后续版本已单独修复受测写法。[复制结果](test-report.md#publication-inherited-members-dec01) · [设置名单的耗时](performance-report-2026-10-30.md#publication-ordinary-inheritance-cost) · [继承表写入验证](test-report.md#inherited-table-writes-20261201)

## 2026-11-30 · 同步名单的可见性和表锁

`c7ac0957` 可列出同步的表及其列，支持查看自己未提交的修改，以及其他连接已提交的修改。预备事务在重启后仍可提交或撤销。普通表锁已验证八种模式的冲突、保存点升级与恢复。按列发布、行筛选、普通继承表的自动加入和锁等待队列的公平性仍有缺口。`REPL-08`、`TXN-05`、`TXN-06` 和 `TXN-07` 维持部分实现。[名单测试](test-report.md#publication-membership-session-visibility) · [表锁测试](test-report.md#relation-lock-modes-and-savepoints) · [与 PostgreSQL 的耗时对比](performance-report-2026-10-30.md#publication-and-lock-query-cost)

## 2026-11-30 · 多表清空和删除时如何处理继承关系

`4f20b4ae` 支持在同一条清空命令里分别给每张表写 `ONLY` 或 `*`。普通继承表可以按任意先后顺序一起删除，也可以从父表级联删除。已检查保存点、预备事务持锁、同名临时表、外部视图、外键以及强制重启后的数据。分区表的完整行为和其他事务 DDL 仍待验证，`CAT-07`、`CAT-12`、`TXN-05` 保持部分实现。[多表清空](test-report.md#truncate-target-order) · [依赖与恢复](test-report.md#drop-inherited-group) · [耗时](performance-report-2026-10-30.md#inherited-target-list-cost)

## 2026-11-30 · 给表增加或移除父表

`235253b6` 和 PostgreSQL 18.6 在循环继承、删除有子表的父表、删除或改名继承列时返回一致的错误。已检查父表数量、顺序以及重启后的查询结果。该版本尚未处理普通继承表的级联删除和多表删除顺序，继承与事务 DDL 继续列为部分实现。[测试结果](test-report.md#inheritance-parent-ddl) · [耗时](performance-report-2026-10-30.md#inheritance-parent-ddl-cost)

## 2026-11-30 · 清空多层继承表前先检查父子关系

`f756c158` 一次读取整个继承关系文件，遇到重复记录会在清空前报告错误。已核对多重继承、重复指定目标、回到保存点和三次强制重启后的数据。该版本尚未处理逐表指定 `ONLY` 的语法，继承与事务 DDL 继续列为部分实现。[正确性与恢复](test-report.md#truncate-inheritance-graph-recovery) · [性能测试](performance-report-2026-10-30.md#truncate-inheritance-graph-cost)

## 2026-11-30 · 清空表时保护归档数据和物化视图

`24460364` 修复了跟随外键时多清普通继承子表的问题。`67a31a28` 会在清空前识别视图、索引和序列，选错对象后可以回到保存点，保住事务先前的写入。`1efaa223` 缩短了本机磁盘上部分自动提交操作的备份时间。继承、事务化 DDL 和保存点三项仍为部分实现。这些版本尚未支持多表命令中逐表指定的 `ONLY` 和表名后的 `*`。通过 SQL 创建独立分区仍有差距。[数据和重启测试](test-report.md#truncate-table-kinds) · [级联测试](test-report.md#truncate-cascade-inheritance) · [不同表大小的耗时](performance-report-2026-10-30.md#truncate-backup-overlap)

## 2026-11-30 · 清空多张表时遇到锁冲突

`a861d29e` 在同一次清空操作中先锁住所有表。即使订单表被另一笔预备事务占用，书目表的数据也能保留。已验证单表、多表、保存点、回滚和恢复。事务与保存点事项 `TXN-05` 仍为部分实现。[功能测试](test-report.md#truncate-locked-group) · [性能对照](performance-report-2026-10-30.md#truncate-locked-group-cost)

## 2026-11-30 · 查询哪些表正在同步

指定普通父表时，项目会漏掉已有子表的写入。向父表及其后代各写入一行，PostgreSQL 18.6 的复制流收到了四行，项目版本 `d4975edc` 只收到父表的一行。`REPL-08` 保持部分实现。[实际复制结果和 SQL 对照](test-report.md#publication-ordinary-inheritance)

在 `03a9ab1f` 上，查询 `pg_catalog.pg_publication_tables` 返回关系不存在。已用 PostgreSQL 18.6 核对另一连接在保存点、提交和撤销前后能看到的名单，`REPL-08` 保持部分实现。[两连接实测与 SQL 用例](test-report.md#publication-membership-session-visibility)

## 2026-11-30 · 修改同一条同步规则

`94c48610` 和 PostgreSQL 18.6 各完成 100 轮两人同时加表的测试，每轮都保留双方的改动。预备事务重启后也能阻止同名修改。本库仍可能在提交前使用新规则，撤销预备事务后也可能保留本应撤销的成员，`REPL-08` 仍为部分支持。[并发与重启](test-report.md#publication-name-writers) · [单连接耗时](performance-report-2026-10-30.md#publication-name-lock-timing)

## 2026-11-30 · 同一张表上的并发回滚

一名用户回滚、另一名用户提交时，本库 `bceebddf` 在同一张表的不同行上连续通过 400 轮验证，133 次重启后数据和唯一索引查询结果均正确。两轮同时提交与回滚的耗时分别为 30.963 和 29.345 毫秒，PostgreSQL 18.6 为 0.356 和 0.477 毫秒。显式表锁模式和同步规则修改期间的表锁仍有差距。[并发验证](test-report.md#concurrent-rollback-repair) · [性能对照](performance-report-2026-10-30.md#concurrent-rollback-timing) · [表锁对照](test-report.md#publication-member-lock-baseline)

## 2026-11-30 · 通过模式名选择同步表

按模式或搜索顺序选择发布成员后，已核对重启、改名和删除重建后的复制记录。`1498718b` 减少了设置多张表时重复读取目录的工作，并修复了表结构文件缺失时可能选错同名文件的问题。`REPL-08` 保持部分实现，跨连接的规则可见性仍待修复。[功能测试](test-report.md#publication-qualified-membership) · [设置规则的开销](performance-report-2026-10-30.md#publication-storage-lookup-cost)

## 2026-11-30 · 同步规则的事务可见性仍有差距

在 `b35629e1` 上，回滚到保存点后，发布规则的创建、修改和删除仍然生效。另一个连接写入两张表时，复制预览可能按尚未提交的规则选错表。`REPL-08`、`TXN-05` 仍为部分实现。[双连接与实际复制输出](test-report.md#publication-transaction-rollback-baseline)

## 2026-11-30 · 预备事务结束后可以清理并重用编号

已结束事务遗留的状态文件可以在重试或重用编号时清理。对一次清理失败、重启可见性和同名争用已有独立验证。`TXN-05` 仍为部分实现。[测试结果](test-report.md#prepared-terminal-name-reuse) · [计时](performance-report-2026-10-30.md#prepared-terminal-name-reuse-cost)

## 2026-11-30 · 导入时利用整数唯一索引定位已有记录

单列整数唯一索引可以加快普通表按已有编号导入更新。缺少索引项、索引项指错记录和保存点恢复均已验证。全新编号导入仍要检查表，部分对照变慢。`DML-02`、`CONS-01` 保持部分实现。[正确性](test-report.md#secondary-index-conflict-hit) · [计时](performance-report-2026-10-30.md#secondary-index-conflict-hit-cost)

## 2026-11-30 · 指定重复编号规则的导入共用撤销准备

普通表明确指定一个唯一编号时，当前的跳过或更新路径可以为整批准备一次撤销。导入中途出现无效外键时已核对整批撤销、保存点之前的写入和结果行。`DML-02`、`TXN-05` 仍为部分实现。[功能验证](test-report.md#targeted-insert-statement-rollback) · [耗时](performance-report-2026-10-30.md#targeted-insert-statement-cost)

## 2026-11-30 · 写入时直接读取发布规则

普通写入可以直接在文件内容中核对操作和表名。读写目录和检查损坏文件仍按原来的规则进行。发布列清单、行筛选和按模式发布仍待实现。 `REPL-08`、`DML-01` 为部分实现。[验证](test-report.md#publication-rule-read) · [耗时](performance-report-2026-10-30.md#publication-rule-read-cost)

## 2026-11-30 · 批量冲突更新减少锁状态整理

已有主键或唯一编号发生冲突时，更新重试只恢复该次尝试涉及的行锁。单条写入、不同隔离级别的等待及旧版待确认写入重启通过。 `DML-02`、`CONS-01` 为部分实现。[验证](test-report.md#conflict-retry-locks) · [耗时](performance-report-2026-10-30.md#conflict-retry-lock-cost)

## 2026-11-30 · 跨页版本撤销共享日志同步

受测的普通日志表完整回滚一条跨页版本更新时，可在一处持久化边界写好两个页的日志。任一页无法即时取得时采用已有的逐页处理。`TXN-05` 和 `WAL-05` 保持部分实现。[恢复、重试和并发](test-report.md#paired-undo-wal-validation) · [同步次数](performance-report-2026-10-30.md#paired-undo-wal-cost)

## 2026-11-30 · 一次撤销整条普通批量插入语句

受测的普通表批量插入路径由外层语句保存撤销状态。整批失败时保留此前成功的语句结果。已核对直接写入、查询作为输入、索引写入失败及触发器异常。`DML-01` 和 `TXN-05` 保持部分实现。[验证范围](test-report.md#ordinary-batch-insert-rollback) · [耗时对照](performance-report-2026-10-30.md#ordinary-batch-insert-cost)

## 2026-11-29 · 让后来的写入等待确定主键是否可用

受测普通表的主键插入、改号和删除在事务结束前会保留受影响的编号。`ON CONFLICT` 和普通更新使用相同的编号保护，旧版本写出的待确认状态也能在恢复时还原这项保护。`CONS-01`、`DML-02` 和 `TXN-05` 保持部分实现。[并发和恢复对照](test-report.md#primary-key-concurrent-writes)

## 2026-11-29 · 按日志位置查找待确认事务

数据库可以从末尾沿已校验的位置定位一笔普通预备事务的准备记录。日志分段或位置无法核对时沿用逐条扫描。恢复、状态文件清理失败和同编号并发测试通过。`TXN-05` 和 `WAL-05` 保持部分实现。[验证范围](test-report.md#prepared-wal-tail-validation)

## 2026-11-29 · 按普通唯一编号导入时读取当前记录

未启用行级权限的普通非分区表指定非主键唯一约束或索引时，`INSERT ... ON CONFLICT DO UPDATE` 可以等待冲突事务，再根据最新记录判断条件。对照覆盖三种隔离级别、超时、更新改号、外键和重启。`DML-02`、`CONS-01` 保持部分实现。主键、部分索引和分区表仍需验证。[并发测试](test-report.md#upsert-current-unique-row)

## 2026-11-29 · 导入时等原事务释放主键

`b4139418` 在主键冲突的普通表用例仍会提前返回或报内部错误。并发改号时也复现了旧编号被提前复用、原事务无法回滚的问题。PostgreSQL 18.6 会等原事务结束再判断。`DML-02`、`CONS-01` 和 `TXN-05` 保持部分实现。[双连接对照](test-report.md#primary-conflict-wait-baseline)

## 2026-11-29 · 一条导入语句只能修改同一记录一次

普通非分区表的 `INSERT ... ON CONFLICT DO UPDATE` 可以识别同一条语句刚写的行。再次尝试修改时会返回 `21000` 并撤销语句。普通主键、唯一约束和复合唯一索引的用例已通过。主键并发、部分索引和分区仍需按各自场景验证。`DML-02` 保持部分实现。[测试](test-report.md#reject-duplicate-updates-one-statement) · [性能](performance-report-2026-10-30.md#repeated-import-update-cost)

## 2026-11-29 · 导入遇到已有记录时检查三份数据的行权限

`a83ea858` 在指定非主键唯一列的 `ON CONFLICT DO UPDATE` 上复现了拟插入记录、已经存在的记录、更新结果之间的权限差距。对照还覆盖多行语句撤销和等待另一连接提交。`SEC-08` 按用户要求暂缓。[验证结果](test-report.md#upsert-row-policies-baseline)

## 2026-11-29 · 核对同一条批量写入何时会再次更新同一行

`a83ea858` 在四类冲突目标上未返回 PostgreSQL 用于重复更新的 `21000`。两连接对照还复现了等待后读取旧行、冲突编号释放后无法重试的差距。`DML-01` 和 `CONS-01` 保持部分实现。[复现 SQL 与对照结果](test-report.md#upsert-repeated-update-baseline)

## 2026-11-29 · 普通写入完整回滚时合并表文件同步

管理数据目录的服务器在撤销普通表的插入与更新时，可在发布结束状态之前一次同步表文件。日志在页改动发布前同步。分区、保存点、未记录日志的表以及部分改表撤销仍需继续研究与验证。`TXN-05` 和 `WAL-07` 保持部分实现。[回滚验证](test-report.md#rollback-batched-table-sync) · [性能对照](performance-report-2026-10-30.md#rollback-batched-table-sync-cost)

## 2026-11-29 · 同一个预备事务只有一个最终决定

预备、提交和回滚在同一个编号上使用同一把保护锁。状态文件和咨询锁都在释放编号前处理。该版在删除状态文件失败后，旧编号仍可能挡住后续事务。该情况已在 `b35629e1` 修复。`TXN-05` 保持部分实现，同表不同编号的同时终结和分区写入仍需继续验证或实现。[并发与恢复](test-report.md#prepared-name-decisions) · [编号复用对照](test-report.md#prepared-name-reuse-after-cleanup-failure) · [性能对照](performance-report-2026-10-30.md#prepared-name-decision-cost)

## 2026-11-29 · 检查整数是否重复和返回整数最值

普通表检查单列有符号整数是否唯一时，可直接比较已经存储的整数。读回刚保存的最小 `bigint` 时，按实际的空值标记解释该值。相关 `DML-01`、`CONS-01`、`TYPE-01` 保持部分实现。[测试与恢复](test-report.md#signed-integer-unique-tests) · [写入耗时](performance-report-2026-10-30.md#signed-integer-unique-cost)

## 2026-11-29 · 有等待连接时结束普通预备事务

`TXN-05` 保持部分实现。常规服务器的普通表上，等待立即唯一编号的 INSERT 会在等待期间释放该语句的表意向锁，同时保留数据库的表结构保护。两笔兼容的预备事务可以占用同一张表，重启后可分别决定提交或回滚。专用索引的整文件交接、不同存储引擎的缓存交接、并发发出最终决定及分区写入仍需继续核对。[恢复和并发用例](test-report.md#prepared-waiting-writers-tests) · [性能对照](performance-report-2026-10-30.md#prepared-waiting-writers-cost)

## 2026-11-29 · 指定唯一编号的 DO NOTHING 等待后再决定

普通非分区表上，以非主键唯一列、具名复合约束或普通复合唯一索引为目标的 `DO NOTHING` 已在正式构建 `015764f9` 上验证。读已提交等待写入结束，可重复读和可串行化核对原来的快照。另验证目标与其他约束的检查顺序、权限和重启后的编号保护。`CONS-01`、`DML-01` 和 `TXN-05` 仍为部分实现。主键、无目标形式的高隔离级别、并发 `DO UPDATE` 均需后续验证和实现。[测试范围](test-report.md#targeted-conflict-ignore-tests) · [后续恢复用例](test-report.md#prepared-waiting-writers-tests)

## 2026-11-29 · 普通唯一约束防止并发提交重复编号

以前的 `2c82560b` 在受测的 12 组普通 INSERT 和 UPDATE 配对中，有 10 组留下重复编号。新版 `1ca37b39` 通过了全部 12 组，另通过回滚后重试、复用刚删除的编号及预备事务重启测试。同一条 UPDATE 可以复用前面处理的行已腾出的编号。

`1ca37b39` 在读已提交下支持省略目标的 `ON CONFLICT DO NOTHING` 等待后跳过插入。这个版本在指定目标列的并发用例中，`DO NOTHING` 和 `DO UPDATE` 分别返回 `23505` 和 `XX000`。同一用例在 PostgreSQL 18.6 中会分别跳过或更新已有行。可重复读下，PostgreSQL 18.6 对快照中看不到的后来提交行返回 `40001`。可延迟主键、分区唯一性和 `NULLS NOT DISTINCT` 仍有缺口。[双连接和恢复测试](test-report.md#immediate-unique-concurrency-tests) · [性能对照](performance-report-2026-10-30.md#immediate-unique-concurrency-cost)

## 2026-11-29 · 普通唯一键更新的耗时和并发差距

普通表更新存储的唯一键时，可以按页复用已结束事务状态。CONS-01 仍为部分实现。对照单列约束、复合约束和显式唯一索引，12 组并发写入同一新编号的 INSERT 或 UPDATE 组合中，本库 `2c82560b` 有 10 组允许两笔事务都提交并留下重复编号，PostgreSQL 18.6 的 12 组都只保留一条记录。单条语句按记录顺序移动编号并使用前面刚空出的编号时，受测 PostgreSQL 允许 `UPDATE t SET k=k-1`，本库 `2c82560b` 返回 `23505`。[正确性和恢复测试](test-report.md#unique-page-status-tests) · [性能对照](performance-report-2026-10-30.md#unique-page-status-cost)

可用 `t(id int PRIMARY KEY, k int UNIQUE)` 复现。表中先写入 `(1,10)` 和 `(2,20)`。连接甲开启事务，把记录 1 的 `k` 改成 30，保持事务开启。连接乙开启事务并把记录 2 的 `k` 也改成 30。在乙返回后分别提交，该版本中的两条记录的 `k` 都是 30。PostgreSQL 的连接乙在设定 `lock_timeout` 后等待超时，提交时回滚。

## 2026-11-29 · 修复并发复用已删除或已改号记录的旧编号

普通表的可延迟唯一约束能等待另一事务完成删除或改号，再按提交或回滚结果决定旧编号能否复用。CONS-01 仍为部分实现。如果另一事务只插入一个尚未提交的新编号并推迟检查，PostgreSQL 18.6 的立即检查会等待，本库的立即检查会先接受写入。普通和可延迟的 `UNIQUE NULLS NOT DISTINCT` 建表语法均已复现差距，本库返回 `42601`。可延迟主键和分区唯一性仍需单独核对。[双连接和恢复测试](test-report.md#unique-reuse-concurrent) · [性能对照](performance-report-2026-10-30.md#unique-reuse-concurrent-cost)

## 2026-11-29 · 补齐普通表可延迟唯一约束的语句检查

普通表的单列和多列 `UNIQUE` 可以设置为语句结束或提交时检查。已验证检查前的编号交换、真正的重复值、回滚、预备事务恢复和同编号并发写入。唯一约束（CONS-01）仍为部分实现。一笔事务删除记录或更换编号后尚未提交时，另一笔事务试图复用旧编号，PostgreSQL 18.6 等待原事务，旧版 `dbb50ba4` 会提前报重复。可延迟主键、分区唯一性和 `NULLS NOT DISTINCT` 仍需单独核对。[协议、并发和恢复测试](test-report.md#deferrable-unique-statements) · [性能对照](performance-report-2026-10-30.md#deferrable-unique-cost)

## 2026-11-29 · 合并同一外键的旧键检查

普通表连续改动同一外键的多个被引用键时，提交、预备事务及切回立即检查可以共享扫描。外键（CONS-02）仍为部分实现。分区表、按索引定位子表引用及其余外键动作还需核对。[测试报告](test-report.md#deferred-parent-batch-tests) · [性能报告](performance-report-2026-10-30.md#deferred-parent-batch-cost)

## 2026-11-29 · 使用现有唯一索引核对延迟外键

受测的普通单列唯一键可通过索引定位实际可见的编号，两轮实测覆盖多个订单共用编号和各用不同编号。外键（CONS-02）保持部分实现。批量移动旧键时的反向扫描、分区表和其他动作仍有差距。[测试报告](test-report.md#deferred-key-index-checks) · [耗时](performance-report-2026-10-30.md#deferred-key-index-cost)

## 2026-11-29 · 延迟检查普通表的被引用键

普通表可把 `NO ACTION` 外键对被引用键的更新或删除推迟到提交。已核对提交前修复、改名、保存点、预备事务及恢复，还对照了整数、数值和复合键的并发写入。CONS-02 保持部分实现。分区表和更多比较规则仍有差距。[`RESTRICT` 的错误代码已修复](#incoming-keys-20261226)。[测试报告](test-report.md#deferred-parent-keys) · [性能报告](performance-report-2026-10-30.md#deferred-parent-keys-cost)

## 2026-11-29 · 普通表重算时检查外键

已与 PostgreSQL 18.6 对照普通表换存储公式时的外键检查，包括双向引用、自引用、复合键、`NOT VALID`、延迟事件和失败恢复。外键（CONS-02）和生成列（CONS-05）均保持部分实现。分区表和递归修改子表仍有差距。[测试结果](test-report.md#foreign-key-generation-expression) · [性能对照](performance-report-2026-10-30.md#foreign-key-generation-expression-cost)

## 2026-11-29 · 改表备份子目录的校验和恢复

写入失败、未提交改表重启回滚及已提交备份清理已复核。启动恢复（WAL-05）和文件耐久性（WAL-07）保持部分实现。按关系回滚和断电条件仍需验证。[验证与限制](test-report.md#transaction-backup-nested-file-tests)

## 2026-11-29 · 列定义修改后的恢复

普通表单条改公式或默认值已核对提交、中途故障和重启行为。生成列（CONS-05）和启动恢复（WAL-05）继续记为部分实现。分区表和更完整的目录日志还待补齐。[恢复结果](test-report.md#column-definition-autocommit-tests) · [性能对照](performance-report-2026-10-30.md#column-definition-autocommit-cost)

## 2026-11-29 · 修改或取消生成列的公式

普通表支持更换虚拟、存储公式，以及取消存储公式并继续读写该列。分区表、递归修改子表和完整的表达式依赖仍待实现。生成列（CONS-05）继续记为部分实现。[对照结果](test-report.md#replace-generation-expression) · [改表耗时](performance-report-2026-10-30.md#replace-generation-expression-cost)

## 2026-11-29 · 声明生成列时核对引用

建表和加列现在会拒绝受测的不存在的列、其他表、自身或其他生成列，以及虚拟公式中的自定义类型和函数。完整的函数不变性、特定存储类型及表达式依赖记录仍待补齐。CONS-05 记为部分实现。[对照结果](test-report.md#generated-formula-checks)

## 2026-11-29 · 生成列的默认计算方式

建表和加列都默认创建虚拟生成列，已核对新旧表重启后的定义与结果。这一轮的公式校验缺口已在[后续对照](test-report.md#generated-formula-checks)中收窄。自定义复合类型等存储生成列也有未通过的用例。生成列（CONS-05）继续记为部分实现。[对照范围与差异](test-report.md#generated-kind) · [读写耗时](performance-report-2026-10-30.md#generated-kind-cost)

## 2026-11-29 · 有序的数组、字符串和整数筛选

列出部门班次时已经可以同时指定工时空值位置和第二个排序列。汇总函数（FUNC-02）、分组查询（QRY-07）和生成列（CONS-05）仍为部分实现。已记录按列授权时的误拒绝，以及旧版允许虚拟生成列声明为自定义域的问题。后者已在[生成列测试](test-report.md#generated-kind)中复测。[对照结果](test-report.md#shift-order-range) · [性能测试](performance-report-2026-10-30.md#shift-order-range-cost)

## 2026-11-29 · 分组汇总函数的筛选条件

普通表中按生成列筛选后计数、求和及有序汇总的对照已更新。生成列（CONS-05）、分组（QRY-07）、汇总函数（FUNC-02）均保持部分实现。[具体查询与剩余差异](test-report.md#group-filter-values) · [性能报告](performance-report-2026-10-30.md#group-filter-cost)

## 2026-11-29 · 按生成列分组，跳过无关备注

生成列（CONS-05）、分组（QRY-07）和汇总函数（FUNC-02）三项保持部分实现。普通表的分组键、直接汇总参数以及数组中的若干虚拟列读取已与 PostgreSQL 18.6 对照。生成列作过滤条件、带引号的汇总参数和部分分区建表还有差异。[检查范围](test-report.md#grouped-input-read) · [计时](performance-report-2026-10-30.md#grouped-input-read-cost)

## 2026-11-29 · 分组列、别名和文本排序

分组、汇总函数和排序仍为部分实现。分组列与加法的 213 项对照、相同语言设置的 60 项文本排序对照全部与 PostgreSQL 18.6 一致。使用未输出的分组列排序、把分组结果写入其他表，以及同名列干扰汇总函数内的加法仍需处理。[具体查询和限制](test-report.md#grouped-column-identities) · [性能报告](performance-report-2026-10-30.md#grouped-column-cost)

## 2026-11-29 · 按部门汇总时检查过滤、排序和取号

分组和汇总函数两项（QRY-07、FUNC-02）仍为部分实现。三种客户端读取方式下，本轮 96 项过滤和排序对照、36 项多汇总对照、36 项零行和常量错误对照均与 PostgreSQL 18.6 一致。两表连接后汇总、从分组查询写入，以及与外层行无关的排序子查询仍有差异。[测试结果](test-report.md#grouped-order-checks) · [性能报告](performance-report-2026-10-30.md#grouped-order-cost)

## 2026-11-29 · 整数权限标记和分组汇总

`TYPE-02`、`FUNC-02`、`SQL-01` 仍为部分实现。这次修复了整数按位筛选、不同宽度的运算结果、分组汇总和参数类型判断。权限标记的 1,857 项表达式对照、74 项读写及参数场景、139 项汇总对照均与 PostgreSQL 18.6 一致。浮点数的特殊值、更多关键字列名以及聚合状态的合并和序列化仍需单独验证。[SQL 示例](MANUAL.md#export-access) · [测试结果](test-report.md#integer-bitwise-checks) · [性能报告](performance-report-2026-10-30.md#integer-bitwise-cost)

## 2026-11-29 · 中文、表情和非法编码

`SQL-01` 保持部分实现。在本次 UTF-8 测试中，查询、写入、带参数的语句和列名能使用 PostgreSQL 的 Unicode 转义。上一轮发现的零字节和代理对差异已在这组输入中修正。先前测出的部分关键字列名仍有差异。当时额外检查的 `SELECT 1 & 3` 报 `42883`，后续版本已返回 1。[输入与错误码](test-report.md#unicode-escape-checks) · [性能测量](performance-report-2026-10-30.md#unicode-escape-cost)

## 2026-11-29 · 分行写的查询和发布选项

SQL-01 和 REPL-08 仍为部分实现。本次覆盖单引号字符串、转义字符串、位字符串和发布动作名称的换行拼接。上一轮发现的两种发布选项差异已经修复。SQL 仍有按文字重新解析的地方，复制仍缺少按条件筛选行、按列发布和订阅端自动写入。[对照测试](test-report.md#continued-text-checks) · [查询与写入耗时](performance-report-2026-10-30.md#continued-text-cost)

<a id="publication-sql-limits"></a>
## 2026-11-29 · 发布操作选择和写入时的目录检查

REPL-08 与 DML-01 继续列为部分实现。创建和修改发布规则的 106 次对照中，104 次与 PostgreSQL 18.6 的结果一致。七次从复制槽读取的操作和行值也一致。按条件选行、指定要发布的列和按模式发布仍未实现。在 `pg_catalog.pg_publication` 中按发布名查四个操作开关时，PostgreSQL 返回一行，本库返回 `42P01`。

当时的版本还有一处影响查询结果的差异。PostgreSQL 把用换行分开的 `'in'` 和 `'sert'` 读成 `insert`。在旧版中，作为发布选项或 INSERT 值会报 `42601`，单独 SELECT 会只返回 `in`。这类值可以放在一对单引号内。

本库写入时减少了处理无关索引和发布文件的工作，一条多行插入仍会反复打开目录。[功能对照](postgresql-comparison.md) · [客户端与恢复测试](test-report.md#publication-action-checks) · [写入性能](performance-report-2026-10-30.md#directory-write-cost)

## 2026-11-29 · 写入时按组查找可用空间

STO-05 仍为部分实现。本库在内存中保存分组最大值，保留现有磁盘文件格式。已覆盖另一进程修改记录、文件替换、内存不足及重启读回。与 PostgreSQL 相比，通过缓冲区和预写日志管理这些文件、记录每页是否全部冻结，以及损坏后的自动重建仍有差距。[测试结果](test-report.md#map-search-checks) · [性能报告](performance-report-2026-10-30.md#map-search-cost)

## 2026-11-29 · 整数索引取数时复用同一页

P0-08、TXN-03 仍为部分实现。普通整数主键分页、部分按区间的修改，以及合并写入按普通整数索引匹配时，能在连续访问的一页上共用已确定的事务状态，并核对行里的整数键值。不同查询之间的事务状态分页缓存及更多索引类型仍需单独验证。[性能报告](performance-report-2026-10-30.md#integer-index-page-cost) · [测试记录](test-report.md#integer-index-page-rows)

## 2026-11-29 · 扫描时判断行是否可见，以及崩溃后的两阶段提交

P0-08、TXN-03、WAL-01 和 TXN-05 均为部分实现。普通堆表扫描现在可以在单页内复用已完成事务的状态。跨查询共享的分页事务状态缓存仍有差距。普通表本轮覆盖了撤销早先事务、恢复同页已准备的写入、提交和撤销两种决定。分区写入的两阶段事务仍有限制。[扫描测试](test-report.md#scan-status-test) · [恢复测试](test-report.md#prepared-crash-rows)

## 2026-11-29 · 在含多种数据类型的普通表上计数

QRY-07 和 OPT-01 仍为部分实现。对普通表的整行计数、直接读取列的非空计数以及受支持的筛选，已能避免先保存全部输入行。复杂分组、并行聚合和索引覆盖计数仍需单独验证。[查询示例](MANUAL.md#count-filled-columns) · [测试结果](test-report.md#mixed-column-count-20261129) · [性能报告](performance-report-2026-10-30.md#mixed-column-count-cost-20261129)

## 2026-11-29 · 客户端读取多行结果

客户端协议（PROTO-04）仍为部分实现。已核对多行合并发送后的行内容、错误前已返回的行、未发送 Sync 时分批读取和 TLS 传输。预编译查询仍有列描述、错误顺序和末批行数差异。[查询示例](MANUAL.md#receive-query-rows) · [测试结果](test-report.md#data-row-delivery-20261129) · [性能报告](performance-report-2026-10-30.md#data-row-cost-20261129)

## 2026-11-29 · 内置和自定义的 text 函数

网络类型（TYPE-10）仍为部分实现。原有网络地址转换对照中的 30 项函数写法已经通过，其他类型域、结果描述和部分错误时机仍有差异。[查询示例](MANUAL.md#text-function-address) · [测试结果](test-report.md#text-function-address-20261129) · [性能报告](performance-report-2026-10-30.md#text-function-cost-20261129)

## 2026-11-29 · 将网络地址转换为字符列

IPv4 和 IPv6 主机地址转换为 `text`、`varchar` 和 `char` 时会带上完整前缀长度。客户端测试覆盖每个合法的 IPv4 和 IPv6 前缀长度。网络类型一项（TYPE-10）仍为部分实现，函数调用和自定义域等剩余差异见测试报告。[查询示例](MANUAL.md#network-address-text) · [测试结果](test-report.md#network-address-text-20261129) · [性能报告](performance-report-2026-10-30.md#network-address-text-cost-20261129)

## 2026-11-29 · 指定排序运算符和倒序分页

普通查询可以按内置运算符决定顺序和空值的位置。用整数主键倒序取前几行时可以提前停止读取。自定义复合类型的运算符查找、分组结果的排序等仍有差异，排序（QRY-10）、集合查询（QRY-06）和枚举（TYPE-08）仍为部分实现。[查询示例](MANUAL.md#reverse-order-status) · [测试结果](test-report.md#reverse-order-status-20261129) · [性能报告](performance-report-2026-10-30.md#reverse-order-status-cost-20261129)

## 2026-11-29 · 按自定义的状态顺序排序

普通查询和 `UNION ALL` 可以复用每个状态在类型声明中的位置。`DISTINCT` 能区分空标签与 NULL。排序（QRY-10）、集合查询（QRY-06）和枚举（TYPE-08）继续列为部分实现。本轮记录的显式排序运算符随后已有修正，分组后排序和两种错误的报告时机仍有差异。[SQL 示例](MANUAL.md#sort-order-status) · [测试结果](test-report.md#sort-order-status-20261129) · [性能报告](performance-report-2026-10-30.md#sort-order-status-cost-20261129)

## 2026-11-29 · 接收单个枚举参数

客户端可以用文本和二进制传入订单状态。两次传入相同类型时，数据库可以在同一条绑定消息中复用类型信息。用户类型的协议输入输出（PROTO-05）、枚举（TYPE-08）和域（TYPE-19）继续列为部分实现。自定义约束的检查时机和事务内给在用标签改名仍有差异。[验证范围](test-report.md#send-order-status-20261129) · [性能对照](performance-report-2026-10-30.md#send-order-status-cost-20261129)

## 2026-11-29 · 从实际状态和计划状态中选择

`CASE` 和 `COALESCE` 可以保留同一标量域的类型，也能在域和它的基础枚举之间选择共同类型。客户端用二进制发送枚举参数时仍有差异。表达式类型选择（SQL-07）和域（TYPE-19）继续列为部分实现。[测试结果和余下差异](test-report.md#fallback-order-status-20261129) · [性能对照](performance-report-2026-10-30.md#fallback-order-status-cost-20261129)

## 2026-11-29 · 用同名函数读取两种订单状态

同名函数能按参数声明区分枚举和基于它定义的域。默认参数、可变参数和复合类型仍需要进一步实现和验证。函数选择（SQL-09）和域（TYPE-19）继续列为部分实现。[验证结果和剩余差异](test-report.md#order-status-functions-20261129) · [性能报告](performance-report-2026-10-30.md#order-status-functions-cost-20261129)

## 2026-11-29 · 按枚举顺序统计订单状态

普通不分组查询可以边读边取最早或最晚的状态。直接把枚举上定义的域传给最值函数会报错，显式转换后可以查询。主测试的 245 组结果与 PostgreSQL 18.6 一致，单独显示部分表达式类型以及自定义函数的选择仍有差距。聚合查询（QRY-07）保持部分实现。[测试明细](test-report.md#delivery-stage-order-20261129) · [性能对照](performance-report-2026-10-30.md#delivery-stage-order-cost-20261129)

## 2026-11-28 · 按整数主键查最小值和最大值

普通表按单列整数主键取最小值和最大值，可以从索引两端读取。枚举列去重后求最值，按声明的顺序比较。其他索引、分组统计、枚举上定义的域和复杂筛选仍有差距。聚合查询（QRY-07）和查询计划选择（OPT-01）继续列为部分实现。[测试明细](test-report.md#order-number-range-20261128) · [耗时对照](performance-report-2026-10-30.md#order-number-range-cost-20261128)

## 2026-11-28 · 按指定顺序求平均值和最值

普通的不分组查询可以给平均值、最小值、最大值及布尔统计指定输入顺序。整数去重后可以直接计数、求和及求平均值。使用相同文本排序规则的 229 组对照与 PostgreSQL 一致。权限错误的消息顺序、分组查询和其他数据类型仍有差距，QRY-07 保持部分实现。[验证结果](test-report.md#ordered-prices-20261128) · [性能报告](performance-report-2026-10-30.md#ordered-prices-cost-20261128)

## 2026-11-28 · 统计不同的商品或价格

对整张表统计不重复的整数时，每个不同的编号只计入一次，省去了反复遍历已有编号的开销。单独计算不同整数的平均值、最小值和最大值可以得到正确结果。平均值函数内指定排序、自定义类型和部分客户端返回格式仍有差异，聚合查询（QRY-07）继续列为部分实现。[测试结果](test-report.md#distinct-products-20261128) · [性能报告](performance-report-2026-10-30.md#distinct-products-cost-20261128)

## 2026-11-28 · 按文本编号查一笔订单或一段订单

默认排序的文本列可以通过 GiST 查少量订单，范围很宽时可以改为顺序读表。索引仍需读完整个文件，与 PostgreSQL 的分页索引树有差距。完整 GiST 能力（IDX-07）仍待验证，查询计划的成本选择（OPT-01）仍为部分实现。[测试结果](test-report.md#text-order-code-20261128) · [性能报告](performance-report-2026-10-30.md#text-order-code-cost-20261128)

## 2026-11-28 · 按主键范围分别统计

普通表上的多个统计都按整数主键筛选时，可以把需要的编号范围合在一起读取。每项统计仍单独检查条件。分组查询、依赖运行时参数的范围和一般的查询计划成本选择仍有差距，QRY-07 和 OPT-01 继续列为部分实现。[测试](test-report.md#aggregate-key-filter-20261128) · [耗时](performance-report-2026-10-30.md#aggregate-key-cost-20261128)

## 2026-11-28 · 全表合计整数

不分组的 `SUM(integer)` 和 `SUM(smallint)` 可以边读取边相加。复杂分组、聚合内的排序与去重仍列在 QRY-07 中，该项保持部分实现。[验证结果](test-report.md#integer-sum-20261128) · [与 PostgreSQL 的速度对比](performance-report-2026-10-30.md#integer-sum-cost-20261128)

## 2026-11-28 · 列默认值中的函数

常用聚合、窗口函数或返回多行的函数写入列默认值时会报错。同名普通函数按查找顺序和参数类型处理。字符串、JSON 和部分聚合语法尚未覆盖，SQL-05 和 CAT-07 继续记为部分实现。 [测试](test-report.md#default-functions-20261128) · [耗时](performance-report-2026-10-30.md#default-function-cost-20261128)

## 2026-11-28 · 重复加列时保留原定义

同时添加同名列，最终使用成功加列者的默认值。事务回滚后，等待的连接可以添加自己的列。实际加列和回滚依然使用数据库级写锁与备份，`CAT-07` 仍为部分实现。 [测试](test-report.md#skip-existing-column-20261128) · [耗时](performance-report-2026-10-30.md#skip-existing-column-cost-20261128)

## 2026-11-28 · 建表和修改列时验证默认值

拒绝默认值中的列引用和子查询。普通表和临时表都能保护自动编号与计算列的定义，相关回滚和恢复已验证。`SQL-05`、`CAT-07`、`CONS-05`、`CONS-06` 仍为部分实现。 [逐组结果](test-report.md#column-default-rules-20261128) · [耗时](performance-report-2026-10-30.md#column-default-ddl-cost-20261128)

## 2026-11-28 · 宽表使用算式默认值

写入大量算式默认值的耗时下降。列名是星号时，存储的生成列及检查约束可读取对应值。此轮旧版本仍会接受引用其他列的默认值。DML-01、SQL-07 继续列为部分实现。 [执行结果](test-report.md#expression-inputs-20261128) · [写入耗时](performance-report-2026-10-30.md#expression-default-cost-20261128)

## 2026-11-28 · 宽表写入固定默认值

固定值可以直接进入原有类型检查和求值步骤，省去对同一行其他列的重复整理。含默认值的写入专项中，新旧程序 52/52 组结果相同，其中 49 组符合 PostgreSQL 18.6。DML-01 和 SQL-07 继续列为部分实现。[测试报告](test-report.md#literal-default-rows-20261128) · [宽表写入耗时](performance-report-2026-10-30.md#literal-default-cost-20261128)

## 2026-11-28 · 没有列的表支持插入、删除和撤销

普通表支持默认行、按查询结果批量写入、逐行返回计算值、保存点和事务回滚。来源可以是普通表，也可以是已支持的返回多行的函数。涉及的 DML-01、QRY-13 和 PROTO-03 仍为部分实现。 [写入测试](test-report.md#zero-column-writes-20261128) · [宽表和零列表耗时](performance-report-2026-10-30.md#zero-column-write-cost-20261128)

## 2026-11-28 · 删列后保留其他列的编号

普通表删除一列后，系统目录保留它的位置。默认值、注释、序列归属和查询返回的来源列号继续指向原来的列。系统目录、依赖处理和整个查询协议仍分别按 `CAT-02`、`CAT-06` 和 `PROTO-03` 记为部分实现。 [验证结果](test-report.md#dropped-columns-20261128) · [性能测量](performance-report-2026-10-30.md#dropped-columns-cost-20261128)

## 2026-11-28 · 普通表星号的列顺序

星号展开时按表中有效列的顺序返回。带引号的同名列可单独取出。上轮三组金额差异已通过，当时尚未保留的删列后来源编号，已在本日后续修改中对齐。`SQL-02`、`SQL-04`、`PROTO-03` 保持部分实现。[测试报告](test-report.md#table-star-20261128) · [性能报告](performance-report-2026-10-30.md#table-star-cost-20261128)

## 2026-11-28 · 查询结果中的小数精度

普通表查询中的显式 `numeric(p,s)` 转换会把总位数和小数位数交给客户端。已复核早期数组测试中三个单独因标量金额精度而失败的请求。扩展查询和数值类型仍有其他差异，`PROTO-03`、`TYPE-01` 保持部分实现。[测试报告](test-report.md#table-cast-20261128) · [性能报告](performance-report-2026-10-30.md#table-cast-cost-20261128)

## 2026-11-28 · 减少查询中重复的类型分析

已有声明的简单参数和普通列可以直接取得输入类型。当时 96 组协议对照中，9 组在整数别名的查询执行、自定义域或 numeric 精度上与 PostgreSQL 18.6 有差异。`SQL-07` 保持部分实现。[测试报告](test-report.md#input-types-20261128) · [性能报告](performance-report-2026-10-30.md#input-type-cost-20261128)

## 2026-11-28 · 写入返回列的说明

`UPDATE ... FROM` 和 `DELETE ... USING` 的返回列可在执行前取得。支持本次验证的写入型 `WITH`、SQL `EXECUTE`、星号、别名和标量子查询。每张来源表只整理一次有效列号，保留各输出位置的顺序。部分自定义函数的类型选择、未确定的参数类型和完整的扩展协议仍有差距。DML-05、PROTO-03 和 PROTO-04 保持部分实现。 [用法](MANUAL.md#describe-write-results) · [测试报告](test-report.md#returning-describe-20261128) · [性能报告](performance-report-2026-10-30.md#returning-describe-cost-20261128)

## 2026-11-28 · 参考其他表写入时，可从来源记录取得复合主键

当条件能确定目标的完整复合主键时，更新和删除可以用来源键查索引并保留每条修正的原始位置。来源中有 NULL、使用其他排序规则、事务快照不适用或超出内存预算时，有逐行检查路径。`DML-03` 保持部分实现，部分键和任意表达式连接仍有差距。 [测试报告](test-report.md#joined-source-key-20261128) · [性能报告](performance-report-2026-10-30.md#joined-source-key-cost-20261128)

## 2026-11-28 · 更新和删除按复合主键确认订单不存在

在目标表上给出完整复合主键且索引适用于当前快照时，带来源表的写入可以跳过其余目标记录。仍需保留来源查询的取号、报错和数据写入。`DML-03` 保持部分实现，当时来源记录直接提供主键值的写法仍使用原有连接。 [测试报告](test-report.md#joined-composite-miss-20261128) · [性能报告](performance-report-2026-10-30.md#joined-composite-miss-cost-20261128)

## 2026-11-28 · 带来源表的写入用复合主键定位

`UPDATE ... FROM` 和 `DELETE ... USING` 可用已知的完整复合主键跳过无关目标记录。来源读取、锁后复查和结果列仍按原语句执行。`DML-03` 保持部分实现，当时来源记录直接提供主键值的写法仍使用原有连接。 [测试报告](test-report.md#joined-composite-mutation-20261128) · [性能报告](performance-report-2026-10-30.md#joined-composite-mutation-cost-20261128)

## 2026-11-28 · 带附加条件的复合主键更新和删除

按完整主键查找的更新和删除，可以在索引定位后检查状态等条件。可证明无副作用的简单条件可以写在主键比较之前。锁后仍检查完整条件。条件求值次序、NULL、旧快照及回滚恢复均有专项覆盖。`DML-01` 保持部分实现。 [测试报告](test-report.md#composite-mutation-filter-20261128) · [性能报告](performance-report-2026-10-30.md#composite-mutation-filter-cost-20261128)

## 2026-11-28 · 结构化更新和删除复用主键筛选

受测的带 `WITH` 主语句、复合主键参数化写入和更新分析共用已有的候选行筛选。核对了真正读取的候选数量、完整条件、并发、回滚与恢复。`DML-01` 保持部分实现。 [测试报告](test-report.md#bound-mutation-key-20261128) · [性能报告](performance-report-2026-10-30.md#bound-mutation-key-cost-20261128)

## 2026-11-28 · 计划汇总与范围更新使用同一执行路径

文本与 JSON 可单独控制计划、执行总耗时及各步骤计时。受测的结构化更新采用既有的整数主键范围候选，再读取实际行并检查完整条件。回归覆盖写入、回滚、隔离级别和退出恢复。`DML-01`、`OPT-16` 保持部分实现。 [测试报告](test-report.md#explain-summary-20261128) · [性能报告](performance-report-2026-10-30.md#explain-summary-cost-20261128)

## 2026-11-28 · 按查询选项采集行数、耗时和缓存访问

普通 SQL 跳过执行步骤的计数与计时。`TIMING OFF` 保留实际行数，`BUFFERS OFF` 跳过缓存汇总。已对照 PostgreSQL 18.6 的受测读写语句、输出与事务效果。整句汇总、其他计划指标及完整输出结构仍有差异。`OPT-16` 保持部分实现。 [测试报告](test-report.md#explain-timing-20261128) · [性能报告](performance-report-2026-10-30.md#explain-timing-cost-20261128)

## 2026-11-28 · 显示 `VALUES` 的估计和实际行数

受测的独立 `VALUES`、括号写法、`WITH` 和包含 `VALUES` 的集合查询可用文本与 JSON 查看计划。核对了输入及输出行数、语句错误、序列与写入效果和恢复。`SQL-07`、`SQL-11` 和 `OPT-16` 保持部分实现。 [测试报告](test-report.md#explain-values-20261128) · [性能报告](performance-report-2026-10-30.md#explain-values-cost-20261128)

## 2026-11-28 · 简化无排序字面值的读取

无排序的独立 `VALUES` 可直接读取简单整型、布尔和文字。行数限制仍使用现有运算符。核对了整数零、负行数、函数求值、二进制格式与退出恢复。 [测试报告](test-report.md#literal-values-limit-20261128) · [性能报告](performance-report-2026-10-30.md#literal-values-limit-cost-20261128)

## 2026-11-28 · 固定 `VALUES` 的文字类型身份并复用字面值

整列是未知类型输入时选择内置 `text`。用户同名枚举按自己的声明验证标签和返回类型。内置文字采用已解码的字面值，避免逐行重新查找类型。 [协议与恢复](test-report.md#values-text-literals-20261128) · [性能报告](performance-report-2026-10-30.md#values-text-literals-cost-20261128)

## 2026-11-28 · 检查 `VALUES` 的函数和行锁

独立 `VALUES`、作为查询来源的 `VALUES` 及直接 `INSERT ... VALUES` 经过表达式位置检查。`FOR READ ONLY` 可以正常返回数据，行锁误用会报错。引用外层列的聚合以及 `VALUES ... ORDER BY` 中的聚合和窗口函数还存在差异。 [测试报告](test-report.md#values-placement-20261128)

## 2026-11-28 · 独立查询直接返回多行数据

独立 `VALUES` 与带排序或行数限制的写法共用列类型分析和执行路径。已核对数组返回、共同类型转换、文字规则冲突和强制退出恢复。通用类型转换、文字规则和错误行为仍有未覆盖的情况。 [使用手册](MANUAL.md#standalone-values) · [测试报告](test-report.md#standalone-values-20261128)

## 2026-11-28 · 复用文字排序比较器

普通查询的默认文字排序及集合查询中受支持的文字排序可以复用区域设置。测试覆盖按列排序、空值次序、定长字符、磁盘归并和 `WITH TIES`，并核对了磁盘记录中的区域标记。`SQL-10`、`QRY-06` 和 `QRY-10` 保持部分实现。 [测试报告](test-report.md#text-sort-comparison-20261128) · [性能报告](performance-report-2026-10-30.md#text-sort-comparison-cost-20261128)

## 2026-11-28 · 合并查询的文字规则

验证了显式规则的命名、`UNION ALL` 下的隐式规则冲突、外层排序、定长字符填充和系统区域排序。受支持的按字节排序可直接比较。`SQL-10`、`SQL-11` 和 `QRY-06` 保持部分实现。 [测试报告](test-report.md#set-collation-20261128) · [性能报告](performance-report-2026-10-30.md#set-collation-cost-20261128)

## 2026-11-28 · 把合并结果用作查询来源

核对了 `FROM` 和 `JOIN` 中的列别名、重复行、空值、大整数、排序范围、二进制描述与缺少排序的错误。外层顺序读取合并结果时省去一份中间结果。`SQL-11`、`QRY-02` 和 `QRY-06` 保持部分实现。 [测试报告](test-report.md#derived-set-query-20261128) · [性能报告](performance-report-2026-10-30.md#derived-set-query-cost-20261128)

## 2026-11-28 · 表达式中合并带括号的查询

核对了受测的单值、单行、存在性和比较表达式，覆盖各组及合并结果的排序与行数限制，检查了列类型、空值和多行错误。`SQL-04`、`SQL-11`、`QRY-05` 保持部分实现。 [测试报告](test-report.md#parenthesized-subquery-20261128) · [性能报告](performance-report-2026-10-30.md#parenthesized-subquery-cost-20261128)

## 2026-11-28 · 支持单行子查询的多列比较

核对了行比较运算符、空值、列数、行数、序列函数的调用顺序和二进制结果。相关子查询按外层行读取。`SQL-04`、`SQL-11` 和 `QRY-05` 保持部分实现。 [测试报告](test-report.md#direct-row-subquery-20261128) · [性能报告](performance-report-2026-10-30.md#direct-row-subquery-cost-20261128)

## 2026-11-28 · 多列查询减少整数转换

已绑定的内置整数走直接比较，子查询两侧列类型相同可直接核对。受测的多列 `IN` 末行命中和无匹配有所提速。`QRY-05` 保持部分实现。 [测试报告](test-report.md#prepared-integer-comparison-20261128) · [性能报告](performance-report-2026-10-30.md#prepared-integer-comparison-cost-20261128)

## 2026-11-28 · 多列 IN 和逐行比较

多列 `IN`、`NOT IN`、`ANY` 和 `ALL` 已能比较真实子查询输出的各列。核对了空值、列数、二进制协议和外层行引用。 `SQL-04`、`SQL-11` 和 `QRY-05` 保持部分实现。 [测试报告](test-report.md#row-subquery-20261128) · [性能报告](performance-report-2026-10-30.md#row-subquery-cost-20261128)

## 2026-11-28 · TABLE 子查询和物化视图读取

受测的 `EXISTS`、单列比较、单个值与数组表达式可以用 `TABLE` 作为子查询。已填充的物化视图也可以直接用 `TABLE` 查询。`SQL-04`、`SQL-11`、`CAT-17` 和 `PROTO-04` 保持部分实现。 [测试报告](test-report.md#table-query-expressions-20261128) · [性能报告](performance-report-2026-10-30.md#table-query-expressions-cost-20261128)

## 2026-11-28 · TABLE 可以作为独立查询

受测的普通查询、`WITH`、派生表、集合运算、普通视图定义和 `INSERT` 来源支持 `TABLE`。列类型、长度、来源编号、二进制值及命令结果均与 PostgreSQL 18.6 对照。`SQL-01`、`SQL-11`、`CAT-16`、`PROTO-02`、`PROTO-03` 和 `PROTO-04` 保持部分实现。 [测试报告](test-report.md#table-query-root-20261128) · [性能报告](performance-report-2026-10-30.md#table-query-root-cost-20261128)

## 2026-11-28 · 较小的事务备份也能并行同步文件

内部回滚备份的复制组和校验组达到 16 个文件即可并行同步。目录发布前仍逐个同步文件并生成校验清单。故障重试、保存点和重启恢复经过验证。`TXN-05`、`WAL-07` 和 `BACKUP-01` 保持部分实现。 [测试报告](test-report.md#ddl-backup-parallel-20261128) · [性能报告](performance-report-2026-10-30.md#ddl-backup-parallel-cost-20261128)

## 2026-11-28 · 物化视图支持 TABLE 来源

`CREATE MATERIALIZED VIEW … AS TABLE …` 可直接读取来源表。核对了继承、排序限制、列类型、保存点和重启恢复。普通刷新仅在填充状态发生变化时更新关系目录。`CAT-17` 和 `SQL-11` 保持部分实现。 [测试报告](test-report.md#matview-table-query-20261128) · [性能报告](performance-report-2026-10-30.md#matview-table-query-cost-20261128)

## 2026-11-28 · 物化视图支持 IF NOT EXISTS

已有同名关系时，可以在核对来源查询后跳过创建。新建和普通刷新在校验列定义之后再为后续写入准备备份。`CAT-17` 和 `SQL-11` 保持部分实现。 [测试报告](test-report.md#matview-ddl-preflight-20261128) · [性能报告](performance-report-2026-10-30.md#matview-ddl-preflight-cost-20261128)

## 2026-11-28 · 连续写入物化视图复用表结构

受独占数据库锁保护时，一批物化视图写入复用同一事务的可见数据范围和已核实的表结构。布隆索引更新和回滚共用本次插入读取的索引列表。`CAT-17` 保持部分实现。 [测试报告](test-report.md#matview-write-metadata-20261128) · [性能报告](performance-report-2026-10-30.md#matview-write-metadata-cost-20261128)

## 2026-11-28 · 物化视图批量写入复用同一恢复点

创建和普通刷新时，恢复点覆盖整个命令。行写入和索引更新沿用现有的存储机制。`CAT-17` 和 `TXN-05` 保持部分实现。 [测试报告](test-report.md#matview-populate-20261128) · [性能报告](performance-report-2026-10-30.md#matview-populate-cost-20261128)

## 2026-11-28 · 物化视图可保存带类型的计算列

创建和刷新物化视图时可读取带列别名、算术表达式和筛选的查询。创建时保存绑定到的来源模式，并逐行写入查询结果。`CAT-17` 保持部分实现，分组、依赖变更和并发刷新仍待支持。 [测试报告](test-report.md#matview-projection-20261128) · [性能报告](performance-report-2026-10-30.md#matview-projection-cost-20261128)

## 2026-11-28 · MERGE 可以读取视图

直接使用普通视图、嵌套视图和已经填充的物化视图，可复用查询读取并保留来源列类型。已核对视图的列别名、引用目标表时看到的旧值、物化视图刷新以及二进制返回结果。带分组的来源查询仍待支持，`DML-04` 和 `PROTO-04` 保持部分实现。 [测试报告](test-report.md#merge-view-source-20261128) · [性能报告](performance-report-2026-10-30.md#merge-view-source-cost-20261128)

## 2026-11-28 · MERGE 可用星号返回来源列

普通表和受支持的查询来源可用别名加星号返回全部列。无别名的 `RETURNING *` 按 PostgreSQL 18.6 的顺序先返回来源列，再返回目标列。`DML-04` 和 `PROTO-04` 保持部分实现，更多来源形式和协议组合仍待覆盖。 [测试报告](test-report.md#merge-returning-star-20261128) · [性能报告](performance-report-2026-10-30.md#merge-returning-star-cost-20261128)

## 2026-11-28 · MERGE 扫描目标表时先比较整数键

当前格式的普通持久表可在无合适索引时先按来源整数键筛选，再读取候选行的其他列。已覆盖重复记录、相邻的大整数、空值、约束回滚及原有并发路径。较宽的连接和来源支持仍有缺口，`DML-04` 保持部分实现。 [测试报告](test-report.md#merge-heap-filter-20261128) · [性能报告](performance-report-2026-10-30.md#merge-heap-filter-cost-20261128)

## 2026-11-28 · MERGE 按普通索引查找等值整数键

有完整单列整数 B-tree 的普通持久目标表，可以为少量来源键查出目标记录，包括同键多行。探查只在索引适用于当前快照时使用，找出的行仍按原条件重查。分区、应用行级规则的表和更广的索引与连接计划仍待实现。`DML-04` 保持部分实现。 [测试报告](test-report.md#merge-secondary-keys-20261128) · [性能报告](performance-report-2026-10-30.md#merge-secondary-keys-cost-20261128)

## 2026-11-28 · MERGE 等待行锁后会重新检查条件

当前格式、未开启行级限制的普通持久目标表支持跟随并发更新后的行，重新检查匹配及 `WHEN`。无主键表可以分别修改内容相同的记录。已对照 PostgreSQL 18.6 检查两条记录在等待期间变成相同内容、分别执行更新和删除并返回各自来源值的情形。跨分区、受行级规则约束的目标及更复杂并发组合仍待完成。`DML-04` 保持部分实现。 [测试报告](test-report.md#merge-unkeyed-target-20261128) · [性能报告](performance-report-2026-10-30.md#merge-unkeyed-target-cost-20261128)

## 2026-11-28 · MERGE 可用子查询给一组列赋值

普通表的更新分支可执行返回零行或一行的 `SELECT` 或 `VALUES`。已覆盖普通表和括号查询来源、引用旧目标行、类型检查、子查询权限和写入回滚。更广的子查询计划、复杂的目标列路径及完整并发重检仍待实现。`DML-04` 保持部分实现。 [测试报告](test-report.md#merge-assignment-query-20261128) · [性能报告](performance-report-2026-10-30.md#merge-assignment-query-cost-20261128)

## 2026-11-28 · MERGE 可在同一组里更新多列

已支持括号和 `ROW(...)` 两种写法，可以在同一组中引用来源和旧值，也可以使用 `DEFAULT`。`DML-04` 保持部分实现。 [测试报告](test-report.md#merge-row-assignment-20261128) · [性能报告](performance-report-2026-10-30.md#merge-row-assignment-cost-20261128)

## 2026-11-28 · MERGE 的更新分支可恢复默认值

已覆盖普通表中单列 `SET column = DEFAULT`、身份列、生成列、普通域和数组域。多个单列赋值可以一起使用，赋值表达式读取修改前的行。`DML-04` 保持部分实现。 [测试报告](test-report.md#merge-update-default-20261128) · [性能报告](performance-report-2026-10-30.md#merge-update-default-cost-20261128)

## 2026-11-28 · MERGE 的插入分支可使用默认值

可省略列名、写单列 `DEFAULT`、使用整行 `INSERT DEFAULT VALUES`，也可为各个插入分支分别指定覆盖身份列的方式。`DML-04` 保持部分实现。 [测试报告](test-report.md#merge-insert-actions-20261128) · [性能报告](performance-report-2026-10-30.md#merge-insert-actions-cost-20261128)

## 2026-11-28 · MERGE 可按主键查找目标行

匹配条件以单列整数主键的等值比较开头时，`MERGE` 可以用来源键读取候选行并继续检查完整条件。`BY SOURCE`、旧快照、事务内已有写入、串行化隔离和适用的目标行级策略沿用扫描。查询支持范围、并发变化时的完整匹配规则和通用连接成本选择仍有缺口。`DML-04` 保持部分实现。 [测试报告](test-report.md#merge-primary-key-20261128) · [性能报告](performance-report-2026-10-30.md#merge-primary-key-cost-20261128)

## 2026-11-28 · 用已提交的变动决定何时更新统计

`MERGE` 使用普通的写入统计规则。自动分析关闭或变动未达到阈值时，跳过自动刷新。提交和提交准备事务时累加实际变动，保存点回滚移除相应的记录。同一行跨分区移动按一次更新计算。自动分析仍使用固定阈值并在提交请求中完成，多列统计及后台调度仍有缺口。`DML-04` 和 `OPT-04` 保持部分实现。 [测试报告](test-report.md#merge-auto-analyze-20261128) · [性能报告](performance-report-2026-10-30.md#merge-auto-analyze-cost-20261128)

## 2026-11-28 · 用 SELECT 的结果合并数据

`MERGE USING (SELECT ...)` 读取查询生成的带类型行，已验证筛选、排序、左连接、只读 `WITH` 和 `UNION ALL`，以及来源权限、行级规则、语句回滚和二进制参数。递归 `WITH` 的来源查询、可更新视图、直接书写的外连接来源和并发语义仍有缺口。`DML-04`、`DML-05` 和 `PROTO-04` 保持部分实现。 [测试报告](test-report.md#merge-select-20261128) · [性能报告](performance-report-2026-10-30.md#merge-select-cost-20261128)

## 2026-11-27 · MERGE 按整数键找候选

`MERGE` 的 `ON` 条件以可确认的内置有符号整数列等值比较开头时，可以跳过键值确定不等的行对。判定仍使用完整条件，保留空值求值次序及重复目标。`DML-04` 保持部分实现，一般子查询来源、外连接来源和其他缺项仍待支持。 [测试报告](test-report.md#merge-integer-candidates-20261127) · [性能报告](performance-report-2026-10-30.md#merge-integer-candidate-cost-20261127)

## 2026-11-27 · MERGE 使用 VALUES 来源

`MERGE USING (VALUES ...)` 可以使用列别名并把真实来源值用于匹配、动作和 `RETURNING`。已对照 PostgreSQL 18.6 核对公共类型、二进制参数与结果、权限和语句回滚，并完成两种文件系统上的强制重启验证。`DML-04`、`DML-05` 和 `PROTO-04` 保持部分实现，一般子查询来源、外连接来源和省略目标列名的插入分支仍待实现。 [测试报告](test-report.md#merge-values-20261127) · [性能报告](performance-report-2026-10-30.md#merge-values-cost-20261127)

## 2026-11-27 · 批量写入时复用表定义

结构化 `INSERT`、带 `WITH` 的插入、`MERGE` 的插入分支和 `COPY FROM STDIN` 可以在同一命令内复用已校验的表定义。已验证多行默认值、跨网络消息导入、并发结构修改和保存点回滚。`DML-01`、`DML-04`、`DML-06` 和 `TYPE-19` 保持部分实现。 [测试报告](test-report.md#batch-insert-schema-20261127) · [性能报告](performance-report-2026-10-30.md#batch-insert-schema-cost-20261127)

## 2026-11-27 · 写入新记录时确定其位置

普通插入和更新生成新行时，页号和槽号在同一次页内插入时写入。普通插入的日志写入失败后，共享缓冲页和主键索引保留原样。旧版和新版可在恢复时读取新版生成的日志。`DML-01`、`DML-03`、`TXN-05` 和 `WAL-01` 保持部分实现，批量写入的成本与 PostgreSQL 仍有明显差距。 [测试报告](test-report.md#heap-tuple-insert-20261127) · [性能报告](performance-report-2026-10-30.md#heap-tuple-insert-cost-20261127)

## 2026-11-27 · 同页更新合并日志

旧行和新行位于同一页时，持有页锁完成两处修改，用一次更新后的页镜像恢复这两个版本。旧行保留原槽位，事务快照仍可读到旧值。跨页更新保留各自的页镜像。`DML-03`、`TXN-03`、`TXN-05` 和 `WAL-01` 保持部分实现。索引仍随新行位置维护，HOT 索引复用和清理仍待实现。 [测试报告](test-report.md#same-page-update-wal-20261127) · [性能报告](performance-report-2026-10-30.md#same-page-update-wal-cost-20261127)

## 2026-11-27 · 更新只读取需要的大字段

普通堆表的更新可从同一列的旧行沿用未使用的页外 `text`。筛选、赋值和 `RETURNING` 的列引用按绑定的列名确定，参数化语句也可使用此路径。含 CHECK、外键、生成列、额外索引、触发器、行安全策略或逻辑发布的表继续按原语义读取行值。`DML-03`、`STO-06` 和 `TXN-05` 仍为部分实现。其他页外类型与更复杂的表达式仍需扩展。 [测试报告](test-report.md#projected-update-toast-20261127) · [性能报告](performance-report-2026-10-30.md#projected-update-toast-cost-20261127)

## 2026-11-27 · B 树查找复用缓存节点

点查、按同一键取多条结果和范围遍历可以复用已验证的节点。插入和删除只修改私有副本，索引页布局、校验和查找规则沿用原实现。`IDX-03` 和 `STO-06` 仍为部分实现。B 树去重、页回收和更新时按列读取外部值仍有差距。 [测试报告](test-report.md#btree-shared-nodes-20261127) · [性能报告](performance-report-2026-10-30.md#btree-shared-node-cost-20261127)

## 2026-11-27 · 更新结果沿用已读取的大字段

普通表更新后，如果新行沿用了旧的页外引用，收集 `RETURNING` 和逻辑复制记录时可复用已经解码的值。逐行 `AFTER UPDATE` 触发器仍可看到修改前后的正文。更新仍会读取完整旧行。`DML-03`、`STO-06` 和 `PROTO-04` 保持部分实现。 [测试报告](test-report.md#toast-update-result-20261127) · [性能报告](performance-report-2026-10-30.md#toast-update-result-cost-20261127)

## 2026-11-27 · 更新时复用没改动的大字段

普通表更新生成新行版本时，如果同一列的内容逐字节相同，就可以沿用旧行的页外引用。保存点回滚和失败清理跳过旧行仍在使用的存储对象，清理旧行后按物理引用决定是否回收。更新仍会读取旧值，完整 PostgreSQL 页外格式和分区表写入仍有差距。`STO-06`、`DML-03` 和 `TXN-05` 保持部分实现。 [测试报告](test-report.md#toast-update-reuse-20261127) · [性能报告](performance-report-2026-10-30.md#toast-update-reuse-cost-20261127)

## 2026-11-27 · 在一列中保存较大的区间数组

六种内置区间数组可通过现有页外存储写入旧表。普通更新只在即时排斥约束需要时构造验证行，字段偏移覆盖超过 64 KiB 的逻辑行。旧版读取新写入的大区间数组仍受旧限制。`TYPE-16`、`TYPE-18`、`STO-06` 和 `DML-03` 保持部分实现。 [测试报告](test-report.md#range-array-storage-20261127) · [性能报告](performance-report-2026-10-30.md#range-array-storage-cost-20261127)

## 2026-11-27 · 给一组区间排序

`array_sort` 接入六种内置区间类型的端点比较，保留数组的子组与下标。客户端支持以二进制格式传入区间及区间数组。普通表可把排序结果写回。时间戳端点的省略秒写法、通用区间比较运算符、自定义区间和多区间仍有差距。`TYPE-16`、`TYPE-18`、`FUNC-01` 和 `PROTO-04` 保持部分实现。 [测试报告](test-report.md#array-range-sort-20261127) · [性能报告](performance-report-2026-10-30.md#array-range-sort-cost-20261127)

## 2026-11-27 · 给数组里的值排序

`array_sort` 支持常用内置类型的一维和多维数组，处理空值位置和命名参数，并保留数组类型和下标。普通表查询和更新、文本参数及二进制参数均有实测。自定义类型需要继续验证。`TYPE-16` 和 `FUNC-01` 保持部分实现。 [测试报告](test-report.md#array-sort-20261127) · [性能报告](performance-report-2026-10-30.md#array-sort-cost-20261127)

## 2026-11-27 · 用同一个值填满数组

普通 SQL 支持 `array_fill` 的两种参数形式，保存元素类型并校验维度、下标和数组大小。客户端可用整数数组传入长度和下标，也能获取具体的数组类型与二进制结果。文字、整数、精确小数等十种内置元素类型可复用转换结果。`TYPE-16` 和 `FUNC-01` 仍为部分实现。常量错误的报告时机和计算成本仍与 PostgreSQL 有差距。 [测试报告](test-report.md#array-fill-reuse-20261127) · [性能报告](performance-report-2026-10-30.md#array-fill-reuse-cost-20261127)

直接用内置 `cardinality` 统计这些 `array_fill` 结果时，可以根据通过校验的维度计算位置总数。参数仍按原顺序执行，保留非法下标和尺寸的错误。此项覆盖已验证的元素类型和直接调用组合。 [测试报告](test-report.md#array-fill-count-20261127) · [性能报告](performance-report-2026-10-30.md#array-fill-count-cost-20261127)

## 2026-11-27 · 日志位置数组

普通 SQL 可声明、保存、比较和排序 `pg_lsn[]`，也能通过客户端以文本或二进制格式读写。空值、多维数组、下标和非法输入有实测覆盖。`TYPE-16` 和 `TYPE-21` 仍为部分实现。在普通表查询的选择列表中用 `unnest` 展开数组列按 R201 暂缓。日志位置的域类型和按数值顺序直接走索引还需单独验证。 [测试报告](test-report.md#wal-position-array-20261127) · [R201 暂缓记录](issue-review-r201-physical-projectset-deferred.md)

## 2026-11-27 · 名称类型的转换与传参

内置 `name` 和 `name[]` 的二进制参数可保留实际字符、空字符串、数组空值和下标。SQL 文本转换保留最多 63 字节的完整字符。 `TYPE-21` 仍为部分实现，表列的声明和存储按原记录暂缓。 [测试报告](test-report.md#name-input-20261127) · [R214 暂缓记录](issue-review-r214-name-column-ddl.md)

## 2026-11-27 · 日志位置的显式类型转换

普通 `pg_lsn` 标量与文字类型间的显式转换遵循 PostgreSQL 的输入和输出规则。日志位置与数字、布尔值等缺少转换关系的类型返回 `42846`。`TYPE-21` 仍为部分实现。 [标量转换测试](test-report.md#wal-position-cast-20261127) · [后续数组测试](test-report.md#wal-position-array-20261127)

## 2026-11-27 · 二进制数值保留小数位

客户端用二进制传入的数值按显示小数位截取并保留小数位数，检查有效位数时去掉开头的零。千位小数、带冗余零组的值、`NaN` 和无穷值的样例已补齐。 `TYPE-01` 仍为部分实现。超出本项目 1000 位范围的有限数值依然被拒绝，扩大范围仍暂缓。 [测试报告](test-report.md#numeric-binary-wire-20261127) · [暂缓范围](issue-review-r271-numeric-runtime-domain-deferred.md)

## 2026-11-27 · 数字分隔符和进制前缀

普通 SQL 数字和 `numeric` 文本可以使用下划线和三种整数进制前缀，覆盖文本参数和 `COPY FROM STDIN`。上一轮发现的 `pg_lsn` 十六进制和带下划线位移已通过对照。 `TYPE-01` 和 `TYPE-21` 仍为部分实现，`numeric` 的 1000 位限制和其他类型转换差异仍待处理。 [测试报告](test-report.md#numeric-spelling-20261127)

## 2026-11-27 · 日志位置加减

普通 SQL 能移动日志位置或计算两个位置相差的字节数。支持有符号的整数和十进制字节数，覆盖无符号 64 位的日志位置范围。`TYPE-21` 保持部分实现。日志位置的标量域运算、部分直接类型转换的错误码、数组和数值索引仍有差距。[使用方法](MANUAL.md#按字节计算日志位置) · [测试报告](test-report.md#wal-position-arithmetic-20261127)

## 2026-11-27 · 查询日志已保存到磁盘的位置

`pg_current_wal_flush_lsn()` 返回当前数据库中已确认同步的日志位置。首次同步及跨到新段时也检查目录同步结果。一次同步可以覆盖同一段中正在等待的多条完整记录。`FUNC-01`、`WAL-02` 和 `TXN-11` 仍为部分实现。PostgreSQL 的集群级日志位置、完整并发写入和 `synchronous_commit` 等级仍有差距。[用法](MANUAL.md#查看日志位置) · [测试报告](test-report.md#wal-flush-position-20261127)

## 2026-11-27 · 打开日志时一次完成校验和末端定位

打开日志时逐条验证长度、校验和与记录链接，同时找出继续写入的位置。如果读到最后一段时有其他写入者延长该文件，会在写入锁保护下重新校验。`WAL-02` 和 `WAL-05` 仍为部分实现，日志格式和恢复流程与 PostgreSQL 仍有差距。[测试报告](test-report.md#wal-tail-scan-20261127) · [性能报告](performance-report-2026-10-30.md#wal-tail-scan-cost-20261127)

## 2026-11-27 · 启动恢复连续读取同一日志段

启动扫描在读取同一日志段时复用文件，并在换段或结束时重新核对。测试包括跨段记录、文件替换、损坏、写入中断后恢复和指定时间点恢复。`WAL-02` 和 `WAL-05` 仍为部分实现。启动仍有多遍验证和重放，日志布局与 PostgreSQL 仍有差距。[测试报告](test-report.md#wal-recovery-reader-20261127) · [性能报告](performance-report-2026-10-30.md#wal-recovery-reader-cost-20261127)

## 2026-11-27 · 根据偏移量读写日志

读写日志段时，直接传入已核对的偏移量。测试覆盖跨段、短读、短写、读写失败、其他写入者更新日志尾部以及旧库恢复。`WAL-02` 和 `WAL-05` 保持部分实现，日志格式和恢复流程仍使用项目自己的实现。[测试报告](test-report.md#wal-positioned-io-20261127) · [性能报告](performance-report-2026-10-30.md#wal-positioned-io-cost-20261127)

## 2026-11-27 · 写入时复用表空间信息

查找物理文件时，复用事务已读取的表空间名称。表空间移动和回滚后的数据、索引与后续导入均经过验证。`STO-02` 仍为部分实现，文件定位、分叉与分段布局仍使用项目自己的格式。[测试报告](test-report.md#physical-relation-path-20261127) · [性能报告](performance-report-2026-10-30.md#physical-relation-path-cost-20261127)

## 2026-11-27 · 日志位置写入校验

普通 `INSERT`、`UPDATE`、文本导入和直接用字符串写的默认值会检查 `pg_lsn` 格式。旧表中的无效值可读取并更正。表达式默认值、显式转换到带约束的域、修改列类型、数值索引和数组仍有差距。`TYPE-21` 保持部分实现。[测试报告](test-report.md#wal-position-write-20261127) · [性能报告](performance-report-2026-10-30.md#wal-position-write-cost-20261127)

## 2026-11-27 · 按日志位置去重和分组

同一位置的不同写法可用于普通去重、分组和集合匹配。测试涵盖保留重复次数、空值、边界位置与旧库重开。`TYPE-21`、`QRY-06`、`QRY-07` 和 `QRY-09` 保持部分实现。[测试报告](test-report.md#wal-position-grouping-20261127) · [性能报告](performance-report-2026-10-30.md#wal-position-grouping-cost-20261127)

## 2026-11-27 · 普通查询按日志位置筛选

常用等值和范围条件按 `pg_lsn` 的数值匹配，小写和带前导零的输入可以命中相同位置。普通扫描可以在读行前转换字面量。旧文件按原格式读取，`pg_lsn` 的数值索引和数组仍待补齐。`TYPE-21` 保持部分实现。[测试报告](test-report.md#wal-position-filter-20261127) · [性能报告](performance-report-2026-10-30.md#wal-position-filter-cost-20261127)

## 2026-11-27 · 普通查询按日志位置排序

普通 `ORDER BY` 按日志位置的无符号数值比较，覆盖顺序、倒序、空值、分页与并列行。有旧索引时仍按这个顺序返回。日志位置的数组和直接依数值索引排序仍待补齐。`TYPE-21` 和 `QRY-06` 保持部分实现。[测试报告](test-report.md#wal-position-sort-20261127) · [性能报告](performance-report-2026-10-30.md#wal-position-sort-cost-20261127)

## 2026-11-27 · 日志位置作为函数参数和返回类型

支持在 SQL 和 PL/pgSQL 标量函数中声明内置 `pg_lsn`。保留其目录编号，也能在自定义同名类型存在时显式选择内置类型。扩展协议的文本和二进制参数通过和 PostgreSQL 18.6 的对照，旧表文件和已提交函数通过异常重启验证。`TYPE-21` 和 `FUNC-01` 保持部分实现。 [测试报告](test-report.md#wal-routine-types-20261127) · [性能报告](performance-report-2026-10-30.md#wal-routine-types-cost-20261127)

## 2026-11-27 · 日志差值可以正确处理同名类型

选中内置 `pg_wal_lsn_diff` 后，字符串参数使用实际的 `pg_catalog.pg_lsn` 定义。显式类型转换和同名自定义函数继续按 SQL 的查找规则解析。`TYPE-21` 和 `FUNC-01` 保持部分实现。 [测试报告](test-report.md#wal-difference-input-20261127) · [性能报告](performance-report-2026-10-30.md#wal-difference-input-cost-20261127)

## 2026-11-27 · 查询数据库的日志位置和字节差值

`pg_current_wal_lsn()` 和 `pg_current_wal_insert_lsn()` 返回当前数据库的写入边界。`pg_wal_lsn_diff()` 支持整个 64 位位置范围的精确差值。`pg_lsn` 使用 PostgreSQL 的类型编号 3220 和 8 字节二进制协议格式。刷盘位置函数见本轮后续更新，完整类型运算符仍待补齐。`WAL-02`、`TYPE-21` 和 `FUNC-01` 保持部分实现。[用法](MANUAL.md#查看日志位置) · [功能验证](test-report.md#wal-position-20261127)

## 2026-11-27 · 仅为待撤销镜像进行倒序读取

完整的正序校验与首次重放继续运行。倒序阶段重读可撤销的修改前镜像，只有存在这类镜像时才再次重放已提交记录。等待两阶段事务决定的记录继续按原有规则保留。普通和归档记录的校验值由同一个 CRC32C 实现验证。`WAL-02`、`WAL-05` 保持部分实现。 [恢复验证](test-report.md#skip-repeated-replay-20261127) · [性能对照](performance-report-2026-10-30.md#skip-repeated-replay-cost-20261127)

## 2026-11-27 · 堆页日志支持省略全零空白

新增页镜像格式只省略原页中已确认全为零的连续空闲区间，重放结果逐字节与原页相同。旧格式继续可读。`WAL-02` 和 `WAL-05` 保持部分实现，仍需补齐 PostgreSQL 的日志续接、压缩算法和并发写入协议。 [功能验证](test-report.md#zero-gap-heap-wal-20261127) · [日志大小与性能](performance-report-2026-10-30.md#zero-gap-heap-wal-cost-20261127)

## 2026-11-27 · 页日志复用已读取的表结构

页日志可以在事务的表结构记录中取得物理表标识、存储格式和日志设置。当前事务没有相应的表结构时，仍读取完整定义。SQL 的列类型和默认值使用原有验证路径。`CAT-02`、`DML-01`、`WAL-02` 和 `WAL-05` 保持部分实现。 [功能验证](test-report.md#wal-relation-metadata-20261127) · [性能报告](performance-report-2026-10-30.md#wal-relation-metadata-cost-20261127)

## 2026-11-27 · 减少页和日志的校验计算

数据页的 Fletcher-16 校验改为分段取余，日志的 CRC32C 改用索引已经使用的实现。校验值以及页和日志格式与上一版兼容。`STO-03`、`WAL-02` 和 `WAL-06` 保持部分实现。 [功能验证](test-report.md#page-and-wal-checksums-20261127) · [性能报告](performance-report-2026-10-30.md#page-and-wal-checksum-cost-20261127)

## 2026-11-27 · 写入复用本次运行中测得的堆页空间

页分配器记录每页连续可用字节，并按组汇总。找写入位置时可跳过空间不足的已知页，未观察过的页仍检查。候选页最终仍以持锁时实际检查的容量为准。 `DML-01` 和 `STO-05` 保持部分实现。 [功能验证](test-report.md#observed-heap-space-20261127)

## 2026-11-27 · 全表查找前优先取用回收的整页

候选位置放不下时，普通插入和更新尝试从空闲链直接取一页。取页和首次写入预留在同一分配器锁下完成，空闲链用尽时继续原有搜索。 `DML-01` 和 `STO-05` 保持部分实现。 [功能验证](test-report.md#direct-reclaimed-page-write-20261127)

## 2026-11-27 · 插入和更新复用空闲页时维护分配状态

普通写入检查候选页是否仍在空闲链中，或者已被另一次写入占用。新分配的整页在首次写入结束前保留给分配者。 `DML-01`、`STO-05` 和 `WAL-05` 保持部分实现。 [功能验证](test-report.md#heap-page-reclaim-20261127) · [性能报告](performance-report-2026-10-30.md#heap-page-reclaim-cost-20261127)

## 2026-11-26 · 顺序扫描时提前筛选待修改的行

普通单表更新和删除回退到顺序扫描时，可以在数据页上先检查整数主键范围，随后用完整条件筛选并锁行。扫描仍遵守当前事务的可见性，并包含本事务可见的写入。 `DML-01`、`OPT-03`、`TXN-01` 和 `TXN-02` 保持部分实现。 [功能验证](test-report.md#heap-range-mutations-20261126) · [性能报告](performance-report-2026-10-30.md#heap-range-mutation-cost-20261126)

## 2026-11-26 · 主键范围与附加筛选组合

普通单表更新和删除可在保持原条件求值效果的前提下，用主键范围缩小候选集。受支持的纯筛选可以出现在主键条件之前，各分支均有可证明的范围时可以合并。`DML-01`、`OPT-03` 和 `IDX-03` 保持部分实现。 [功能验证](test-report.md#filtered-key-mutations-20261126) · [性能报告](performance-report-2026-10-30.md#filtered-key-mutation-cost-20261126)

## 2026-11-26 · 用整数主键范围找到待修改的行

普通表首次写入可从当前版本的整数主键索引读取完整候选集，再用原条件和行锁流程修改或删除。使用旧快照、已在同一事务写入、候选覆盖过多数据页或超过工作内存时扫描表。`DML-01`、`IDX-03`、`TXN-01` 和 `TXN-02` 保持部分实现。 [功能验证](test-report.md#key-range-mutations-20261126) · [性能报告](performance-report-2026-10-30.md#key-range-mutation-cost-20261126)

## 2026-11-26 · 减少查询准备时处理的列信息

目录绑定只整理当前关系的有效列，并从同一份目录快照保留实际列顺序。受支持的多层视图在结果类型齐备时，直接用已绑定的列说明回复客户端。`CAT-02`、`QRY-12` 和 `PROTO-04` 保持部分实现。 [功能验证](test-report.md#bound-column-metadata-20261126) · [性能报告](performance-report-2026-10-30.md#bound-column-metadata-cost-20261126)

## 2026-11-26 · 在扩展查询中报告多层视图的列说明

受支持的非递归 `WITH` 和派生查询可以在执行前报告普通视图的列名、类型、长度限制和来源。验证覆盖返回零行、二进制结果和重复引用同一 `WITH`。`QRY-12`、`PROTO-03` 和 `PROTO-04` 保持部分实现。 [功能验证](test-report.md#nested-view-columns-20261126) · [性能报告](performance-report-2026-10-30.md#nested-view-column-cost-20261126)

## 2026-11-26 · 视图读取减少重复保留的行

支持的只读视图计划逐行传递已绑定值，单向读取的数据源不再额外保留已处理的行。连接输入、复用的 `WITH`、排序及最终结果按原有需求保留数据。`CAT-16`、`QRY-12` 和 `OPT-16` 保持部分实现。 [功能测试](test-report.md#forward-view-inputs-20261126) · [性能报告](performance-report-2026-10-30.md#forward-view-input-cost-20261126)

## 2026-11-26 · 较大的整数主键范围可按页使用索引

已有整数主键范围可分批收集完整候选集。实际页覆盖超过表的一半或工作内存不足时，使用原有表扫描。完整范围、索引边界与原表行逐步核对，仍受现有事务可见性策略约束。`QRY-12`、`OPT-05` 和 `IDX-03` 保持部分实现。 [功能测试](test-report.md#view-wide-key-ranges-20261126) · [性能报告](performance-report-2026-10-30.md#view-wide-key-range-cost-20261126)

## 2026-11-26 · 通过普通视图使用底表索引筛选多个编号

多层普通视图支持把受支持的整数主键范围传给底表索引，包括交叉筛选、`BETWEEN`、`NOT BETWEEN` 和多段 `OR`。小范围可以一次取到完整候选集。宽范围、旧快照和可串行化事务仍走原有扫描。视图全范围优化、连接及分区裁剪的统一规划仍有差距。`CAT-16`、`QRY-12`、`OPT-03` 和 `OPT-16` 保持部分实现。 [功能测试](test-report.md#view-primary-key-ranges-20261126) · [性能报告](performance-report-2026-10-30.md#view-primary-key-range-cost-20261126)

## 2026-11-26 · 通过普通视图使用底表主键索引

按单列整数主键等值查询时，受支持的单层和多层视图可以直接使用底表索引。各层条件仍用于决定是否返回该行。复杂定义、范围条件和无法用当前索引回答的快照继续使用原有执行路径。`EXPLAIN` 可以显示查询经过哪些视图，执行时实际取了几行。`CAT-16`、`QRY-12`、`OPT-03` 和 `OPT-16` 保持部分实现。 [功能测试](test-report.md#indexed-view-reads-20261126) · [性能报告](performance-report-2026-10-30.md#indexed-view-read-cost-20261126)

## 2026-11-26 · 查询普通视图和提交零行写入

受支持的普通视图直接从查询计划读取行。更新或删除没有匹配行，且现有的无改动检查通过时，可以省去提交日志和状态文件同步。带分组、集合或其他待完善形状的查询仍受现有执行范围限制，外层筛选也仍可能扫描全部可见行。`CAT-16`、`QRY-12`、`DML-03`、`TXN-05` 和 `PROTO-02` 保持部分实现。 [功能测试](test-report.md#view-read-and-empty-writes-20261126) · [性能报告](performance-report-2026-10-30.md#view-read-and-empty-write-cost-20261126)

## 2026-11-26 · 写入时使用视图的计算列

受支持的嵌套视图可以用计算列筛选目标、计算要写入的数据、检查新行和返回旧值及新值。实际写入目标必须是直接引用的表列。普通视图的 `MERGE`、`ON CONFLICT`、分区表的写入检查和嵌套视图触发器仍有缺口。`CAT-16`、`DML-01`、`DML-03` 和 `TXN-05` 保持部分实现。 [功能测试](test-report.md#computed-view-writes-20261126) · [性能报告](performance-report-2026-10-30.md#computed-view-write-cost-20261126)

## 2026-11-26 · 拒绝写入只读视图

`INSERT`、`UPDATE` 和 `DELETE` 根据视图保存的查询判断是否可写。汇总、去重、限制行数、连接和其他只读视图会返回 `55000`，包括通过另一层视图发出的写入。`PREPARE` 和带写入的 `WITH` 会提前检查。直接读取原表列的可写视图支持受测的 SQL `PREPARE` / `EXECUTE` 和带 `WITH` 的写入。`CAT-16`、`DML-01`、`DML-03`、`SQL-11` 保持部分实现。 [功能测试](test-report.md#read-only-view-writes-20261126) · [性能报告](performance-report-2026-10-30.md#read-only-view-write-cost-20261126)

## 2026-11-26 · 修改已有视图的写入检查

普通视图支持在创建时用 `WITH (check_option = …)` 指定检查，也可以通过 `ALTER VIEW … SET` 或 `RESET` 开启、切换和关闭。修改会保留视图编号、注释和依赖。没有修改定义的错误和跳过路径无需保存整库。PostgreSQL 的系统目录选项列和更复杂的可写视图仍有差距。`CAT-16`、`SQL-11`、`TXN-05`、`BACKUP-01` 保持部分实现。 [功能测试](test-report.md#alter-view-check-option-20261126) · [性能报告](performance-report-2026-10-30.md#alter-view-check-option-cost-20261126)

这一版的对照发现，向 `COUNT(*)` 汇总视图插入的旧路径会误写底表。后续构建已修复这类写入。 [修复验证](test-report.md#read-only-view-writes-20261126)

## 2026-11-26 · 减少撤销更新时的数据写入

普通表更新前后的行在同一数据页时，撤销更新只写入一份页内容。恢复旧行和移除新行共用一次日志同步和一次数据页同步。不同页上的两个版本分别处理。回归覆盖保存点、索引、写入失败后的重试和进程重启。事务回滚和恢复的其余差距继续记录在 `TXN-05`、`WAL-05` 和 `WAL-07`。 [功能测试](test-report.md#same-page-update-undo-20261126) · [性能报告](performance-report-2026-10-30.md#same-page-update-undo-cost-20261126)

## 2026-11-26 · 通过视图写入时检查新行

对直接读取底表列的单层和多层普通视图，`INSERT` 和 `UPDATE` 检查经过表默认值、存储生成列和表约束处理后的新行。支持 `LOCAL`、`CASCADED` 以及 `44000` 错误语义，多行语句中有一行失败会撤销整条语句。分区表、通过视图触发器写入时的级联检查、`MERGE` 和 `ON CONFLICT` 仍有差距。`CAT-16`、`DML-01`、`DML-03` 和 `TXN-05` 保持部分实现。 [功能测试](test-report.md#view-check-option-20261126) · [性能报告](performance-report-2026-10-30.md#view-check-option-cost-20261126)

## 2026-11-26 · 给普通视图的列改名

`ALTER VIEW [IF EXISTS] ... RENAME [COLUMN] ... TO ...` 支持普通视图，保留列的位置、注释和相关视图的结果。单独执行时，只保存会改动的列目录和依赖视图文件。显式事务和扩展查询协议的恢复仍按原有整库备份流程处理。物化视图、PostgreSQL 允许的其他关系类型、改名后的准备语句失效和复杂视图写入仍有差距。`CAT-16`、`SQL-11`、`TXN-05` 和 `BACKUP-01` 保持部分实现。 [功能测试](test-report.md#alter-view-rename-column-20261126) · [性能报告](performance-report-2026-10-30.md#alter-view-rename-column-cost-20261126)

## 2026-11-26 · 写入单表视图时找到原来的表列

对受支持的单表视图，`INSERT`、`UPDATE` 和 `DELETE` 按视图原有的列名和列顺序定位表列，`UPDATE` 和 `DELETE` 应用视图的过滤条件。改表列名或调整同名表的查找顺序后，这些操作仍写入定义时选定的表列。`CAT-16`、`DML-01` 和 `DML-03` 保持部分实现。 [功能测试](test-report.md#writable-view-projection-20261126) · [性能报告](performance-report-2026-10-30.md#writable-view-projection-cost-20261126)

## 2026-11-26 · 表改列名后保留视图的星号输出和连接

对已登记依赖的普通视图，`ALTER TABLE ... RENAME COLUMN` 保留受测星号子查询、CTE、`JOIN USING` 和 `NATURAL JOIN` 的输出与连接键。物化视图和缺少依赖信息的旧定义仍待覆盖。`CAT-07`、`CAT-10`、`CAT-16` 和 `SQL-11` 保持部分实现。 [功能测试](test-report.md#rename-view-star-and-join-20261126) · [性能报告](performance-report-2026-10-30.md#rename-view-star-and-join-cost-20261126)

## 2026-11-26 · 两份恢复文件共用一次临时目录同步

首次建立建表、注释或普通视图改动的恢复记录时，先写入并同步两个文件，再同步一次临时目录。整组文件发布后仍同步数据库目录。`BACKUP-01`、`TXN-05` 和 `WAL-07` 保持部分实现。 [功能测试](test-report.md#undo-stage-sync-20261126) · [性能报告](performance-report-2026-10-30.md#undo-stage-sync-cost-20261126)

## 2026-11-26 · 缩小视图改名和移动的备份范围

通过简单查询协议单独执行普通视图改名或移动时，只保存该命令会改动的文件。`BACKUP-01`、`TXN-05` 和 `WAL-07` 仍为部分实现。显式事务、扩展查询协议和文件超过日志容量时仍需整库备份，视图改动还需要数据库写锁。 [功能测试](test-report.md#alter-view-file-undo-20261126) · [性能报告](performance-report-2026-10-30.md#alter-view-file-undo-cost-20261126)

## 2026-11-26 · 在同一数据库内移动普通视图

`ALTER VIEW [IF EXISTS] ... SET SCHEMA` 可以在用户模式之间移动普通视图，保留目录编号、注释、触发器及查询和写入所用的原始数据表。保存点回滚及进程退出后的恢复经过验证。视图自己的行类型、系统模式间移动和只锁定涉及对象的实现仍有差距。`CAT-16`、`SQL-11` 和 `TXN-05` 保持部分实现。 [功能测试](test-report.md#alter-view-set-schema-20261126) · [性能报告](performance-report-2026-10-30.md#alter-view-set-schema-cost-20261126)

## 2026-11-26 · 普通视图改名

`ALTER VIEW [IF EXISTS] ... RENAME TO` 保留普通视图的目录编号及注释，更新引用它的普通视图和触发器。改名失败或进程中途终止时可恢复旧名称和定义。视图自己的行类型、其他 `ALTER VIEW` 子命令及更细的对象锁仍有差距。`CAT-16`、`SQL-11` 和 `TXN-05` 保持部分实现。 [功能测试](test-report.md#alter-view-rename-20261126) · [性能报告](performance-report-2026-10-30.md#alter-view-rename-cost-20261126)

## 2026-11-26 · 复制时校验并同步回滚备份

数据库目录顶层的普通文件在复制时计算校验值并同步，全部成功后才发布原格式的文件清单。进程停在文件同步和表清单写入前时均可恢复，旧版和新版也可以恢复对方留下的回滚备份。改表操作仍使用整库备份。`BACKUP-01`、`BACKUP-02`、`TXN-05` 和 `WAL-07` 维持部分实现。 [功能测试](test-report.md#transaction-backup-copy-20261126) · [性能报告](performance-report-2026-10-30.md#transaction-backup-copy-cost-20261126)


## 2026-11-26 · 普通表修改的缺表检查

`ALTER TABLE IF EXISTS` 对已支持的普通表修改返回缺表提示，显式事务内的跳过操作保留既有事务状态。实际表改名延后到写入前才保存整库备份，后续改名失败可恢复到语句开始前。更完整的语法、其他关系类型和按表恢复仍有差距。`SQL-11`、`TXN-05` 和 `WAL-05` 维持部分实现。 [功能测试](test-report.md#alter-if-exists-20261126) · [性能报告](performance-report-2026-10-30.md#alter-if-exists-cost-20261126)

## 2026-11-26 · 表改名先检查名称

普通表改名支持 `IF EXISTS`、源表和模式缺失诊断，以及通过 `pg_temp` 修改临时表名。单条语句在原名或目标路径检查失败时省去整库备份。真正改名以及已有显式事务的备份流程仍按原范围保护。其他关系类型、按表保存事务撤销内容和通用 `ALTER TABLE IF EXISTS` 仍有差距。`SQL-11`、`STO-02` 和 `TXN-05` 维持部分实现。 [测试报告](test-report.md#rename-name-checks-20261126) · [性能报告](performance-report-2026-10-30.md#rename-name-checks-cost-20261126)

## 2026-11-26 · 并行校验和同步备份文件

同一份备份里的独立文件可以同时校验和同步。目录和清单在所有文件完成后才发布。写入失败保留旧备份，未发布的备份在重启时不作为数据库或恢复源。整库回滚备份、真正断电测试和在线备份期间继续写入仍有差距。`BACKUP-01`、`BACKUP-02` 和 `WAL-07` 维持部分实现。 [功能测试](test-report.md#backup-file-sync-20261126) · [性能报告](performance-report-2026-10-30.md#backup-file-sync-cost-20261126)

## 2026-11-26 · 普通表改名只清理相关缓存

普通表改名保留同一数据库的写入日志和其他表的缓存，依次处理原名、新名和引用目标表的外键。显式回滚、保存点和文件移动后的故障恢复均经过验证。当前仍依赖整库备份保护物理改名，普通表也缺少 PostgreSQL 为每张表建立的行类型。`STO-02`、`SQL-11` 和 `WAL-05` 维持部分实现。 [功能测试](test-report.md#table-rename-caches-20261126) · [性能报告](performance-report-2026-10-30.md#table-rename-caches-cost-20261126)

## 2026-11-26 · 复用表定义和依赖记录

事务可以复用已保存的表信息和依赖记录，并共享对应的文件内容。表定义和依赖有变化时重新生成内容，借出的原生表对象保留直接修改能力。改名、依赖删除、保存点和重启经过验证。普通系统目录的多版本读写和日志重放仍待完成。`CAT-02`、`CAT-06` 和 `CAT-07` 维持部分实现。 [功能测试](test-report.md#relation-publication-20261126) · [性能报告](performance-report-2026-10-30.md#relation-publication-cost-20261126)

## 2026-11-26 · 复用已保存的列定义

事务开始时可以复用已保存的列定义。建表、修改列或迁移旧定义后重新生成内容。如果原生调用者借用了实际列对象，后续保存继续从当前对象生成内容。目录文件更换、写入失败、回滚和重启的核对通过。`CAT-02`、`CAT-03`、`TXN-05` 维持部分实现。 [功能测试](test-report.md#attribute-publication-20261126) · [性能报告](performance-report-2026-10-30.md#attribute-publication-cost-20261126)

## 2026-11-26 · 复用已保存的注释内容

开始事务时复用上次保存的注释内容。修改、删除与列号变化后重新生成内容。文件版本检查、写入失败重试、保存点和重启恢复经过验证。完整目录更新仍按文件处理，普通读请求仍与注释写入共享数据库级锁。 `CAT-03` 和 `TXN-05` 维持部分实现。 [功能测试](test-report.md#description-publication-20261126) · [性能报告](performance-report-2026-10-30.md#description-publication-cost-20261126)

## 2026-11-26 · 按编号定位注释范围

注释目录在内存中按对象编号建立查找顺序。有编号上下界的计数可以直接使用相应范围，计数访问编号和列号。重复编号和旧版文件继续按原有行序取单条注释。实体索引和注释读写并发仍待完成。`CAT-03`、`OPT-01` 和 `MON-01` 维持部分实现。 [功能测试](test-report.md#description-range-20261126) · [性能报告](performance-report-2026-10-30.md#description-range-cost-20261126)

## 2026-11-26 · 直接统计可见的注释记录

直接读取内置注释目录时，数据库可以将 `COUNT(*)`、四个非空字段的 `COUNT(列)` 和多个按编号筛选的分项计数合并在一次扫描中。通过已提交数据、写入事务、保存点、崩溃重启和旧版文件验证结果。实体索引和更细粒度的并发读取仍待完成。`CAT-03`、`QRY-07`、`OPT-01` 和 `MON-01` 维持部分实现。 [功能测试](test-report.md#description-count-20261126) · [性能报告](performance-report-2026-10-30.md#description-count-cost-20261126)

## 2026-11-26 · 比较对象编号时省去重复目录检查

内置 `oid` 比较可以直接使用选定的整数转换，并复用已经确认的内置编号常量。带同名类型的搜索路径、无符号边界、SQL `NULL` 及现有索引范围的执行计划均有回归。查询计数仍需逐行检查候选值，`TYPE-20`、`CAT-03` 和 `OPT-01` 保持部分实现。 [测试报告](test-report.md#oid-comparison-20261126) · [性能报告](performance-report-2026-10-30.md#oid-comparison-cost-20261126)

## 2026-11-26 · 注释目录可按名称查找

注释目录在 `pg_class` 和 `pg_attribute` 中有正式登记，`regclass`、名称可见性和协议字段来源使用同一身份。普通 `EXPLAIN` 和 `EXPLAIN ANALYZE` 能展示该查询的实际目录扫描。旧版数据和旧版备份的升级经过验证。实体索引及更多系统目录仍待补齐，`CAT-03`、`MON-01` 和 `CLIENT-01` 维持部分实现。 [测试报告](test-report.md#description-relation-20261126) · [性能报告](performance-report-2026-10-30.md#description-relation-cost-20261126)

## 2026-11-26 · 用更小的注释日志恢复

只执行 `COMMENT ON` 时，恢复记录只包含 `.comments` 与 `pg_description.cat`，同一事务随后建表时再补齐其他文件。在保留完整初始日志时，启动恢复可根据目标时间保留或撤销这笔注释事务。其他目标后提交、已有时间线分叉及混合建表的日志仍拒绝按此方式恢复。注释历史和新内容尚未接入可从备份重放的目录日志。`CAT-03`、`WAL-08` 和 `BACKUP-04` 维持部分实现。 [测试报告](test-report.md#comment-compact-undo-20261126) · [性能报告](performance-report-2026-10-30.md#comment-compact-undo-cost-20261126)

## 2026-11-26 · 保存注释时只备份相关文件

对已有目录编号的对象，`COMMENT ON` 用文件级恢复日志保护注释写入。保存点记录本次修改前的注释文件，重启用事务开始写入前的记录恢复。与建表或需要完整备份的目录写入混合时仍使用对应恢复流程。`CAT-03`、`MON-01` 和 `WAL-08` 维持部分实现。 [回滚测试](test-report.md#comment-file-undo-20261126) · [性能报告](performance-report-2026-10-30.md#comment-file-undo-cost-20261126)

## 2026-11-26 · 从 SQL 读取对象注释

`pg_description` 提供四个有类型的字段，`obj_description` 和 `col_description` 读取已保存的对象或列注释。按明确的对象编号查目录时只构造匹配行，旧目录中的带引号多行注释可以按原格式读取。`MON-01` 转为部分实现，`CAT-03` 和 `CLIENT-01` 继续为部分实现。预置系统注释和共享对象注释还有缺口。 [测试报告](test-report.md#object-description-20261126) · [性能对照](performance-report-2026-10-30.md#object-description-cost-20261126)

## 2026-11-26 · 减少模式归属判断的重复目录检查

已绑定到模式目录编号的内置 `pg_is_other_temp_schema` 从同一查询内的编号索引获取名称。这个索引遵循独立查编号的规则，修复旧文件含重复编号时可能返回不同结果的问题。模式变化会恢复逐次查找。`CAT-03`、`QRY-01`、`CLIENT-01` 仍为部分实现。 [测试报告](test-report.md#namespace-identity-index-20261126) · [性能报告](performance-report-2026-10-30.md#namespace-identity-index-cost-20261126)

## 2026-11-26 · 加快筛选其他连接的临时模式

用 `pg_namespace.oid` 直接调用内置 `pg_is_other_temp_schema` 时，复用同一行已读取的模式名。若目录发生变动，函数会按编号重新查找。普通表的编号、一般参数和同名用户函数继续使用各自原有的执行路径。`CAT-03`、`QRY-01` 和 `CLIENT-01` 维持部分实现。 [测试报告](test-report.md#temp-schema-source-reuse-20261126) · [性能对照](performance-report-2026-10-30.md#temp-schema-source-reuse-cost-20261126)

## 2026-11-26 · 支持查询临时模式编号和归属

`pg_my_temp_schema()` 及 `pg_is_other_temp_schema(oid)` 支持临时模式检查。正在使用的模式按实际目录编号判断，回滚后恢复连接状态。缺少编号和空参数分别按 PostgreSQL 的规则处理。`CAT-03`、`QRY-01` 和 `CLIENT-01` 维持部分实现。 [测试报告](test-report.md#temp-schema-inspection-20261126) · [性能对照](performance-report-2026-10-30.md#temp-schema-inspection-cost-20261126)

## 2026-11-26 · 写入临时模式时只编码模式目录

`current_schema` 首次启用临时模式时，仍核对整套目录文件的版本，只为模式目录生成要写入的数据。其他文件已有独立改动时会保留这些待写入的内容，由原操作处理。检测到目录文件版本冲突时，继续用原有的全目录校验。`CAT-03`、`QRY-01` 和 `WAL-08` 仍为部分实现。 [测试报告](test-report.md#temp-schema-scoped-publication-20261126) · [性能报告](performance-report-2026-10-30.md#temp-schema-scoped-publication-cost-20261126)

## 2026-11-26 · 缩短首次创建临时模式的耗时

`current_schema` 创建临时模式时只登记对应的撤销操作。回滚时用实际编号核对并移除新建记录，重启时沿用现有的临时对象清理。首次初始化的数据库级锁仍会影响其他连接。`CAT-03`、`QRY-01` 和 `WAL-08` 维持部分实现。 [测试报告](test-report.md#temp-namespace-row-undo-20261126) · [性能对照](performance-report-2026-10-30.md#temp-namespace-row-undo-cost-20261126)

## 2026-11-26 · 查询当前模式并初始化临时模式

搜索路径中第一项可用的模式为 `pg_temp` 时，执行 `current_schema` 可以创建本连接的临时模式。普通查询只取模式记录。事务、保存点和恢复用例通过，首次初始化仍会与其他连接争用数据库级锁。`CAT-03`、`QRY-01` 和 `WAL-08` 仍为部分实现。 [测试报告](test-report.md#current-schema-temp-20261126) · [性能报告](performance-report-2026-10-30.md#current-schema-temp-cost-20261126)

## 2026-11-26 · 首次使用时创建临时模式

新库在首次创建临时对象时才建立当前连接的临时模式。旧库的预置记录不参与尚未初始化连接的 `pg_temp` 解析。查询名称、回滚首次创建、删除最后一张临时表和重连分别走各自的生命周期。目录及恢复大项 `CAT-03`、`QRY-01`、`WAL-08` 仍为部分实现。 [测试报告](test-report.md#lazy-temp-namespace-20261126) · [性能对照](performance-report-2026-10-30.md#lazy-temp-namespace-cost-20261126)

## 2026-11-26 · 支持带当前数据库名的表引用

`regclass` 识别 `数据库名.模式名.表名`，保存的是实际对象编号。显式文本转换在模式不存在时使用 `3F000`，未定型字面量使用 `42P01`。用运行时文本筛选列目录时，查找类型和表编号使用同一份目录数据。`CAT-03`、`QRY-01` 和 `CLIENT-01` 维持部分实现。 [测试报告](test-report.md#regclass-qualified-database-20261126) · [性能对照](performance-report-2026-10-30.md#regclass-qualified-database-cost-20261126)

## 2026-11-26 · 用查询参数缩小列目录的读取范围

直接查询 `pg_attribute` 时，先用实际内置 `regclass` 转换首个等值条件中的文本参数或文本值，再为匹配的列生成查询行。查找遇到空值、同名的其他类型或不同的表编号时，继续由原有条件筛选。子查询、联接和混合目录筛选仍需单独验证和优化。`CAT-03`、`QRY-01` 和 `CLIENT-01` 维持部分实现。 [测试报告](test-report.md#catalog-runtime-key-20261126) · [性能对照](performance-report-2026-10-30.md#catalog-runtime-key-cost-20261126)

## 2026-11-26 · 执行时按文本查表

从 `text` 或 `varchar` 转成 `regclass` 时按表名查找，包括由数字组成的表名。普通表查询中可以直接写 `列名::regclass`。读取名称和显示形式只需要查对应的目录项，随后转换成数字可以复用已有表编号。参数仍在执行时查找，目录等值筛选尚无参数专用索引路径。 `CAT-03`、`QRY-01` 和 `CLIENT-01` 维持部分实现。 [测试报告](test-report.md#regclass-runtime-20261126) · [性能对照](performance-report-2026-10-30.md#regclass-runtime-cost-20261126)

## 2026-11-26 · 复用字面表名对应的编号

目录等值比较可复用已通过 `regclass` 输入校验的真实对象编号。仍需运行时求值的表名由原路径处理。已准备语句在恢复同名表后的保留规则与 PostgreSQL 仍有差异。`CAT-03`、`QRY-01` 和 `CLIENT-01` 维持部分实现。 [测试报告](test-report.md#regclass-catalog-filter-20261126) · [性能对照](performance-report-2026-10-30.md#regclass-catalog-cost-20261126)

## 2026-11-26 · 按转换后的对象编号筛选目录

当等值条件的两侧均使用实际内置 `oid`，可将已经确定有效的编号用于现有的目录筛选路径。引号中的编号由原有输入规则解释，八进制和十六进制的含义一致。依赖目录查找的 `regclass`、参数和运行时表达式仍走各自的求值流程。`CAT-03` 和 `QRY-01` 维持部分实现。 [测试报告](test-report.md#typed-oid-catalog-filter-20261126) · [性能对照](performance-report-2026-10-30.md#typed-oid-catalog-cost-20261126)

## 2026-11-26 · 回滚后的目录关闭流程

关闭时刷新目录仍可查找内置类型。读取表结构和索引名称时直接读取文件，避免使用在线程退出时已释放的缓存。修复了从 C++ 调用时回滚列默认值后再关闭的崩溃。`CAT-02` 和 `WAL-08` 维持部分实现。 [测试报告](test-report.md#catalog-shutdown-20261126) · [性能对照](performance-report-2026-10-30.md#catalog-shutdown-cost-20261126)

## 2026-11-24 · 直接读取目录时省去写回准备

一次性只读加载仍核对全部目录文件，只在可写模型上构造发布用的记录副本。直接读取的耗时降低，复用已有目录的查询仍会重复检查文件状态。`CAT-02` 和 `CAT-03` 维持部分实现。 [功能验证](test-report.md#catalog-cold-read-20261124) · [性能对照](performance-report-2026-10-30.md#catalog-cold-read-cost-20261124)

## 2026-11-24 · 复用已读的表定义和索引名称

在读取文件的路径、身份、长度和时间都一致时复用已解析的文件内容。先前读取的数据在文件替换或回滚后会重新经由读文件路径确认。已有目录和索引布局读取语义继续适用。`CAT-02`、`CAT-03`、`CLIENT-01` 维持部分实现。 [功能验证](test-report.md#witnessed-index-files-20261124) · [性能对照](performance-report-2026-10-30.md#witnessed-index-files-cost-20261124)

## 2026-11-24 · 沿用已绑定的系统函数结果类型

已绑定的四个目录函数复用确定的结果类型，逐行调用仍读取实际目录对象。用相同参数声明、返回数组的用户函数验证限定和未限定调用能同时得到各自的结果。完整的系统目录、标量调用和 `psql` 兼容性继续跟踪，`CAT-03`、`QRY-01`、`CLIENT-01` 维持部分实现。 [功能验证](test-report.md#bound-catalog-results-20261124) · [性能对照](performance-report-2026-10-30.md#bound-catalog-results-cost-20261124)

## 2026-11-24 · 列目录检查少做重复工作

读取列目录及打开数据目录时，先按对象编号分组系统列。每批只查一次系统列使用的实际类型定义。仍会拒绝缺失、重复、序号冲突及关系类型不允许的系统列。`CAT-02` 和 `CAT-03` 维持部分实现。 [功能验证](test-report.md#system-attribute-validation-20261124) · [性能对照](performance-report-2026-10-30.md#system-attribute-validation-cost-20261124)

## 2026-11-24 · 可查看显式索引的列

普通 B 树和哈希索引写入实际的 `pg_attribute` 列记录，支持带附带列的索引详情查询。升级时保留原有编号。验证了表列改名、相关列类型改变后重建和事务回滚。表达式及分区索引详情、索引目录中的列向量字段和 `psql` 的完整表结构仍待实现。`CAT-02`、`CAT-03`、`CLIENT-01` 保持部分实现。 [功能验证](test-report.md#index-attributes-20261124) · [性能对照](performance-report-2026-10-30.md#index-attributes-cost-20261124)

## 2026-11-24 · 部分索引的条件可以从目录读回

普通 B 树的索引条件可在 `pg_index.indpred` 和索引定义中读回，支持整数比较、布尔条件和空值判断。建索引时保留条件括号和带引号的列名。条件蕴含判断、任意表达式的目录转换和表达式索引的键继续跟踪。`CAT-03`、`IDX-10` 和 `CLIENT-01` 保持部分实现。 [功能验证](test-report.md#index-predicate-20261124) · [性能对照](performance-report-2026-10-30.md#index-predicate-cost-20261124)

## 2026-11-24 · 目录连接提前按编号筛选

在由 `pg_class`、`pg_index` 和 `pg_constraint` 组成的查询中，执行器可以把开头的编号等值条件应用到目录读取。左连接只从保留行的一侧向另一侧传递编号条件。原版 `psql` 发出的索引列表 SQL 可以使用这条路径。`CAT-03`、`QRY-03` 和 `CLIENT-01` 保持部分实现。 [功能验证](test-report.md#catalog-join-filter-20261124) · [性能对照](performance-report-2026-10-30.md#catalog-join-filter-cost-20261124)

## 2026-11-24 · 主键约束关联实际索引

普通非临时表的主键约束有独立编号、定义和支持索引。引用同一组主键列的外键可查询相同的索引编号。其他唯一键、分区约束和完整的删除依赖仍待实现。`CAT-02`、`CAT-03`、`CAT-04`、`CAT-07` 和 `CLIENT-01` 保持部分实现。 [功能验证](test-report.md#primary-constraint-20261124) · [性能对照](performance-report-2026-10-30.md#primary-constraint-cost-20261124)

## 2026-11-24 · 普通主键索引有独立编号

普通非临时表的主键索引有独立的目录记录和键列。表、列及约束改名保留编号，旧库升级可补写编号。唯一约束索引和分区主键索引继续跟踪。`CAT-02`、`CAT-03`、`CAT-04`、`CAT-07` 和 `CLIENT-01` 均保持部分实现。 [功能验证](test-report.md#primary-index-20261124) · [性能对照](performance-report-2026-10-30.md#primary-index-cost-20261124)

## 2026-11-24 · `pg_index` 可查询显式索引

可读出显式索引的真实编号、所属表、键列数、总列数和状态。约束引用的索引编号和索引键向量仍待补齐。`CAT-02`、`CAT-03` 和 `CLIENT-01` 保持部分实现。 [功能验证](test-report.md#pg-index-20261124) · [性能对照](performance-report-2026-10-30.md#pg-index-cost-20261124)

## 2026-11-24 · 可以查看显式索引的定义

`pg_get_indexdef` 使用已登记的索引和表编号，按当前表名、列名和保存的定义返回 SQL。支持普通表上的显式 B 树和哈希索引。`CAT-02`、`CAT-03` 和 `CLIENT-01` 保持部分实现。 [验证范围](test-report.md#index-definition-20261124) · [性能对照](performance-report-2026-10-30.md#index-definition-cost-20261124)

## 2026-11-24 · 把查询结果收进数组

`ARRAY(SELECT ...)` 可以收集带类型的子查询结果，支持空数组、排序、空值和多维数组。已验证原版 `psql` 用来整理规则角色名单的表达式。`QRY-01`、`QRY-04` 和 `CLIENT-01` 保持部分实现，规则目录 `pg_policy` 仍待补齐。 [验证范围](test-report.md#array-subquery-20261124) · [性能对照](performance-report-2026-10-30.md#array-subquery-cost-20261124)

## 2026-11-24 · 可以查询数据库角色

`pg_roles` 可以查到角色的真实编号、标志和登录选项。密码字段使用固定掩码。原版 `psql` 可以执行 `\du`。角色默认配置、成员关系和规则目录继续由 `CAT-03` 和 `CLIENT-01` 跟踪，两项保持部分实现。 [功能验证](test-report.md#roles-view-20261124) · [性能对照](performance-report-2026-10-30.md#roles-view-cost-20261124)

## 2026-11-24 · 可以查询分区归属

`pg_partition_ancestors` 可以按当前目录编号查分区根表，或沿已证明的旧版子分区关系查父表。原版 `psql` 查找引用当前表的外键所用的 SQL 已可执行。分区索引、独立叶分区和后续查询所需的 `pg_policy` 目录仍待补齐。`CAT-03`、`CAT-11` 和 `CLIENT-01` 保持部分实现。 [功能验证](test-report.md#partition-ancestors-20261124) · [性能对照](performance-report-2026-10-30.md#partition-ancestors-cost-20261124)

## 2026-11-24 · 显示外键的 SQL 定义

为已登记的普通外键实现 `pg_get_constraintdef`。显示时使用当前的表和列，并区分新登记的默认动作和显式限制。`CAT-02`、`CAT-03`、`CAT-07` 和 `CLIENT-01` 保持部分实现。完整 `psql \d` 仍需要分区祖先查询以及其他目录。 [验证范围](test-report.md#foreign-key-definition-20261124) · [性能对照](performance-report-2026-10-30.md#foreign-key-definition-cost-20261124)

## 2026-11-24 · 普通表外键可以通过系统目录查询

为已有表定义中的外键分配目录编号。改名保留编号，删除后重新创建使用新编号。`pg_constraint` 可以读取未验证状态、延后检查状态和两侧列号。`CAT-02`、`CAT-03`、`CAT-07` 和 `CLIENT-01` 保持部分实现。其他约束类型、外键动作和支持索引的完整字段，以及 `psql` 的约束定义显示仍待补齐。 [验证范围](test-report.md#foreign-key-catalog-20261124) · [性能对照](performance-report-2026-10-30.md#foreign-key-catalog-cost-20261124)

## 2026-11-24 · 按编号查找类型和排序规则

只读取 `pg_type` 和 `pg_collation` 的子查询，可以利用开头的对象编号等值条件缩小读取范围。只转换编号匹配的记录，原有筛选继续执行。类型目录快照仍会复制，完整 `psql \d` 仍需要外键相关目录。`CAT-02`、`CAT-03` 和 `CLIENT-01` 保持部分实现。 [验证范围](test-report.md#catalog-oid-lookup-20261124) · [性能对照](performance-report-2026-10-30.md#catalog-oid-lookup-cost-20261124)

## 2026-11-24 · 用 SQL 查询列的排序规则

新增 `pg_collation` 的内置项。普通表的列由真实声明发布排序规则编号，旧库在首次打开时补写可确认的编号。原版 `psql` 的普通表列信息查询通过，随后报告缺少 `pg_constraint`。`CAT-03` 和 `CLIENT-01` 保持部分实现。 [功能验证](test-report.md#collation-catalog-20261124) · [性能对照](performance-report-2026-10-30.md#collation-catalog-cost-20261124)

## 2026-11-24 · 用 SQL 查询常见列默认值

`pg_attrdef.adbin` 和 `pg_get_expr` 支持常见常量默认值，使用实际列类型和已登记的对象编号生成结果。普通运算、序列调用和生成列引用仍待补齐。`CAT-03` 和 `CLIENT-01` 保持部分实现。 [功能验证](test-report.md#column-default-expression-20261124) · [性能对照](performance-report-2026-10-30.md#column-default-expression-cost-20261124)

## 2026-11-24 · 用 SQL 查询列的类型和长度

新增 `format_type`，可用类型编号和列定义的长度或精度生成名称。对照 PostgreSQL 18.6 验证了常见内置类型、枚举、域、数组和搜索路径。原版 `psql` 18.6 的 `\d` 可找到此函数。`CAT-03` 和 `CLIENT-01` 保持部分实现。 [功能验证](test-report.md#format-type-20261124) · [性能对照](performance-report-2026-10-30.md#format-type-cost-20261124)

## 2026-11-24 · 可以用 psql 列出普通表

增加 `pg_am` 的访问方式编号、名称和种类，以及根据角色编号返回名称的 `pg_get_userbyid`。普通堆表和已登记的显式索引通过 `relam` 关联真实访问方式。原版 `psql` 18.6 的 `\dt` 可列出普通表。索引目录及处理函数仍待补齐。`CAT-03` 和 `CLIENT-01` 保持部分实现。 [功能验证](test-report.md#pg-access-method-20261124) · [性能对照](performance-report-2026-10-30.md#pg-access-method-cost-20261124)

## 2026-11-24 · psql 可以完成按名称查找表

版本 `07e2f16d` 验证了原版 `psql` 18.6 用于 `\d` 的表名查找语句。正则筛选和表的搜索路径判断可用于普通 SQL。将 `CLIENT-01` 记为部分实现，`CAT-03` 和 `SQL-04` 保持部分实现。 [功能验证](test-report.md#psql-catalog-discovery-20261124) · [性能对照](performance-report-2026-10-30.md#psql-catalog-discovery-cost-20261124) · [实现对照](postgresql-comparison.md#psql-catalog-discovery-comparison-20261124)

## 2026-11-24 · 原版 psql 可以通过本地 SCRAM 登录

接受 libpq 的空认证用户名，按报文长度发送认证挑战和最终签名。验证使用原版 `psql` 18.6、本地 TCP、正确及错误密码、旧版数据目录重启，以及登录后的 SQL 分页。`PROTO-01` 保持部分实现。 [验证范围](test-report.md#scram-libpq-20261124) · [登录计时](performance-report-2026-10-30.md#scram-libpq-cost-20261124) · [实现对照](postgresql-comparison.md#scram-libpq-comparison-20261124)

## 2026-11-24 · SQL 预编译语句可以按页读索引

普通外层 `SELECT` 的直接分页参数可通过 SQL `PREPARE` 确定类型，`EXECUTE` 复用同一个已求值参数，并将 `oid` 边界交给现有索引读取。`EXPLAIN EXECUTE` 可显示受支持的查询计划。任意分页表达式和通用计划缓存仍待实现。`QRY-06`、`OPT-01`、`PROTO-03` 和 `PROTO-04` 保持部分实现。 [功能验证](test-report.md#sql-bound-page-20261124) · [性能对照](performance-report-2026-10-30.md#sql-bound-page-cost-20261124) · [实现对照](postgresql-comparison.md#sql-bound-page-comparison-20261124)

## 2026-11-24 · 应用可以直接传入分页行数和位置

普通外层 `SELECT` 的 `LIMIT`、`OFFSET` 和 `FETCH` 可从客户端接收直接参数。小页使用现有按序读取计划，客户端能够取得输入类型、结果类型和原列位置。较早的事务快照仍按当前可见性规则读取。任意表达式和嵌套参数有待补齐。`QRY-06`、`OPT-01`、`PROTO-03` 和 `PROTO-04` 保持部分实现。 [功能验证](test-report.md#bound-row-count-20261124) · [性能对照](performance-report-2026-10-30.md#bound-row-count-cost-20261124) · [实现对照](postgresql-comparison.md#bound-row-count-comparison-20261124)

## 2026-11-24 · 单列对象编号索引可以按顺序取小页

普通表的完整单列 B 树可以正向或反向读取 `oid`，支持同列范围、偏移和并列记录。编号跨过 2,147,483,647 时仍按无符号顺序排列。行级安全、较早的事务快照、空值进入所需结果和过大的候选页会使用原有查询方式。`IDX-03`、`OPT-01`、`TYPE-20` 和 `PROTO-04` 保持部分实现。 [功能验证](test-report.md#oid-page-20261124) · [性能对照](performance-report-2026-10-30.md#oid-page-cost-20261124) · [实现对照](postgresql-comparison.md#oid-page-comparison-20261124)

## 2026-11-24 · 单列对象编号索引可以读一段范围

支持普通表的单列主键或单列 B 树，按无符号顺序合并同列边界并核对表行，覆盖大于 2,147,483,647 的值。用于 `BETWEEN` 或大小比较的协议参数可按列类型确定。现有数据目录可以直接打开。`IDX-03`、`OPT-01`、`TYPE-20`、`PROTO-03` 和 `PROTO-05` 保持部分实现。 [功能验证](test-report.md#oid-range-20261124) · [性能对照](performance-report-2026-10-30.md#oid-range-cost-20261124) · [实现对照](postgresql-comparison.md#oid-range-comparison-20261124)

## 2026-11-24 · 普通表可以保存对象编号

标量 `oid` 用 4 字节保存完整无符号范围，支持普通表写入、等值索引、排序、带类型的二进制查询及磁盘恢复。对象编号数组和其他对象引用类型仍待补齐。`TYPE-20`、`PROTO-04` 和 `PROTO-05` 保持部分实现。 [功能验证](test-report.md#oid-column-20261124) · [性能对照](performance-report-2026-10-30.md#oid-column-cost-20261124) · [实现对照](postgresql-comparison.md#oid-column-comparison-20261124)

## 2026-11-23 · 用转换后的整数连接时可以按需读取

普通表子查询可直接转换作为等值连接键的内置整数或 `oid`，并沿用逐行连接。`LIMIT 0` 可以跳过两侧取行，取够行数后可以停止。受测的筛选、排序、偏移、重复值和外连接继续由同一查询计划处理。任意表达式、多来源子查询与通用的连接顺序优化仍待补齐，整数转 `oid` 的受测边界及扩展协议的列来源已核对。`QRY-01`、`QRY-02`、`QRY-03` 和 `OPT-02` 保持部分实现。 [功能验证](test-report.md#integer-cast-join-limit-20261123) · [性能对照](performance-report-2026-10-30.md#integer-cast-join-limit-cost-20261123) · [实现对照](postgresql-comparison.md#integer-cast-join-limit-comparison-20261123)

## 2026-11-23 · 按对象编号连接时可跳过不匹配的行

两侧都是 `oid` 的直接等值连接可沿用整数键查找。保留重复匹配、`NULL` 规则、外连接和提前结束查询的行为。系统目录和带 `oid` 结果的子查询均有验证。多列连接、连接顺序优化和通用索引选择仍待补齐，`QRY-03` 和 `OPT-02` 保持部分实现。 [功能验证](test-report.md#oid-join-20261123) · [性能对照](performance-report-2026-10-30.md#oid-join-cost-20261123) · [实现对照](postgresql-comparison.md#oid-join-comparison-20261123)

## 2026-11-23 · 普通表的直接继承关系可以通过系统目录查询

`pg_catalog.pg_inherits` 返回实际父子表编号、父表顺序以及解除分区状态。普通表的状态始终为 `false`。已验证跨 schema 同名表、解除和重新加入继承、改名、删除、旧目录升级及事务恢复。独立分区表、分区索引、并发解除分区，以及继承约束和权限的完整传播仍待实现。`CAT-07` 和 `CAT-12` 保持部分实现。 [功能验证](test-report.md#pg-inherits-20261123) · [性能对照](performance-report-2026-10-30.md#pg-inherits-cost-20261123) · [实现对照](postgresql-comparison.md#pg-inherits-comparison-20261123)

## 2026-11-23 · 普通表继承可跨 schema 绑定父表

`CREATE TABLE … INHERITS`、`ALTER TABLE … INHERIT` 和 `NO INHERIT` 可识别写明 schema 的父表，保留引号内的点、大小写和双引号。已核对多父表语法、选择同名表、非法父表提示以及事务和重启后的关系。完整继承目录与传播规则仍待补齐，`CAT-12` 和 `QRY-12` 保持部分实现。 [功能验证](test-report.md#qualified-inheritance-20261123) · [性能对照](performance-report-2026-10-30.md#qualified-inheritance-cost-20261123) · [实现对照](postgresql-comparison.md#qualified-inheritance-comparison-20261123)

## 2026-11-23 · 单列时间索引支持带并列记录的分页

单列 `TIMETZ` 的 `FETCH … WITH TIES` 可以继续读取与页尾同键的记录，并从表中核对第一条不同记录。支持正序、倒序、`OFFSET` 及可确认的同列范围。空值可能参与边界、候选太多、内存不足或索引视图不适用时会使用常规路径。覆盖索引与多列排序的提前停止仍待覆盖，`IDX-03` 和 `OPT-01` 保持部分实现。 [功能验证](test-report.md#timetz-ties-20261123) · [性能对照](performance-report-2026-10-30.md#timetz-ties-cost-20261123) · [实现对照](postgresql-comparison.md#timetz-ties-comparison-20261123)

## 2026-11-23 · 普通表可按带偏移的时间从索引取一页

支持按单列 `TIMETZ` 正序和倒序读取，包含可确认的同列时间范围及 `OFFSET`。索引页、内存和候选数量受限，开始返回前核对每个候选的真实键和可见性。`IDX-03`、`OPT-01` 保持部分实现。带并列记录的分页见上方更新。 [功能验证](test-report.md#timetz-page-20261123) · [性能对照](performance-report-2026-10-30.md#timetz-page-cost-20261123) · [实现对照](postgresql-comparison.md#timetz-page-comparison-20261123)

## 2026-11-23 · 普通表可用索引查找一段带偏移的时间

合并同一 `TIMETZ` 列的范围边界，支持用主键或完整单列 B 树读取候选。候选太多时保留表扫描。`BETWEEN` 复用带偏移时间的普通比较，修复换算后同一时刻的边界匹配。`IDX-03`、`OPT-01` 和 `TYPE-06` 保持部分实现。复合索引和部分索引条件推断仍有差距。单列范围排序分页见上方更新。 [功能验证](test-report.md#timetz-range-20261123) · [性能对照](performance-report-2026-10-30.md#timetz-range-cost-20261123) · [实现对照](postgresql-comparison.md#timetz-range-comparison-20261123)

## 2026-11-23 · 普通表的带偏移时间等值查询可用索引

普通表可用单列 `TIMETZ` 主键或覆盖整列的 B 树索引查询指定时间，支持数值偏移、微秒和已经声明类型的客户端参数。只有索引能服务当前事务视图时，索引缺少匹配项才可直接得出空结果。`IDX-03`、`OPT-01` 和 `TYPE-06` 保持部分实现。部分索引条件推断和完整时间类型兼容仍待覆盖。单列范围查找见上方本轮更新。 [功能验证](test-report.md#timetz-index-20261123) · [性能对照](performance-report-2026-10-30.md#timetz-index-cost-20261123) · [实现对照](postgresql-comparison.md#timetz-index-comparison-20261123)

## 2026-11-23 · 普通表支持写入和读取带偏移的时间

新建标量列保存本地时钟和偏移。写入按列精度舍入，查询按 UTC 时钟和偏移筛选、排序。已核对索引维护、文本导入、二进制读回和四次强制退出与重启。`TYPE-06` 与 `PROTO-04` 保持部分实现，命名时区、会话偏移及数组仍需补齐。 [功能验证](test-report.md#timetz-storage-20261123) · [性能对照](performance-report-2026-10-30.md#timetz-storage-cost-20261123) · [实现对照](postgresql-comparison.md#timetz-storage-comparison-20261123)

## 2026-11-23 · 带 UTC 偏移的时间能按指定精度舍入

`TIMETZ(p)` 转换带数值偏移的时间时，只舍入时钟部分。协议中明确声明为 `TIMETZ` 的标量参数支持文本和二进制。列存储、命名时区、隐式参数类型推断和部分声明仍待补齐。`TYPE-06` 与 `PROTO-04` 保持部分实现。 [功能验证](test-report.md#timetz-precision-20261123) · [性能对照](performance-report-2026-10-30.md#timetz-precision-cost-20261123) · [实现对照](postgresql-comparison.md#timetz-precision-comparison-20261123)

## 2026-11-23 · 在准备阶段记录子查询访问的临时表

SQL `PREPARE` 保留原查询。协议 `Parse` 和 SQL 路径均能记录 `IN`、`ANY`、`ALL`、表函数参数、`LIMIT`、`OFFSET` 与 `WITH` 中的临时表引用。协议路径还覆盖 `EXPLAIN`。尝试准备该事务时返回 `0A000` 并回滚普通表写入。`CAT-13`、`TXN-06` 与 `PROTO-03` 仍为部分实现。 [测试](test-report.md#temp-prepare-subqueries-20261123) · [性能对照](performance-report-2026-10-30.md#temp-prepare-subqueries-cost-20261123) · [实现对照](postgresql-comparison.md#temp-prepare-subqueries-comparison-20261123)

## 2026-11-23 · 扩展查询消息内共用语法分析

准备语句、描述字段、绑定参数时的语法检查可以共用当前消息的解析结果。128 行 VALUES 准备阶段的原 SQL 解析调用从 27 次降到 5 次。参数类型和目录检查的执行阶段沿用现有路径。`OPT-01` 和 `PROTO-03` 保持部分实现。 [测试](test-report.md#extended-query-syntax-20261123) · [性能](performance-report-2026-10-30.md#extended-query-syntax-cost-20261123) · [实现对照](postgresql-comparison.md#extended-query-syntax-comparison-20261123)

## 2026-11-23 · 补齐受支持整数和位串范围查询的参数推断

单值范围查询可以用比较表达式确定未声明的参数类型，并按 SQL 编号发送参数描述。受测的普通、对称和非对称范围形式，以及同一参数重复使用或需要转换的情况，均与 PostgreSQL 18.6 对照通过。`QRY-01`、`PROTO-03` 和 `PROTO-04` 继续标为部分实现。 [协议验证](test-report.md#between-bind-types-20261123) · [性能](performance-report-2026-10-30.md#between-bind-types-cost-20261123) · [实现对照](postgresql-comparison.md#between-bind-types-comparison-20261123)

<a id="primary-key-projection-audit-20261123"></a>
## 2026-11-23 · 单列整数主键读取可以跳过未用的长值

有序分页和支持的小范围查询可只解码需要的列，继续按事务快照检查每条记录。常规读取仍保留覆盖所有列的执行路径。该进展记录在 `OPT-01`，状态仍为部分实现。 `OPT-08` 和 `IDX-11` 保持未验证。 [正确性验证](test-report.md#primary-key-projection-20261123) · [性能](performance-report-2026-10-30.md#primary-key-projection-cost-20261123) · [实现对照](postgresql-comparison.md#primary-key-projection-comparison-20261123)

## 2026-11-23 · 读取分散的主键记录时减少重复取页

有序主键分页能够在一批中合并对同一表页的读取，再按索引顺序返回。分散表取 128 行时，取页接口调用从 128 次降到 10 次。检查可见性仍需读表，覆盖列和可见性映射仍需继续验证与实现。`IDX-03` 和 `OPT-01` 保持部分实现。 [正确性验证](test-report.md#ordered-heap-pages-20261123) · [性能](performance-report-2026-10-30.md#ordered-heap-pages-cost-20261123) · [实现对照](postgresql-comparison.md#ordered-heap-pages-comparison-20261123)

## 2026-11-23 · 同一个整数主键上可合并 `OR` 的范围

单列整数主键可以合并同列 `OR` 条件的候选范围，支持重叠去重、顺序翻页和小范围读取。候选超出索引读取条件时，符合要求的整数过滤可在表扫描中检查。同一测试中，PostgreSQL 18.6 对两段和三段用了位图合并，对倒序取 8 行用了仅索引扫描。通用多索引位图、仅索引读取和统计代价模型仍有差距。`IDX-03` 与 `OPT-01` 保持部分实现。 [验证](test-report.md#integer-primary-or-20261123) · [性能](performance-report-2026-10-30.md#integer-primary-or-cost-20261123) · [实现对照](postgresql-comparison.md#integer-primary-or-comparison-20261123)

## 2026-11-23 · 显式范围端点顺序和整数索引读取

支持 `BETWEEN SYMMETRIC`、`BETWEEN ASYMMETRIC` 和各自的 `NOT` 形式。已核对反向端点、空值、参数、序列求值和磁盘恢复。普通整数主键可使用前向或反向范围读取，已有整数范围分区可沿用原来的筛选。`SQL-01`、`QRY-01`、`IDX-03` 与 `OPT-01` 保持部分实现。 [验证](test-report.md#explicit-between-20261123) · [性能](performance-report-2026-10-30.md#explicit-between-cost-20261123) · [实现对照](postgresql-comparison.md#explicit-between-comparison-20261123)

## 2026-11-23 · 普通表可通过索引读取不相连的主键范围

单列整数主键可读取 `NOT BETWEEN` 留下的不相连区间。旧版查询 8,192 行，排除 1 至 8,176 号并排序时读整表。新版只读取剩下的 16 行。跨段有序分页可以在取够记录时停止。通用 `OR` 索引合并、多索引位图扫描和基于统计的代价估计仍待补齐。`IDX-03`、`OPT-01` 保持部分实现。 [验证](test-report.md#disjoint-integer-primary-20261123) · [性能](performance-report-2026-10-30.md#disjoint-integer-primary-cost-20261123) · [实现对照](postgresql-comparison.md#disjoint-integer-primary-comparison-20261123)

## 2026-11-23 · 整数范围排除和分区读取

这一版在普通表上可以直接计算整数 `NOT BETWEEN`，并可在只剩一个区间时用主键定位。排除区间后排序的测试仍扫描 8,192 行，内存盘耗时从约 1 秒降到 21 毫秒，同轮 PostgreSQL 18.6 约需 4 毫秒。已有整数范围分区的一组分页查询打开的叶文件从 60 个降到 8 个。无分页的普通分区筛选和独立子表创建仍有差距。`IDX-03`、`OPT-01` 和 `QRY-01` 保持部分实现。 [验证](test-report.md#integer-not-between-20261123) · [性能](performance-report-2026-10-30.md#integer-not-between-cost-20261123)

## 2026-11-23 · 整数 `BETWEEN` 可以用主键定位

普通表的小范围查询和有序翻页可用单列有符号整数主键索引处理 `BETWEEN`。在 8,192 行表中，合并前 128 行的读取量降到 128 行，内存盘耗时从约 234–268 毫秒降到 5.5–6.7 毫秒，同轮 PostgreSQL 18.6 约为 1.7 毫秒。正序取前 16 行的读取量降到 16 行。分散或过大的候选仍走表扫描，通用范围优化仍待覆盖。`IDX-03` 与 `OPT-01` 保持部分实现。 [验证](test-report.md#integer-between-range-20261123) · [性能](performance-report-2026-10-30.md#integer-between-range-cost-20261123)

## 2026-11-23 · 同一表页的记录共用一次取页

单列整数主键的有序读取和小范围查询可以共用同一表页。连续取 128 条的取页次数从 128 降到 1，分散排列的 128 条仍需取页 128 次。倒序判空再翻页的内存盘测量中，各轮中位耗时从 11.35–12.69 毫秒降到 5.38–6.50 毫秒，同轮 PostgreSQL 18.6 约为 1 毫秒。通用位图扫描和代价选择还有差距，`IDX-03`、`OPT-01` 保持部分实现。 [验证](test-report.md#integer-primary-page-reuse-20261123) · [性能](performance-report-2026-10-30.md#integer-primary-page-reuse-cost-20261123)

## 2026-11-23 · 用单列整数主键读取完整的小范围

整数主键条件命中少量表页时，适用的普通查询与集合分支可以从索引定位全部候选。2,048 行的测试中，筛选前 128 行再合并时，实际读取量从 2,048 行降到 128 行，内存盘各轮中位耗时从 9.9–12.0 毫秒降到 6.3–8.0 毫秒。候选量或表页覆盖率较高时仍回到表扫描，`IDX-03` 和 `OPT-01` 保持部分实现。 [验证](test-report.md#complete-integer-range-20261123) · [性能](performance-report-2026-10-30.md#complete-integer-range-cost-20261123)

## 2026-11-23 · 整数加零等条件直接按原值筛选

2,048 行中按 `id+0<=128` 筛选再做合并，内存盘的各轮中位耗时从约 30–35 毫秒降到约 8–9 毫秒，同轮 PostgreSQL 18.6 约需 1.7 毫秒。普通查询和计数也可以使用这项优化。表访问仍扫描可见行，`OPT-01` 保持部分实现。 [正确性验证](test-report.md#stored-integer-identity-20261123) · [性能](performance-report-2026-10-30.md#stored-integer-identity-cost-20261123)

## 2026-11-23 · 上层筛选复用普通表的整数条件检查

2,048 行均匹配两项整数条件时，合并查询在内存盘各轮中位耗时从约 60–85 毫秒降到约 35–38 毫秒。相同存储条件下，PostgreSQL 18.6 约需 16 毫秒。适用范围为普通表扫描上已完整检查的定宽整数和空值条件，`OPT-01` 保持部分实现。 [正确性验证](test-report.md#stored-where-reuse-20261123) · [性能](performance-report-2026-10-30.md#stored-where-reuse-cost-20261123)

## 2026-11-23 · 开头连续匹配时也继续检查整数条件

在 2,048 行的合并查询测试中，取前 128 行的四轮内存计时从约 20–21 毫秒降到约 10–11 毫秒。PostgreSQL 18.6 在同样使用内存盘的对照中约需 1.5 毫秒。表访问与中间结果转换仍有开销，`OPT-01` 保持部分实现。 [回归与恢复](test-report.md#stored-filter-prefix-20261123) · [计时](performance-report-2026-10-30.md#stored-filter-prefix-cost-20261123)

## 2026-11-23 · 普通查询合并时保留共同类型

普通 `SELECT 7 UNION SELECT NULL` 可以返回整数列，去重、求交和求差也使用各分支已确定的共同类型。外层查询可以报告普通子查询和只读 `WITH` 中集合结果的列说明。零列查询也提供列数为零的结果说明。复杂类型的行比较与常量错误发生的协议阶段仍有差距。`QRY-06`、`PROTO-04` 和 `OPT-01` 保持部分实现。[验证范围](test-report.md#ordinary-set-20261123) · [性能](performance-report-2026-10-30.md#ordinary-set-cost-20261123)

## 2026-11-23 · 集合运算保留共同列类型

适用的数组来源和 `VALUES` 查询可以在集合运算中按共同类型读取 `NULL` 和字符串字面量。支持的标量结果按共同类型去重或匹配重复次数。这一版中的 `SELECT 7 UNION SELECT NULL` 仍报类型错误，普通查询的修复见上节。自定义类型与显式排序规则也需要进一步验证。`QRY-02`、`QRY-06` 和 `OPT-01` 保持部分实现。[验证范围](test-report.md#set-input-types-20261123) · [性能](performance-report-2026-10-30.md#set-input-types-cost-20261123)

## 2026-11-23 · 数组来源可以参与集合运算

保留 `ARRAY[...]` 的原有表达式后，`UNION`、`INTERSECT ALL` 和 `EXCEPT ALL` 可以读取数组展开的行。适用的 `UNION ALL` 在读够行数时可以跳过另一边的执行。这一版中，整数数组与无类型的 `NULL` 合并时还需要显式转换。`QRY-02`、`QRY-06` 和 `OPT-01` 保持部分实现。[验证范围](test-report.md#array-set-20261123) · [性能](performance-report-2026-10-30.md#array-set-cost-20261123)

## 2026-11-23 · 一次查询共用部分 SQL 解析结果

同一条 SQL 写入 2,048 个整数并取首行，各轮中位耗时从 90–95 毫秒降到 67–73 毫秒。与 PostgreSQL 同轮测试，本项目约需 73–74 毫秒，PostgreSQL 约需 2 毫秒。部分集合查询及 `SELECT INTO` 中的数组来源仍待实现。`SQL-01`、`QRY-02` 和 `OPT-01` 保持部分实现。[测试](test-report.md#query-syntax-reuse-20261123) · [性能](performance-report-2026-10-30.md#query-syntax-reuse-cost-20261123)

## 2026-11-23 · 长数组查询减少重复分词

同一条 SQL 写入 2,048 个整数、只取首行，各轮中位耗时从 158–165 毫秒降到 92–102 毫秒。与 PostgreSQL 同轮测试，本项目约需 97 毫秒，PostgreSQL 约需 2 毫秒。当前调用链仍有重复解析，`SQL-01` 和 `OPT-01` 保持部分实现。[测试](test-report.md#array-query-startup-20261123) · [性能](performance-report-2026-10-30.md#array-query-startup-cost-20261123)

## 2026-11-23 · 减少整数数组的类型查找

复用已知的内置整数类型后，同一查询读完 2,048 项的中位耗时从 279–294 毫秒降到 201–206 毫秒。与 PostgreSQL 同轮测试时，本项目需要 203–204 毫秒，PostgreSQL 需要 17 毫秒左右。`QRY-02` 和 `OPT-01` 保持部分实现。[测试](test-report.md#integer-array-cast-20261123) · [性能](performance-report-2026-10-30.md#integer-array-cast-cost-20261123)

## 2026-11-23 · 直接展开一个或多个数组

`FROM unnest` 可以提供类型化结果并参与筛选、排序和连接。支持多数组、行号、空数组、别名、字符串 `NULL` 和真正的空值。引用同级其他表列、显式记录列定义和只用一个别名取完整多列记录仍有差距。`QRY-02` 保持部分实现。[测试](test-report.md#unnest-from-20261123) · [性能](performance-report-2026-10-30.md#unnest-from-cost-20261123)

## 2026-11-23 · 减少读取函数结果的开销

直接读取受支持的函数结果列时，可以复用已核对的类型和当前行的值。相同 SQL 读完 4,096 行的中位用时从 90–102 毫秒降到 58–66 毫秒。与 PostgreSQL 同轮测试时，本项目需要 64–79 毫秒，PostgreSQL 需要 30–31 毫秒。`QRY-02` 和 `OPT-01` 仍为部分实现。[测试](test-report.md#function-projection-20261123) · [性能](performance-report-2026-10-30.md#function-projection-cost-20261123)

## 2026-11-23 · `ROWS FROM` 按位置组合单列结果

受支持的 `ROWS FROM` 并排读取 `generate_series`、`unnest` 和返回单个值的函数。覆盖空集合、补空值、整数及其他列类型、别名和全组行号。函数参数引用同级其他表列、返回记录、声明列类型以及其他表函数仍待补齐。`QRY-02` 保持部分实现。[测试](test-report.md#rows-from-20261123) · [性能](performance-report-2026-10-30.md#rows-from-cost-20261123)

## 2026-11-23 · 等差序列可以作为查询来源

`FROM generate_series` 在受支持的查询里复用已有的类型绑定和序列生成器。已覆盖列别名、行号、筛选、联接、少量结果及采用声明参数类型的扩展查询。一般相关函数来源、`TABLESAMPLE` 和 `XMLTABLE`／`JSON_TABLE` 仍待补齐。`QRY-02` 保持部分实现。[测试](test-report.md#series-source-20261123) · [性能](performance-report-2026-10-30.md#series-source-cost-20261123)

## 2026-11-23 · 写入 CTE 的事先检查

受支持的普通查询会在写入前拒绝对无 `RETURNING` CTE 的关系引用。验证包括先前 CTE 可能推进的序列、事务失败与保存点。合法的未引用写入无需创建空临时表。`QRY-05` 仍为部分实现。[测试](test-report.md#cte-command-visibility-20261123) · [性能](performance-report-2026-10-30.md#cte-command-visibility-cost-20261123)

## 2026-11-23 · 普通查询的零字段结果

受支持的 `SELECT` 可以返回真实零字段行，并在执行错误前保留已完成的空行。普通表无筛选或排序时可以跳过读取大字段。当时记录的零列表写入已在[后续测试](test-report.md#zero-column-writes-20261128)中复核。独立查询仍有函数来源和零列去重差异。`QRY-01` 和 `PROTO-04` 仍为部分实现。[测试](test-report.md#zero-width-read-20261123) · [性能](performance-report-2026-10-30.md#zero-width-read-cost-20261123)

## 2026-11-23 · 只读 CTE 与派生表按需取行

受支持的只读查询按外层需求读取内部列值。`LIMIT` 达到指定条数后，内部扫描停止；普通算术和计数错误保留对应的执行阶段。`QRY-01`、`QRY-05` 和 `PROTO-04` 仍为部分实现。[测试](test-report.md#logical-read-demand-20261123) · [性能](performance-report-2026-10-30.md#logical-read-demand-cost-20261123)

## 2026-11-23 · 普通查询的执行错误保留已完成结果

普通查询执行受支持的只读计划时，执行错误响应带有已绑定的列说明和执行器完成的结果行。验证覆盖除零、整数溢出、无成功结束消息及失败事务状态。`PROTO-01` 和 `PROTO-04` 仍有其他协议行为待实现。[测试](test-report.md#simple-query-runtime-result-20261123) · [性能](performance-report-2026-10-30.md#simple-query-runtime-result-cost-20261123)

## 2026-11-23 · 判断计数条件是否可能成立

普通单表计数可以证明受支持的同列范围与空值条件无法同时成立，并在锁定表后直接得到零行的计数。整数比较可以直接读取存储值。`OPT-03` 已验证这部分条件证明，登记为部分实现。更一般的常量传播、等价关系、连接改写和分区删除仍待补齐。[测试](test-report.md#ordinary-count-constraints-20261123) · [性能](performance-report-2026-10-30.md#ordinary-count-constraints-cost-20261123)

## 2026-11-23 · 扫描普通表时累计计数

裸 `COUNT(*)`、`COUNT(列名)` 和受支持的筛选可以在已有单表扫描中直接计数。普通无排序和去重的全局计数也无需保存每条输入。并行聚合、复杂分组和索引覆盖计数仍待补齐。`QRY-07` 和 `OPT-01` 保持现有状态。[测试](test-report.md#ordinary-stored-count-20261123) · [性能](performance-report-2026-10-30.md#ordinary-stored-count-cost-20261123)

## 2026-11-23 · 普通表和有序分页共用已准备的筛选条件

受支持的空值、文本、文字长度和整数比较可以直接检查表中的值。普通表先按快照读行，再筛掉不符合条件的行。用多列主键分页时，共用同样的检查方式。通用表达式编译、参数化路径和复杂筛选下推仍待补齐。`P0-01`、`SQL-10` 和 `OPT-01` 保持部分实现。[测试](test-report.md#ordinary-stored-predicate-20261123) · [性能](performance-report-2026-10-30.md#ordinary-stored-predicate-cost-20261123)

## 2026-11-23 · 续读有序索引直到取够一页

受支持的筛选不足一页时，按实际读页开销继续读取索引。保留批次交界处相同物理键的行位置，核对后跳过已检查的条目。超预算或快照变化时回到表扫描。跨组顺序、通用游标和读页成本估计仍待补齐。`IDX-03` 和 `OPT-01` 保持部分实现。[测试](test-report.md#composite-primary-refill-20261123) · [性能](performance-report-2026-10-30.md#composite-primary-refill-cost-20261123)

## 2026-11-23 · 在有序分页中提前检查筛选条件

固定所有前导列时，可按整数末列顺序检查受支持的空值、文字长度和常量比较，再按 `LIMIT/OFFSET` 取一页。兼容测试覆盖同名自定义函数、可能报错的表达式、当前和旧快照。低命中率筛选和通用有序扫描仍有差距。`IDX-03` 和 `OPT-01` 保持部分实现。[测试](test-report.md#composite-primary-filtered-order-20261123) · [性能](performance-report-2026-10-30.md#composite-primary-filtered-order-cost-20261123)

## 2026-11-23 · 从复合主键区间两端读取一页

固定所有前导列时，支持的小页可从整数末列区间的一端读到所需的候选数，即使整个组超过之前的候选上限。读取完成后复核完整值、顺序和事务可见性。跨前导组排序、较大请求和通用多列排序规划仍开放。`IDX-03` 和 `OPT-01` 保持部分实现。[测试](test-report.md#composite-primary-prefix-20261123) · [性能](performance-report-2026-10-30.md#composite-primary-prefix-cost-20261123)

## 2026-11-23 · 复用复合主键整数末列的顺序

固定所有前导列时，符合条件的 `ORDER BY` 可以直接读取复合主键的整数末列顺序。当前索引和快照满足要求时，受支持的 `LIMIT/OFFSET` 可提前结束表行读取。旧快照或旧索引继续排序。跨组扫描、任意复合排序方向和更大的区间候选遍历仍开放。`IDX-03` 和 `OPT-01` 保持部分实现。[测试](test-report.md#composite-primary-order-20261123) · [性能](performance-report-2026-10-30.md#composite-primary-order-cost-20261123)

## 2026-11-23 · 表扫描复用已准备的比较条件

普通物理表支持在扫描前准备直接文本列的相等和不等比较，以及有符号整数列与常量的比较。覆盖内置参数类型、大小整数、实际 NULL、保存点和进程恢复。复杂表达式的执行整合、排序规则和字符类型的完整语义仍开放。`P0-01`、`SQL-10` 和 `TYPE-04` 保持部分实现。[测试](test-report.md#stored-literal-filter-20261123) · [性能](performance-report-2026-10-30.md#stored-literal-filter-cost-20261123)

## 2026-11-23 · 用前导等值键定位整数范围

普通表的复合主键可在已知所有前导列时定位整数末列的闭区间，支持普通及参数查询，并按成本选择索引或表扫描。已验证真实行数、事务快照、旧索引重建及强制退出后的恢复。跨组扫描、按复合索引顺序省略排序、范围修改和删除，以及分区约束仍开放。`IDX-03`、`IDX-15` 和 `OPT-01` 保持部分实现。[测试](test-report.md#composite-primary-range-20261123) · [性能](performance-report-2026-10-30.md#composite-primary-range-cost-20261123)

## 2026-11-23 · 减少复合主键等值定位的候选

普通表的新建和重建复合主键索引使用完整键的固定宽度摘要缩小候选范围，并逐列核对真实键。已验证旧格式读写、重建、精确的重复判断和进程退出后的恢复。完整多列排序、部分键与范围规划、同前缀写入的锁竞争和分区约束仍有差距。`IDX-03`、`IDX-15` 和 `OPT-01` 保持部分实现。[测试](test-report.md#composite-primary-fingerprint-20261123) · [性能](performance-report-2026-10-30.md#composite-primary-fingerprint-cost-20261123)

## 2026-11-23 · 按完整复合主键更新和删除

普通表的目标定位可在能使用当前索引的事务首次写入时核对完整等值键，支持普通和命名语句的参数。旧索引、旧快照和事务内已有写入沿用表扫描。并发的行锁和条件重查、保存点、外键动作及重启结果已验证。复合主键的范围扫描、带来源写入和完整锁模型仍有差距。`IDX-03`、`OPT-01` 和 `TXN-08` 保持部分实现。[测试](test-report.md#composite-primary-mutation-20261123) · [性能](performance-report-2026-10-30.md#composite-primary-mutation-cost-20261123)

## 2026-11-23 · 完整复合主键查询

普通表按完整复合主键做等值查询时，可以在当前快照上使用索引，核对候选的完整值和其他条件。已验证普通协议、命名语句参数、旧快照、旧索引及恢复。范围和部分键扫描、完整索引排序、成本模型和分区表仍有差距。`IDX-03` 和 `OPT-01` 保持部分实现。[测试](test-report.md#composite-primary-lookup-20261123) · [性能](performance-report-2026-10-30.md#composite-primary-lookup-cost-20261123)

## 2026-11-23 · 普通表复合主键

普通非分区表允许写入只共享物理索引键的不同复合主键，查重逐列核对。覆盖旧数据升级、两种协议、并发写入和恢复。重建后的索引可在写入时缩小查重范围。复合索引排序、查询规划及分区约束仍有差距。`IDX-03`、`IDX-15`、`TXN-08` 和 `CAT-10` 保持部分实现。[测试](test-report.md#composite-primary-keys-20261123) · [性能](performance-report-2026-10-30.md#composite-primary-keys-cost-20261123)

## 2026-11-23 · 单列长文本主键

普通非分区表的单列文本主键保留同前缀的多个行位置，并按完整值核对。写入时对相同完整键做事务级协调。旧索引读取会从表中补齐遗漏，重建后可从索引定位。分区主键、完整锁模型和索引持久化证明仍待补齐。`IDX-03`、`IDX-15`、`TXN-08` 和 `CAT-10` 保持部分实现。[测试](test-report.md#long-text-primary-keys-20261123) · [性能](performance-report-2026-10-30.md#long-text-primary-keys-cost-20261123)

## 2026-11-22 · B+ 树等值查找的读取范围

返回多个行位置的等值查找会跨过空叶页，并在遇到更大的键时停止。受测索引从读取 45 页降到 6 页。该轮发现长文本主键同前缀漏项，后续于 11 月 23 日修复。`IDX-03` 仍为部分实现。[测试](test-report.md#bounded-btree-equality-20261122) · [性能](performance-report-2026-10-30.md#bounded-btree-equality-cost-20261122)

## 2026-11-22 · 表内文字相等和约束检查

默认规则的物理行相等比较直接使用值的字节。批量建唯一索引、验证主键或外键时，适用的列按完整键比较。建唯一索引遇到旧数据有重复值时返回 `23505`。`SQL-10`、`SQL-11`、`TYPE-04`、`CAT-10` 和 `IDX-03` 保持部分实现。[测试与复现](test-report.md#stored-text-equality-20261122) · [性能](performance-report-2026-10-30.md#stored-text-equality-cost-20261122)

## 2026-11-22 · 用文本函数筛选行

普通单表查询支持在扫描前绑定受测文本函数和列。`substring` 的关键字写法使用系统函数，逗号写法按查询的函数查找顺序解析。两种协议共 92 条响应与 PostgreSQL 18.6 一致。新路径限于受支持的普通表查询，完整 SQL 执行管线和函数清单仍有差距。`P0-01`、`FUNC-01` 保持部分实现。[测试](test-report.md#ordinary-text-function-filter-20261122) · [性能](performance-report-2026-10-30.md#ordinary-text-function-filter-cost-20261122)

## 2026-11-22 · 文本相等比较

确定性内置规则下的文本相等和不等比较直接检查字节，减少按文本筛选时逐行创建区域设置的开销。明确指定的系统区域设置、大小写不敏感规则、文本大小比较和 `NULL` 行为继续走各自的原有路径。`SQL-10` 和 `TYPE-04` 保持部分实现。[测试](test-report.md#text-equality-deterministic-20261122) · [性能](performance-report-2026-10-30.md#text-equality-deterministic-cost-20261122)

## 2026-11-22 · 查询当前设置

`pg_settings` 原有三列由普通查询引擎处理。扩展协议从实际绑定读取列名和类型，普通表同名时继续按项目已有规则选择来源。受测的连接、表达式和排序已对齐 PostgreSQL，带 `GROUP BY` 的聚合、其余设置列和值清单仍有差距。`OPS-02`、`CAT-03`、`QRY-03` 与 `PROTO-02` 保持部分实现。[对照结果](test-report.md#pg-settings-expressions-20261122)

## 2026-11-22 · 含表、视图和序列的 schema 改名

`ALTER SCHEMA ... RENAME TO` 支持空 schema 及只含受支持表、视图、索引和序列的用户 schema。目录编号保留，数据文件、外键、普通视图、序列所有权和授权记录一起更新或恢复。受测的自增列继续沿用原来的序列。物化视图、自定义类型、例程和完整的权限模型仍有差距。`P0-03`、`P0-04`、`CAT-02`、`CAT-07`、`CAT-15` 与 `SQL-11` 保持部分实现。[表与视图测试](test-report.md#schema-rename-20261122) · [序列测试](test-report.md#schema-rename-sequences-20261122)

## 2026-11-22 · 表改名或迁移后保留普通视图

普通表改名或移动 schema 时，数据库沿已有目录依赖更新普通视图，并保留已绑定的来源和结果列。已覆盖同名表、别名冲突、事务恢复和旧库上的升级验证。缺少依赖记录的旧定义及更广的依赖类型仍有差距。`CAT-07`、`CAT-10` 与 `QRY-12` 保持部分实现。[验证范围](test-report.md#view-table-rename-20261122)

## 2026-11-22 · 新建视图固定其来源

普通视图新建或替换时保存已绑定来源的 schema。同名对象可在其他 schema 或临时表中存在，受测的直接查询和连接仍读取原先选中的来源。缺少依赖记录的旧定义仍有差距，`QRY-12`、`CAT-07` 和 `CAT-10` 保持部分实现。视图权限仍在 `SEC-06` 与 `SEC-10` 的范围内。[对照范围](test-report.md#view-source-identity-20261122)

## 2026-11-22 · 查询时连接普通视图

普通视图可作为受支持的连接输入。已验证普通和扩展协议，以及表改名和恢复后的查询。部分已有连接视图可直接供外层查询读取，省去临时表。完整的视图权限、连接树和结果来源描述仍有差距，`QRY-03`、`QRY-12`、`PROTO-03` 和 `PROTO-04` 保持部分实现。[验证范围](test-report.md#join-ordinary-views-20261122)

## 2026-11-22 · 基础表改列名后查询普通视图

受测的普通视图在改名后保留原来的输出列名、类型和查询结果，视图定义与表结构一起提交或恢复。随后补齐了受测按同名列连接的场景。源表解析、更老的无依赖记录格式和物化视图需另行覆盖，`CAT-07` 与 `CAT-10` 保持部分实现。 [早期范围](test-report.md#rename-dependent-views-20261122) · [星号与连接验证](test-report.md#rename-view-star-and-join-20261126)

## 2026-11-22 · 改列名时更新保存的表达式

普通表改列名时，所测的检查约束和生成列会继续用正确的列。双引号的大小写及表名限定由解析器识别。已核对事务回滚和强制重启。改表对更多对象的依赖更新及多项操作的原子性仍有差距，`CAT-10` 保持部分实现。[测试范围](test-report.md#rename-quoted-column-references-20261122)

## 2026-11-22 · 导入时检查域约束

文本和 CSV 导入在字段转换时检查标量域、继承的域约束和数组域。域表达式运行失败和表约束错误仍会撤销导入。旧表缺少域检查来源的情况及更多导入格式仍待补齐。`DML-06` 和 `PROTO-06` 保持部分实现。[测试范围](test-report.md#copy-domain-input-20261122)

## 2026-11-22 · 客户端导入跳过坏行

普通表的文本和 CSV 客户端导入支持错误策略、坏行上限与通知级别。域约束的检查时机、其他编码和二进制导入仍有差距。`DML-06` 和 `PROTO-06` 保持部分实现。[对照测试](test-report.md#copy-ignore-bad-rows-20261122)

## 2026-11-22 · 处理失败行的默认值顺序

文本和 CSV 导入按给出的列顺序处理默认值标记，覆盖所测的序列取号、整数转换、字符长度与错误后的回滚。更多类型的输入错误处理与二进制导入仍待补齐。`DML-06` 和 `PROTO-06` 保持部分实现。[对照测试](test-report.md#copy-default-evaluation-order-20261122)

## 2026-11-22 · 客户端导入身份列

`COPY FROM STDIN` 对普通表的两种身份列允许直接传值，也可由序列取号。二进制导入仍待补齐。`DML-06` 和 `PROTO-06` 保持部分实现。[对照测试](test-report.md#copy-identity-input-20261122)

## 2026-11-22 · COPY 导入默认值标记

客户端文本与 CSV 导入支持 `DEFAULT` 标记。写入按当前默认值求值，并保留原有的事务边界。更多默认值定义、其他编码与二进制仍有差距，`DML-06` 和 `PROTO-06` 保持部分实现。[对照测试](test-report.md#copy-default-marker-20261122)

## 2026-11-22 · CSV 导入

客户端可分段发送 UTF-8 CSV，所测的换行、转义、表头匹配和两种空值覆盖规则已支持。导入错误会撤销当前 COPY 的写入。更多编码、跳过坏行及二进制仍待补齐，`DML-06` 和 `PROTO-06` 保持部分实现。[验证范围](test-report.md#copy-csv-in-20261122)

## 2026-11-22 · CSV 导出

已有的表和查询来源可用 `COPY … TO STDOUT` 导出 CSV，列名行、自定义空值和强制加引号已接入。二进制和更多文件选项仍待补齐，`DML-06` 和 `PROTO-06` 保持部分实现。[验证范围](test-report.md#copy-csv-out-20261122)

## 2026-11-22 · 事务开始时等待目录保存

开始事务或首次访问实际表时，目录写入竞争进入锁等待。重试前释放本次取得的数据库锁，超出等待时间返回 `55P03`。目录缺失或持久化失败仍按文件错误处理。`CAT-07` 和 `TXN-07` 保持部分实现。[验证范围](test-report.md#begin-catalog-contention-20261122)

## 2026-11-22 · 导出查询结果

`COPY (查询) TO STDOUT` 接入读取查询的文本输出。有列权限的用户按实际选择和引用的列检查，客户端在行到达时接收文本。写入查询和更多 COPY 格式仍待实现，`DML-06` 和 `PROTO-06` 保持部分实现。[测试范围](test-report.md#copy-query-stdout-20261122)

## 2026-11-22 · 系统类型的编号查询

单个系统 `pg_type` 来源按常量 `oid` 等值查询时可先筛选目录记录，再转换所需行。已有目录快照和普通筛选表达式仍负责可见性和结果。多表条件、其他字段、类型转换和更广的系统关系继续分别处理。目录的持久索引和多版本记录仍待补齐，`CAT-02` 保持部分实现。[测试报告](test-report.md#pg-type-oid-source-20261122)

## 2026-11-22 · COPY 目标表和列绑定

客户端 `COPY` 在绑定表和列之前取得数据库访问权，读写共享同一份表结构。`pg_type` 导入和导出按实际搜索路径选表，已支持部分系统列导出。系统表导入、整表系统列、更多格式和细粒度锁仍待补齐。服务器文件复制对 `pg_type` 使用同样的选表规则。`SQL-05`、`DML-06` 和 `PROTO-06` 保持部分实现。[测试报告](test-report.md#copy-relation-selection-20261122)

## 2026-11-22 · `pg_type` 同名表查找

系统、持久及当前连接的临时 `pg_type` 按实际搜索顺序绑定。查询支持显式名称和同名 `WITH` 读取来源。普通 `INSERT`、`UPDATE`、`DELETE` 和 `MERGE` 以实际表为目标，选择系统目录时拒绝写入。当前验证未覆盖完整系统表的列和写入能力、所有模式的对象查找、`COPY` 与 DDL 命令以及完整的参数和结果描述。`SQL-05`、`CAT-02` 和 `CAT-13` 保持部分实现。[测试范围](test-report.md#pg-type-search-path-20261122)

## 2026-11-22 · 查看计划时合并重复统计读取

文本与 JSON 的普通过滤节点在单次估算内复用新旧格式列统计、表结构和行数，涵盖多值匹配与同列重复条件。真实估算公式继续按现有方式逐值计算。PostgreSQL 18.6 的扩展统计定义在创建后可查，统计数据在 `ANALYZE` 后产生。本项目的旧扩展统计定义文件缺少持久编号、模式与所有者，仍需补齐相应的目录及多列估算。相关 `OPT-04`、`OPT-05` 和 `OPT-16` 保持部分实现。[测试报告](test-report.md#explain-filter-statistics-20261122) · [PostgreSQL 扩展统计定义](https://www.postgresql.org/docs/18/catalog-pg-statistic-ext.html)

## 2026-11-22 · 开始事务时合并目录文件检查

已加载的目录在事务开始时用一轮文件检查决定是否写入，以及能否接受其他实例保存的新版本。本地尚未保存的改动与其他实例的新版本相冲突时，保存会失败。目录服务换用新对象时保留此前交给读者的版本。范围限于现有目录文件的版本和写入检查。目录仍依赖独立文件及已有恢复机制，`CAT-01`、`CAT-07` 保持部分实现。[测试报告](test-report.md#catalog-publication-one-scan-20261122)

## 2026-11-22 · 连接设置查询的并发和耗时

确认由 `pg_catalog` 内置函数接收的单独设置查询可绕过用于访问表数据的锁和目录查找。扩展协议保留事务快照、同步和失败时的设置回滚。覆盖绑定的 `text` 和 `boolean`。其他表达式、同名用户函数、通用的延迟事务编号和完整参数推断仍有独立的实现范围。`OPT-15`、`TXN-05` 和 `OPS-02` 保持部分实现。[功能与并发验证](test-report.md#session-setting-path-20261122)

## 2026-11-22 · `current_setting` 和 `set_config`

两种标量函数接入工作内存和三项超时，可读取当前值、恢复默认值或按事务修改。预编译协议能推断直接参数的文本和布尔类型，准备和查看结果类型时不执行设置。支持的范围已核对严格的 `NULL` 参数、保留的行级执行需求以及事务失败后的恢复。其他参数、参数级授权和完整函数目录仍有差距。`FUNC-01`、`FUNC-04`、`OPS-02` 和 `TXN-05` 保持部分实现。[测试范围](test-report.md#session-setting-functions-20261122)

## 2026-11-22 · 事务中的超时设置和配置重载

三种会话超时支持 `SET LOCAL`、事务回滚、保存点、启动默认值和配置重载。实际表锁等待使用恢复后的值。`SHOW` 返回相应时间单位，`deadlock_timeout` 支持管理员权限检查。更广的参数授权、完整 `pg_settings`、跨进程等待图和长 I/O 中断仍有差距。`OPS-02`、`TXN-05`、`TXN-07` 和 `PROTO-07` 保持部分实现。[验证范围](test-report.md#transactional-timeouts-20261122)

## 2026-11-22 · 表锁与页锁的转换

升级表锁或页锁时保留原锁，保存点可以恢复原模式。同一进程内可检测两个共享持有者同时升级造成的死锁。单表 `LOCK TABLE` 支持 `ACCESS SHARE`、`ACCESS EXCLUSIVE`、省略模式和 `NOWAIT`。其余表锁模式和跨进程等待图仍有差距。`TXN-05`、`TXN-07` 和 `TXN-08` 保持部分实现。[验证范围](test-report.md#table-page-lock-upgrade-20261122)

## 2026-11-22 · 共享行锁升级保留原锁

普通表和受支持的分区表在失败的排他行锁升级后保留原共享锁。保存点能恢复原行锁模式。同一进程内的双升级竞争可识别死锁，Linux 进程间的行锁转换保留原锁。跨进程等待图、额外行锁强度和部分错误回复格式仍有差距。`TXN-05`、`TXN-07` 和 `TXN-08` 保持部分实现。[行锁测试](test-report.md#row-lock-upgrade-20261122) · [后续表锁和页锁修复](test-report.md#table-page-lock-upgrade-20261122)

## 2026-11-22 · 分区共享行锁和锁定范围

符合条件的单表 `FOR SHARE` 查询按实际分区加锁，与同一行的更新和删除互斥。限定查询行数时，`FOR SHARE` 和 `FOR UPDATE` 在取得所需的记录后停止加锁。部分行锁错误响应缺少列描述。`CAT-11`、`TXN-05` 和 `TXN-08` 保持部分实现。[验证范围](test-report.md#partition-share-20261122) · [后续锁升级修复](test-report.md#row-lock-upgrade-20261122)

## 2026-11-22 · 分区表单表 UPDATE

符合条件的现有范围、列表和哈希分区支持单表更新、行移动、普通 `RETURNING`、事务回滚和保存点。所测排他行锁按实际分区识别记录。独立叶关系、分区索引、带来源的更新、部分行锁和更广的恢复语义仍有差距。`CAT-11`、`DML-01`、`TXN-05` 和 `WAL-05` 保持部分实现。[验证范围](test-report.md#partition-update-20261122)

## 2026-11-22 · 分区表单表 DELETE

已有范围、列表和哈希布局的部分持久表支持单表删除和普通 `RETURNING`。删除、保存点和恢复保留真实叶分区身份。独立叶关系、分区索引、`DELETE USING` 和完整恢复模型仍有差距。`CAT-11`、`DML-01`、`TXN-05` 和 `WAL-05` 保持部分实现。[验证范围](test-report.md#partition-delete-20261122)

## 2026-11-22 · 复用普通分区扫描的表结构

读取同一次查询的多个分区时，普通扫描使用已经加锁的表结构和数据目录。扫描仍核对实际叶文件。外部表空间、文件替换、旧整数数据和事务检查通过。`QRY-01`、`CAT-11` 和 `STO-02` 保持部分实现。[验证范围](test-report.md#partition-scan-reuse-20261122)

## 2026-11-22 · 按整数范围跳过无关分区

单个有符号整数列的范围分区支持直接比较及符合条件的 `AND`、`OR` 和空值条件。默认分区和有旧编码的数据使用保守的读取范围。独立叶关系、多列或表达式分区键的通用裁剪、并行查询和扩展协议仍有差距。`QRY-01`、`CAT-11` 和 `STO-02` 保持部分实现。[验证范围](test-report.md#integer-range-pruning-20261122)

## 2026-11-22 · 分区分页按需读取长值

符合条件的分区分页保留同一行的原始数据和空值标记，在跳过 `OFFSET` 后展开当前页的长值。低内存排序的临时文件保存这些信息。独立叶关系、通用分区裁剪、并行查询和完整的扩展协议仍有差距。`QRY-01`、`CAT-11` 和 `STO-02` 保持部分实现。[验证范围](test-report.md#partition-offset-output-20261122)

## 2026-11-22 · 分区排序减少读取非排序字段

符合条件的有限分区排序按页读取数据，在内存中先比较定长排序列，再为候选读取其余字段。低内存时可以把候选写入临时文件，继续输出准确的分页结果。复杂排序、分区裁剪和独立分区关系仍有缺口。`QRY-01`、`CAT-11` 和 `STO-02` 保持部分实现。[验证范围](test-report.md#partition-order-input-20261122)

## 2026-11-22 · 分区查询按需读取

符合条件的无序 `LIMIT` 查询可逐页从父表管理的实际分区取行，满足 `OFFSET` 和 `LIMIT` 后停止。测试核对了物理读取范围、事务可见性和相关客户端报文。独立叶关系、通用分区裁剪、分区行锁和并行扫描仍待补齐。`CAT-11`、`QRY-01` 和 `STO-02` 保持部分实现。[验证范围](test-report.md#partition-limit-prefix-20261122)

## 2026-11-22 · 分区表的普通列查询

受测的单表 `OR`、单条件查询、隐藏列排序和分页按实际分区记录处理，避免将不同分区的同位置记录合并。独立子关系身份、全套裁剪规则、分区行锁和并行扫描仍待补齐。`CAT-11`、`QRY-01` 和 `STO-02` 保持部分实现。[验证范围](test-report.md#plain-partition-or-20261122)

## 2026-11-22 · 分区表的事务插入

已有范围、列表和哈希分区的持久表可在受测的 SQL 事务中写入、提交、回滚以及回滚到保存点。事务使用分区内的页和槽定位每一行，并区分不同分区恰好使用相同位置的情况。创建独立子表、分区行索引、文件身份、其他写入操作和实际断电仍待补齐。`CAT-11`、`STO-02` 和 `WAL-05` 保持部分实现。[验证范围](test-report.md#transactional-partition-insert-20261122)

## 2026-11-22 · 分区表清空和恢复

默认位置的持久分区表可以按父表保存恢复文件。清空时释放当前布局中各叶分区的旧缓存，日志仍由父表标识各分区及整表清空边界。独立叶关系身份和分区名称重用仍有缺口。`CAT-11`、`STO-02`、`WAL-05` 和 `WAL-08` 保持部分实现。[验证范围](test-report.md#truncate-partition-undo-20261122)

## 2026-11-22 · 多表清空共同提交和恢复

一条独立的清空语句可以为多张符合条件的表共享回滚记录及一次统计文件更新。启动恢复未提交的清空时，先核对全部表的旧文件，再恢复整组。`STO-02`、`WAL-05` 和 `WAL-08` 仍为部分实现。显式事务内的局部撤销、独立的物理存储代和实际断电验证仍待完成。[测试报告](test-report.md#truncate-multi-table-undo-20261122)

## 2026-11-22 · 单表清空的回滚范围

单独清空符合条件的一张普通表时，只保存该表的文件和恢复需要的共享统计。启动先核对日志和回滚文件，再继续恢复表。修复了日志同步边界上的错误，确保新记录即便紧接在已同步记录之后，也要写入磁盘。`STO-02`、`WAL-05` 和 `WAL-08` 保持部分实现。独立物理存储代、复杂清空的按表撤销和完整断电验证仍待完成。[测试报告](test-report.md#truncate-table-undo-20261122)

## 2026-11-21 · 清空表按事务结果重做

这一轮开始为单独执行的清空表记录事务号，启动可依据提交结果和指定的恢复时间点选择重做。受测版本依靠全库备份恢复提交前的旧文件。`STO-02`、`WAL-05` 和 `WAL-08` 为部分实现。[测试报告](test-report.md#transactional-truncate-wal-20261121)

## 2026-11-21 · 备份发布和启动恢复

临时备份在复制前写入未完成标记，启动恢复会跳过这一目录。文件校验和同步共用打开的文件，子目录先于父目录同步。进程中断后旧备份仍可恢复，同步失败也会保留旧备份。`WAL-07` 和 `WAL-08` 仍为部分实现。清空表的事务回滚仍使用全库备份，按独立编号保存表旧文件的方案还有日志重放和事务边界需要解决。[测试报告](test-report.md#backup-manifest-sync-20261121) · [与 PostgreSQL 的实现对比](postgresql-comparison.md#2026-11-21--清空表时保存回滚数据的成本)

## 2026-11-21 · 表和索引文件的归属检查

`STO-02` 仍为部分实现。直接 `DROP TABLE` 核对可能的文件所有者，在默认及共享外部表空间保留名称相近的邻表及其索引。46 项正常操作与 PostgreSQL 18.6 一致，另通过提交后和回滚后重启检查。两张表已经声明同一文件时拒绝删除。[删表测试](test-report.md#drop-table-file-ownership-20261121)

直接重命名、旧名重用和未提交建表的撤销共用这项归属检查。默认及外部表空间的 64 项重命名和重用对照与 PostgreSQL 18.6 一致。[重命名测试](test-report.md#rename-table-file-ownership-20261121)

独立建索引、删索引及 `REINDEX TABLE` 会在文件有其他归属时拒绝写入。对同一物理路径的 7 次保护性拒绝仍与 PostgreSQL 的允许行为有差异，其余 125 个步骤已对照一致。[索引测试](test-report.md#index-file-ownership-20261121)

清空表前也核对文件的归属，改列名会同时检查索引原文件和目标位置。113 步对照有 107 步一致，其余六步来自两次拒绝改写同一路径及后续新列名检查。按独立编号定位存储和改名过程中的完整断电验证仍待完成。[清空表和改列名测试](test-report.md#truncate-column-ownership-20261121) · [存储布局差距](issue-sto-02-relation-storage-namespace.md)

清空表后直接生成一次空索引。普通表、外部表空间和 `UNLOGGED` 的提交、回滚和重启共 92 步与 PostgreSQL 18.6 对照一致，也验证了五处索引文件切换中断后的恢复。[单次索引重建测试](test-report.md#truncate-single-index-rebuild-20261121)

## 历史汇总（2026-11-20）

原始 273 项要求中，22 项完成、167 项部分实现、69 项待验证、15 项暂缓。启动恢复会撤销受测显式事务中未提交的普通建表，包括在同一事务中后接改表或建索引的情况。外部表空间暂时不可用时保留建表恢复记录，原目录恢复后可继续清理。断电仍需验证。时间点恢复已通过两次分叉的用例，完整的时间线历史管理仍有缺口。[逐项状态](gap-progress.json) · [建表恢复验证](test-report.md#ordinary-create-durable-undo-20261120) · [外部表空间验证](test-report.md#external-create-recovery-20261120) · [时间点恢复验证](test-report.md#pitr-stage-archive-20261120)

受测单表查询的四种字符串函数可处理完整参数，包括拼接和转义引号。与 PostgreSQL 18.6 的 93 项对照都通过，表达式总项仍为部分实现。[函数参数验证](test-report.md#scalar-string-arguments-20261120)

普通父表的查询会读取各层子表，统一执行筛选、汇总、排序和分页。受测的连接、派生表和相关子查询也使用这套扫描，并按每处表引用处理 `ONLY`。继承查询条目仍为部分实现，分区、视图组合及部分结果列的来源描述仍需补齐。[单表查询验证](test-report.md#inherited-table-source-20261120) · [连接和子查询验证](test-report.md#nested-inherited-tables-20261120)

建表恢复文件清理中断后，启动可以从固定位置继续清理。首次创建恢复记录时可能留下的暂存目录仍需单独处理。[清理测试](test-report.md#create-undo-cleanup-20261120)

PostgreSQL 18.6 的行为和性能对照见差距评估，各轮证据适用于报告中列明的版本、数据和场景。[当前差距评估](postgresql-comparison.md)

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

[R147日历间隔顺序](issue-review-r147-interval-calendar-order.md)完成有限修复：
日期先按月份调整并截断到月底，再加天，最后处理微秒与跨日；修正月底、闰年、
混合正负间隔及DML中的错值。PG943全过，旧各507/原生890失败与首版11失败保留。
类型依赖先独立提交f59a1098；当前同一Source625帧的Root48完整入口全部通过，
本项核对后复用该证据，不冒再次运行或重编Main。新accepted-base clean4native+
6wire=10全过，原生2043/协议943及类型552全0。clean为fresh1Evaluator O2+
57个核对全头/flags/CPP/原58receipt及前后字节的R148生产donor，server无stubs。
已接受570MD、905native+544Python+3Main=1452；工作区573MD、910+549+3=1462。
原十个未接受入口及R146等用户暂缓不混入；无新1452全注册/TLS/整库sanitizer证明。
完整civil/DST/其它时间算术仍开放，原273的22/166/70/15不变，不push、Actions禁用。

[R148日期算术结果类型](issue-review-r148-temporal-arithmetic-result-types.md)完成有限修复：
共享的已声明运算签名统一DATE/时间戳与INTERVAL、差值及int4天数的结果类型，
不再继承操作数OID或在NULL/零行时猜值。PG552全过，两旧版各259断言失败、
旧147原生70失败均保留；最终147/552、Root48完整入口与独立clean14通过。
共享头改变后双方均58 fresh生产O2/repeat0，三真实Main本轮fresh O0/O2/O0，
新链接57当前O2库、不用stubs并隔离实际执行。相同对象SHA不改写fresh编译事实。
仅本项类型修复独立提交；R147日历字段顺序候选和两夹具/注册不混入本项。
已接受569MD、904native+543Python+3Main=1450；工作区572MD、910+549+3=1462，
仍含原十个及R147两个未接受入口。无新1450全注册/TLS/整库sanitizer证明。
R146/R137/R140及其它用户暂缓保持；原273的22/166/70/15不变，不push、Actions禁用。

[R145搜索路径参数语义](issue-review-r145-search-path-value-identity.md)完成有限修复：
SQL SET按raw AST的独立参数逐项list-quote，不再把Sconst当已格式化列表；
保留逗号、大小写、单双引号、空名字与关键字语义。FROM CURRENT走真实
persistent/LOCAL赋值栈，避免把LOCAL可见值错误当无操作。PG3573全过，
原版各1098断言失败；初稿各4个事务断言失败，均保留原日志。最终Root/clean3573、
Root18完整入口/clean10及独立复核通过，native254和真实session320全过。
共享头改动后首轮Root/clean均fresh58 O2；最后Main修正再正常1Main O2/repeat0，
核对57库未变，fresh三Main TU O0/O2/O0后新链接当前57 O2库、隔离实际运行。
新clean为fresh Main O2+57逐一核对头/flags/CPP/原receipt/字节的生产donor，无stubs。
已接受567MD、903native+542Python+3Main=1448；工作区570MD、908+547+3=1458。
R144/R140/R137与其它用户暂缓保持未修复，原273的22/166/70/15不变；
无新1448全注册/TLS/整库sanitizer证明，不push，Actions禁用。

[R142 quoted SET参数名](issue-review-r142-quoted-set-parameter.md)完成有限修复：
完整单token双引号名称按GUC大小写无关规则解码，LOCAL搜索路径按规范名判断，
原始@变量分支仍用原语法，quoted @目标不改已有变量。PG530全过，原旧版各544/322
失败，初稿136项SHOW metadata失败/14与clean5终态1保留；SHOW先由R143独立提交，
仅含该修复的干净版本仍544/216失败。最终Root/clean544均0，15完整入口/clean6/
独立核对全0。最新Main/头未变，核对后复用R143两fresh前端对象、新编session298
O0，再链接当前57匹配O2库并隔离运行；不冒全3本轮fresh或生产重编。
R140/R137及其它用户暂缓项保留；R144/R145普通开放不关闭，原273的22/166/70/15
不变，无新1446全量/TLS/整库sanitizer证明。不push，Actions禁用。

[R143 普通SHOW协议结果](issue-review-r143-show-guc-protocol-results.md)完成有限修复：
application_name/client_encoding/search_path/lc_monetary固定text描述不再误报NoData；
结构化单行与显式非NULL位保留空串、字面量NULL及路径中的换行/UTF8，不从stdout猜行。
PG150全过，冻结Root/已接受干净旧版各150/111失败；最终Root14完整入口、clean5
与独立核对均0。正常2CPP O2/repeat0，三fresh真实Main TU/当前57库新链接/隔离运行，
session原290控制；未运行R142待定8或R140待定21扩展。检查器跨行标签/转义错误的
首次1保留，独立v2按完整150控制核对0，未改产品/夹具。R142仍为独立待定候选，
R144应用名规范化、R145路径Sconst列表语义另记普通开放及方法，不冒已修复。
原273的22/166/70/15不变，无新1445全量/TLS/整库sanitizer证明；不push，Actions禁用。

[R141 SET参数身份与分隔符](issue-review-r141-set-parameter-identity.md)完成有限修复：
普通值不再误入compatibility_mode分支，相似/带点名称不改模式，TO值内等号不作分隔符；
独立Extended模式设置不再把未执行的规划事务误当BEGIN，真实事务限制保留。
PG普通参数160全过；冻结旧版各389/235失败。初稿81失败、第二稿21失败及各自
Root13/clean4/独立终态1保留，未删断言；最终389、13完整入口、clean4与独立核对均0。
最终仅Network重编O2/repeat0；三个v2fresh真实Main TU经源/头/依赖核对后新链接当前
57库并隔离执行，session为已接受夹具290，不冒最终fresh或重跑R140待定311。
R140/R137继续用户暂缓、候选不混入；原273的22/166/70/15不变，无新1444全量/
TLS/整库sanitizer证明。不push，Actions禁用。

[R140 TimeZone设置语法](issue-review-r140-timezone-set-grammar.md)按用户“skip it”暂缓。
候选实现、4090原生/6403协议夹具及注册保留，但未提交、未验收，不计已修复。
跳过前专项、Root43和clean7完整入口实际全0；独立终态验收未运行，不补作通过。
本次只提交暂缓记录，已接受902native+538Python+3Main=1443不变；工作区另有
未接受候选。R137及其它暂缓项不重开，原273的22/166/70/15不变，不push、Actions禁用。

[R139 TimeZone默认恢复](issue-review-r139-timezone-default.md)完成有限修复：
DEFAULT和专用TIME ZONE LOCAL复用默认值解析，RESET恢复名称及真实offset，
通用TO LOCAL与带引号关键字仍22023。PG280全过，旧Root/干净旧版各280/48失败；
旧Main五观察确认非UTC默认被清成0，原生扩大到290次命令且原17控制保留。
正常1Main/repeat0、三fresh真实Main TU/当前57库新链接/隔离执行、最终12native+
16wire+3Main=31完整入口与clean5均0，独立核对0，原224协议全过。
R140另有22条实际语法观察：合法紧贴等号仍被拒，缺分隔符/专用等号误接受；
新增DEFAULT还放行两条非法语法，明确保留未修复，不冒完整语法/GUC完成。
R137仍用户暂缓；无新1443全量/TLS/整库sanitizer证明，原273的22/166/70/15不变。
不push，Actions禁用。

[R138 SESSION TimeZone](issue-review-r138-session-timezone.md)已有限修复：
显式SESSION仅在时区路由复用既有值解析，其余SET分派不改。PG224全过，
冻结旧Root/干净旧版各224完整/56失败；原112断言保留并增加112个SESSION控制。
正常1Main/repeat0、三个fresh真实Main TU及当前57库新链接/隔离执行通过；
最终12native+15wire+3Main=30完整入口全0、clean4全0，独立核对0。
首次三Main因wrapper日志路径错误未运行、整批1的记录保留，不冒产品失败或通过。
R137仍用户暂缓/未接受；DEFAULT另有13条观察与方法记录、仍普通未修复。
无新1442全量/TLS/整库sanitizer证明，原273的22/166/70/15不变，不push，Actions禁用。

[R137 外键完整父值核对](issue-review-r137-foreign-key-full-value.md)按用户“skip it”暂缓：
候选实现、测试及原始失败保留，未提交、未验收，不计已修复。初稿57/208及clean7
通过不足以验收；扩展后PG364全过，旧版364/96失败，初稿364/48失败、native89/4失败，
暴露合法网络类型被误拒绝。修订版仅正常1TM/repeat0构建通过，未运行其最终门禁。
旧Root45保留44通过/1末尾DROP断言134、终态1；不改R51断言、不重试覆盖。
候选代码/两测试/注册不进入接受版本；只记录暂缓。通用长文本/复合PK写入及
其它普通问题仍未完成，原273的22/166/70/15不变，不push，Actions禁用。

后续[R136 标量微秒持久化](issue-review-r136-temporal-microsecond-storage.md)已有限修复：
新SQL标量TIME/TIMESTAMP/TIMESTAMPTZ采用显式schema-D微秒codec，旧9/A/B/C与native
工厂保持秒；同类型ALTER重写，索引/排序/NULL/epoch0/时区与实际冷重启纳入验证。
PG412全过、冻结旧408/281失败；新916 codec、92布局（同夹具补齐前四处截断失败）、
408协议与4真实CLI全过。两份fresh58 O2后各补两次私有TM/repeat0，干净6入口0；
最终28native+28Python+3本轮新ABI后fresh、核对未变TU再链接当前57库的Main=59
完整入口全0、独立核对0。未跑新1442全量，旧1436的两失败/1TLSskip保留；
原273仍22/166/70/15，不扩大为TIMETZ/数组precision/全部civil范围或安全专项完成。
不push，Actions禁用。

后续[R135 RETURNING时区呈现](issue-review-r135-timestamptz-returning-timezone.md)已有限修复：
PG最终134全过，冻结旧Root/干净旧版各134中73失败，当前134及原微秒266全过。
只在每条语句的协议结果中按OID1184/日期/会话时区呈现，不改DmlResult或heap，
同一Simple Query批次后续SET不能重画先前结果。正常1/repeat0，干净两O2 CPP+
56生产donor含Main的真实server两入口0；最终18native+24Python（23协议/1CLI）+
3核对R132未变TU后新链接当前库并执行的Main=45完整入口全0，独立0，不冒fresh TU。
新1438未全量，旧1436两失败/1TLSskip保留。新表三标量微秒INSERT/UPDATE22023
已另记为普通未修复，不由呈现修复关闭；原273仍22/166/70/15，不push、Actions禁用。

后续[R134 原生回调签名归属](issue-review-r134-core-native-callback-ownership.md)已有限修复：
干净旧实现1320控制/922失败，同一夹具修正后1320全过；只给实际ABS/LENGTH/UPPER/
LOWER builtin callback声明所有权，opaque替换保留原始参数和caller结果提示。
实际PG原132协议全过，干净一CPP+56匹配库的4完整入口0；Root正常1/repeat0，
22native+12wire+3核对R132未变测试TU后新链接当前库并执行的Main=37完整入口全0，
独立核对0。不是fresh Main TU或新1437全量；旧1436的两真实失败/1TLSskip保留。
原273仍22/166/70/15；通用其他callback和微秒heap仍普通开放，不push、Actions禁用。

2026-10-17[干净ecf632e9完整注册回归](issue-full-registered-ecf632e9.md)已结束：
1436个入口各一次、有序唯一、无漏跑/重复；1433实际通过、2失败、1 TLS环境skip。
标准runner/summary/driver及独立终态检查器均实际1；输入与产物独立核对0，不冒全绿。
全部58生产TU fresh O2/repeat0、3真实Main fresh测试TU/新链接57匹配库/无stubs并实际
隔离执行通过。两失败为background_worker的55P03异常和stored_function_engine_owner
末尾DROP断言，分别按原后台专项/R51范围只登记，不删除断言或猜同根因。
R129/R130原完整失败入口本轮通过，R129/R131/R132/R133新增协议入口也全过；
不由此关闭旧R51、普通其余缺口或原273。原状态22/166/70/15保持；下方各轮
“未全量”等保留当时历史，以本节新终态为准。不push，Actions仍禁用。

后续[R133 timestamp binary微秒](issue-review-r133-timestamp-binary-microseconds.md)修复合法
1114/1184非整秒被22P03拒绝：PG266全过、冻结旧版266/204失败，整数解码及负epoch
向下拆分保留精确微秒与R131 UTC标记。正常1/repeat0、核心266和12native+16wire+
3核对R132未变TU后新链接当前库并执行的真实Main=31完整入口全0，独立核对0。
不冒fresh Main、整秒heap升级或完整时间输入域/错误阶段完成；新1436尚未全量。

后续[R132 SET TimeZone TO](issue-review-r132-timezone-set-to.md)已修复旧Main把TO当值：
PG112全过、冻结旧版112/44失败。只消费通用SET的独立TO，不改引号内数据或专用
TIME ZONE值。正常1/repeat0、三个真实Main fresh TU编译/新链接/隔离运行，以及
12native+15wire+3Main=30完整入口均0，独立核对0；旧R124对象此次未复用。
新1435未全量；LOCAL/SESSION/DEFAULT及完整GUC事务/严格语法仍普通开放。

后续[R131 TIMESTAMPTZ binary时区](issue-review-r131-timestamptz-binary-timezone.md)已修复UTC
时刻被再次按会话本地解释：实际PG158全过、干净旧版和冻结Root各158/45失败。
仅在有限1184中间文本明确+00，1114与infinity/NULL不变；正常1/repeat0及12native+
14wire+3核对后新链接当前库并执行的真实Main=29完整入口全0，独立核对0。
新1434未全量；合法SET TimeZone TO拒绝另列普通R132继续，不冒本项已修。

后续[R130 原生函数结果声明](issue-review-r130-native-result-hint-precedence.md)已修复：干净旧库
实际705/1/smallint、168矩阵53失败，当前168全过；PG56参考全过。显式声明不被
UNKNOWN覆盖，真实callee优先，同名原生替换保留自身所有权。正常2/repeat0及
20native+12wire+3核对后新链接当前库并执行的真实Main=35完整入口全0，独立复核0。
F8F-03本项有限修复，旧完整三失败不改写；新1433未全量，R51仍暂缓。

后续[R129 原生数组投影声明](issue-review-r129-native-array-projection-types.md)修复四处类型提示
丢失isArray，并校正旧TEXT夹具；最终typed夹具在干净旧库实际134，PG/干净旧程序
51协议均全过，证明SQL契约与原生API缺陷须分开。正常1/repeat0及14native+
9wire+3核对后新链接当前库并执行的真实Main=26完整入口全0，独立复核0，不冒Main
TU重编或新1432全量。原8f完整三失败保留，F8F-03继续处理，R51不重开。

2026-10-17[干净8f0465fc完整注册回归](issue-full-registered-8f0465fc.md)已结束，实际退出1：
1431入口各一次、按预期顺序无漏跑/重复，1427实际通过、3失败、1 TLS环境skip。
全58 fresh O2/重复0、三真实Main fresh编译执行及输入/产物终态核对完成；
不把环境skip或运行完整当作通过。三项失败及修改方法已登记，普通数组投影
夹具与pg_typeof声明问题分别处理/提交，DROP DATABASE路径按原R51暂缓。
原273状态/勾选不提升，不push，Actions仍禁用；下方各轮保留其历史范围。

TIME真实1083的微秒/24时binary Bind接收及错误状态见[R128](issue-review-r128-time-binary-parameter.md)。
158及有限55完整入口全0；只修实际接收codec，不等于TIME[]/其他时态receiver或
旧4字节整秒heap迁移。原273统计/勾选不提升，普通剩余不改为用户暂缓。

直接TIME高precision的有效6、归一化与Q/P一次通知见[R127](issue-review-r127-time-excess-precision.md)。
252/276及有限54入口全0，原122核心行为匹配；PG内部诊断来源不冒充同一实现。
DDL/其他表达式、消息GUC、完整转换资格和旧heap仍普通开放，原273统计/勾选不提升。

TIME关键字精度的解析阶段与合法整数token修复见[R126](issue-review-r126-time-precision-grammar.md)。
严格549/326及有限52入口全0；原122现120匹配、仅TIME(7)两条warning/typmod差异。
具名modifier语义、其他类型grammar/精度及旧heap仍普通开放，原273统计/勾选不提升。

合法TIME(0–6)的基本输入precision转换与真实表达式声明见[R125](issue-review-r125-time-precision-value.md)。
339/830及有限50入口已验收，原97全匹配、原122剩12个声明边界/通知差异；
不等于完整TIME grammar、CAST资格、分析阶段、所有表达式typmod或旧heap升级。

TIME/TIMETZ/TIMESTAMP/TIMESTAMPTZ及数组列的合法precision丢失见
[R123](issue-review-r123-temporal-column-precision.md)，只修schema、目录和真实列投影元数据；
CAST值/AST声明、precision语法/warning和旧秒heap仍普通待修，原273不提升。

普通/TEMP表的NULL::timetz投影被误判列名见[R124](issue-review-r124-timetz-postfix-projection.md)。
独立补齐既有转换路由，实际PG96/旧24失败及有限验收见记录；不等同完整TIMETZ
输入/codec、TIME显式精度或原273完成，明确暂缓项不恢复。

TIME默认基本clock文本及text Bind的非法接受/未舍入透传见[R121](issue-review-r121-time-input-normalization.md)。
有限43入口、原32对照已过；显式精度21差异及完整语法、cast eligibility、
heap/binary Bind等仍普通待做，不能把本项等同所有TIME语义或原273全部完成。

时间戳小数秒被编码成固定错误epoch的修复见[R119](issue-review-r119-timestamp-binary-result.md)。
真实类型/时区、微秒及数组按实际PG验证，上游跨日问题另由R120独立提交；
不将binary sender等同完整输入/typmod/heap/BC/大年份，原273勾选及暂缓范围不变。

闰年日期逆换算的非法月份及时间戳跨日失败见[R120](issue-review-r120-date-cycle-inverse.md)。
共享DateType.h只修现有民用日期域的数学逆转换，不升级BC/大年份/heap格式，
不提升原273勾选；R119输出发送器保持单独版本管理，明确暂缓项不恢复。

TIME标量及数组的真实微秒/24时binary发送修复见[R117](issue-review-r117-time-binary-result.md)。
它不升级旧heap、不完成输入/文本/所有时态语义；原273勾选和统计不变，
未完能力仍普通待做，明确暂缓的模块不恢复。

时态视图的内部物化列误用VARCHAR布局见[R118](issue-review-r118-temporal-view-materialization.md)。
只用真实既有工厂修正临时结果描述，验证以记录的冻结有限终态为准，不迁移表行，
不宣称通用view rewrite、时态精度、原273项或用户暂缓模块已完成。

R114观察到的非物化TEMP VIEW完成tag错误后续按[R116](issue-review-r116-view-command-tags.md)
单独修复；实际54参考与有限门禁不等于所有视图、物化/CTAS或原273项完成。
其他目录/视图与TIME精度缺陷仍按普通未完记录，不恢复用户暂缓模块。

[R113](issue-review-r113-interval-binary-result.md)修复INTERVAL/数组的真实二进制结果，
与已独立提交的逻辑长度/字符修饰符分开记录；其余codec、目录/视图及原273项
仍开放，不把普通未完问题改记为用户暂缓或总账完成。

逻辑字段长度与旧目录升级见[R114](issue-review-r114-physical-attribute-length.md)，
仅更正元数据；检测新增的目录SQL、NULL视图、来源和命令tag缺陷按表保留。
原273项勾选不变，不把这些普通待修复项改成用户暂缓。

物理星号投影的字符标量别名/typmod问题见[R115](issue-review-r115-scalar-alias-projection-metadata.md)，
逻辑长度R114另项验收。原273项勾选和统计不变，局部协议修复不代表全量完成。

数组二进制结果的独立修复与尚缺标量 codec 等边界见
[R110](issue-review-r110-array-binary-result.md)。它处理真实内置数组封套，不是
全数组 I/O、完整 record/domain 支持或原273项完成；R109 候选仍跳过不提交。

具名 BPCHAR/BIT 数组输入的独立修复见
[R112](issue-review-r112-unconstrained-named-array-input.md)，参考57零失败、旧44失败；
真实无 typmod 声明和关键字默认长度分开处理。原273项状态与勾选不提升，
不把本项验收扩为通用数组、二进制能力或所有问题完成。

后续[R109 ARRAY_POSITIONS](issue-review-r109-array-positions.md)补全部匹配
下标而非只返回首个；实际参考248/旧160失败、旧原生388/290保留，最终本项
388/248及66完整邻接门禁以记录为准。R110数组binary输出和R111纯ARRAY
构造器规划实际缺口另已记录，均未修复/非用户暂缓；原273状态/勾选不变。

后续[R108数组查找](issue-review-r108-array-position-typed-equality.md)处理真实
元素相等、多态输入与用户重载/数组参数元数据；参考258零失败、旧258/158失败，
354原生/258协议及完整邻接入口的验收以该记录为准。ARRAY_POSITIONS后续另列
R109；通用多态和原TYPE-16/FUNC-01仍未完成，原273状态/勾选不变，R106不恢复。

后续[R107长度函数签名](issue-review-r107-string-length-signatures.md)记录四名
11条声明及字符/字节/位区别、空结果/Parse阶段检查、同名用户函数与原生回调
所有权的有限修复与验收。其607/654专项不能关闭SQL-09/FUNC-01或整个原273；
首两版失败保留，R106按用户要求另行暂缓，不改原15项deferred账目。

后续[R104 网络值转换](issue-review-r104-network-value-conversions.md)实际PG/
Root649、原738及完整SDK、21native/17协议/3真实Main通过；五CPP实际4/3/2
增量normal/repeat及核心/最终独立核对均0，按单项本地提交。旧649/419、SDK134、
首版582/3与649/58、第二版649/1保留；无新全量，原273不变，R98/R99不混入。

后续[R105 限定NAME→INET/CIDR](issue-review-r105-network-name-input.md)最终
PG/Root738、完整SDK及21native/16协议/3真实Main全过，自身真实全58/
normal/repeat、核心与最终独立核对均0，按单项本地提交。旧738/34、SDK134
保留；无新全量；R104后续独立修复，原273未关闭，R98/R99候选不混入。

后续[R103 NAME→MAC回归](issue-review-r103-macaddr-name-input.md)最终PG366通过、
旧366/30、SDK134及首版358/6、366/12失败保留；最终PG/Root366、21native/16协议/
3真实Main通过，自身真实全58/normal/repeat及独立终态fence全0，单项提交。
无新全量；R104/R105后续独立修复，原273不变。

后续[R102网络类型输入](issue-review-r102-network-input-notation.md)最终旧188/72、
672/389失败，当前188/纯组件sanitizer、PG/Root672、2558对照及21native/16协议/
3真实Main通过；最终真实全58/匹配核心/fence全0，单项本地提交。首版672/23
保留，不冒新全量；R103/R104/R105后续各独立修复，原273状态不变。

后续[R101 MAC输入与宽度](issue-review-r101-macaddr-input-and-widths.md)旧75/38、
328/186失败，当前75、PG/Root328、236差分及二十完整native/十五完整协议/
三个真实Main通过。独立头缺陷修正后全58重编0，所有对象/程序字节相同，
新匹配核心2/328和fence全0；单项本地提交，未运行新全量。TYPE-10及原273状态不变。

后续[R100几何坐标分隔符](issue-review-r100-geometric-coordinate-delimiters.md)旧最终
232组件104失败、230协议135失败；当前232、PG/Root230、十个完整native/七个
完整协议通过。TYPE-09仍partial，原273状态不因局部修复提升。

后续[R95旧全局BOOL参数](issue-review-r95-legacy-global-boolean-arguments.md)
118控制、PG/Root60、十个完整native及十个完整协议通过；原setup超时与C warning保留。
新881 native+3 Main+507 Python=1391尚未取得全量终态，原273状态不变。

后续[R94配置SHOW](issue-review-r94-show-parallel-workers.md)专项40、原完整
152、六个完整native及十个不同完整协议全部通过；不改写R93历史1。
新880 native+3 Main+506 Python=1389尚未全量运行，原273完成状态不变。

后续[R93布尔聚合参数](issue-review-r93-boolean-aggregate-arguments.md)核心
408+68控制、21个不同完整native及18个完整协议邻居通过；原152协议150通过，
仅独立SHOW两项失败保留，本范围修复不代表整套全绿。
新879 native+3 Main+505 Python=1387组合未全量运行，不修改原273完成状态。

后续[R92](issue-review-r92-toast-missing-counter.md)修复缺失TOAST计数器导致
写入报错仍破坏已提交长值的问题；30完整native/18of20完整协议通过，两个普通
DDL超时保留。新877 native+3 Main+504 Python=1384组合尚未全量运行，STO-06
继续partial，原273状态不变；逐项修复/本地commit，不push。

最新[冻结332bcff4完整回归](issue-full-registered-332bcff4.md)已于2026-10-15
15:15 UTC实际终1：1382入口各一次，1379实际通过/1 TLS环境skip/2失败，全部
冻结输入及58 receipt/57 test库字节独立核对0。新增14入口和旧六失败入口本轮
均通过，但末尾DROP断言及SQRT准备阶段CREATE SCHEMA超时未解决；不重开暂缓
专项，不把SQRT未执行的46控制或原273总清单写成完成。22 complete、166 partial、
70 unverified、15 deferred不变，继续逐项复现、修复和本地commit，不push。

新增问题、实际 SQL/协议观测、测试和文档检查见[审查报告](code-review-2026-10-13.md)。
本轮发现不以新增原总账 ID 的方式重复计数：窗口问题归 QRY/执行器，数值问题归 TYPE/FUNC，协议和连接池归协议/运行时，持久化问题归 CAT/WAL；原273条状态不因文档更新而提升。
Root两修复合入后的专项验证已终止：60/60 native、45/46 wire通过，ALTER ARRAY fixture在类型重写语句处超时。新完整注册回归与新增问题的结果以本轮报告为准。
下面“正在运行”等描述保留为历史时点记录，不代表任务仍在后台运行。

# 前次全注册终态、两项独立修复与用户跳过范围

Root完整23985已终1：782/786 native/Main、439/443wire通过，全部1229终态
marker齐全；all58/source/cache/frozen首尾一致。八失败是CTAS目录58030、
quoted enum native/wire、stale TEMP startup、table-owner atomicity、typed
view trigger、index corruption和EXPLAIN/JOIN。重跑8次CTAS皆0不抹掉正式失败。
用户最新要求跳过当前模块：暂跳CTAS／后台checkpoint排查，不标记已修复，
不据此跳过整个catalog／storage族。相关压力诊断已停止，日志保留。
接下来处理EXPLAIN/JOIN，之后继续其余原未完要求。

已保独立commit合入引号类型身份 `c3bc643e`（私有4761b86f）与SQL Session
生命周期 `2dc9554e`（私有89760f85）。前者23/23native、24/25wire通过，唯一
原typed trigger失败另修；后者最终12/12native、16/16wire全过，完整默认协议、
原typed trigger与PG18.6原完整fixture均0；新增真实Main14控及原EXPLAIN清理
Main均0。两私有验证不替代Root独立fresh58与后续匹配验收。
Root原273状态22complete166partial70unverified15deferred未虚改完成；用户新
跳过项单独列为未修复，不扩大原安全/TDE跳过范围。不push、Actions保持禁用。

# 2026-10-10 USER与version普通表达式修复

前一Root own62792/Main45597均0；真实changed-unit2/Main1编译后，Root
publication61841实际终1：57/57native、41/42wire通过，default及all58/
repeat/cache/source/frozen首尾检查0，仅原fromless USER42703未修。当前Root
引号enum native57761也真实134，仍属普通类型正确性，不扩大安全deferred。
USER已独立合入 `ff9d75a3`：真实语法alias CurrentUser，保留user列名/NAME、
引号标识符区分与USER()42601；actual180006 keyword41全0，自有57/Main
48376/36374均0，私有81549终1：13native全过、14/15wire过，仅下一version42883。
version已独立合入 `633dc2f4`：真实零参数TEXT/stable标量，正常namespace/signature
解析，报告项目真实版本；reference16全0，私有98287终0：14native/16wire全过，
原fromless/default/keyword41/整数350/BIT250/42均通过；all58首尾检查0。
两次原失败与enum失败保留，不当作整个原清单完成。主工作区因USER内联header
变化已真实own fresh57/Main38420/93741均0，57/1实际编译；新Root58native/43wire
匹配publication88526已真实终0：58/58native、43/43wire和原default均通过，
all58/repeat/cache/source/frozen首尾检查0，不借私有obj/binary。
当前784auto-native+2Main、443wire、58TU；新完整注册1229个driver的23985
正在运行，源码/测试/脚本保持冻结，不把专项通过当全套通过。
原273状态保持22complete166partial70unverified15deferred；
quoted enum/目录race/recovery/corruption/typed trigger/EXPLAIN及所有原要求继续。
不push，Actions禁用。README仍为长期入口。

# 2026-10-10 README核对与四项类型/参数修复

README长期入口已在 `f513ac1f` 提交；本次本地链接、兼容性契约与版本检查均0，
无需重复制造README提交。日期fixture已独立合入 `dbfc241a`，主工作区原O2测试0。
随后四项独立实现修复已分别-x合入：UNKNOWN物理目录 `9c7100f8`、NULL CAST
真实类型身份 `1da68f6e`、Bind参数身份/输入宽度/错误阶段 `7b61abf9`、pg_typeof
声明输入与真实REGTYPE身份 `1f8232b5`。不猜OID、不降低原断言或扩大安全跳过。
actual180006 reference：qualified NULL24、参数18、pg_typeof56均0；最终私有
publication85985终1：11/11native、14/15wire通过，default、整数BETWEEN350、
BIT输入42/BETWEEN250及TEXT-width通过；唯一原fromless的USER42703仍须修复。
此前所有失败矩阵保留，all58/repeat/cache/source/frozen首尾检查0；不冒全注册绿。
主工作区 UNKNOWN/NULL CAST 独立真实O2构建、两个native及all58签名均0；最新
两项合入后 Root own changed-unit62792/Main45597 正在构建，不借私有obj/binary。
当前783auto-native+2真实Main、442wire、58TU；原273状态保持22complete/
166partial/70unverified/15deferred。仅明确15安全/TDE专项跳过；不push、Actions禁用。

# 2026-10-10 全注册回归终态与七项独立修复合入

旧Root完整85873终1：769/775native(Main含)、431/437wire通过，全部1212终态
marker齐全，两个真实Main与原default通过；12失败见[逐项表](issue-full-registered-a85e653e.md)。
all58/source/frozen终态一致，TLS仅stub，不冒全套绿。终态后分别-x合入NAME、
Gen正控、结果OID/VOID、lazy Gen、限定routine DROP、procedure namespace、PL
intrinsic：`abf225d9`/`f245410a`/`3afd0b04`/`200db2e4`/`3fef1112`/
`ea89eede`/`249f4fe1`。私有原失败保留；actual180006的Gen78/DROP20/procedure32
全0，最终procedure5native与四wire、PL4native/七wire全0。新Root196scoped、
780auto+2Main/440wire/58TU，own fresh57/Main91787/31765均0，57/1真实编译；
normal/repeat/all58/cache/source/frozen start均0，不借私有obj/binary。53native/
36wire新publication86219在77e17d/a66d冻结输入上终1：53/53native、35/36wire
通过，原default协议通过，all58/repeat/source/frozen终态检查全0。唯一失败是
原fromless混合投影pg_typeof的42883；继续修复，不能宣称全套通过。终态后独立
合入日期fixture `dbfc241a`，保留原断言并使用真实SQL-value AST。README长期
入口已在 `f513ac1f` 提交，本次链接/契约/版本检查均通过；不重复制造修改。
原273及22complete166partial70unverified15deferred
保持，Date native AST、pg_typeof、quoted enum、catalog race、recovery/EXPLAIN及
所有原未完族继续。不push、不启用Actions，仅15明确安全/TDE项deferred。
以下均历史checkpoint。

# 2026-10-10 普通 NAME 与结果 OID/VOID 已独立提交

private NAME登记 `e55c863e`：原33/5fail -> 原样33全0，actual18.6参考0。
合法generate_series绑定正控单独fixture commit `3d9b1a61`；结果OID+真实VOID
前置元数据原子修复 `d0c5582c`：初始35/23的Gen与原pg_notify失败保留，校正
36/23的53041终1=35native/全部23wire通过，原default/pg_notify与BIT384通过，
all58自有receipt/cache/repeat/source/frozen终态一致，仅Gen正控134待修。
Root190scoped/775native(Main含)/437wire完整85873仍实际live、a85e/beb50冻结；
private192未导入，不冒全量绿或完整TYPE/FUNC/SRF。下一项必须实现真实lazy
query-host provider/cursor及overload/NULL/step/overflow/需求语义，不cap/eager假替代。
原273范围/hash/22complete166partial70unverified15deferred不变；仅明确15安全/TDE
跳过，普通声明/类型/存储/recovery/EXPLAIN仍未完成。不push、不启用Actions。
详情：[实际验证与提交](issue-root-sql-value-publication.md)、[跳过范围](deferred-scope.md)。
以下为历史记录。

# 2026-10-09 Root自身新组合证明与普通声明/结果OID后续

Root ownfresh57/Main97646/52631均终0，publication3492=1：33native全0、
22/23wire通过，仅原NAME五控失败；原default及BIT384/5131 against180006均0，
all58当前自身receipt/cache/repeat/source/frozen终态一致，无借用编译产物。
完整775native/Main437wire85873已实际启动，Root190scoped/sourcea85e冻结。
private NAME登记 `e55c863e` 已独立commit，原33/5fail -> 新33全0；registry
单元和actual18.6参考0。独立routine-result OID候选原native OID0保留，新NAME/
NULL/scalar/unnest native0，扩展35native23wire14272正在跑；新generate_series
合法绑定正控42883保留并独立待修，不改负期待。尚未导入/批准此binder候选。
原273范围/hash/22complete166partial70unverified15deferred不变。准确用户跳过
仅15安全/TDE，普通声明/类型/TEMP/recovery/trigger/EXPLAIN不自动deferred。
详见[实际Root证明](issue-root-sql-value-publication.md)、[跳过范围](deferred-scope.md)。
以下均历史记录，不表示旧任务仍live，也不以partial proof宣布完成。

# 2026-10-09 完整 ROW 回归终态与四项修复逐项合入

README长期入口 `f513ac1f` 已提交，12本地链接与文档检查0。Root原完整
18383已终1：769/773native/Main、427/435wire通过，12失败全保留，all58/
source/frozen终态一致。之后四项独立-x导入 `deb49f76`、`86ba021d`、
`8eed940c`、`6fc40db8`；public parser旧134保留，新49native、arity50和
BIT384全0，最后private33native全0/21of23wire通过，NAME与default超时不改绿。
Root现190scoped/773auto+2Main437wire58TU，ownfresh57/Main97646/52631已
启动，未完成；新publication与完整775/437尚待，不冒private证明代Root。
原273范围/hash/22complete166partial70unverified15deferred不变。
详情：[全量终态与逐项提交](issue-full-registered-795479c6.md)。以下为历史记录。

# 2026-10-09 SQL-value 独立提交 checkpoint（master 全量仍在运行）

README长期入口commit `f513ac1f` 已完成，不加入临时进度。SQL-value范围内
修复private `217bdcb9` 已提交：actual18.6 reference33全0、own57/Main编译全0，
校正33native全0、19/21wire通过；NAME五控和原default两次timeout保留，
all58自有receipt/cache/repeat/source/frozen终态一致，不冒整轮绿或完整temporal。
与 `34d5d956` 一起尚未导入Root，完整18383仍在795479/02c69上运行。
正在独立修普通routine arity，actual18.6新50控全0，旧冻结19fail保留。
Root186scoped/771auto+2Main435wire58TU不变；private已提交188，不混计发布。
原273范围/hash/22complete166partial70unverified15deferred不变。
详情：[SQL-value与后续证据](issue-private-sql-value-repair.md)。以下为历史记录。

# 2026-10-09 当前虚拟关系绑定 checkpoint（master 全量仍在运行）

独立 private `34d5d956` 修复同名 `pg_stat_activity` / `pg_settings` 用户关系
预绑定目标误指虚拟目录的错误。真实 INTEGER native19/6基线 -> 新19/0；
第一组27native/18wire真1（仅原default role_rows失败）保留，原样完整default
复跑91426和完整27/18复跑7823均终0，原BIT384/22944终0、all58当前自身
receipts/cache/repeat/source/frozen终态一致。仅自身受影响CPP重编，不冒fresh58。
source commit已完成但尚未合入master：原完整18383仍在795479/02c69源上运行。
master仍186scoped/771auto+2Main/435wire/58TU；private187/772+2/435/58。
下一SQL-value实际诊断拒绝5个合法关键字并错标部分temporal类型，实际180006
完整10标签/OID、语法和4真实callee元数据已保存；该独立修复仍待进行。
原273范围/hash/22complete166partial70unverified15deferred不变。
详情：[独立修复证据](issue-private-virtual-shadow-repair.md)。以下为历史记录。

# 2026-10-09 ROW checkpoint（README 已独立提交）

README 长期项目入口已独立 commit `cfcab3cd`，不计作数据库修复。
ROW `99c155ee` 已在 private26native/16protocol 全部终0后，以 -x 合入 master
`bec026c7`。含真实根常量规划检查的 native52、wire54、PG18.6 reference55
及原 BIT384 全0；全部中间失败保留，不以默认未开启常量规划的 native 绿代替
前端验收。现186 scoped repairs、771auto-native+2Main、435registered、58TU。
Root 自身fresh57/Main59900/66760与26native/16wire50787、原BIT384/99693
全部终0；all58 receipts/cache/repeat/source/frozen终态一致，无借用对象。
完整注册driver18383正在运行773native/Main/435wire，尚无新全量通过。
继续同名虚拟关系DML、SQL-body session-value grammar、零参数SQL routine
诊断、native decimal factory API及全部原未完成要求。原273仍22complete、
166partial、70unverified、15user-deferred；不push/启用Actions/重启跳过专项。
详情：[ROW 修复](issue-row-constructor.md)、[Root 验证](issue-root-row-publication.md)。
以下均为历史 checkpoint。

# 2026-10-08 TypeName parser partial checkpoint（正式source仍ea67）

独立private e4f16819共用CAST/::声明grammar，原68基线40错 -> 新68全0，
完整35native/原28whole全0；完整TypeName45基线41错 -> 新38错，reference
45全0，保完整永久45与注册，不冒更广29/type族/总Goal完成。继续实际
typed-constant语法、catalog/namespace/OID、转换与descriptor、原384的16红
及全部原未完成要求。正式Root sourceea67/123不变，八enum候选另HELD。
全部原273 items/hash/status22complete166partial70unverified15deferred不变。
具体证据与完整后续：`docs/issue-typename-current-parser-checkpoint.md`。

# 2026-10-08 枚举候选 HELD checkpoint（正式source仍ea67）

八项独立本地候选commit至12bbf068未合入master，正式Root仍123项修复。
producer真正fresh58与完整39native通过；consumer原完整32协议通过、
原39条真实enumOID断言全通过，但新增phase fixture实际164/67失败，
ownedPG18.6 reference166/0；完整33、enum族与总Goal均未完成。
全部原273 items与状态22complete166partial70unverified15deferred不变。
普通qualified callee执行owner已修复，INTEGER原32基线8错 -> 新0，完整
native39/专项33（保原全部32）/reference21全0；额外phase CREATE分支未重启，
不是whole34或整组approval。继续TypeName/catalog/typmod与全部原未完成要求。
计划、八独立commit、完整红绿证据及未触达边界：
`docs/issue-enum-current-candidate-hold.md`。

# 2026-10-08 最新ea67总清单 checkpoint

当前sourceea67ad29：728auto-native+实际Main frontend2/402registered/58TU，
123项独立Root source/test修复=原118+四production+一真正INTEGER factory更正。
独立ff77物理BIT UNKNOWN输入/index/scan/OR/cap；fb58声明BIT标量参数Parse
与实际MetadataPlaceholder角色；40ed反向BIT/TEXT physical owner；ea67真正
SQL NULL nullable carrier与WHERE专属需求；8798保完整613断言纠正factory。
不替换公共头/旧ABI/现origin-child-context/memo/INTEGER/window/enum/FETCH字段。

actualRoot118全三native基线60193真1/613531错、1120错、376225错；
完整六whole63382真1/all6，strict180006完整六16077全0。正常84086实际4freshCPP
+54自身当前Root118逐源/头/flags/compiler/manifest/原58receipts/bytes证明normal
对象，all58/cache/seal/freeze/repeat0，全0非fresh58。完整34freshnative24253、
28whole3004、strict完整15 93608全0，原9649含70/61/211及全部preceding22保全。
immutable原384 paired89931真1/16VARBIT typed-literal仍红，parent32 23668仍1
仅同两旧COUNT FILTER0A000；不冒全部type/query族闭环。

主目录FF五独立commit，publication25665匹配58正常对象证明迁移/自身path receipts/
relink/repeat零fresh全0，actual/frozen048cSHA/old3194可恢复；直接实际Root完整28
59889真0/all58 receipts/stamp/input seal/frozen bytes前后不变。
原273 items/hash/statuses不变22complete166partial70unverified
15deferred/完成gate拒绝；123原full/SAN未跑，历史INTEGER87full88真1与
source80full42496真1/all1043保留，不被scoped34/28替代。
全范围及出处：`docs/issue-bit-null-current-root-composition.md`。
下一真实VARBIT TypeName/catalog/typmods/inputOID、MINMAX/customOID、COUNT/
CTE/scalar/UNKNOWN/catalog/query/storage/recovery/ops及全部原未闭环继续。
不assistantpush/启用Actions/安全TDE或filtered fixture重启，不冒总目标完成。

# 2026-10-08 历史1866总清单 checkpoint

当前source18664795：725auto-native+实际Main frontend2/396registered/58TU，
118项独立Root source/test修复=原110+七项production+一项真正INTEGER覆盖更正。
七根因分别commit1e2/82f/99b/258/dfc/4f7/186：BETWEEN需求与左表达式独立site，
实际Parameter来源，真实typed-child fallback，runtime child上下文/缓存生命周期，
INTEGER输入准备，outer BETWEEN结果descriptor，BOOL转字符SQL输出。
e49保留原25 BIGINT覆盖并另加真正INTEGER28，README9603维护单独计。

真正fresh58 core5065全0，最终normal85558实际4freshCPP+54自身当前ABI逐源/头/
flags/compiler/receipt/bytes证明正常对象，all58/stamp/repeat/seal全0，不冒第二次
fresh58。完整31fresh native70472、22whole97362、ownedPG180006完整9strict78808
全0，原9649含70共享参数/metadata61/BOOL211全部0。core9649原4116错及五whole
基线56412全红保留；parent32最终61478仍1/仅同两旧COUNT FILTER 0A000，另30
行/计算NULL writer需求正确，不以局部green关闭原整个族。

主目录FF保八独立commit，publication29443逐对象58证明迁移/自身path receipts/
正常relink/repeat零freshCPP全0；实际/frozen3194SHA一致、oldc7 binary可恢复。
直接实际主程序完整22 session20876真0，前后all58 receipts/stamp/input seal/
frozen bytes不变。出处及完整范围：
`docs/issue-parameter-integer-current-root-composition.md`。

原273 items/hash/statuses不变22complete166partial70unverified15deferred，完成gate
拒绝；118原full/SAN未跑。历史INTEGER87完整88真1与source80full42496真1保留，
不被本scoped31/22替代。真实VARBIT TypeName/BIT/NULL/MINMAX/customOID/COUNT/
CTE/scalar/catalog/storage/recovery/ops及全部原未闭环scope继续；不push/启用Actions/
重启跳过securityTDE或filtered fixture，不冒总目标完成。

# 2026-10-08 历史b888总清单 checkpoint

当前source b8882d04：714auto-native+实际frontend2/387registered/58TU，
110项独立Root source/test修复。README长期项目入口单独commit9603，不计作数据库修复。
两真实问题分别commit：0e6空OVER builtin准入与实际全query纯绑定，b888无ORDER的
NTH_VALUE默认frame实际partition end；不改公共头/捏造排序，不关闭窗口整个族。

完整84旧Root37错、ownedPG180006全0；admission-only完整6whole实际1仅NTH一错，
五旧whole全0。独立80原Root10错（含2partition-only）、前缀4错、严格PG全0。
最终normal40826真1freshMain57当期逐源/头/flags/manifest/receipt/bytes证明donors，
all58/repeat/freeze0，非fresh58；完整7whole95717/5freshnative35060/真实Main前端58
24206全0，原144/72native与195/147wire强控完整保留。主目录FF两独立commit，
publication62119全58matching对象证明迁移/自身path receipts/正常relink/repeat零fresh，
actual/frozen c7SHA一致、old0d可恢复；直接实际主程序完整7whole1868真0/所有input不变。
详见 `docs/issue-unordered-window-current-root-composition.md`，全部中间红/冻结前缀保留。

QRY08仍partial；callee/dynamic参数/位置/qualified/named/inherited/frame grammar等
独立缺口继续。INTEGER99native/19post0不替代原88whole1；Origin/typedchild/memo/
BIT/TypeName/NULL/MINMAX/customOID及全部原CTE/scalar/catalog/storage/recovery/ops未闭环。
当前110原full/SAN未开始，原80full42496终1/all1043不改为当前证明。
原273 items/hash/statuses不变22complete166partial70unverified15deferred，完成gate拒绝。
不push/启用Actions/安全TDE/filtered重启，不冒总目标完成。

# 2026-10-08 历史5386总清单 checkpoint

当前source53865cec：714auto-native+实际frontend2/385registered/58TU，
108项独立Root source/test修复。私有Main排序方向默认初始化，修复无ORDER窗口
转换时的未初始化读取，不捏造ORDER key、不改公共头/NULL/frame/执行算子。
真实旧O2前端58基线48失败，修正后同真实前端58全0；5完整native27825及
5完整whole58588全0/默认磁盘期限（144/72 native195/147 wire强控完整）。
原16887正常版真1freshMain57证明donors/repeat通过，但作者新runner缺数据目录
在58前启动失败，实际1保留。修正目录后完整formal22632真0；全58matching
normal对象证明迁移/自身receipts/relink/repeat零freshCPP，而非fresh58。
master仅FF独立5386，实际主目录publication87796真0、直接5完整whole79548真0，
actual/frozen0dSHA一致，旧672binary可恢复。见window-default current-root组合文档。

QRY-08仍partial：新完整24普通窗口探测PG180006全无错、当前9错+rank/dense_rank
错零行共11差异，未带PARTITION/ORDER的独立admission guard仍未修，不能用
初始化修复关闭整个窗口族。INTEGER完整99native0/19post0不替代88whole真1，
其余全部CTE/scalar/enum/BIT/type/catalog/storage/recovery/ops原未闭环继续。
旧80full42496终1/all1043非当前108，新108原full/SAN未启动。
原273及item hash/statuses不变22complete166partial70unverified15deferred，gate真拒绝。
不push/启用Actions/安全TDE或filtered专项重启，不冒总目标完成。

# 2026-10-08 历史29f9总清单 checkpoint

后续精确当前INTEGER组合仍HELD，未入master：完整99native30310实际0，
完整88whole40068实际1/87pass1 socket超时，位置为quantified SAVEPOINT。
额外完整19post76793实际0不替代原失败gate；所有旧红仍保留，不推断超时原因、
不加期限/删assert/重启filtered专项。独立private Main初始化7041已commit，
真实旧前端58基线48失败、五完整native0，候选gate仍运行，不能计作Root已完成。
详情 `docs/issue-integer-current-root-held-verification.md`；原273范围/状态不变。

当前source `29f90184`：714auto-native+实际frontend1/385registered/58TU，
107项独立source/test修复。新增三独立commit：f7c真实DISTINCT scalar21000
测试预期修正、aeac声明TEXT变量宽度、29f实际NULL Bind声明类型保留。
精确Network7行/no公共头/Main，保当前integerParse/BIT完整Bind及range参数，
NULL路径保bareValues OR bitBetween OR valueLength==-1与现有11builtin映射。

当前104完整两whole基线62096真1：TEXT113/32、NULL956/58；同strict180006
完整2全0：TEXT113/NULL1001。原6SQL保留的DISTINCT完整38 strict/实际89255
全0、完整6邻居57072全0，仅纠正0A000为真实21000并加强值/NULL/type/需求。
normal59239真1freshNetwork+57当期168逐源/头/flags/manifest/原58receipt/
byte证明正常donors，repeat/all58/cache/freeze0，非fresh58。
完整94native34779/78whole28991/14组合post67075全部实际0/默认磁盘期限；
全部production/native/78whole与frozen7ebe不变，另verified DISTINCT测试已强证。
实际主目录publication3939全58对象证明迁移/自身receipts/normal/repeat重链0，
零freshCPP非又fresh58；./dbms_main同672SHA，直接完整14whole99047全0，
输入不变且旧3d binary可恢复。mapping/logs/build范围见
`docs/issue-typed-null-current-root-composition.md`。

主目录完整OPEN4whole37221真1/all4，旧COUNT1/UNKNOWN1/expanded9/scalar18
全保；原未修正fixture的OPEN5whole86075仍历史真红，不能说删红实现全PASS。
旧80full42496仍终1/all1043非当前107，新107原full未启动。
原273仍22complete166partial70unverified15deferred及原item hash不变，完成gate拒绝。

BETWEEN demand current候选未合入：真fresh58成功，但相同完整32聚合来源强
矩阵旧Root104仅旧COUNT FILTER两红、strict180006全0，候选实际28红，
其中26真实row/computed NULL副作用漏调用。新真实Parameter/Datum origin字段
修正必须另genuinefresh58及原587/190/20和Root全邻居；不按NULL/slot/名字猜。
INTEGER三私修复、BIT prefix/真Parameter/TypeName、MINMAX producers/argument/
DISTINCT/customOID及全部其它catalog/query/storage/recovery/ops未闭环范围继续。
不push/启用Actions/重启用户跳过安全TDE或filtered专项，不冒族/总目标完成。

# 2026-10-08 历史af7d总清单 checkpoint

当前source `af7d46c8`：713auto-native+实际frontend1/383registered/58TU，
104项独立source/test修复commit。新增四独立issue：enum aggregate argument/
FILTER实际绑定、真正外层reducer结果元数据、positive scalar FETCH peers及
signed FETCH真实Limit需求。两公共字段追加保全部当前Window/enum/CTE/
integer/BIT/quoted/index/hash/array修复，无旧整CPP或旧ABI对象替换。

完整current100四whole基线61951真1/all4失败；同四owned matched-enUS
strict180006全0。真正fresh58 normal92632、完整默认磁盘93native99777/
默认期限71whole70736全部真实终0；原50native/61whole完整并集未省。
all58自身receipt/header/source/flags/cache/repeat/frozeninput全0，同3d6446
SHA。保source168 donor冻结，另树跨doc36a4精确合四issue，source/scripts/
tests/manifest不变，完整15post31826全0后master仅FF。
实际主目录publication20012全58正常对象证明迁移/自身receipts/normal/repeat
重链真0、零freshCPP而非又fresh58；实际./dbms_main同SHA，直接15完整whole
86345真0/全部输入不变，旧bf33 binary可恢复。完整mapping/log/build范围见
`docs/issue-public-consumers-current-root-composition.md`。

独立OPEN5whole35004真1/all5失败：旧COUNT1/UNKNOWN1/expanded9，
scalar全83保18强失败、旧DISTINCT期待0A000但实际21000，全部保留。
旧80原full42496仍终1/all1043非当前104结论，新104原full未启动。
原273仍22complete166partial70unverified15deferred，完成gate拒绝。

两个真实协议TEXT-width/declared-NULL Bind问题仅在独立当前私树commit，
normal1freshNetwork+57当期证明donors；需当前完整强gate后才能批准。
BETWEEN需求必须独立真新header证明，并核实聚合行/计算结果Param非Bind常量。
原VARBIT TypeName/catalog、INTEGER ranges、MINMAX rank/producers/customOID、
其它FETCH/COUNT/UNKNOWN/CASE/readers和全部catalog/query/storage/recovery/ops
未闭环要求不缩。无assistantpush、Actions启用或用户跳过安全/TDE重启。

# 2026-10-07 历史f323总清单 checkpoint

当前source `f32327cd`：708auto-native+实际frontend1/379registered/58TU，
100项独立source/test修复commit。独立修复BIT BETWEEN纯输入/真实参数来源，
精确五CPP/no公共头/Main，保全部当前修复与integer真实Parse hook/完整BIT Bind。
当前99完整native基线31172真1/all2008/1421fail；正确四whole基线4393真1，
all1192/250/40/90，各792/365/73/136强或阶段失败；strict180006完整18whole
52603全0。作者初版路径FileNotFound另留日志，不算DBMS基线或控制执行。

normal41819真5CPP fresh+53当前7f逐源/头/flags/manifest/原58receipt/byte证明
正常donors，repeat/all58/stamp/frozeninput0，非fresh58/SAN。完整50native7432/
61whole71725/跨仅doc提交后完整25whole27937全部0，默认磁盘/期限。
实际主目录publication75748真58当期对象证明迁移/重链、normal/repeat和自身
receipts全0，./dbms_main同bf33 frozenSHA；直接该binary完整25whole3212全0/
输入未变，旧source99 binary可恢复备份。完整证据见BETWEEN current-root文档。

OPEN3whole42220真1/same旧COUNT1/UNKNOWN1/expanded9。原七完整差分76317真1：
132全0、384仍23、1296仍26、250/40/50全0、writer12仍6；不冒族关闭。
VARBIT typedliteral必须保实际TypeName/search_path/domain身份，INTEGER range纯
输入及logical demand各独立继续。四项enum rank/FILTER、aggregate result、
positive/signed FETCH已全文审查并精确逐commit到新current100私树；两公共头
真实fresh58 normal92632 live，四完整当前基线均真1/strict全0，未主分支批准。
MINMAX/customOID/其它FETCH消费者及所有原未闭环范围保留。旧80原full42496
终1/all1043非当前100结论，新100原full未启动。原273仍22complete166partial
70unverified15deferred，完成gate拒绝，无assistantpush/Actions启用/安全TDE重启。

# 2026-10-07 历史7f77总清单 checkpoint

当前source `7f778476`：707auto-native+实际frontend1/375registered/58TU，
99项独立source/test修复commit。BIT九有限issue各独立提交，精确保留当前
integer/quoted physical/index、Window NULL/GROUPS、enum AST/OID、aggregate/
CTE、BIT constructor/hash NULL/BETWEEN BOOL/TRUNCATE；无公共头或旧整CPP覆盖。

当前90完整12native baseline9927真1/10fail2诚实PASS；15whole baseline22297
真1/14fail1诚实PASS，不称firstassert之后执行。strict180006完整14whole44482
全0。normal25764真7CPP fresh+51当前566逐源/头/flags/manifest/原58receipt/
byte证明正常donors，repeat/all58/stamp/frozeninput0，非fresh58/SAN。
完整49native67270/57whole41612/跨仅doc提交后完整21whole51595全部0，默认
磁盘/期限；实际主目录publication81540完整证明58当期对象迁移/重链、normal/
repeat和自身path-sensitive receipts全0，实际./dbms_main同e6c7 frozenSHA。
直接该binary完整21whole81093全0/输入未变，旧source90 binary可恢复备份。
九commit/全部真实日志/范围见 `docs/issue-bit-current-root-composition.md`。

OPEN3whole53438仍真1：旧COUNT1/UNKNOWN1/expandedCTE9全保留。独立BETWEEN
输入/真实参数f5已全文审查并精确合成到新current99私树，normal/baseline/
reference仍运行，未冒主分支批准；logical demand另继续。enum rank/FILTER/
SUM metadata/MINMAX/customOID、signed与所有其它FETCH消费者及所有原未闭环
catalog/query/storage/recovery/ops保总范围，不借有限绿关闭family。
旧source80原full42496终1/all1043非当前99结论；新99原full未启动。原273
仍22complete166partial70unverified15deferred，完成gate拒绝，无assistant
push/Actions启用/用户跳过安全TDE重启。

# 2026-10-07 历史5661总清单 checkpoint

当前source `56610199`：695auto-native+实际frontend1/361registered/58TU，
90项独立source/test修复commit。五有限issue分别commit：2a2 quoted物理identifier，
63ed compact引号内空白边界，ff7c真实限定/quoted物理projection，0944整数反向
comparison/index owner，5661真实UNKNOWN整数纯准备/Parse输入，不改公共头或
丢既有Window/enum/CTE/aggregate/BIT/hash/TRUNCATE修复。

精确current85两个完整native baseline17416均134，三完整wire36850真正1，
projection65/46、reverse121/34、input348/379完整收集。同strict180006
全84/122/881各0。normal69518真正4CPP fresh+54当前7df逐源/头/flags/manifest/
原58receipt/byte证明正常donors，完整30native36806/40whole33521/post7whole
70931全部0，默认磁盘/期限；all58/repeat/stamp/frozeninput通过，非fresh58/SAN。
主分支只FF五独立commit；实际主目录normal/repeat publication36125全部0，
58当期正常对象证明迁移/重链，实际./dbms_main与8e601 frozenSHA相同，直接
该binary完整7whole78242全0/输入未变。旧生成binary另备份，详情见integration
及 `docs/issue-integer-current-root-composition.md`。

另OPEN4whole41652真正1：derived全72余COUNT1，clause UNKNOWN1，expanded9
旧强红，BIT26首个缺能力红不称后续执行。BIT99全源码/docs/fixture审查完，
当期基线保留，strict14/normal25764/完整49native67270/57whole41612全0，
OPEN3 53438真1/same CTE11，提交后审批继续，不借私有绿审批；BETWEEN
真实参数/需求、FETCH全部消费者、enum rank/SUM/MINMAX/custom结果身份仍继续。
旧Source80原full42496终1/all1043不等当前90，新90原full未启动，所有原未闭环
catalog/query/storage/recovery/ops不缩。原273仍22complete166partial70unverified
15deferred，完成gate拒绝，无push/Actions启用/用户跳过安全TDE重启。

# 2026-10-07 历史7df9总清单 checkpoint

当前source `7df9f84a`：693auto-native+实际frontend1/357registered/58TU，
85项独立source/test修复commit。独立修复comparison/CASE准备误把真实继承CTE
work table当catalog关系：只79行Main真实FROM/child/session/db/继承/shadow
角色guard，不按列/函数名或RECURSIVE关键词猜。Root所有既有修复和公共头保留。

原current84 baseline62109实际1/6whole均红；原recursive id42P01，derived
全72有2强红、expanded15强红。修复后完整25native97349及31whole61761全部
实际0，默认磁盘/期限，原所有十CTE native/十四whole与当前aggregate/window/
enum/BIT/range/19DDL/4TRUNCATE完整保留；actual nextval3次与独立SPI scope
真验证。postcommit三个完整原/inherited/factor67205实际0；strict180006
原factor/derived72/inherited/expanded各完整0。normal85939 soleMain fresh+
57当前fd46逐源/头/flags/原58receipt/bytes证明正常donors，repeat/all58/stamp/
inputhash0，非新fresh58/SAN，SHA/全证据见integration和独立CTE issue。

单独OPEN整gate84431仍实际1，原derived全72只余旧COUNT0A000、clause旧UNKNOWN
XX000、expanded9强旧红；registered仍真正失败，不混入31绿或削旧assert。
11 omitted-role实际查询三旧/当前二进制逐条同红、strict0，不冒所有role覆盖。
原Source80 full42496终1/all1043非当前85结论，新85 full未启动。integer673a
源/test/doc全读待合成，BIT1c/5bb/e53及BETWEEN真实参数/PG需求、FETCH signed/
其它消费者、enum arg/FILTER rank及MIN/MAX、matview58030、所有原未闭环继续。
QRY05/TYPE08等仍partial，原273保持22complete166partial70unverified15deferred，
完成gate拒绝，无push/Actions启用或用户deferred安全/TDE重启。

# 2026-10-07 历史fd46总清单 checkpoint

当前source `fd46f1a7`：693auto-native+实际frontend1/355registered/58TU，
84项独立source/test修复commit。独立修复generic aggregate expression参数
被legacy调度丢失：SUM(CASE)原0/TEXT25，BOOL/NULL/writer真实效应错误；完整
current82基线52048及current83基线8420均实际1/61强红，同owned matched
enUS/strict180006全原driver实际0。保真实typed AST/FILTER/alias/metadata，
按实际物理RID union一次reduction，保0/1/4/8效应及Parse/Describe纯准备。

当前组合normal69161实际0，soleMain fresh+57当期4796全部源/头/flags/manifest/
原58receipts/bytes证明正常donors，非新fresh58。完整52native90205、18whole
39351、postcommit native14714及全18whole63651全部实际0，默认磁盘/期限；
原private41native不以tmpfs代当前默认磁盘，当前窗口NULL/GROUPS、enum/BIT/
BETWEEN、原19DDL/4TRUNCATE全部保留全测。repeat/all58/stamp/frozen-input
hash通过，正式SHA与精准5文件合并证据见integration及独立aggregate issue。
只在独立树rebase跨doc-only commits；源测试hash逐字未变，master仅FF。

原Source80 full42496真实终1/all1043 receipts完整匹配原清单，687auto+
frontend1+341registered PASS，3auto+11registered FAIL，非14独立bugs或
current84结论，当前84 full未启动。原全部失败表保留；CTE guardc6bd、integer
673a、BIT1c/5bb/compact-members仍私有待Root证明。guard完整derived还有旧
COUNT0A000、全扩展9强红仍OPEN；FETCH scalar-child另按真实owner修。Matview
58030、enum aggregate rank及全部其它原scope不缩。QRY07/TYPE08和原273仍
22complete166partial70unverified15deferred，完成gate拒绝，无push/Actions
启用或用户deferred安全/TDE重启。

# 2026-10-07 历史4796总清单 checkpoint

当前source `479675f1`：692auto-native+1实际frontend/354registered/58TU，
83项独立source/test修复commit。`10989d96` 独立修复窗口默认/显式NULL排序
政策；`479675f1` 独立修复GROUPS无界端点误留当前peer group。原195矩阵
baseline1282实际1/62差异，修复后strict198和本地195均完整0；GROUPS在
已修NULL的Source82独立native39274为1/134、147完整wire41844为1/40差异，
同SQL strict150完整0，修复后147完整0。原SQL/NULL/类型/强断言不削弱。

窗口NULL公共头/构造布局变更的normal25277真正fresh全58，无donor；完整
15native68690、6whole51617、postcommit78942全部实际0。GROUPS只改Exec
实现，soleExec fresh+57当期109全部源/头/flags/原receipt/bytes证明正常
donors；normal24221、16完整native66161、7完整whole1484、postcommit42105
全部实际0，默认磁盘/期限；两轮repeat/all58/stamp/frozen-input hash通过。
准确SHA和证据路径见integration及两独立issue，不冒新SAN或全suite绿。

原Source80 full42496本轮先实际poll LIVE、随后真实终1。原1043 receipts与
原discovery/registry multiset精确一致：687auto-native+实际frontend1+
341registered PASS，3auto-native+11registered FAIL；包含literal\\n旁receipt。
这不是14独立bug或当前83全量结论，原输入冻结不改不重启。原TRUNCATE旧fixture
已7b22独立修复；全部原失败分类见integration。原递归CTE独立确认是inherited
frame preparation introduced回归，两个额外原derived/materialized完整文件
也需真实同owner合成验证；
原7504/82bf完整同driver PASS证据保留，真实source-role修复仍私有。原matview
后台catalog58030仍OPEN未修。generic全强矩阵current82 baseline52048为1/
61失败、同owned strict18/enUS为0；generic/BIT finite bundle及新b/x codec/
integer UNKNOWN左常量等均待当前Root集成完整证明，不借private绿冒当前批准。
Root审查另实证native compact IN/BETWEEN全84控制19162实际1/68失败，firsthit/
空表/NULL漏成员42883/22P02；独立prevalidation继续，Main typed-IN绿不覆盖它。
QRY08/10及原全部未闭环family仍partial/open；原273保持22complete、166partial、
70unverified、15deferred，完成gate拒绝。不push、不启用Actions，用户安全/
TDE跳过项保持deferred。

# 2026-10-07 历史7b22总清单 checkpoint

当前test/source `7b2223cf`：690auto-native+1实际frontend/352registered/
58TU，81项独立source/test commit；生产/scripts/cmake逐字同3ffbb516。
原pending-TRUNCATE fixture手写name-only记录却针对新physical generation，
当前完整原测试12790实际1/native134。仅补真实schemaID与既有codec，保全部
原三节/断言，补精确durable WAL decode/两次restart身份和第四name-only拒绝
控制；final完整25481、十一完整邻接20430、postcommit75277全部实际0。
每次all58当前源头flags/manifest/原receipt/stamp/frozen证明匹配，再fresh
driver/stubs链接57当期正常production objects；非新生产fresh58/SAN或恢复
实现修复。独立commit7b2223cf，完整出处见对应issue及integration。

原Source80 full42496仍真正live、冻结原test输入不改不重启；虽生产同当前，
不是Source81 testepoch全量。当前81 full未启动。当前原matview重复已真实
复现后台writeback读取domain目录时58030/native134，正处理真实producer/
publication边界，不能因第一次绿而关闭。BIT候选新mixed UNKNOWN-left IN
误cast仍held，generic/enum aggregate各独立修复继续，未证source不导入。
总账原273仍22complete166partial70unverified15deferred；完成gate拒绝，
WAL05/08与全部原未闭环family不勾。不push、不启用Actions，用户跳过安全/
TDE保持deferred。

# 2026-10-07 历史3ffb总清单 checkpoint

当前source `3ffbb516`：690auto-native+1实际frontend/352registered/58TU，
80项独立source/test commit。本轮7ecf的DDL fixture游标、8467的enum真实类型
投影/CASE/排序、0ffd的quoted/uppercase CREATE/DROP身份、3ffb的BETWEEN布尔
元数据分别提交；不以四个有限根因修复冒完整family关闭。

Root exact0ffd normal83683真正fresh全58/无donor，三处新公共头一致；repeat/
all58receipts/stamp/freeze0，完整33native28511/6whole67368/strict180006原
enum矩阵均0。Root current77原矩阵94923真的1/首rank断言；quoted SQL和原
强assert不改，新增大小写lifecycle控制。最终current3ffb normal71958为0，
soleExprHelper fresh+57当期0ffd完整proved正常donors；非又一fresh58/SAN。
完整15native74973、7whole35207、strict180006永久BETWEEN矩阵均0；正常
冻结SHA/范围见integration。原UPDATE/DELETE范围42804及空表错误真实修好，
非Boolean WHERE仍拒绝且无sequence副作用。原default期限/磁盘/SQL不改。

原current79完整BETWEEN wire96456为1，private首11native的BIGINT/INT作者
seed错误保留，纠正仅seed+descriptor断言后11全0；原完整postgres协议
27151仍1/早期prepared ALTER超时，不借专项绿宣该大文件或全suite通过。
当前原690+frontend/352 full42496已启动LIVE，独立clean树原runner，58normal/
57test-production仅全输入/receipt/byte证明迁移，不冒fresh58/57或全绿。
旧7504full6359已真实1/1032完整标签，678native331registered+frontend1PASS，
6native16registered FAIL；旧82bf48181也真实1，均不算独立bug数/当前批准。

ENUM aggregate/customOID/ALTER/quotedphysical/sidecar、BIT held literal/IN/
typing/CAST/operators/descriptor/binary、temp/CLOG普通owner/retry、CREATE
与全部原未闭环要求继续；默认C/enUS比较环境差异独立实证，不改global
locale凑绿。总账22complete166partial70unverified15deferred不变；完成gate
仍拒绝，不push、不启用Actions，用户跳过安全/TDE仍deferred。完整映射/证据
及下一动作见integration/closeout。

# 2026-10-07 历史7ecf总清单 checkpoint

当前test/source `7ecfd8eb`：687auto-native+1实际frontend/350registered/58TU，
77项独立source/test commit。`7ecfd8eb` 修正原DDL回归错误的WAL游标；原完整
current84e native134真实复现，改用当前位置读取并保原found断言/SQL/19节，
补真实CREATE table=wal_tbl载荷、非零XID及同XID COMMIT断言。完整target30243
及十个原完整邻接17482实际0，默认磁盘/flags不改。只改fixture，生产/scripts/
cmake逐字同84e；不冒目录WAL/MVCC或恢复修复，不冒新fresh58/SAN。每次用
原58receipts/全部源头flags/stamp/frozen证明匹配的57正常生产objects。

旧82bf原full48181已真正终1，1031完整标签：677native331registered加实际
frontend1项PASS，6native16registered FAIL；不算22新bug或当前源结论。
7504 full6359逐个handle仍LIVE；当前687+frontend/350 full未启动。
Root独立真实Source76完整BIT UNKNOWN33wire57684为1/32个42883，说明六行
private2828缺resolved BIT capability依赖，不能单独合入。literal新错配与
Main IN/ORDER/NULL继续；ENUM投影/quoted TYPE完整lifecycle组合仍私有审查。
实际aggregate/custom OID/ALTER、temp/CLOG普通owner与retry、CREATE和所有
其它原273未闭环项不缩小。总账22complete166partial70unverified15deferred
不变，completion gate拒绝；不push、不启用Actions、安全/TDE跳过项保持
deferred。源映射及完整证据见integration和issue-ddl-catalog-wal-test-cursor。

# 2026-10-07 历史84e1总清单 checkpoint

生产/测试source `84e16a74`：**687auto-native+1实际frontend/350registered/
58TU**，76项独立source/test commit。空enum标签schema冷读 `75b2546e` 与
真实empty hash键/NULL维护 `84e16a74` 分别提交；hash私有两阶段在Root合为
同一issue，含审查发现的NULL无谓桶扫描修复，原rawRID/rollback/vacuum/cold/
rename/旧empty omission/非empty缺映射失败不弱化。不改头/格式/原SQL。

ROOT exact84e正常O2/repeat/all58receipt/stamp/freeze37842实际0：fresh sole
TM+57逐源/头/flags/原58receipt/objectbyte证明的当前21b donors，不冒fresh58
或SAN。最终20完整native82125、4完整whole4946均0；严格180006 BTREE/HASH
两个永久矩阵0，原磁盘/default期限不变。当前687+frontend/350原full未启动。
前一db230首4whole3611为3pass1原CREATE timeout，原样repeat35895为0，所有
失败保留；private18 tmpfs不冒Root defaultdisk。旧8694full64688已实际1，
1014原完整标签保留，不算58新bug；82bf48181/75046359仍逐个live。

exact当前84e原stale-temp93895实际134，历史索引consumer修复不能冒后续identity/WAL/REINDEX
闭合。实际temp/loserCLOG/ordinary live-owner重试边界WIP不导入；BIT候选因
新TEXT/INTEGER-versus-BIT假匹配被暂缓，旧窄绿不掩typed operand新红。
ENUM投影/排序/quoted TYPE身份/OID/ALTER、CREATE错误/flush/frontend/后台
异常与所有其它原未闭环要求继续。总账**22complete166partial70unverified
15deferred**不变；require-complete拒绝，不push、不启用Actions，用户跳过
安全/TDE保持deferred。完整映射/证据及剩余范围见integration。

# 2026-10-07 历史21b1总清单 checkpoint

生产/测试source `21b105dd`：**685auto-native+1实际frontend/348registered/
58TU**，74项独立source/test commit。新BIT数组隐式common-element转换不再
套用显式`::bit`的默认长度1；真实原`{0,0,0,NULL}`/134保留，值/空元素/NULL/
嵌套数组/OID/显式长度控制通过。private9cdb→ROOT21b1，原fixture与公开头不改。

ROOT exact21b1正常O2/repeat/all58receipt/stamp/freeze71286实际0：fresh sole
ExprEvaluator+57逐源/头/flags/原58receipt/objectbyte证明的d661正常donors，
不冒fresh58或SAN。冻结SHA见integration。十一完整native82410、三完整whole
57467及严格180006永久六控制均0，原bounds/BIT/default磁盘期限保持。
当前685+frontend/348原full未启动；专项绿不替代全量终态或TYPE-11闭合。

旧full48518/93414/27869已实际1且全部标签完整保留，不算bug数量；旧8694
64688、82bf48181、75046359仍逐个live，不杀/重启或冒当前full PASS。
CREATE三层、BIT比较/存储literal/descriptor/cast/binary、ENUM空标签schema/
hash/投影rank/OID/事务ALTER和所有其它原未闭环要求继续。总账仍**22complete/
166partial/70unverified/15deferred**；完成gate拒绝，不push、Actions禁用，
用户跳过安全/TDE保持deferred。独立映射及完整证据边界见integration。

# 2026-10-07 历史9f7d总清单 checkpoint

生产/测试source `9f7d55cc`：**684auto-native+1真实frontend/347registered/
58TU**，73项独立source/test commit。PITR恢复选中timeline `d661ca4b`、
DOMAIN原metadata测试契约 `7504b801`、指定线程表名单发布故障 `9f7d55cc`
各独立提交。前者真timeline2丢行134已修；后两者保原SQL/故障/所有原控制。
表名单初候选被Root拒绝：另一线程可消费globaltoken而原fixture仍绿，真实
falsegreen22995日志保留；最终TLS指定inode/线程第一fsync故障和实际retry，
强先行竞争线程控制、10native/6whole/3重复/审计均0，不把弱绿当fault证明。

正式d661正常O2 10753为0：fresh soleTM+57逐源/头/flags/原58receipt/byte
proved82bf donors，repeat/all58/stamp/freeze0，不冒fresh58；15native+实际
frontend43615、原四case冷backup whole21760均0。DOMAIN完整11native74316/
最终强化原target93426/strict180006为0。PITR私有18组17pass1fail、23组
21pass2fail；原TRUNCATE/stale-temp在未改82bf同样134，不算整组绿或family闭合。

精确7504 test-only epoch零CPP fresh/全部58当前donor证明迁移38219为0，
原684+frontend/347full6359实际live，非当前9f7d full或fresh58/57。
最新9f7d production/scripts/cmake与d661逐字相同，只有tests/docs变化。
82bf native105+frontend39059为0，49whole86895已1=41pass8fail（一个view
错误后connection closed、六timeouts、一次初始connect103），完整失败保留；
其原full48181仍live。旧33648/56028/97347已1，另四旧full仍逐个live；
不因观察超时kill/restart。所有原SQL/值/OID/NULL/默认期限保留。

CREATE实际IO分类/native+DDL诊断两独立问题继续验证；多segment padding/
记录链、stale-temp、trigger生命周期、完整namespace/共享engine已提交目录/
domain外列CASCADE、WITH-DML/所有EXPLAIN格式/options/真实指标及全部其它
原273未闭环要求不缩小。总账仍**22complete/166partial/70unverified/
15deferred**，require-complete继续拒绝；不push、不启用Actions，不重开
用户跳过安全/TDE。源码映射、完整证据范围和剩余边界见integration。

# 2026-10-07 历史82bf总清单 checkpoint

生产/测试source `82bf3739`：**683 auto-native+1实际frontend native/
347registered/58TU**，累计70项独立source/test commit。新增数组物理element
边界 `90feab59`、导出snapshot的实际exporter XID `319bfe89`、原函数canonical
类型测试契约 `82bf3739` 分别提交。原数组seed和snapshot完整fixture不改；
函数原SQL/调用结果/负例与全部原十节保留，只纠正三项旧metadata期待。

精确90fe正常O2/repeat/all58receipts/freeze35980为0；最新82bf正常O2
97039为0，fresh soleTableManage+57逐源/头/实际flags/原58receipts/bytes
证明的90fe donors，不冒fresh58。冻结SHA及映射见integration。当前完整原
function/snapshot/vacuum_full45204为0，真GNU map-fault两项68439为0。
105native+1frontend39059/49whole86895及原683+1frontend/347full48181
均已实际运行live，最新full没有PASS。full独立工作树的58normal/57production
test层仅从严格当前输入证明objects迁移，未虚报fresh编译。

私有数组23native和4scopedSAN为0，16whole为15pass/1原view-trigger超时；
旧同脚本失败、strict180006完整绿保留。当前trace证实trigger抛23514后未
恢复outer session，下一条SQL访问已析构local session；独立修复仍WIP。
Snapshot20native/12whole/4scopedSAN和严格四连接PG18真实export/import为0；
reference-only不计project协议实现。Routine九完整native/strict18为0，PG
拒绝原project表达式body42601与独立标准SELECT-body positive分别保留。

旧1d25 focused两wrapper终态127，已完成99native为98pass/1arrayseed失败，
实际frontend0；48whole为39pass/9原deadline timeouts。外部helper运行中被
改写引发末尾读offset `_tests.sh` 错误，日志保留，非production失败或全绿。
新helpers启动后冻结不改。旧full36568/79042终态1；另外七full实际handle
still live，详细见integration，不因观察时间到而kill/restart。

namespace完整owner/committed-clean peer/domain外列保行CASCADE、真实timeline2
备份archive恢复与trigger清理继续；WITH-DML和OPT-16所有原options/formats/
instrumentation、catalog WAL/MVCC、存储/类型/查询/恢复/运维等原273未闭环
要求没有缩小。总账仍**22complete/166partial/70unverified/15deferred**；
完成gate继续拒绝。不push、不启用Actions、不恢复用户跳过安全/TDE。

# 2026-10-07 历史1d25总清单 checkpoint

生产/测试source `1d25a253`：**680 auto-native +1真实frontend native /
347registered/58TU**，累计67项独立source/test commit。glob之外的同main-TU
frontend driver由原build_tests真实调用，不伪算为第681个glob测试。
六项source-DML/oracle/状态契约、INSERT默认值与CREATE真实source两项、
EXPLAIN primary-cleanup、复合DEFAULT source、EXPLAIN分析/描述符分别提交；
映射/原红/证据范围见integration。合并UPDATE FROM保留ROOT原target-only
typed DEFAULT；当前exacte083 optimized merge10实际0。

私有SourceDML40normal whole+8局部SAN whole、34native和状态测试均0；
INSERT整29×4、完整新phase strict180006/14whole/13native/六CPP局部SAN均0，
不将/dev/shm/O0私有证据写成最新ROOT disk/O2。原span-only NoData阶段失败、
所有SQL/值/NULL/错误码/默认期限与旧失败日志保留。primary-cleanup实际同main
TU/no-stub/同graph/512MiB streaming通过，原native array seed仍独立134。

精确6aec **fresh全部58正常O2 21279已0**，exacte083 fresh58 28756已0；
最新1d25正常O2 **73339已0**，四CPP fresh+54 source/header/flags/原58receipts/
object-byte逐字证明donors，不宣最新fresh58；freeze/repeat/hash见integration。
99native+1frontend91615/48whole12909已启动live，原680+1与347full仅准备。
真正两个GNU fault38306为0；首次helper误用宏link1日志保留，不算生产回归。
原typed-array seed143在最新native组真134，继续真实修复。另current original3
native50319为1：routine字面int metadata134、导入快照在writer COMMIT后错误
可见性134，原完整vacuum_full全部控制0，不以其绿消除旧full失败。
上一8694 native89全0、whole43实际32pass/11fail（九入口timeout、DELETE六原
断言、一次pattern初始connect103）；fault两项0、原672/342full64688仍live。
旧5ca原618/319full16482已真正exit1：937标签完整，610native/243registered
pass，8native/76registered fail；不算84独立bugs，不批准任何最新组合。
另八更早full逐个live，不因观察超时kill/restart。完整hash/路径见integration。

WITH-final-DML EXPLAIN、XML/YAML/options/全真实指标、native array元素边界、
native schema完整owner/真实peer已提交目录刷新、catalog WAL/MVCC与所有原273
未闭环项继续。总账仍22complete/166partial/70unverified/15deferred；不push、
不启用Actions、不恢复用户跳过安全/TDE，不以专项绿宣总账完成。

# 2026-10-07 历史8694总清单 checkpoint

生产/测试source `8694f31e`：**672native/342registered/58TU**，累计56项
独立source/test commit。新增map受检cooperative发布/实际backup `58c3d0a7`、
普通I/U/D真实EXPLAIN消费者 `504fd544`、public冷bootstrap身份 `79b0b644`、
旧native scalar-open契约oracle `8694f31e`，各问题独立本地提交。
public独立exec/22native/strict180006均0，原whole11实际8pass/3timeout；
EXPLAIN完整33×4 strict18/候选及13whole/10native/局部DML-PCE SAN均0；
Map真engine/故障/局部SAN绿且原timeout不抹除；Volcano全部原正负控/真实
TableScan关闭计数/原scalar whole重复0，首次原15s setup timeout保留。
最新组合全58 fresh正常O2 **44782 live**，位于
`/tmp/dbms-canonical-map-explain-bootstrap.NXwnyTuz`，无donors；
89native/43whole/原672342full/两个GNU fault仅准备未启动，不借私有绿。
精确旧8f normal61223已0，native84实际83pass/1旧oracle失败，whole42为
32pass/10fail（DELETE六断言+九入口timeout），fault82058为0、原full未启动；
a1b58/fault已0，d4cad native82为81pass/1fail、whole42为30pass/12fail。
九个更早original full逐个handle复查live，并看到最新两组日志/进程前进；
未证实死锁、未宣称full通过，未kill或restart。详细hash/范围见integration。
WITH-DML、INSERT默认值source/真实规划、descriptor/phase、DELETE/nativeUSING、
UPDATE FROM、native schema完整owner、目录WAL/MVCC、所有原273未闭环项继续。
总账仍22complete/166partial/70unverified/15deferred；不push、不启用Actions，
不恢复用户跳过安全/TDE、不用历史小范围完成宣称总账完成。

# 2026-10-07 历史8f69总清单 checkpoint

生产/测试source `8f69ffa8`：**669native/341registered/58TU**，累计52个独立
source/test commit。实际ModifyTable同carrier primitive `c7a4d029` 与独立
terminal-provider释放 `8f69ffa8` 分别提交；两项在未open close弱owner实证134
修好后一起合入。真实typed source NULL/once/atomic/target/counters/native0；
closure全58privateO0/增强native37289/七相邻50274/七whole85299/局部SAN37780均0，
实际close后同graph pointer/counters与weak callback释放并存，不造display tree。
最新全58fresh正常O2 61223在 `/tmp/dbms-canonical-mutation-plan-close.NWHhcrcB`
实际live，无donors；84native/42whole/原669341full/强GNU pwrite fault准备未启动。
前一a1b7 fresh58正常92141仍live；d4cad正式58已0且82native/42whole/full均live。
SQL EXPLAIN frontend仍SELECT-only，完整33×4真实DML消费和额外DEFAULT/descriptor/
phase/read-only要求继续；不把primitive/私有绿当OPT-16或所有DML闭合。
DELETE、UPDATE FROM namespace/实际carrier、native DROP完整owner、map clean-peer/
durability及所有原273继续；总账22complete/166partial/70unverified/15deferred。
逐项本地commit，不push、不启用Actions、不重开user-deferred安全/TDE。

# 2026-10-07 历史a1b7总清单 checkpoint

生产/测试source `a1b7d497`：**668native/341registered/58TU**，累计50个独立
source/test commit。失败close后最后owner丢FSM/VM pending原134修复独立提交；
实际fd pin/last-destructor/reopen/GC/fault40954、13native29189、局部faultSAN57878、
两个原15s savepoint whole76149/37176均0；原80448最后DROP timeout不抹除。
最新全58fresh正常O2 build92141在 `/tmp/dbms-canonical-map-close.5isdUxZD` live，
83native/42whole/原668/341full/真正pwrite fault helpers已核查，尚未启动。
前一d4cad全58/repeat/audit/freeze62553已0，82native74573/42wire59900/
原667/341full93414已启动/live；a53516native0、whole11=7pass/4fail；
b69b76native0、32whole=23pass/9fail，不冒全量绿。
ROOT新强baseline17634真1=17失败断言：loaded native namespace DROP留下catalog/
声明，以及public RESTRICT/CASCADE漏实际relation，尚未修复、不算17bugs。
新prepared DML foundation因review复现未open source close provider残留134暂未合入。
实际DELETE consumer、clean-peer map receipt/backup、真实DML EXPLAIN、一般namespace/
catalog及所有原families仍继续；总账仍22complete/166partial/70unverified/15deferred。
不push、不启用Actions、不重开用户跳过安全/TDE；完整映射/hash/边界见integration。

# 2026-10-07 历史d4cad总清单 checkpoint

生产/测试source `d4cad5b3`：**667native/341registered/58TU**；c061后49项
独立source/test commit。本轮冷DOMAIN namespace事实 `a5356cd7`、实际文件
FSM/VM pending共享 `8ed2a177`、2D原生oracle `a75ebf4a`、显式数组下界
实际消费 `d4cad5b3` 分别提交；map终态文档另commit `d13fe51d`。
DOMAIN原10断言失败→14native0、whole9为8pass/1原ancestry超时；Root精确a535
正常soleDDL+57逐字证明b69b对象0，16native32650实际0；11wire84804实际1=
7pass/4fail（三原timeout、一lifecycle初始connect103），原SQL/assert/期限保留。
Map实际已提交堆页92→86/VM false、pending线程/独立exec、fault/SAN/两个原wire
及额外五原storage组43614均0；失败close丢pending与cleanpeer flush/backup
实证134仍独立修复，不把首因专项当全部STO-05完成。
数组strict180006新整套、15whole80782/额外10whole93864/19native17570/
局部5TU SAN74005/committed receipts35021均0；原SQL/seed/NULL/OID/期限保留。
原2Dhelper裸grammar在PG为42601，标准等价单index NULL；oracle和runtime分别commit。

最新全新全58正常O2/repeat/audit/stamp/freeze62553实际0，无donors，位于
`/tmp/dbms-canonical-namespace-map-array.69WAKtSc`，SHA cf766684ad82b5cbe564a66e4f3d920e7813553021b0d591e471c6296506682c；
82native74573/42whole59900/原667/341 full93414已真正启动/live，不借旧公共头绿。
前一b69b全58/repeat/audit/freeze23520已0，76native92718实际0；32wire18051
实际1=23pass/9fail（DELETE六原断言、另外八失败入口明确timeout）；原full97347 live。
9772原69native0，28wire26177为23pass/5入口明确timeout。
旧d2原590/312 full96468已真正exit1：589native/247registered pass，
1native/65registered fail；旧失败全保留，不算66独立bugs或当前source证明。
另七原full16482/36568/33648/56028/48518/27869/79042逐个复核live。
真实DELETE RETURNING、map failed-close/clean-peer、DML EXPLAIN、一般namespace/
catalog、fulltypes/arraygrammar/storage/recovery/operations等原273仍继续。
总账 **22complete/166partial/70unverified/15deferred_by_user**，完成gate必须拒绝。
不push、不启用Actions，不重开用户跳过安全/TDE。详细hash/映射/边界见integration。

# 2026-10-07 历史b69b总清单 checkpoint

最新生产/测试source `b69bd1fc`，**663native/340registered/58TU**。
c061后45项独立source/test commit。继历史6320后又分别commit：
DELETE异常owner、嵌套镜像alias、域IO bool错误、UPDATE DEFAULT纯绑定、
ALTER原表达式span、实际UPDATE DEFAULT carrier。所有映射和proof见integration。

DELETE强native/14相邻/scopedSAN0，但原新wire真实DELETE5/noRETURNING六断言红
仍保留。Alias强native/13相邻/prepared/scopedSAN及原Append traced/不trace两轮、
FK及六原磁盘wire0；早前necessary-write53.705秒超时仍失败不覆盖。
域IO原bool断言134→0，完整12native58907实际0；whole9=6pass/3fail（两个timeout、
一个初始connect errno103）。UPDATE DEFAULT完整14wire/额外array两组/12native/
局部4TU五驱动SAN均0，旧numeric/planning/qualified/MV红保留；不冒全family通过。

精确9772 fresh58正常O2/repeat/audit/freeze12522已0；69native55621实际0；
28whole26177实际1=23pass/5原timeout。
精确11d7匹配normal87774已0（二fresh CPP+56逐字来源/头/flags/原receipt证明
donors，非再fresh58），74native/30whole/full仅准备。
b69b新增publiccallback头全58fresh O2/repeat/audit/freeze23520已0，无donors；
`/tmp/dbms-canonical-default-owner-image.6lNOWCkb` matching76native92718实际0；
32whole18051/原663/340 full97347已实际启动/live，不冒全量PASS。

原c465全58/native58已0、wire25=16pass/9fail，原648/334及七旧full记录真实live；
无全量PASS。真正DELETEconsumer、explicitarraybound22P02、跨owner map/failed
close、真实DML EXPLAIN、identity/generated/VIEW/default冻结及其它原273继续。
总账 **22complete/166partial/70unverified/15deferred_by_user**，完成gate必须拒绝。
每项本地commit、不push、不启用Actions、不恢复用户跳过安全/TDE。
下面checkpoint只记录对应历史时点，不替代最新状态。

# 2026-10-07 历史6320总清单 checkpoint

最新生产/测试source `6320afc3`，**658 native /338 registered /58 TU**。
c061后累计39项独立source/test commit；本轮新增cold声明、domain五项、
legacy模式三项、derived-map/no-effect SAVEPOINT两项及函数creation path。
每问题和错误旧oracle分别本地commit，映射与实际边界见integration文档。

domain最终12whole/8native/scopedSAN、legacy14whole/11native/scopedSAN、
无变化镜像强native/13相邻/原FK及六个磁盘原wire均实际0；各原失败保留。
D3/schemaB老reader拒绝，旧default来源不猜测、不自动改写。真正写入后的
Append完整原fixture仍15秒超时，no-effect不能豁免真实变化。

精确c465全58正常O2/repeat/audit/freeze28366已0，matching58native10199已0；
whole25实际1081 exit1=16pass/9fail，保留8入口明确timeout与FK tag错位
（finally掩盖timeout仅推断，不能数成五个FK缺陷）。原648/334 full79042 live；
七个更早full句柄亦逐个核实live，不宣full PASS。

精确9772（657/337/58）在
`/tmp/dbms-canonical-default-pattern-image.3WZIBvE9` 新全58正常O2 build12522 live；
第一次helper错误655计数guard在编译前exit1已保留，修为实际657后真启动。
69matching native/28whole/原full仅准备未执行。6320创建路径只变CPP/fixture/注册、
公共头同9772，仍需最新匹配组合验证；不能继承private绿。

新creation/cold及八相邻native0，但完整DDL后续corrupt-domain逃逸58030仍失败；
V2完整7wire为5pass/2fail（creation ROLLBACK TO及frontend拒绝SELECT默认磁盘timeout）。
UPDATE DEFAULT、DELETE异常owner/真实RETURNING、嵌套镜像alias、域IO bool错误、
临时routine创建/任意overloads和其它原273要求继续，不删或放宽原SQL/断言/期限。
总账仍 **22 complete /166 partial /70 unverified /15 deferred_by_user**；
完成gate必须拒绝。不push、不启用Actions、不恢复用户跳过安全/TDE。
以下checkpoint的“当前/live”仅记录历史时点，最新证据以本节为准。

# 2026-10-07 历史c465总清单 checkpoint

最新生产/测试 source `c465f898`，**648 native / 334 registered / 58 TU**。
c061 checkpoint 后累计27项独立 source/test commit；本轮新增8项为 Unicode
模式四项（含单独 oracle 修正）、事务 search_path、函数声明 namespace、统一
scalar/provider 路径和 catalog clean publication。逐项映射与证明见
`docs/issue-ready-source-integration.md`，每项均已本地 commit。

Unicode 原13/扩展90/8native/4200参照差分通过；其 whole semantic helper 使用
memory-backed TMPDIR，不能当磁盘性能通过。Namespace 原两套 SRF、新两套完整
strict180006、14whole/10native/4scoped SAN 通过；catalog 12native、fsync失败重试、
原磁盘/default15 UNKNOWN三轮/FROM-less/Append通过。各私有正常/O0、增量与局部
sanitizer边界明确，不继承成最新 ROOT 全量绿。

精确2894正常58/repeat/audit/freeze60362已0，matching35native14203已0；whole15
80019实际1=8pass/7fail，完整失败保留；原642/330 runner27869仍live。
0fdb whole13原60110实际1=3pass/10fail，包含9个默认期限超时与旧array ALTER错误，
不得以之后的修复覆盖旧日志。七个独立原full仍逐个核实live。
最新c465的 Session/AST/CatalogManager公共头要求新全58正常O2，28366已真启动于
`/tmp/dbms-canonical-namespace-pattern-catalog.KsnB2d5B`；58native/25whole和648/334
原full只准备、尚未执行，不宣称最新构建或full PASS。

原SQL/assert/counters/default deadlines及失败日志不放宽。真实legacy/native模式
消费者、未限定函数CREATE路径、domain DEFAULT/ALTER/casts/revalidation、全镜像
SAVEPOINT实际需求、其它sets、完整storage/recovery/运维等剩余273要求继续逐项。
总账仍 **22 complete / 166 partial / 70 unverified / 15 deferred_by_user**；
完成gate仍应拒绝，不把专项绿或旧小范围收尾当完整目标完成。
只本地commit，不push、不启用Actions、不恢复用户跳过安全/TDE专项。
以下 checkpoint 的“当前/live”均指记录当时，不替代本节最新证据。

## Historical 2894 total-ledger checkpoint

最新生产/测试 source `28940634`，**642 native / 330 registered / 58 TU**。
c061 checkpoint后累计19项独立source/test commit，逐项映射见
`docs/issue-ready-source-integration.md`。本轮新九项：set三项、array三项、
UNLOGGED退休、域外键基础比较、stale-clean缓存原子idle判定（含orphan-pin）。
缓存V2的whole15/SAN4绿没有豁免新增真红；V3fresh58O0/whole18/scopedSAN4均实际0
后才独立合入。域FK原6组/strict180006、ROOT6native/6完整邻接及匹配audit全部0。
既有domain祖先/WAL identity/完成协议/owner/SRF/pattern binding均已分别commit，
但对应完整family仍未完成。

25ee/42bd/0fdb/ed82精确正常O2全58/repeat/audit/freeze全部实际0，SHA见integration。
0fdb matching27native57574已实际0；原full635/32756028和whole13wire60110已真启动，
原磁盘UNKNOWN及Append setup deadline失败保留；ed82原full639/32948518已启动。
最新2894新公共BufferPool头要求再次fresh58，60362在
`/tmp/dbms-canonical-retired-fk.kDFH8VC7`实际live；35native/15wholewire及642/330原full
仅准备，尚未启动，不继承旧版或private绿。旧d2/5ca/c061/42bd原full亦live。
新模式Unicode13/扩展controls的参照绿、真实旧fixture错误与候选差异仍独立验证，
不因原模式11/优先级48专项绿宣全Unicode/collation完成。

原SQL/assert/counters/default deadlines及失败日志保留。Unicode、explicit search_path
及其真实SET LOCAL/qualified CREATE依赖、磁盘timeout实际原因、domain ALTER/casts/
revalidation、其它sets、WALrewrite/PITR及所有剩余273内容继续。总账仍
**22 complete / 166 partial / 70 unverified / 15 deferred_by_user**，完成gate拒绝。
只本地commit，不push、不启用Actions、不恢复用户跳过专项。
以下 checkpoint 的“当前/live”均指记录当时，不替代本节最新证据。

2026-10-07 当前f6 checkpoint：九项独立修复/fixture已逐项ROOT commit（映射见docs/issue-ready-source-integration.md），最新source f6d1476b；586native/308registered/58TU。旧a7正式108native16908 terminal1=107pass/1旧歧义fixture、56wire84684 terminal1=52pass/4fail（旧RETURNING隐藏namespace、scalar恒定planning、UNNEST无FROM、joined-view UPDATE2764）；断言/SQL/deadline及失败日志保留。新全58正式O2 build51258在/tmp/dbms-root-storage-mv-root-combination.26UiCBTM实际live，ROOT源码/头/测试/registry冻结到build/repeat及逐字节/flags/签名核实后的不可变复制完成；116native/60wire及完整586/308尚未执行，不继承private绿。PA sharedfile/liveowner强native8+SSI10轮及定向ASan2均0，但更强freshreader探针3/3证明两commit成功只剩id100，真正跨engine heap/cache/WAL丢行仍OPEN并独立修；不能靠commit-only smoke宣SSI完成。geometry输入/qualifieddescriptor、finiteINTERVAL/readroot、DELETE BOOL、MV IUD42809均各自有强PG18.6与候选proof，整合后正式联测待实际终态；joinedVIEW/ARRAYmetadata/plainEXPLAIN/ProjectSet等继续。旧4f完整564/29315248 registered阶段仍live（native560/4），未报fullPASS。总273仍22complete/166partial/70unverified/15deferred，不push、不启用Actions、不恢复用户跳过专项；下方为历史checkpoint。

2026-10-07 当前实际门禁：source仍为a7d460c7，580native/304registered/58TU。正式O2全58 build20514及repeat/签名/stamp79514均已terminal0，冻结binary SHA b38f83e0e570d250840e4cf361213e9cb55464e9c6cc1db27cde355f5ce33225；108fresh native16908和56wire84684实际live，源码/头/测试/registry继续冻结，新的580/304完整快照尚未启动。原4f完整564/293 runner15248已完成native=560pass/4fail，registered阶段仍live；失败保留scalar WHERE/ORDER host、ON CONFLICT未限定payload歧义及SSI空索引点查commit。逐字匹配当前a7的独立O0原full protocol74497实际terminal1：旧2504与Q已过，joined-view UPDATE2764报42703，非fullPASS。真实PG18.6（180006）独立核实ON CONFLICT未限定payload应42702、合格目标限定可更新空键；OLD/target隐藏应42P01而非旧fixture的0A000，fixture修正须另项验收/commit，不改生产代码迎合旧断言。有限INTERVAL、rootflag、geometry CAST/qualified类型、typed VIEW OLD/NEW及MV readonly继续；总273仍22complete/166partial/70unverified/15deferred，未完成，不push、不启用Actions、不恢复用户跳过专项。详见docs/issue-ready-source-integration.md；下方均历史checkpoint。

2026-10-06 最新核实：ROOT已将本轮17项独立source/test修复逐项commit，最新source a7d460c7；涵盖CASE强列名/宽Literal、geometry输入/等值/DISTINCT、owned纯planner与VIEW投影root、scalar host/typed child runtime/静态descriptor/21000、unary结构化错误/真实13signature、FROM-less需求、primitive assignment/UPDATE RETURNING/SELECT WHERE、INTERVAL mixed-sign格式。当前580native/304registered/58TU；全58正式O2 build20514在 /tmp/dbms-root-planning-unary-combination.vEs0SthA 实际live，源/头/测试/registry冻结，106native/55wire及新580/304完整快照尚未执行，不冒private绿。各独立private真实proof见docs/issue-ready-source-integration.md。最新逐字匹配a7的独立fresh58O0已实际证明17native0、完整强scalar/unary/PL均0，但原24FROM-less scalar恒定除零WHEREfalse有2state/tag真实红（runRead根flag未传），修复仍排队；有限INTERVAL取负/geometry CAST及qualified类型、joined-view UPDATE2764/MV readonly其他族继续。旧4f正式58/repeat0，90native88/2及44wire42/2失败保留；原564/293独立4f快照15248仍实际live；旧fa/f7 full465终态190complete188match2DIFF、case191最后multiDROP原15s超时275incomplete，未定cause不改绿。总273仍22complete/166partial/70unverified/15deferred，未完成；只本地commit，不push/启用Actions/重启用户跳过安全/TDE。下方均历史checkpoint。

2026-10-06 新组合真实验证：ROOT3bc45e3b新增独立typed UPDATE提交（private c09f9d5b：24native/11wire/actual PG17.2 matrix均0）；合并前efc全部57正式O2编译86360 terminal0/57 entries及repeat+签名stamp通过，合入后只重编DML CPP83522并复核全部57匹配。新冻结09121ee8的81fresh matching native81137已全部通过；68wire53215已terminal1=67/68通过（1项初始connect errno103/SQL前，原因未明保留日志并captured复跑），新完整517native/257registered runner75090仍live，源/头/测试/registry冻结，不能提前宣全量通过。精确证据见 `docs/issue-typed-query-explain-update-combination.md`；旧完整40539为5native/2wire失败含TLS skip，不覆盖成绿。新增duplicate UPDATE target真实native134/wire12assert red及PG17 priority reference正在独立修，interval parser4afb/querybegin2f85尚只private READY，ordinary scalar/EXPLAINsort/readI/O/完整族继续。总账273仍22complete166partial70unverified15deferred，完成gate仍拒绝；只本地commit，不push/启用Actions/重启用户跳过专项。下方是各历史时点记录。

2026-10-06 当前证据更新：canonical40539已terminal1，原501native=496pass/5fail、244registered E2E标签=242PASSED/2fail（含1个TLS stub intentional skip，非TLS runtime通过）；完整失败及18项独立ROOT commit映射见 `docs/issue-full-registered-canonical-1e0a8c5a.md`。nullable INSERT、binary geometry/BIGINT fixtures、query异常锁释放、CAST/arithmetic SQLSTATE、interval输入/运算边界、LIMIT0、aggregate roots/descriptor、prepared carrier/WITH、decoded API literals、RAISE、array metadata及typed EXPLAIN均已逐项本地提交；最后ROOT source efc501b9开始全部57TU正式O2 fresh构建86360，源/头/测试/registry冻结，新516native/255入口尚未运行，不沿用private/旧组合绿。typed UPDATE final24native/11wire仍在验证；ordinary scalar WHERE/ORDER、EXPLAIN sort SubLink、lock begin55P03、readonly I/O及interval storage仍继续。总账273=22complete166partial70unverified15deferred未完成；不push、Actions禁用、用户跳过项deferred。下方旧条目保留各历史时点及对应旧revision，不表示当前仍live。

2026-10-06 canonical runner40539仍live，原501native/244registered入口输入冻结；已实际发现四个native失败。遗漏NULL INSERT真实修复229b2b19（private 11native+wire通过）、BIGINT overflow fixture da8bb245及binary SP-GiST fixture2575ba98（均原ROOT production上通过）已逐项private commit、尚未合入master。partial_index另有原ROOT新native19506 exit134，API scalar RHS字面值身份修复在fresh56正式O2验证；typed UPDATE/aggregate/EXPLAIN/共享57TU carrier继续。见 `docs/issue-full-registered-canonical-1e0a8c5a.md`，无完整gate/全族完成声明，总账仍273=22complete166partial70unverified15deferred，不push、Actions禁用、用户跳过项deferred。

2026-10-06 新增六项独立本地 source/test commit：`272bc46f` reached-query namespace/typed parameters、`2a2a8d62` canonical quoted range scope、`3983dccb` aggregate ORDER role、`49a3416c` typed EXTRACT、`2ec07854` Describe character typmods、`39844448` live-AST quoted Describe type/attribute identity。ROOT272 fresh56正式O2/repeat/签名stamp及43binder+2sequence controls72137 exit0；后四CPP-only组合正式O2/56签名及50wire53287 exit0。最新ROOT39844448共享headerfresh56正式O2 build93903/repeat/56签名stamp全部exit0，冻结0204 binary的新47fresh native72750、51focused wire47695均terminal0；canonical全部501native/244registered protocol/E2E runner40539正在执行，无完整通过声明。旧f30完整protocol初始connect失败保留，带日志复跑96855后来pg_settings断言失败；新398 full4056原10秒/15秒期限亦terminal1，实际捕获startup321ms下pg_settings57014。fresh九查询22323复现123ms三次cancel、每个只读pg_settings仍264KB/8write syscalls，I/O/事务准备开销继续诊断，不放宽timeout/断言。原clause13344仍精确五项subquery/EXPLAIN/typedUPDATE红、四类aggregate arithmetic、schema-qualified routine CREATE及总清单其他任务继续；见 `docs/issue-prepared-and-projection-combination.md`，不以六项修复及定向绿替代全族实现。总账273仍22 complete、166 partial、70 unverified、15 deferred_by_user；不push、Actions禁用、用户跳过项deferred。

2026-10-06 函数ORDER、routine metadata namespace与普通table arithmetic三项独立本地提交：`98b70e2f`、`3e7ee5f4`、`a00d147a`。真实不执行/重复执行、NULL identity碰撞、pure metadata INTEGER/BIGINT碰撞及普通算术精度/溢出/除零旧红保留，private各专项/相邻验证通过且development/局部O2/sanitizer边界明确；新ROOT a00因header/layout变更fresh55正式O2 build3991、normal repeat及55/55签名/binary stamp均exit0，冻结f30d binary的新44native/44focused protocol均exit0；原诊断精确5red（两项ORDER修复、原控制未删），此版完整默认protocol56926原10秒timeout已terminal1：初始connect errno103、SQL前失败，server输出丢弃故原因未明；不是完整绿，前版b418的41native/38focused/full-default绿不算新组合证明。另原typed_group_key gate旧b418 terminal0、新f30 COUNT42883 terminal1，已确认新aggregate ORDER回归。Quoted source/range三真实红、Prepared Describe OID23/20错误、普通EXTRACT、四类原有aggregate空输入/NULL/filter/cast错误，以及subquery/EXPLAIN/typedUPDATE/完整metadata binder仍继续逐项修复。见 `docs/issue-order-metadata-arithmetic-combination.md`。全部对应family保持partial；总账273仍22 complete、166 partial、70 unverified、15 deferred_by_user。未push、Actions禁用、用户跳过项deferred。

2026-10-06 两项独立修复已本地提交：`5de9c73d` 按完整 AST/operator 推导静态算术结果与协议类型，`666bf0d1` 按 canonical 列身份绑定 quoted/unquoted row values。真实旧 native/wire 红保留：BOOL root 被标成 REAL/OID700（应16），以及 `"F"+f` 得2（应3）。private 专项和相邻验证通过，局部O2/局部sanitizer边界明确；新 ROOT666bf 组合 fresh55 正式O2 build31026、normal repeat及55/55签名/binary stamp已exit0，冻结b418 binary的38focused protocol exit0；原41native组40/41、timezone缺列fixture失败保留，实际PG17核实后独立test修正26d4ea6d保留42883并新增42703，fresh完整41native重跑exit0；默认完整protocol14476原10秒timeout亦exit0（共39protocol入口），已知诊断仍7red，不能沿用前一86dd冻结binary的通过结果。普通 table EXTRACT 空值旧红、legacy arithmetic桥、ORDER/subquery/EXPLAIN/typedUPDATE及完整 procedural metadata binder继续独立修复；所有对应family仍partial。见 `docs/issue-static-arithmetic-and-quoted-row-identity.md`。总账273仍22 complete、166 partial、70 unverified、15 deferred_by_user；不push，Actions禁用，用户跳过项保持deferred。

2026-10-06 新增九项独立ROOT修复：`8fc7eeda` actual-engine事务归属、`e98ce1a1` JOIN COLLATE、`53d33158` EXTRACT语法角色、`b661c7ec` 数值类型宽度、`7063fa38` 整数溢出、`a0da0a77` 浮点精度、`adef1689` SUM/AVG42725、`c78ea073` INTO执行需求、`86ddccf9` indexed residual一次执行。各项真实旧红和中间失败保留、断言未降低；receiver最终private正式O2十native及42控制+8相邻协议通过，index最终private正式O2十八native/九协议通过，其他private证据明确development/局部O2边界。新ROOT组合因header/API变化已完成fresh55正式O2 build96406、normal repeat和55/55签名/binary stamp；39fresh matching native与36protocol均exit0；保留clause诊断仍7red，同一冻结a38完整默认protocol80673按原10秒timeout exit0（37protocol entrypoints=36专项+完整1），不冒称全gate或整个数据库完成。静态projection OID、旧table arith桥、ORDER/subquery/EXPLAIN/typedDML及完整metadata binder继续；I/O写放大未修。详见 `docs/issue-engine-owner-receiver-numeric-followups.md`。总账273仍22 complete、166 partial、70 unverified、15 deferred_by_user；不push，Actions禁用，用户跳过项保持deferred。

2026-10-06 WHERE/index/null-safe JOIN 三项独立提交 `aa149ca8`、`d184d8a1`、`6460a246` 已完成当前组合的正式 O2 构建及55/55签名复核：30个专项/相邻protocol exit0，24项fresh matching native中23项通过、constraint_expr的SUM('abc') 42725断言失败（整组exit1）。原已知函数诊断仍7项red。额外真实native16308复现indexed residual重复副作用：一个匹配行调用写函数两次；独立修复进行中，未修改原一次调用断言，不能把简单index绿扩展为通用安全。上一index-only完整默认protocol仍在prepared ALTER处timeout，此646组合未重跑完整gate；I/O写放大、binder、INTO demand及其他族仍未完成。详见 `docs/issue-where-index-null-safe-join-combination.md`。总账273仍22 complete、166 partial、70 unverified、15 deferred_by_user；不push，Actions禁用，用户跳过项保持deferred。

2026-10-06 五项独立修复已组合提交：`711f9030` COLLATE标签、`0888873f` typed AT TIME ZONE、`d2b7b566` DISTINCT值角色、`b2c4d983` source-query完整null-safe比较与BOOL类型、`5411a7aa` 存储函数写入属于calling statement及CID/volatility/host/internal visibility边界。真实旧红与中间失败保留；正式O2重编5个变更CPP，其余50按当前签名匹配，normal/repeat build、55/55对象与binary stamp通过。最终14项fresh matching native及26个专项/相邻协议exit0；同一正式binary已知函数WHERE/ORDER/subquery/EXPLAIN/typed-DML诊断9项全red exit1。新完整默认protocol2374处idx_scan/idx_tup_fetch为0、exit1（非timeout）：filterRows任何active事务都禁用index，新implicit query owner使孤立read也走heap，独立snapshot-safe索引路径修复继续；不得改计数或削弱断言。此前四次完整timeout及statement-image写放大未修。另实际PG17.2/冻结候选18 INTO+4普通控制复现过度执行VOLATILE投影/错误优先级，独立output demand修复继续。详见 `docs/issue-plpgsql-lexical-and-source-comparisons.md`、`docs/issue-stored-function-statement-atomicity.md`、`docs/issue-plpgsql-select-into-execution-demand.md`。完整query准备/binder、null-safe JOIN ON和完整routine族未完成；总账273仍22 complete、166 partial、70 unverified、15 deferred_by_user。无全注册suite/TLS runtime/PG18.6 differential声明；未push、Actions保持disabled、用户跳过项保持deferred。

2026-10-06 PL scalar/native follow-ups 两项独立source/test commits：`b6683521` 修复真实native SELECT/WHERE/ORDER/INTO表达式错误从22012/22P02/22003被吞为XX000；`8cd860e7` 用canonical AST位置绑定修复quoted "X"/x变量值/NULL/type混淆，保留BIGINT宽度、session特殊值、EXTRACT语法和显式trigger binding，并拒绝不存在的变量/qualifier/function。旧native/wire实际红、独立development新storage/stubs的3native及2protocol绿均有记录。ROOT正式O2只重编变更storage对象，其他54对象严格复核匹配，normal/repeat build、55/55签名及binary stamp通过；最终matching O2的6native及7项专项/相邻protocol通过。完整默认协议本follow-up未重跑；前一615/7bc组合在main3170 INSERT kw_joined timeout exit1，之前三次完整超时也保留，不能宣称完整protocol/suite通过。6项ledger unit/3项文档版本兼容检查通过，require-complete仍exit1。见 `docs/issue-plpgsql-scalar-binding-and-native-errors.md`。query内variable/source-column歧义、函数错误后写入不原子及statement-image写放大仍独立未完成；SQL-04/FUNC-05/06仍partial。总账273保持22 complete、166 partial、70 unverified、15 deferred_by_user；未push、Actions禁用、用户安全/TDE跳过项保持deferred。

2026-10-06 cold recovery / PL/pgSQL 两项独立修复已提交：`615f2c54` 修复真实 SIGKILL 后全新 exec 访问未初始化 database-lock map 的冷启动崩溃；`7bc76204` 保留完整 SELECT INTO 查询、structured typed first-row/NULL、STRICT/FOUND、声明/赋值/返回类型与错误码、stored CTE scope 及 native checked fallback。独立 fixture commit `acaa0bea` 用真实表达式 evaluator 替换旧 native echo host，声明 runaway counter 并精确断言未降低的步数上限；旧 O0 exit137 与 O2 RSS约53.5GiB后主动TERM的失败均保留，纠正fixture后O0 1.39秒/15420KiB通过。最终 development 7项专项/相邻协议及3项native通过；合并正式优化版55对象重编、normal/repeat build、55/55签名及binary stamp通过，10项专项/相邻协议及6项matching native通过。完整默认协议本轮在main3170 INSERT kw_joined处socket timeout exit1；此前两次JOIN完整超时与第三次instrumented CREATE TABLE超时也保留，snapshot写放大未修，不宣称全协议通过。6项ledger unit及3项文档/版本/兼容检查通过；全注册suite/TLS runtime/PG18.6 differential未跑。见 `docs/issue-cold-start-transaction-lock-registry.md` 和 `docs/issue-plpgsql-select-into-typed-query.md`。quoted scalar X/x复合绑定错值与函数P0002/22P02后写CTE仍落盘已独立复现，正在分别修复；FUNC-05/06、SQL-04、WAL-05/08、TXN-05/07仍partial。总账273保持22 complete、166 partial、70 unverified、15 deferred_by_user；未push、Actions禁用、用户跳过安全/TDE项保持deferred。

2026-10-06 repeated-source JOIN source/test commit `d3fcfc0b`：旧优化版自连接返回重复对角组合，WHERE a.id=1 AND b.id=2 错误为空。五种 native JOIN 与 SQL dispatcher 现分别绑定每个 FROM occurrence，单遍词法限定符绑定、injective encoded column keys、projection/WHERE/ON/aggregate/shared stage keys 保留物理扫描锁及 NULL identity；重排限定星号、带空格/双引号/点号列名及 literal/internal-key collision 均有回归。开发及正式优化版各13个专项/相邻 E2E、2个 matching native通过；55个生产对象正式重编、normal/repeat build及全对象签名检查通过。完整默认协议首轮在 prepared boundary 的 ALTER TABLE 处 socket timeout；独立10秒限时完整 boundary通过（ALTER 0.787秒），随后串行完整协议又在 ON COMMIT DELETE ROWS 临时表 INSERT 处 timeout。两次完整失败均保留且原因未定，不宣称完整协议通过；6项ledger unit/3项文档版本兼容声明检查通过。见 `docs/issue-join-range-identity.md`。总账273仍22 complete、166 partial、70 unverified、15 deferred_by_user；SQL-04、QRY-01/02/03/05仍partial，PL/pgSQL SELECT INTO 分割及 no-row NULL bitmap已复现待修；全注册suite/PG18.6 differential未跑，未push，Actions禁用，用户跳过项保持deferred。

2026-10-06 duplicate CTE name source/test commit `b6856ad4`：旧协议和 native parser 都接受同层重复 CTE，隔离库中两个同名 INSERT CTE 还会分别落盘。共享 lexer-based preflight 现按引号/大小写规范化同层名字，独立检查嵌套 WITH 列表，并在 native parse、执行入口和 Extended Parse 发布对象前拒绝 42712；不是执行到第二次绑定时才拒绝。开发8个专项/相邻协议与2个 native 通过；55个 production objects 全部按共享正式优化配置重编且签名复查一致，正常 build/link 与重复 up-to-date 检查通过。最终优化组合的8个专项/相邻 E2E与完整默认协议均通过（共9 entry points，plain TCP非TLS），matching production objects重链的2个 native亦通过；新增25P02失败块优先级、保存点恢复和 batch rollback 控制通过，6项 ledger unit/3项文档版本兼容声明检查通过。见 `docs/issue-cte-duplicate-name-preflight.md`。全注册suite/PG18.6 differential未跑；PG17.2只读诊断不是18.6证据。SQL-01/04、QRY-05、PROTO-02/03仍partial；多行同源JOIN、SELECT INTO及完整CTE snapshot/visibility/SEARCH/CYCLE/materialization仍待修。总账273保持22 complete、166 partial、70 unverified、15 deferred_by_user；未push，Actions禁用，用户跳过项保持deferred。

2026-10-06 CTE/词法 follow-up 四项独立 source/test commits：`8dd62c09` 用逐层关系绑定替代全局 CTE 名替换并区分 JOIN 逻辑/物理键；`b0487280` 修复 compact FROM 因子与 CTE AS( 边界；`77849804` 修复 comment/dollar-RHS WHERE 静默丢失过滤；`5163f0b5` 独立执行已存储 view 后应用外层 typed 查询，阻断 caller CTE 污染且不重复写入 CTE。四个专项及九个相邻开发 E2E 通过；优化构建与重复 up-to-date 检查通过，正式22个专项/相邻 E2E通过，开发完整默认协议在 ON COMMIT DELETE ROWS 临时表 INSERT 处 socket timeout（保留失败），优化完整默认协议随后 exit 0，验证 plaintext negotiation、startup/auth/simple/extended 和 error recovery/ReadyForQuery（非 TLS 验证），最终共23个 protocol/E2E entry points通过，非全注册套件。六项 ledger unit 和文档/版本/兼容声明检查通过。中间 JOIN 1/1、负向 XX000、四次并发 setup timeout、view 回归及独立 PL/pgSQL SELECT INTO 失败均保留。详见 `docs/issue-cte-relation-scope-and-lexical-boundaries.md`。重复 CTE 名静默接受、多行同源 CTE 自连接错误、SELECT INTO 参数分割等已复现待修；全注册套件/native suite/PG18.6 differential 未跑。SQL-01/04、CAT-16、QRY-01/02/03/05 仍 partial；总账273保持22 complete、166 partial、70 unverified、15 deferred_by_user，require-complete 实测 exit 1。未 push，Actions保持关闭，用户跳过项不重启。

2026-10-06 CTE/derived/LATERAL composition 五项独立修复已提交：`98f9c978` 避免活动物化表/用户同名表冲突；`514b4caf` 按查询深度和 AST 界定 WHERE 函数预检查；`f2feaaea` 保留派生表别名与 CTE 限定星号；`4b2ff4f6` 跳过未填充物化视图占用的内部候选名；`5928ff7a` 将类型分析异常纳入协议边界并读取未填充视图的列元数据。最终优化构建与重复 up-to-date 检查通过，16 项专项/相邻/完整默认协议 E2E 通过；额外 DIV-14 两次因 fixture 遗留 1234ms 超时失败，独立 test commit `ff693582` 验证并恢复该设置后完整重跑通过，原失败记录保留（共17个最终通过的 E2E entry points）。六项 ledger unit 与三项文档/版本/兼容声明检查通过；未跑全注册套件、新 native suite 或 PG18.6 differential。详见 `docs/issue-materialized-query-composition.md`。仍有 CTE 名与列/输出别名同名的全局替换错误、compact FROM 因子边界和普通 comment/dollar-RHS WHERE 过滤问题，SQL-04/QRY-01/02/03 仍 partial。总账273：22 complete、166 partial、70 unverified、15 deferred_by_user；不 push，Actions文件保持禁用，用户跳过项仍 deferred。

2026-10-06 SQL-01/DML-03 follow-up source/test commit `9357d433`：两侧来源可解析但普通 JOIN 缺少 ON/USING 时，旧 AST 仍有效，隔离库实测 UPDATE 2 改值、DELETE 2 清空。现在 UPDATE/DELETE 发布 AST 前递归检查来源 JOIN 条件；CROSS/NATURAL 保留隐式连接语义，普通 JOIN 必须有 ON 或非空 USING。旧生产 parser object 的新增 native case 在 `FROM a JOIN b` 上失败；正式构建、与新生产 parser object 链接的 missing-source/P1 原生测试、UPDATE/DELETE 来源和 DML CTE 协议 E2E 通过。包括外层 CROSS 中隐藏的无条件 JOIN，逐错误验证 42601、无成功 command tag、全部目标行不变。此前 dml_semantics 原生套件在 ea7/208 组合通过，本 follow-up 未重跑该整项或完整注册套件/PG18.6 differential。完整语法、表达式分析及复杂来源仍缺，SQL-01/DML-03 仍 partial；总账273保持22 complete、166 partial、70 unverified、15 deferred_by_user。不 push。

2026-10-06 QRY-02/QRY-03 source/test commit `208f34d8`：FROM 的两处解析现保留 NATURAL INNER/LEFT/RIGHT/FULL 类型及可选 OUTER，LATERAL 左输入按实际保留侧/合并键映射。旧 NATURAL LEFT 输入返回 42601，旧解析器的新增 AST 类型断言失败；重建后的 parser_phase1 原生测试、正式构建、derived-type、join-type、SQL-literal 与 MERGE 协议 E2E 通过。覆盖 INNER、LEFT/RIGHT 保留行、FULL 的左右键独立 NULL 与裸键 coalesce、无公共列且一侧为空的 outer 形式及 typed 空输出；另验 UPDATE/DELETE 的 AST 类型、MERGE 外层 ON 保留与非法 NATURAL 语法控制。完整套件与 PG18.6 differential 未跑，任意 scope 和 LATERAL 外层裸列/star 等仍缺，QRY-02/QRY-03 保持 partial。

2026-10-06 SQL-01/DML-03 独立 source/test commit `ea7e46d9`：缺失/解析失败的 FROM/USING 来源曾被丢弃，语句退化为 target-only DML；隔离库旧版本的 `UPDATE ... FROM;` 实测 UPDATE 2 并改值，`DELETE ... USING;` 实测 DELETE 2 并清空。现拒绝发布缺失来源的 AST，DML bridge 显式声明 42601；第一次候选拒绝写入但 wire 为 XX000 的结果亦已修正。dml_missing_source_parser 原生、UPDATE/DELETE 来源协议与 DML CTE 协议、正式构建通过，协议逐错误验证全部目标行和值不变、无成功 command tag、后续合法 DML 正常。见 `docs/issue-dml-03-missing-source-parser.md`。完整 FROM grammar、任意 DML join tree、全套件和 PG18.6 differential 仍缺；SQL-01/DML-03 保持 partial。总账273仍22 complete、166 partial、70 unverified、15 deferred_by_user；不 push，Actions关闭，用户跳过项不重启。

2026-10-06 QRY-03 source/test commit `b42e4405`：普通 JOIN 的右表不写别名时，FROM-chain reader 原把 `USING` 消耗成隐式别名，导致合法 `JOIN table USING (id)` 返回 42601；现将 USING 保留为连接关键字。新增无别名 INNER、FULL、连续 USING 和后接 LATERAL 的协议回归，验证合并列顺序、结果行、列名、整数 OID 与 command tag；修复前 join-type E2E 在新增无别名用例实测失败 42601，修复后正式构建、join-type、derived-type、multijoin E2E 全通过。完整套件和 PG18.6 differential 未跑。外层 LATERAL 裸列/star、NATURAL outer 输入等仍待修复，QRY-02/QRY-03 保持 partial；总账273：22 complete、166 partial、70 unverified、15 deferred_by_user。不 push，Actions保持关闭。

2026-10-06 QRY-02/QRY-03 source/test commit `069889d3`：LATERAL 左输入现接受简单 base-table USING 和普通 NATURAL JOIN。物化查询显式保留每个关系的叶列，另按 JOIN 可见输出构造裸列映射；INNER/LEFT 取左键、RIGHT 取右键、FULL 对来源键按 NULL 位图 coalesce，限定的左右键保持各自的 NULL。旧左输入 USING 返回 42601；允许该语法后，裸相关 `id` 曾返回 42703。正式构建、derived-type、SQL-literal 与 multijoin E2E 通过；覆盖复合 USING/NATURAL、RIGHT/FULL 保留行、NULL 键、连续 FULL USING、裸合并键 LATERAL ON、空左输入、局部列优先级和 USING 后 CROSS 同名列的合法限定引用。完整套件及 PG18.6 differential 未跑。新无别名普通 USING 回归仍失败 42601，正单独修复；外层裸 `SELECT id` 仍 42703，`SELECT *` 暴露内部列/重复键，NATURAL outer + LATERAL 仍 42601。QRY-02/QRY-03 保持 partial，总账273：22 complete、166 partial、70 unverified、15 deferred_by_user，不 push。

2026-10-06 QRY-02/QRY-03 补验外层 LEFT JOIN 树与 `LEFT JOIN LATERAL ... ON` 组合，test-only commit `710671ef`：左树中的右侧行先作 NULL extension，随后 lateral `ON true` 仍返回 `id=6`、右侧 `label=NULL` 和 `next_id=7`；`python3 -m py_compile tests/derived_type_protocol_e2e_test.py` 与 `tests/derived_type_protocol_e2e_test.py` 通过。无源码改动；完整套件和 PostgreSQL 18.6 differential 未运行，总账状态不变，不 push。

2026-10-05 QRY-03 修复普通 `FULL JOIN` 省略 `OUTER` 时错误路由，source/test commit `63b772e2`：`FULL JOIN` 原未被单表对 JOIN 分派器识别，误走 INNER 分支并以 `42P01` 报 missing FROM-clause；现同时识别 `FULL JOIN` 与 `FULL OUTER JOIN`，并按实际 `JOIN` token 定位右表起始处，不再依赖固定关键字长度。新增对无匹配左行及右行的协议回归；正式构建、`tests/join_type_protocol_e2e_test.py`、`tests/derived_type_protocol_e2e_test.py` 和 `tests/sql_literal_preservation_e2e_test.py` 通过。完整套件、PG18.6 differential 与其它 FULL JOIN 复杂语法仍未验；QRY-03 仍 partial，总账 273：22 complete、166 partial、70 unverified、15 deferred_by_user，不 push。

2026-10-05 QRY-02/QRY-03 扩展 LATERAL 左输入到简单 base-table JOIN tree，source/test commit `cf317cd1`：`LEFT/RIGHT/FULL OUTER/INNER JOIN ... ON` 结果后接 LATERAL 原以 `42601` FROM syntax error 失败；现对简单叶子 base tables 解析别名/列映射，用完整查询执行器物化左侧结构化 rows 与 NULL bitmap，再逐行执行 LATERAL。协议回归覆盖 INNER 匹配 fan-out、LEFT 未匹配 NULL extension、RIGHT/FULL OUTER 的保留行、空左输入的 typed RowDescription；构建、derived-type、SQL-literal、join-type 和 multijoin E2E 均通过。USING/NATURAL 合并列映射、复杂/未知 scope、完整套件与 PostgreSQL 18.6 differential 未闭合；QRY-02/QRY-03 仍 partial，总账不变，不 push。

2026-10-05 QRY-02/QRY-03 补验 LATERAL 的 mixed-case quoted outer column，回归测试 commit `1a2e42b3`：在先前 alias 修复 `2080a994` 的基础上，新增 `"OuterAlias"."MixedId"` 同时出现在 LATERAL 标量 target 与外层 WHERE 的真实协议查询，验证值、列名和 INT OID；`python3 -m py_compile tests/derived_type_protocol_e2e_test.py` 与 `tests/derived_type_protocol_e2e_test.py` 通过。没有新增源码改动；仅覆盖该简单 quoted alias/column 路径，复杂 schema-qualified/nested scope、全套件与 PG18.6 differential 仍未验证，QRY-02/QRY-03 仍 partial，不 push。

2026-10-05 QRY-02/QRY-03 支持简单 LATERAL 左输入的双引号关系别名绑定，source/test commit `2080a994`：`FROM lateral_ident_left AS "OuterAlias" CROSS JOIN LATERAL (SELECT "OuterAlias".id + 1 ...)` 修复前以 `42P01` 报 missing FROM-clause entry，因为旧替换器跳过了双引号标识符；现按 SQL 标识符路径扫描并替换相关限定列，同时跳过字符串和注释。协议回归覆盖带引号的外层别名及结果 OID；`bash scripts/build.sh`、`tests/derived_type_protocol_e2e_test.py`、`tests/sql_literal_preservation_e2e_test.py` 通过。仅验证简单 quoted relation alias + unquoted column；quoted column、任意 schema-qualified/嵌套 LATERAL scope、完整套件和 PostgreSQL 18.6 differential 未验证；QRY-02/QRY-03 仍 partial；总账 273：22 complete、166 partial、70 unverified、15 deferred_by_user，不 push。

2026-10-05 QRY-02/QRY-03 修复连续简单 LATERAL 子查询导致的后端 100% CPU 循环及前一层合成列覆盖，source/test commit `6123c5b3`：`processDerivedTables()` 扫描第二个相邻 LATERAL 时反复重访同一括号位置；搜索游标现对每个跳过的子查询单调前进，普通 derived table 替换后重置扫描。链式物化时将前一临时表合成列映射到新组合 schema，避免 `x.first` 被误解析为第二层的 right 输出。修复前两步查询在协议超时前持续占满 CPU，单独推进游标后又观测到 `x.first=3`（应为2）；新增两行链式标量回归验证 `1→2→3`、`2→3→4`。`bash scripts/build.sh`、`tests/derived_type_protocol_e2e_test.py`、`tests/sql_literal_preservation_e2e_test.py` 通过。仅验证简单两步 FROM-less scalar chain；复杂相关链、完整套件和 PostgreSQL 18.6 differential 未完成，QRY-02/QRY-03 仍 partial；总账 273：22 complete、166 partial、70 unverified、15 deferred_by_user，不 push。

2026-10-05 QRY-02/QRY-03 扩展 LATERAL 的左输入为多个简单 base-table CROSS/comma 关系，source/test commit `e7a9d086`：此前两个 CROSS 输入后接 LATERAL 的测试以 `42601` 解析失败；现逐行构造左侧 CROSS 组合，对每个关系的限定列逐一绑定，裸相关列只在组合 schema 中唯一时绑定，并可在 INNER/LEFT LATERAL `ON` 中评估多个左关系引用。回归覆盖 CROSS、comma 和引用双方关系的 ON predicate；`bash scripts/build.sh`、`tests/derived_type_protocol_e2e_test.py`、`tests/sql_literal_preservation_e2e_test.py` 通过。非 CROSS 左侧 JOIN tree、table function、lateral chain、完整套件和 PostgreSQL 18.6 differential 未完成；QRY-02/QRY-03 仍 partial；总账 273：22 complete、166 partial、70 unverified、15 deferred_by_user，不 push。

2026-10-05 QRY-02/QRY-03 扩展 LATERAL 裸外层引用到带简单本地 base-table FROM 的子查询，source/test commit `e63e4e1e`：原 `SELECT r.label || payload FROM typed_lateral_right r WHERE r.id = l.id AND payload <> 'skip'` 以 `42703` 报 bare payload 不存在；现读取本地 base-table schema，保留局部列优先级，只把本地列集合中不存在且在单一左输入唯一的裸引用按类型替换，从而在 target 和 WHERE 中逐行求值。回归同时验证 `r.id`/`r.label` 仍是内层引用、外层 `payload` 正确绑定、NULL 筛选和过滤结果；CTE、derived/function FROM 等无法可靠确定本地列集合的形态不猜测。`bash scripts/build.sh`、`tests/derived_type_protocol_e2e_test.py`、`tests/sql_literal_preservation_e2e_test.py` 通过；多左关系、未知 FROM scope、quoted outer identifier、任意相关表达式/子查询和 LATERAL chain 仍缺，QRY-02/QRY-03 继续 partial；总账 273：22 complete、166 partial、70 unverified、15 deferred_by_user，不 push。

2026-10-05 QRY-02/QRY-03 补无自身 FROM 的 LATERAL 标量 target/WHERE 裸外层引用，source/test commit `40ef739a`：此前 `id + 10` 和 `WHERE id < 3` 均以 `42P01` 失败；现按表达式 AST 收集唯一裸左列引用，在每个外层行内用类型安全 literal 绑定 target scalar 与 WHERE，并只改写顶层 `AS` 别名，保留 CAST、引用符号和列列表分隔。协议回归覆盖数字算术、文本 CAST/拼接、单引号/空串/文本 `NULL`/SQL NULL、true/false/NULL WHERE 结果，以及全部被过滤时的零行 typed RowDescription；`bash scripts/build.sh`、`tests/derived_type_protocol_e2e_test.py`、`tests/sql_literal_preservation_e2e_test.py` 通过。只支持单一左关系且 lateral SELECT 无自身 FROM；多左关系、quoted outer identifier、任意相关子查询/表达式和 LATERAL chain 仍缺，QRY-02/QRY-03 继续 partial；总账 273：22 complete、166 partial、70 unverified、15 deferred_by_user，不 push。

2026-10-05 QRY-02/QRY-03 补 LATERAL 的布尔 `ON` 条件与 LEFT NULL extension，source/test commit `18fc748b`：原 `LEFT JOIN LATERAL (...) x ON true` 未被识别并以 `42P01` 报 relation missing；现对单一简单左表逐行物化右侧结果，按结构化值、类型和 NULL bitmap 求值 evaluator 支持的 boolean ON，INNER 按条件筛选，LEFT 在没有任何匹配（包括条件为 false/NULL）时生成右侧 SQL NULL。协议回归覆盖 LEFT `ON true` 多匹配、条件过滤、false/NULL preservation、INNER 筛选；`bash scripts/build.sh`、`tests/derived_type_protocol_e2e_test.py`、`tests/sql_literal_preservation_e2e_test.py` 通过。完整多左关系/任意 JOIN tree、LATERAL chain、table function 和更一般相关引用仍缺，QRY-02/QRY-03 继续 partial；总账 273：22 complete、166 partial、70 unverified、15 deferred_by_user，不 push。

2026-10-05 QRY-02/QRY-03 补 LATERAL 的裸外层列投影，source/test commit `c7447f26`：`CROSS JOIN LATERAL (SELECT id AS outer_id) x` 中无限定的 `id` 原返回 `42P01`；当子查询无自身 `FROM` 时，直接列目标现在按唯一左侧列绑定，并用显式类型转换保留来源 OID、文本值、SQL NULL 和空左侧输入的 RowDescription。新增整数、NULL、含单引号文本、空左表协议回归；`bash scripts/build.sh`、`tests/derived_type_protocol_e2e_test.py`、`tests/sql_literal_preservation_e2e_test.py` 与 `git diff --check` 通过。此项不代表完整 LATERAL：表达式/WHERE 中裸外层引用、含内层 FROM 的外层解析、多左侧关系和 table function 等仍未完成，QRY-02/QRY-03 继续 partial；总账 273：22 complete、166 partial、70 unverified、15 deferred_by_user，不 push。

2026-10-05 QRY-03 多表 JOIN 支持 alias-qualified `alias.*` 展开，source commit `d7389c77`、多列协议回归 commit `93951ac3`：LEFT JOIN 链的 `SELECT b.*` 原报 `42703 column "b.*" does not exist`；现在按所限定关系的 schema 原序展开所有列，保留重复列名、类型 OID 与 NULL bitmap，不把 USING 合并输出误当成限定表 star。协议回归验证单列 NULL-extension，以及三列 `id/a_id/label` 顺序、INT/TEXT OID 和实际 NULL；`scripts/build.sh`、`tests/join_type_protocol_e2e_test.py`、`tests/multijoin_e2e_test.py` 通过。完整 row expansion、schema-qualified relation stars 与更一般 join-tree star 语义仍未闭合，QRY-01/QRY-03 仍 partial；总账 273：22 complete、166 partial、70 unverified、15 deferred_by_user。

2026-10-05 QRY-03 多表 JOIN 可按 target list 中已投影的同一表达式排序，source/test commit `cd53df9d`：`SELECT a.id + b.val AS total ... ORDER BY a.id + b.val DESC` 原以 0A000 拒绝；现在按投影表达式的大小写不敏感、trim 后文本匹配，复用已计算的投影值与结果类型排序，不重复求值。三表降序计算表达式 regression、`ORDER BY 1`、别名及 NULLS FIRST 现通过；最终 `scripts/build.sh`、`tests/join_type_protocol_e2e_test.py`、`tests/multijoin_e2e_test.py` 通过。排序表达式必须与 target-list expression 文本对应；任意未投影 ORDER BY expression、任意语法等价表达式、collation/stable tie/top-N 仍未闭合，QRY-03/QRY-10 仍 partial；总账 273：22 complete、166 partial、70 unverified、15 deferred_by_user。

2026-10-05 QRY-03 多表 JOIN 投影支持简单 CASE，source/test commit `de98eddb`：`CASE WHEN a.id = 1 THEN b.val ELSE c.id END` 原以 0A000 拒绝；现在校验 switch/WHEN/THEN/ELSE 所有列引用，在 joined row context 中执行、推断合并结果类型并发布协议 OID。三表 CASE 条件命中/未命中分支、alias、排序与 typed result 已覆盖；CASE 的 E2E 在改前报 0A000，改后 `scripts/build.sh`、`tests/join_type_protocol_e2e_test.py`、`tests/multijoin_e2e_test.py` 通过。复杂/任意 CASE、SRF、聚合/窗口、完整 target list 与 PG18.6 differential 仍未完成，QRY-01/QRY-03 仍 partial；总账 273：22 complete、166 partial、70 unverified、15 deferred_by_user。

2026-10-05 QRY-03 多表 JOIN 投影现可求值 evaluator 支持的标量函数调用，source/test commit `1ef35962`：`abs(a.id - b.val) AS distance` 原被所有 FunctionCallExpr 统一拒绝；现在普通函数参数递归绑定并在每个 join row 的 typed/NULL-aware 上下文中求值，函数别名、结果 OID 与 `ORDER BY 1` 保留；常用 COUNT/SUM 等聚合、窗口及 FILTER/within-call ORDER BY 仍显式拒绝而不按逐行标量误算。`scripts/build.sh`、`tests/join_type_protocol_e2e_test.py`、`tests/multijoin_e2e_test.py` 通过，COUNT(*) 负向控制返回 0A000。CASE、SRF、聚合/窗口、完整 QRY-01/QRY-03 与 PG18.6 differential 仍未完成；总账 273：22 complete、166 partial、70 unverified、15 deferred_by_user。

2026-10-05 QRY-03 支持多表 JOIN 简单标量表达式投影，source/test commit `124bc278`：三表链上的 `a.id + b.val AS total` 原以 `0A000` 被拒绝；现在受限 unary/binary/literal/cast 表达式在 join 与 WHERE 之后基于带类型及 NULL bitmap 的行上下文求值，发布表达式 OID/alias/NULL，`ORDER BY` 输出位置使用实际投影结果排序。协议回归覆盖整数算术、第三表投影、NULL-extended 输入的 NULL 传播、`ORDER BY 1`/`ORDER BY ... NULLS FIRST`；`scripts/build.sh`、`tests/join_type_protocol_e2e_test.py`、`tests/multijoin_e2e_test.py` 通过。函数调用、CASE、SRF、聚合、复杂 target list 与完整 PG18 differential 仍未完成，QRY-01/QRY-03 仍 partial；总账 273：22 complete、166 partial、70 unverified、15 deferred_by_user。

2026-10-05 QRY-03 修复 JOIN 哈希键把值格式误当语义，source/test commit `3fef4f7d`：存储层过去按原始显示文本建 INNER/LEFT/RIGHT hash key，`NUMERIC` 的 1.0 与 1.00 因 key 不同漏掉本应相等的 JOIN 行。现在三种 join path 都用类型化 canonical key 做候选匹配，同时保留行原始显示值；协议回归覆盖 INNER/LEFT/RIGHT/FULL USING 与显式 ON、结果值、列名、OID 和行数，关键 USING 用例在修复前实测为 0 行。`scripts/build.sh`、`tests/join_type_protocol_e2e_test.py`、`tests/multijoin_e2e_test.py` 通过。完整套件及 PG18.6 differential 未跑（reference preflight 仍是 17.2）；未证明所有跨类型、collation 或 timestamp JOIN equality，QRY-03 仍 partial。总账 273：22 complete、166 partial、70 unverified、15 deferred_by_user。

2026-10-05 QRY-03 增加 `USING`/`NATURAL` join 输出语义，source/test commit `fd79875a`：单 JOIN 和链式 JOIN 现在为 USING 列生成 SQL 合并输出，保留 `SELECT *` 的列顺序、裸 USING 列引用和限定后的原表列引用；复合 USING 键、LEFT/RIGHT/FULL 链的 NULL extension 与 FULL 合并键 coalesce 有协议回归。NATURAL 有公共列时按共同列合并；无公共列时按笛卡尔连接处理，并验证 outer 形式的保留侧。旧实现的单 USING 曾报 missing ON，链式 USING 曾报 42601。`scripts/build.sh`、`tests/join_type_protocol_e2e_test.py`、`tests/multijoin_e2e_test.py` 均通过；完整套件和 PostgreSQL 18.6 differential 未运行（既有 reference preflight 显示 17.2）。Quoted USING identifier、表达式/任意嵌套/lateral 等完整语义仍未实现，QRY-03 与 OPT-02 仍 partial。总账 273：22 complete、166 partial、70 unverified、15 deferred_by_user；不 push，Actions 保持禁用。

2026-10-05 QRY-03/OPT-02 修复多表 JOIN `ON` conjunction 丢行，source commit `856fe079`、RIGHT/FULL 回归 commit `65718c2b`：三表查询 `ON a.id = b.a_id AND b.val = 1` 原被按首个 `=` 切成单一谓词，残余文本被当作列名并静默返回空集。现在分离 top-level `AND`，用一个跨关系等值条件作 hash key，其余受支持比较保留为 storage `ON` filter；inner 重排只在依赖关系已进入输入后应用，outer 链仍按书写顺序把残余条件作用在对应 join 边、在 NULL extension 前求值；其他表达式显式拒绝。`scripts/build.sh`、`tests/join_type_protocol_e2e_test.py`（inner 重排、延后依赖谓词、LEFT/RIGHT/FULL NULL extension）和 `tests/multijoin_e2e_test.py` 通过。QRY-03/OPT-02 仍 partial，完整套件与 PG18.6 differential 未跑。总账 273：22 complete、166 partial、70 unverified、15 deferred_by_user。

2026-10-05 OPT-05 修复 join cost GUC 被小表启发式覆盖，source/test commit `61c8bc57`：`enable_nestloop=off` 时基础代价先把 Nested Loop 置为不可竞争，但统计选择率修正又将其覆盖为有限代价，随后 `<50` 小表捷径无条件选 NLJ。4×3 两表且均已 ANALYZE 的 planner 回归在修复前因拿到 `NestedLoopJoinOp` 而失败；现在统计修正只作用于仍可用的 NLJ，小表捷径也要求 NLJ 仍是候选，因此可用 Hash Join 被选中。`scripts/build_one_test.sh planner_runtime_stats_test`（红/绿）、`scripts/build_one_test.sh cost_model_test`、`scripts/build.sh` 均通过。未跑完整suite或PG18.6 differential。OPT-05 仍 partial：selectivity support、完整类型/operator/collation aware cost、统计失效等仍未实现。总账 273：22 complete、165 partial、71 unverified、15 deferred_by_user。

2026-10-05 OPT-01 审查：`PlanContext` 加 `buildSelectPlan()` 返回单个 `OpPtr` 计划树，没有可比较的 relation/path 集合或参数化路径；`EquivalenceClass`/`PathKey` 只是轻量 struct。pathkey overload 丢弃 `eqClasses`，识别出可排序 index 后仍保留 `SortOp`（当前实现内有明确 safe-fallback `break`），因此只是未生效的接口而不是 PostgreSQL 式 path planner。`tests/eq_class_pathkey_test.cpp` 只在空表上执行、未断言计划节点或实际有序数据，不能证明索引排序或等价类传播。仅审查、无生产改动；OPT-01 从 unverified 调整为 partial，架构重做仍未实现，详见 `docs/issue-opt-01-path-planner-audit.md`。总账 273：22 complete、165 partial、71 unverified、15 deferred_by_user。

2026-10-05 VAC-03 部分修复，source/test commit `09611ff0`：`VACUUM (ANALYZE)` 原先被接受却走普通 vacuum 路径，不生成/刷新统计信息；`FULL` 选项也可能未触发表重写；`FREEZE` 被静默忽略，事务块内执行亦未拒绝。现在解析 parenthesized/legacy 维护选项，ANALYZE 实际刷新统计、FULL 调用重写路径并显式传播失败，FREEZE 以 `0A000` 拒绝，事务块中的 VACUUM 以 `25001` 拒绝；补充关系不存在、参数和 verbose 摘要处理。`scripts/build.sh`、`python3 tests/legacy_forced_analyze_protocol_e2e_test.py`、`scripts/build_one_test.sh vacuum_full_test`、`git diff --check` 通过；测试覆盖括号及旧式 ANALYZE、`ANALYZE = true`、统计行数/EXPLAIN估算、FREEZE与事务拒绝、FULL 文件收缩及数据保留。完整注册套件和 PG18.6 differential 未跑。VAC-03 仍 partial：FULL 仍非事务性原子 relation swap，crash consistency 未证明；FREEZE 与 VACUUM progress view 未实现，VERBOSE 输出也非完整 PostgreSQL counters。总账 273：22 complete、164 partial、72 unverified、15 deferred_by_user。

2026-10-05 WAL-06 为 SP-GiST sidecar 增加 checksum，source/test commit `068623bc`：新建 `.spgist` 使用固定宽度 RID/IEEE-754 坐标 V2 记录与 CRC32C，在线完整校验后构造查询索引；CRC、格式或记录验证失败时回退 heap，V1 文本仍兼容读取并列为 unchecked。只读 checksum verifier 扫描 cluster/tablespace `.spgist`，报告 checked/unchecked 数，只校验 signature/version/exact count/CRC，不验证点坐标语义或索引拓扑。`specialized_index_dml_test` 覆盖 V1、带旧 CRC 的有效坐标损坏后 heap fallback、畸形 sidecar fallback；`scripts/build.sh`、checksum E2E 的 SP-GiST signature/count/payload corruption、只读快照通过。未跑完整注册套件或 PG18.6 differential。WAL-06 仍 partial：V1 sidecar、catalog/FSM/VM 等 metadata 仍未统一 checksum；enable/disable/rewrite/progress 与离线语义验证未实现；TDE专项仍 deferred。总账 273：22 complete、163 partial、73 unverified、15 deferred_by_user。

2026-10-05 WAL-06 为 GiST sidecar 增加 checksum，source/test commits `64978375`, `7b210c05`：旧 `.gist` 文本记录无完整性校验，翻转成仍有效的范围值可静默改变查询候选；新建索引改用长度前缀二进制 V2 + CRC32C，在线先验 checksum，损坏时回退 heap，V1 仍可读并列为 unchecked。离线校验器增加 cluster/tablespace `.gist` 发现与 checked/unchecked 计数，仅验证签名、版本、count bound 和 CRC，不声称证明 range 语义或 PostgreSQL GiST tree。`scripts/build_one_test.sh gist_range_search_test`（有效范围位翻转 fallback、V1兼容、畸形 fallback）、`scripts/build.sh`、checksum E2E（magic/payload 损坏、合法 CRC 搭配越界 count、tablespace V1 分类、只读快照）通过。未跑完整注册套件或 PG18.6 differential。WAL-06 仍 partial：GiST V1、SP-GiST、旧索引格式及 catalog/FSM/VM 等 metadata 仍未统一 checksum；TDE专项仍 deferred。总账 273：22 complete、163 partial、73 unverified、15 deferred_by_user。

2026-10-05 WAL-06 修复 cold-cache 下畸形 SP-GiST sidecar 导致的静默漏查，source/test commit `d27eda0f`：此前没有内存缓存时，SP-GiST 文件解析失败会直接返回空结果；现在畸形文件走 heap scan fallback。新增测试先破坏 `.spgist` 文件，再用全新 `StorageEngine` 查询并断言命中真实 heap row。`scripts/build_one_test.sh specialized_index_dml_test` 与 `scripts/build.sh` 通过。该修复只覆盖解析失败/畸形文件，不检测仍可解析的位翻转，也没有为 SP-GiST 增加 checksum；完整注册套件和 PG18.6 differential 未跑。WAL-06 仍 partial；总账 273：22 complete、163 partial、73 unverified、15 deferred_by_user。

2026-10-05 WAL-06 扩展 BRIN sidecar 完整性覆盖，source/test commit `16b72b0a`：BRIN V1 原以 native-endian 保存 range summaries 且没有 checksum，位翻转可改变候选范围；新建索引使用 portable little-endian V2+CRC32C，查询端先验校验，旧 V1 仍可读并被标为 unchecked。`--verify-data-checksums` 现在扫描 cluster/tablespace `.brin`，单列 V2 checked 与 V1 unchecked 计数；校验器只验证头、range count 边界和整体 CRC，不声称证明 summary 语义。`scripts/build.sh`、`scripts/build_one_test.sh gin_brin_index_test`、checksum E2E（BRIN V2 corruption、tablespace V1 分类）、gap ledger checker 通过。完整注册套件和 PG18.6 differential 未跑。WAL-06 仍 partial：V1 BRIN、GIN、Hash/Bloom/B+Tree 旧格式仍 unchecked，离线 verifier 不解析 B+Tree 拓扑、GIN postings 或 BRIN ranges，GiST/SP-GiST 与多类 metadata 尚无统一 checksum；TDE 安全审计仍 deferred。总账 273：22 complete、163 partial、73 unverified、15 deferred_by_user。

2026-10-05 WAL-06 修复 GIN 空白键丢失并加入 sidecar checksum，source/test commit `f76809b6`：旧 `.gin` 以空格分隔 key 与 RID，JSON/array 中合法的 `"hello world"` 等 key 会无法表示并静默漏查；新 V2 改为长度前缀二进制 key/posting 与 CRC32C trailer，旧 V1 保持可读并由离线 verifier 标为 unchecked。`--verify-data-checksums` 现扫描 cluster/tablespace 的 `.gin`，验证 V2 magic/version/count 边界与 checksum 并报告 V1/V2 数量。正式 `scripts/build.sh`、`scripts/build_one_test.sh gin_brin_index_test`（空格键、checksum 损坏拒绝、V1 兼容）、checksum E2E（GIN V2 corruption、tablespace V1 统计）、gap ledger checker 与 `git diff --check` 通过。完整注册套件和 PG18.6 differential 未跑。WAL-06 仍 partial：GIN V1、旧 Hash/Bloom/B+Tree 格式仍 unchecked，离线 verifier 不解析 B+Tree 拓扑或 GIN postings，GiST/SP-GiST/BRIN 与 catalog/schema/FSM/VM 等 metadata 尚无统一 checksum，也无在线验证/重写流程；TDE 安全审计仍按用户要求 deferred。总账 273：22 complete、163 partial、73 unverified、15 deferred_by_user。

2026-10-05 WAL-06 增加 Bloom `.bidx` 完整性和耐久发布，source/test commit `b32ab185`：新 sidecar 使用 `BLM2` magic 与完整 little-endian payload 的 CRC32C trailer，loader 在解析 count 前验证；旧 `BLM1` 继续兼容读取且离线扫描标为 unchecked。保存路径从固定 `.tmp`、未 fsync 的 ofstream/rename 改为共享 atomic writer，文件与父目录均 fsync。离线 verifier 以只读/no-follow 发现 cluster/tablespace 中 `.bidx`，统计新格式 checked 和 `BLM1` unchecked。正式 `bash scripts/build.sh`、独立 Bloom checksum/BLM1/fsync-failure-retry 测试、完整 `bloom_index_test`、覆盖 `.bidx` 损坏及 tablespace legacy 的 `checksum_verification_e2e_test.py`、总账检查均通过。未跑完整注册套件或 PG18.6 differential；TDE安全审计仍按用户要求deferred。WAL-06仍partial：Bloom `BLM1`、Hash V1、旧 B+Tree `0xC551`/zero-marker仍无可靠 checksum，未解析B+Tree拓扑，GIN/GiST/SP-GiST/BRIN与catalog/schema/FSM/VM等metadata仍无统一校验，也没有enable/disable/rewrite/progress工具和在线全cluster验证；详见`docs/issue-wal-06-index-checksum-coverage.md`和`docs/PACKAGING.md`。总账273：22 complete、163 partial、73 unverified、15 deferred_by_user。

2026-10-05 WAL-06 增量修复 B+Tree 页交换绕过 checksum 的问题，source/test commit `2685454b`：此前 `0xC551` CRC 只覆盖页内容，两个完整页交换后校验仍有效，可能导致静默查找 miss。新 `0xC552` 格式将物理 block number 以固定小端编码纳入 CRC32C，header/page 首次载入均校验；保留 `0xC551` 内容校验兼容，旧 zero-marker 页仍按未校验处理，REINDEX 新文件使用页号绑定格式。修复前 page-swap 回归得到错误的 NotFound，修复后启动时拒绝损坏页；旧格式fixture可读。`scripts/build_one_test.sh bptree_topology_corruption_test`、`bptree_concurrency_test`、`bash scripts/build.sh` 和 crash matrix 12/12通过。full suite/PG18.6 differential未跑。WAL-06仍partial：旧索引需 REINDEX 才有页号绑定，Hash/Bloom/GIN/GiST/SP-GiST/BRIN及catalog/schema/FSM/VM等元数据仍无统一校验，离线工具仍只扫描heap family，也没有enable/disable/rewrite/progress工具；详见`docs/issue-wal-06-index-checksum-coverage.md`和`docs/PACKAGING.md`。总账273：22 complete、163 partial、73 unverified、15 deferred_by_user。

2026-10-05 WAL-06 增量修复 B+Tree 索引页缺少完整性检查的问题，source/test commit `93addab7`：原节点只验结构和排序，键区位翻转可造成静默查找 miss。新建及 REINDEX 新格式在每个4KiB页尾写CRC32C，并在buffer pool首次载入校验；旧zero-marker索引仍兼容读取但不声称已校验。`bash scripts/build.sh`、直接编译运行`bptree_topology_corruption_test`（翻转合法leaf key被拒、旧拓扑fixture仍可读）、`bptree_concurrency_test`以及改动后 crash matrix 12/12通过。full suite/PG18.6 differential未跑。WAL-06仍partial：未重建旧索引、Hash/Bloom/GIN/GiST/SP-GiST/BRIN及catalog/schema/FSM/VM等元数据仍无统一校验，离线工具仍只扫描heap family，也没有enable/disable/rewrite/progress工具；详见`docs/issue-wal-06-index-checksum-coverage.md`和`docs/PACKAGING.md`。总账273：22 complete、163 partial、73 unverified、15 deferred_by_user。

2026-10-05 WAL-05 修复真实 crash-recovery 启动崩溃，source/test commit `a7c15da5`：修正 crash matrix 的数据目录/模式/进程 PID 后，旧版4个 mid-transaction 重启均 exit 139；调用栈定位到全局 `StorageEngine` 在跨翻译单元静态初始化期运行恢复，遍历尚未完成动态初始化的活动事务 `std::set`。事务registry mutex/set/map 改为函数局部静态。`bash scripts/build.sh`、`bash scripts/build_one_test.sh redo_crash_recovery_test`通过；真实进程 `SIGKILL` 矩阵12/12通过。TDE组合仅为crash集成测试，未审计加密安全。未跑全注册suite或PG18.6 differential。WAL-05仍partial： before-image undo/replay 与 redo-based recovery、steal/no-force、并发checkpoint和所有写入/断电窗口的一致性尚未证明，详见`docs/issue-wal-05-startup-recovery-crash-matrix.md`。总账273：22 complete、163 partial、73 unverified、15 deferred_by_user。

2026-10-05 WAL-04 审计：PITR能按inclusive epoch撤销目标后的committed insert/update并durable fork新numeric timeline；`recovery_integrity_test`对malformed txn/heap/index WAL及unsafe index path fail-closed，timeline archive专项也通过。未实现restartpoint、hot-standby snapshot/recovery conflict、timeline history chain与promotion状态机。仅审计、无代码改动；full suite/PG18.6 differential未跑。WAL-04从unverified转partial，见`docs/issue-wal-04-standby-and-timeline-audit.md`。总账273：22 complete、162 partial、74 unverified、15 deferred_by_user。

2026-10-05 WAL-03 审计：`checkpoint_test`通过，覆盖buffer WAL barrier、活动事务阻止checkpoint、extent中断恢复、事务scope writeback及sidecar/WAL checkpoint LSN一致。实现会flush已加载cache、记录并fsync checkpoint WAL、原子写timestamp/max xid/LSN sidecar、归档且仅截断checkpoint前已archive segment。仍缺PG redo horizon、完整control file/checkpoint completion协议与dirty-buffer节流/调度；未修改代码，full suite/PG18.6 differential未跑。WAL-03从unverified转partial，详见`docs/issue-wal-03-checkpoint-audit.md`。总账273：22 complete、161 partial、75 unverified、15 deferred_by_user。

2026-10-05 WAL-02 审计：本地 WAL 已实现 CRC32C、8-byte 对齐、跨16MiB文件的连续 record I/O、按 LSN 范围 fsync/group commit、switchWal zero padding、归档保护回收和 page-image 子集；`wal_basic_test`、`redo_crash_recovery_test`、`wal_full_page_write_test`、`wal_truncate_test`、`wal_timeline_archive_test`均通过。跨 segment 仍没有 PostgreSQL WAL page header/continuation record，record compression与完整并发插入/FPI协议缺失。未发现新损坏 bug或修改代码；未跑full suite或PG18.6 differential。WAL-02从unverified分类为partial，详见`docs/issue-wal-02-insertion-segments-audit.md`。总账273：22 complete、160 partial、76 unverified、15 deferred_by_user。

2026-10-05 WAL-01 审计确认 WAL 已覆盖 heap before/after page image、BTree/hash whole-file image、transaction、checkpoint、SMGR truncate 的部分路径；`wal_basic_test`、`redo_crash_recovery_test`、`wal_full_page_write_test` 通过。恢复重放仍只应用 heap/index images；catalog WAL 只有对象操作描述，FSM/VM、TOAST、sequence、multixact、standby 等无完整 resource-manager redo。TOAST 提交前落盘和特殊索引提交时重建是局部替代机制，不等于完整 WAL。未修改代码，完整 suite 与 PG18.6 differential 未运行。WAL-01 从 unverified 分类为 partial，见 `docs/issue-wal-01-resource-manager-coverage-audit.md`。总账273：22 complete、159 partial、77 unverified、15 deferred_by_user。

2026-10-05 STO-06 审计确认当前 TOAST 是自定义 `__TOAST__<id>` marker + sidecar chunks/B+Tree，zlib 压缩仅在变小后保留；缺少 PostgreSQL varlena/external pointer、列级 storage strategy、可配 target、PGLZ/LZ4 与 dedup。现有 TOAST/VM-index consistency、snapshot-safe vacuum、失败清理等专项通过；未证实新的数据损坏错误，因此本次只更新审计状态，不声称修复这些兼容差距。全量 suite 未在此 revision 重跑，无 PG18.6 runtime differential。STO-06 仍 partial，见 `docs/issue-sto-06-toast-format-audit.md`。未push、Actions禁用、安全/TDE用户跳过项保持deferred。总账273：22 complete、158 partial、78 unverified、15 deferred_by_user。

2026-10-05 STO-05 修复简化 VACUUM 仅凭 line-pointer 状态就错误设置 all-visible 的问题：旧 REPEATABLE READ 快照仍需旧 tuple 版本时，回归确认 VACUUM 会发布错误 VM 位。由于此路径没有 visibility-horizon/OldestXmin 证明，现在保守清除 all-visible；定向回归旧实现失败、修复后通过，生产构建与 `parallel_vacuum_test` 通过。VM 当前没有查询/index-only consumer，因此不声称有当前查询结果变化。无全量套件重跑或 PG18.6 runtime differential。STO-05 仍 partial：FSM/VM crash rebuild、持久性、all-frozen、可见性 horizon 与 index-only 集成未完成，详见 `docs/issue-sto-05-vacuum-visibility-horizon.md`。代码/test commit `9a29e99a`；未push、Actions禁用、安全/TDE用户跳过项保持deferred。总账273：22 complete、157 partial、79 unverified、15 deferred_by_user。

2026-10-05 STO-04 修复 `BufferPool::invalidateAll()` 遗失仍被调用者持有的 pin：单帧池复现了 invalidate 后 fetch 另一页会覆盖旧指针，旧 unpin 还可能释放新页 pin。现将仍 pinned 的映射转为 orphan frame，最后一次 unpin 后才回收；新增 `tests/buffer_pool_invalidate_all_pins_test.cpp`，旧代码失败、修复后通过。`bash scripts/build.sh`通过。注册套件中461个C++测试全部通过；203个E2E有202个通过，唯一失败是`div14_feature_gate_test.py`的服务连接意外关闭，独立立即重跑通过，因此全量脚本如实记为exit 1。无PG18.6 runtime differential。STO-04仍partial：单metadata mutex、无content lock、prefetch、bulk/ring策略及自动ResourceOwner pin清理；详见`docs/issue-sto-04-buffer-invalidation-pins.md`。生产commit `019e5ee7`；未push、Actions禁用、安全/TDE用户跳过项保持deferred。总账273：22 complete、156 partial、80 unverified、15 deferred_by_user。

2026-10-04 第997项修复PostgreSQL wire与交互CLI中`statement_timeout`未中断执行的问题：行锁基线从4秒socket超时收敛为57014；Simple Query按语句计时，Extended Query计时从首个Parse/Bind/Execute/Describe消息到Execute或Sync完成；Parse停顿超时、Sync恢复、显式事务E/25P02及rollback恢复I、CLI超时后继续下一条SELECT均有回归。COPY FROM空闲及部分明文帧读取受deadline约束，超时发57014；遇到未完整帧则断开并验证回滚，CancelRequest可中断等待下一条CopyData；真实OpenSSL 3.5.5 TLS E2E验证COPY FROM空闲可恢复，单发TLS record头停顿则按deadline报57014并关闭。COPY TO输出改为deadline-aware非阻塞TCP写；受限接收窗口下未读取的多兆结果在超时后使backend退出active并断开。生产commit `9d13355b`、`aa904b22`、`78e0a0d7`、`57422dbf`、`a9b662e2`；TLS构建、TLS专项、完整`postgres_protocol_test.py`、COPY/CLI/pg_stat_activity回归通过。普通frontend读取、TLS COPY以外输出及其他阻塞socket I/O、非协作路径和完整ResourceOwner cleanup仍缺，因此OPT-17保持partial。完整注册suite首次发现两项旧`pg_stats` fixture错误查询已fail-closed的目录；更新后于`525116eb`重跑，退出0，460个C++和203个实际执行的E2E全部通过，另一个TLS E2E因默认stub按设计skip。无PG18.6 runtime differential；详见`docs/issue-997-statement-timeout-cooperative-cancel.md`和第989项补记。未push、Actions禁用、安全/TDE用户跳过项保持deferred。总账273：22 complete、152 partial、84 unverified、15 deferred_by_user。

2026-10-04 第996项核实CAT-01目录目前是CatalogManager内存缓存加每类单独CSV `.cat` 文件，OID计数器/空闲OID另存；`persistAll`会原子替换单个文件，但无heap tuple/WAL/MVCC、无多目录事务原子提交。catalog service/persistence failure/name resolution隔离测试通过；一个storage snapshot测试带有heap allocator close警告且不证明catalog MVCC。该项仅从unverified修正为partial，没有代码改动；不声称全套或PG18.6 runtime oracle/diff。详见`docs/issue-996-catalog-not-mvcc-audit.md`。CAT-01架构仍未完成；未push、Actions禁用、安全/TDE跳过项保持deferred。总账273：22 complete、151 partial、85 unverified、15 deferred_by_user。

2026-10-04 第995项复核`pg_stat_activity`旧renderer：实际锁等待证明普通用户可读另一会话的`PRIVATE_ACTIVITY_MARKER`，并且旧路径忽略投影/过滤且列类型全错。PG18 view为22列；当前只提供准确typed `pid/datname/usename/state/query`子集，对query实施本人/superuser/`pg_read_all_stats`可见性；并发隐私专项、Simple/Extended类型、完整协议、pg_settings、DIV-14、catalog SQLSTATE及生产构建通过。生产代码commit `9b3a7272`，本人可见性回归commit `fb01e1ec`。query_id、时间、wait、client、backend等仍缺，MON-04仅partial；无PG18.6 runtime oracle/diff，未跑完整注册suite。详见`docs/issue-995-pg-stat-activity-privacy.md`。未push；Actions禁用；安全/TDE跳过项保持deferred。总账273：22 complete、150 partial、86 unverified、15 deferred_by_user。

2026-10-04 第994项复核`pg_settings`旧renderer：它忽略投影/过滤，只返三列text且Extended Describe为NoData；官方PG18文档定义17列。代码/测试commit `d4ab5852`现只承诺准确的`name/setting/unit`typed子集，执行WHERE和LIMIT/OFFSET，返回OID25及unit SQL NULL；SELECT *、已知未实现列和复杂query fail-closed，unknown column仍42703。Simple/Extended E2E、完整协议、DIV-14、catalog SQLSTATE及生产构建通过；未声称18.6 runtime oracle/diff，未跑完整注册suite。CAT-03仍partial。详见`docs/issue-994-pg-settings-typed-subset.md`。未push；Actions禁用；安全/TDE跳过项保持deferred。总账273：22 complete、149 partial、87 unverified、15 deferred_by_user。

2026-10-04 第993项修正`pg_roles`四列text renderer冒充完整系统view的问题：PG18视图有13列，旧路径不遵循projection/filter。现限定目录及无同名用户relation的未限定查询返回0A000；`SHOW USERS/ROLES`、底层角色API及同名普通表/视图路径不变。生产构建、catalog SQLSTATE E2E、pg_class E2E、`div14_feature_gate_test.py`通过；官方PG18文档核schema，不声称18.6 runtime oracle；未跑完整注册suite。CAT-03仍partial。详见`docs/issue-993-pg-roles-view-fail-closed.md`。未push；Actions禁用；安全/TDE跳过项保持deferred。总账273：22 complete、149 partial、87 unverified、15 deferred_by_user。

2026-10-04 第992项修正`pg_type`/`pg_enum`不可信SQL目录输出：旧`pg_type`仅返回5个text列，PG18目录实际32列；`pg_enum`路径也忽略投影/过滤，且不报告列类型。现限定查询与不存在同名用户relation时的未限定查询均fail-closed为0A000，同名表/视图和底层enum DDL保留。生产构建、catalog SQLSTATE E2E、pg_class E2E及完整`postgres_protocol_test.py`通过；未跑完整注册suite。PG18官方文档核schema，不声称18.6 runtime oracle。CAT-03仍partial。详见`docs/issue-992-pg-type-enum-query-fail-closed.md`。未push；Actions禁用；安全/TDE跳过项保持deferred。总账273：22 complete、149 partial、87 unverified、15 deferred_by_user。

2026-10-04 第991项修正`pg_class`星号投影将七列子集冒充完整PG18目录的问题：当前schema共34列；现`SELECT *`及已知未实现列为0A000，未知列仍42703。生产构建、Simple/Extended pg_class E2E及catalog SQLSTATE E2E通过；官方PG18文档核schema，本机运行参考为17.2，不声称18.6 runtime oracle。CAT-03仍partial。见`docs/issue-991-pg-class-incomplete-projection.md`。未push；Actions禁用；安全/TDE跳过项保持deferred。总账273：22 complete、149 partial、87 unverified、15 deferred_by_user。

2026-10-04 第990项修正CAT-03的`pg_namespace`失真SQL路径：旧查询只返3个text列、暴露静态`pg_temp_1`且没有`nspacl`；现schema未完整前对限定名及未限定缺失用户表返回0A000。生产构建、catalog/pg_class协议E2E通过，同名用户表回归通过。官方PG18文档核schema，本机PG参考为17.2，不声称18.6 runtime oracle。CAT-03继续partial；详见`docs/issue-990-pg-namespace-shape-fail-closed.md`。未push；Actions禁用；安全/TDE跳过项继续deferred。总账273：22 complete、149 partial、87 unverified、15 deferred_by_user。

2026-10-04 第989项修正CAT-03中`pg_stats`与`pg_statistic`共用错误schema：旧wire查询将两者都描述为8个text列；现因缺少分离typed schema/权限语义而对限定名及未限定缺失用户relation返回0A000。底层统计API保持可用；`bash scripts/build.sh`、catalog与pg_class协议E2E、`pg_stats_test`通过。PG18官方文档核schema，本机PG参考为17.2，不声称18.6 runtime oracle；CAT-03仍partial。详见`docs/issue-989-pg-stats-shape-fail-closed.md`。未push；Actions禁用；安全/TDE跳过项仍deferred。总账273：22 complete、149 partial、87 unverified、15 deferred_by_user。

2026-10-04 第986项复核SQL-14：没有query-tree deep copy、rule rewrite runtime、权限标记传播或rewrite依赖失效。第983项`div14_feature_gate_test.py`已验证RULE和EVENT TRIGGER在PG/extended mode都按0A000拒绝且不产生伪兼容对象，因此SQL-14从unverified改partial但未完成；CAT-19仍独立partial。无源码改动、无PG18.6 rewrite oracle/diff。详见`docs/issue-986-query-rewrite-capability-audit.md`。未push；Actions禁用；用户跳过安全/TDE仍deferred。总账273项：22 complete、149 partial、87 unverified、15 deferred_by_user。

2026-10-04 第985项修复CAT-03中16个额外catalog缺失路径，代码/测试commit `c79c51bb`：18个已探测无SQL catalog执行路径的关系对`pg_catalog.name`及当前库无同名普通relation的未限定查询显式返回0A000，替代此前误报的55P03/42P01。定向协议E2E逐项通过，并确认支持的pg_database和当时未改动的pg_statistic路径、同名用户pg_constraint表仍可读写；`pg_stats`/`pg_statistic`的错误schema在第989项后续修正。生产构建通过；完整注册脚本因人工提前终止plpgsql_test退出1（不计全套通过），之后完成的其余测试通过，plpgsql_test单独重跑退出0（约94秒）。无PG18.6 oracle/diff；catalog数据/schema仍缺，CAT-03保持partial。详见`docs/issue-985-pg-catalog-fail-closed.md`。未push；Actions禁用；用户跳过安全/TDE继续deferred。总账273项：22 complete、148 partial、88 unverified、15 deferred_by_user。

2026-10-04 第984项修复CAT-03错误分类，代码/测试commit `ffb63d19`：未实现的`pg_catalog.pg_index`和`pg_operator`带限定及未限定名称查询，在当前库无同名relation时均显式返回0A000，避免此前误报55P03/42P01；新协议回归还验证同连接后续查询正常。最终生产构建和定向E2E通过；完整注册suite在未限定名称扩展前通过，扩展后未重跑；无PG18.6 oracle/diff。真实catalog schema/data及其余catalog仍缺，CAT-03仅partial。详见`docs/issue-984-pg-catalog-error-state.md`。未push；Actions禁用；用户跳过安全/TDE继续deferred。总账273项：22 complete、148 partial、88 unverified、15 deferred_by_user。

2026-10-04 第983项复核CAT-19，协议测试commit `64ab219f`：新增extended mode下`CREATE/ALTER/DROP RULE`及`CREATE/ALTER/DROP EVENT TRIGGER`的0A000回归，`python3 tests/div14_feature_gate_test.py`通过；默认模式既有gate同样通过且不产生伪compat对象。此处仅核实未实现命令不会假成功；规则rewrite、真实DDL event执行、顺序/事务语义及dependency仍缺，CAT-19从unverified转partial。无production源码更改、无PG18.6 oracle/diff。详见`docs/issue-983-rule-event-trigger-gate-audit.md`。未push；Actions禁用；用户跳过安全/TDE继续deferred。总账273项：22 complete、147 partial、89 unverified、15 deferred_by_user。

2026-10-04 第982项复核FUNC-03，协议测试commit `1944c64c`：用户自定义operator目前只有语法/兼容对象fallback，无runtime catalog或planner support。新加的extended-mode `CREATE/ALTER/DROP OPERATOR` protocol回归与已有PG mode、operator class/family gate用例由`python3 tests/div14_feature_gate_test.py`通过；失败路径为0A000且无`.pg_compat_objects`假对象。此处验证的是fail-closed，不是功能完成；commutator/negator、selectivity support、hash/merge标志、dependency/invalidation和PG18.6 oracle仍缺，FUNC-03从unverified转partial。详见`docs/issue-982-user-operator-gate-audit.md`。本步仅改测试/审计，无production变更，不push；Actions禁用，用户跳过的安全/TDE保持deferred。总账273项：22 complete、146 partial、90 unverified、15 deferred_by_user。

# DBMS_C_plus_plus 对标 PostgreSQL 18.6：完整差距清单

2026-10-04 第981项复核：OPT-06已有有限真实执行路径。`scalar_subquery_projection_cardinality_test`与`scalar_subquery_self_correlation_test`通过，覆盖相关scalar子查询、外层别名与NULL绑定、空结果和多行cardinality error；`volcano_select_phase51_test`通过，覆盖Volcano SemiJoin/AntiJoin、ExistenceFilter及ANY/ALL子集。完整注册C++／protocol／E2E suite在同一当前源码版本此前exit 0、`All tests passed`。无本步源码更改、没有PG18.6 oracle/diff。源码仍明确将复杂相关quantified、aggregate、order及expression形态留给legacy路径；parameterized path、inner index选择、initplan/memoize及完整costing/invalidation未实现，OPT-06由unverified改为partial。详见`docs/issue-981-correlated-subquery-execution-scope.md`。未push，Actions禁用；273项为22 complete、145 partial、91 unverified、15 deferred_by_user。

2026-10-04 第980项 source/test commit `e808d50d`：复现串行化 false positive：两个SERIALIZABLE事务分别对缺失主键99／100做空点查并插入不同键，旧实现因两个relation级SIREAD而错误拒绝第一笔commit。现仅当空结果有可用索引谓词覆盖时省去relation fallback；未索引空扫描仍保留保守检测。增加回归：无索引空范围的危险结构仍abort，互不相交索引点查均提交，交叉谓词cycle仍abort一笔，另保留page/cross-page用例。定向SSI通过；生产`bash scripts/build.sh`通过；最终完整注册C++／protocol／E2E suite exit 0、`All tests passed`。本步没有PG18.6 oracle/diff；完整predicate lock提升、tuple/page/index各AM覆盖及SSI冲突图仍未实现，TXN-09仅partial。详情见`docs/issue-980-ssi-empty-index-predicate-granularity.md`。未push，Actions禁用；273项为22 complete、144 partial、92 unverified、15 deferred_by_user。

2026-10-04 第979项 test commit `df0c59de`：OPS-01的data-directory启动路径已有显式`-D`／`--data-dir`与`DBMS_DATA_DIR`选择、启动CWD相对路径规范化、cluster control校验、目录锁及bootstrap后`chdir`。新增E2E从独立launch目录以相对`-D`启动既有cluster、认证、停止，并确认control identity不变且launch目录无误建文件；`python3 tests/data_directory_e2e_test.py`通过。该项只验证路径边界，无production改动、未专门重跑全注册suite。GUC context/source/reload/restart语义仍未闭合，OPS-01由unverified改为partial。详见`docs/issue-979-relative-data-directory.md`。未push，Actions禁用；273项仍22 complete、143 partial、93 unverified、15 deferred_by_user。

2026-10-04 第978项 source/test commit `1612d142`：PG18.6确认ATTACH已有child后，child既有行也从parent可见；本地却把行写在parent专属fork，child relation仍指向自己的文件，空child后续直接写入同样会分叉。现在对任何现存relation的`ALTER TABLE ... ATTACH PARTITION`及`CREATE TABLE ... PARTITION OF`在文件/schema变更前明确报`0A000`；刚建child的CREATE事务回滚且不留孤儿表。约束检查优先，因此DEFAULT冲突仍报23514；缺失ALTER child仍报42P01。虚拟storage partition名及底层路由仍可用。三个相关定向测试和`bash scripts/build.sh`通过；最终版本的全注册suite未重跑（中间版全套曾在此路径失败，最终定向回归通过），不报全量绿。真正的child relation存储/索引映射未实现，CAT-11保持partial，见`docs/issue-978-attach-relation-storage-guard.md`。未push，Actions禁用，安全/TDE跳过保持deferred；总账273项仍为22 complete、142 partial、94 unverified、15 deferred_by_user。

2026-10-04 第977项 source/test commit `40b72024`：修复DDL对不存在子表的`ATTACH PARTITION`会创建幽灵分区的问题。现在在storage变更前解析并检查子关系；不存在时报PostgreSQL一致的`42P01`且不发布分区元数据。`alter_table_only_test`验证缺失子表错误、parent schema不变，以及创建有效空child后ATTACH仍成功；正式生产构建成功。PG18.6（180006）oracle确认42P01。未在本小步后重跑全量注册套件；紧邻的#976全量注册套件通过。仍未验证child列结构或搬迁已有child数据，CAT-11继续partial。详见`docs/issue-977-attach-missing-partition-relation.md`。未push，Actions禁用，安全/TDE跳过项保持deferred；总账273项：22 complete、142 partial、94 unverified、15 deferred_by_user。

2026-10-04 第976项 source/test commit `c83e67ac`：修复RANGE `ATTACH PARTITION` 未验证DEFAULT分区现存行的问题。attach现在在元数据锁下扫描DEFAULT叶分区，若已有非NULL分区键落入新半开区间，则在元数据变更前返回CHECK_VIOLATION；DDL边界报PostgreSQL一致的23514，事务回滚保留原数据/分区定义。覆盖冲突拒绝、状态码与回滚、无冲突成功路由。定向`partition_test`及完整注册C++／protocol／E2E suite均通过，exit 0、`All tests passed`；PG18.6（180006）oracle确认相同行为。该修复不移动冲突行，CAT-11继续partial；约束证明、并发detach、分区索引和全局唯一性仍未实现。详见`docs/issue-976-range-attach-default-validation.md`。未push，Actions禁用，安全/TDE跳过项保持deferred；总账273项：22 complete、142 partial、94 unverified、15 deferred_by_user。

2026-10-04 第975项 source/test commit `5ac83dae`：复现并修复RANGE `ATTACH PARTITION ... FROM (lower) TO (upper)` 丢弃lower endpoint的问题；旧代码会把 `[10,20)` 错路由接收5，也会允许与之重叠的`[15,25)`。schema新增追加式RLB1扩展，旧schema按MINVALUE／前一区间upper推断；attach拒绝重叠、允许相邻，detach与DDL clone保持边界对齐。重启回归确认边界落盘有效。最终完整注册C++／protocol／E2E suite exit 0、`All tests passed`；本机PostgreSQL 18.6（`server_version_num=180006`）临时表oracle也确认 `[10,20)` 边界、路由、重叠拒绝和相邻 `[20,30)` 行为。CAT-11仅此范围转为partial，仍未解决default partition已有行验证/迁移、constraint proof、detach concurrently/finalize、partition indexes及跨分区唯一性。详情见 `docs/issue-975-range-partition-bounds.md`。未push，Actions禁用，安全/TDE跳过项继续deferred；273项现22 complete、142 partial、94 unverified、15 deferred_by_user。

2026-10-03 第974项 source/test commit `c18bd1bd`：确认 tuple header 的 `xmin/xmax` 仍为32位，而事务ID分配器是64位且没有epoch/freeze/wraparound机制；原逻辑超过 `UINT32_MAX` 后会继续分配并在tuple header写入时静默截断。现在在最后一个可表示的tuple XID后fail closed，拒绝后续事务ID分配，并增加边界、持久化高水位和重启回归。生产构建及完整注册套件 `DBMS_PROTOCOL_TEST_TIMEOUT=120 DBMS_PROTOCOL_STARTUP_TIMEOUT=120 DBMS_PROTOCOL_SHUTDOWN_TIMEOUT=120 bash scripts/build_tests.sh` 均通过（`All tests passed`）。这是避免静默事务可见性损坏的临时安全上限，不实现XID epoch、freeze、MultiXact或vacuum horizon；P0-08仍partial，未勾选。详情见 `docs/issue-974-xid-tuple-width-guard.md`。未push，GitHub Actions禁用，用户跳过的安全/TDE继续deferred。

2026-10-03 第973项最终验收：修复SemiJoinOp把空文本误识别为NULL的标量／复合 `IN`／`NOT IN` 问题，source/test commit `d6ce9adf`。最终注册测试套件 exit 0（`All tests passed`）；同一源码对真实本地 PostgreSQL 18.6（180006、en_US.utf8）完整兼容差分 `cases=464 failed=0`。本次只确认这些已覆盖行为一致，不将 QRY-04／QRY-10 或任何更大功能族标为完成；273项总账仍22 complete、140 partial、96 unverified、15 deferred_by_user。未push，Actions禁用，用户跳过的安全/TDE继续deferred。详情见 `docs/issue-973-semi-join-empty-text-null.md`。

2026-10-03 第965项 source `aa27818d` 改用列类型语义判断WITH TIES peers，修复CHAR尾随空格并让未知比较类型安全回0A000。生产build、定向结构化wire、FETCH boundary E2E及最终全量套件460 C++／197 E2E全部通过；fresh en_US.utf8 PG18.6 `set_operation_precedence` 差分 cases=1 failed=0。更大PG18差分在 `quoted_sequence_dot_schema_owned` 的DROP TABLE等待120秒超时；该三条sequence case family的fresh focused复跑均通过，未据此宣称全量差分通过。QRY-06仍partial，详见 `docs/issue-965-fetch-ties-column-equality.md`。

2026-10-03 第964项 source `bec759db` 在普通单表SELECT上实现有限的 `FETCH FIRST/NEXT n ROW(S) WITH TIES`，包括OFFSET、Numeric等值、NULL peer及显式ASC；支持限于plain-column投影和投影内排序键，复杂query形态明确fail-closed。生产构建、定向wire和PG18.6 direct oracle通过；最终460 C++／197 E2E全量suite由965复跑并通过，supported query shapes还在fresh en_US.utf8 PG18.6 `set_operation_precedence` case中差分通过。更大PG18差分存在独立DROP TABLE timeout，未冒称全量通过。QRY-06仍partial，详见 `docs/issue-964-ordinary-fetch-with-ties.md`。

2026-10-03 第963项 source `258bd554` 在UNION／INTERSECT／EXCEPT最终结果上执行合法 `FETCH FIRST/NEXT ... WITH TIES`，不再把limit错误放到右操作数；支持排序后offset、排序键peer扩展以及numeric等值／text collation／NULL peer。普通、parenthesized、offset、数值等价和NULL peer wire回归均过，PostgreSQL 18.6 direct oracle同结果；后续全套460 C++／197 E2E通过。第962项的无ORDER SQLSTATE修复仍有效；有限普通单表子集由964支持，复杂非集合query仍未闭合。QRY-06保持partial，详见 `docs/issue-963-set-fetch-with-ties.md`。

2026-10-03 第962项 source `36b73cd5` 修正外层 `FETCH ... WITH TIES` 缺少query级ORDER BY时的SQLSTATE：PG18返回42601，现在本地也返回42601；有ORDER BY的合法WITH TIES当前明确返回0A000，功能仍未实现。FETCH ONLY及OFFSET＋FETCH相邻wire回归和生产build通过，PG18.6 direct oracle核实；没有全量套件／generic PG diff。QRY-06仍partial，见 `docs/issue-962-fetch-ties-order-error.md`。

2026-10-03 第961项 source `9d095496` 修复集合运算 `ORDER BY` 对重复输出列名的错误绑定：名称引用歧义现在返回PG一致SQLSTATE `42702`，序号引用保持可用；定向生产构建、真实wire错误边界及PG18.6 direct oracle通过。全量套件未重跑，QRY-06仍partial，详见 `docs/issue-961-ambiguous-set-order-name.md`。

2026-10-03 第960项 source `439a8ef7` 补齐集合运算最终 `ORDER BY` 的多个输出键：可按列名／序号依次比较，并遵守每键ASC/DESC、显式NULLS及其默认顺序；真实PostgreSQL 18.6 direct oracle版本`180006`与目标行序一致，生产构建及结构化wire回归通过。通用差分runner默认Docker `pgref` 实为17.2，严格18.6 preflight拒绝，未冒称PG18 diff或全套通过。QRY-06仍partial，详见 `docs/issue-960-set-operation-multi-key-order.md`。

2026-10-02 第959项source commits `3df0fef7`／`fbd99ad3` 局部修复以括号开始的Simple Query、集合运算括号操作数、尾随注释和括号表达式后的ORDER/LIMIT tail；完整括号SELECT在wire上保留int4 OID，PostgreSQL 18.6八语句强差分通过。对应回归位于 `tests/set_operation_structured_protocol_e2e_test.py` 与 `tests/compat/cases/set_operation_precedence.sql`，细节见 `docs/issue-959-parenthesized-set-operations.md`。这只关闭QRY-06的一部分；复杂类型/collation、通用表达式排序分页与Extended Describe仍未完成。

2026-10-02 第958项 source `3cfe28db` 已整合至D `70c5a116`：TEMP relation／sequence／DDL 创建访问在顶层事务记录sticky标记，空表、零行DML、只读和已回滚子事务均不能绕过PREPARE TRANSACTION；拒绝时整段rollback，报 `0A000`／Ready `I`。SQL PREPARE与协议Parse共用无执行副作用的catalog／AST walker，覆盖scalar／EXISTS／IN／derived／WITH／非递归CTE作用域／UNION／DML target，并避免执行nextval或把普通字符串误判为relation访问。真实PG18.6强oracle、本地强wire、18不同C++、19wire（含完整协议）、19不同actual均exit0；旧失败保留，详见 `docs/issue-958-temp-prepared-access.md`。整合后本地脚本460 C++／197 E2E全过；同一生产二进制的PG18.6差分以 `DBMS_PROTOCOL_TEST_TIMEOUT=120` 运行 `cases=461 failed=0`。默认15秒首轮在一条超20秒DROP上超时；保留失败日志，同case提高预算通过后才重跑全量，未修改源码隐藏差异。ACCESS SHARE、完整binder、TEMP对象族及2PC资源／恢复未完成，CAT-13／15、TXN-05／06、SQL-13、PROTO-01／02仍partial。

2026-10-02 第956项 source `802344c6` 已整合至D `c6afebd1`：ALTER ADD CHECK 会检查既有行，拒绝false条件用23514／`CHECK_VIOLATION`，NULL通过；失败不发布constraint，多action失败与USER-SP回滚恢复行／列／metadata。PG18.6强oracle、Simple／Extended wire、20 C++、15wire（含完整协议）、15不同actual均exit0。发现并更新一项旧native测试仍期待 `INVALID_VALUE`，修正断言后定向重链测试exit0；最终组合460 C++／197 E2E脚本及PG18.6 461-case差分（120秒协议预算）全部通过。immutable依赖、NOT VALID／VALIDATE扫描、domain／partition约束证明及非法deferrable仍未实现，CONS-03继续partial。

当前D整合代码已含第948项针对 `DISCARD TEMP` 保留namespace时清理TEMP index catalog identity的修正（source `d1dee20b`，见 `dropSessionTemporaryTable`），组合内 `temp_index_catalog_test` 与 wire 回归均通过；954／955字面量保护也已进入D。以下较早的当日记录保留当时的“待整合／待门禁”状态，不能覆盖本段较新的结果。

2026-10-02 D整合949 `f4ce4992`→`ccde689f`、951 `e9b9264e`及952 `f75f9a6d`／953 `e0b0b874`→`68bbe256`，注册冲突保留全部双方入口。949现有pg_class七列typed SELECT／COUNT／WHERE／ORDER／NULL、无需执行Describe和quoted内部char OID18已按原样PG强oracle／旧生产反证、18相邻原生＋order专项、19wire含完整协议、16不同actual验收；951–953独立cold55单元、实际Parser／Main增量、两组强oracle／专项、16原生、18wire含完整协议、18不同actual全0，最终同一组合source分问题入commit，非各中间commit单独完整suite的宣称。D source68实际457 C++／192E2E／456actual，尚未对其构建／全量门禁，Root405未快进。948合入949后新强wire／actual真的失败：DISCARD TEMP保留namespace时索引catalog行残留，加强native同源assert134保留；补TableManage auto-owned index identities在物理dropTable成功后清除，测试保存点恢复同OID／物理索引，独立自有增量build中，尚未提交。954 PG原样oracle0／旧真实wire错误改写dollar大小写及空格1，改用已有protected-byte mask保真legacy copy，另树自有Main增量build中，未验收。不抹掉旧D整轮timeout／startup abort或其它历史失败。总账273仍22 complete／140 partial／96 unverified／15 deferred_by_user；不push，Actions仅本地disabled、安全／TDE跳过。

2026-10-02 第950项已独立本地提交 source `811cc75d`，验收账 `1c70b92e`，D整合 `60ceb474`：postfix :: type scanner在AS前停止，保留explicit／quoted output alias及chained cast类型。真实旧943 Parse-Describe-before-Execute强wire exit1，PG18.6同一强oracle exit0；独立全source统一自有headers生产、专项、12 C++、15wire含完整协议及15不同actual全exit0。D此前943–947的55生产单元全自有冷build已exit0；950仅重编改变的自有parser后link exit0，六个组合强wire均exit0，非第二次冷编译。现source实际454 C++／189E2E／453actual；新组合全量门禁尚未执行。949计数及过滤已正确，但先缺virtual pg_class Describe metadata，补齐后强测试又复现ORDER BY把末尾分号当列、42703；951正在隔离复现和修复，949／948均未提交、未宣称验收。旧整轮timeout、startup abort及currency DIFF仍保留，单独重跑不抹掉原exit1。总账273仍22 complete／140 partial／96 unverified／15 deferred_by_user；Root405未快进，不push，Actions仅本地disabled，跳过安全／TDE不重启。

2026-10-02 第943–947项独立source均已定向验收并整合到D `b4d5157e`：943 `38e697af`→`1c68b73b` transactional DISCARD TEMP；944 `d68b7781`→`0302afd4` planning-only pending P/B DISCARD ALL；945 `d1e571ce`／946 `b08ff199`／947 `b0bddd32`→`b4d5157e` backend currency、zero/FM/SG、exact decimal rounding。三次注册冲突均保留双方入口；源码实际453 C++／188E2E／452actual，新的统一自有headers/source production build仍在运行，尚未启动本source全量门禁，不借旧结果。旧D84b正式全量450 C++／182 E2E通过但完整protocol ALTER1197 timeout／整轮exit1；448 PG447OK／currency DIFF exit1保留。独立full protocol首次重跑在startup connect abort／exit1，第二次同source／same binary复跑exit0（/tmp/dbms-cache-discard-full-protocol-repeat-v2-939-942.log，socket120秒配置）；失败阶段不同、原因未定，不将旧整轮改称通过。948 TEMP index catalog已有旧native134及fixed19原生／13wire含完整协议／16不同actual均0，但新的强catalog查询必须结合949验收，尚未提交；949 typed pg_class SELECT强case已PG0／旧wire1，候选正确rows却cast alias metadata失败，950独立发现parser :: type吞AS alias，旧AST134／真实Parse-Describe wire1／PG0，独立生产构建中。总账273保持22 complete／140 partial／96 unverified／15 deferred_by_user，Root405暂未快进，不push、Actions仅本地disabled、跳过安全／TDE不重启。

2026-10-02 冻结D source `84b258de`（HEAD文档ce6c6d69）的正式全量已结束：450/450 C++、182/183 E2E；唯一失败是完整postgres_protocol_test.py在prepared_transaction_error_boundaries的ALTER TABLE ADD COLUMN（line1197）等待响应timeout／整轮exit1。与942早先Describe line931 timeout位置不同，原因尚未定位，不能称已修或通过；同source／同binary独立完整协议复跑正在运行。全448 PG18.6实际差分已结束447不同OK、to_char_numeric一DIFF／cases=448 failed=1／exit1，对照未改参考lc_monetary，差异由后续945 source d1e571ce修复。对应日志为/tmp/dbms-tests-cache-discard-combined-939-942.log及/tmp/dbms-pgdiff-cache-discard-combined-939-942.log，复跑日志/tmp/dbms-cache-discard-full-protocol-repeat-939-942.log。943 source38e697af／944 d68b7781／945 d1e571ce／946 b08ff199／947 b0bddd32各已独立定向验收及本地提交，但尚未合入此冻结D或Root405；948 TEMP index catalog修复仍待949结构化pg_class SELECT协同验收，保持原失败SQL及原生断言。当前总账273仍22 complete／140 partial／96 unverified／15 deferred_by_user，没有总清单完成声明，不push、Actions仅本地disabled、跳过安全／TDE不重开。

2026-10-02 第942项 source `416d640f`、D整合 `84b258de`：初始化后的真实pg_temp namespace在DISCARD ALL中原被删除，后续DROP INDEX错误3F000而PG为42704。新增保留namespace的cleanup重载，保留旧两参disconnect/startup清理接口；Main清理失败报58030、不无条件清空跟踪；Standalone Extended DISCARD ALL不再自动打开会触发25001的物理BEGIN，显式BEGIN仍25001／E。正确强PG18.6 oracle exit0／旧213真实强wire exit1、最终全自有统一headers/source生产、专项、16原生及15不同actual全exit0。相邻wire前12通过，最后完整协议第一次在Describe处120秒超时／exit1；未改source的独立完整协议重跑exit0，原失败日志保留且未断言已查明原因。最初误假定未初始化pg_temp也42704的oracle exit1、错误guard候选及会掩盖oracle失败的shell wrapper保留但不作验收证据：未初始化仍3F000。D新组合source84b应450 C++／183E2E／448actual，正在全自有统一headers重建，之后独立全门禁；不能借专项或旧438全差分冒充。943 DISCARD TEMP正接入严格typed grammar与既有物理DDL回滚，真实强化PG oracle已exit0；pending P/B后的DISCARD ALL、完整reset状态、TEMP index catalog与缺失sequence文件清理仍待。总账273仍22 complete／140 partial／96 unverified／15 deferred_by_user；不push，Actions仅本地disabled、安全／TDE继续跳过。

2026-10-02 第941项 source `83cfbc79`、D整合 `20c28477`：缺失数据库名的后台缓存清理原来可在COMMIT保有WAL裸指针时释放WAL/CLOG，真实20重复第2轮崩溃、40同源诊断轮9失败及WALManager::segmentPath栈保留。现在清理前尝试独占database-name transaction lock，活动事务及本线程活动context跳过；已有cacheMutex时绝不阻塞等待反向锁，并在取得锁后重新检查名称。独立全source自有统一headers生产、加强原native及60连续轮、21原生、13wire含完整协议、12不同PG actual全部exit0。仅该缓存生命周期竞争闭合，不宣称全WAL／全并发／sanitizer完成。942专项及16原生／15不同actual已exit0，但13wire的最后完整协议在Describe处120秒超时／exit1，失败日志保留，独立同源重跑及原因复核进行中；尚未提交942。943 DISCARD TEMP同一强PG18.6 oracle已exit0，旧213首条42601／exit1，事务化cleanup实现尚待。总账273仍22 complete／140 partial／96 unverified／15 deferred_by_user；不push，Actions仅本地disabled，安全／TDE跳过项不重开。

2026-10-02 第939项 source `8e407ffa`、D整合 `32a57b28`：SHOW transaction_isolation 原来报XX000／Unknown SHOW command；真实旧213生产强wire exit1与PG18.6强oracle exit0保留。现在SHOW普通参数、quoted大写参数及TRANSACTION ISOLATION LEVEL通过严格typed参数AST、source完整尾随检查，返回实际live block isolation／新BEGIN使用的idle默认read committed，结构化text／OID25／SHOW tag；statement及portal Describe无需Execute即可供给同一metadata，不误取得first query snapshot。强Simple／Extended、四种level、SHOW后合法SET、USER-SP、CHAIN继承、结束恢复与failed block25P02全部exit0；独立全source自有统一headers production、16 C++、18wire含完整协议、14不同actual也全部exit0。仅该显示及metadata边界闭合，不宣称SESSION/default GUC设置与完整恢复完成。

第940项 source `afab6812`、D整合 `b70db5d9`：TEMP表已进入真实catalog，但ALTER ADD／RENAME／DROP COLUMN仍沿用旧跳过分支；旧强wire在DROP SERIAL列后错误nextval=3、旧native缺新增attribute／typmod均exit1／134保留。三处catalog及owned sequence更新改为同样执行，storage-only transient relation仍按已有catalog helper的无relation边界处理。强Simple／Extended核对列改名、NULL-free原值、精确headers／OID23和1043、qualified pg_temp DROP、USER-SP失败恢复及owned sequence存在／删除；native核对真实OID、attnum、varchar typmod9、ownedByColumn与文件恢复，最终均exit0。先旧代码全source自有统一headers production，失败native后仅自有Ddl增量重编／link；最终16 C++、10wire含完整协议、15不同actual全exit0，不冒称第二次冷编译。相邻native首轮误填不存在的transaction_savepoint_test，被启动前guard拒绝；改为实际statement_savepoint_namespace／savepoint_stack等后完整16重跑，未把拒绝轮算通过。

旧D fc741门禁已实际结束：443 C++／174E2E通过，parser_phase1与DIV14失败／整轮exit1；442全PG差分441不同OK、discard_command_tags的DISCARD ALL后DROP INDEX pg_temp错误3F000（PG42704）／failed=1／exit1。新33冻结213源码447／180／445的全套仍在跑，另已真实复现begin_transaction_database_drop_race未捕获bad_alloc／length_error：原20重跑第2轮崩溃、同源同header显式诊断组合40轮9失败，栈到COMMIT的WALManager::segmentPath。941非阻塞database-name lock保护后台stale-cache释放，独立全源production及加强native／60连续轮已exit0，相邻门禁仍待收齐，不算已提交完成。942最初误假定未初始化pg_temp也应42704的PG夹具exit1保留；真PG未初始化3F000，初始化再DISCARD后42704，修正同一strong oracle后PG exit0／旧213 exit1。正在修DISCARD ALL保留真实namespace身份及独立Extended执行边界，新header全自有重编中；DISCARD TEMP、完整utility显式／隐式block、TEMP index catalog／缺失文件故障仍是后续项。D当前source b70应449 C++／182E2E／447actual，尚未生产整体验证，等941／942独立验收后再冻结新组合，不借33或旧Root438证据。总账273仍22 complete／140 partial／96 unverified／15 deferred_by_user；不push，Actions仅本地disabled，跳过的安全／TDE保持deferred。

2026-10-02 第932／937／938项已分别本地提交并整合，尚不代表总清单完成。932 source `da12e0ee`、整合 `d20030a4`：普通／E string、quoted identifier、dollar string 未闭合统一在原始SQL执行前报42601；标准字符串的backslash不再隐藏结束引号，E-string terminal escaped quote及identifier内$不误断句。PG18.6最终强oracle、27 C++、27wire含完整协议、18不同actual均exit0；首轮literal alias／NULL等真实失败保留，由已独立提交的933–935修复后按统一自有headers全source重编验收，不删AS或原字节控制。937 source `8e6eb0c4`、整合 `64ec43a6`：Simple Query结束之前Parse／Bind打开的隐式事务并清portal，正常／syntax error／empty／CHAIN及COPY路径一致；用户BEGIN提升则保留既有snapshot。PG18.6同一强oracle、独立全自有production、20 C++、23wire含完整协议、12不同actual全部exit0；旧fc741协议错误Ready T仍保留。938 source `8d388914`、整合 `21391c92`仅补强旧DIV-01夹具：真实Parse／Bind事务使既有USE无事务守卫优先25001，拒绝后的Ready I／数据库不变／portal过期／named statement及OID23仍有效均明确断言；整份DIV14用937真实binary exit0，旧fc741在Ready E断言exit1，不修改生产守卫或冒称新生产冷构建。已删除且仅删除932那份已提交改动的自有备份stash；用户其它stash未动。

新冻结集成source `21391c92`全部447 C++／180E2E／445actual已启动；生产builder只重编改变的自有Network／parser后统一自有对象link exit0（此前33全source冷编译，非本次新冷编译、无旧ABI借用）。本轮全套尚未结束，不能拿隔离专项或Root旧438差分冒充。D旧fc741的444／175完整脚本已记录parser_phase1_test与DIV14两失败，仍在执行其余测试；其442全差分亦在运行。Root405的真实438差分exit0，但完整C++／E2E只439／170通过且两失败／整轮exit1；936修正非法START shorthand夹具、938保留错误状态控制后新组合必须全验。PROTO-01／02继续partial，总账273为22 complete／140 partial／96 unverified／15 deferred_by_user。接着核实SHOW transaction_isolation、TEMP ALTER／index catalog与sequence缺失文件恢复，再按总清单处理剩余项；不push，Actions仅本地disabled，安全／TDE专项继续deferred。

2026-10-02 第933／934／935／936项独立source commits：`cb7fcd47`保留无表SELECT原始quoted syntax边界；`7c24c41e`解码prepared statement／portal描述的quoted alias；`e3b8238d`让裸FALSE／NULL与常量boolean组合进入typed predicate，不得被旧token路径变成无WHERE，SELECT零行及UPDATE／DELETE零修改且TRUE确实作用两行；936原commit `044b78cf`、本branch独立cherry-pick `40e4e075`修正phase1 START控制，完整ISOLATION LEVEL为正控制、原缺LEVEL输入保留失败断言。33先真实全自有统一headers/source production build exit0，再按实际Network／Main改动进行自有增量build；最终28原生、25wire含完整协议、另独立完整协议及19不同PG actual全exit0，三个强专项最终全部exit0。旧31真实production与PG18.6强oracle各自保留反／正证明：E-string alias原变?column?，Describe alias原带外层quote，WHERE FALSE原返回所有行。33第一次强wire Simple全通过但Extended quote metadata失败；34独立强fixture查出WHERE FALSE零行控制失败；35第一次修复错把未定型NULL当text拒42804，已按AST裸NULL放行而不放宽显式typed nonboolean。所有原输入／断言保留，最终复验闭合；一个邻居循环误填不存在的delete测试而guard exit1，改为全文件preflight后的25真实入口完整重跑，不将失败循环叫通过。范围仍是局部lexer adapter、metadata与常量bool条件，不是整个SQL／binder／类型／DML完成。根405本轮438不同PG全cases=438 failed=0／exit0，但A440／171脚本实际439 C++＋170E2E通过，parser_phase1与div14 USE／portal两项失败／整体exit1保留，不能宣称整套通过。D继续冻结fc74170b（444／175／442）整套仍运行，尚未合入33–36。932恢复本agent三个tracked修改的专用stash后，保留3个untracked测试，已在e3b8238d底座合入上述修复、注册冲突保留四项；新共享header须全自有重编，当前正式builder进行中。937混合P/B→SimpleQ生命周期已真实PG强oracle exit0、旧fc741强wire错误Ready=T／exit1；SELECT、syntax、empty、CHAIN及BEGIN提升保持snapshot均由oracle确认，独立正式build进行中，尚未验收。该反例违反旧PROTO-01 Ready完整性及PROTO-02 implicit lifecycle，二项由complete重新标partial，checkbox同步取消；总账273现在22 complete／140 partial／96 unverified／15 deferred_by_user，跳过项不重启。不push，Actions仅本地disabled workflow。

2026-10-02 第931项 source `9f831267`，D合并 `6738a1e9`；独立oracle修复 `8bd9624a`：SQL正文未闭合block comment原来当EOF成功，旧930真实production强wire返回SELECT 1／exit1，PG18.6同一强oracle exit0保留。共享tokenizer新增checked lexical error，parse／Main／Simple整批与Extended Parse统一在执行之前拒42601；Parse-only＋Flush即发E并先abort，Simple有合法INSERT前缀也不得执行，failed block中syntax42601优先而合法SELECT仍25P02。强Simple／Parse-only×idle／Top／USER-SP、重复error、child恢复只保留pre-SP写、Top rollback无残留、原literal comment text全部exit0。新parser.h接口仍由全自有统一headers/source production真实编译link验收，19原生、20wire含完整协议、12不同PG actual全部exit0，无旧ABI对象混链。第一次actual循环由测试工具describe_statement先本地拒非法SQL而失败，保留日志；真实wire不需要psql的gdesc保护，独立commit改为双方发送相同原始SQL而让PG供给真实SQLSTATE，39工具单测通过，修正后12 actual重新全exit0，不隐藏值或错误差异。仅闭合该block lexical边界；932普通／E／quoted identifier／dollar未闭合当前误42703及plain trailing backslash漏查comment已真实PG确认，强oracle exit0／旧931 exit1，独立自有生产构建进行中；E-string alias等其它解析差距未算完成。D含927／930／907／931累计应444 C++／175E2E／442actual，集成全套待全自有重编；根／A继续冻结405ebff2（440／171／438），本轮完整C++／E2E和438PG仍运行，部分OK不冒充整套。总账273仍24 complete／138 partial／96 unverified／15 deferred_by_user，不push，Actions仅本地disabled workflow。

2026-10-02 第907项 source `78a3216d`，D合并 `9d925a89`：TEMP SERIAL原来只有匿名auto-increment，没有真实namespace／sequence identity，旧405完整production在currval报42P01，PG18.6同一强oracle exit0保留。现在TEMP表（含CTAS）进入真实session pg_temp_N catalog，表／序列relpersistence=t与PgDepend auto owned-by引用列，生成schema-qualified nextval default；真实OID/search_path解析、TEMP表rename与DROP、ON COMMIT DROP、session断开及startup stale namespace清理接入owned sequence生命周期。强Simple／Extended覆盖nextval／currval、显式NULL23502、TRUNCATE RESTART、USER-SP DROP后恢复、Top CREATE rollback、rename、双会话同名独立和ON COMMIT DROP全exit0；native核对真实OID／depend／文件和幂等cleanup。首轮全自有source／headers编译后因测试注册中途变化被最终content-hash guard拒绝，保留exit1；冻结后正式builder校验所有自有对象hash并link exit0，非借旧ABI、非新冷编译。13原生、14wire含完整协议、23不同PG actual全exit0；原native／actual循环因误填不存在的测试文件终止，修正文件名后完整重跑且distinct去重，不冒充失败循环通过。TEMP ALTER列／index catalog、qualified sequence DDL alias及缺失文件故障恢复尚需专项，未把本项当完整CAT-13／CAT-15／WAL。D累计应443 C++／174E2E／441actual，组合全自有重编仍待；根／A继续冻结405ebff2（440／171／438），本轮全套运行中。931未闭合block强协议与19 native／12 actual已通过、完整协议仍在运行；差分oracle原先误用psql descriptor本地拒语法错误，独立commit `8bd9624a`改为wire发送原SQL，39工具测试exit0。总账273仍24 complete／138 partial／96 unverified／15 deferred_by_user，不push，Actions仅本地disabled workflow。

2026-10-02 第930项 source `aa0eaf3d`，D合并 `1448d175`：SQL正文的block comment scanner在首个inner */结束，残留outer正文成为列名；CR结尾line comment也被误吃到EOF。旧完整928+929真实强wire报42703／exit1、PG18.6同一强oracle exit0保留。tokenizer在literal／identifier quote之外复用SqlTrivia的nested depth与CR／LF／EOF扫描，保持后续SQL字节、quoted comment text和dollar literal token。专项Simple／Extended含Describe、两／三层nested、CR／CRLF、精确rows／NULL-free datum／列名／OID／tag／Ready全exit0；native核对token流、projection数量／alias、quoted identifier／dollar字节／EOF line comment。全source真实自有统一headers production编译link、17 C++、18wire含专项和完整协议、10不同actual全部exit0。仅合法comment扫描闭合，未闭合interior block仍沿用旧lexer EOF策略，已列931严格词法拒绝任务，不把本项当完整lexer／parse analyzer完成。D累计应442 C++／173E2E／440actual；根/A继续冻结405ebff2（source5cf30d61）440／171／438：根正式production exit0、A完整脚本与根同源438全PG差分仍运行，不能以历史9f全433代替。907真实TEMP SERIAL catalog／namespace／depend／cleanup修复在独立自有production构建，PG强oracle通过、旧405currval42P01失败保留，尚未验收。总账273仍24 complete／138 partial／96 unverified／15 deferred_by_user，不push，Actions仅本地disabled workflow。

2026-10-02 第927项 source `7a5c8ff7`，D合并 `7e93c35c`：SET TRANSACTION旧substring入口接受缺LEVEL／裸READ COMMITTED并丢组合选项，非法syntax误XX000；真实旧925强wire exit1、PG18.6同一强oracle exit0保留。新增SetCharacteristics typed AST，复用BEGIN严格mode grammar并保持源顺序／roundtrip；Main逐mode调用isolation、read-only、deferrability时机检查，syntax42601、非法时机25001，failed block的无效SET优先42601而有效SET仍25P02。Idle合法SET no-op，Simple／Extended structured warning25P01和SET tag，Extended不为该独立utility伪起BEGIN；不修改默认模式。强oracle／本项目覆盖9非法输入×active／idle／failed、组合／comma／comments／重复options的真实写限制、snapshot后非法前序mode、USER-SP NOT DEFERRABLE、idle warning／tag／Ready全exit0。AST enum／parser接口虽未新增字段，本worktree仍真实全自有统一headers生产编译link；17 C++、18wire含专项和完整协议、10不同actual全exit0，无旧对象混链。SESSION CHARACTERISTICS、完整GUC restore／utility快照及batch状态仍未全实现，不将本项当整个事务／SQL族完成。D累计应441 C++／172E2E／439actual；根／A继续冻结405ebff2（source5cf30d61）：440／171完整脚本仍运行，根同源正式production exit0、438全PG差分进行中，不混927／930／907。907 TEMP SERIAL真实catalog与cleanup独立构建进行中，PG强oracle通过、旧405缺currval真实42P01失败保留，尚未验收；930内部nested-comment独立生产／17native／10actual通过，完整协议仍复验。总账273仍24 complete／138 partial／96 unverified／15 deferred_by_user，不push，Actions仅本地disabled workflow。

2026-10-02 第925项 source `2a169ccb`，D合并 `5cf30d61`：NOT DEFERRABLE即使同值仍须在首次query之前、USER-SP之外设置；旧完整926强wire误成功BEGIN／exit1、PG18.6同一强oracle exit0保留。新增只读时机检查，重复BEGIN／START按924源顺序校验deferrable option，已有sticky query snapshot或USER-SP报25001，warning仍先于Error；尚无query的Top、无query child结束后的Top允许NOT DEFERRABLE，child取query snapshot后rollback／release也不能清掉限制。DEFERRABLE=true仍明确0A000 unsupported，不宣称SSI safe-snapshot实现。独立全source真实自有统一headers production编译link、14 C++、15wire含专项和完整协议、9不同actual全部exit0。D合并保留leading-trivia与NOT DEFERRABLE两测试注册，无删除；累计应440 C++／171E2E／438actual，合并后整体验证尚待运行。根9f上一轮434／164／433真正全闭合，不拿旧binary代替新source。927SET TRANSACTION完整mode grammar、907 TEMP SERIAL真实namespace／catalog／owned sequence lifecycle及其余总清单继续；273仍24 complete／138 partial／96 unverified／15 deferred_by_user，不push，Actions仅本地disabled workflow。

2026-10-02 第928项 source `80308114`，D合并 `8dbfa949`：合法leading block／line／nested comments使生产SQL路由误42601，真实旧统一22+23强wire exit1、PG18.6最终v4强oracle exit0保留。共享SqlTrivia仅定位前导trivia边界，Main执行、parser分类与完整parse、wire keyword scanner统一入口；不替换SQL内部quoted datum／identifier，未闭合block拒42601、comment-only无执行。完整parse也从相同offset开始，防止分类已跳过nested prefix但AST仍把残留comment当projection。独立native核对offset、原body、单projection／alias／quoted token、trivia-only／unclosed输入；强Simple／Extended明确Describe portal，核对原literal／NULL／rows／3列名／tag／Ready，原包含semicolon的SQL保留，由独立929修复terminator额外projection。最初PG夹具未发Describe却误断言headers的失败、错误include_headers参数失败、产品leading nested-comment多列失败均保留；按真实wire请求补Describe而非伪造header，最终PGoracle／产品强测试全exit0。928 worktree初始全source真实自有统一headers production exit0，随后仅按改动parser做自有增量重编，最终同layout928+929组合14 C++、16wire含完整协议、9不同actual全exit0；不借26新private layout或旧ABI对象、不把增量验证叫新冷构建。D保留26snapshot／924Mode及28／29全部测试入口，注册冲突保留双方；当前集成应439 C++／170E2E／437actual，仍须全自有重编和本source全套，不能用已闭合根9f的434／164／433冒充。925守卫独立自有production／14native／9actual已通过，完整协议仍复验；927SET模式grammar、907 TEMP SERIAL、SQL内部nested-comment lexer／统一parse分析／catalog等总清单仍有差距。273总账仍24 complete／138 partial／96 unverified／15 deferred_by_user，不push，Actions仅本地disabled workflow。

2026-10-02 第929项 source `3ebfe0aa`，D合并 `66cfd79a`：无FROM SELECT的projection loop把尾部分号解析为额外表达式，Extended Describe因此比实际DataRow多一列；真实旧完整924强wire在原SQL分号输入返回第四列、exit1保留，PG18.6同一强oracle exit0。parser在projection列表遇到statement terminator停止，不改字面量内分号／注释字节；独立native和Simple／Extended强wire覆盖无terminator、分号、尾block／line comment，精确3列名、3 OID、NULL、原datum、tag和Ready。本worktree先真实全自有统一headers production编译link，再按实际parser改动自有增量重编；928+929最终14 C++、16wire（含两专项和完整协议）、9不同actual全exit0，明确是同layout组合验证，不冒称929单独冷构建；native最初误把LiteralExpr原始quoted token当decoded datum而失败，已按源码字段契约校正，强wire仍核对真实decoded bytes。原928 leading nested-comment metadata失败另外保留，并修复parser入口前导trivia一致性；未靠取消Describe或删semicolon避开。根/A冻结9f4033f6本轮现真正闭合：正式434 C++／164E2E脚本、根同source真实production及433 PG18.6差分cases=433 failed=0／433不同OK／exit0，已另存9f正式binary，历史427不是本轮证据。D含26+29而未算28时应438 C++／169E2E／436actual，新增28组合还须合并后全自有统一headers重编，不把隔离专项当整套。SQL／typed结果／Parse analyzer／catalog／事务等功能族仍partial，273总账仍24 complete／138 partial／96 unverified／15 deferred_by_user；不push，Actions仅本地disabled workflow。

2026-10-02 第926项 source `e677b523`，D合并 `57cc4078`：无表SELECT1／NULL／VALUES后的首次query snapshot未被记录，导致SET／重复BEGIN可非法更改isolation或RO→RW；旧统一22+23正式binary强wire exit1保留。新增Top-level sticky querySnapshotUsed，真实读路径与import snapshot置位，SELECT／VALUES等执行、Extended Parse分析和Bind规划提前记录；USER-SP rollback／release不撤销首次snapshot事实，Top ending与新BEGIN清理。内部beginSqlCommand刷新read view不等于query取snapshot，因此不能对SHOW／SET等utility误置位。真实PG18.6最终v3强oracle、修复后专项、13 C++、13相邻wire加完整协议、9不同actual均exit0。最初误假定Parse／Bind不取snapshot的oracle失败、把内部utility refresh当首次query的v1专项／wire／actual失败均保留；先真实全自有统一headers production编译link exit0，再仅用本worktree同layout自有对象按改动重编Table，最终production和全部上述门禁exit0，不冒称v2冷构建或借旧ABI。新增private TransactionContext字段／parser接口／inline guards，D合并后须全自有重编；924有序Mode与926同时保留，两新增E2E注册冲突手动保留双方，无删除测试。原前导注释SELECT42601另列928，原失败输入继续强oracle保留，不用删断言掩盖；其真实全自有production已exit0，但新专项发现列描述多一列，仍待修复和验收。根／A继续冻结9f4033f6：434 C++／164E2E正式脚本exit0，433同源全PG差分仍运行，部分OK不能当整套通过。D新组合应437 C++／168E2E／436actual。925 NOT DEFERRABLE、927 SET TRANSACTION grammar、907 TEMP SERIAL真实catalog／namespace／sequence lifecycle及其余总清单未完成，snapshot／GUC／协议功能族仍partial。总账273仍24 complete／138 partial／96 unverified／15 deferred_by_user，不push，Actions仅本地disabled workflow。

2026-10-01 第924项 source `6243f94f`，D合并 `fc477bc7`：BEGIN重复options只保留最终值，已有query后SERIALIZABLE再READ COMMITTED、READ ONLY再READ WRITE被误接受；旧完整922强wire exit1保留。AST追加源顺序Mode列表，parser仍保留最终值与presence兼容字段，但toString不再丢弃前序options；重复BEGIN逐项按原顺序调用isolation／read-only setter，非法中间变更也报25001，不能被后来no-op遮盖。不重新开始transaction或重置资源。真实PG18.6及本项目Simple／Extended、BEGIN／START、空白／comma、after-query错误、USER-SP无query仍拒RO→RW、ROLLBACK TO parent可继续写、未取snapshot允许先后变更、同级重复允许与warning-before-error全exit0。AST布局变化，本worktree全source真实自有统一headers production编译／link exit0；13 C++、专项、13相邻wire加完整协议、9不同actual全exit0，无旧ABI混链。完整DEFERRABLE／safe-snapshot运行时仍未实现，不能把其AST顺序保真当功能完成；925真实PG已核实NOT DEFERRABLE在已有query或USER-SP中须25001，而本项目仍误成功。另926已核实SELECT1／NULL／VALUES无表query也取得first snapshot，subabort后保持该事实；Parse分析及Bind规划同样可能取snapshot，最初误假定Parse／Bind不取snapshot的oracle失败保留并按PG源码／wire校正，最终新版oracle exit0，独立修复已启动全自有重编，尚未验收。D上一组合67218476的真实production及grammar／extended-abort／isolation／完整协议4项exit0，已另存binary，不能拿它当新924 source验证。根／A仍冻结9f4033f6（source0c9908bb）：正式434 C++／164E2E全脚本已exit0，根同源正式433 PG差分正运行，保持源码冻结不混922以后的修复，不拿历史427冒充。D新组合应436 C++／167E2E／435actual。907 TEMP SERIAL真实namespace／catalog／sequence lifecycle、GUC／portal provenance／SubXID／snapshot族及其余总清单未完成。总账273仍24 complete／138 partial／96 unverified／15 deferred_by_user，不push，Actions仅本地disabled workflow。

2026-10-01 第923项 source `fc550090`，D合并 `f8763b32`：Parse／Bind／Execute／Describe等直接ErrorResponse没有走SQL执行的abort边界，真实旧完整921在Bind 22P02后仍持row／xact locks、Sync返回T；最终旧强schedule exit1保留。公共扩展协议错误出口在发送E前回滚latest USER-SP或Top、清相应notification／advisory transaction ownership，保留logical failed block与session advisory locks，skip-until-Sync规则不变。真实PG18.6及本项目7种前执行错误×有／无USER-SP，未发Sync前双连接row／advisory释放、pre-SP锁保留、SESSION锁保留、undo、25P02、ROLLBACK TO恢复、原named statement／portal在parent中存活，另Flush-only implicit Execute后的Bind错误立即abort且Sync转I，最终强oracle全部exit0。全自有统一headers/source的真实production build及其正式专项／完整协议exit0。此前显式组合严格逐文件cmp所有共享source／headers、核对compiler options，用921真实production对象和自有Network重编验证，7 native、9不同actual、11相邻wire及完整协议均exit0；不将该组合冒称独立冷构建。完整协议最初沿用旧duplicate Parse／Bind错误后T且Sync可直接复用对象的错误预期而失败；已由真实PG独立验证E及ROLLBACK TO恢复，再保留原对象值21与dedicated SQLSTATE断言，不削弱错误检查。新增强schedule列入标准E2E。22+23组合应435 C++／166E2E／434actual；根／A仍冻结9f4033f6，仅根正式build已exit0，A全脚本尚未全部结束，433同源全差分待开始，不把旧427或隔离修复当新整套。D两新增测试注册同位置merge冲突已同时保留，其余Network／full protocol改动自动合并后检查，无删除测试。924 ordered BEGIN modes、907真实TEMP SERIAL namespace／catalog／owned sequence生命周期、true SubXID／portal provenance／Parse analyzer及其余总清单继续，功能族不宣称完成。总账273仍24 complete／138 partial／96 unverified／15 deferred_by_user，不push，Actions仅本地disabled workflow。

2026-10-01 第922项 source `232f9d08`，D合并 `7cc1be3c`：BEGIN裸READ COMMITTED／缺LEVEL被误接受，合法comma transaction modes被拒且syntax误报XX000；旧完整921强wire误成功BEGIN／exit1保留。parser要求完整ISOLATION LEVEL，接受空白或合法comma分隔、拒绝leading／double／trailing comma，按PG接受初始block的重复mode；主入口报42601，failed block的非法BEGIN仍优先42601，有效BEGIN保持25P02，不误重启或发warning。真实PG18.6与本项目Simple／Extended、BEGIN／WORK／TRANSACTION／START、comments、合法／非法mode list、READ ONLY写限制、failed USER-SP恢复及rows／tag／Ready均exit0；本worktree全自有正式production build、12 C++、专项、11相邻wire加完整协议、9不同actual亦exit0。原presence和完整协议中的非法shorthand正控制改为完整LEVEL，并保留原输入42601反控制，不移除失败断言。组合应435 C++／165E2E／434actual。根／A仍冻结9f4033f6（source0c9908bb）434／164／433：根真实生产构建exit0，A全脚本仍运行，433同源全差分尚未开始，不混922／923或拿旧427冒充新source。923已核实Parse／Bind等错误未在ErrorResponse前abort导致锁保留、Sync错误T，独立修复已有PG oracle／组合／全自有production通过，正式专项和完整协议正在复验，不在922验收范围。另924真实PG确认已有query后BEGIN SERIALIZABLE再READ COMMITTED、READ ONLY再READ WRITE须在前序非法变更报25001；当前AST最终值折叠误忽略，继续保留有序options，不宣称完整重复mode／GUC族完成。907 TEMP SERIAL、SubXID／portal／snapshot／command-counter／SSI及其余总清单未完成。总账273仍24 complete／138 partial／96 unverified／15 deferred_by_user，不push，Actions仅本地disabled workflow。

> 审计日期：2026-08-23
> 项目基线：`5a31aa3` 加审计时的动态工作区（`src/main.cpp`、`src/parser/parser.cpp`、`src/commands/DmlExecutor.{h,cpp}` 有尚未提交的修改）
> 对标基线：PostgreSQL 18.6
> 文档定位：当前差距的权威清单；每项的代码落点、I/O 保真、性能和验收方案见 [postgresql-18-implementation-blueprint.md](postgresql-18-implementation-blueprint.md)；旧的 `all-gaps-todo.md`、`feature-gaps.md` 和 `postgresql-comparison.md` 保留作历史记录。

> 2026-09-08 续做：总清单尚未完成。最新逐项状态见 [gap-progress.json](gap-progress.json)，执行顺序见 [总清单执行计划](full-gap-execution-plan.md)。原审计条目须按当前代码重新核实；局部 bug 修复不等于整个功能族完成。

2026-10-01 第921项 source `a858f437`，D合并 `0c9908bb`：已有query后同级SET TRANSACTION／重复BEGIN isolation被误拒25001，不同level在没有query的USER-SP内反而误接受；旧完整19强wire、actual failed=1及全同source／header真实production对象重链专项native断言134保留。setter对live transaction相同enum提前成功且不清snapshotAcquired；真正修改同时检查USER-SP与已有读／写／DDL／snapshot状态，内部statement marker不误算user subtransaction。真实PG18.6与本项目最终四种isolation×Simple／Extended、same-level after-query／USER-SP、different-level before-query child拒绝、RELEASE后Top允许修改、双连接REPEATABLE READ在SET／BEGIN后仍看旧snapshot及结束后见新行，全部exit0。Header inline实现变化，无新增字段或disk改变，但本worktree全source production真实自有统一headers冷编译／link exit0；11 C++、专项、12wire邻居／完整协议及9不同actual亦全部exit0，无旧ABIs或假cache。组合应434 C++／164E2E／433actual。冻结根／A2d2db1d0本轮真正全闭合：429 C++／158E2E脚本exit0、根同源正式427 PG18.6差分cases=427 failed=0／427不同[OK]／exit0；根已保留 `build/dbms_bigint_minimum_signed_dml_formal_2d2db1d0`。之后方可快进并冻结新同源组合，再跑其真正全套和433全差分，旧427不能替代新source验证。922已read-only wire核实BEGIN READ COMMITTED、缺LEVEL等非法PG语法被接受，而合法comma transaction modes尚未支持／syntax误XX000；独立grammar核实继续，不在本项完成范围。完整snapshot／command-counter／SSI／GUC／lexer及907temp SERIAL等其余总清单仍未完成。总账273仍24 complete／138 partial／96 unverified／15 deferred_by_user，不push，Actions仅本地disabled workflow，不声明远端已收到未push的更改。

2026-10-01 第920项 source `3e3e144e`，D合并 `071bbfea`：保存点内SET READ ONLY后，ROLLBACK TO及RELEASE没有恢复parent mode；旧完整18强wire被错误25006拒绝write、actual failed=1，另外child READ ONLY可非法改READ WRITE，真实旧差分亦保留。SavepointState保存入栈readOnly，在成功rollback／release named subtree恢复对应parent值；READ ONLY向READ WRITE切换时USER-SP guard返回失败，内部statement marker不冒充用户block。真实PG18.6及本项目最终Simple／Extended、正常和failed ROLLBACK TO、failed COMMIT CHAIN、subcommit、nested／duplicate-SP parent差异、RO child禁止放宽与正常Top控制全exit0。初始RELEASE仍保持child mode的错误PG预期failed=1保留，源码xact.c的prevXactReadOnly明确在subcommit／subabort均恢复后，按真实oracle修正夹具，未把误假设当完成。新增private in-memory字段，因此本worktree所有source统一自有headers真实冷production build exit0，11 C++、专项、11wire邻居／完整协议及9不同actual全部exit0，heap／WAL故障native所报rollback incomplete为原断言覆盖的预期诊断，不冒充失败或全库sanitizer。无磁盘格式变化。组合应433 C++／163E2E／432actual；根/A仍冻结2d正式429／158已exit0，427同源差分仍运行，已输出部分[OK]但未声明整轮成功、不混新source。921已真实PG核实相同isolation level在snapshot后和USER-SP内合法且必须保留原read view，不同level在USER-SP中即使未query也须25001；旧完整19 strong wire／actual failed=1及其全同source／header真实production对象重链的新native assert134保留。921隔离修改setter早返回不清snapshot并约束USER-SP，正基于920新layout统一自有全重编；其PG同一oracle含四种level、Simple／Extended、双连接repeatable-read可见性控制已exit0，新生产尚待验证，不声明完成。完整isolation／GUC／resource owner／SubXID／readonly族、907temp SERIAL及其余总清单未完成。总账273仍24 complete／138 partial／96 unverified／15 deferred_by_user，不push，Actions禁用。

2026-10-01 第919项 source `35d4c7c4`，D合并 `1f440223`：重复BEGIN没有显式mode却清READ ONLY，且AdvisoryLockManager::beginTransaction释放旧transaction locks并重置USER-SP边界；真实旧13 mode误成功INSERT及旧完整18双连接try-lock=t／exit1保留。AST记录isolation／read-only／deferrable是否显式指定，BEGIN／START toString保留options；live block只应用显式mode且检查SET TRANSACTION setter结果，不重做engine begin、advisory／notification资源初始化和CHAIN origin。warning25001从完整有效AST＋显式block状态结构化产生，先于显式选项25001错误，不由stdout推断；Extended implicit block被用户BEGIN提升时不误发warning。START TRANSACTION tag按真实PG独立输出，不再冒充BEGIN。最终真实PG强oracle／本项目覆盖Simple／Extended、双连接pre／post-SP锁与ROLLBACK TO、无显式选项模式、显式模式生效、snapshot后修改错误、warning code及隐式提升全部exit0；11 C++、专项、10wire邻居／完整协议及9不同actual也全部exit0。AST新增字段，本worktree所有生产source真实自有统一headers冷编译／link exit0，无旧ABI借用、无disk改变。最初PG夹具错误假定重复BEGIN显式选项也忽略，随后tag错误均保留为夹具失败，修正为PG实际规则后完整强oracle通过，未把夹具错误当产品成功。组合应432 C++／162E2E／431actual；根/A仍冻结2d正式429／158已exit0，427同源差分仍运行，不混新source。920已真实PG核实read-only在subabort和subcommit均恢复prevXactReadOnly及RO child禁止READ WRITE；旧18 wire和actual failed=1保留。920保存／恢复字段与setter USER-SP guard、嵌套native／wire测试已隔离实现，新增SavepointState字段需全自有统一header重编，正式build进行中，未声明完成；初始RELEASE应保持child mode的错误oracle预期保留并按真实PG修正。完整GUC／subtransaction／read-only／SQL／协议、907temp SERIAL及其余总清单未完成。总账273仍24 complete／138 partial／96 unverified／15 deferred_by_user，不push，Actions禁用。

2026-10-01 第918项 source `8df2e3e0`，D合并 `48c737d4`：真实PG18.6确认CHAIN-origin top-level abort恢复链开始时的READ ONLY baseline，而普通BEGIN-origin abort仍恢复默认read-write；正常ending继承当前SET后的mode，failed user-SP仍保留live parent mode。新Session分别记录origin与baseline，ending在engine已物理abort但logical E时仅取CHAIN baseline，新的普通BEGIN与plain／NO CHAIN结束清理；不把后来SET的mode当abort baseline。最终强Simple／Extended×COMMIT／ROLLBACK、SET READ WRITE／READ ONLY两方向、成功ending、plain重置和普通BEGIN控制oracle／本项目均exit0；原915及完整913真实production误成功INSERT／exit1保留。Session新增字段，因此918 worktree真实全source production冷构建（main／Table／Network／parser等全为自有统一headers）exit0；10 C++、专项、9wire邻居／完整协议及9不同actual全部exit0，无ABI旧对象混用、无disk格式改变。组合应431 C++／161E2E／430actual，完整read-only／default GUC／isolation／DEFERRABLE族仍partial。冻结根／A2d2db1d0正式全套429 C++／158E2E已真正exit0（`/tmp/dbms-tests-bigint-minimum-signed-dml-915-916.log`），根同源427全差分正在运行（`/tmp/dbms-pgdiff-bigint-minimum-signed-dml-915-916.log`），尚未声明其成功、不混入917／913／918。919重复BEGIN无显式read mode却清掉READ ONLY、重置transaction advisory ownership已按PG建立独立强schedule；PG实际会应用显式BEGIN选项而非全部忽略，保留最初错误fixture预期失败并校正为真正规则，另START TRANSACTION tag须独立，不冒充BEGIN。919修复及AST option-presence新增layout全自有重编进行中。总账273仍24 complete／138 partial／96 unverified／15 deferred_by_user；907temp SERIAL及其余总清单仍未完成，不push，Actions禁用。

2026-10-01 第913项 source `8e985f7b`，D合并 `aba1ab67`：没有显式block的AND CHAIN及Extended Execute／Flush隐式block均须25P01；正常和logical failed block分别保留合法CHAIN语义。AST解析完整chain／no-chain选项、WORK／TRANSACTION／END／ABORT及注释分割，ending handler拒绝非ending AST；ROLLBACK WORK／TRANSACTION TO用结构性token分派到USER savepoint，Simple／Extended失败保存点恢复后保留之前write和T状态，不再误作整段rollback。failed COMMIT／END改写前解析完整命令，非法suffix保持42601／E／25P02，不丢尾部误启动新chain。旧915 idle CHAIN误成功及13中间版failed-invalid-ending误成功真实exit1保留，真实PG18.6最终同一强oracle全部exit0。AST／Session layout有新增字段，本worktree独立真实全source production构建后按实际修改main／parser／Network增量builder重编，最终统一自有headers／对象，无借用旧ABI缓存；最终10 C++、专项＋8wire邻居／完整协议及9不同actual全部exit0，原失败未放宽。应431 C++／160E2E／429actual；根／A仍冻结2d2db1d0，根正式production exit0，A429 C++已通过、158E2E继续，427全差分尚未启动，未混入917／913。918 CHAIN-origin top-abort READ ONLY baseline已真实PG核实Simple／Extended及SET两方向、正常结束、plain结束重置；旧13仍误接受INSERT，918隔离修复与全自有重编进行中，未宣告完成。总账273仍24 complete／138 partial／96 unverified／15 deferred_by_user；完整事务／协议、907temp SERIAL及其余总清单仍未完成，不push，Actions禁用。

## 1. 结论

这个项目已经不是“玩具 SQL 解析器”：它有约 9.2 万行 C/C++ 核心代码、8 KiB 页式堆、Buffer Pool、FSM/VM、TOAST、WAL、CLOG、MVCC、锁管理器、B+Tree/Hash/GIN/BRIN/GiST/SP-GiST/Bloom 风格索引、Volcano 执行器、PostgreSQL v3 协议子集、SCRAM、PITR 子集，以及 158 个 C++ 测试文件和 7 个 Python 协议/E2E 测试文件。当前源码可成功编译。

但它目前更适合定位为：**功能面很宽、实现深度不均的单机关系数据库原型/教学型内核**，还不能定位为 PostgreSQL 的兼容替代品，更不能承诺 PostgreSQL 级生产可靠性。

真正的差距不是再补几十条 SQL，而是以下系统性问题：

1. SQL 仍存在 typed AST/Volcano 与 `main.cpp` 字符串执行器两套路径，复杂查询和 DML 会回退 legacy 逻辑。
2. catalog 不是所有对象与执行语义的唯一事实源；大量能力由 schema 文件、sidecar 文件、兼容对象文件和虚拟系统表拼接。
3. 很多 `CREATE/ALTER/DROP` 只是在 `.pg_compat_objects` 中保存定义，执行时并没有 PostgreSQL 对应能力。
4. DDL 会在若干路径隐式提交，和 PostgreSQL 的事务化 DDL 不兼容。
5. SERIALIZABLE 只是 SSI 子集；索引范围 predicate lock、完整 rw-conflict 图和 safe snapshot 不完整。
6. 除 B+Tree/Hash 的部分路径外，索引结构、并发算法、WAL、vacuum/opclass 语义远未达到 PostgreSQL 访问方法水平。
7. 没有物理流复制、hot standby、同步复制、真正 WAL 驱动且 wire-compatible 的逻辑复制。
8. 缺少 PostgreSQL 扩展体系、FDW 运行时、fmgr、hooks、动态后台 worker 和工具生态。
9. 协议、catalog、错误码和工具链不足以让普通 PostgreSQL 客户端/ORM/运维工具无差别工作。
10. 没有跨版本升级承诺和存储格式兼容路径；当前文档明确要求旧格式导出后重建。

因此，不建议给出一个“完成了 PostgreSQL 的百分之多少”的数字。按语法关键词计数会严重高估成熟度：AST 中出现命令名、能够保存一条兼容对象记录、能够通过单线程 happy-path 测试，都不等于实现了 PostgreSQL 语义。

## 2. 审计口径和证据

### 2.1 状态定义

| 状态 | 含义 |
|---|---|
| `P` | 有真实执行路径，但仅为 PostgreSQL 语义子集；仍是差距项 |
| `S` | 只有解析、分类、定义保存或兼容对象骨架；不能视为对应功能已实现 |
| `X` | 当前生产入口没有可用实现 |

本清单中的“完整”是指：覆盖 PostgreSQL 18 的全部 183 条 SQL 命令，并覆盖类型、表达式、catalog、优化器、事务、存储、复制、协议、安全、运维和扩展等能力域。PostgreSQL 内置函数、GUC、catalog 列和错误码有数千项，本文件按完整的**功能族**列出，不逐个复制官方手册中的每个函数重载或每一列定义。

### 2.2 本次实际检查

- 审阅了 `README.md`、发布说明、构建脚本、现有差距文档、`src/` 全部模块目录和测试清单。
- 重点核对 `parser/ast`、DDL/DML executor、Volcano planner/executor、catalog/type registry、存储/WAL/锁、网络协议、复制和 PL/pgSQL 实现。
- `./scripts/build.sh` 编译通过；本机未检测到 OpenSSL，因此构建的是 TLS stub。此次没有重新执行完整回归套件，不能把历史文档中的 PASS 数当作本次验证结果。
- 审计期间工作区源码仍在变化；本次只写入本文、README 文档索引和旧清单的历史标记，没有修改这些在途源码或 `v0.2.0/` 未跟踪目录。

### 2.3 主要源码证据

| 证据 | 说明 |
|---|---|
| `src/main.cpp` | 仍包含巨型 SQL 预处理/字符串分发、legacy 查询与 DDL/DML 兼容路径、输出文本捕获 |
| `src/parser/ast.h`, `src/parser/parser.cpp` | 递归下降 parser 和宽命令枚举；“可分类/可生成 AST”不代表可执行 |
| `src/commands/DdlExecutor.cpp` | typed DDL 只接管明确子集；其他命令回退 legacy；多个 DDL 路径先隐式提交 |
| `src/commands/DmlExecutor.cpp` | typed DML 的受支持边界和大量显式 fallback/unsupported 分支 |
| `src/executor/ExecutionPlan.cpp` | Volcano 算子、简化成本模型；明确缺 index-only scan 等路径 |
| `src/catalog/` | 核心 catalog/OID 框架，但对象全集和 catalog 驱动执行未完成 |
| `src/commands/TableManage.cpp` | 主存储引擎以及大量 sidecar、虚拟 catalog、DDL/DML/事务实现集中点 |
| `src/storage/`, `src/transaction/` | 页、Buffer Pool、WAL、CLOG、FSM/VM、TDE、锁和事务基础 |
| `src/replication/LogicalDecoder.cpp` | 写路径采集式逻辑变更，不是 PostgreSQL WAL 解码/复制协议 |
| `src/network/NetworkServer.cpp` | PostgreSQL protocol 3.0 子集、SCRAM、扩展查询和受限 binary I/O |
| `src/utils/plpgsql.cpp` | 最小 PL/pgSQL 解释器，不是 PostgreSQL PL/pgSQL 完整运行时 |

## 3. 当前能力画像

| 维度 | 当前可确认能力 | 对 PostgreSQL 的判断 |
|---|---|---|
| SQL 前端 | 递归下降 parser、typed AST、较宽语法面 | 复杂语句仍依赖文本改写和 legacy 分支，缺统一 parse/analyze/rewrite 管线 |
| DDL/DML | 常见表、索引、视图、角色、基础 INSERT/UPDATE/DELETE/MERGE | 常用子集可用；对象全集、复杂语义、事务性和依赖一致性不完整 |
| 查询执行 | Volcano 算子、三类 join、聚合、集合操作、窗口、部分并行执行 | 有真实执行器；planner、spill、参数化路径、复杂子查询等差距很大 |
| 存储 | 8 KiB slotted page、heap tuple header、FSM/VM、TOAST、Buffer Pool | 是真实内核基础；仍缺 PG 的成熟格式、vacuum/freeze、全资源 WAL 和长期兼容性 |
| 事务 | WAL/CLOG/MVCC/savepoint/2PC 子集、死锁检测、SSI 子集 | 不能声称 PostgreSQL 等价的 ACID/Serializable/DDL transaction |
| 索引 | 多种访问方法名称和若干真实候选扫描 | 除基础 B+Tree 外，多数是专用 sidecar/简化结构，不是 PG AM/opclass 实现 |
| 协议 | Startup、SCRAM、Simple/Extended Query 子集、部分 binary I/O | 可连接部分客户端；不满足完整 libpq、COPY、portal、replication protocol |
| 复制恢复 | crash recovery、WAL 归档、单时间线 PITR 子集、逻辑变更流 | 无可用 physical standby；逻辑流不兼容 pgoutput 且不能 WAL replay |
| 安全 | 角色、基础 ACL/RLS、pg_hba 子集、SCRAM、TLS wrapper | 认证方法、TLS/channel binding、对象 ACL、安全上下文均不完整 |
| 扩展生态 | 兼容对象记录、少量内置 hook-like C++ 接口 | 无 PostgreSQL extension/fmgr/FDW/background worker 生态 |

## 4. P0：在宣称“可替代 PostgreSQL”前必须关闭

- [ ] **P0-01：统一 SQL 执行管线。** 所有语句必须经过 lexer/parser → parse analysis/binder → rewrite → planner → executor，删除 `main.cpp` 中会改变语义的字符串重写和复杂 SQL legacy fallback。
- [ ] **P0-02：结构化结果与错误。** 执行器返回 typed rows、command tag、warning/error、SQLSTATE 和 diagnostics，禁止以捕获 `std::cout` 文本作为协议结果来源。
- [ ] **P0-03：catalog 成为唯一事实源。** 表、列、索引、类型、函数、约束、权限、依赖、统计、复制对象全部以事务化 catalog 为准，清理重复 sidecar/虚拟表拼装状态。
- [ ] **P0-04：完整事务化 DDL。** 去掉 DDL 隐式提交；支持语句原子性、事务回滚、savepoint、并发 DDL 锁、catalog WAL 和 crash recovery。
- [ ] **P0-05：完整持久性证明。** heap、所有索引、catalog、FSM/VM/TOAST、序列、统计、复制槽和配置状态均遵守 write-ahead/fsync/原子发布规则，并通过系统化 kill-point 测试。
- [ ] **P0-06：索引 WAL 重构。** 停止依赖整文件 before/after image 或未记录增量的 sidecar；为每种生产访问方法实现 page/logical WAL、redo、split recovery 和 vacuum cleanup。
- [ ] **P0-07：完整 MVCC/SSI。** 补齐物理索引范围 predicate lock、完整 rw-dependency 图、safe snapshot、DEFERRABLE read-only transaction 和精确 serialization failure。
- [ ] **P0-08：XID 生命周期。** 实现 wraparound 防护、freeze/all-frozen、MultiXact、oldest xmin horizon、长事务/复制槽对 vacuum horizon 的影响。
- [ ] **P0-09：单实例并发与故障隔离。** 当前明确不支持两个进程共享数据目录；需要可靠 postmaster/backend 隔离或明确定义并证明另一套共享状态架构。
- [ ] **P0-10：真实备份和恢复链。** 在线一致 base backup、backup manifest、增量备份、归档恢复、多 timeline、恢复目标和校验工具必须闭环。
- [ ] **P0-11：物理复制和 hot standby。** WAL sender/receiver、startup/recovery process、standby query、复制槽保留、同步/quorum、promotion/timeline 和故障切换。
- [ ] **P0-12：wire protocol 合规。** 完整错误/notice、portal、COPY、cancel、SSL negotiation、binary type I/O、pipeline 和 replication protocol，建立 libpq/psql/JDBC/ORM 兼容矩阵。
- [ ] **P0-13：权限边界统一。** 每条 SQL、函数、视图、触发器、COPY、大对象、schema/search_path 和维护命令都经过同一 owner/ACL/RLS/security context 检查。
- [ ] **P0-14：资源治理。** work_mem/temp spill、连接/worker/内存/I/O 限额、取消与超时传播、磁盘满/文件描述符耗尽/OOM 的 fail-safe 行为。已验证按需写出的查询中间文件在创建途中强制退出后的清理。[测试](test-report.md#query-scratch-crash-20261211)
- [ ] **P0-15：可升级性。** 定义 catalog/storage version、升级工具和兼容窗口；不能继续以“旧目录导出后重建”作为生产升级策略。
- [ ] **P0-16：差分兼容测试。** 对同一 SQL/并发 schedule/崩溃点在 PostgreSQL 18 与本项目上做结果、SQLSTATE、catalog 和持久化差分。

## 5. PostgreSQL 18 全部 183 条 SQL 命令审计

这里的 `P` 也仍然代表“有差距”。当前没有任何一条命令可以仅凭现有测试证据宣称覆盖 PostgreSQL 的全部语法、权限、并发、错误和 catalog 语义。

### 5.1 ALTER 命令（42/42 已列）

| 状态 | 命令 | 主要差距 |
|---|---|---|
| `P` | `ALTER COLLATION`, `ALTER DATABASE`, `ALTER DEFAULT PRIVILEGES`, `ALTER DOMAIN`, `ALTER GROUP`, `ALTER POLICY`, `ALTER ROLE`, `ALTER SEQUENCE`, `ALTER STATISTICS`, `ALTER SYSTEM`, `ALTER TABLE`, `ALTER TABLESPACE`, `ALTER TYPE`, `ALTER USER` | 有具体 handler，但只覆盖选项子集；owner/ACL、依赖、并发锁、事务回滚、catalog 一致性和 PostgreSQL 错误语义不完整 |
| `S` | `ALTER AGGREGATE`, `ALTER CONVERSION`, `ALTER EVENT TRIGGER`, `ALTER EXTENSION`, `ALTER FOREIGN DATA WRAPPER`, `ALTER FOREIGN TABLE`, `ALTER FUNCTION`, `ALTER INDEX`, `ALTER LANGUAGE`, `ALTER LARGE OBJECT`, `ALTER MATERIALIZED VIEW`, `ALTER OPERATOR`, `ALTER OPERATOR CLASS`, `ALTER OPERATOR FAMILY`, `ALTER PROCEDURE`, `ALTER PUBLICATION`, `ALTER ROUTINE`, `ALTER RULE`, `ALTER SERVER`, `ALTER SUBSCRIPTION`, `ALTER TEXT SEARCH CONFIGURATION`, `ALTER TEXT SEARCH DICTIONARY`, `ALTER TEXT SEARCH PARSER`, `ALTER TEXT SEARCH TEMPLATE`, `ALTER TRIGGER`, `ALTER USER MAPPING` | 多数只修改 `.pg_compat_objects` 定义/owner/name，未改变对应运行时能力 |
| `P` | `ALTER SCHEMA` | 支持受测的用户 schema 改名。所有者变更、更多对象种类及权限规则仍待补齐 |
| `P` | `ALTER VIEW` | 普通视图支持 `RENAME TO`、用户模式之间的 `SET SCHEMA` 和 `IF EXISTS`。改列名、选项和视图行类型仍待补齐 |

### 5.2 CREATE 命令（42/42 已列）

| 状态 | 命令 | 主要差距 |
|---|---|---|
| `P` | `CREATE COLLATION`, `CREATE DATABASE`, `CREATE DOMAIN`, `CREATE FUNCTION`, `CREATE GROUP`, `CREATE INDEX`, `CREATE MATERIALIZED VIEW`, `CREATE POLICY`, `CREATE PROCEDURE`, `CREATE PUBLICATION`, `CREATE ROLE`, `CREATE SCHEMA`, `CREATE SEQUENCE`, `CREATE STATISTICS`, `CREATE TABLE`, `CREATE TABLE AS`, `CREATE TABLESPACE`, `CREATE TRIGGER`, `CREATE TYPE`, `CREATE USER`, `CREATE VIEW` | 常用子集有真实对象/数据路径；仍缺完整对象模型、依赖、权限、并发、事务和 option 语义 |
| `S` | `CREATE ACCESS METHOD`, `CREATE AGGREGATE`, `CREATE CAST`, `CREATE CONVERSION`, `CREATE EVENT TRIGGER`, `CREATE EXTENSION`, `CREATE FOREIGN DATA WRAPPER`, `CREATE FOREIGN TABLE`, `CREATE LANGUAGE`, `CREATE OPERATOR`, `CREATE OPERATOR CLASS`, `CREATE OPERATOR FAMILY`, `CREATE RULE`, `CREATE SERVER`, `CREATE SUBSCRIPTION`, `CREATE TEXT SEARCH CONFIGURATION`, `CREATE TEXT SEARCH DICTIONARY`, `CREATE TEXT SEARCH PARSER`, `CREATE TEXT SEARCH TEMPLATE`, `CREATE TRANSFORM`, `CREATE USER MAPPING` | 主要是解析或兼容对象/独立元数据记录；没有相应 executor、AM、FDW、extension、rewrite 或 subscriber 运行时 |

### 5.3 DROP 命令（43/43 已列）

| 状态 | 命令 | 主要差距 |
|---|---|---|
| `P` | `DROP COLLATION`, `DROP DATABASE`, `DROP DOMAIN`, `DROP FUNCTION`, `DROP GROUP`, `DROP INDEX`, `DROP MATERIALIZED VIEW`, `DROP OWNED`, `DROP POLICY`, `DROP PROCEDURE`, `DROP PUBLICATION`, `DROP ROLE`, `DROP SCHEMA`, `DROP SEQUENCE`, `DROP STATISTICS`, `DROP TABLE`, `DROP TABLESPACE`, `DROP TRIGGER`, `DROP TYPE`, `DROP USER`, `DROP VIEW` | 实际删除范围不一；`CASCADE/RESTRICT`、跨对象依赖、owner、并发和事务回滚不完整；`DROP OWNED` 主要清权限记录，不是 PG 对象所有权语义 |
| `S` | `DROP ACCESS METHOD`, `DROP AGGREGATE`, `DROP CAST`, `DROP CONVERSION`, `DROP EVENT TRIGGER`, `DROP EXTENSION`, `DROP FOREIGN DATA WRAPPER`, `DROP FOREIGN TABLE`, `DROP LANGUAGE`, `DROP OPERATOR`, `DROP OPERATOR CLASS`, `DROP OPERATOR FAMILY`, `DROP ROUTINE`, `DROP RULE`, `DROP SERVER`, `DROP SUBSCRIPTION`, `DROP TEXT SEARCH CONFIGURATION`, `DROP TEXT SEARCH DICTIONARY`, `DROP TEXT SEARCH PARSER`, `DROP TEXT SEARCH TEMPLATE`, `DROP TRANSFORM`, `DROP USER MAPPING` | 多数只删除兼容对象记录；没有可删除的真实运行时对象 |

### 5.4 其余命令（56/56 已列）

| 状态 | 命令 | 主要差距 |
|---|---|---|
| `P` | `ABORT`, `ANALYZE`, `BEGIN`, `CALL`, `CHECKPOINT`, `CLOSE`, `CLUSTER`, `COMMENT`, `COMMIT`, `COMMIT PREPARED`, `COPY`, `DEALLOCATE`, `DECLARE`, `DELETE`, `DISCARD`, `DO`, `END`, `EXECUTE`, `EXPLAIN`, `FETCH`, `GRANT`, `INSERT`, `LISTEN`, `LOCK`, `MERGE`, `MOVE`, `NOTIFY`, `PREPARE`, `PREPARE TRANSACTION`, `REASSIGN OWNED`, `REFRESH MATERIALIZED VIEW`, `REINDEX`, `RELEASE SAVEPOINT`, `RESET`, `REVOKE`, `ROLLBACK`, `ROLLBACK PREPARED`, `ROLLBACK TO SAVEPOINT`, `SAVEPOINT`, `SECURITY LABEL`, `SELECT`, `SELECT INTO`, `SET`, `SET CONSTRAINTS`, `SET ROLE`, `SET SESSION AUTHORIZATION`, `SET TRANSACTION`, `SHOW`, `START TRANSACTION`, `TRUNCATE`, `UNLISTEN`, `UPDATE`, `VACUUM`, `VALUES` | 均只有子集；详细差距见后续各能力域 |
| `S` | `IMPORT FOREIGN SCHEMA`, `LOAD` | FDW 没有运行时；`LOAD` 只记录“loaded_library”，并未 `dlopen`/加载 PostgreSQL shared library |

汇总：`P=110`、`S=71`、`X=2`，合计 183。这个统计只说明审计覆盖完整，不代表实现完成度。

## 6. SQL 前端、名称解析和语义分析

- [ ] **SQL-01** 用正式 grammar/lexer 覆盖 PostgreSQL 词法规则，去掉基于 `substr/find/tokenize` 的二次解析。
- [ ] **SQL-02** 支持完整 quoted identifier、Unicode escape identifier/string、escape string、bit/hex literal、标准 conforming strings 和嵌套注释。
- [ ] **SQL-03** 将当前 SQL 预处理中的 boolean、array、CASE、ANY/ALL 等文本 rewrite 移到 AST/analyze 阶段。
- [ ] **SQL-04** 实现 binder：relation/column/function/operator/type 的 namespace lookup、歧义检测和逐层 scope。（已修复普通 JOIN 的 quoted column 投影绑定；物化 LATERAL 的外层可见列/限定叶列、USING 合并键、歧义和别名隐藏已有独立协议回归，但不是通用逐层 binder，仍 partial。见 `docs/issue-query-projection-binding-and-lateral-scope.md`。）
- [ ] **SQL-05** 完整实现 schema-qualified 名称、`search_path`、临时 schema、`pg_catalog` 隐式搜索和跨 schema 同名对象。
- [ ] **SQL-06** 实现 PostgreSQL identifier folding 和最大长度规则，所有 catalog/物理文件名使用同一规范。
- [ ] **SQL-07** 实现 unknown literal、参数类型推断、preferred type、category 和 common supertype 选择。
- [ ] **SQL-08** 实现 assignment/implicit/explicit cast graph；当前 `CREATE CAST` 记录不能驱动 analyzer/executor。
- [ ] **SQL-09** 实现函数/过程/聚合/operator 重载解析、默认参数、variadic、多态伪类型和 schema 可见性。
- [ ] **SQL-10** 实现 collatable expression 推导、collation conflict 和 provider/version 处理。
- [ ] **SQL-11** 对所有语句做尾随 token 检查、准确 error position、hint/detail/context 和 PostgreSQL SQLSTATE 映射。
- [ ] **SQL-12** 移除以空格分割行/列的内部结果格式；它不能正确承载含空格、NULL、转义和复合值的数据。
- [ ] **SQL-13** 统一 SQL 级 `PREPARE ... AS ... $n` 与协议 prepared statement 的类型、计划、失效和 portal 生命周期。
- [ ] **SQL-14** 实现 rewrite system 所需的 query tree 复制、权限标记和依赖失效。（已核实未实现，partial；RULE/Event Trigger 入口 fail-closed，尚无 rewrite runtime，见第986项。）

## 7. Catalog、OID、对象和 DDL

- [ ] **CAT-01** 将 catalog 从 CSV/sidecar 缓存提升为 WAL/MVCC 管理的普通系统关系。现为每库内存vector/hash加每目录独立 `.cat` CSV、显式/析构持久化（第996项）；无目录heap tuple、WAL/MVCC或多目录原子DDL事务。
- [ ] **CAT-02** `pg_class`、`pg_attribute`、`pg_type`、`pg_proc`、`pg_depend`、`pg_namespace` 等必须是内部执行的真实来源，而不是另一套虚拟输出。
- [ ] **CAT-03** 补齐 `pg_constraint`、`pg_index`、`pg_am`、`pg_opclass`、`pg_operator`、`pg_cast`、`pg_collation`、`pg_rewrite`、`pg_trigger`、`pg_policy`、`pg_auth*`、`pg_default_acl`、`pg_database`、`pg_namespace`、`pg_tablespace`、`pg_stats`、`pg_statistic*`、复制 catalog 等。未实现的 `pg_index`／`pg_operator` 查询已改为明确 `0A000`（第984项）；`pg_database` 仅准确暴露 `datname`／UTF8 `encoding` 子集（第987项）；`pg_stats`／`pg_statistic` 在补齐各自typed schema前fail-closed（第989项）；`pg_namespace` 在真实schema/ACL/session temp生命周期齐备前fail-closed（第990项）；`pg_class`星号投影和已知未实现列 fail-closed（第991项）；`pg_type`/`pg_enum`不可信的文本SQL renderer fail-closed（第992项）；`pg_roles`不完整的四列renderer fail-closed（第993项）；`pg_settings`目前仅提供准确`name/setting/unit`子集、拒绝不完整星号投影并正确支持Extended列描述（第994项）。catalog 完整 schema、数据与执行语义仍缺。
- [ ] **CAT-04** 实现所有对象的稳定 OID、reg* 查找、OID 引用和 dump/restore 保真。
- [ ] **CAT-05** 统一 owner、ACL、comment、security label、extension membership 和 dependency graph。
- [ ] **CAT-06** 完整 `CASCADE/RESTRICT`、internal/auto/normal/pin/extension dependency 行为。
- [ ] **CAT-07** DDL 对 catalog 和物理文件的修改必须同一事务提交/回滚/恢复。
- [ ] **CAT-08** `CREATE DATABASE` 补 template、owner、encoding、locale/ICU provider、collation version、tablespace、strategy 和 connection limit。
- [ ] **CAT-09** schema 不应通过 `schema__table` 或 marker 模拟；补真正 namespace、rename/owner、权限和 search_path。
- [ ] **CAT-10** 表/列 DDL 补完整 rewrite、`USING`、dependency invalidation、锁等级、递归/ONLY 和多 action 原子性。
- [ ] **CAT-11** 分区表补默认分区、约束证明、attach validation、detach concurrently/finalize、分区索引和跨分区唯一性。
- [ ] **CAT-12** 继承补约束/default/generated/identity/统计/权限传播和多父表冲突规则。
- [ ] **CAT-13** 临时对象补 `pg_temp_N` catalog、search_path、ON COMMIT、两阶段事务限制和 session/backend 清理语义。
- [ ] **CAT-14** unlogged relation 补 init fork、crash truncate、复制和备份行为。已有 clean/unclean 重启及子进程 SIGKILL 后恢复的测试；真实掉电/存储故障注入、可差分物理复制仍未实现，故此项保持 partial。
- [ ] **CAT-15** sequence 补 relation/catalog 语义、cache、cycle、min/max、owned-by、并发、WAL、session currval/lastval 和非事务行为。
- [ ] **CAT-16** view 补完整 rewrite rule、自动可更新判断、CHECK OPTION、security barrier/invoker、recursive view 和依赖。
- [ ] **CAT-17** materialized view 补列类型推断、依赖、populate state、真实 concurrent refresh 和唯一索引要求。
- [ ] **CAT-18** 已验证的普通插入、更新、删除及继承表写入可读取本次实际改动的记录。PL/pgSQL 触发函数可声明 `RETURNS trigger`。插入前和更新前可修改记录，或返回空值跳过该行。[删除前也可以跳过记录](compatibility-contract.md#before-delete-trigger-result)。[清空表](compatibility-contract.md#truncate-trigger-20261225)支持语句级触发器。仍需补齐视图的逐行返回、任意完整记录返回、冲突转更新的语句级事件、约束与延迟触发器、列列表、`WHEN` 范围、触发顺序和递归。[插入前处理](compatibility-contract.md#before-insert-trigger-result) · [更新前处理](compatibility-contract.md#before-update-trigger-result) · [本次变更记录](compatibility-contract.md#trigger-change-sets-20261201)
- [ ] **CAT-19** event trigger 和 rule 当前只是骨架，需要真实 DDL/rewrite 事件执行。
- [ ] **CAT-20** tablespace 补 cluster 级 catalog、OID/symlink 布局、owner/ACL、并发、跨设备持久化和备份恢复。
- [ ] **CAT-21** `COMMENT`/`SECURITY LABEL` 覆盖 PostgreSQL 对象全集，并使用 catalog dependency。
- [x] **CAT-22** 删除 `.pg_compat_objects` 的“成功但无运行时效果”语义；未实现命令应返回 `0A000 feature_not_supported`。

## 8. 数据类型、I/O、函数和操作符

当前 `TypeRegistry` 注册了较宽的类型名，表达式执行器也有约 140 个内置标量函数名，但多数类型仍以规范化文本或 string-backed 形式承载。这与 PostgreSQL 的 binary datum、typmod、cast、operator class 和函数生态不是一个完成度。

- [ ] **TYPE-01** numeric 补 PostgreSQL 精度/scale、NaN/±Infinity、舍入、溢出、比较、hash、sort support 和 binary protocol。
- [ ] **TYPE-02** integer/float 补完整溢出、NaN ordering、implicit cast、平台无关 binary storage 和错误语义。
- [x] **TYPE-03** `money` 补 locale-aware I/O 和精确内部表示；不能走 double/字符串近似。
- [ ] **TYPE-04** character/text 补无限 text/bytea 语义、typmod、blank padding、encoding、collation 和 Unicode 行为；当前 65535 等项目限制不是 PG 限制。
- [x] **TYPE-05** bytea 补全部 operators/functions、binary I/O 和大值 TOAST 行为。
- [ ] **TYPE-06** date/time/timestamp/timestamptz/interval 补微秒精度、BC/infinity、完整 timezone database、DST、timezone abbreviation、typmod 和所有边界值。
- [ ] **TYPE-07** boolean 保持真正三值类型，避免预处理阶段把 `TRUE/FALSE` 文本改成 `1/0` 引起类型偏移。
- [ ] **TYPE-08** enum 补 catalog ordering、rename/add value 的并发可见性、比较/hash 和 dump/restore。
- [ ] **TYPE-09** geometric types 补 PostgreSQL binary representation、全部 operator/function、NaN/边界和 GiST/SP-GiST opclass。
- [ ] **TYPE-10** inet/cidr/macaddr 补完整网络运算、排序、包含、hash 和 binary protocol。
- [ ] **TYPE-11** bit/varbit 补完整位运算、移位、比较、substring 和 binary I/O。
- [ ] **TYPE-12** tsvector/tsquery 补配置/字典/parser、词干/停用词、完整 query tree、headline/rank 和 GIN/GiST opclass。
- [x] **TYPE-13** UUID 使用 16-byte RFC datum 与原生索引键，保留 PostgreSQL 宽松输入/规范输出，并实现 `gen_random_uuid()`、`uuidv4()`、`uuidv7([shift])`、版本/时间提取及 binary protocol。
- [ ] **TYPE-14** XML 补 libxml 语义、well-formed document/content、XMLTABLE/XMLNAMESPACES 和相关函数。
- [ ] **TYPE-15** JSON/JSONB 补真正 binary JSONB、完整 operators/functions、SQL/JSON、jsonpath evaluator、GIN opclass、duplicate key/numeric/collation 细节。
- [ ] **TYPE-16** array 补任意元素类型、多维 lower bounds、rectangularity、comparison/hash、array assignment、record/array binary I/O 和完整函数集。
- [ ] **TYPE-17** composite/record 补 row descriptor、anonymous record、field selection/update、comparison、I/O 和函数返回 record 推导。
- [ ] **TYPE-18** range 补 canonical/subtype diff、empty/infinite bounds、operators、aggregate 和 GiST/SP-GiST；multirange 当前只是 string-backed 名称，需要真实实现。
- [ ] **TYPE-19** domain 补任意层嵌套、multiple CHECK、NOT NULL/default、cast、全表 revalidation 和 domain-over-composite/array。
- [ ] **TYPE-20** OID 家族补 `oid`, `regclass`, `regtype`, `regproc`, `regprocedure`, `regoperator`, `regnamespace`, `regrole` 等真实 catalog resolution。
- [ ] **TYPE-21** 内部类型补 `xid/xid8/cid/tid`, `pg_lsn`, `pg_snapshot`, `aclitem`, `name`, `char`, `cstring` 等 PostgreSQL I/O/比较语义。
- [ ] **TYPE-22** pseudo/polymorphic 类型补 `anycompatible*`, `anymultirange`, `internal`, `trigger`, `event_trigger`, `table_am_handler`, `index_am_handler` 等调用约束。
- [ ] **FUNC-01** 补 PostgreSQL 数学、字符串、binary、格式化、日期时间、枚举、几何、网络、全文、XML、JSON、array/range、系统信息、管理、统计和 replication 函数族。
- [ ] **FUNC-02** 实现 aggregate catalog/executor：ordered-set、hypothetical-set、partial/combine/serialize、moving aggregate、FILTER/ORDER BY/DISTINCT 完整组合。
- [ ] **FUNC-03** 实现 user-defined operator、commutator/negator、selectivity function、hash/merge 标记和 dependency。
- [ ] **FUNC-04** volatility/strict/leakproof/parallel safety/security definer/cost/rows/SET 属性必须真正影响 planner 和 executor。
- [ ] **FUNC-05** 实现 SQL function inlining、support functions、polymorphism、variadic/default/named arguments 和重载。
- [ ] **FUNC-06** PL/pgSQL 补 records/rowtype、exceptions、diagnostics、dynamic SQL、cursors、trigger variables、subtransactions、packages of statements、plan cache 和 dependency invalidation。（SELECT INTO/scalar identity、COLLATE/timezone/DISTINCT值角色及supported function atomicity已有独立修复和组合专项验证，但变量/源列歧义、函数限定参数、writing CTE前metadata准备、INTO output demand及WHERE/ORDER/subquery/EXPLAIN函数执行仍未完成。见 `docs/issue-plpgsql-query-binding-preflight.md`、`docs/issue-plpgsql-select-into-execution-demand.md`、`docs/issue-stored-function-statement-atomicity.md`。）

## 9. 约束和数据完整性

- [ ] **CONS-01** primary key/unique 支持完整多列、NULLS NOT DISTINCT、deferrable、partitioned table 和 concurrent conflict 语义。
  - 修复前已复现可延迟唯一约束的语句结束检查差距。对编号为 1 和 2 的两行执行 `UPDATE t SET k = 3 - k`，当约束是 `UNIQUE (k) DEFERRABLE INITIALLY IMMEDIATE` 时，PostgreSQL 18.6 允许交换，本库 `145b0277` 返回 `23505` 并保留原值。普通唯一约束在两端均拒绝这条语句。
  - 显式执行 `SET CONSTRAINTS ALL IMMEDIATE` 后，带 `RETURNING` 的交换语句也复现同一差距。把两行改成相同编号时，两端都报错且不返回数据行。[PostgreSQL 唯一约束检查](https://www.postgresql.org/docs/18/index-unique-checks.html)
- [ ] **CONS-02** 普通表已支持[复合外键、空值规则与延迟检查](#fk-match-20261226)。仍需验证循环引用、分区表和并发修改时的可见性及加锁规则。
- [ ] **CONS-03** CHECK 支持 immutable dependency、NOT VALID/VALIDATE、domain/table 语义和 partition constraint 证明。
- [ ] **CONS-04** exclusion constraint 使用真实 GiST/opclass、任意表达式/操作符、多列、deferrable 和并发冲突检查。
- [ ] **CONS-05** generated column 补 PostgreSQL 18 virtual/stored 默认与限制、依赖和复制行为。
- [ ] **CONS-06** identity 补 ALWAYS/BY DEFAULT、OVERRIDING、sequence options、ALTER 和 partition/inheritance 行为。
- [ ] **CONS-07** constraint trigger 接入统一 deferred event queue，并保证 savepoint/rollback/crash 语义。
- [ ] **CONS-08** DML 的所有入口，包括 legacy、view、trigger、COPY、partition route、MERGE、ON CONFLICT，都必须经过同一约束路径。

## 10. 查询、DML 和执行语义

- [ ] **DML-01** 删除 DML 双入口；复杂 `INSERT ... SELECT`、view/CTE/partition target 全部使用结构化 ModifyTable。
- [ ] **DML-02** `ON CONFLICT` 补 index inference、partial/expression index、constraint target、复杂 expression/subquery、并发 speculative insertion。
- [ ] **DML-03** `UPDATE ... FROM`/`DELETE ... USING` 补任意 join tree、outer/lateral/subquery、重复 source row 和 `WHERE CURRENT OF`。（缺失/无法解析的 FROM/USING 来源，以及无 ON/USING 的普通来源 JOIN（递归检查）已在发布 AST 前拒绝，协议返回 42601 并验证目标行不变；这不等于完整 FROM grammar/任意来源执行已完成。见 `docs/issue-dml-03-missing-source-parser.md`。）
- [ ] **DML-04** `MERGE` 补多个 WHEN、MATCHED DELETE、NOT MATCHED BY SOURCE/TARGET、DO NOTHING、复杂 source、RETURNING 和并发规则。
- [ ] **DML-05** PostgreSQL 18 `RETURNING WITH (OLD/NEW AS ...)`、任意表达式、subquery/window、trigger 后值和协议 metadata。
- [ ] **DML-06** `COPY` 补 protocol STDIN/STDOUT、binary、PROGRAM、FREEZE、ON_ERROR、REJECT_LIMIT、HEADER MATCH、encoding 和权限。
- [ ] **QRY-01** SELECT target list 补完整 expression、SRF、row expansion、star qualification、alias visibility 和 resjunk column。（quoted JOIN 普通列、table CASE 的 AST/NULL/type、scalar function ORDER BY 的 structured/resjunk cells，以及 bounded LATERAL 外层裸列/qualified star/输出标签已分别修复提交；不等于完整 expression/SRF/row expansion。见 `docs/issue-query-projection-binding-and-lateral-scope.md`。）
- [ ] **QRY-02** FROM 补完整 LATERAL、table function、ROWS FROM、WITH ORDINALITY、TABLESAMPLE、XMLTABLE/JSON_TABLE。（LATERAL 裸外层列绑定支持无自身 FROM 的 evaluator-supported target/WHERE，以及本地列集合可由简单 base-table FROM 推知时的非冲突裸列引用；左输入现支持 simple base-table tree，叶子之间可为逗号/CROSS，或 `INNER/LEFT/RIGHT/FULL [OUTER] JOIN ... ON`，并逐行保留类型、NULL 位图和 fan-out；INNER/LEFT boolean `ON` 和 LEFT SQL NULL extension 亦在该范围测试。两步 FROM-less scalar chain、quoted alias 与一个 mixed-case quoted column 有协议回归。简单 USING 与 NATURAL INNER/LEFT/RIGHT/FULL 的裸相关键映射、复合键、RIGHT/FULL 合并键及各叶列的独立 NULL 已有协议回归；物化后的外层唯一裸列与 star、限定 star、FULL 合并键、两步链及后接简单普通 JOIN 的别名/元数据已有回归；普通查询支持非相关的 `FROM generate_series`、单列函数的 `ROWS FROM` 和 `WITH ORDINALITY`。普通表、受支持的继承表和分区表、已填充的物化视图可使用内置 `TABLESAMPLE SYSTEM`、`BERNOULLI` 和 `REPEATABLE`。自定义抽样方法、虚拟系统目录及行锁组合仍有差距，相关函数来源、多列函数定义和 `XMLTABLE`／`JSON_TABLE` 仍待补齐。[抽样测试](test-report.md#table-sample-20261212)）
- [ ] **QRY-03** join 补 USING/NATURAL 的输出列合并、FULL/outer null extension、lateral/parameterized join 和任意嵌套语义。（多表链现保留 outer join 的书写顺序，支持纯 CROSS 链、简单 top-level `ON ... AND ...` residual 条件、post-join WHERE、简单列、unary/binary/literal/cast 标量表达式、简单 CASE 和 evaluator 支持的普通标量函数投影、typed protocol metadata、列/ordinal及已投影表达式排序和 LIMIT/OFFSET；简单 USING/NATURAL 列名与复合键可合并输出并保留 FULL/outer NULL extension，普通单连接路由识别 `FULL JOIN` 和 `FULL OUTER JOIN`，简单 `alias.*` 按基表列展开。LATERAL 支持简单 base-table JOIN tree：comma/CROSS 与 `INNER/LEFT/RIGHT/FULL OUTER JOIN ... ON`，并已覆盖 NULL extension、fan-out、空左输入、限定/唯一裸列绑定、两步 FROM-less scalar chain 及 bounded quoted alias/column。简单 USING 与 NATURAL INNER/LEFT/RIGHT/FULL 左输入现按可见键映射裸相关列；物化 LATERAL 的外层裸列/star/qualified star、FULL 合并键、两步链及后接简单普通 JOIN 命名空间已有专项回归；SRF/聚合/窗口 target list、GROUP/HAVING、schema-qualified star、collation-aware ordering、更复杂 quoted/schema-qualified refs、复杂/任意嵌套 LATERAL 与 parameterized semantics 仍缺或未验证，见 `docs/issue-qry-03-multijoin-order-and-where.md` 与 `docs/issue-query-projection-binding-and-lateral-scope.md`。）
- [ ] **QRY-04** subquery 补 correlated scalar/EXISTS/IN/ANY/ALL、row comparison、decorrelation、parameter passing 和 NULL 三值逻辑。
- [ ] **QRY-05** CTE 补 recursive evaluation、SEARCH/CYCLE、materialized/not materialized、data-modifying CTE snapshot 和 visibility。
- [ ] **QRY-06** set operations 补任意 query expression、对应列类型/collation、嵌套 precedence、ALL duplicate count 和 ORDER/LIMIT scope。第959项已修复括号开头的statement路由、完整外围括号操作数、尾部注释和相应Simple/Extended执行；任意type/collation解析、通用表达式排序分页与Extended Describe仍未闭合。
- [ ] **QRY-07** aggregate/grouping 补 grouping sets 的任意组合、GROUPING/GROUPING_ID、ordered/distinct aggregate 和 functional dependency。
- [ ] **QRY-08** window 补多个 window specs、named/inherited window、所有 frame/exclusion/peer 边界、ordered-set interaction 和 spill。
- [ ] **QRY-09** DISTINCT/DISTINCT ON 补 PostgreSQL ordering 约束、NULL/collation 和可 spill 实现。
- [ ] **QRY-10** ORDER BY 补任意 expression、operator USING、NULLS、collation、stable tie handling 和 top-N/external sort。
- [ ] **QRY-11** row locking 补 `FOR UPDATE/NO KEY UPDATE/SHARE/KEY SHARE OF ... NOWAIT/SKIP LOCKED` 的完整冲突和 EPQ recheck。
- [ ] **QRY-12** inheritance/partition scan、ONLY、view rewrite 和 RLS 必须在 planner 中统一展开，不能靠文本标志或旁路扫描。
- [ ] **QRY-13** snapshot、trigger、rule、RLS、generated column 和 RETURNING 的执行顺序需与 PostgreSQL 一致。

## 11. 优化器和执行器

- [ ] **OPT-01** 建立 PostgreSQL 式 relation/path/parameterization/equivalence class/pathkey 框架，而不是直接拼单棵计划树。（当前仅有 `PlanContext` 到单一 `OpPtr` 的 builder；`PathKey` overload 保留 Sort 安全回退且忽略 equivalence classes。现有空表测试不验证路径选择，详见 `docs/issue-opt-01-path-planner-audit.md`。）
- [ ] **OPT-02** 实现 exhaustive/DP join search、GEQO 阈值、outer/semi/anti join constraints 和 bushy plan。（多表 outer join 链已禁止不安全重排并按书写顺序执行；目前仍没有 DP/exhaustive search、GEQO、semi/anti 约束搜索或 bushy plan，见 `docs/issue-qry-03-multijoin-order-and-where.md`。）
- [ ] **OPT-03** 完整 predicate implication、constant propagation、equivalence class、join removal、outer join reduction 和 partition pruning。
- [ ] **OPT-04** 完整统计：采样、null fraction、ndistinct、MCV、histogram、correlation、extended ndistinct/dependencies/MCV、表达式统计。
- [ ] **OPT-05** 实现 selectivity/cost support function、数据类型/operator/collation-aware 估算和统计失效。（已修复 `enable_nestloop=off` 被有统计的小表 join shortcut 覆盖的问题；更多代价/选择率语义仍缺，见 `docs/issue-opt-05-small-join-guc-cost-override.md`。）
- [ ] **OPT-06** parameterized path、nested-loop inner index scan、subplan/initplan、memoize 和 correlated execution。
- [ ] **OPT-07** 补 Seq/TID/TID Range/Sample/Function/Values/CTE/WorkTable/Foreign/Custom/Append/MergeAppend 扫描节点。
- [ ] **OPT-08** 补真正 index-only scan、visibility map 条件、heap fetch fallback 和 INCLUDE column。
- [ ] **OPT-09** bitmap 补 block/lossy bitmap、range predicate、parallel bitmap、recheck 和 work_mem spill。
- [ ] **OPT-10** sort/hash/aggregate/window/join 必须使用 work_mem 并支持临时文件 spill、批处理和 skew handling。
- [ ] **OPT-11** 补 Incremental Sort、Memoize、Materialize、Unique、LockRows、ModifyTable、ProjectSet、RecursiveUnion 等节点完整语义。
- [ ] **OPT-12** parallel query 补 worker pool/lifecycle、parallel-aware append/bitmap/hash、partial/final aggregate、leader participation、parallel safety。
- [ ] **OPT-13** PostgreSQL 18 AIO：异步 read queue、prefetch、io_method/io_combine_limit、统计和取消；不只等于“使用 io_uring”。
- [ ] **OPT-14** LLVM JIT：expression、tuple deform、cost threshold、EXPLAIN JIT 信息和平台构建。
- [ ] **OPT-15** generic/custom prepared plans、catalog/GUC/statistics invalidation、search_path/role/RLS 安全的 plan cache。
- [ ] **OPT-16** EXPLAIN 覆盖所有 statement/node，补 VERBOSE、COSTS、SETTINGS、WAL、MEMORY、SERIALIZE、SUMMARY、FORMAT JSON/XML/YAML 完整结构。
- [ ] **OPT-17** executor cancellation、interrupt、statement timeout、error cleanup 和 resource owner 必须贯穿全部算子/worker/I/O。CLI及wire现有协作执行/锁等待超时（第997项）；Extended Query从首个Parse/Bind/Execute/Describe消息开始计时，Parse停顿会超时且Sync可恢复；COPY FROM空闲/部分明文帧及真实TLS idle/部分record等待、COPY TO TCP输出反压超时已有覆盖。仍缺普通frontend blocking reads、TLS COPY以外输出的端到端验证、其他阻塞socket I/O、所有非协作算子/worker的中断传递及完整ResourceOwner清理。

## 12. 索引和访问方法

- [ ] **IDX-01** 实现 catalog-driven Table AM/Index AM API、handler、support routine、validator、cost estimate、build/insert/scan/vacuum callbacks。
- [ ] **IDX-02** operator class/family、strategy/support number、cross-type operator、collation 和 sort support。
- [ ] **IDX-03** B-tree 补 PostgreSQL key ordering、NULL、dedup、suffix truncation、page split/delete/recycle、fast root、high key、concurrent scan 和 corruption checks。
- [ ] **IDX-04** PostgreSQL 18 B-tree skip scan 和多列统计驱动 path 选择。
- [ ] **IDX-05** Hash 补 metapage/bucket/overflow/split、并发锁、WAL、vacuum 和 hash support function。
- [ ] **IDX-06** GIN 补 entry/posting tree、pending list/fastupdate、extract/consistent/triConsistent、vacuum、WAL 和 jsonb/array/tsvector opclass。
- [ ] **IDX-07** GiST 当前只是 flat interval sidecar；需真实 tree、union/penalty/picksplit/same/consistent/distance、KNN、WAL 和 opclass。
- [ ] **IDX-08** SP-GiST 补 radix/quad/k-d 等节点模型、choose/picksplit/inner-consistent/leaf-consistent、WAL/vacuum/opclass。
- [ ] **IDX-09** BRIN 补 page range summary tuple、revmap、autosummarize、desummarize、minmax/minmax-multi/bloom/inclusion opclass。
- [ ] **IDX-10** expression/partial index 补 immutable 检查、dependency、predicate implication、planner matching 和 HOT safety。
- [ ] **IDX-11** covering/index-only scan 补 VM、included payload、non-key attribute 和 heap visibility fallback。
- [ ] **IDX-12** partitioned index、attach/detach、parent validity 和唯一约束跨分区规则。
- [ ] **IDX-13** 真正 `CREATE INDEX CONCURRENTLY`/`REINDEX CONCURRENTLY`：invalid state、多事务阶段、等待旧 snapshot、失败恢复。
- [ ] **IDX-14** vacuum cleanup、page deletion、bulk delete、amcheck、pg_stat index/progress 和 corruption recovery。
- [ ] **IDX-15** 所有索引 DML、DDL、reindex、crash recovery、TDE、backup/restore 路径使用统一且可证明的持久化协议。

## 13. 事务、MVCC、锁和 VACUUM

- [ ] **TXN-01** 明确实现 PG 的 Read Uncommitted=Read Committed；逐语句 snapshot 和 command counter 行为一致。
- [ ] **TXN-02** Repeatable Read、Serializable、read-only/deferrable 的 snapshot 时机和错误条件一致。
- [ ] **TXN-03** tuple xmin/xmax/cmin/cmax/ctid/infomask、combo CID、HOT chain、redirect/dead line pointer 的全部可见性规则。
- [ ] **TXN-04** subtransaction 使用真实 SubXID/parent、overflow、CLOG/pg_subtrans、resource owner 和错误状态。
- [ ] **TXN-05** savepoint 回滚 catalog、locks、files、deferred events、portals、LISTEN/NOTIFY 和 sequence 相关状态。
- [ ] **TXN-06** 2PC 使用全局 durable prepared transaction state，恢复 locks/subxacts/invalidation/notify，并支持跨 backend 管理和清理。
- [ ] **TXN-07** 完整 heavyweight lock modes/conflict matrix、fast-path locks、lock queue fairness、deadlock soft edge/reorder 和 wait events。
- [ ] **TXN-08** tuple locks、MultiXact、key-share/no-key-update、EPQ 和 FK/unique 冲突的锁规则。
- [ ] **TXN-09** predicate lock 在 relation/page/tuple/index range 间升级，覆盖所有访问方法和空范围。
- [x] **TXN-10** advisory lock 的 session/transaction 两类、two-int key、shared/exclusive、try-lock 和 cleanup。
- [ ] **TXN-11** commit/abort/group commit 顺序、synchronous_commit 级别、commit timestamp 和 WAL flush wait。
- [x] **TXN-12** LISTEN/NOTIFY 在事务提交后投递、rollback 丢弃、payload/channel 规则、跨 session/backend 队列和协议异步通知。
- [ ] **VAC-01** VACUUM 的 prune/freeze/index cleanup/truncate、visibility/freeze map、failsafe 和 wraparound 防护。
- [ ] **VAC-02** autovacuum launcher/worker、per-table thresholds/cost delay、worker slots、anti-wraparound 优先级和冲突取消。
- [ ] **VAC-03** VACUUM FULL 使用 transactional table rewrite/swap；ANALYZE/VACUUM option 与 progress view 对齐。（截至 2026-11-19，默认 `VACUUM FULL` 可在一次事务中重写主表和长值存储，`ANALYZE` 和 `VACUUM (ANALYZE)` 可指定列清单。三个维护命令可用进度视图直接观察。跨越重写的时间点恢复、`FREEZE` 和完整进度统计仍待完成。详见 `docs/issue-vac-03-maintenance-options.md`。）
- [ ] **VAC-04** HOT eligibility 必须考虑所有索引（含 expression/partial）和 page space；chain pruning 与 concurrent snapshot 安全。

## 14. 存储、WAL、checkpoint 和恢复

- [ ] **STO-01** 定义稳定 on-disk format、control file、system identifier、catalog version、block size、endianness 和 feature flags。
- [ ] **STO-02** relation locator/fork/segment 布局、database/tablespace OID 和临时 relation 命名对齐内部模型。
- [ ] **STO-03** page header、item identifier、tuple/varlena/toast pointer、special space、LSN/checksum 的兼容且自描述格式。（布局 v5 已绑定物理块号并拒绝 v5 页错块；v4 首次 dirty mark 升级。完整 PostgreSQL checksum、tuple/varlena/TOAST 与 LSN 兼容仍缺，详见 `docs/issue-sto-03-page-identity.md`。）
- [ ] **STO-04** Buffer Manager 补 shared hash/partition locks、buffer content locks、I/O-in-progress、prefetch、bulk strategy、ring buffer 和 resource owner pin cleanup。（已修复 `invalidateAll()` 复用仍 pinned frame 的错误；更完整 Buffer Manager 仍缺，详见 `docs/issue-sto-04-buffer-invalidation-pins.md`。）
- [ ] **STO-05** FSM/VM 持久化、crash rebuild、all-visible/all-frozen 和 index-only/VACUUM 交互。（已修复简化 VACUUM 不检查 visibility horizon 却误设 all-visible 的问题；现在保守清除此位，见 `docs/issue-sto-05-vacuum-visibility-horizon.md`。完整 horizon、all-frozen、FSM/VM crash rebuild 与 index-only 集成仍未完成。）
- [ ] **STO-06** TOAST 补 varlena short/compressed/external datum、storage strategy、toast_tuple_target、pglz/lz4、dedup/delete/vacuum 和索引一致性。（当前有自定义压缩分块、索引一致性检查及快照安全的 orphan vacuum；PG varlena/external pointer、列级存储策略、可配 target、PGLZ/LZ4 与 dedup 仍缺，详见 `docs/issue-sto-06-toast-format-audit.md`。）
- [ ] **WAL-01** WAL resource manager 记录 heap/index/catalog/fsm/vm/toast/multixact/sequence/standby 等所有资源变化。（目前有 heap/index/XACT/checkpoint/SMGR 的子集；TOAST 部分依提交前落盘、特殊索引部分依事务边界重建，catalog 记录不含可重放行状态；FSM/VM、sequence、multixact、standby 等完整 WAL/replay 仍缺，详见 `docs/issue-wal-01-resource-manager-coverage-audit.md`。）
- [ ] **WAL-02** WAL insertion、page LSN、full-page image、compression、continuation、segment switch、recycling 和 concurrent writer 规则。（本地已有 CRC32C、对齐、连续跨段 I/O、fsync/group commit、checkpoint 页镜像、全零空白省略、可选 PGLZ 压缩及部分归档和回收功能。仍缺 PostgreSQL WAL 页头、续接记录、LZ4、Zstandard 和完整的并发写入及整页镜像规则。详见 `docs/issue-wal-02-insertion-segments-audit.md`。）
- [ ] **WAL-03** checkpoint 补 redo horizon、dirty buffer scheduling、checkpoint completion、control file、WAL retention 和节流。（本地 checkpoint 已实现 cache flush/WAL barrier、事务空闲门控、checkpoint WAL与sidecar LSN、archive-gated truncate；redo horizon、PG控制文件/completion协议、成熟的dirty-buffer调度和节流仍缺，详见 `docs/issue-wal-03-checkpoint-audit.md`。）
- [ ] **WAL-04** restartpoint、recovery consistency、recovery conflict、hot standby snapshot、timeline history 和 promotion。（现有离线redo/undo及PITR timeline fork有专项覆盖；restartpoint、standby snapshot/conflict、timeline history chain与promotion仍缺，详见 `docs/issue-wal-04-standby-and-timeline-audit.md`。）
- [ ] **WAL-05** recovery 必须是 redo-based 状态机；当前额外 before-image undo 模型需证明与 steal/no-force、并发 checkpoint 的所有 crash window 一致。（修复启动恢复遍历未初始化活动事务集合导致的 SIGSEGV；真实 `SIGKILL` 矩阵12/12通过。undo/replay与redo状态机、并发checkpoint及所有崩溃窗口仍未证明，见 `docs/issue-wal-05-startup-recovery-crash-matrix.md`。）
- [ ] **WAL-06** 数据页、所有索引和元数据 checksum；补离线/在线启停与 `pg_checksums`/verify 工具等价物。（heap页及B+Tree子集已有自定义checksum；新B+Tree `0xC552` 将block number纳入CRC，旧 `0xC551` 需REINDEX才具备此保护；Hash/Bloom/GIN/BRIN/GiST/SP-GiST 新格式有自定义checksum、旧版明确列为unchecked；离线 verifier 扫描 `.idx`/`.idx_*`、`.hidx`、`.bidx`、`.gin`、`.brin`、`.gist`、`.spgist` 并单列 legacy 未校验数量，但不解析B+Tree拓扑、GIN postings或BRIN/GiST/SP-GiST entries语义；全部metadata仍缺统一checksum，也无enable/disable/rewrite/progress workflow，见 `docs/issue-wal-06-index-checksum-coverage.md`。）
- [ ] **WAL-07** 目录/fsync/rename/link/unlink 顺序覆盖 ext4/XFS、跨设备表空间、磁盘满、partial write、torn write 和 power-loss。（补 `CREATE/DROP SCHEMA` 标记失败恢复与持久化、`CREATE/DROP/RENAME DATABASE` 集群父目录同步、`RENAME/DROP SEQUENCE` fsync 失败回滚、`tlist.lst` 原子固定记录发布，以及 LargeObject 目录/空对象创建耐久性；启动清理失败会 fail-closed，相关故障注入回归通过。LOB object file 访问现拒绝符号链接；write/truncate fsync 内容，DROP 先同步 canonical-name 删除，目录 fsync 失败则尝试恢复并同步原名，`large_object_drop_durability_test` 覆盖两种 barrier 结果。持续 EIO 下的 rollback 仍可能是 indeterminate，且事务/WAL 边界未接入。DROP/RENAME 表在目录持久化失败后的多文件 DDL 仍可能是 indeterminate，调用方须重查。ext4/XFS、跨设备全流程、ENOSPC、partial/torn write 与真实 power-loss 仍未覆盖，见 `docs/issue-wal-07-no-replace-schema-marker-durability.md`。）
- [ ] **WAL-08** unlogged/temp relation、2PC、sequence、DDL、logical slot 在 crash 后的专门恢复规则。（当前临时表页重放使用活动日志或同一时间线的归档创建记录验证归属，支持受测的重复崩溃启动，`stale_temp_startup_recovery_test` 通过。覆盖范围和缺失归档结果见[恢复测试](test-report.md#temporary-table-crash-recovery-20261119)。历史上的临时文件枚举、REINDEX 和其他崩溃状态见[临时表枚举记录](issue-wal-08-stale-temp-startup-recovery.md)与[集成记录](issue-ready-source-integration.md)。）
- [ ] **STO-07** 大对象补 catalog、ACL、事务、64-bit offset、lo_* API、protocol/libpq 和 vacuum。（存储文件访问现拒绝 object-file 符号链接、拒绝初始化时的 `.lobjects` symlink，并为读写/截断使用验证过的普通文件描述符；该窄项有 `large_object_symlink_guard_test` 覆盖。目录描述符未被 manager 全生命周期固定，父目录并发替换不在覆盖范围内；catalog/ACL、WAL/事务、完整 64-bit/API/protocol/libpq 与 vacuum 仍缺，见 `docs/issue-sto-07-large-object-path-integrity.md`。）
- [ ] **STO-08** TDE 使用成熟密码库和审计过的 AEAD/KMS 方案；补索引/WAL/temp/backup 全覆盖、密钥轮换、per-database key 和灾难恢复。自研 SHA-256-CTR+EtM 不应直接作为生产加密承诺。

## 15. 复制、高可用和备份

- [ ] **REPL-01** physical replication connection、`IDENTIFY_SYSTEM`、`START_REPLICATION`、CopyBoth、keepalive/feedback 和 WAL sender/receiver。
- [ ] **REPL-02** standby startup/replay、read-only query、recovery snapshot、冲突处理、`hot_standby_feedback`。
- [ ] **REPL-03** physical/logical replication slot 持久化、restart/confirmed LSN、WAL retention、xmin/catalog_xmin、drop/advance/copy/sync/failover。
- [ ] **REPL-04** synchronous replication、remote_write/flush/apply、priority/quorum、sync standby reconfiguration 和 commit wait。
- [ ] **REPL-05** cascading replication、timeline follow、promotion、rewind 和 split-brain 运维边界。
- [ ] **REPL-06** logical decoding 必须从 WAL 解码 committed transaction，而不是 DML 写路径旁路采集。
- [ ] **REPL-07** 实现 wire-compatible `pgoutput`、protocol v1-v4、large transaction streaming、2PC、origin、binary、schema/type messages。
- [ ] **REPL-08** publication 补 column list、row filter、partition root、publish_via_partition_root 和 ALTER 行为。
- [ ] **REPL-09** subscription/apply worker、initial table sync、replication origin、conflict、disabled slot、two-phase、failover slot。
- [ ] **REPL-10** logical decoding plugin API、snapshot export、reorder buffer、spill 和 output plugin lifecycle。
- [ ] **BACKUP-01** online base backup protocol/API、start/stop backup、backup_label、tablespace map、WAL inclusion 和 throttling。
- [ ] **BACKUP-02** backup manifest、checksums、验证工具和损坏/缺文件诊断。
- [ ] **BACKUP-03** PostgreSQL incremental backup/backup summary 和 `pg_combinebackup` 等价链路。
- [ ] **BACKUP-04** PITR 补 `restore_command`、recovery.signal/standby.signal、name/time/xid/LSN/immediate target、inclusive/action/pause。
- [ ] **BACKUP-05** 多 timeline archive、history file、archive cleanup、archive module/command retry 和安全 shell substitution。
- [ ] **BACKUP-06** `pg_dump`/`pg_restore` 兼容的 schema/data/archive 格式、依赖排序、parallel dump/restore、large object、ACL/owner。
- [ ] **BACKUP-07** `pg_rewind`、promote 后重新加入、备份恢复演练和 RPO/RTO 证据。

## 16. PostgreSQL 协议和客户端兼容

- [ ] **PROTO-01** 协议 3.0/3.2 negotiation、startup parameters、ParameterStatus、BackendKeyData、ReadyForQuery 状态完整性。
- [ ] **PROTO-02** Simple Query 多 statement、implicit transaction、empty query、command tag 和错误后跳过规则。
- [ ] **PROTO-03** Extended Query Parse/Bind/Describe/Execute/Close/Flush/Sync、unnamed replacement、portal suspension、error recovery 和 pipelining。
- [ ] **PROTO-04** RowDescription/DataRow 使用准确 type OID/typmod/table OID/attnum/format；不能由文本输出猜列。
- [ ] **PROTO-05** 所有内置/用户类型的 text/binary input/output，尤其 numeric、array、range/composite、jsonb、inet、interval、bytea。
- [ ] **PROTO-06** COPY IN/OUT/BOTH、CopyData/Done/Fail 和流式 backpressure。
- [ ] **PROTO-07** CancelRequest 使用 backend PID/secret key，在阻塞锁、I/O、并行 worker 和长算子中及时生效。
- [ ] **PROTO-08** ErrorResponse/NoticeResponse/NotificationResponse 全字段和 SQLSTATE；异步消息可以在查询之间/期间发送。
- [ ] **PROTO-09** SSLRequest/GSSENCRequest、TLS negotiation、证书、SNI、channel binding 和 secure renegotiation policy。
- [ ] **PROTO-10** replication mode 与 physical/logical streaming protocol。
- [ ] **PROTO-11** Unix-domain socket、IPv4/IPv6、keepalive、TCP user timeout、client_encoding 和 locale。
- [ ] **PROTO-12** 建立并持续运行 libpq、psql、JDBC、Npgsql、psycopg、pgx、SQLAlchemy、Django、Hibernate 兼容套件。
- [ ] **CLIENT-01** 提供或兼容 `psql` 元命令、COPY、describe、变量、脚本错误控制和密码处理。
- [ ] **CLIENT-02** 工具链：initdb、pg_ctl、createdb/dropdb、createuser/dropuser、vacuumdb、reindexdb、clusterdb、pg_isready、pgbench。

## 17. 安全、认证和权限

- [ ] **SEC-01** `pg_hba.conf` 完整 record type、samehost/samenet、replication、database/role list、include、map、reload 和错误诊断。
- [ ] **SEC-02** 认证方法：peer/ident、cert、LDAP、PAM、RADIUS、GSSAPI/Kerberos、SSPI、BSD、OAuth；不支持时明确拒绝而非近似。
- [ ] **SEC-03** SCRAM-SHA-256-PLUS/channel binding、iteration policy、verifier lifecycle、password encryption GUC 和 credential rotation。
- [ ] **SEC-04** TLS 使用真实 OpenSSL 构建作为发布门槛，补协议 negotiation、client cert、CRL/OCSP、cipher/min protocol、reload 和统计。
- [ ] **SEC-05** role membership 补 INHERIT/SET/ADMIN option 的 PostgreSQL 18 语义、grantor/dependency、循环和 DROP/REASSIGN OWNED。
- [ ] **SEC-06** ACL item 和所有对象类型：database/schema/table/column/sequence/function/procedure/language/type/domain/FDW/server/tablespace/large object/parameter。
- [ ] **SEC-07** default privileges 使用 catalog，并正确作用于 owner/schema/object type/large object。
- [ ] **SEC-08** RLS 补 planner/rewrite integration、policy dependency、partition/inheritance、prepared plan、leakproof ordering 和完整 owner/bypass/force 规则。
- [ ] **SEC-09** SECURITY DEFINER/INVOKER 的 user identity、search_path、防对象劫持、SET 配置和异常恢复。
- [ ] **SEC-10** view security_barrier/security_invoker、function leakproof、row security 与 optimizer pushdown 的安全证明。
- [ ] **SEC-11** `SECURITY LABEL` provider、sepgsql/MAC hook；当前 label 文件不是强制访问控制。
- [ ] **SEC-12** COPY/PROGRAM、file read/write、large object、extension/library load 的超级用户/预定义角色权限和路径防护。
- [ ] **SEC-13** 审计日志需防篡改、结构化、敏感参数脱敏、rotation/retention；同时明确它不是 PostgreSQL 核心兼容能力。

## 18. 系统目录、information_schema、监控和运维

- [ ] **MON-01** `pg_catalog` 补 PostgreSQL 18 system catalogs/views/functions 的结构、OID、类型和权限过滤。
- [ ] **MON-02** 继续补全 `information_schema` 的标准视图和角色可见性。已覆盖部分视图，包括 [attributes](#info-attributes-20261225)、[sequences](#sequence-view-20261225)、tables、columns、routines、views 和 triggers。
- [ ] **MON-03** 统计子系统补 shared/persistent counters、snapshot semantics、reset、track_* GUC、function/SLRU/WAL/checkpointer/bgwriter/I/O 统计。
- [ ] **MON-04** `pg_stat_activity` 目前仅有 `pid/datname/usename/state/query` typed 子集，且 query 文本已按本人/superuser/`pg_read_all_stats`过滤（第995项）；仍需补 `query_id`、xact/query start、wait_event_type/event、backend type、client、leader pid 等 PostgreSQL 18 字段与完整权限/快照语义。
- [ ] **MON-05** `pg_locks` 补全部 locktag/mode/granted/fastpath/waitstart 和 predicate locks。
- [ ] **MON-06** 复制/归档/SSL/GSS/subscription/slot/recovery 统计视图。
- [ ] **MON-07** PostgreSQL 18 `pg_stat_io`、`pg_aios`、WAL/checkpointer/slru 和 backend memory context 视图。
- [ ] **MON-08** ANALYZE/VACUUM/CREATE INDEX/CLUSTER/COPY/base backup progress views。（已提供 ANALYZE、VACUUM、VACUUM FULL 三种实时进度的单表查询，其他维护命令、目录身份和完整阶段仍待补齐。）
- [ ] **MON-09** `pg_stat_statements` 补 queryid/jumble、plans、rows、block/WAL/JIT/parallel、reset/minmax、容量淘汰和权限。
- [ ] **MON-10** logging collector、stderr/csvlog/jsonlog/syslog、rotation、log_line_prefix、statement/duration/error verbosity 和采样。
- [ ] **MON-11** auto_explain、pg_buffercache 等应通过真实 extension 或清楚标注为内置兼容视图，字段必须对齐。
- [ ] **OPS-01** 配置采用 data directory/control file/GUC context/source/reload/restart 语义；当前大量状态依赖启动 CWD。
- [ ] **OPS-02** `SHOW ALL`/`pg_settings` 补完整 name/setting/unit/category/context/source/min/max/enum/pending_restart。
- [ ] **OPS-03** SIGHUP/reload、smart/fast/immediate shutdown、startup lock/PID file、crash restart 和 child supervision。
- [ ] **OPS-04** 日志、WAL、数据、temp、archive 的目录/权限/umask/ownership 和服务管理约定。
- [ ] **OPS-05** 磁盘空间、inode、FD、内存、CPU、I/O、连接风暴和慢客户端的监控及保护。

## 19. 扩展、FDW、过程语言和生态

- [ ] **EXT-01** `CREATE EXTENSION` 控制文件、SQL install/update、version graph、relocatable/schema、membership、dependency、dump/restore。
- [ ] **EXT-02** 动态库加载、fmgr ABI、Datum/NullableDatum、memory context、PG_FUNCTION_INFO、error/interrupt 安全。
- [ ] **EXT-03** 自定义 base/composite/range/multirange type I/O、typmod、analyze、subscript handler。
- [ ] **EXT-04** 自定义 function/procedure/aggregate/operator/cast/collation/conversion 的真实 catalog 驱动执行。
- [ ] **EXT-05** index/table access method API、operator class/family 和 WAL for extensions。
- [ ] **EXT-06** planner/executor/utility/object access/emit log 等 hooks 和 CustomScan API。
- [ ] **EXT-07** shared memory/LWLock tranche/dynamic shared memory、shared preload/session preload。
- [ ] **EXT-08** background worker 注册、启动时机、restart、signal、DB connection 和 shared memory。
- [ ] **EXT-09** procedural language handler/validator/inline handler；PL/Python、PL/Perl、PL/Tcl 等生态接口。
- [ ] **FDW-01** FDW handler/validator、foreign server/user mapping、GetForeignRelSize/Paths/Plan、scan/modify/direct modify、transaction callbacks。
- [ ] **FDW-02** IMPORT FOREIGN SCHEMA、parameterized pushdown、join/aggregate pushdown、async foreign scan 和 EXPLAIN。
- [ ] **EXT-10** logical decoding output plugin、archive module、OAuth validator module 和 injection point 等 PG18 扩展点。
- [ ] **EXT-11** 兼容常用扩展的现实前提：pg_stat_statements、auto_explain、pg_trgm、btree_gin/gist、hstore、citext、uuid-ossp、postgres_fdw 等。

## 20. 工程质量、发布和生产化

- [x] **ENG-01** 修正文档事实漂移：README、RELEASE-NOTES、CHANGELOG、feature-gaps 和 production-status 中存在互相冲突的 PASS 数、版本和“已完成”描述。
- [x] **ENG-02** 修正版本单一事实源：`version.h` 的 `MAJOR/MINOR/PATCH` 当前仍是 0/1/0，而字符串与 CMake 是 0.2.0。
- [ ] **ENG-03** 每个 release 必须在 clean worktree、固定 compiler/dependency、真实 TLS 构建上完成全量测试并保存机器可读报告。
- [ ] **ENG-04** 单元测试之外增加 SQLLogicTest、PostgreSQL regression/isolation test 移植、ORM suites 和随机 differential SQL。
- [ ] **ENG-05** parser/expression/protocol/WAL/page/catalog/backup 输入 fuzzing，以及 corpus/minimization。
- [ ] **ENG-06** fault injection 覆盖每个 write/fsync/rename/unlink/alloc/thread/lock/WAL point，配合 power-cut 模拟和恢复不变量检查。
- [ ] **ENG-07** TSAN/ASAN/UBSAN/LSAN、debug assertions、不同优化级、GCC/Clang 和 32/64-bit/endianness 策略持续运行。
- [ ] **ENG-08** 并发 history checking：事务隔离用 Elle/Jepsen 风格验证，而不是只看测试返回 PASS。
- [ ] **ENG-09** 长时间 soak、连接风暴、锁风暴、checkpoint/vacuum/backup/DDL/DML 混合、磁盘慢/满/错误测试。
- [ ] **ENG-10** pgbench/TPC-C/TPC-H/TPC-DS 与 PostgreSQL 同硬件基准，记录吞吐、p50/p95/p99、WAL 放大、CPU、内存、I/O。
- [ ] **ENG-11** crash-compatible upgrade/downgrade、catalog migration、rollback plan 和长期 on-disk compatibility 测试。
- [ ] **ENG-12** 发布二进制、包管理、容器、SBOM、依赖/CVE、签名、reproducible build 和支持平台矩阵。
- [ ] **ENG-13** 安全评审：密码学、协议、SQL 权限、文件路径、extension/load、backup/restore、DoS 和敏感日志。
- [ ] **ENG-14** 明确 SLA、支持范围、已知限制、数据恢复手册、备份恢复演练和 incident response。
- [x] **ENG-15** 建立兼容版本策略：是“接受 psql 的自有 DBMS”，还是“PostgreSQL 18 行为兼容”；两种目标的验收标准完全不同。

## 21. 非 PostgreSQL 语法和行为偏移

这些能力可以作为项目扩展保留，但必须放入显式 compatibility mode，不能混入 PostgreSQL 模式：

- [x] **DIV-01** `USE DATABASE`：PostgreSQL 连接建立后不能用 SQL 切换 database。
- [x] **DIV-02** `REPLACE INTO`：MySQL 语法；PostgreSQL 使用 `INSERT ... ON CONFLICT`。
- [x] **DIV-03** `LOAD DATA INFILE`：MySQL 风格；PostgreSQL 使用 `COPY`/psql `\copy`。
- [x] **DIV-04** `SELECT ... INTO OUTFILE`：MySQL 风格；PostgreSQL `SELECT INTO` 是建表。
- [x] **DIV-05** `DESC`/`DESCRIBE`、`VIEW TABLE`、`VIEW DATABASE`、`SHOW USERS/ROLES/POOLS` 等是项目命令或客户端元命令风格。
- [x] **DIV-06** `AUTO_INCREMENT`、unsigned integers、`TINYINT`、`DATETIME`、`BLOB`、`NCHAR/NVARCHAR`、`BINARY/VARBINARY` 是兼容别名或非 PG 类型。
- [x] **DIV-07** `CREATE FULLTEXT INDEX`、`CREATE HASH INDEX` 等快捷语法不是 PostgreSQL 的标准写法；PG 使用 `CREATE INDEX ... USING ...` 和 operator class。
- [x] **DIV-08** `CREATE ASSERTION` 被当作 compatibility object 接受，但 PostgreSQL 18 自身也没有实现 SQL assertion；项目当前更没有约束运行时。
- [x] **DIV-09** 普通 SQL 形式的 `CREATE/DROP REPLICATION SLOT` 和 `SHOW LOGICAL ...` 是项目接口；PostgreSQL 通过 replication protocol 或系统函数管理/消费槽。
- [x] **DIV-10** `DUMP`、`BACKUP DATABASE`、`RESTORE DATABASE`、`RESTORE ... PITR`、`CLEAR PLAN CACHE` 是项目命令，不是 PostgreSQL SQL reference 命令。
- [x] **DIV-11** `SET GLOBAL` 和部分 `SHOW` 命令是 MySQL 风格，不是 PostgreSQL GUC 语法。
- [ ] **DIV-12** 内置 PgBouncer 风格连接池、TDE、`BACKUP/RESTORE DATABASE` 是项目扩展，不等于 PostgreSQL 核心同名能力。
- [x] **DIV-13** 默认端口、数据目录和启动 CWD 状态布局与 PostgreSQL 不同，应避免给工具造成“这是 PostgreSQL cluster”的假象。
- [x] **DIV-14** 对仅保存兼容记录的命令返回“created/loaded/altered”会误导用户；应改为 feature-not-supported，直到运行时真正存在。

## 22. 建议实施顺序和验收门

### Gate 0：先定义目标，不再按关键词追功能

1. 冻结一份 PostgreSQL 18 compatibility contract。
2. 建立 183 命令和各功能族的自动化 matrix。
3. 建立 PostgreSQL differential、isolation、crash 和 protocol 测试框架。
4. 所有未实现骨架统一返回 `0A000`，禁止“保存记录后报告成功”。

### Gate 1：统一内核执行边界

1. 完成 binder/type inference/rewrite。
2. DQL/DML/utility 全部 typed AST 执行。
3. 结构化 result/error/SQLSTATE。
4. 删除 legacy 文本结果和语义 rewrite。

验收：复杂 SQL 不进入字符串 fallback；协议层不解析 `std::cout`；同一语句 CLI/协议结果完全一致。

### Gate 2：catalog 和事务化 DDL

1. catalog 关系化、MVCC/WAL 化。
2. object/owner/ACL/dependency 全集。
3. DDL 无隐式提交并支持 savepoint/crash recovery。
4. schema/search_path/temp/partition/trigger/view 统一 catalog 驱动。

验收：随机 DDL transaction 在任意 kill point 后与 PostgreSQL 的可见对象集合一致。

### Gate 3：存储、索引和 MVCC 正确性

1. XID/MultiXact/freeze/autovacuum。
2. 完整 SSI/predicate lock。
3. 所有索引使用真实 AM、WAL、vacuum、concurrent build。
4. work_mem spill、resource owner、故障注入。

验收：隔离测试、长稳、故障注入、索引一致性和恢复矩阵全部通过。

### Gate 4：协议、安全和工具兼容

1. protocol/COPY/binary/SSL/cancel/pipeline。
2. ACL/RLS/SECURITY DEFINER/认证。
3. libpq/psql/JDBC/ORM matrix。
4. catalog/information_schema/monitoring/tooling。

验收：主流 PG client 和 ORM 无项目专用分支即可完成迁移、事务、COPY、DDL 和 introspection。

### Gate 5：备份、复制和 HA

1. base backup/manifest/incremental/PITR 多 timeline。
2. physical streaming/hot standby/sync replication/slots。
3. WAL-based logical decoding/pgoutput/subscription。
4. promote/rewind/failover 演练。

验收：持续写入下完成备份恢复、主备切换、故障重加入，满足明确 RPO/RTO 且无数据分叉。

### Gate 6：扩展生态和高级性能

1. extension/fmgr/hooks/background worker/FDW/PL。
2. 完整统计/path planner、parallel、AIO、JIT。
3. pg_upgrade、发布包、长期兼容和安全审计。

真正做到 PostgreSQL 等级是一个多年、多人、持续验证的数据库工程，不应继续沿用旧文档中“单人几十周即可完整对齐”的估算。

## 23. PostgreSQL 官方对标来源

2026-10-01 第917项 source `f469eed0`，D合并 `46e5969e`：BIGINT／NUMERIC SUM经serial／parallel GroupAggregate的15位double输出丢精度，旧915强wire及actual failed=1真实保留；legacy三聚合路径另仍执行int64累加，旧Table定向signed-overflow sanitizer在MAX＋MAX真实报runtime error／exit1。按真实scalar column type选exact Numeric accumulator，BIGINT超int64、NUMERIC全部小数位与NULL维持；float输入保留原floating路径。legacy删除未使用的有符号累加，补有效数值count及NULL跳过，让flat／group／grouping sets都用精确结果。新native覆盖三legacy API、serial／parallel两种group shape、真实300输入worker分组、最小值和NULL；最终10 C++、专项、8wire邻居／完整协议及9不同actual均exit0，独立Table signed-overflow instrumentation重跑专项亦exit0（不是全库UBSan／ASan）。真实PG18.6相同强oracle全部通过，无numeric tolerance放宽。初版去掉legacy累加后没有同步SUM count，native及完整协议SUM=0真实失败，已修正并全部重跑闭合，原日志保留。两个CPP-only真实重编＋916Dml／914Network／908正式其他对象冻结组合，逐个cmp source，无header／layout／disk变更，不称独立冷构建。组合应430 C++／159E2E／428actual；根／A仍冻结2d2db1d0（到915／916，429／158／427），根正式production exit0，A完整脚本运行，之后再以同源正式binary跑427全差分，不混入917。完整numeric／float语义、expression aggregate、overflow／binary、907temp SERIAL及其余总清单未完成。913真实PG已核实CHAIN须显式block且END／ABORT／WORK／TRANSACTION／注释分割选项合法；新的chained-origin abort READ ONLY恢复差异单独留918继续。总账273仍24 complete／138 partial／96 unverified／15 deferred_by_user，不push，Actions禁用。

2026-10-01 第915项 source `5f19850a`，D合并 `c3882b66`（含独立916前置 `3eb708e0`）：合法BIGINT INT64_MIN与INF失败／NULL sentinel冲突，原INSERT／UPDATE22023、原native insert abort134保留。storage内部改用optional checked decimal；v2 heap依真实NULL bitmap决定NULL，保留旧nullable无bitmap格式的sentinel限制且不做disk迁移。materialized OLD／NEW、typed matcher、FK referenced image、RETURNING／logical image及UPDATE／INSERT／DELETE undo index提取绑定各自NULL bitmap；真实强wire曾依次复现WHERE漏行、UPDATE RETURNING空值、负谓词legacy回退（独立916）及SP restore后secondary index丢键致DELETE58030，失败日志全部保留。最终真实PG18.6相同完整wire oracle、专项、15 C++（12邻居＋3 rollback heap／WAL failure）、10wire邻居、完整协议和9个不同actual case均exit0；MIN／MAX／NULL、BETWEEN／IS NULL、PK duplicate、secondary IndexScan、NULL↔MIN UPDATE、精确RETURNING、SP恢复后删除与COPY验证通过，故障注入的rollback incomplete诊断为既有测试预期且全exit0。Table CPP-only重编，逐个cmp源文件后重链916Dml／914Network／908正式真实对象，无既有header／layout／disk改变，不称独立冷构建或整库sanitizer证明。首次native夹具误用API／未清空追加输出vector的问题已独立纠正，原失败记录不冒充产品复现；强wire断言未放宽。组合应429 C++／158E2E／427actual，正式生产／整套／全差分需新冻结验收，旧9f的426／153／424全exit0不代替它。SUM／AVG精确大值、legacynullable格式、其他codec／numeric overflow与完整TYPE-02及其他族仍未完成；907temp SERIAL和913无block CHAIN继续。总账273仍24 complete／138 partial／96 unverified／15 deferred_by_user，不push，Actions禁用。

2026-10-01 第916项 source `3eb708e0`，D合并 `660f10d1`：parser把负整数／显式正整数条件表示为UnaryOp，DML bridge原只接受LiteralExpr而退回旧路径，UPDATE／DELETE漏RETURNING且可误改／误删不匹配行；旧914强wire及actual failed=1均保留。新增严格的单层signed integer literal绑定，只接受未加引号十进制数字token并保留字符串大小／signed spelling（INT64_MIN不先转换positive int64），不把cast／text／其他表达式误折叠。真实PG18.6 oracle、专项wire、10 C++、9邻居／完整协议、9个不同actual case全部exit0；负条件、显式+条件、AND、quoted column、NULL不匹配、exact affected tag及全部未匹配行保持均校验。DmlExecutor CPP-only重编＋914Network／908正式其他对象冻结组合，source逐个cmp，无header／layout／disk变更，不称独立冷构建。最初邻居选择使用不存在case而exit1已保留，最终实存9case重跑无allowlist通过。与915存储修复的组合仍在验：915新wire又发现savepoint恢复时BIGINT最小值secondary index丢键（DELETE58030），已保留原失败并继续修复；915尚未提交。根9f完整426／153／424全exit0仅属到909／908冻结基线，不含916。其他numeric predicate、legacy fallback、SUM溢出、907temp SERIAL、913无block CHAIN及其余总清单未完成，不push，Actions禁用。

2026-10-01 冻结 `9f86fa62`（source `7baa97e9`，仅到909／908）的正式验收已全部闭合：根正式production真实全header重编exit0，A完整脚本426/426 C++及153/153协议/E2E exit0（`/tmp/dbms-tests-abort-cleanup-908-909.log`），根同源正式二进制424/424真实PG18.6差分exit0（`/tmp/dbms-pgdiff-abort-cleanup-908-909.log`，cases=424 failed=0，424个不同[OK]）。这份全量结果不包含后来911／912／914的source；三项已各自定向验收，组合正式全量待下一冻结轮次。915仍在隔离修复BIGINT最小值：原INSERT／UPDATE拒绝、UPDATE RETURNING丢值及DELETE typed matcher漏行均保留失败记录，尚未提交或计通过。907临时SERIAL及其他未完成族继续。总账仍273：24 complete／138 partial／96 unverified／15 deferred_by_user，不push，Actions禁用。

2026-10-01 第914项 source `462ceffe`，D合并 `892664fa`：COPY scalar SMALLINT／INT／BIGINT非法输入原22023而非22P02，旧911强wire exit1保留。新增独立IntegerTextCodec，在COPY field boundary按真实signed width解析并canonical decimal；非法syntax22P02、超范围22003，保留PG decimal／0x／0o／0b、前导sign、单underscores（base prefix后可单underscore）、周围whitespace和small-overflow/trailing-invalid与huge-overflow的错误优先次序，NULL optional与array field不误转。真实PG18.6完整codec wire oracle、项目专项、8 C++（含新unit）／单独ASan＋UBSan、9邻居／完整协议及9不同actual全exit0；late-row失败清掉前行但原表已提交数据保持，CopyDone后I／无COPY CommandComplete，valid边界与NULL bitmap保持。Network CPP-only＋新增纯header helper与冻结组合真实objects重链，无既有类layout或disk变更，不称独立冷构建。该codec native可解析INT64_MIN，但storage仍以INF sentinel拒绝该值；独立915 originalactual已cases=1 failed=1，INSERT／UPDATE22023及missing row均保留，不把codec测试冒充完整BIGINT runtime。普通Bind／CLI／其他COPY类型、binary与codec族仍未完成。组合应427 C++／156E2E／425actual；根/A9f仍冻结426／153／424，本轮C++已426/426通过，正式E2E正在运行，随后才跑424全量差分；907临时SERIAL未修，其他族继续。

908隔离正式组合已快进95b20267并真实增量重编main／Network，五wire（911／912／908／903／COPY）、912actual和完整协议均exit0；保留原194正式binary于build/dbms_subtransaction_release_formal_19461193，组合95正式binary另存build/dbms_savepoint_copy_chain_formal_95b20267。这是独立正式脚本真实对象，不是手工cache移植；尚不含914。总账273仍24 complete／138 partial／96 unverified／15 deferred_by_user，未push，Actions禁用。

2026-10-01 第911项 source `257beec6`，D合并 `dc67d9d2`：COPY行错误已发ErrorResponse但尚等CopyDone／Sync时仍持有旧tuple及transaction advisory locks，原912强wire在该精确阶段55P03／exit1保留。receiveCopyIn在发送错误前调用与普通SQL共享的USER SP／top-level abort；COPY guard改用结构性internal statement SP（碰撞后用实际返回名），同步notification／advisory快照。已被USER rollback或top abort移除的guard不再发ROLLBACK TO／RELEASE；显式failed block继续E／25P02且再COPY不进入G，SESSION ownership保留。提前COPY校验／gate错误也走abort，direct SP异常转结构化错误，snapshot恢复绑定连接当前live Session而非短租已归还对象。最终真实PG18.6四组合（Simple／Extended×TOP／USER）在CopyDone／Sync发送前的锁／advisory、earlier write、已copy前行原子undo及恢复全部通过；10 C++、专项、8邻居／完整协议及9不同实际case全exit0。Network CPP-only＋冻结908真实其他对象及912真实main重链，source逐个cmp，header不变，无disk改变，不称独立冷构建。最初invalid integer fixture发现独立22023代替22P02，留待914；换duplicate-PK fixture的PG在批量flush前不发送该错误，原reference timeout保留，不能套用错误的即时E预期。最终NOT NULL fixture在PG与本项目均是23502并真实复现未释放锁；未放宽SQLSTATE／锁断言。Parse／Bind等一般protocol-error abort、完整portal／SubXID／resource-owner以及codec／binary／backpressure族仍未完成。组合应426 C++／155E2E／425actual，根/A仍冻结9f验收426／153／424，不含911／912；907temp SERIAL、914 COPY整数、915 BIGINT最小值sentinel冲突继续，不push、Actions禁用。

2026-10-01 第912项 source `f7ff4ac3`，D合并 `146aea0b`：正常COMMIT／ROLLBACK AND CHAIN会在engine结束事务时清掉READ ONLY，随后新事务错误接受INSERT（旧强wire exit1、actual cases=1 failed=1保留）。main在结束前捕获mode，并仅为新chain恢复；SET TRANSACTION READ ONLY同样继承。真实PG强oracle还证明顶层abort后chain恢复read-write，而仅user subtransaction失败时parent READ ONLY保持，两例均纳入最终断言，不能笼统继承failed block最初的mode。专项wire、8邻居（含908即时锁释放／COPY／deferred）、完整协议、专项＋8不同actual全部exit0。main CPP-only重编，逐个cmp其余source／header并重链冻结908正式真实production对象；无header／layout／disk改变，不称独立冷构建。最初自有夹具patch拼接SyntaxError和缺失case选择失败保留，不冒充旧产品复现；修正夹具后真实旧wire／actual独立失败，未放宽oracle。新组合应426 C++／154E2E／425actual；根/A仍冻结9f的426／153／424本轮正式验收，不含912。没有active block的AND CHAIN 25P01、链选项lexer／别名及unsupported DEFERRABLE仍未完成，不勾整个TXN族；907temp SERIAL仍未修，911 COPY资源abort路径继续。

2026-10-01 冻结494正式全量闭合：424/424 C++、151/151E2E和同源423/423 PG18.6实际差分（`/tmp/dbms-pgdiff-savepoint-gap-serial-null-903-906.log`，cases=423 failed=0）均exit0。随后根与A快进并冻结 `9f86fa62`（source `7baa97e9`，新增909／908），正式production全重编及426 C++／153E2E正在真实运行，之后才启动该正式binary的424全量差分；旧423不能替代新source验收。912正常COMMIT／ROLLBACK AND CHAIN的READ ONLY丢失已保留原wire误成功INSERT和actual failed=1，PG完整强oracle通过；此前夹具拼接SyntaxError和不存在选择项失败不计旧产品证据，原日志保留。912隔离修复及测试继续，不在9f本轮全量中；907temp SERIAL仍未修。

2026-10-01 第908项 source `19461193`，D合并 `7baa97e9`：三连接真实PG18.6 schedule确认错误必须在ErrorResponse之前释放active user savepoint之后的tuple／transaction advisory locks；没有user SP时必须立即释放全部transaction资源，而SESSION advisory lock不随abort释放。旧84强wire在未发送ROLLBACK TO时保留row2锁而exit1；初版只清理subtransaction的Top-level advisory断言亦exit1，原日志保留。新增latestUserSavepoint结构性查找，Network在普通SQL错误边界恢复最近USER SP或物理abort无SP事务，并同步notification／advisory transaction资源；协议仍E／25P02直至客户端恢复，先前用户SP工作和锁保持。最终独立真实production全重编＋Network增量、12 C++、最终三连接PG oracle／本项目强wire、8邻居／COPY／完整协议、9不同actual case均exit0。v1本地Table括号编译错误已修正且原失败日志保留；两个邻居选择脚本的不存在文件名错误亦保留，不算产品失败或成功用例，最终使用实际文件名重跑通过。非virtual方法无新增对象字段或磁盘格式更改。COPY wire内部SP仍是legacy USER分类，Parse/Bind等非SQL错误边界、真正SubXID/resource owner及其余savepoint族未完成，不勾整个TXN-05。

正式冻结494基线：根production全header真实重编exit0；A完整脚本424/424 C++、151/151 E2E、exit0已闭合（`/tmp/dbms-tests-savepoint-gap-serial-null-903-906.log`）。随后根494同正式binary的423全量PG18.6差分已启动，尚在运行，不能声称全量结果；根/A仍冻结494，不含909／908。含两项下一轮应426 C++／153E2E／424actual。907temp SERIAL原failed=1尚未修；912正常AND CHAIN丢失READ ONLY已真实PG确认，接续独立修复。总账273：24 complete、138 partial、96 unverified、15 deferred_by_user；未push，Actions禁用。

- [PostgreSQL 18.6 Documentation](https://www.postgresql.org/docs/18/)
- [PostgreSQL 18 SQL Commands：183 条命令目录](https://www.postgresql.org/docs/18/sql-commands.html)
- [The SQL Language](https://www.postgresql.org/docs/18/sql.html)
- [Concurrency Control](https://www.postgresql.org/docs/18/mvcc.html)
- [Indexes](https://www.postgresql.org/docs/18/indexes.html)
- [Server Administration](https://www.postgresql.org/docs/18/admin.html)
- [Monitoring Database Activity](https://www.postgresql.org/docs/18/monitoring.html)
- [Frontend/Backend Protocol](https://www.postgresql.org/docs/18/protocol.html)
- [High Availability, Load Balancing, and Replication](https://www.postgresql.org/docs/18/high-availability.html)
- [Logical Replication Architecture](https://www.postgresql.org/docs/18/logical-replication-architecture.html)
- [Extending SQL](https://www.postgresql.org/docs/18/extend.html)
- [PostgreSQL 18 release notes](https://www.postgresql.org/docs/18/release-18.html)
# 2026-10-07 当前执行 checkpoint（后续段落为历史）

当前ROOT `c061a38a`，622 native / 320 registered / 58 TU。四项新增修复逐项commit：`931c5370` UNKNOWN输入/输出TEXT边界与静态函数类型复制；`548168c2` 同载体的typed lazy Append；`d62af4ca` 普通UNION ALL实际plan入口；`c061a38a` 跨进程XID文件锁/reload/快照新边界。private输入8native/9wire专项通过，完整诊断保留限定public函数错成功；Append完整原37和新21矩阵/9native/9邻居通过，所有累计计数未重置；XID六进程72分配/损坏/旧边界/9native与scoped sanitizer通过。详见integration四项独立证据文档，不算最新ROOT完整验收。新FunctionCall布局/Append公共头要求全58 fresh，精确c061正式O2/repeat/audit/freeze90776实际0，冻结SHA `b4d9de1dc5141d6529efd3221384256a87423170b2e9ba626e0f24f985637070`；原full622/32036568、matching12native35605和whole9wire48073已实际运行，完整限定public与listening LIMIT0原失败保留，未称full通过。旧5ca native1566042实际1=154pass/2fail；full618/31916482和d2 full590/31296468仍live，5ca原full新增观察到SETTABLESPACE后physicalBackup136、BEGIN/drop活跃owner COMMIT56两项失败，独立身份候选亦原样复现、仍须修复；5ca wire75=70pass/5fail不反向改绿。domain全祖先/目录保存、WAL物理代际与SRF/限定frontend仍独立进行；未premature合入未完整验证候选。总273仍22complete/166partial/70unverified/15deferred，未push、Actions disabled、用户跳过专项保持deferred。

## 前一 5ca 正式验收 checkpoint（当时记录）

正式5ca全58正常O2/repeat/audit/freeze36316实际0，SHA `aff183ff1d92bb24166088e4b87c20c23bebf511bc94ef1b72c14bd4e55af73a`。原full618/319 runner16482已运行、matching156native6042仍live；完整75wire93351实际1=70pass/5fail（原full NOT LIKE2867、非NULL ALTER数组转换、完整SRF/集合输出metadata/whole37 UNION ALL诊断）。原断言与累计计数均保留，不称全套通过。另已独立 test-only commit `4c05967b`：真实180006双连接证明旧vacuum_toast夹具第一次读取在writer提交后，错误期待旧RR快照；现先读取建立快照，保留所有旧值/orphan/vacuum断言，并新增lazy首次读取看到新值的控制。private匹配5native/reference0，ROOT独立reference复跑0；不是TOAST对象丢失，也不反向覆盖旧e6/5ca未修夹具的失败。ROOT生产源码仍5ca，测试额外4c；完整总273状态不变。UNKNOWN输入新强整套在strict180006通过，私有候选保留NULLIF上下文/限定函数错成功；未注册假绿、未提交未完成的候选。

## 前一 5ca 启动 checkpoint（当时记录）

最新 source `5ca4278e`，618 native / 319 registered / 58 TU。本轮再新增五项独立本地 commit：`1a7ce3ec` 真实 REAL/DOUBLE 目录身份、`b72e27aa` RETURNING 数组元素修饰符、`c8e9a83b` 零行 boolean DELETE RETURNING 描述、`b140ac13` 实际数组 prepared 输出消费、`5ca4278e` parent-local 非 volatile ANY qualification 先于 BOOL pruning 的纯规划。此前 physical restart/CAST 边界/数组身份与来源/共享 BTree/set 分支 descriptor/SRF ownership 等19项提交映射见 `docs/issue-ready-source-integration.md`。新公共头组合的精确 clean detached 全58 fresh 正式 O2 build/repeat/audit/freeze36316已运行，`/tmp/dbms-canonical-storage-set-srf.OBaWSkrC`；原618/319全runner尚未启动，不声称新构建或整套通过。

旧e6正常全58/repeat/freeze68192实际0；matching137native79137实际1=135pass/2fail（parent表重命名恢复、vacuum_toast原line73）；65wire83623实际1=64pass/1fail（完整协议listening channel line2006）。精确d2的120native37724实际0，64wire25527实际1=60pass/4fail（3项原deadline timeout、完整协议line2006）；原full590/312 runner96468仍live。所有原SQL/assertions/deadlines保留，不把后续fix或专项绿反向覆盖旧失败。数组整条private normal58、15native、12wholewire及两组strict180006均0；ANY规划whole19/reference、8native、9wire均0，但不是新ROOT完整证明。ARRAY归TYPE-16，历史TYPE-09误标不扩散。模式V4 fresh58私有O0实际0，更强完整domain/type优先级在strict180006通过而candidate domain-on-domain建表setup仍红；不删除该setup。WAL真实relation generation、VACUUM/TOAST、TYPE-19完整domain ancestry、typed lazy UNION ALL和SRF LIMIT0/UNKNOWN仍分别修复中。总273保持22complete/166partial/70unverified/15deferred，完成gate拒绝；未push、Actions保持disabled、用户跳过专项不恢复。

## 前一 e6 checkpoint（当时记录）

最新 source `e6d5d5b8`，599 native / 313 registered / 58 TU。新增三项独立本地 source/test commit：`0ccea0b3` 真实共享物理 heap/cache/WAL owner 与目录代际；`253ed437` Bound DML paired child cursor 和实际执行 carrier root planning；`e6d5d5b8` 普通 INSERT/UPDATE/DELETE quantified AST 入口。公共头改变后，精确 clean detached e6 全58 fresh 正式O2 build68192实际运行（`/tmp/dbms-canonical-heap-dml.nRR9aUXB`），不复用旧ABI对象。前一精确d2的58正常构建49089及repeat/auditedcopy80128实际exit0，冻结SHA `0d2b347fd62d829cd98a83c7e9c350c635ecee5dac1d0aa3dd88224bfeb76b56`；120native37724、64wire25527仍live，未改原完整590native/312registered runner96468已实际启动。这些不是最新e6或full PASS。详细提交/证明/剩余红见 `docs/issue-ready-source-integration.md`。

更强 BTree/TOAST、WITH physical restart/UNION ALL/local-variable ANY规划、array ALTER helper opt-in/typmod/origin/bpchar/quoted consumer/routineARRAY参数继续独立修复。模式 expanded TEXT/BYTEA/NULL/ESCAPE/demand矩阵 strict180006实际0，旧候选V2有62断言失败，新public-header V3 fresh58 privateO0 build68174实际live，未提交/未标完成。各源修复private强绿只证明对应scope，不能替代新正式组合；默认TLSstub skip不算TLSruntime验证。总273保持22complete/166partial/70unverified/15deferred，完成gate仍拒绝；不push、Actions保持disabled、用户跳过专项不恢复。

## 前一 d2 checkpoint（当时记录）

最新 source `d2e8c0ac`，590 native / 312 registered / 58 TU。本轮六项 source 修复已独立 ROOT commit：`dd05e9dc` ARRAY、`9b04671e` typed VIEW、`c62d5579` plain EXPLAIN、`d85bb738` pruned quantified cursor demand、`7484893b` ProjectSet retained children、`d2e8c0ac` ordinary set-valued receiver。前三项正式 3 CPP/all58 signatures/repeat62464、五 native40815、八完整 serial wire49613 均实际 exit0，冻结 SHA `591064ad9090fa4b1cfa96ebacde591b8b38b8139d3da088c7abba39cf991cc1`。随后 d85 正式变更 PCE CPP build77884、repeat83937、八 native59485、五完整 wire71773 全 exit0，冻结 SHA `1bddeebf86d103977f021d95a624e849bd996677cee58437ba048f63ec205a76`。这些证据不是最新 d2 的整合验收：ProjectSet 公开参数/ABI改变，全部58正式O2 build49089当前运行中（`/tmp/dbms-canonical-array-view-explain.GUwiSQnC`），ROOT source/header/tests/registry冻结到签名与不可变copy完成；新精确 d2 full590/312快照已准备，未启动原full runner。

前一精确 f6 的 116 native53646 全部通过（exit0），60 wire93171已 exit1：58pass / 2fail，仅原 UNNEST无FROM与原full joined-view UPDATE2764；原SQL/assertions/deadlines均保留。两项后来独立修复的 scoped evidence不反向改变这次 f6 失败。原f6 full586/308未运行，下一完整runner使用更新的d2输入，不伪造f6 full PASS。模式谓词 private V2 原11整套wire和九native均exit0；新增18条输入/ESCAPE优先级+alias/真正SQLANY/ALL/rollback控制在180006全0、candidate仍37assert红（undefined operator误成功、无效ESCAPE优先级、DELETE SQLchild游标缺失），候选没有提交或标完成；Bound DML paired cursor/actual carrier、heap/WAL目录generation、BTree/TOAST丢数据、array ALTER envelope/typmod/origin/TIMETZ及routine ARRAY参数仍独立进行。总273=22complete/166partial/70unverified/15deferred不变；不push、Actions保持disabled、用户跳过专项不恢复。

## 前一 c62 checkpoint（当时记录）

最新 ROOT source `c62d5579`，数组物理列描述符 `dd05e9dc`、typed view OLD/NEW `9b04671e`、plain EXPLAIN root `c62d5579` 已逐项独立本地提交。当前 588 native / 311 registered / 58 production TU；正式 O2 构建 45445 正在运行，源码、头文件、测试与 registry 冻结。三个 private proof 均有真实旧红、强矩阵、matching native/serial adjacent 和严格 PostgreSQL 18.6（180006）证据；不冒称整合后的 whole suite 已通过。

前一精确 f6 源版本的全部 58 正式 O2 编译 51258 与 repeat/audited immutable copy 73325 均实际 exit 0。冻结 binary SHA256 `0a086be0e532e8e9f804af090901a34db72807be071048c2ce95ea9b7e84aa4f`；58 source/header/flags/signatures/stamp、测试和 manifest 已核实。不可变副本中的 116 fresh native 53646 / 60 wire 93171 当前运行中；原 full 586/308 尚未执行。这些结果只证明 f6，不证明后续 c62。更早 4f 的原 full 564/293 runner 15248 已实际 exit 1：native 560 pass / 4 fail，registered 290 pass / 3 fail（原完整协议 scalar SQLSTATE、原 UNNEST、PL destination 一次执行计数）；原 SQL/assertions/deadlines 与全部失败日志保留。

下一步：完成 c62 正式构建及强整合回归；独立修复真实模式谓词 BOOL typing（旧 native 上 NOT LIKE 输出 TEXT，SELECT/UPDATE/DELETE/CASE 报 42804，同一整套协议矩阵在 180006 已通过）；继续 coherent multi-engine heap/WAL 和独立 BTree physical entry loss、ProjectSet/quantified sources、array element typmods 等已复现问题，再运行最新源码的原完整 native/registered runner。总 273 仍 22 complete / 166 partial / 70 unverified / 15 deferred，未完成；不 push、不启用 Actions、不恢复用户跳过的安全/TDE专项。

## 历史 checkpoint（以下 live/当前均指记录当时）
