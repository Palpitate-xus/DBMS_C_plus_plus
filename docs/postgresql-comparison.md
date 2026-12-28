# 与 PostgreSQL 18 的功能和性能差距

> 历史基准原始数据不随 Git 仓库提供。本文中的 `benchmarks/` 路径仅指可能存在的本地可选证据；新克隆仓库没有这些文件，原始结果只能在另行取得数据后复核。文中的测试与性能摘要仍保留。

<a id="aggregate-dispatch-20261228"></a>

## 2026-12-28 · 执行计划和实际请求

[PostgreSQL 18](https://www.postgresql.org/docs/18/sql-explain.html) 和 [DuckDB](https://duckdb.org/docs/2.0/guides/meta/explain_analyze.html) 的 `EXPLAIN ANALYZE` 都会执行查询并提供运行统计。旧版本库在解释 `avg(qty)` 时已经使用按页聚合，客户端直接发送同一条查询时却可能逐行计算。`531db2a2` 修正了符合条件的单表聚合，并增加直接执行测试。

在 12,000 行里筛选 9,000 行求平均值，本库用时从 181.282 毫秒降至 5.880 毫秒，同机 PostgreSQL 18.6 为 2.033 毫秒。[SQLite 的最小值和最大值优化](https://www.sqlite.org/optoverview.html#the_min_max_optimization)在参数为索引首列等条件下可以只查一次索引。本次测试表没有索引，仍须扫描数据。结果不能推算有索引时的耗时。

[测量方法](performance-report-2026-10-30.md#aggregate-dispatch-20261228) · [适用范围](compatibility-contract.md#aggregate-dispatch-20261228)

<a id="aggregate-read-20261228"></a>

## 2026-12-28 · 整数求和与行外文本

[PostgreSQL 的聚合执行代码](https://github.com/postgres/postgres/blob/REL_18_STABLE/src/backend/executor/execExpr.c)在执行前安排筛选、求值和聚合状态更新。[DuckDB 的求和实现](https://github.com/duckdb/duckdb/blob/main/extension/core_functions/aggregate/distributive/sum.cpp)根据输入类型选择求和操作。本库 `257be631` 在单列整数聚合开始前确定字段与运算，沿用现有整数累加、溢出处理和结果类型规则。

[PostgreSQL 的 textoctetlen](https://github.com/postgres/postgres/blob/REL_18_STABLE/src/backend/utils/adt/varlena.c)通过存储的原始大小计算字节数。[SQLite 的 octet_length](https://sqlite.org/lang_corefunc.html#octet_length)也能用列的存储信息得到字节数。本库行内的长文本引用只记录编号。当前实现复用一页内的文件对象，仍读取和核对各个分块，压缩值仍会解压。[实测耗时](performance-report-2026-10-30.md#aggregate-read-20261228)

<a id="text-batch-20261228"></a>

## 2026-12-28 · 聚合中如何处理文本长度

[PostgreSQL 18 的字符串函数](https://www.postgresql.org/docs/18/functions-string.html)区分字符数和字节数。[字符长度的实现](https://github.com/postgres/postgres/blob/REL_18_STABLE/src/backend/utils/adt/varlena.c)在多字节编码下会检查字符边界。[SQLite 的 octet_length](https://sqlite.org/lang_corefunc.html#octet_length)能从列的存储信息取得字节数，省去读取整个值的开销。[DuckDB 的 FILTER 示例](https://duckdb.org/docs/2.0/sql/query_syntax/filter.html)说明了为何同一行可以参加一项聚合，又被另一项排除。

本库 `04d13e4c` 对行内文本直接使用字段长度计算字节数，字符数按 UTF-8 计算。每项聚合独立判断条件，共享同一行已经读取的文本。遇到需要解析的行外引用仍要读取相应的长文本，仅算字节数也一样。当前[长文本读取实现](../src/commands/TableManage.cpp)逐块核对编号、顺序和原始大小，压缩数据还要解压并校验。只读取首块长度会跳过这些检查。[复测方法与耗时](performance-report-2026-10-30.md#text-batch-20261228)

<a id="page-filter-20261228"></a>

## 2026-12-28 · 先判断一页中哪些行需要继续处理

[PostgreSQL 18 的堆表扫描实现](https://github.com/postgres/postgres/blob/REL_18_STABLE/src/backend/access/heap/heapam.c)在按页扫描时先记录可见元组的位置，再按这些位置取行。[SQLite 的 DeferredSeek](https://www.sqlite.org/opcode.html#DeferredSeek)可以推迟从索引定位表记录，直到真正需要读取该记录。[DuckDB 的执行格式](https://duckdb.org/docs/2.0/internals/vector)允许用位置数组选取已有数据中的一部分值。

本库的 `ecdb9a4e` 沿用现有事务可见性判断，在页副本上检查普通表的部分条件。这样可以减少给不匹配的记录分配字符串和构造空值位图的次数。按页筛选仍是行式存储，通常仍需检查整张表。查询计划新增的页数与拒绝行数是本库自己的统计。[用法](MANUAL.md#page-filter-20261228) · [性能对照](performance-report-2026-10-30.md#page-filter-20261228)

<a id="boolean-filter-20261228"></a>

## 2026-12-28 · 减少排序前需要处理的行

[PostgreSQL 的布尔逻辑](https://www.postgresql.org/docs/18/functions-logical.html)区分真、假和未知。[多列排序](https://www.postgresql.org/docs/18/queries-order.html)在前一列相等时才比较后一列。[SQLite 的 OR 优化](https://www.sqlite.org/optoverview.html#or_optimizations)可以把同列等值条件转为 `IN`，或分别用索引查找并合并结果。[DuckDB 的筛选下推](https://duckdb.org/2024/11/14/optimizers)通过尽早过滤减少后续计算。

本库多列排序的样本在旧版只扫描一次，开销主要来自逐行计算跨列的混合条件。`4ecd2f13` 保留已有的同列整数区间合并，对其他可完整识别的 `AND` 和 `OR` 条件按原结构逐步判断，让不匹配的行在构造完整表达式输入前就被排除。排序仍按各列的类型、方向和空值顺序执行。跨表条件推导仍未补全。[测试结果](test-report.md#boolean-filter-20261228) · [同机耗时](performance-report-2026-10-30.md#boolean-filter-20261228)

<a id="or-text-20261228"></a>

## 2026-12-28 · 先筛选，再排序

[PostgreSQL 18](https://www.postgresql.org/docs/18/indexes-bitmap-scans.html)可以用位图合并多次索引扫描的结果，回表时索引顺序会丢失，`ORDER BY` 可能需要单独排序。[SQLite](https://www.sqlite.org/optoverview.html#or_optimizations)可以把同列等值的 `OR` 改写为 `IN`，也可以分别使用索引后合并候选记录。[DuckDB](https://duckdb.org/2024/11/14/optimizers)通过尽早筛选减少后续算子处理的数据量。

本库旧版在受测查询中分别执行两个条件，再读取整表确定结果的全局顺序。`dbfeb059` 让无索引表在一次扫描中筛出符合任一条件的行，仅对这些行排序。有适用索引的查询还可以走已有的位图合并路径。文本等值比较只在列声明允许时直接比较字节，[排序规则](https://www.postgresql.org/docs/18/collation.html)影响比较的情况仍需单独处理。

多列和表达式排序、各分支使用不同索引的成本选择，以及跨表条件推导仍需继续完善。[执行范围](compatibility-contract.md#or-text-20261228) · [三方实测](performance-report-2026-10-30.md#or-text-20261228)

<a id="heap-ranges-20261228"></a>

## 2026-12-28 · 先判断筛选条件是否可能成立

[PostgreSQL 的约束排除](https://www.postgresql.org/docs/18/runtime-config-query.html#GUC-CONSTRAINT-EXCLUSION)会比较表约束和查询条件。[SQLite 的常量传播](https://www.sqlite.org/optoverview.html#the_constant_propagation_optimization)要求相等关系两端的类型规则兼容。[DuckDB 的筛选下推](https://duckdb.org/2024/11/14/optimizers)尽量让无关数据在读取阶段被排除。

本库在 `999218d9` 中用有符号整数的实际宽度和取值范围检查同一列上的条件，遇到重复编号只建立一次匹配区间。仍然先取得表锁，再检查本次读到的表结构。没有证明条件矛盾时，需要继续读取。跨表推导、利用任意 `CHECK` 约束和完整连接简化仍待实现。[测试记录](test-report.md#heap-ranges-20261228) · [与 PostgreSQL 18.6 比较](performance-report-2026-10-30.md#heap-ranges-20261228)

<a id="cast-plan-20261228"></a>

## 2026-12-28 · 查看类型转换规则的查询计划

[PostgreSQL](https://www.postgresql.org/docs/18/sql-explain.html) 区分仅展示计划和实际执行查询。[DuckDB](https://duckdb.org/docs/2.0/guides/meta/explain_analyze) 可以逐个查看算子实际输出多少行。[SQLite](https://www.sqlite.org/eqp.html) 用 `SCAN` 和 `SEARCH` 区分不同的访问方式，并提醒展示格式可能改变。

本库在 `9f493df8` 中显示 `Catalog Scan` 和目录名，便于核对筛选前后行数。1,000 次执行计划分析的最终行数与 PostgreSQL 18.6 一致。对于 `oid=10000 AND oid=10001` 和 `castsource IS NULL`，PostgreSQL 直接排除了所有行，本库仍保留目录扫描。计划格式、循环次数和简化条件的能力仍有差距。[查询示例](MANUAL.md#cast-plan-20261228) · [耗时对比](performance-report-2026-10-30.md#cast-plan-20261228)

<a id="cast-catalog-20261228"></a>

## 2026-12-28 · 能查到哪些转换规则

[PostgreSQL 的 pg_cast](https://www.postgresql.org/docs/18/catalog-pg-cast.html)记录来源类型、目标类型、使用场合与执行方法。用户可以用 [CREATE CAST](https://www.postgresql.org/docs/18/sql-createcast.html) 增加转换规则。其他数据库也提供查询元数据的接口。例如 [DuckDB 的 duckdb_types()](https://www.duckdb.org/docs/current/sql/meta/duckdb_table_functions) 列出实例中的类型，[SQLite 的 PRAGMA function_list](https://www.sqlite.org/pragma.html#pragma_function_list) 按调用签名列出连接可见的函数。

本项目通过普通系统表提供 [PostgreSQL 18.6 的内置规则](https://github.com/postgres/postgres/blob/REL_18_6/src/include/catalog/pg_cast.dat)，以便客户端按编号筛选或关联 `pg_type`。`87c9e9c5` 的 235 条记录与空白参考库一致。数组转换能按这份数据识别 64 对二进制兼容类型，函数式转换也从同一份数据判断转换方法。用户创建的转换、函数目录关联和完整的隐式转换选择仍有差距。

[测试结果](test-report.md#cast-catalog-20261228) · [性能数据](performance-report-2026-10-30.md#cast-catalog-20261228)

<a id="cast-input-20261228"></a>

## 2026-12-28 · 多行查询中的显式类型转换

PostgreSQL 18.6 在[分析类型转换](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/parser/parse_expr.c#L2566)时确定目标类型和修饰参数，在[准备输入输出转换](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/executor/execExpr.c#L1516)时建立执行步骤。搜索路径变化时，[预备语句需要重新分析](https://www.postgresql.org/docs/18/sql-prepare.html)。[SQLite](https://github.com/sqlite/sqlite/blob/master/src/expr.c#L5463) 把目标类型的亲和性写入转换指令。[DuckDB](https://github.com/duckdb/duckdb/blob/main/src/planner/binder/expression/bind_cast_expression.cpp#L15) 在绑定表达式时解析目标类型。

本项目只在一次执行中复用已解析的目标名称。`qty::text` 返回 2,400 行，`698246a2`、`12ec7b1a`、PostgreSQL 18.6 分别用时 249.68、90.89、31.06 毫秒。本次查询的耗时仍为 PostgreSQL 的 2.93 倍，包含读取、排序和网络往返。完整自定义转换规则仍待补齐。

[完整计时方法](performance-report-2026-10-30.md#cast-input-20261228) · [结果核对](test-report.md#cast-input-20261228)

<a id="text-order-20261227"></a>

## 文本排序如何选择比较方法

[PostgreSQL 18.6](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/utils/adt/varlena.c#L1885)为字节排序和语言排序选择不同的比较函数。[语言排序的实现](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/utils/adt/varlena.c#L2115)会先检查字节是否完全相同。[SQLite](https://www.sqlite.org/datatype3.html#collation)的 `BINARY` 按字节比较，`RTRIM` 则忽略末尾空格。[DuckDB](https://duckdb.org/docs/preview/sql/expressions/collations)默认采用 `BINARY`，可以在列或表达式上选择其他规则。

本库 `a9a9379c` 在读表时保留已解析的规则。排序时，每个键复用自己的比较器。值的类型、排序规则或提供者改变时重新选择比较器。相同字符串在确认所需语言环境可用后直接判为相等，避免重复调用 libc。普通文本的默认语言排序与显式 `COLLATE "C"` 仍有区别。[示例](MANUAL.md#text-order-20261227) · [性能对照](performance-report-2026-10-30.md#text-order-20261227)

<a id="sort-slots-20261227"></a>

## 多列排序如何避免重复存储

[PostgreSQL 18.6 的元组排序](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/utils/sort/tuplesortvariants.c#L1137)先比较首个键，相等时再从元组中读取后续键。[SQLite 的 SELECT 实现](https://github.com/sqlite/sqlite/blob/master/src/select.c#L1326)可以从排序键中取出对应的结果列。[DuckDB 的排序实现](https://duckdb.org/2025/09/24/sorting-again)也会省去能从排序键恢复的列。

本库 `bad4665c` 保留已求值的结果列，让排序键直接引用它们。单独用于排序的列仍需保存。例如只查编号，按数量和编号排序，4 MiB 下处理 9,000 行已无需写临时文件。大范围扫描仍需访问表页。[四个版本实测](performance-report-2026-10-30.md#sort-slots-20261227)

<a id="datum-sort-20261227"></a>

## 2026-12-27 · 单列排序与索引读取

[PostgreSQL 18.6 的排序执行器](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/executor/nodeSort.c)能直接对单个值排序。[DuckDB 的排序实现](https://duckdb.org/2025/09/24/sorting-again)能从排序键还原部分结果，省去额外数据。[SQLite 的覆盖索引](https://www.sqlite.org/queryplanner.html#sorting_by_covering_index)可以同时满足查找和排序。三种做法减少的工作不同。

本库 `e50ad574` 在[排序执行器](../src/executor/ExecutionPlan.cpp)里把唯一的结果列和排序键合并保存。取 9,000 个递增编号，4 MiB 下原来要分三批写临时文件，现在一批就能排完。与 PostgreSQL 18.6 相比，这条查询仍需约 1.66 倍的时间。

本库的大范围查询仍会扫描表页。当前整数主键范围读取在涉及超过一半数据页时会回退，`VACUUM` 尚未证明页上每个版本对所有相关快照可见。[PostgreSQL 的仅索引扫描](https://www.postgresql.org/docs/18/indexes-index-only-scans.html)也需要根据可见性映射决定是否访问表页。本次没有改变这个判断。[性能对照](performance-report-2026-10-30.md#datum-sort-20261227)

<a id="forward-rows-20261227"></a>

## 2026-12-27 · 何时需要保存输入行

[PostgreSQL 的执行计划示例](https://www.postgresql.org/docs/18/using-explain.html)展示了如何让嵌套循环反复读取已保存的内表。其 [18.6 版计划生成代码](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/optimizer/plan/createplan.c)在排序等场合使用 `CP_SMALL_TLIST`，尽量减少需要保存的列。[SQLite 的子查询协程](https://www.sqlite.org/optoverview.html#subquery_co_routines)可以逐行交付结果。[DuckDB 的排序实现](https://duckdb.org/2025/09/24/sorting-again)在结果列都能从排序键恢复时省去额外数据。

本库 `3eb12871` 在[读取表](../src/main.cpp)时区分向前读取和反复读取。普通查询可以直接扫描表，执行计划也可能通过逻辑表输入读取它。两条路径在[执行排序](../src/executor/ExecutionPlan.cpp)时都保留已经算好的结果值，避免从排序键反推列值。测试中的连接从内表扫描了 5 行，随后从缓存读出至少 25 行。连接输入仍可能全部留在内存里。

按主键升序读 9,000 行时，本库仍扫描整张表并排序。PostgreSQL 18.6 在同一测试中选择 `Index Only Scan`，计划也记录了 9,000 次 `Heap Fetches`。减少排序数据能节约空间，扫描和传输结果的成本仍在。[性能对照](performance-report-2026-10-30.md#forward-rows-20261227)

<a id="ordered-batches-20261227"></a>

## 2026-12-27 · 有序数据如何减少排序开销

[PostgreSQL](https://www.postgresql.org/docs/18/indexes-ordering.html)会在按索引顺序读取和扫描后排序之间选择。[SQLite](https://www.sqlite.org/queryplanner.html#partial_sorting_using_an_index_a_k_a_block_sorting)可以利用索引提供的部分顺序，对各组分别排序。[DuckDB](https://duckdb.org/2025/09/24/sorting-again)会在排序中检测已经有序的片段，减少重复工作。

在[本轮测试](performance-report-2026-10-30.md#ordered-batches-20261227)的一万行表上，按主键升序取前 9,000 行，PostgreSQL 18.6 在计划中显示 `Index Only Scan`。本库的主键范围覆盖过多数据页，改用表扫描。`4261c205` 在读取时检查每批数据的实际顺序，已排序的批次可省掉比较排序。使用 4 MiB 工作内存时，这条查询的 5 批数据最终只需从临时文件读回一个有序段。仍要扫描、准备排序键、写入并读回结果。

批次检查无法代替规划器对索引顺序、前缀顺序和查询成本的判断。单看 `ORDER BY` 也不能推断是否节省了工作，可以查看[实际执行计数](MANUAL.md#ordered-batches-20261227)。

<a id="plain-key-ranges-20261227"></a>

## 2026-12-27 · 整数主键范围查询

[PostgreSQL 的 B 树](https://www.postgresql.org/docs/18/indexes-types.html)可以处理等值和范围条件。对于需要排序的查询，[规划器会比较索引顺序读取与扫描后排序](https://www.postgresql.org/docs/18/indexes-ordering.html)。[SQLite](https://www.sqlite.org/optoverview.html)会识别同一索引列的上下界，还会为 `BETWEEN` 分析两个比较条件。[DuckDB](https://duckdb.org/docs/2.0/guides/performance/indexing)利用列的最小值和最大值跳过不可能匹配的数据块，并为选择性高的索引扫描设置阈值。

本库原来能识别部分带 `LIMIT` 的查询和 `IN` 列表，却可能把普通的上下界交给逐行过滤。`7f9778af` 让查询和 `EXPLAIN` 一起检查主键范围。执行时检查索引、数据页数量、快照和内存预算。若检索整个区间，先按页号和槽号恢复原表的访问顺序，再执行需要的排序。带 `LIMIT` 的有序分页仍可采用另一条按键读取的路径。

[PostgreSQL 会用统计信息估算返回行数](https://www.postgresql.org/docs/18/row-estimation-examples.html)，并[一起估算同一列上的上下界](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/optimizer/path/clausesel.c)。本库在[手册的例子](MANUAL.md#plain-key-ranges-20261227)中原先沿用了备用表扫描的 10,000 行，现在主键范围节点估算 10 行，实际也取到 10 行。估算只影响计划显示，依然保留备用表扫描的成本。对有缺号的表，收集统计信息可以改善估算。[实测结果](performance-report-2026-10-30.md#plain-key-ranges-20261227)

<a id="catalog-reuse-20261227"></a>

## 2026-12-27 · 事务如何复用系统目录

[PostgreSQL 18.6](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/utils/cache/inval.c)在命令和事务边界处理缓存失效通知，提交后其他连接才可以看到相应修改。[SQLite 的隔离说明](https://www.sqlite.org/isolation.html)也区分本连接的修改和其他连接能看到的已提交数据。[DuckDB 的目录实现](https://github.com/duckdb/duckdb/blob/main/src/catalog/catalog_set.cpp)用相互关联的目录记录保留多个版本。

本库将表、列和类型定义分别写到文件中。这三类定义在读取时一起检查，例如列的长度可能要根据类型修正。`78ce3c49` 在同一目录仍有使用者时，最多额外保存一组解析后的定义。行结构和序列化内容的合计估算值超过 2 MiB 时不保留这组副本。这个估算值不包含分配器等额外开销。

再次打开时先核对目录和文件身份、大小、时间戳和三个文件的完整内容。任一项不匹配时重新解析。写事务拥有独立的行和索引，其他目录文件仍按原流程读取。跨文件约束、系统列、数组依赖和对象编号检查继续执行。只读打开不会创建这份缓存。

这套方法仍需要读取文件。系统目录尚未像普通数据表一样统一使用预写日志和多版本并发控制。[测试结果](test-report.md#catalog-reuse-20261227) · [性能对照](performance-report-2026-10-30.md#catalog-reuse-20261227)

<a id="role-batches-20261227"></a>

## 2026-12-27 · 分配和撤销多个角色

[PostgreSQL 的 GRANT](https://www.postgresql.org/docs/18/sql-grant.html)允许在同一条命令中指定多个角色和多个成员。[REVOKE](https://www.postgresql.org/docs/18/sql-revoke.html)可以只收回管理资格，或继续撤销依赖于该资格的授权。[18.6 的角色管理代码](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/commands/user.c)先解析接收人，检查授予人的资格，撤销时还要判断成员是否从其他人那里获得了相同的管理资格。

[SQLite 没有内置 GRANT 和 REVOKE](https://www.sqlite.org/omitted.html)，其[保存点](https://www.sqlite.org/lang_savepoint.html)允许撤销某个位置之后的修改。[DuckDB 的事务设计](https://duckdb.org/2024/10/30/analytics-optimized-concurrent-transactions)按受影响的数据组织回滚信息，以控制批量修改的开销。

本库 `70d8d243` 先在内存中检查所有角色与成员组合，按角色、接收人和授予人区分成员记录。全部检查成功后才发布成员目录。保存点使用每条语句前的内容，重启恢复使用事务中第一次变更前的内容。批量授权不再为每个组合分别写一次目录。

仍缺少每条成员关系上的 `INHERIT` 和 `SET` 选项，角色变更也无法加入其他数据库中的显式事务。[权限和回退限制](compatibility-contract.md#role-batches-20261227) · [性能数据](performance-report-2026-10-30.md#role-batches-20261227)

<a id="role-access-20261227"></a>

## 2026-12-27 · 权限继承与回滚开销

[PostgreSQL 18 的角色成员关系](https://www.postgresql.org/docs/18/role-membership.html)允许逐条决定是否自动继承权限、是否可以切换角色。[18.6 的角色遍历代码](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/utils/adt/acl.c)分别计算成员关系、可继承权限和可切换的角色，目录变更时让缓存失效。[表与列授权代码](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/catalog/aclchk.c)更新相应的表和列目录记录。

本库 `05c38498` 遇到禁止自动继承的中间角色时停止沿该路径查找。每次扫描权限文件只按需计算一次可继承的角色，下一次扫描会重新计算。仍按角色属性判断继承，尚未支持为每条成员关系分别设置选项，也不能在同一条语句中给多人分配角色。

[SQLite 的原子提交](https://www.sqlite.org/atomiccommit.html)在修改前保存涉及的原始页。[DuckDB 的事务实现](https://duckdb.org/2024/10/30/analytics-optimized-concurrent-transactions)用版本信息支持回滚，并在提交时把预写日志同步到磁盘。本库单独授权时只保存两份权限文件的旧内容，后续建表或写注释才扩充恢复记录。提交和恢复仍执行原有同步和校验。

同表另有 100 人获授权时，本库查询一列从 81.41 毫秒降到 3.62 毫秒，PostgreSQL 用时 0.43 毫秒。只有一名用户直接拥有列权限的短查询从 2.79 毫秒变为 2.77 毫秒。[完整计时和复现方法](performance-report-2026-10-30.md#role-access-20261227) · [正确性与已知差异](test-report.md#role-access-20261227)

<a id="mixed-grants-20261226"></a>

## 2026-12-26 · 整表与列权限

[PostgreSQL 的授权语法](https://www.postgresql.org/docs/18/sql-grant.html)允许同一条命令列出多项权限。[18.6 的实现](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/catalog/aclchk.c)检查列权限时也会考虑原有的整表权限。已有整表授权时，只[撤销一列](https://www.postgresql.org/docs/18/sql-revoke.html)无法阻止读取该列。[角色切换](https://www.postgresql.org/docs/18/sql-set-role.html)和其他 [SET 命令](https://www.postgresql.org/docs/18/sql-set.html)一样，回滚时恢复原来的设置。

[SQLite 不提供 GRANT 和 REVOKE](https://www.sqlite.org/omitted.html)，应用可以使用[语句编译时的授权回调](https://www.sqlite.org/c3ref/set_authorizer.html)。[DuckDB 的安全说明](https://duckdb.org/docs/current/operations_manual/securing_duckdb/overview)强调隔离不受信任的 SQL。本库由服务器管理多个用户的授权关系，`c4f6a455` 按目标表和列选择有权授予权限的角色，在同一事务中记录修改。

在四张表、两个角色的测试中，新版一条混合授权用时 8.5579 毫秒，PostgreSQL 18.6 用时 0.8544 毫秒。只有单列权限时，读取一行分别用时 2.7423 和 0.4072 毫秒。权限文件仍不能完整保存每列不同的转授权资格。[具体限制](compatibility-contract.md#mixed-grants-20261226) · [性能报告](performance-report-2026-10-30.md#mixed-grants-20261226)

<a id="xact-tail-20261226"></a>

## 2026-12-26 · 提交和回滚时读取事务状态

[PostgreSQL 18.6](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/access/transam/clog.c) 按页管理事务状态，每个事务用两位表示。[SQLite](https://www.sqlite.org/atomiccommit.html) 说明了回滚日志和数据库文件的同步顺序，[DuckDB](https://duckdb.org/2024/10/30/analytics-optimized-concurrent-transactions) 讨论了同步预写日志对事务耗时的影响。

本库仍会持锁合并修改，同步临时文件，替换原文件并同步目录。`b6155dae` 利用 [Linux 的 SEEK_DATA](https://man7.org/linux/man-pages/man2/lseek.2.html) 确认文件末尾是否为空。位于空洞之后的状态也必须保留。首块已有数据、其余为空时，本机每次读入 4 KiB，上版为 256 KiB。

相对 `33a63038`，普通列更新和更新唯一键的中位耗时分别减少 11.9% 和 7.1%。与同轮的 PostgreSQL 18.6 相比，普通列更新仍耗时 2.9429 毫秒，对方是 0.5609 毫秒。文本导入 32 行分别耗时 10.1524 和 0.4961 毫秒，相差约 20.5 倍。成功提交一条带延迟检查的记录时，单独计时的提交请求分别用时 0.9483 和 0.1266 毫秒。以上为单连接、内存文件系统上的结果。

[计时及复测方法](performance-report-2026-10-30.md#xact-tail-20261226) · [测试报告](test-report.md#xact-tail-20261226)

<a id="write-errors-20261226"></a>

## 2026-12-26 · 更新、导入和提交失败时的错误详情

`3082394b` 在上次缺少对象信息的三组操作中都能告诉客户端哪个约束冲突。提交时检查的唯一键沿用写入角色，不能通过在提交前切回表主获得额外详情。48 组角色与权限对照均与 PostgreSQL 18.6 一致。

本机单连接测试中，普通列更新耗时为 3.5010 毫秒，PostgreSQL 为 0.6242 毫秒。文本导入 32 行分别为 10.8394 和 0.5514 毫秒，前者约为后者的 19.7 倍。延迟检查在提交时发现冲突分别用时 1.2026 和 0.2455 毫秒。这三项的中位耗时都比本库上版高。追加的双实例对照中，导入的耗时变化方向反转，普通更新仍有 7 轮更慢。数据目录位于内存文件系统，以上结果仅适用于本次负载。

[PostgreSQL 的延迟唯一键检查](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/commands/constraint.c)会重新读取候选行，[B 树发现重复后生成详情](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/access/nbtree/nbtinsert.c#L645-L674)。[SQLite 的更新路径](https://github.com/sqlite/sqlite/blob/master/src/update.c#L998-L1034)在检查约束前处理触发器和生成列，[DuckDB](https://github.com/duckdb/duckdb/blob/main/src/execution/operator/persistent/physical_update.cpp#L226-L244) 的部分更新会执行删除和追加。本库在实际判定冲突时记录候选键，保留原有的锁释放和回滚流程。

[字段和恢复测试](test-report.md#write-errors-20261226) · [计时及复测方法](performance-report-2026-10-30.md#write-errors-20261226)

<a id="insert-errors-20261226"></a>

## 2026-12-26 · 应用能从报错中读到哪些信息

上次比较中缺少对象信息的 14 次插入报错，在 `8ea41189` 上复测时，错误码、消息、模式、表、约束和详情均与 PostgreSQL 18.6 一致。权限不足时，应用仍能知道哪条规则冲突，但收不到具体的键值。[后续版本](#write-errors-20261226)也已对照更新、导入和提交失败的样例。

只有一个整数唯一键时，简单查询拒绝重复插入的耗时从 1.9806 增至 2.1980 毫秒，PostgreSQL 为 0.4666 毫秒，本库约为它的 4.7 倍。在 128 个唯一键的表上正常插入一行，本库用 9.0382 毫秒，PostgreSQL 用 1.2730 毫秒，约相差 7.1 倍。

实现参考了 [PostgreSQL 的错误字段定义](https://www.postgresql.org/docs/18/protocol-error-fields.html)和[构造索引键详情时的权限判断](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/access/index/genam.c#L178-L274)。[SQLite](https://github.com/sqlite/sqlite/blob/master/src/build.c#L5398) 会根据索引定义生成唯一约束错误，[DuckDB](https://github.com/duckdb/duckdb/blob/main/src/execution/index/art/art.cpp#L1024) 在索引检查时区分冲突类型。本库在确认冲突时记录键和候选值，执行语句的角色决定哪些字段可见，客户端无需解析错误消息。

[协议和恢复测试](test-report.md#insert-errors-20261226) · [计时和复测方法](performance-report-2026-10-30.md#insert-errors-20261226)

<a id="early-unique-20261226"></a>

## 2026-12-26 · 提前拒绝重复键时的开销

表上有 128 个整数唯一键时，第一个键重复的报错耗时从 8.907 降到 **6.921 毫秒**。PostgreSQL 18.6 用 0.991 毫秒，本库用时约为它的 7 倍。正常插入一行从 9.513 降到 8.869 毫秒，PostgreSQL 用 1.292 毫秒。

拒绝重复值时，本库与 PostgreSQL 都返回 `23505`。另查 14 次报错，当时测试的两个版本都缺少 PostgreSQL 返回的模式名、表名、约束名和详情。[后续版本](#insert-errors-20261226)已补上这些用例的字段。

[各项数据和复测步骤](performance-report-2026-10-30.md#early-unique-20261226) · [测试范围](test-report.md#early-unique-20261226)

<a id="unique-insert-20261226"></a>

## 2026-12-26 · 有多个唯一键时的插入耗时

128 个整数列分别有唯一约束时，每次成功插入一行从 15.694 降到 **9.131 毫秒**。PostgreSQL 18.6 用 1.216 毫秒，本库用时约为它的 **7.5 倍**。已有 100 行后，本库为 9.861 毫秒，PostgreSQL 为 1.476 毫秒。两列都有唯一约束的小表从 2.694 降至 2.483 毫秒，PostgreSQL 为 0.440 毫秒。

合并检查能减少重复读表，但第一个键就重复时，128 个键的测试中拒绝写入反而慢了 42.4%。本轮测量使用本机单连接，无法据此推算大表或多连接的吞吐量。

[测试结果](test-report.md#unique-insert-20261226) · [分项耗时与复测步骤](performance-report-2026-10-30.md#unique-insert-20261226)

<a id="catalog-sort-20261226"></a>

## 2026-12-26 · 约束列表排序与分页

列出 128 个唯一约束并按名称排序，耗时从 15.978 降到 11.558 毫秒，减少 **27.7%**。倒序跳过前三行、取五行的耗时从 13.030 降到 9.251 毫秒，减少 **29.0%**。这两项在八轮中每轮都更快。同场 PostgreSQL 18.6 分别用时 1.768 和 0.774 毫秒。完整排序仍需 PostgreSQL 的约 6.5 倍时间。

表上有 32 个唯一约束时，排序耗时减少 21.0%。只有一个唯一约束时，八轮中四轮更快，未观察到稳定改善。

128 个唯一约束的表每次插入一行时，耗时增加 4.2%。单独复测又增加 3.5%，还需排查。

现在可以通过执行计划查看部分排序步骤是否写入临时文件。两种内存设置下的约束排序结果均通过对照，其他目录缺项及计划字段差异仍在跟踪。

[测试范围](test-report.md#catalog-sort-20261226) · [分项计时和复测方法](performance-report-2026-10-30.md#catalog-sort-20261226)

<a id="unique-catalog-20261226"></a>

## 2026-12-26 · 查询唯一约束

`b040663a` 能查到六张测试表的全部五个唯一约束。完整约束列表与 PostgreSQL 18.6 一致的表从 0 张增加到 2 张。检查约束、非空约束和可延迟主键仍有差异。隐式唯一索引还缺少可供工具关联的编号。

列出 128 个唯一约束的名称、列号和检查属性，本库用时 15.981 毫秒，PostgreSQL 18.6 用时 1.659 毫秒，相差约 9.6 倍。旧版查不到这些约束。

日常读写没有一致的提速。表上只有一个唯一约束时，按主键查一行的耗时减少 3.0%，八轮中六轮更快。有 32 个唯一约束时，同一查询耗时增加 2.2%，八轮中七轮更慢。128 个唯一约束时，插入耗时增加 3.1%，八轮中四轮更快、四轮更慢。不同规模的表也有不同的列数，不能把规模之间的差异都归因于约束数量。

[逐项测试](test-report.md#unique-catalog-20261226) · [完整计时结果和复测方法](performance-report-2026-10-30.md#unique-catalog-20261226)

<a id="constraint-names-20261226"></a>

## 2026-12-26 · 按名字管理约束和检查单列引用

`802f6a8e` 的 26 条具名约束命令有 23 条与 PostgreSQL 18.6 一致。旧版为 17 条。另查六张表在 `pg_constraint` 中的约束名和可延迟属性，每张表都有差异。

有 32 张表时，同一事务内重复按名称切换外键检查时间，耗时从 1.588 降到 0.493 毫秒，减少 68.9%，八轮都更快。PostgreSQL 18.6 用时 0.210 毫秒。本库首次按名切换仍需 1.993 毫秒，和修改前接近。

只有一个外键时，插入从 2.698 降到 2.620 毫秒，减少 2.9%，八轮中六轮更快。同场重测更早的 `604d028b` 为 2.621 毫秒。上轮的明显退步没有在本轮重现，单轮结果仍有波动。没有外键时，插入耗时减少 8.3%，更新和删除分别增加 1.0% 和 1.3%。查询 128 个外键耗时增加 4.5%，仍需优化。

[功能差异](test-report.md#constraint-names-20261226) · [完整计时结果和复测方法](performance-report-2026-10-30.md#constraint-names-20261226)

<a id="fk-count-20261226"></a>

## 2026-12-26 · 多外键表与具名约束

`0d2623a9` 支持超过 30 个外键或唯一约束。主键、唯一键和外键的列数上限为 32。宽表测试、同名外键和跨模式切换检查时间的受测行为与 PostgreSQL 18.6 一致。

有 30 个外键时，插入、拒绝无效插入和更新在四轮测试和八轮复测中每轮都更快。八轮复测的插入耗时从 7.187 降到 6.072 毫秒，减少 15.5%。更新耗时从 8.500 降到 7.519 毫秒，减少 11.5%。PostgreSQL 18.6 同组分别为 1.115 和 1.174 毫秒，本库仍需约 5.4 倍和 6.4 倍时间。

只有一个外键时，12 轮里有 11 轮插入更慢。八轮复测中插入耗时增加 13.3%，更新耗时增加 2.4%。这两项仍需优化。查询 30 个外键的耗时在两次测量中变化方向不同。库里有 32 张表时，按名称切换检查时间从 0.379 增至 1.581 毫秒，约为旧版的 4.2 倍。

[测试结果](test-report.md#fk-count-20261226) · [全部耗时和复测步骤](performance-report-2026-10-30.md#fk-count-20261226)

<a id="fk-operators-20261226"></a>

## 2026-12-26 · 外键比较运算符

`7822f6ef` 能按列查询普通表外键使用的三组相等比较运算符。父子列使用 `oid`、`regtype`、`regclass` 和三种整数时，36 种组合的建表结果和运算符编号与 PostgreSQL 18.6 一致。再加入 `regrole`、`regnamespace` 和 `regproc` 后，有 45 种组合因本库不支持这些普通表列类型而无法建立对应的表。自定义运算符族仍未覆盖。当时每张表最多 30 个外键。

在有 14 张表的测试库里，还原一张表的 30 条外键定义从 14.279 毫秒降到 12.896 毫秒。PostgreSQL 18.6 用时 0.971 毫秒，本库仍约为其 13.3 倍。只读同一组外键的比较运算符，本库用时 5.780 毫秒，PostgreSQL 用时 0.721 毫秒。这是本机单连接的查询耗时。

[比较规则](compatibility-contract.md#fk-operators-20261226) · [测试结果](test-report.md#fk-operators-20261226) · [耗时及复测方法](performance-report-2026-10-30.md#fk-operators-20261226)

<a id="fk-oid-20261226"></a>

## 2026-12-26 · 整数引用对象编号

`6b45a41e` 支持用三种整数引用普通表的 `oid` 列。加入 `oid` 后，测试中的 64 种父子列组合与 PostgreSQL 18.6 一致。级联更新到 `smallint` 和越界的 `bigint` 仍会报错，两库在受测场景下返回相同的错误码。

父表有 4,096 行时，修改引用 `oid` 唯一键的一行，本库从 74.833 毫秒降至 3.778 毫秒。PostgreSQL 为 0.623 毫秒，本库仍需约 6.1 倍时间。修改引用 `oid` 主键的一行，本库从 13.340 降至 3.667 毫秒，PostgreSQL 为 0.643 毫秒。这里测量的是单连接、每次自动提交一条语句的用时。

[转换规则](compatibility-contract.md#fk-oid-20261226) · [测试报告](test-report.md#fk-oid-20261226) · [全部测量结果](performance-report-2026-10-30.md#fk-oid-20261226)

<a id="fk-parent-20261226"></a>

## 2026-12-26 · 数值外键与父键查找

`12f72f7d` 与 PostgreSQL 18.6 在七种数值类型的 49 种外键定义上结果相同。此前本库多接受了 23 种组合。当时发现的三种整数引用 `oid` 的差异[已修正](#fk-oid-20261226)。测试未覆盖所有浮点数精度边界。

父表有 4,096 行时，插入指向不存在的复合主键的记录，返回错误的耗时从 13.324 毫秒降到 3.001 毫秒。PostgreSQL 用时 0.552 毫秒，本库仍需约 5.4 倍的时间。新增有效引用时，本库用时 3.037 毫秒，PostgreSQL 用时 0.491 毫秒。

[支持的类型](compatibility-contract.md#fk-parent-20261226) · [测试](test-report.md#fk-parent-20261226) · [性能数据](performance-report-2026-10-30.md#fk-parent-20261226)

<a id="fk-probes-20261226"></a>

## 2026-12-26 · 删除或修改仍有引用的记录

`882d330c` 可以用子表已有的复合索引找到引用。新旧版本和 PostgreSQL 18.6 都检查了同一组数据。4,096 行中只有最后一行引用目标键，建好索引后，本库拒绝删除的耗时从 4.047 降到 3.417 毫秒，PostgreSQL 为 0.786 毫秒。拒绝更新从 4.983 降到 4.083 毫秒，PostgreSQL 为 0.925 毫秒。本库这两项仍需约 4.4 倍的时间。

事务中删除再补回相同的父键，单独执行 `SET CONSTRAINTS fk IMMEDIATE` 的耗时从 11.047 降到 0.559 毫秒，PostgreSQL 为 0.176 毫秒。这个数字只覆盖检查步骤。没有外键索引且引用靠后时，删除没有稳定提速。

[示例](MANUAL.md#fk-probes-20261226) · [测试](test-report.md#fk-probes-20261226) · [完整数据和测量条件](performance-report-2026-10-30.md#fk-probes-20261226)

<a id="catalog-lookup-20261226"></a>

## 2026-12-26 · 主键查询和约束继承标记

在各有 4,096 行的父表和子表上，按主键查询一条子记录的中位耗时从 3.114 毫秒降到 2.955 毫秒，PostgreSQL 18.6 为 0.508 毫秒。用绑定参数执行同样的查询，本库从 4.830 毫秒降到 4.227 毫秒，PostgreSQL 为 0.337 毫秒。新版这两项耗时仍分别约为 PostgreSQL 的 5.8 倍和 12.5 倍。按主键范围读五行的耗时变化很小。

`111c2ed1` 和 PostgreSQL 18.6 都能查询受测普通表主键和外键的 `pg_constraint.connoinherit`，返回 `true`。尚未补齐分区表和其他约束类型的全部记录。

[查询示例](MANUAL.md#catalog-lookup-20261226) · [测试](test-report.md#catalog-lookup-20261226) · [性能对照](performance-report-2026-10-30.md#catalog-lookup-20261226)

<a id="fk-match-20261226"></a>

## 2026-12-26 · 复合外键的空值与查找速度

对普通表，`c9cf98bc` 和 PostgreSQL 18.6 都允许 `MATCH FULL` 的外键全部留空，只填部分列时会在检查时返回 `23503`。两库都拒绝 `MATCH PARTIAL`。当时缺少的 `pg_constraint.connoinherit` 字段[已为普通表主键和外键补上](#catalog-lookup-20261226)。分区表的外键行为还未全面验证。

在各有 4,096 行的两张表之间添加有效引用，旧版耗时 14.211 毫秒，新版为 3.259 毫秒，PostgreSQL 为 0.565 毫秒。找不到父记录时，新版仍需查表，耗时为 16.333 毫秒，PostgreSQL 为 0.628 毫秒。两组对照都使用默认的 `MATCH SIMPLE`。

[示例](MANUAL.md#fk-match-20261226) · [测试](test-report.md#fk-match-20261226) · [读写耗时](performance-report-2026-10-30.md#fk-match-20261226)

<a id="fk-delete-columns-20261226"></a>

## 2026-12-26 · 只清空或重置部分外键列

`e343f737` 和 PostgreSQL 18.6 在受测场景中都能保留团队编号，只清空或重置负责人。列号顺序、重复列名、未提交事务恢复和无效列的错误码一致。错误消息的措辞有差异。指定列清单只适用于删除，更新父键时仍按整组外键处理。

在 1,024 行子表上，删除父键并给匹配行的两列赋默认值，本库耗时从 83.306 毫秒降至 5.980 毫秒，PostgreSQL 为 1.019 毫秒。只重设其中一列时，本库为 6.143 毫秒，PostgreSQL 为 0.695 毫秒。

[示例](MANUAL.md#fk-delete-columns-20261226) · [适用条件](compatibility-contract.md#fk-delete-columns-20261226) · [测试](test-report.md#fk-delete-columns-20261226) · [性能差距](performance-report-2026-10-30.md#fk-delete-columns-20261226)

<a id="fk-default-20261226"></a>

## 2026-12-26 · 外键改用默认值

旧版 `a4f4d226` 创建带 `ON DELETE SET DEFAULT` 的表会返回 `XX000`。`678fb233` 与 PostgreSQL 18.6 都能创建受测约束，目录中的删除和更新动作代码均为 `d`。测试还对照了自引用、复合键、按行调用序列、更换默认值和两个连接等待后的结果。

版本 `678fb233` 会拒绝 `ON DELETE SET DEFAULT (y)`，此后已[补上该功能](#fk-delete-columns-20261226)。两库均拒绝在 `ON UPDATE` 后指定这样的列清单。[支持范围](compatibility-contract.md#fk-default-20261226) · [测试结果](test-report.md#fk-default-20261226) · [耗时](performance-report-2026-10-30.md#fk-default-20261226)

<a id="incoming-keys-20261226"></a>

## 2026-12-26 · 一个连接添加引用，另一个连接删除目标

旧版 `582cd63c` 允许第二个连接删除客户或更改编号，导致第一个连接提交的订单找不到客户。`690641fe` 和 PostgreSQL 18.6 在受测场景中都先等待。超时返回 `55P03`，等到对方提交时按外键规则拒绝操作、同步改动或置空。显式 `RESTRICT` 与默认 `NO ACTION` 现在分别返回 `23001` 和 `23503`。

这组测试只验证了指定的冲突和恢复顺序。两个系统使用的锁和索引实现不同。[操作示例](MANUAL.md#incoming-keys-20261226) · [测试细节](test-report.md#incoming-keys-20261226) · [实测时间](performance-report-2026-10-30.md#incoming-keys-20261226)

<a id="index-writeback-20261226"></a>

## 2026-12-26 · 普通表和不记日志的表一起写入

本库和 PostgreSQL 18.6 在检查点前后提交多次，再于另一个事务未提交时异常停机。重启后，普通表保留三条已提交记录，两张 `UNLOGGED` 表都为空。两个系统按主键和另一列查询的结果相同。

在 ext4 上单行自动提交，插入、更新、删除分别用时 40.768、43.368、42.901 毫秒，PostgreSQL 18.6 为 2.076、2.587、2.287 毫秒。多表写入仍有差距，尤其是删除时对其他表的外键检查。

[每组结果和测量条件](performance-report-2026-10-30.md#index-writeback-20261226) · [恢复测试](test-report.md#index-writeback-20261226)

<a id="database-locks-20261226"></a>

## 2026-12-26 · 数据库改名和短查询

对不存在的数据库执行 `ALTER DATABASE` 改名、改所有者或重置设置，本库和 PostgreSQL 18.6 均返回 `3D000`。本库另外检查了备份目录保护和事务号文件恢复，这两项使用本库自己的文件格式。

逐条轮换请求时，按范围取两行的中位耗时为 2.982 毫秒，PostgreSQL 18.6 为 0.512 毫秒。按整数主键参数查一行为 4.710 毫秒，PostgreSQL 为 0.330 毫秒。在这两项测试中本库用时约为参考库的 5.8 倍和 14.3 倍。两项中位耗时比本库上版分别缩短 10.2% 和 9.7%。每 30 条轮换时，单行查询的第 95 百分位耗时仍比上版高 7.6%。

[完整读写对照和测量条件](performance-report-2026-10-30.md#database-locks-20261226) · [正确性测试](test-report.md#database-locks-20261226)

<a id="integer-ranges-20261226"></a>

## 2026-12-26 · 范围查询与按编号修改数据

4,096 行表上，用 `BETWEEN` 传入两个整数参数，按主键倒序取两行。本库两轮中位耗时为 4.993 / 5.508 毫秒，PostgreSQL 18.6 为 0.314 / 0.419 毫秒。按编号更新两行，本库为 3.270 / 3.061 毫秒，PostgreSQL 为 0.630 / 0.444 毫秒，均不含提交。

原本就能利用索引的普通范围查询和单行查询在补测中变慢。本轮验证了三种整数主键和部分按范围写入的用法。通用计划选择、并发写入和全部数据类型仍有差距。[使用示例](MANUAL.md#integer-ranges-20261226) · [测试结果](test-report.md#integer-ranges-20261226) · [十组读写耗时](performance-report-2026-10-30.md#integer-ranges-20261226)

<a id="bound-query-20261226"></a>

## 2026-12-26 · 主键查询和分批读取

对 1,000 行的表执行 `WHERE id = $1::integer`，两轮中位耗时从 230.163 / 233.192 毫秒降至 4.427 / 4.717 毫秒。PostgreSQL 18.6 为 0.340 / 0.347 毫秒。普通数字常量查主键没有稳定改善。

客户端绑定参数后，普通单表查询能保留当时可见的行。回滚到保存点后，客户端不能继续读取此后绑定的查询。已验证表重建、改名和部分列变化，复杂连接、锁定读取和跨连接表锁仍有差距。2,169 个注册程序和 512 条对照 SQL 全部通过。273 项功能中仍有 173 项部分实现、78 项待验证。

[使用示例](MANUAL.md#bound-query-20261226) · [测试报告](test-report.md#bound-query-20261226) · [性能对照](performance-report-2026-10-30.md#bound-query-20261226)

<a id="query-fixes-20261226"></a>

## 2026-12-26 · 临时视图、查询错误和执行耗时

临时视图能在不同连接里独立使用。预备查询能区分一部分解析、绑定和执行错误。分页、枚举数组、大整数阶乘和日期时间提取也补了回归测试。2,160 个程序和 512 条 SQL 对照均通过。273 项要求里仍有 173 项部分实现、78 项待验证。

存储函数中连续执行 25 次 `abs(i)`，两轮中位耗时从约 19 毫秒降至 8.7 到 9.0 毫秒。重复绑定参数按主键取一行，耗时缩短约 11% 到 14%，仍需约 7 毫秒。PostgreSQL 18.6 同一查询约需 0.31 毫秒。普通查询另做了三轮、每轮 500 次的复测。查询常量和直接按主键取一行的耗时变化都在 2% 以内，没有稳定的加速或减速。

[使用示例](MANUAL.md#query-fixes-20261226) · [完整测试](test-report.md#query-fixes-20261226) · [两轮性能数据](performance-report-2026-10-30.md#query-fixes-20261226)

## 2026-12-26 · 存储函数循环和跳转

存储函数能按标签跳到外层循环的下一轮，也可以直接结束多层循环。循环变量与参数同名时，仍可用 `$1` 读取第一个参数。修复了匿名块里忘记接收插入结果时仍提交写入的问题。查询结果循环、游标和异常处理等功能仍有缺口。

同一个函数内加锁再解锁 25 次，本库中位耗时从约 31.5 毫秒降到 22.9 毫秒。PostgreSQL 18.6 约需 0.5 毫秒。按主键查找并取绝对值的循环耗时缩短约 15%，带排序的查询没有稳定改善。

[运行示例](MANUAL.md#routine-loop-20261226) · [回归测试](test-report.md#routine-loop-20261226) · [完整计时](performance-report-2026-10-30.md#routine-loop-20261226)

## 2026-12-26 · 多个连接处理同一任务

应用可以在存储函数里用任务编号申请顾问锁。拿不到锁时，可以跳过任务、设置等待时间或取消请求。两个或三个事务相互等待时，数据库会中止其中一个，让其他事务继续执行。涉及行锁和顾问锁的混合死锁仍有可能一直等待，建议设置最长等待时间。[双连接示例](MANUAL.md#advisory-functions-20261226) · [测试与已知差异](test-report.md#advisory-functions-20261226)

在函数里连续加锁和解锁 25 次，本库两轮中位耗时约 31 到 32 毫秒，PostgreSQL 18.6 约 0.30 到 0.36 毫秒。清空一张表并通过触发器记录一次操作，本库约 61 到 63 毫秒，PostgreSQL 约 0.85 到 0.94 毫秒。[测试方法与完整结果](performance-report-2026-10-30.md#advisory-functions-20261226)

## 2026-12-25 · 清空表并记录操作

旧版接受了清表触发器的定义，却没有执行它。新版能按顺序调用清空前后的函数。触发器报错或进程在写入途中退出时，受测表和审计记录均已恢复。[多表、回滚与重启测试](test-report.md#truncate-trigger-20261225)覆盖普通表、继承和外键级联。

在 12 张空表的测试库里，清空一张表并向另一张表写一条记录，新版两轮中位耗时约 56 到 61 毫秒，PostgreSQL 18.6 约 0.82 到 1.12 毫秒。一次清空 12 张表时，检查目录文件的次数减少了，耗时变化方向不一致。[测试方法和完整结果](performance-report-2026-10-30.md#truncate-trigger-20261225)

## 2026-12-25 · 修改列默认值

额外 32 张空表各有 64 列设置了默认值。此时修改另一张表的运费默认值，本库两轮中位耗时从约 44 毫秒降到约 29 毫秒，PostgreSQL 18.6 为 0.55 和 0.83 毫秒。只建一张表时，修改默认值的耗时变化小得多。这次只测了单个连接，数据放在内存文件系统中。

默认值的 204 条对照请求均与 PostgreSQL 18.6 一致。依赖关系损坏和内存分配失败另用本库测试验证。[测试结果](test-report.md#catalog-defaults-20261225) · [分规模耗时](performance-report-2026-10-30.md#catalog-defaults-20261225)

## 2026-12-25 · 改变序列类型和自增列设置

两个连接各预留 5 个号码，取到 1 和 6。第一个连接修改步长再回滚，两边下一次取到 11 和 7，与 PostgreSQL 18.6 一致。包括改变类型、回滚和搜索路径在内的 1292 条请求，修改前有 74 条不同，修改后全部相符。序列的跨进程协调和完整恢复仍待验证。

默认构建的小库测试中，创建序列约需 13.6 到 13.8 毫秒，同机 PostgreSQL 18.6 约需 0.7 到 0.8 毫秒。普通取号两轮一快一慢，暂时看不出稳定的提速。

[测试详情](test-report.md#sequence-change-20261225) · [创建、修改和取号耗时](performance-report-2026-10-30.md#sequence-change-20261225)

## 2026-12-25 · 按名称取号

CMake 默认使用 `-O2`。按名称调用一次 `nextval`，简单查询两轮中位耗时分别下降 20.4% 和 21.5%，扩展协议分别下降 27.4% 和 26.7%。本库的单次取号耗时仍约为 PostgreSQL 18.6 的 9 倍和 12 倍，分别对应两种协议。一次插入 16 行自增数据的变化在 2% 以内。

两种查询协议下，7 种搜索路径的 546 条查询都与 PostgreSQL 18.6 一致。[完整耗时](performance-report-2026-10-30.md#sequence-cost-20261225) · [测试结果](test-report.md#sequence-cost-20261225)

## 2026-12-25 · 序列编号和自增列

按编号取号、读值、设值及参数类型检查的 [497 条对照请求](test-report.md#sequence-oid-20261225)全部通过。旧版有 308 条差异，包含连续取号造成的后续差异。长期保留的执行计划及跨进程恢复仍未验证。

一次插入 16 行自增数据，两轮中位耗时分别减少 8% 和 11%。读取本连接上一次取号结果的 `lastval()` 快了约 23% 至 28%。带有序列参数的调用仍有额外开销。每次预留 16 个号码并连续取 16 个时，耗时增加约 5% 和 8%。扩展协议下单次取号增加约 25% 和 20%。这组测试只覆盖本机单连接。

[全部耗时和复测方法](performance-report-2026-10-30.md#sequence-oid-20261225)

## 2026-12-25 · 预留号码与限制返回行数

在 97 个序列中按名查一个，启用名称筛选后，两轮中位耗时从 17.056 / 18.609 毫秒降至 6.520 / 7.503 毫秒。查询 16 行派生表并只取一行，从旧版的 30.564 / 30.024 毫秒降至 7.065 / 7.315 毫秒。本库使用 `-O0`，PostgreSQL 18.6 使用 `-O2`，不能据此推断发布版本间的差距。[全部结果与复测方法](performance-report-2026-10-30.md#sequence-cache-20261225)

两库在 734 次双连接操作和 176 次限制行数及取号检查中结果一致。所有者信息和完整日志恢复仍有差距。[详细测试](test-report.md#sequence-cache-20261225)

## 2026-12-25 · 按编号查询序列设置

有 97 个序列时，按对象编号查一个序列的起始值、步长和缓存数，两轮中位耗时从 18.519 / 17.788 毫秒降至 5.629 / 5.632 毫秒。PostgreSQL 18.6 用时 0.400 / 0.411 毫秒。本库两版均使用 `-O0`，参考库使用 `-O2`。跨库数字只作参考，不能据此估算发布版的性能差距。[测试方法和全部结果](performance-report-2026-10-30.md#sequence-view-20261225)

在三个连接互相等待行锁的六次试验中，修复后本库与 PostgreSQL 中止的连接均相同。测试限于同一服务进程。[序列与行锁测试](test-report.md#sequence-view-20261225)

## 2026-12-25 · 查询复合类型的字段

在有 33 个复合类型的库里，按名称查一个类型的三个字段，两轮中位耗时从 33.248 / 27.622 毫秒降至 13.082 / 10.418 毫秒。PostgreSQL 18.6 用时 1.853 / 1.999 毫秒。本库用 `-O0`，PostgreSQL 用 `-O2`。两组本库测量只改变是否先按名称筛选。[复测方法与对照](performance-report-2026-10-30.md#info-attributes-20261225)

[新视图](MANUAL.md#info-attributes-20261225)能列出字段及其类型、长度、精度和排序规则，尚未按角色筛选。按复合类型名查询的 720 条对照均一致。另有 720 条查询从 `pg_class` 查所有模式，仍有 10 条结果不同。上轮缺的三个视图中，已补上 `attributes`，剩下 `administrable_role_authorizations` 和 `applicable_roles`。[测试结果](test-report.md#info-attributes-20261225)

## 2026-12-25 · 多个表名与文本比较

在 97 张业务表的库里将表名转成文本查询，旧版两轮中位耗时为 26.105 / 25.895 毫秒，新版为 4.430 / 4.499 毫秒，PostgreSQL 18.6 为 0.837 / 0.854 毫秒。三者均使用 `-O2` 编译。这组对照只测同一连接上的重复查询。[完整数据和复测方法](performance-report-2026-10-30.md#class-text-20261225)

新版本修复了混合使用 `varchar` 和 `name` 时的长字符串比较。限定在相同业务模式下的 720 条查询与 PostgreSQL 一致。不限定模式时仍有 10 条结果不同，涉及 PostgreSQL 的三个 `information_schema` 视图。[测试范围](test-report.md#class-text-20261225)

## 2026-12-25 · 按表名查编号

在有 97 张业务表的库里按名称查询 `pg_class`，旧版两轮中位耗时为 32.623 / 34.377 毫秒，新版为 7.694 / 7.983 毫秒，PostgreSQL 18.6 为 0.595 / 0.568 毫秒。本次本库使用 `-O0`，PostgreSQL 使用 `-O2`。新版耗时仍为对照的 12.9 和 14.1 倍，不能用这组数字推算发布版的整体性能。

本库会保留不同模式中的同名表。长名称与普通字符串比较时按完整字符取前 63 字节以内的内容，显式指定 `text` 时比较完整文本。两种协议的 2464 个对照结果均与 PostgreSQL 一致。复杂表达式列表还没有全面覆盖。[测试结果](test-report.md#class-lookup-20261225) · [性能对照](performance-report-2026-10-30.md#class-lookup-20261225)

## 2026-12-25 · 查询重复使用表结构信息

首批对照在有 49 张业务表的库里按主键读取一行。旧版两轮中位耗时为 9.044 / 9.470 毫秒，新版为 8.414 / 9.201 毫秒，PostgreSQL 18.6 为 0.557 / 0.529 毫秒。新版耗时仍是参考库的 15.1、17.4 倍（按轮次对应）。本库以 `-O0` 编译，参考库以 `-O2` 编译。另做两轮单连接复测，增加采样后，新版一轮快 9.6%，另一轮慢 7.5%。普通主键查询的提速尚不稳定。

本库可以让多次查询共用一份表和类型定义，每次仍会检查当前事务可以读哪一版。两个库都通过了改列名、回滚、另一连接提交和同名重建的检查。首次从磁盘加载目录、处理并发写入等场景仍需单独评估。[查询与写入计时](performance-report-2026-10-30.md#catalog-sharing-20261225) · [功能测试](test-report.md#catalog-sharing-20261225)

## 2026-12-25 · 查询索引键和排序方式

本库现在可以返回支持的索引在 `pg_index` 中的全部 21 列，能区分键列和附带列，也能按下标读取和切片。显式指定操作符类、任意索引表达式和混合方向的有序扫描仍有差距。[查询示例](MANUAL.md#index-vectors-20261225) · [功能对照](postgresql-18-gap-audit.md#index-vectors-20261225)

读取一个复合索引的全部 21 列，本库两轮中位耗时 11.126 / 10.334 毫秒，PostgreSQL 18.6 为 0.939 / 0.891 毫秒。在同一内存节点复测时，读取一个索引的列数和唯一性等信息，第一轮比旧版慢 4.9%，第二轮快 0.3%。另外三项原有查询的中位耗时增加了 0.8% 到 6.6%。这批改动补齐了索引信息，尚未带来稳定的提速。 本库用 `-O0`，PostgreSQL 用 `-O2`。[复测方法](performance-report-2026-10-30.md#index-vectors-20261225)

## 2026-12-25 · 大字段和客户端看到的表编号

连续创建一张整数表、一张包含文本的表和一张整数表，两端的编号现在都是 16384、16387、16392。在 5 组共 2330 条请求中，差异从 123 条降到 6 条。剩余 6 条都在数组测试中，涉及错误消息顺序和返回列的长度信息。带主键的表及切换日志模式后的新编号仍可能不同。[测试记录](test-report.md#toast-catalog-20261225) · [存储差异](postgresql-18-gap-audit.md#toast-catalog-20261225)

单行查询返回 16 KiB 正文的两轮中位耗时从 9.390 / 7.943 毫秒降至 7.701 / 7.841 毫秒，PostgreSQL 为 0.754 / 0.806 毫秒。插入文本的变化方向不一致。 本库使用 `-O0`，PostgreSQL 18.6 使用 `-O2`。两者的底层分块格式也不同。[分步计时与复测方法](performance-report-2026-10-30.md#toast-catalog-20261225)

## 2026-12-25 · 表的行类型和外键

现在可以按表名查询行类型和对应的数组类型。连续建一张整型表、一张带文本列的表和另一张整型表，三个编号从 16384、16385、16386 变为 16384、16387、16390。PostgreSQL 18.6 的第三张表为 16392，还分配了大字段存储表及其索引。四组协议测试仍有 105 条来源表编号不一致。

单列外键引用父表两列时会返回 `42830`。级联操作尝试给同一列赋值两次时会报错，受测父子表都保持原值。新库、升级、意外停机及错误状态的结果见[测试报告](test-report.md#table-types-20261225)。

两轮普通建表中位耗时从 36.001 / 37.314 毫秒增至 37.437 / 37.657 毫秒。PostgreSQL 18.6 为 0.833 / 1.074 毫秒。本库用 `-O0`，PostgreSQL 用 `-O2`。两轮的单行查询略快，更新略慢。[九项操作及外键对照](performance-report-2026-10-30.md#table-types-20261225)

## 2026-12-25 · 表编号和恢复

旧库升级保留原有编号。计数文件回退或缺失后，给新表分配编号前会检查目录中仍然存在的对象。四组协议测试共 1700 条请求，失败数从 221 降到 105。当时行类型尚未登记，后续表的编号也有差异。[恢复和协议测试](test-report.md#normal-oid-20261225)

两轮建表的中位耗时（毫秒）分别为旧版 53.894 / 58.489，新版 55.833 / 57.341，PostgreSQL 18.6 为 1.555 / 1.489。本库使用 `-O0`，PostgreSQL 使用 `-O2`。分配一个编号的耗时下降约 95%。建表第一轮慢了 3.6%，第二轮快了 2.0%，查编号的变化方向也不一致。删表两轮快了 3.8% 和 2.8%。这组结果不足以说明数据库操作普遍变快。[分项计时](performance-report-2026-10-30.md#normal-oid-20261225)

## 2026-12-25 · 取号、单行写入和序列列名

两轮取号的中位耗时从 12.23 和 15.89 毫秒降至 7.44 和 8.61 毫秒。PostgreSQL 18.6 为 0.49 和 0.51 毫秒。单行插入、更新和删除也有改善。本库使用 `-O0`，PostgreSQL 使用 `-O2`，两者都在内存文件系统中运行。[两组对照与复测方法](performance-report-2026-10-30.md#sequence-columns-20261225)

通过系统目录可以查到序列的三列。旧库的零列记录也能读取，损坏的部分声明会报错。日志提前记录的号码和故障后取号差异仍然存在。[测试范围](test-report.md#sequence-columns-20261225)

## 2026-12-25 · 查看序列预留的号码

现在可以直接查询 `SELECT last_value, is_called FROM order_no`。一次预留 4 个号码时，取出第一个号码就能看到这批号码的末尾。两库同时用 8 个连接各读 25 次，结果一致。查询不会消耗号码。[示例与升级提醒](MANUAL.md#sequence-read-20261225) · [查询耗时](performance-report-2026-10-30.md#sequence-read-20261225)

全量测试结束后，直接读取序列两轮中位耗时为 6.72 和 7.54 毫秒，PostgreSQL 18.6 为 0.30 和 0.34 毫秒。本库用 `-O0` 编译，PostgreSQL 用 `-O2`。与本库旧版相比，取号耗时增加约 18% 和 22%，并行跑回归时差距较小。

**重启后取到的号码可能不同。** 一次故障试验中，停机前两库都取到 77，预留到 83。重启后本库接着取到 79，PostgreSQL 18.6 取到 149。两库提前写入日志的范围不同，`log_cnt` 也不同。当时系统目录中缺少的三列已经补齐。[完整测试和恢复过程](test-report.md#sequence-read-20261225)

## 2026-12-25 · 用子查询关联两张表

左表 64 行、右表 1 行，右边的 `LATERAL` 子查询只读取右表一列时，本库耗时从 306 至 332 毫秒降到 35 至 38 毫秒。相同查询在 PostgreSQL 18.6 上约需 1.5 至 1.6 毫秒。本库没有开启编译优化，PostgreSQL 开启了 `-O2`。左表为空时，本库反而多用约 2 毫秒。[全部数据与测试条件](performance-report-2026-10-30.md#lateral-20261225)

[本轮测试](test-report.md#lateral-20261225)覆盖两张表的同名列、日期、数组、空值、排序和二进制返回值。带筛选条件的相关子查询仍可能逐行执行。当时直接读取序列的 4 处差异均已在[后续复测](test-report.md#sequence-read-20261225)中消除。

## 2026-12-25 · 读取数组中的一段

从 8,192 个整数中读取连续 8 项，本库耗时由 24.55 至 30.65 毫秒降至 13.82 至 16.04 毫秒，PostgreSQL 18.6 约为 0.62 毫秒。本库逐行返回同一个常量数组时也减少了重复计算。两库编译选项不同，详见[计时条件和 SQL](performance-report-2026-10-30.md#array-slices-20261225)。

普通查询已能用列值计算切片范围，虚拟列与更新后返回的结果也能保留切片边界。对于左边是单表的部分 `CROSS JOIN LATERAL` 查询，即使没有返回行，客户端也能识别来源表。内外查询使用同一个表别名时，内层列从本地表读取。[示例](MANUAL.md#lateral-columns-20261225)涵盖两种写法。复杂联表和扩展协议的错误顺序仍需单独核对。[查看复测记录](test-report.md#array-slices-20261225)。

## 2026-12-25 · 修改数组中的一项

可以用 `UPDATE shelves SET stock[2] = 9` 修改一项，也可以一次改一段。在有 8,192 个整数的数组里修改一项，本库两轮中位耗时约 49 毫秒，PostgreSQL 18.6 约 1.9 毫秒。本库没有开启编译优化，参考库使用 `-O2`。这组测试仍有明显差距。覆盖最后一个空值后，两库还可能返回不同的二进制空值标志。[库存示例](MANUAL.md#array-update-20261225) · [测试和旧表说明](test-report.md#array-update-20261225) · [完整计时条件](performance-report-2026-10-30.md#array-update-20261225)

## 2026-12-25 · 用数组列保存带约束的数据

本库和 PostgreSQL 18.6 都可以把正整数定义为件数，再把多件商品的数量存入同一列。写入、整列更新和二进制导入会检查每一项。用同一个数组常量更新多行时，数据库只检查这份常量一次。

现在也可以用 `SET pieces[1] = 4` 修改单个元素。若域本身以数组为基础，PostgreSQL 还能为这种域登记对应的数组类型，本库暂不支持这一层嵌套。[订单示例](MANUAL.md#stored-domain-elements-20261225) · [结果和恢复测试](test-report.md#stored-domain-elements-20261225) · [读写耗时](performance-report-2026-10-30.md#stored-domain-elements-20261225)

## 2026-12-25 · 逐个检查数组元素

上一轮剩下的 15 条数组转换差异已修复。对照 PostgreSQL 18.6 的 88 条语句，查询结果、错误码和列类型都一致。数据库现在能识别自定义域组成的数组，逐个检查元素的约束，并保留下标和空值。

当时建表遇到的 `0A000` 已修复。在本机用 `ARRAY[...]` 转换 32 个件数时，本库两轮约需 19 至 21 毫秒，参考库约需 0.40 毫秒。两库的编译优化级别不同。[示例](MANUAL.md#domain-arrays-20261225) · [测试](test-report.md#domain-arrays-20261225) · [计时方法](performance-report-2026-10-30.md#domain-arrays-20261225)

## 2026-12-25 · 同名函数、参数类型和错误码

`initcap` 和 `sqrt` 会按参数类型选择函数。普通查询中，`ascii('abc') FILTER (WHERE true)` 现在报 `42809`，`sqrt(-1) LIMIT 0` 报 `2201F`。在 271 条查询和 25 条准备语句中，旧版与 PostgreSQL 18.6 有 86 处差异，新版全部一致。

随后修复了自定义域的列类型。例如查询基于 `integer` 的域，客户端会收到整数的类型编号 `23`。当时留下的 15 条数组转换差异已在后续版本修复。[域测试](test-report.md#domain-output-20261225) · [测试范围和未解决的问题](test-report.md#scalar-lookup-20261225) · [示例](MANUAL.md#scalar-lookup-20261225)

## 2026-12-25 · 拆分、替换、反转和重复字符串

`repeat`、`split_part`、`translate`、`reverse` 现在按参数类型和数量选择函数。没有匹配的自定义函数时，`repeat('a', 2::bigint)` 和 `reverse(13)` 在两个库都报 `42883`，即使加上 `LIMIT 0` 也会检查参数。若存在可见的 `repeat(text, bigint)`，以 `bigint` 列传入次数时可选中该函数。`reverse(bytea)` 返回二进制数据。

32 条针对这些函数的 SQL 中，旧版有 18 条与 PostgreSQL 18.6 不同。新版 32 条的结果行、列类型和错误码均一致。[示例](MANUAL.md#string-transforms-20261225) · [协议和重启测试](test-report.md#string-transforms-20261225) · [性能](performance-report-2026-10-30.md#string-transforms-20261225)

## 2026-12-25 · 从字符串两端截取字符

`left(text, integer)` 和 `right(text, integer)` 支持负数、空值和多字节字符。两者按实际参数类型选择函数。例如 `left(123, 1)` 在旧版返回 `1`。现在若没有匹配的自定义函数，本库与 PostgreSQL 18.6 都会报 `42883`。

`right('abc', -2147483648)` 是个特例，两个库实测都返回 `abc`。这是对指定版本的观察。直接调用本项目的 C++ 接口时，原有约定保持不变，这个长度会得到空字符串。[手册](MANUAL.md#nested-functions-20261225) · [协议对照](test-report.md#nested-functions-20261225) · [性能](performance-report-2026-10-30.md#nested-functions-20261225)

## 2026-12-25 · 同一事务中的时间

同一事务中分别执行两次查询，现在本库和 PostgreSQL 18.6 都会保留相同的 `now()`，而 `statement_timestamp()` 随收到的命令更新。`transaction_timestamp()`、`statement_timestamp()` 和 `clock_timestamp()` 的返回类型从文本改为带时区的时间戳。在四个时区和七档小数精度下，按各库自身的事务起点检查结果均通过。

按主键查票号时，本库两轮分别耗时 8.66 和 8.59 毫秒，PostgreSQL 18.6 为 0.389 和 0.355 毫秒。两库使用不同的编译优化级别。包含多个嵌套函数的查询仍有更大差距。[使用示例](MANUAL.md#transaction-clock-20261225) · [六条查询的计时](performance-report-2026-10-30.md#transaction-clock-20261225) · [正确性测试](test-report.md#transaction-clock-20261225)

## 2026-12-25 · 查看索引预计读取多少行

在 16,384 行的配送单表中，指定区域和票号范围后，本库预计从票号索引取回 381 行。实际取回 381 行，其中 190 行符合条件，最后输出一行计数。此前索引扫描、计数和输出这三个步骤都可能显示全表行数。现在可以用文本和 JSON 核对估计值与实际结果。本库仍可能在单个索引和缺少统计信息时给出粗略估计。

在另一张有八个普通索引的表里，同时指定八个等值条件，两个数据库都通过票号索引找到一行。本库两轮耗时分别为 22.56 和 22.85 毫秒，PostgreSQL 18.6 为 0.687 和 0.701 毫秒。两者编译优化级别不同。[复现步骤与全部耗时](performance-report-2026-10-30.md#scan-estimates-20261225) · [正确性测试](test-report.md#scan-estimates-20261225)

## 2026-12-25 · 同时按多个条件查找

在 16,384 行的表里统计指定区域和票号范围内的记录时，本库与 PostgreSQL 18.6 都使用票号索引。票号范围内有 381 行，检查区域后计入 190 行。本库两轮用时 20.21 和 17.64 毫秒，旧版为 52.78 和 48.08 毫秒。参考库为 0.817 和 0.632 毫秒。按票号升序取前三条时，`1edf5027` 两轮分别用 16.58 和 18.00 毫秒，参考库用 0.544 和 0.554 毫秒。两个数据库的编译优化级别不同。执行计划选中了同一列，实际响应时间仍有较大差距。[六条查询的时间与复测步骤](performance-report-2026-10-30.md#index-choice-20261225) · [已验证范围](test-report.md#index-choice-20261225)

## 2026-12-25 · 统计一段编号内的商品数

在 16,384 行的商品表里查询 424 至 450 号商品，本库从读取整张表改为按主键取回 27 行。两轮查询分别用时 13.12 和 15.04 毫秒，PostgreSQL 18.6 为 0.486 和 0.514 毫秒。两者都返回 27。本库未启用编译优化，参考库启用了优化。单条查询的耗时仍有明显差距。

编号在表内分散、匹配的数据页过多或工作内存不足时，本库可能扫描整张表。查询覆盖所有编号时，本次没有测到稳定提速。[同机对照和复测步骤](performance-report-2026-10-30.md#range-count-20261225) · [测试结果](test-report.md#range-count-20261225)

## 2026-12-24 · 计数和整数汇总

16,384 行的商品表上，本库两轮精确计数都在 26 毫秒左右，PostgreSQL 18.6 用 2.47 至 2.81 毫秒。筛选 27 个连续编号时，本库仍扫描全部 16,384 行，耗时超过 43 毫秒，参考库不到 1 毫秒。两库编译优化等级不同。[数据和查询](performance-report-2026-10-30.md#heap-batches-20261224)

本库现在能通过扩展协议单独执行 `CHECKPOINT`，同库已有活动事务时仍可能失败。并发检查点、更多聚合输入和索引访问方式仍需完善。[测试范围](test-report.md#heap-batches-20261224)

## 2026-12-24 · 按主键读取一行

在 2,048 行的商品表中，三套程序都使用主键索引。两轮本机测试中，旧版每次查到一行用 10.60 和 10.93 毫秒，新版用 8.50 和 8.77 毫秒，PostgreSQL 18.6 用 0.28 和 0.30 毫秒。本库还有明显差距。编译选项不同，数据只描述这台机器上的测试环境。[查询和计时方法](performance-report-2026-10-30.md#select-syntax-20261224) · [仍需改进的解析步骤](postgresql-18-gap-audit.md)

## 2026-12-24 · 异常停机后恢复

本库可在一次日志回放中复用同一张表的定义。[重启计时](performance-report-2026-10-30.md#redo-schema-20261224)只比较本库两个版本。同一份物理日志不能跨数据库使用，因此这组结果不能用于比较本库与 PostgreSQL 的恢复速度。两库分别检查了事务回滚后的行和索引查询结果。[测试范围](test-report.md#redo-schema-20261224)

## 2026-12-24 · 批量导入带主键的表

单列整数主键的商品表导入 1,024 行时，两轮耗时从 771 和 754 毫秒降到 389 和 381 毫秒。PostgreSQL 18.6 为 7.47 和 8.13 毫秒。本库以 `-O0` 构建，实测仍有明显差距。数据库每行仍要取得主键锁、转换输入并维护索引。[复测方法](performance-report-2026-10-30.md#copy-keys-20261224) · [回滚与恢复](test-report.md#copy-keys-20261224)

## 2026-12-24 · 导入数据时减少整页重复写入

导入 2,048 行短商品代码时，本库用时从 977 和 981 毫秒降到 429 和 438 毫秒。PostgreSQL 18.6 为 4.94 和 5.14 毫秒。日志写入从 8,534,312 字节减少到 99,304 字节，PostgreSQL 为 69,044 字节。本库仍逐行处理输入和事务记录，也没有批量维护主键索引。两库都使用内存盘，本库关闭了编译优化。

[适用场景](MANUAL.md#copy-pages-20261224) · [筛选、压缩和主键对照](performance-report-2026-10-30.md#copy-pages-20261224) · [日志和回滚验证](test-report.md#copy-pages-20261224)

## 2026-12-24 · 压缩数据页日志

本库和 PostgreSQL 18.6 都可以用 `SET wal_compression = pglz` 开启压缩，默认关闭。本库只压缩普通表数据页镜像，没有实现 PostgreSQL 的完整日志格式和写入规则。

独立进程导入 512 行重复文本时，本库开启压缩后日志从 2,147,568 字节降至 162,320 字节，耗时 202 和 210 毫秒。PostgreSQL 默认设置写入 157,416 字节，耗时 2.91 和 3.60 毫秒。两边都用内存盘，本库编译时关闭了优化。随机文本的日志占用没有改善。[完整对照与限制](performance-report-2026-10-30.md#wal-pglz-20261224) · [设置与回退](MANUAL.md#wal-pglz-20261224)

## 2026-12-24 · 批量导入时筛选

现在两库都能在 `COPY FROM` 后添加 `WHERE`，只把符合条件的行写入普通表。导入 512 行 CSV 并保留 64 行，本库两轮中位数为 81 和 84 毫秒，PostgreSQL 18.6 为 1.07 和 1.06 毫秒。本库比原先借助中间表的做法节省约 73% 的时间，仍有明显差距。这里本库使用 `-O0`，两库数据都在内存盘上。

[用法](MANUAL.md#copy-where-20261224) · [执行顺序与限制](compatibility-contract.md) · [测试](test-report.md#copy-where-20261224) · [测量方法](performance-report-2026-10-30.md#copy-where-20261224)

## 2026-12-12 · 批次编号每次增加一万

在 2048 笔订单上，每批 8 笔，每行另有 500 个字符。按批次建索引，比较正序、倒序、先筛选再翻页、跨零区间、空区间和排除第 0 批这六种查询。

- PostgreSQL 18.6 正向或反向读取索引。按批次、件数排序取前三笔时，读到第 9 笔就能确认第一批的 8 笔已读完。
- SQLite 3.51.1 的前五条查询使用批次索引，排除第 0 批时扫描表。DuckDB 2.0.1 对这六条查询均使用顺序扫描。
- 本库在 `309e3727` 中六次都要读 2048 行。新索引能直接找到范围内的批次，按批次取前三笔时只需读出第一批的 8 笔订单。索引中可以多看下一批的第一项来确认分界，下一批的订单内容无需读取。

[测试](test-report.md#signed-secondary-range-20261212) · [性能对照](performance-report-2026-10-30.md#signed-secondary-range-cost-20261212)

## 2026-12-12 · 按编号翻页，读到哪一批可以停

在同一份 2048 行数据上，每批 8 笔，每行另有 500 个字符。给批次编号建索引，测试短范围、批次列表、完整范围、只给下限和只给上限五种查询。PostgreSQL 18.6、SQLite 3.51.1、DuckDB 2.0.1 和本库的结果一致。

- 按批次和件数倒序取前三笔，PostgreSQL 反向读索引，按批次分别排序，读到第 9 笔便能确定首批已经读完。SQLite 使用批次索引。DuckDB 在这五条查询中都扫描了表。
- 本库在完整范围内从编号 223 开始，查出全部 8 笔就可停止。只给上限 10 时从第 10 批开始。只给下限 −9、每笔超过 6 件、跳过两笔再取三笔时，需要查三批共 24 笔。

本库在 `309e3727` 逐个查找整数编号。编号之间空缺很大时，连续查找可能无效，还需读表。PostgreSQL 能直接沿索引找到下一个有效编号。[测试](test-report.md#ordered-secondary-page-20261212) · [性能对照](performance-report-2026-10-30.md#ordered-secondary-page-cost-20261212)

## 2026-12-12 · 只查指定批次，按件数翻页

给 2048 笔订单按批次建索引，每批 8 笔，每行另有 500 个字符。查 3 批中购买超过 2 件的订单，按件数从多到少、批次从小到大排序，跳过前 2 笔后取 5 笔。四个数据库都返回相同的 5 笔。

- PostgreSQL 18.6 通过索引找到 24 笔，按件数排除 6 笔。SQLite 3.51.1 也先查批次索引，再排序。DuckDB 2.0.1 这次扫描了整张表，单独查这 3 批时使用了索引。
- 本库原先读取 2048 笔，现在先读取 24 笔。改为连续 3 批、批次倒序、同批按件数升序，只取前 3 笔时，本库在 `5675533c` 取 24 笔再排序。PostgreSQL 能反向读索引，按批次分别排序，读到第 9 笔就停止。

本库的普通整数索引按十进制文本存放编号，所以目前会逐个查找短范围里的编号。后续版本已支持在凑够一页后停止查找。[测试](test-report.md#select-secondary-keys-20261212) · [耗时](performance-report-2026-10-30.md#select-secondary-keys-cost-20261212)

## 2026-12-12 · 查指定批次后按数量分组

在 2048 行的同一份数据上，每个批次有 8 笔订单。用 `WHERE batch IN (-9,-7,3) GROUP BY qty` 统计各数量的订单数，PostgreSQL 18.6、SQLite 3.51.1 和 DuckDB 2.0.1 都使用批次索引，都返回 8 组，每组 3 笔。换成两个独立的 `FILTER`，分别求第 −10 至 −8 批的数量之和、统计第 −9 和第 3 批的订单数，三者都选择扫描表，结果分别为 108 和 16。

本库可以合并这两项统计需要读取的批次，按索引取 32 行，再单独判断每项条件。多个完整整数索引可用时，可以根据列统计估算匹配行数。仍缺少通用的多列联合估算和多个索引结果的组合。[测试](test-report.md#aggregate-secondary-keys-20261212) · [耗时](performance-report-2026-10-30.md#aggregate-secondary-keys-cost-20261212)

## 2026-12-12 · 用普通索引定位待汇总的批次

同一张 8192 行的表，按编号分组，用 `HAVING id IN (10,21) AND SUM(qty)>10` 筛选。PostgreSQL 18.6 用索引收集位置，再从表中读 32 行。SQLite 3.51.1 用索引查找这两个编号。DuckDB 2.0.1 在本次查询选择带编号条件的顺序扫描。三者都返回 10 批合计 136、21 批合计 134。[PostgreSQL 位图扫描](https://www.postgresql.org/docs/18/indexes-bitmap-scans.html) · [SQLite 查询优化](https://www.sqlite.org/optoverview.html) · [DuckDB 索引说明](https://duckdb.org/docs/current/guides/performance/indexing)

本库通过普通单列 B 树查找指定整数，再按数据页顺序读取同一编号的所有行。数字在此类索引里按十进制字符串存放，短范围逐个查找，较宽范围回到表扫描。按整数顺序扫完整非唯一索引以及通用索引组合仍有差距。[测试](test-report.md#grouped-secondary-keys-20261212) · [耗时](performance-report-2026-10-30.md#grouped-secondary-keys-cost-20261212)

## 2026-12-12 · 扫描重复编号的分组输入

用 4096 行、128 个不同编号且没有索引的表，按编号分组并用 `HAVING` 取编号 10 到 11，两组结果均通过核对。PostgreSQL 18.6 在顺序扫描时排除 4032 行，再由哈希汇总计算合计。DuckDB 2.0.1 的顺序扫描也包含编号条件。SQLite 3.51.1 使用顺序扫描和分组临时树。[PostgreSQL 规划器源码](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/optimizer/plan/planner.c) · [DuckDB 分组条件实现](https://github.com/duckdb/duckdb/blob/main/src/optimizer/pushdown/pushdown_aggregate.cpp) · [SQLite 查询计划](https://www.sqlite.org/eqp.html)

本库可在物理表扫描中检查适用的整数分组条件，推迟读取符合条件的行所需的长字段。扫描仍需检查行的可见性和编号。复合索引的通用计划选择与批量分组执行还有差距。[测试](test-report.md#grouped-heap-filter-20261212) · [耗时](performance-report-2026-10-30.md#grouped-heap-filter-cost-20261212)

## 2026-12-12 · 先按编号范围读数据，再按合计筛选

用 4096 行的表试跑 `HAVING id BETWEEN 401 AND 450 AND SUM(qty)>10 ORDER BY SUM(qty) DESC,id`，三个参考数据库都返回了 38 组。PostgreSQL 18.6 用主键索引读 50 行，在分组时按合计筛选。SQLite 3.51.1 用整数主键范围查找，再借助临时树排序。DuckDB 2.0.1 在顺序扫描时判断编号范围，再做哈希分组和排序。[PostgreSQL 查询计划](https://www.postgresql.org/docs/18/using-explain.html) · [SQLite 查询优化](https://www.sqlite.org/optoverview.html) · [DuckDB 索引用法](https://duckdb.org/docs/current/guides/performance/indexing)

本库在能确认编号范围足够小、数据可见性和工作内存满足要求时，从主键索引读取整个范围。读取完成后仍会计算每组结果、检查合计条件和处理排序。PostgreSQL 的通用分组计划选择以及非唯一索引上的有序分组仍有差距。[测试](test-report.md#grouped-index-range-20261212) · [耗时](performance-report-2026-10-30.md#grouped-index-range-cost-20261212)

## 2026-12-12 · 整数分组键的范围

在按整数主键分组、筛选号段并取前 32 组的测试中，PostgreSQL 18.6 把条件用于主键索引。SQLite 3.51.1 的计划也使用整数主键范围。DuckDB 2.0.1 把条件送到表扫描，再分组并选择前 32 组。[PostgreSQL 规划器](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/optimizer/plan/planner.c) · [PostgreSQL 索引排序](https://www.postgresql.org/docs/18/indexes-ordering.html) · [SQLite 查询优化](https://www.sqlite.org/optoverview.html#orderby) · [DuckDB 查询优化源码](https://github.com/duckdb/duckdb/blob/main/src/optimizer/pushdown/pushdown_aggregate.cpp)

本库可以提前应用简单整数分组键的比较条件。对适用的单列整数主键分页查询，读表条件和分组条件一起确定索引范围。汇总值仍参与完整的分组后判断。其他类型的条件、非唯一键的有序分页及通用条件下推仍有差距。[测试](test-report.md#grouped-integer-having-20261212) · [耗时](performance-report-2026-10-30.md#grouped-integer-having-cost-20261212)

## 2026-12-12 · 分组后的布尔条件

PostgreSQL 18.6 在绑定时检查 `HAVING` 的布尔类型，并可以把合适的分组键条件提前到分组之前执行。在三行真、假、空值的测试中，DuckDB 2.0.1 和 SQLite 3.51.1 都按预期处理 `HAVING b` 和 `HAVING NOT b`。它们接受整数条件 `HAVING 1`，PostgreSQL 返回 `42804`。[PostgreSQL SELECT 文档](https://www.postgresql.org/docs/18/sql-select.html) · [PostgreSQL 布尔类型文档](https://www.postgresql.org/docs/18/datatype-boolean.html) · [PostgreSQL 规划器](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/optimizer/plan/planner.c) · [DuckDB 布尔类型文档](https://duckdb.org/docs/2.0/sql/data_types/boolean) · [SQLite SELECT 文档](https://www.sqlite.org/lang_select.html#having)

本库按布尔类型检查受支持的普通分组。单个非空分组规则中，只依赖布尔分组键的简单条件可以提前筛行。仍须保留小计、汇总函数及子查询的执行语义。更多类型和分组表达式的提前筛选仍有差距。[测试](test-report.md#grouped-boolean-having-20261212) · [耗时](performance-report-2026-10-30.md#grouped-boolean-having-cost-20261212)

## 2026-12-12 · 分组筛选中的算式类型

PostgreSQL 使用已绑定列的类型选择 `HAVING` 中的算术运算。DuckDB 也支持分组后的算术筛选，并为整数除法设有独立的 `//`。SQLite 的取模会先把两个操作数转换为整数。[PostgreSQL SELECT 文档](https://www.postgresql.org/docs/18/sql-select.html) · [PostgreSQL 算术运算](https://www.postgresql.org/docs/18/functions-math.html) · [DuckDB HAVING 文档](https://duckdb.org/docs/2.0/sql/query_syntax/having) · [DuckDB 算术运算](https://duckdb.org/docs/2.0/sql/functions/numeric) · [SQLite 表达式文档](https://www.sqlite.org/lang_expr.html)

使用相同的四条输入记录，DuckDB 2.0.1 和 SQLite 3.51.1 都能执行 `HAVING (id+1)%2=0 AND sum(qty)+1>6`，返回编号 1、计数 2。

本库在判断分组比较是否依赖会话时区时，延后处理还未绑定的嵌套列。这样整数取模和加法会按真实列声明解析，原来的时区规则继续用于实际的混合时间类型。能否把 `HAVING` 中的条件提前到读表时执行仍有优化空间。[测试](test-report.md#grouped-arithmetic-20261212) · [耗时](performance-report-2026-10-30.md#grouped-arithmetic-cost-20261212)

## 2026-12-12 · 有序分组和前几组

PostgreSQL 18.6 可以让 `GroupAggregate` 直接读取已排序的索引输出，得到一组后交给上层的 `Limit`。SQLite 也可以用索引顺序把属于同一组的行放在一起。DuckDB 的通用分组汇总使用哈希表，扫描结束以后可把各组交给上层算子。[PostgreSQL 索引排序文档](https://www.postgresql.org/docs/18/indexes-ordering.html) · [PostgreSQL 汇总执行器](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/executor/nodeAgg.c) · [SQLite 查询优化](https://www.sqlite.org/optoverview.html#orderby) · [DuckDB 分组汇总](https://duckdb.org/2022/03/07/aggregate-hashtable.html)

本库能在适用的单整数主键分组里，通过索引读取前 `OFFSET + LIMIT` 个符合条件的行，然后计算这些组。分组内部仍会建立该批的汇总状态。普通非唯一分组的有序流式执行、更多键类型和查询形状仍有差距。[测试](test-report.md#grouped-primary-page-20261212) · [耗时](performance-report-2026-10-30.md#grouped-primary-page-cost-20261212)

## 2026-12-12 · 按主键分组

PostgreSQL 18.6 允许在结果和 `HAVING` 中使用由完整主键确定的其他列。规划普通分组时，它还会检查唯一索引的比较规则，剔除重复决定同一组的列。DuckDB 的兼容文档要求示例中的附加列也参与分组，或用 `ANY_VALUE` 取值。SQLite 允许从组内一条记录取未分组的列。[PostgreSQL SELECT 文档](https://www.postgresql.org/docs/18/sql-select.html#SQL-GROUPBY) · [PostgreSQL 分组优化源码](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/optimizer/plan/initsplan.c) · [DuckDB 兼容文档](https://duckdb.org/docs/2.0/sql/dialect/postgresql_compatibility) · [SQLite SELECT 文档](https://www.sqlite.org/lang_select.html#bareagg)

本库在适用的普通分组中使用完整整数主键，避免对另外声明的简单列重复比较。仍需保留各列在结果中应该出现的值，尤其是小计中被省略列的 `NULL`。延迟主键的分组规则、依赖主键的视图阻止删除约束以及基于其他唯一索引的优化，仍与 PostgreSQL 有差距。[测试](test-report.md#grouped-primary-key-20261212) · [耗时](performance-report-2026-10-30.md#grouped-primary-key-cost-20261212)

## 2026-12-12 · 抽样后筛选所需的列

PostgreSQL 18.6 从 `Sample Scan` 取得元组，再执行该节点的筛选和输出表达式。DuckDB 2.0.1 的实测计划只从表扫描读取编号，然后执行抽样、编号筛选和计数。SQLite 3.51.1 的对照查询只从表游标读取筛选和输出实际用到的列。[PostgreSQL 抽样执行器](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/executor/nodeSamplescan.c) · [DuckDB 抽样文档](https://duckdb.org/docs/2.0/sql/samples) · [SQLite 字节码文档](https://www.sqlite.org/opcode.html)

本库在普通单表查询中先保留抽中的行，再用查询所需的列做筛选、排序和汇总。用整数条件计数时可以直接读行内整数，查询需要外置长值时才去读取对应内容。[测试](test-report.md#sampled-filter-20261212) · [耗时](performance-report-2026-10-30.md#sampled-filter-cost-20261212)

## 2026-12-12 · 表抽样

PostgreSQL 18.6 根据物理页号决定 `SYSTEM` 是否读取一页，`BERNOULLI` 再根据页号和页内记录位置逐条抽样。确定样本后才应用查询的筛选条件。[SELECT 文档](https://www.postgresql.org/docs/18/sql-select.html) · [SYSTEM 源码](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/access/tablesample/system.c) · [BERNOULLI 源码](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/access/tablesample/bernoulli.c)

DuckDB 的 `SYSTEM` 以一批行构成的向量为单位，`BERNOULLI` 逐行抽取。SQLite 3.51.1 的 `SELECT` 语法没有 `TABLESAMPLE`。对照执行 `WHERE random() % 10 = 0` 时，SQLite 的执行计划仍为表扫描。[DuckDB 抽样文档](https://duckdb.org/docs/lts/sql/samples) · [SQLite SELECT 文档](https://www.sqlite.org/lang_select.html)

本库按自身的数据页和行位置取样，固定种子可以在同一存储布局上重现结果。两个数据库的页布局、记录位置和随机映射均可不同。同一个种子在本库与 PostgreSQL 上可能抽到不同的行。扩展抽样方法、虚拟系统目录和行锁的组合仍有兼容差距。[测试](test-report.md#table-sample-20261212) · [耗时和读取页数](performance-report-2026-10-30.md#table-sample-cost-20261212)

## 2026-12-12 · 宽表如何读取选定列

PostgreSQL 18.6 的元组槽记录已提取的列和下一个偏移，条件允许时还缓存固定列的偏移。SQLite 的 `Column` 指令带列号，游标保留当前记录的列头解析结果。DuckDB 的执行器用列向量传递值与空值位图。[PostgreSQL 元组槽源码](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/executor/execTuples.c) · [SQLite 游标源码](https://github.com/sqlite/sqlite/blob/version-3.51.1/src/vdbeInt.h) · [DuckDB 执行格式](https://duckdb.org/docs/current/internals/vector)

本库在适用的扫描启动时绑定所需的列和存储位置，固定宽度的有符号整数可按预先计算的位置读取。如果同一行有多个变长字段需要读取，先验证一次完整目录，再读取各值。外置值按需求取回。查询仍按行处理。[测试](test-report.md#bound-row-projection-20261212) · [耗时](performance-report-2026-10-30.md#bound-row-projection-cost-20261212)

## 2026-12-12 · 分组统计时只取需要的列

PostgreSQL 18.6 可以选择哈希分组，超出内存预算时把尚未建立的分组写入磁盘批次。SQLite 3.51.1 的无索引示例用临时 B 树做 `GROUP BY`。DuckDB 2.0.1 的对应计划只读取编号和数量，小范围编号可直接定位分组，大量分组时有可换出的哈希表。[PostgreSQL 分组源码](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/executor/nodeAgg.c) · [SQLite 查询计划](https://www.sqlite.org/eqp.html) · [DuckDB 外部分组](https://duckdb.org/2024/03/29/external-aggregation)

在 PostgreSQL 18.6 上用 20,000 行和 4,000 个整数分组实际执行，`work_mem='4MB'` 时一个批次占用 409 KiB，`work_mem='64kB'` 时执行了五个批次，使用 680 KiB 临时磁盘空间。

本库从普通单表的分组汇总中修复了 `SUM(qty*price)` 等算式求值。适用的查询只读取实际用到的整数列，不取回其他列的外置文本。整数以固定宽度进入分组键。分组状态和临时文件仍由通用汇总执行器维护。[测试](test-report.md#stored-group-projection-20261212) · [耗时](performance-report-2026-10-30.md#stored-group-projection-cost-20261212)

## 2026-12-12 · 边读表边汇总整数算式

PostgreSQL 18.6 在汇总中一起执行参数计算和汇总状态更新。整数算式检查中间结果能否用该步的整数类型表示。SQLite 3.51.1 的 `EXPLAIN` 显示 `Column`、`Multiply` 和 `AggStep` 在同一循环，但整数超出 64 位范围时算术可转为浮点。DuckDB 2.0.1 顺序扫描只投影乘法用到的列，投影算完再求和，示例中的 `SUM(INTEGER * SMALLINT)` 返回 `HUGEINT`。DuckDB 的 `/` 对两整数返回浮点值。[PostgreSQL 汇总源码](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/executor/nodeAgg.c) · [PostgreSQL 整数源码](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/utils/adt/int.c) · [SQLite 表达式规则](https://sqlite.org/lang_expr.html) · [DuckDB 算术规则](https://duckdb.org/docs/current/sql/functions/numeric)

本库在普通单表的适用汇总中直接读取整数，计算该行的算式后更新计数、总和、平均值或极值。比如两个 `integer` 相乘时，乘积要先落在 `integer` 范围内，`SUM` 才将它累加到 `bigint` 结果。行级安全、分组和其他类型的算法仍由通用执行器处理。[测试](test-report.md#stored-integer-expression-20261212) · [耗时](performance-report-2026-10-30.md#stored-integer-expression-cost-20261212)

## 2026-12-12 · 在汇总中读取文本长度

PostgreSQL 18.6 可以从存储元数据取得文本字节数，在 UTF-8 下计算字符数则需要扫描内容。SQLite 3.51.1 的对照会读取目标列并调用长度函数，再更新汇总。DuckDB 2.0.1 的计划只投影目标文本列，然后计算长度与汇总。[PostgreSQL 长度函数源码](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/utils/adt/varlena.c#L653-L701) · [SQLite 字符串函数](https://www.sqlite.org/lang_corefunc.html#length) · [DuckDB 文本函数](https://duckdb.org/docs/2.0/sql/functions/text#length)

本库复用直接整数汇总，从行内文本视图取得字节数或统计字符数。当前外置值仍须读出才能确定长度。同一行同一列的多个汇总可共享读取。[测试](test-report.md#stored-text-length-20261212) · [耗时](performance-report-2026-10-30.md#stored-text-length-cost-20261212)

## 2026-12-12 · 扫描与汇总之间的数据传递

PostgreSQL 18.6 把参数求值和汇总状态更新编进同一表达式，可在启用 JIT 时一起编译。SQLite 的 `AggStep` 指令从寄存器取参数并更新汇总状态。DuckDB 以同类型列向量为单位传递数据，默认每批最多 2,048 行。[PostgreSQL 汇总源码](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/executor/nodeAgg.c) · [SQLite 字节码](https://www.sqlite.org/opcode.html#AggStep) · [DuckDB 执行格式](https://duckdb.org/docs/2.0/internals/vector)

实测 `SELECT count(*),sum(qty) FROM t`。SQLite 3.51.1 的执行指令只为求和读取 `qty` 列。DuckDB 2.0.1 的顺序扫描在计划中同样只投影 `qty`，再执行无分组汇总。

本库沿用原有的数据页读取和可见性判断。底层扫描可把物理整数交给计数、求和、平均和极值运算，省去为每行构造全部 SQL 字段。其他类型和复杂表达式仍交给通用汇总执行器。[测试](test-report.md#stored-integer-aggregate-20261212) · [耗时](performance-report-2026-10-30.md#stored-integer-aggregate-cost-20261212)

## 2026-12-12 · 数据页校验如何并行计算

PostgreSQL 18.6 的数据页校验并行计算 32 组基于 FNV-1a 的部分结果，最后混入块号。SQLite 的预写日志按对处理 32 位整数并保留两个累加值。DuckDB 的块校验按 64 位整数处理输入，末尾不足 8 字节的部分另行计算。[PostgreSQL 页校验源码](https://github.com/postgres/postgres/blob/REL_18_6/src/include/storage/checksum_impl.h) · [SQLite 日志格式](https://www.sqlite.org/fileformat2.html#checksum_algorithm) · [DuckDB 校验源码](https://github.com/duckdb/duckdb/blob/main/src/common/checksum.cpp)

本库保留 Fletcher-16。将每组字节按位置加权，合并出的两个累加值等同于逐字节计算。已有的页校验值与恢复记录可跨版本读取。[测试](test-report.md#heap-page-fletcher-20261212) · [耗时](performance-report-2026-10-30.md#heap-page-fletcher-cost-20261212)

## 2026-12-12 · 存储校验如何减少计算开销

PostgreSQL 18.6 的预写日志 CRC32C 可以使用处理器指令计算，数据页则使用独立的页校验算法。SQLite 的预写日志按 32 位整数累加并把校验值储存在帧头。DuckDB 储存 64 位块校验，并在读取时重算。三者的磁盘格式各有自己的校验规则。[PostgreSQL 日志校验](https://github.com/postgres/postgres/blob/REL_18_6/src/port/pg_crc32c_sse42_choose.c) · [PostgreSQL 页校验](https://github.com/postgres/postgres/blob/REL_18_6/src/include/storage/checksum_impl.h) · [SQLite 帧校验](https://www.sqlite.org/fileformat2.html#checksum_algorithm) · [DuckDB 块校验](https://duckdb.org/docs/2.0/internals/storage)

本库的 B 树索引页已有 CRC32C 保护。这次改用已有的硬件或软件查表计算，延用同样的校验范围、页号和磁盘字节。其他数据库的查询耗时用于端到端对照。[测试](test-report.md#btree-page-checksum-20261212) · [耗时](performance-report-2026-10-30.md#btree-page-checksum-cost-20261212)

## 2026-12-12 · 合并逐条查询另一张表的方式

在 PostgreSQL 18.6 的 `EXPLAIN ANALYZE` 对照中，合并返回 64 行，查找表只有 64 行时执行了 64 次顺序扫描。把查找表增至 4,096 行并重新分析后，查询执行了 64 次主键索引扫描。SQLite 3.51.1 的同类 `SELECT` 对照按整数主键查询。DuckDB 2.0.1 将这条 `SELECT` 改写成哈希连接，一次读取两张表。[PostgreSQL 计划](https://www.postgresql.org/docs/18/using-explain.html) · [SQLite 计划](https://www.sqlite.org/eqp.html#subqueries) · [DuckDB 子查询](https://duckdb.org/2023/05/26/correlated-subqueries-in-sql.html)

本库这次让写入之后的关联子查询仍能用主键查找，并检查取到的行是否对当前语句可见。查找仍随每条返回记录执行。更广泛地把关联查询改写为连接尚待实现。[测试](test-report.md#merge-returning-index-20261212) · [耗时](performance-report-2026-10-30.md#merge-returning-index-cost-20261212)

## 2026-12-12 · 合并如何执行返回列表中的子查询

PostgreSQL 18.6 允许合并的返回列表通过子查询读取关联列。SQLite 3.51.1 的 `UPDATE ... RETURNING` 也能用当前行的编号查询另一张表，受测的两个结果分别为文本和空值。DuckDB 2.0.1 的合并返回列表拒绝同类子查询。[PostgreSQL 合并](https://www.postgresql.org/docs/18/sql-merge.html) · [PostgreSQL 标量子查询](https://www.postgresql.org/docs/18/sql-expressions.html#SQL-SYNTAX-SCALAR-SUBQUERIES) · [SQLite 返回结果](https://www.sqlite.org/lang_returning.html) · [DuckDB 合并](https://duckdb.org/docs/1.5/sql/statements/merge_into)

本库通过已绑定的查询执行器读取回传的旧值、新值和来源值。按行查找另一张表时，需要随当前记录更新关联值。无关联的标量子查询按语句复用结果。[测试](test-report.md#merge-returning-subquery-20261212) · [耗时](performance-report-2026-10-30.md#merge-returning-subquery-cost-20261212)

## 2026-12-12 · 合并如何在表达式中返回操作名称

PostgreSQL 18.6 在合并返回表达式中读取当前行的操作名称。DuckDB 2.0.1 可在返回列表中用 `lower(merge_action)` 转换动作名称，实测得到 `update:11`、`delete:20` 和 `insert:30`。SQLite 3.51.1 的单独 `UPDATE ... RETURNING` 可以将固定的更新名称与写入后的值拼接起来。[PostgreSQL 合并函数](https://www.postgresql.org/docs/18/functions-merge-support.html) · [DuckDB 合并](https://duckdb.org/docs/1.5/sql/statements/merge_into) · [SQLite 返回结果](https://www.sqlite.org/lang_returning.html)

本库也可将 `merge_action()` 与写入前、写入后和来源的列一起用于受支持的返回表达式。表达式在语句开始时准备，每条结果读取自己的操作名称。[协议测试](test-report.md#merge-action-expression-20261212) · [耗时](performance-report-2026-10-30.md#merge-action-expression-cost-20261212)

## 2026-12-12 · 合并如何处理找不到来源的记录

PostgreSQL 18.6 通过外连接识别未匹配的目标，实际耗时取决于连接计划和候选的顺序。DuckDB 2.0.1 的 `WHEN NOT MATCHED BY SOURCE THEN DELETE` 对照与 SQLite 3.51.1 的 `DELETE ... WHERE NOT EXISTS` 对照都删除了编号 1 和 3，保留编号 2。[PostgreSQL 合并](https://www.postgresql.org/docs/18/sql-merge.html) · [DuckDB 合并](https://duckdb.org/docs/1.5/sql/statements/merge_into) · [SQLite 删除](https://www.sqlite.org/lang_delete.html)

本库在处理完来源后依次检查没有匹配的目标，已通过索引找到的行继续沿用原来读到的版本。函数只接收一条结果时，受测的 PostgreSQL 和本库都能在空来源场景读取两行后停止。匹配与不匹配动作混用时，这次对照的实际读取顺序不同。[测试](test-report.md#merge-by-source-demand-20261212) · [耗时](performance-report-2026-10-30.md#merge-by-source-demand-cost-20261212)

## 2026-12-12 · 合并逐表选择查找方式

PostgreSQL 18.6 在这次继承表合并的等值对照中，对较大的父表和最后一个子表使用索引，顺序扫描只有 64 行的子表。DuckDB 2.0.1 和 SQLite 3.51.1 的 `UNION ALL` 等值查询也可以让一个分支查索引，另一个分支逐行扫描。这两组对照使用独立的表。[PostgreSQL 计划示例](https://www.postgresql.org/docs/18/using-explain.html) · [DuckDB 索引](https://duckdb.org/docs/1.5/guides/performance/indexing#art-index-scans) · [SQLite 查询计划](https://www.sqlite.org/eqp.html#compound_queries)

本库也允许普通继承表各自决定用索引查找还是逐行扫描。每次查找都依据同一语句的读视图。范围条件仍使用顺序扫描。[测试](test-report.md#merge-inherited-index-20261212) · [耗时](performance-report-2026-10-30.md#merge-inherited-index-cost-20261212)

## 2026-12-12 · 合并如何扫描继承表

PostgreSQL 18.6 的 `MERGE` 默认包含继承子表。受测计划的 `Append` 按顺序从父表和子表取行，父表已产生足够结果时，后续子表没有交付记录。DuckDB 2.0.1 的单表合并和 SQLite 3.51.1 的 `UPDATE FROM` 对照均只更新指定表。两者都拒绝受测的 `CREATE TABLE ... INHERITS` 语法。[PostgreSQL 合并语法](https://www.postgresql.org/docs/18/sql-merge.html) · [PostgreSQL 扫描实现](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/executor/nodeAppend.c#L278-L350) · [DuckDB 合并](https://duckdb.org/docs/1.5/sql/statements/merge_into) · [SQLite 更新](https://www.sqlite.org/lang_update.html#update_from)

本库在函数接收单条结果时也能按顺序读取父表和子表。各表的扫描使用同一语句快照。决定修改某一行后，仍按这条记录实际所在的表加锁和写入。分区表还有差距。[测试](test-report.md#merge-inherited-demand-20261212) · [耗时](performance-report-2026-10-30.md#merge-inherited-demand-cost-20261212)

## 2026-12-12 · 合并何时结束目标表扫描

PostgreSQL 18.6 的写入执行器逐条向子计划取候选，在取得合并结果后交付给调用方。受测的一般范围条件在顺序扫描中读到足够的记录就停止。DuckDB 2.0.1 的普通合并对照返回三个修改结果。SQLite 3.51.1 的普通更新对照在取第一条结果前完成了三次赋值。[PostgreSQL 写入执行器](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/executor/nodeModifyTable.c#L3976-L4006) · [DuckDB 合并](https://duckdb.org/docs/1.5/sql/statements/merge_into) · [SQLite 返回顺序](https://www.sqlite.org/lang_returning.html#processing_order)

本库可在收到第二条合并结果时停下目标扫描。扫描已经读取的记录会用于后续匹配，写入仍在候选加锁和复查之后执行。密集值的索引读取仍会切回堆表扫描，实际读取量取决于前几条记录能否匹配。[测试](test-report.md#merge-heap-demand-20261212) · [耗时](performance-report-2026-10-30.md#merge-heap-demand-cost-20261212)

## 2026-12-12 · 合并如何查找同一个值对应的多条目标

PostgreSQL 18.6 的嵌套循环可为每条来源设置新的索引条件，再逐条取回目标。SQLite 3.51.1 的等值查询用普通索引取到两个同值行。DuckDB 2.0.1 的受测合并使用哈希连接，目标的索引扫描取回两条匹配记录。[PostgreSQL 嵌套循环](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/executor/nodeNestloop.c#L116-L150) · [SQLite 重复索引值](https://www.sqlite.org/queryplanner.html#multiple_result_rows) · [DuckDB 索引](https://duckdb.org/docs/1.5/guides/performance/indexing#art-index-scans)

本库可读出普通整数索引的一整组候选，再按语句读视图验证每条记录。由当前事务更新或删除的旧记录可从修改记录补回。范围较大的组使用快照扫描，后续也支持提前停止该扫描。PostgreSQL 18.6 的受测计划在匹配很多时仍能逐条从索引取出所需的两条结果。[测试](test-report.md#merge-secondary-demand-20261212) · [耗时](performance-report-2026-10-30.md#merge-secondary-demand-cost-20261212)

## 2026-12-12 · 索引如何确认编号在旧快照中是否存在

PostgreSQL 18.6 用索引枚举可能匹配的行，再按读视图取出可见的版本。用两个连接改写主键的对照中，SQLite 3.51.1 的 WAL 读事务和 DuckDB 2.0.1 的读事务均能继续查到旧编号，开启新事务后则查到新编号。[PostgreSQL 按版本取行](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/access/index/indexam.c#L618-L699) · [SQLite WAL 快照](https://www.sqlite.org/isolation.html) · [DuckDB 索引](https://duckdb.org/docs/1.5/guides/performance/indexing)

本库的主键索引指向当前版本。同一事务改掉主键时，可用修改记录找到可见旧行。只有索引覆盖语句读视图，且本事务未移除该编号时，才用一次确认过的索引查空结果判断编号缺失。旧快照可能还需要顺序读取目标表。[对照测试](test-report.md#merge-missing-key-20261212)

## 2026-12-12 · 合并按目标主键查找记录

PostgreSQL 18.6 的索引扫描在语句快照下读取目标记录，受测计划为每个来源编号查找一次目标索引。DuckDB 2.0.1 的两行来源对照使用哈希连接，目标表扫描按连接产生的筛选条件使用索引。SQLite 3.51.1 的等值更新对照用整数主键直接定位记录。[PostgreSQL 索引扫描](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/executor/nodeIndexscan.c#L96-L141) · [DuckDB 索引](https://duckdb.org/docs/1.5/guides/performance/indexing#art-index-scans) · [SQLite 整数主键](https://www.sqlite.org/queryplanner.html#lookup_by_rowid)

本库可直接使用在语句开始时可见的主键命中。后来，符合条件的缺失编号也可通过索引确认。[测试](test-report.md#merge-target-demand-20261212) · [耗时](performance-report-2026-10-30.md#merge-target-demand-cost-20261212)

## 2026-12-12 · 合并直接使用多张来源表时何时停止

PostgreSQL 18.6 的嵌套循环先读取一条外表记录，再逐条取内表记录。本次耗时对照的计划会按目标编号查来源索引。DuckDB 2.0.1 的普通 `MERGE` 用连接查询作来源，返回四条更新结果。SQLite 3.51.1 的冲突转更新在客户端取结果前已计算四条连接结果。[PostgreSQL 嵌套循环](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/executor/nodeNestloop.c#L99-L149) · [DuckDB 合并](https://duckdb.org/docs/1.5/sql/statements/merge_into) · [SQLite 执行顺序](https://sqlite.org/lang_returning.html#processing_order)

本库在函数需要单条合并结果时，可以逐条读取直接连接的普通来源表。随着第一张表推进，后续表已读取的记录可重复用于匹配。后来，符合条件的目标主键也可以逐条查找。[测试](test-report.md#merge-join-demand-20261212) · [耗时](performance-report-2026-10-30.md#merge-join-demand-cost-20261212)

## 2026-12-12 · 合并直接读取来源表时何时停止

PostgreSQL 18.6 的受测计划以来源表顺序扫描作为嵌套循环的外侧输入，函数收到两条合并结果后结束读取。DuckDB 2.0.1 的普通 SQL 合并从来源表取回四条写入结果。SQLite 3.51.1 的冲突转更新用例在取第一条结果前已计算来源表的四行。[PostgreSQL 顺序扫描](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/executor/nodeSeqscan.c#L58-L81) · [DuckDB 合并](https://duckdb.org/docs/1.5/sql/statements/merge_into) · [SQLite 执行顺序](https://sqlite.org/lang_returning.html#processing_order)

本库对符合条件的直接来源表逐条读取，只解码交给合并的记录。来源表用读视图判断可见记录，目标匹配、加锁和返回结果继续使用原有执行逻辑。[本库测试](test-report.md#merge-table-demand-20261212)

## 2026-12-12 · 合并执行器怎样读取来源查询

PostgreSQL 18.6 在受测嵌套循环计划中逐条读取来源，合并返回两条结果后即停止读取。DuckDB 2.0.1 的普通 `MERGE ... RETURNING` 对照取回四条结果，序列取值四次。SQLite 3.51.1 的冲突转更新在客户端取第一条之前算完四个来源表达式。[PostgreSQL 嵌套循环](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/executor/nodeNestloop.c#L99-L123) · [DuckDB 合并](https://duckdb.org/docs/stable/sql/statements/merge_into) · [SQLite 执行顺序](https://sqlite.org/lang_returning.html#processing_order)

本库可以逐条读取普通持久表合并的单个来源查询，其中写入型 `WITH` 保持完整执行。目标表仍在执行前准备事务可见的记录。用符合条件的整数键连接时，候选匹配前只解析键的值。[对照测试](test-report.md#merge-source-demand-20261212)

## 2026-12-12 · 函数接收合并结果时何时停止

PostgreSQL 18.6 在完成一个合并动作后交付其 `RETURNING` 结果，收到下一条请求才继续。DuckDB 2.0.1 的普通 `MERGE ... RETURNING` 对照返回了插入、更新和删除各一条。SQLite 3.51.1 的对照使用冲突转更新，在交付返回结果前完成三个写入动作。[PostgreSQL 写入执行器](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/executor/nodeModifyTable.c#L4258-L4292) · [DuckDB 合并](https://duckdb.org/docs/stable/sql/statements/merge_into) · [SQLite 执行顺序](https://sqlite.org/lang_returning.html#processing_order)

本库会先准备来源与候选目标，再为需要单条合并结果的函数按需匹配和执行动作。已对照第三条被锁定、第三条返回式报错以及普通 SQL 取完结果。[本库测试](test-report.md#merge-returning-demand-20261212)

## 2026-12-12 · 触发器里查询的读取条数

PostgreSQL 18.6 的 `PERFORM` 执行完整查询，丢弃返回值。查询写明的 `LIMIT` 仍会限制行数。SQLite 的普通 `RETURNING` 在开始发送结果前已经完成写入和触发器操作。DuckDB 的 `LIMIT` 规定该查询向调用方返回的条数。[PostgreSQL 过程语句](https://www.postgresql.org/docs/18/plpgsql-statements.html#PLPGSQL-STATEMENTS-SQL-NORESULT) · [SQLite 执行顺序](https://sqlite.org/lang_returning.html#processing_order) · [DuckDB 的 LIMIT](https://duckdb.org/docs/stable/sql/query_syntax/limit)

本库区分触发器明确要求读完查询与外层命令需要两条结果。对照确认，行级触发器可以处理八条查询结果，语句级触发器也可以读取本次改动的记录来完成自己的查询。[对照测试](test-report.md#nested-trigger-read-demand-20261212)

## 2026-12-12 · 插入和更新在什么时候执行语句级触发器

PostgreSQL 18.6 在写入来源读完时安排语句级 `AFTER` 触发器。PL/pgSQL 在两条结果后停止时，仍会执行已排队的行级触发器。普通 SQL 对照中，SQLite 3.51.1 在取出第一条 `RETURNING` 结果前已执行三次行级 `AFTER`，DuckDB 2.0.1 的普通插入和更新均取回三条结果。[PostgreSQL 写入执行器](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/executor/nodeModifyTable.c#L4272-L4292) · [SQLite 执行顺序](https://sqlite.org/lang_returning.html#processing_order) · [DuckDB 插入](https://duckdb.org/docs/lts/sql/statements/insert#returning-clause) · [DuckDB 更新](https://duckdb.org/docs/lts/sql/statements/update#returning-clause)

本库在直接插入和单表更新结束时区分结果已读完与函数已收到两条结果。两种情况下都处理已排队的行级触发器，读完结果时才运行语句级 `AFTER` 触发器。[对照测试](test-report.md#returning-trigger-end-20261212)

## 2026-12-12 · 函数接收删除结果时怎样停止

PostgreSQL 18.6 的 PL/pgSQL 向执行器请求最多两条结果来检测多行错误。执行器交付一条 `RETURNING` 结果后，等调用方请求下一条再继续，来源读完时才安排语句级 `AFTER` 触发器。SQLite 会先完成普通 `DELETE ... RETURNING` 的所有删除，再发出结果。实测 SQLite 3.51.1 和 DuckDB 2.0.1 都取回了普通删除返回的三条记录。[PostgreSQL 请求行数](https://github.com/postgres/postgres/blob/REL_18_6/src/pl/plpgsql/src/pl_exec.c#L4001-L4026) · [PostgreSQL 执行器](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/executor/nodeModifyTable.c#L4258-L4292) · [SQLite 执行顺序](https://sqlite.org/lang_returning.html#processing_order) · [DuckDB 删除结果](https://duckdb.org/docs/current/sql/statements/delete#returning-clause)

本库先收集单表删除的候选记录，按需处理各行。对符合条件的删除，函数收到第二条结果后，剩余候选无需继续筛选、加行锁、删除及回滚。[本库测试](test-report.md#delete-returning-demand-20261212)

## 2026-12-12 · 函数收到两条更新结果时怎样停止

PostgreSQL 18.6 在完成一行更新后计算该行的 `RETURNING`，供 PL/pgSQL 判断是否收到了两条结果。SQLite 的普通 `UPDATE ... RETURNING` 会先完成更新，再发出结果。SQLite 3.51.1 和 DuckDB 2.0.1 的客户端都在本次普通 SQL 对照中取到了全部三行。[PostgreSQL 18.6 源码](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/executor/nodeModifyTable.c#L2525-L2536) · [SQLite 的执行顺序](https://sqlite.org/lang_returning.html#processing_order)

本库的受测单表更新保留候选记录列表，按需执行后续筛选、加行锁和写入。函数收到第二条返回记录后，未处理的候选无需参与写入及回滚。[对照测试](test-report.md#update-returning-demand-20261212)

## 2026-12-12 · 函数接收普通插入的返回记录

PostgreSQL 18.6 的 PL/pgSQL 用 `RETURNING INTO` 接收写入结果时，最多向执行器请求两条返回记录。这样可以发现多行错误。SQLite 在首次取出 `RETURNING` 结果前先执行全部写入并保存返回值。DuckDB 的普通 `INSERT ... RETURNING` 可以输出插入后的列或表达式。[PostgreSQL 18.6 源码](https://github.com/postgres/postgres/blob/REL_18_6/src/pl/plpgsql/src/pl_exec.c#L4001-L4026) · [SQLite 的执行顺序](https://sqlite.org/lang_returning.html#processing_order) · [DuckDB 的 INSERT](https://duckdb.org/docs/current/sql/statements/insert#returning-clause)

本库把函数接收结果的上限传给普通表的插入执行器，每次成功插入或冲突更新后计算当前行的返回值。收到两条结果后，函数按多行错误处理。[本库测试](test-report.md#insert-returning-demand-20261212)

## 2026-12-12 · 按编号查找后再筛选

PostgreSQL 18.6 在受测查询中用编号查补货表的主键索引，把状态和数量列为候选行的筛选条件。SQLite 3.51.1 同样用整数主键找到候选，再检查状态和数量。DuckDB 2.0.1 把同类子查询改写为哈希连接，并在读补货表时筛选状态。[PostgreSQL 执行计划](https://www.postgresql.org/docs/18/using-explain.html) · [SQLite 查询计划](https://sqlite.org/queryplanner.html#multiple_and_connected_where_clause_terms) · [DuckDB 子查询改写](https://duckdb.org/2023/05/26/correlated-subqueries-in-sql)

本库从 `AND` 连接的条件中找到可用于整数主键定位的等值，读到候选后执行原有筛选。测试同时覆盖了附加筛选条件可能调用函数或抛错时的查询。[本库测试](test-report.md#correlated-filter-20261212)

## 2026-12-12 · 用空编号查找记录

PostgreSQL 18.6 准备 B-tree 查找条件时，可以立即判定 `列 = NULL` 无匹配。SQLite 3.51.1 在同类整数主键子查询中生成 `SeekRowid` 指令，遇到空编号直接跳到无匹配分支。DuckDB 2.0.1 在实测的标量子查询中用哈希连接一次处理整批编号，空编号对应的结果同样为空。[PostgreSQL 18.6 源码](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/access/nbtree/nbtpreprocesskeys.c#L638-L684) · [SQLite 指令](https://sqlite.org/opcode.html#SeekRowid) · [DuckDB 子查询改写](https://duckdb.org/2023/05/26/correlated-subqueries-in-sql)

本库在表来源确认后跳过空编号的读取，非空编号仍按主键查找。报告同时列出空编号居多、全部未命中以及全部命中的耗时。[本库实测](performance-report-2026-10-30.md#correlated-null-key-cost-20261212)

## 2026-12-12 · 换一个编号时怎样重新查表

PostgreSQL 把更新的外层参数交给已有子计划并重扫。SQLite 3.51.1 在本次查询中为相关标量子查询报告按整数主键查找。DuckDB 可以将相关子查询改写为连接。在本库，适用的整数主键查询可以保留当前语句中的子计划，换一个编号后重新读取。[PostgreSQL 18.6 源码](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/executor/nodeSubplan.c#L181-L240) · [SQLite 查询计划](https://sqlite.org/eqp.html#subqueries) · [DuckDB 相关子查询](https://duckdb.org/2023/05/26/correlated-subqueries-in-sql) · [本库实测](performance-report-2026-10-30.md#correlated-reuse-cost-20261212)

## 2026-12-12 · 升级后核对函数归属

PostgreSQL 大版本升级会创建新的系统表，并在兼容时复用用户数据文件。DuckDB 将 SQL 宏保存在对应的模式下。SQLite 的应用自定义函数随连接注册。本库的旧版函数定义和目录分开存储，因此按输入类型管理函数时还要核对目录记录实际对应的定义。新版可以在有充分记录时清理旧版遗留的定义。[PostgreSQL 升级工具](https://www.postgresql.org/docs/18/pgupgrade.html) · [DuckDB 宏](https://duckdb.org/docs/stable/sql/statements/create_macro) · [SQLite 自定义函数](https://www.sqlite.org/appfunc.html) · [本库实测](test-report.md#routine-old-catalog-20261212)

## 2026-12-12 · 函数改名或删除后怎样保留结果

PostgreSQL 将函数的信息保存在 `pg_proc`，可按输入类型删除同名定义。DuckDB 将宏作为模式中的 SQL 对象保存。SQLite 的应用自定义函数由应用为每个连接注册。本库将函数体保存在独立文件，提交前更新和写入对应的系统目录，重启后用同一条记录管理函数。[PostgreSQL 系统目录](https://www.postgresql.org/docs/18/catalog-pg-proc.html) · [PostgreSQL 删除语法](https://www.postgresql.org/docs/18/sql-dropfunction.html) · [DuckDB 宏](https://duckdb.org/docs/stable/sql/statements/create_macro) · [SQLite 自定义函数](https://www.sqlite.org/appfunc.html) · [本库实测](test-report.md#routine-catalog-recovery-20261212)

## 2026-12-12 · 同名函数怎样找到要替换的定义

PostgreSQL 用函数名、输入类型和所在模式查系统目录缓存。DuckDB 的 SQL 宏要求在同一条定义中列出重载，SQLite 通过应用的 C 调用按名字和参数个数注册函数。本库用已有的类型签名直接读取指定函数文件，继续支持从旧格式加载函数。创建或替换时拒绝重复的参数名。[PostgreSQL 18.6 源码](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/catalog/pg_proc.c#L365-L374) · [DuckDB 重载定义](https://duckdb.org/docs/sql/statements/create_macro#overloading) · [SQLite 函数注册](https://sqlite.org/c3ref/create_function.html) · [本库实测](test-report.md#routine-parameter-names-20261212)

## 2026-12-12 · 子查询的列类型怎样交给客户端

PostgreSQL 的列描述包含类型编号、类型修饰和数据格式。DuckDB 的 C 接口可以从结果获取列的逻辑类型。SQLite 的声明类型接口在结果列来自表达式或子查询时没有列声明可返回。本库给受测的普通读查询发送绑定时确定的类型，常见整数、布尔值和带长度的字符类型均与 PostgreSQL 18.6 对照。[PostgreSQL 消息格式](https://www.postgresql.org/docs/18/protocol-message-formats.html) · [DuckDB C 接口](https://duckdb.org/docs/api/c/types) · [SQLite 声明类型接口](https://www.sqlite.org/c3ref/column_decltype.html) · [本库实测](test-report.md#scalar-subquery-descriptor-20261212)

## 2026-12-12 · 每个编号的查询准备开销

PostgreSQL 接收新的外层参数后重扫已有的子计划。SQLite 执行相关标量子查询时也可根据当前值查索引。DuckDB 可以先把相关子查询改写成连接。本库为适用的单表主键查找省去了一层行转换，每个编号仍独立准备和执行子查询。[PostgreSQL 源码](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/executor/nodeSubplan.c#L215-L228) · [SQLite 查询计划](https://www.sqlite.org/eqp.html#subqueries) · [DuckDB 相关子查询](https://duckdb.org/2023/05/26/correlated-subqueries-in-sql) · [本库测量](performance-report-2026-10-30.md#correlated-select-setup-cost-20261212)

## 2026-12-12 · 普通查询按外层编号查表

PostgreSQL 的执行计划可把当前外表编号带入索引条件，SQLite 的相关标量子查询也会用外层值查索引。DuckDB 会尝试把依赖外层行的表达式改写为连接。本库现在也能在受测的普通查询中，把当前行同类型的整数编号交给实际表的单列主键查找。24 个编号只从补货表取回 24 行。快照较早或已有写入时仍走可见行的读取规则。[PostgreSQL 执行计划](https://www.postgresql.org/docs/18/using-explain.html) · [SQLite 子查询计划](https://www.sqlite.org/eqp.html#subqueries) · [DuckDB 子查询改写](https://duckdb.org/2023/05/26/correlated-subqueries-in-sql) · [本库实测](performance-report-2026-10-30.md#correlated-select-lookup-cost-20261212)

## 2026-12-12 · 合并时用当前行的编号查另一张表

PostgreSQL 的执行计划示例展示了怎样把外表的列值传给内表索引，每次查当前编号。SQLite 的示例也在依赖外层行的子查询中按该值查索引。DuckDB 可以把这类子查询改写为连接，一次处理多行。[PostgreSQL 执行计划](https://www.postgresql.org/docs/18/using-explain.html) · [SQLite 子查询计划](https://www.sqlite.org/eqp.html#subqueries) · [DuckDB 子查询改写](https://duckdb.org/2023/05/26/correlated-subqueries-in-sql)

本库给已绑定的单列整数主键查询传入当前行的编号。索引适用于事务可见的数据时，按编号定位；还可以在扫描表时先比较存储的整数，再交给原查询核对。批量改写相关子查询为连接仍有待实现。[验证](test-report.md#correlated-primary-lookup-20261212) · [测量](performance-report-2026-10-30.md#correlated-primary-lookup-cost-20261212)

## 2026-12-12 · 合并更新时读取另一份清单

PostgreSQL 的 `MERGE ... UPDATE SET` 可以用子查询给一列或多列赋值。零行结果赋 SQL 空值，多行结果报错。SQLite 也支持用查询结果给一组列赋值，并区分逐行执行的相关子查询与只执行一次的非相关子查询。DuckDB 文档用按当前行传参解释相关子查询。[PostgreSQL MERGE](https://www.postgresql.org/docs/18/sql-merge.html#SQL-MERGE-PARAMETERS) · [SQLite 子查询](https://www.sqlite.org/lang_expr.html#subquery_expressions) · [DuckDB 相关子查询](https://duckdb.org/docs/1.5/sql/expressions/subqueries#correlated-subqueries)

本库的合并更新可以用该命令的 `WITH` 查询或写入结果做赋值。依赖当前行时按实际匹配行读取。受测的非相关子查询在第一次需要时执行，后续行复用结果。[对照测试](test-report.md#with-merge-assignment-20261212)

## 2026-12-12 · 用同一条 SQL 的前置查询合并记录

PostgreSQL 允许主语句或 `WITH` 中的语句执行 `MERGE`。改写数据的前置语句在同一命令的快照中运行一次，其他部分通过它的 `RETURNING` 读取改动结果。DuckDB 展示了合并直接读取 `SELECT` 结果的写法。SQLite 允许在查询、插入、更新和删除前定义临时查询。[PostgreSQL WITH](https://www.postgresql.org/docs/18/queries-with.html#QUERIES-WITH-MODIFYING) · [DuckDB MERGE](https://duckdb.org/docs/1.5/sql/statements/merge_into) · [SQLite WITH](https://www.sqlite.org/lang_with.html#overview)

本库用 `WITH` 已绑定的来源名称读取实际结果行，再交给原有合并执行器处理。多个引用共用这条命令的查询结果，合并和前置写入共同提交或回滚。[对照测试](test-report.md#with-merge-20261212) · [耗时](performance-report-2026-10-30.md#with-merge-cost-20261212)

## 2026-12-12 · 用函数参数合并记录

PostgreSQL 将优化型 SQL 中的 PL/pgSQL 变量解析为带类型的参数，运行时传入参数值。`MERGE` 的可见表列取决于语句所在的分支，默认设置会报告变量和可见列之间的歧义。SQLite 和 DuckDB 的预备语句接口同样在执行时为表达式占位符提供值。[PostgreSQL 变量解析](https://www.postgresql.org/docs/18/plpgsql-implementation.html) · [PostgreSQL MERGE](https://www.postgresql.org/docs/18/sql-merge.html) · [SQLite 表达式](https://www.sqlite.org/lang_expr.html#parameters) · [DuckDB 预备语句](https://duckdb.org/docs/2.0/clients/c/prepared)

本库用已有的 SQL 绑定器定位这些参数，保留值的类型和空值标记。支持的合并由已有写入执行器运行。[测试](test-report.md#plpgsql-merge-variables-20261212) · [耗时](performance-report-2026-10-30.md#plpgsql-merge-variables-cost-20261212)

## 2026-12-12 · 写入结果与函数内的状态

PostgreSQL 用实际受影响的行设置 PL/pgSQL 的 `FOUND`，`RETURNING INTO` 在修改语句返回多行时报告错误。SQLite 的 `sqlite3_changes()` 统计最近一条直接修改的行数，触发器内的额外写入有独立的计数。DuckDB 的 `MERGE` 可以用 `RETURNING` 返回实际改过的行。[PostgreSQL 函数语句](https://www.postgresql.org/docs/18/plpgsql-statements.html) · [SQLite 写入行数](https://www.sqlite.org/c3ref/changes.html) · [DuckDB MERGE](https://duckdb.org/docs/stable/sql/statements/merge_into)

本库复用写入执行器已经生成的命令结果来传递实际行数，并在接收 `RETURNING` 结果时执行行数检查。独立 CTE 和触发器的写入结果仍由各自的命令处理。[测试](test-report.md#plpgsql-mutation-found-20261212) · [耗时](performance-report-2026-10-30.md#plpgsql-mutation-found-cost-20261212)

## 2026-12-12 · 查询输出和函数变量的类型转换

PostgreSQL 为 `SELECT` 输出确定类型后，把仍无法推断的输出定为 `text`。PL/pgSQL 把查询结果赋给变量时，再按变量的类型转换。SQLite 把无法解析出整数前缀的文本直接转为零。DuckDB 在文本无法转换为目标类型时可以返回转换错误。[PostgreSQL 查询输出实现](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/parser/parse_target.c#L262-L290) · [PostgreSQL 函数赋值](https://www.postgresql.org/docs/18/plpgsql-statements.html) · [SQLite CAST](https://www.sqlite.org/lang_expr.html#castexpr) · [DuckDB 类型转换](https://duckdb.org/docs/stable/sql/data_types/typecasting)

本库在 PL/pgSQL 的 `SELECT` 输出边界确定文本类型，然后使用已有的变量赋值规则。普通字符串和 SQL 空值直接使用已经确定的文本类型，可以省去逐行执行的中间转换。[对照测试](test-report.md#plpgsql-literal-assignment-20261212) · [耗时](performance-report-2026-10-30.md#plpgsql-literal-assignment-cost-20261212)

## 2026-12-12 · 临时搜索路径的作用范围

PostgreSQL 将 `SET LOCAL` 绑定到事务。它在简单协议批次结束或扩展协议收到 `Sync` 时关闭隐式事务。SQLite 可以在连接上附加数据库，用数据库名前缀指定同名表。DuckDB 的 `search_path` 可以按顺序列出模式，也可写明模式所在的数据库。[PostgreSQL SET](https://www.postgresql.org/docs/18/sql-set.html) · [PostgreSQL 协议](https://www.postgresql.org/docs/18/protocol-flow.html) · [SQLite ATTACH](https://www.sqlite.org/lang_attach.html) · [DuckDB 搜索路径](https://duckdb.org/docs/current/configuration/overview#search-path)

本库沿用显式事务已有的搜索路径状态，在自动提交命令完成时也提交或撤销该状态。直到 `SET` 或 `RESET` 改动路径时，才为自动提交记录原来的值。[对照测试](test-report.md#routine-search-path-scope-20261212) · [耗时](performance-report-2026-10-30.md#routine-search-path-scope-cost-20261212)

## 2026-12-12 · 存储函数中的查询准备复用

PostgreSQL 会为 PL/pgSQL 中实际执行到的静态语句准备查询，并可在反复调用时选择通用计划或重新规划。SQLite 的 `sqlite3_prepare_v2` 和 `sqlite3_prepare_v3` 可以保留编译好的语句，以新参数反复执行，在表结构变化时重新编译。DuckDB 的预备语句可减少反复提交短查询时的解析和规划开销。[PostgreSQL 的 PL/pgSQL 语句缓存](https://www.postgresql.org/docs/18/plpgsql-implementation.html#PLPGSQL-PLAN-CACHING) · [SQLite 语句准备](https://www.sqlite.org/c3ref/prepare.html) · [DuckDB 性能指南](https://www.duckdb.org/docs/1.4/guides/performance/how_to_tune_workloads#prepared-statements)

本库把复用限定在同一条外层命令和受保护的目录版本内。匹配的读取共用已绑定的查询结构，每次更新参数并重新建立实际执行计划。非易变函数仍在执行前检查 SQL 是否只读。跨命令的计划复用、通用计划选择与按对象追踪依赖仍有差距。[测试](test-report.md#plpgsql-repeated-read-20261212) · [耗时](performance-report-2026-10-30.md#plpgsql-repeated-read-cost-20261212)

## 2026-12-11 · 重复使用已解析的函数体

PostgreSQL 在每个连接中复用已解析的 PL/pgSQL 函数体，并在首次执行内部 SQL 时准备该语句。SQLite 将触发器编译成独立的字节码子程序，每次调用分配自己的运行状态。DuckDB 的预备语句也能复用解析和规划工作。[PostgreSQL 函数缓存](https://www.postgresql.org/docs/18/plpgsql-implementation.html#PLPGSQL-PLAN-CACHING) · [SQLite 触发器子程序](https://sqlite.org/opcode.html) · [DuckDB 性能指南](https://www.duckdb.org/docs/1.4/guides/performance/how_to_tune_workloads#prepared-statements)

该版本按函数体的完整文本复用最近使用的语句结构。同一条命令持有目录锁时也可复用已读取的触发函数定义，目录变化后重新读取。每次执行都绑定当前的行值、参数和类型。[测试](test-report.md#plpgsql-body-reuse-20261211) · [耗时](performance-report-2026-10-30.md#plpgsql-body-reuse-cost-20261211)

## 2026-12-11 · 删除前的逐行规则

PostgreSQL 的行级 `BEFORE DELETE` 返回空值时保留该行并结束该行余下的触发器。返回一条记录会继续删除实际目标，删除结果只计算实际写入。SQLite 的 `RAISE(IGNORE)` 会结束当前触发器及触发它的语句的剩余工作。DuckDB 用 `DELETE WHERE` 或 `MERGE WHEN MATCHED AND ... THEN DELETE` 筛选目标，`RETURNING` 可带回实际删除的数据。[PostgreSQL 触发器](https://www.postgresql.org/docs/18/trigger-definition.html) · [PostgreSQL 删除](https://www.postgresql.org/docs/18/sql-delete.html) · [SQLite 触发器](https://www.sqlite.org/lang_createtrigger.html) · [DuckDB 合并](https://duckdb.org/docs/1.5/sql/statements/merge_into)

本库在已验证的普通表和继承目标中按实际删除发布结果。外键引用检查和级联使用实际接受的删除记录。没有逐行触发器时仍可按页批量删除。[验证](test-report.md#before-delete-trigger-result-20261211)

## 2026-12-11 · 合并在一次实际写入后才判定重复修改

PostgreSQL 在实际更新或删除后发现另一条候选仍试图修改同一目标时，会报告基数错误。写入前触发器可以放弃当次写入，尚未修改的行仍可被后续候选处理。DuckDB 的 `MERGE` 通过 `WHEN` 条件选择写入动作并可返回实际动作。SQLite 的 `RAISE(IGNORE)` 允许触发器放弃当前语句的剩余工作。[PostgreSQL MERGE](https://www.postgresql.org/docs/18/sql-merge.html) · [PostgreSQL 触发函数](https://www.postgresql.org/docs/18/plpgsql-trigger.html) · [DuckDB MERGE](https://duckdb.org/docs/1.5/sql/statements/merge_into) · [SQLite 触发器](https://www.sqlite.org/lang_createtrigger.html)

本库按实际物理记录判断是否已经写入。遇到重复匹配时处理每条来源的动作，用本次实际写入的旧值、新值和来源值生成返回结果。单一匹配仍可按表批量写入。[验证](test-report.md#merge-repeated-trigger-target-20261211)

## 2026-12-11 · 更新前修改记录，更新后计算生成列

PostgreSQL 把前一个触发器返回的行交给同一行的下一个触发器，最后再计算存储生成列。SQLite 的文档指出，写入前的触发器直接修改或删除该语句要访问的行会使后续行为不确定。DuckDB 的 `MERGE` 示例用 `WHEN` 和 `UPDATE SET` 表达筛选和取值规则。[PostgreSQL 触发顺序](https://www.postgresql.org/docs/18/trigger-definition.html) · [SQLite 触发器](https://www.sqlite.org/lang_createtrigger.html) · [DuckDB MERGE](https://duckdb.org/docs/1.5/sql/statements/merge_into)

本库让更新、合并更新和冲突转更新共享写入前结果的处理。生成列在触发器完成后计算，实际写入的记录才进入审计和返回结果。[验证](test-report.md#before-update-trigger-result-20261211)

## 2026-12-11 · 写入前的触发函数可修改或跳过一行

PostgreSQL 执行同一行的写入前触发器时，将返回的行交给下一个触发器。返回空值时跳过剩余触发器和该行写入。SQLite 的 `RAISE(IGNORE)` 可放弃当前语句的剩余工作，已经执行的变更不回滚。DuckDB 的 `MERGE` 示例用 `USING` 准备来源数据，再按 `WHEN` 条件选择动作。[PostgreSQL 触发函数](https://www.postgresql.org/docs/18/plpgsql-trigger.html) · [SQLite 触发器](https://www.sqlite.org/lang_createtrigger.html) · [DuckDB MERGE](https://duckdb.org/docs/1.5/sql/statements/merge_into)

本库通过普通表的插入路径传递改过的字段，跳过的行不会进入写入后的记录集。数据类型、生成列、约束检查和索引写入沿用普通插入规则。[测试范围](test-report.md#before-insert-trigger-result-20261211)

## 2026-12-11 · 合并按声明的动作触发审计

PostgreSQL 按 `MERGE` 声明的动作执行语句级触发器，按实际改动的行执行行级触发器。继承写入的语句级触发器属于父表，行级触发器属于改动发生的表。SQLite 的触发器按行执行，DuckDB 的 `MERGE` 可用 `RETURNING` 返回所执行的动作和受影响的行。[PostgreSQL 触发器](https://www.postgresql.org/docs/18/trigger-definition.html) · [SQLite 触发器](https://www.sqlite.org/lang_createtrigger.html) · [DuckDB MERGE](https://duckdb.org/docs/1.5/sql/statements/merge_into)

本库复用物理写入时生成的行数据，在同一语句结束时按动作发布变更记录，调用写入后的行级触发器与语句级触发器。函数调用保留各连接实际的参数和变更表。[测试范围](test-report.md#merge-trigger-events-20261211)

## 2026-12-11 · 合并可更新各级目标子表

PostgreSQL 的 `MERGE INTO` 默认匹配继承目标的后代。更新和删除保留记录实际所在表，插入使用命令指定的目标。父表的默认值及虚拟生成表达式用于读取和赋值，存储生成列按物理表写入。DuckDB 也按 `WHEN` 条件选择写入动作。SQLite 则用按唯一性冲突触发的 `INSERT ... ON CONFLICT` 实现插入和更新的组合。[PostgreSQL MERGE](https://www.postgresql.org/docs/18/sql-merge.html) · [PostgreSQL 生成列](https://www.postgresql.org/docs/18/ddl-generated-columns.html) · [DuckDB MERGE](https://duckdb.org/docs/1.5/sql/statements/merge_into) · [SQLite UPSERT](https://www.sqlite.org/lang_upsert.html)

本库在共享语句快照下展开普通继承目标，对每个物理表单独查找和锁定候选，更新及删除经原有存储路径执行。支持范围与触发器限制见兼容性契约。[支持范围](compatibility-contract.md#merge-inherited-target-scope) · [测试](test-report.md#merge-inherited-target-20261211)

## 2026-12-11 · 合并读取各级子表并按多个编号匹配

PostgreSQL 18 的 `MERGE` 先连接来源和目标，按候选行决定执行哪条 `WHEN`。命名来源的默认范围包括继承子表，`ONLY` 限于表本身。其连接规划可使用哈希连接。DuckDB 的哈希连接也能处理多项等值条件。SQLite 用嵌套循环执行连接，可按索引选择循环次序，按唯一键增改则有独立的 `UPSERT` 语句。[PostgreSQL MERGE](https://www.postgresql.org/docs/18/sql-merge.html) · [PostgreSQL 连接计划](https://www.postgresql.org/docs/18/using-explain.html) · [DuckDB 哈希连接](https://github.com/duckdb/duckdb/blob/main/src/execution/join/physical_hash_join.cpp) · [SQLite 连接](https://www.sqlite.org/optoverview.html#joins) · [SQLite UPSERT](https://www.sqlite.org/lang_upsert.html)

本库用已有的查询扫描读取普通继承来源，多列整数候选按整组键组织。超出内存预算、含额外表达式或不能核对列身份时使用原来的检查。物理更新、回滚及重查沿用已有写入路径。[验证](test-report.md#merge-inherited-source-20261211) · [性能](performance-report-2026-10-30.md#merge-inherited-source-cost-20261211)

## 2026-12-11 · 批量插入时在索引中检查新编号

PostgreSQL 的 B 树负责插入时查重，可以检查当前事务刚写入的行，并等待其他事务结束后重新查重。`COPY` 减少了批量载入的逐条语句开销。SQLite 从索引 B 树判断键是否存在，同一数据库同时只有一个写事务。DuckDB 的 ART 索引会增加载入时的维护开销，其文档建议在可行时先载入再建索引。[PostgreSQL 查重](https://www.postgresql.org/docs/18/index-unique-checks.html) · [PostgreSQL 导入](https://www.postgresql.org/docs/18/populate.html) · [SQLite 查重](https://sqlite.org/opcode.html#NoConflict) · [SQLite 写事务](https://sqlite.org/lang_transaction.html) · [DuckDB 索引](https://duckdb.org/docs/2.0/guides/performance/indexing)

本库允许同一事务里已经完成索引写入的连续插入记录通过索引查重。不同事务发生竞争或前面有更新、删除时仍查表。当前只覆盖具备完整标记的单列整数部分唯一索引，范围对照和本库前后耗时见报告。[验证](test-report.md#partial-unique-batch-inserts-20261211) · [性能](performance-report-2026-10-30.md#partial-unique-batch-inserts-cost-20261211)

## 2026-12-11 · 用索引确认新键尚未使用

PostgreSQL 将查重放进 B 树插入过程，在可能含相同键的叶页上检查，并在等待其他事务后重新查找。SQLite 用 `NoConflict` 指令从索引 B 树判断键是否存在，同一个数据库同时只允许一个写入事务。DuckDB 使用 ART 支持约束，文档列出了索引更新拆成删除和插入时的代价。[PostgreSQL B 树插入](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/access/nbtree/nbtinsert.c) · [PostgreSQL 查重规则](https://www.postgresql.org/docs/18/index-unique-checks.html) · [SQLite 指令](https://sqlite.org/opcode.html#NoConflict) · [SQLite 事务](https://sqlite.org/lang_transaction.html) · [DuckDB 索引](https://duckdb.org/docs/2.0/sql/indexes)

本库保留单键锁和原来的可见性检查。新建和重建完成后，部分唯一索引会记录它覆盖的定义。查找前后事务视图一致，且表、键列、类型和条件一致时，单列整数的空结果可以结束查重。并发写入和旧索引继续使用表扫描。[测试](test-report.md#partial-unique-integer-probe-20261211) · [耗时](performance-report-2026-10-30.md#partial-unique-integer-probe-cost-20261211)

## 2026-12-11 · 导入时按条件选择唯一索引

PostgreSQL 用冲突目标指定的键列筛选索引，再证明目标条件包含索引的要求。执行时，候选行仍按各索引自身的条件参加查重。SQLite 也支持带过滤条件的冲突目标，并允许按顺序处理多个冲突子句。DuckDB 支持按键列指定冲突目标和更新后的 `WHERE`，其文档将目标条件列为待支持功能。[PostgreSQL INSERT](https://www.postgresql.org/docs/18/sql-insert.html) · [PostgreSQL 索引选择](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/optimizer/util/plancat.c) · [SQLite UPSERT](https://www.sqlite.org/lang_upsert.html) · [DuckDB INSERT](https://duckdb.org/docs/2.0/sql/statements/insert)

本库分别绑定用于选择索引的条件和用于过滤更新的条件。执行时对符合已选索引条件的同键记录进行并发检查。受支持的单列整数命中可先从索引读出候选，并核对行值及可见性。一般表达式推导、表达式键和更广的执行路径仍待补齐。[验证](test-report.md#partial-conflict-target-20261211) · [耗时](performance-report-2026-10-30.md#partial-conflict-target-cost-20261211)

## 2026-12-11 · 只对符合条件的记录查重

PostgreSQL 和 SQLite 都允许唯一索引只约束满足条件的行。PostgreSQL 的 B 树在查到同键时核对表里的行版本，遇到未结束的插入或删除会等事务结束再检查。DuckDB 的 `CREATE UNIQUE INDEX` 在创建和写入时检查整个索引键，公开语法没有 `WHERE` 条件。[PostgreSQL 部分索引](https://www.postgresql.org/docs/18/indexes-partial.html) · [PostgreSQL 索引查重](https://www.postgresql.org/docs/18/index-unique-checks.html) · [SQLite 部分唯一索引](https://sqlite.org/partialindex.html#unique_partial_indexes) · [DuckDB 建索引语法](https://duckdb.org/docs/2.0/sql/statements/create_index)

本库按索引条件筛选待写入的行，用同键事务锁协调并发，再检查表中同键且符合条件的行。已有行也在创建和重建索引时检查。当前范围为普通表、普通键列和受支持的整数与布尔条件。表达式键及 `NULLS NOT DISTINCT` 仍待补齐。[验证](test-report.md#unique-partial-index-20261211) · [耗时](performance-report-2026-10-30.md#unique-partial-index-cost-20261211)

## 2026-12-11 · 判断部分索引是否覆盖查询

PostgreSQL 会证明查询条件为真时，索引条件也为真。它递归处理逻辑条件，并通过 B 树运算符关系检查比较的边界。SQLite 主要检查逻辑项是否匹配，以及比较条件能否保证列不为空。DuckDB 的 ART 查找面向少量匹配行，其列组范围摘要可跳过数据块。[PostgreSQL 源码](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/optimizer/util/predtest.c) · [PostgreSQL 部分索引](https://www.postgresql.org/docs/18/indexes-partial.html) · [SQLite 的两条规则](https://sqlite.org/partialindex.html#queries_using_partial_indexes) · [DuckDB 索引](https://duckdb.org/docs/2.0/guides/performance/indexing)

本库把支持的整数和布尔条件表示成允许的值范围，同时单独处理空值。只有这些范围能保证索引条件为真，才会读取部分索引。当前支持单键等值或受支持的时间范围。任意表达式的推导、只扫描部分索引全部条目以及更一般的部分索引选择仍待补齐。[测试](test-report.md#partial-btree-scan-20261211) · [性能报告](performance-report-2026-10-30.md#partial-btree-scan-cost-20261211)

## 2026-12-11 · 给固定时区的时间段建索引

PostgreSQL 18.6 可以为不可变的表达式建立索引，并在写入时维护已经算好的键。SQLite 用查询表达式和索引表达式的结构匹配来选择索引。DuckDB 的 ART 扫描要求索引是单个原始列，而它还可利用每组数据的最小值和最大值剪枝。本库把内置 `date_trunc` 的受支持写法绑定到具体列、时间单位和固定时区，并把计算出的时间保存到 B 树。[PostgreSQL 表达式索引](https://www.postgresql.org/docs/18/indexes-expressional.html) · [PostgreSQL 建索引规则](https://www.postgresql.org/docs/18/sql-createindex.html) · [SQLite 表达式索引](https://sqlite.org/expridx.html) · [DuckDB 索引](https://duckdb.org/docs/2.0/guides/performance/indexing)

两库都拒绝依赖连接时区的写法，受测的固定时区支持从索引查找。当前实现仍缺任意表达式、唯一键、并发创建及部分索引条件推导。PostgreSQL 可以在空表上建立常量单位无效的定义，直到写入时才报错。本库在建索引时校验单位和时区。[用法](MANUAL.md#date-trunc-expression-index) · [验证](test-report.md#date-trunc-expression-index-20261211) · [耗时](performance-report-2026-10-30.md#date-trunc-expression-index-cost-20261211)

## 2026-12-11 · 窗口计算可以从临时文件读取整行

PostgreSQL 18.6 的窗口节点使用可回读的临时行存储，并按 `work_mem` 决定何时写盘。SQLite 也会为一部分窗口帧暂存整个分区。DuckDB 把窗口行改放在可由缓冲区管理的数据页中。本库将已求值的排序键与整行数据分开，先让后者按会话预算暂存，回读使用原来的行号和少量缓存，不重新执行输入。[PostgreSQL WindowAgg](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/executor/nodeWindowAgg.c) · [SQLite 窗口实现](https://github.com/sqlite/sqlite/blob/master/src/window.c) · [DuckDB 窗口实现](https://duckdb.org/2025/02/14/window-flying#out-of-memory-operation)

排序键和分区位置仍保存在内存，累计结果也不由这条路径限制。因此只能声称受支持窗口节点的整行数据已有分批能力，不等同于 PostgreSQL 的完整内存治理。[测试](test-report.md#window-row-spill-20261211) · [性能报告](performance-report-2026-10-30.md#window-row-spill-cost-20261211)

## 2026-12-11 · 小计筛选后再计算排名和累计值

PostgreSQL 在分组、聚合与 `HAVING` 之后运行窗口函数。SQLite 将这些步骤放在内部子查询里，再用它的输出计算窗口。DuckDB 在物理计划中按兼容的排序条件归并窗口计算。本库把已产生的分组结果直接交给现有窗口步骤，并在能确认顺序一致时复用窗口的排序，省去最后再排序一次。[PostgreSQL 执行顺序](https://www.postgresql.org/docs/18/queries-table-expressions.html#QUERIES-WINDOW) · [SQLite 窗口实现](https://github.com/sqlite/sqlite/blob/master/src/window.c) · [DuckDB 窗口实现](https://duckdb.org/2025/02/14/window-flying)

受测查询覆盖单表、连接、派生表和重复小计。窗口仍可能把分组结果保留在内存，尚不具备 PostgreSQL 的完整资源管理或任意聚合组合。[验证](test-report.md#grouped-window-20261211) · [性能报告](performance-report-2026-10-30.md#grouped-window-cost-20261211)

## 2026-12-11 · 分组后的十进制统计与去重

PostgreSQL 18.6 分开累计小数的正数与负数，在求出最终结果前不会逐行往返转换成文本。需要去重的聚合可以先排序。SQLite 的 `decimal_sum()` 扩展也支持精确小数累计。DuckDB 的 `DECIMAL` 加法是精确的，但普通小数除法使用近似浮点数，不能直接作为此处平均值小数位数的参考。[PostgreSQL 十进制汇总](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/utils/adt/numeric.c) · [PostgreSQL 去重聚合](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/executor/nodeAgg.c) · [SQLite 十进制扩展](https://sqlite.org/floatingpoint.html#the_decimal_c_extension) · [DuckDB 小数类型](https://duckdb.org/docs/stable/sql/data_types/numeric.html#fixed-point-decimals)

本库用十进制分段累计，不必保留每条输入。分组中受支持的 `numeric` 去重先排序，再按数值比较相邻记录。原有结果精度上限、未支持的排序参数类型及通用并行聚合仍是差距。[验证](test-report.md#prepared-numeric-reductions-20261211) · [性能报告](performance-report-2026-10-30.md#prepared-numeric-reductions-cost-20261211)

## 2026-12-11 · 不保存每一行也能统计整数

PostgreSQL 18.6 的 `AVG(bigint)` 累计整数总和和计数，并在最后计算平均值。它的普通聚合可以把需要去重的输入交给排序器。SQLite 的 `avg()` 返回浮点结果，不能直接用来对照 PostgreSQL 的十进制输出。DuckDB 也把统计实现分成更新状态和产出结果，在支持时再合并各份状态。[PostgreSQL 整数平均值](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/utils/adt/numeric.c) · [PostgreSQL 去重聚合](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/executor/nodeAgg.c) · [SQLite 汇总函数](https://www.sqlite.org/lang_aggfunc.html) · [DuckDB 汇总状态](https://github.com/duckdb/duckdb/blob/main/extension/core_functions/aggregate/README.md)

本库用精确的整数累计值完成受支持的分组统计。整数去重先用小集合，放不下时，同一批的各组和各项统计共享一套外部排序。不改变查询返回类型，不等同于 PostgreSQL 的通用类型与排序支持，也未引入并行合并。[验证](test-report.md#prepared-integer-reductions-20261211) · [性能报告](performance-report-2026-10-30.md#prepared-integer-reductions-cost-20261211)

## 2026-12-11 · 内存放不下的分组分批计算

PostgreSQL 18.6 在哈希聚合达到预算后，继续更新已在内存中的组，把新组的行按哈希分批写入磁带。DuckDB 通过缓冲区统一管理可写盘的聚合分区，SQLite 的一些分组使用临时 B 树。本库在已支持的组合查询上采用前一种思路，把已经求值的输入分批写到临时文件，并给分组后的排序用现有分批归并。哈希无法分开时，每轮至少完整算出一个组。不会在回读时再次调用可能改变状态的函数。[PostgreSQL 18.6](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/executor/nodeAgg.c) · [DuckDB](https://duckdb.org/2024/03/29/external-aggregation) · [SQLite](https://www.sqlite.org/eqp.html#temporary_sorting_b_trees) · [验证](test-report.md#composed-group-spill-20261211) · [性能报告](performance-report-2026-10-30.md#composed-group-spill-cost-20261211)

## 2026-12-11 · 一条查询直接统计连接后的数据

PostgreSQL 先把表连接起来、再过滤输入，然后按每套分组规则统计。SQLite 也把没有 `FROM` 的查询当作一行零列输入，DuckDB 用分别统计再保留各份结果来说明多套分组。本库沿用已经绑定字段的连接结果，省掉先存一份临时表的步骤。重复的统计规则可共用累计值，只有明确要求保留结果时才按规则分别输出。[PostgreSQL](https://www.postgresql.org/docs/18/queries-table-expressions.html#QUERIES-GROUPING-SETS) · [SQLite](https://www.sqlite.org/lang_select.html#determination_of_input_data_from_clause_processing) · [DuckDB](https://duckdb.org/docs/current/sql/query_syntax/grouping_sets) [验证](test-report.md#composed-grouping-20261211) · [耗时](performance-report-2026-10-30.md#composed-grouping-cost-20261211)

## 2026-12-11 · `GROUP BY DISTINCT` 去掉重复统计规则

PostgreSQL 18.6 在分组展开之后保留或去掉重复定义，并在去重前检查展开上限。本库先核对原始数量，选择 `DISTINCT` 时可在组合过程中合并重复的规则。受测普通表、继承表、共同表表达式和视图与参考结果一致。该轮没有覆盖连接和无 `FROM` 的查询，后续单独核对了这些来源。[PostgreSQL 分组规则](https://www.postgresql.org/docs/18/queries-table-expressions.html#QUERIES-GROUPING-SETS) · [验证](test-report.md#distinct-grouping-sets-20261211) · [耗时](performance-report-2026-10-30.md#distinct-grouping-sets-cost-20261211)

## 2026-12-11 · 查找子表按父表定位

PostgreSQL 18.6 使用父表编号查询 `pg_inherits` 索引。本库仍使用原有关系文件，改为复用按父表整理的内容，避免小查询反复打开并解析整个文件。没有实现 PostgreSQL 的目录 MVCC、通用计划失效或并发分区解除。[PostgreSQL 18.6 查询子表](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/catalog/pg_inherits.c) · [验证](test-report.md#inheritance-adjacency-20261211) · [耗时](performance-report-2026-10-30.md#inheritance-adjacency-cost-20261211)

## 2026-12-11 · 临时子表只加入当前连接的读写

PostgreSQL 18.6 展开普通继承表时忽略其他连接的临时子表。本库在规划扫描和写入前排除这些表。现已把普通读写与显式锁表区分开，并保留本连接的多层临时子表。这不是通用继承、分区或行级策略等价。[PostgreSQL 的继承展开](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/optimizer/util/inherit.c) · [验证](test-report.md#inherited-session-visibility-20261211) · [耗时](performance-report-2026-10-30.md#inherited-session-visibility-cost-20261211)

## 2026-12-11 · 清空表和重置序列分别授权

可以只授予普通表的 `TRUNCATE` 权限。受测显式目标、继承子表和外键级联目标按 PostgreSQL 的不同规则检查。清空并重置序列仍要求执行者拥有序列。本轮未扩展 PostgreSQL 的分区级联、清空触发器或锁粒度。[验证](test-report.md#truncate-privilege-20261211) · [耗时](performance-report-2026-10-30.md#truncate-privilege-cost-20261211)

## 2026-12-11 · 授权时使用实际可用的资格

普通表的 `GRANT` 和 `REVOKE` 能按表选择一个授权角色，并对超出其资格的权限发出表级警告。以实际读写和定向撤销来核对选中的角色。尚不覆盖 PostgreSQL 隐式撤销列权限时额外发出的每列警告，角色成员选项和多个授权来源也仍有差距。[验证](test-report.md#table-grant-authority-20261211) · [耗时](performance-report-2026-10-30.md#table-grant-authority-cost-20261211)

## 2026-12-11 · 同一条命令可以更改多项表权限

受测的普通 `GRANT` 和 `REVOKE` 可以处理多种表权限、多张表、多个角色、再授权及级联撤销。仍保留本库的文件存储和数据库级元数据锁。该轮尚未补齐 PostgreSQL 的全部对象权限和同一权限的多条授予路径。表级的部分授权警告见上方后续记录。[验证范围](test-report.md#table-privilege-lists-20261211) · [耗时对照](performance-report-2026-10-30.md#table-privilege-lists-cost-20261211)

## 2026-12-11 · 写入可以和查询一样先找清单候选

更新或删除普通表时，少量同列清单等值条件可用新版索引找行。实际业务条件、要修改的版本和等锁后的复查仍由写入流程判断。与 PostgreSQL 的索引执行相似之处是先筛选再写入，但本库只在能证明当前索引覆盖了语句快照时走这条路径，也没有把它扩展到多列、联接或分区写入。[功能对照](test-report.md#record-array-mutation-20261211) · [写入耗时](performance-report-2026-10-30.md#record-array-mutation-cost-20261211)

## 2026-12-11 · 多个清单值用实际字段比较，可合并索引查找

受测 `IN` 和 `NOT IN` 的命名记录数组用相同的类型和字段比较。简单正向条件可合并同一列的多个等值查找。这仍不是 PostgreSQL 的通用多索引扫描，类型集合、复杂条件、范围与排序仍有差距。[功能对照](test-report.md#record-array-list-20261211) · [查询耗时](performance-report-2026-10-30.md#record-array-list-cost-20261211)

## 2026-12-11 · 锁定订单也按同一套清单规则查找

按字段类型而不是显示文字比较。受测 `FOR UPDATE` 和 `FOR SHARE` 在等锁后按 PostgreSQL 的规则检查新版本，无匹配或已删除则不返回。使用新版单列唯一索引可以找到候选，但需要并发视图或旧快照时仍走表扫描。未覆盖联接中锁定多表等复杂形式。[功能对照](test-report.md#record-array-lock-20261211) · [查询耗时](performance-report-2026-10-30.md#record-array-lock-cost-20261211)

## 2026-12-11 · 清单等值查询开始使用磁盘索引

用清单的实际值而非显示文字查一张订单。本库使用有限的候选范围，再检查行能否读取和完整条件。与 PostgreSQL 的数组 B 树不同，本库没有保存可直接排序的完整值。范围、排序、任意表达式、多列键及并发旧快照的索引遍历仍有缺口。[功能对照](test-report.md#record-array-point-20261211) · [查询耗时](performance-report-2026-10-30.md#record-array-point-cost-20261211)

## 2026-12-11 · 清单的磁盘索引可以按同值找候选

PostgreSQL 的 B 树支持按真实数组值顺序查找。本库对受支持的扁平清单只持久保存候选摘要。等值的不同写法可以查到同一个位置范围，但该摘要不能提供排序，并且有并发影响时仍须查表。新建或重建使用新版格式，嵌套类型及依赖索引的字段重建仍有差距。[功能对照](test-report.md#record-array-disk-keys-20261211) · [耗时](performance-report-2026-10-30.md#record-array-disk-keys-cost-20261211)

## 2026-12-11 · 清单的索引命中可以提早查重

本库现在可以用旧索引缩小写入时的候选范围，但不同的小数写法可能在索引中处于不同位置，所以查不到仍要查表。PostgreSQL 使用实际类型的比较规则定位数组 B 树键。这里缩小的是部分已存在值的写入成本，还不能替代完整的索引查找。[对照测试](test-report.md#record-array-key-probe-20261211) · [耗时](performance-report-2026-10-30.md#record-array-key-probe-cost-20261211)

## 2026-12-11 · 按字段判断清单是否重复

在两库的普通表对照中，数值相同但小数写法不同的清单在建唯一索引、插入和更新时都算重复。PostgreSQL 的 B 树可直接定位这样的键。本库的旧索引仍存文本前缀，写入需要用表中的完整数据重新比较，所以这项修复没有带来同等的索引查询性能或并发能力。[功能对照](test-report.md#stored-record-array-unique-20261211) · [耗时](performance-report-2026-10-30.md#stored-record-array-unique-cost-20261211)

## 2026-12-11 · 低内存下的清单排序

本库减少了临时文件中同一字段说明的重复次数。完整排序的共享用例和 PostgreSQL 18.6 返回相同结果。耗时报告比较的是本库两个版本执行同一条 SQL，不是两库的速度对比。[测试结果](test-report.md#typed-sort-type-sharing-20261211) · [耗时](performance-report-2026-10-30.md#typed-sort-type-sharing-cost-20261211)

## 2026-12-11 · 按真实字段比较清单

本库对照 PostgreSQL 18.6 修正了已存记录数组的普通比较、排序及更新和删除条件。两库按数值匹配 `1.0` 与 `1.00`，也保留空项、嵌套、下标和并列行。旧索引仍不能用来直接提供清单的比较顺序。[测试结果](test-report.md#stored-record-array-comparison-20261211)

## 2026-12-11 · 改记录字段时保留无关索引

在 PostgreSQL 18.6 和本库对照了普通表有无关索引时增删清单字段。两库均保留受测索引编号，查询和唯一约束仍有效。本库还检查表和索引文件未被重建。索引使用相关列作为键、附带列或判断条件时，本库仍拒绝修改。[测试结果](test-report.md#stored-record-index-dependencies-20261211)

## 2026-12-11 · 读回整张清单的二进制结果

普通表已存的命名记录数组可按实际类型读回整列。用 PostgreSQL 18.6 对照了下标、维数、空项、字段类型、嵌套记录和更改字段后旧数据的内容。两库分配的自定义类型编号可不同，对照时各用自己的编号。未把输出支持当成二进制参数输入、任意复合值或枚举数组支持。[测试结果](test-report.md#stored-record-array-binary-20261211)

## 2026-12-11 · 普通查询只读用到的值

在受测普通表上，只算某列时不必读取其他列。直接选清单的一项时，旧记录按当前字段定义读取，但不用把所有记录逐一整理。与 PostgreSQL 18.6 对照的是查询结果，计时比较的是本库改动前后的版本。对复杂来源和整列输出的成本不能从本轮推断。[测试结果](test-report.md#stored-array-projection-demand-20261211) · [查询耗时](performance-report-2026-10-30.md#stored-array-projection-demand-cost-20261211)

## 2026-12-11 · 可以修改已存清单内的记录字段

本库和 PostgreSQL 18.6 实测可在受测命名记录数组中增删字段，包括含两维下标和放在其他记录里的数组。旧项的新字段为空，删除再添加同名字段不会找回旧值。本库仍拒绝有相关额外索引、视图和域等依赖的情况。实测 PostgreSQL 甚至允许部分有普通数组索引的表修改，不能把这次进展当成完整兼容。[使用示例](MANUAL.md#change-record-array-fields) · [测试结果](test-report.md#stored-record-array-evolution-20261211) · [读取和修改耗时](performance-report-2026-10-30.md#stored-record-array-evolution-cost-20261211)

## 2026-12-11 · 优化读取单个数组元素

未更改元素字段定义的文字数组只为目标元素构造值，仍检查整份数组的格式、维数及起始下标。六维读取和空项规则已经与 PostgreSQL 18.6 对照。这一改动保留现有存储格式，不能据此判断两库整体性能差距。[测试结果](test-report.md#array-item-scan-20261211) · [查询耗时](performance-report-2026-10-30.md#array-item-scan-cost-20261211)

## 2026-12-11 · 带索引的整数数组可以换用大整数

普通表把 `integer[]` 改为 `bigint[]` 时，旧版可能因表文件和类型登记一时不一致而失败。新版与 PostgreSQL 18.6 对照通过，检查了数组边界、空项、索引、二进制结果和失败回滚。这是更改列的类型，不等同于更改数组中命名记录的字段定义。[测试结果](test-report.md#indexed-array-rewrite-20261211) · [实际耗时](performance-report-2026-10-30.md#indexed-array-rewrite-cost-20261211)

## 2026-12-11 · 可以读取已存数组中某一项的字段

旧版能把数组原样读回来，但 `(parts[1]).kept` 会报 `42804`。新版与 PostgreSQL 18.6 对照通过，检查了两个同名类型、下标和空值规则，以及查询结果中的字段类型。直接把整个数组作为二进制结果返回，并不在本轮范围内。[测试结果](test-report.md#stored-record-array-subscript-20261211) · [读取耗时](performance-report-2026-10-30.md#stored-record-array-subscript-cost-20261211)

## 2026-12-11 · 普通表里可以增删内层字段

普通表里的受测多层命名记录可以新增或删去内层字段。对照覆盖内外层分别变化，以及两个命名空间里同名类型不受彼此改动影响。当时未包括数组和域，数组另见本页最新对照。[测试](test-report.md#stored-composite-nested-20261211) · [读取耗时](performance-report-2026-10-30.md#stored-composite-nested-cost-20261211)

对受测的记录数组列和无约束的域列，PostgreSQL 允许在记录类型上加字段，并在旧行里补空。本库原先对两种变更都返回 `0A000`，现在仍不支持域的这一用法。[PostgreSQL 数组](https://www.postgresql.org/docs/18/arrays.html) · [PostgreSQL 复合类型](https://www.postgresql.org/docs/18/rowtypes.html)

## 2026-12-10 · 普通表可以删掉已存字段

对普通表直接使用的类型，两库都能删掉旧字段并保留其他值。即使同一条命令加了同名字段，旧值也不会被当成新字段的值。字段删光后，空记录和整组 `NULL` 仍有区别。域、依赖视图和索引的自动处理仍有差距。[测试范围](test-report.md#stored-composite-drop-20261210) · [读取耗时](performance-report-2026-10-30.md#stored-composite-drop-cost-20261210)

## 2026-12-10 · 旧数据可以补上空字段

两库都通过了普通表直接使用的类型追加字段测试。已存行不重写，新增字段读为 `NULL`，新的写入则要采用新的定义。PostgreSQL 在更多依赖场景下支持字段增删，本节不涵盖数组和域。[测试范围](test-report.md#stored-composite-append-20261210) · [读取耗时](performance-report-2026-10-30.md#stored-composite-append-cost-20261210)

单独在 PostgreSQL 18.6 验证过，追加后旧视图的 `.*` 仍只输出原来的列，嵌套值、数组和域里的新字段也会留空。删除仍被视图和表达式索引引用的字段时，`RESTRICT` 报 `2BP01`，`CASCADE` 则删除这些依赖对象。重新添加同名字段不会找回原值。视图、表达式索引和域的这些行为仍是后续对照目标。[PostgreSQL `ALTER TYPE`](https://www.postgresql.org/docs/18/sql-altertype.html)

## 2026-12-10 · 同一条命令可以增删和修改多个字段

对于未被依赖列使用的类型，两库都能一起处理多个字段，顺序为删除、类型修改、新增。删掉再加同名字段会分配新位置。[测试范围](test-report.md#composite-attribute-batch-20261210) · [耗时对照](performance-report-2026-10-30.md#composite-attribute-batch-cost-20261210)

## 2026-12-10 · 改字段名不会丢掉已经存入表的值

受测的改名保留原值、字段位置和类型编号。没有字段的值也能创建和保存，并与整体为空区分。真正改变字段类型时，两库都拒绝受测的直接表列及嵌套、数组和域依赖。[测试范围](test-report.md#composite-layout-ddl-20261210)

## 2026-12-10 · 可以从 SQL 文本读入一组值

两库都能把受测的一段文本按实际字段拆开并转换。比如同一组里的 `007` 可读成整数 `7`，空备注仍是空字符串，而布尔字段不接受 `maybe`。验证包括普通查询、表中写入和二进制结果，并不包括客户端直接发送复合参数、未给出布局的 `record` 或所有类型的字段输入。[测试范围](test-report.md#named-record-input-20261210)

## 2026-12-10 · 可以只修改一组值里的一个字段

在受测的普通表上，两库都支持 `UPDATE … SET 列.字段`、嵌套字段和同一列多次赋值。新值表达式读取修改前的行。未修改的字段会保留，原本为空的整组也可只填一个字段。通过视图写入、带查询来源的 `UPDATE … FROM`、数组下标组合和其他写入语句的字段赋值仍不等价。[测试范围](test-report.md#composite-field-update-20261210)

## 2026-12-10 · 普通表可以读回多字段值

受测的普通表可以写入并读回带有实际类型编号的多字段值，包括嵌套值、整数数组和带空格或反斜杠的备注。读取一个字段、展开整组值、普通排序和受测的修改返回与 PostgreSQL 18.6 对照。并不等于所有多字段类型都能入库，仍缺少任意客户端输入、复合索引、依赖表存在时的完整类型变更和内部对象引用字段。[测试范围](test-report.md#stored-composite-values-20261210) · [耗时](performance-report-2026-10-30.md#stored-composite-read-cost-20261210)

## 2026-12-10 · 按字段类型比较大小

在受测的自定义多字段值中，两库都把数字字段的 `2` 排在 `10` 前面，两个空字段相等，单个空字段排在非空之后。直接比较两组无名 `ROW` 的空值行为保持原样。任意自定义比较运算符、记录索引和所有字段类型的比较仍有差距。[测试范围](test-report.md#composite-comparison-20261210) · [耗时](performance-report-2026-10-30.md#composite-comparison-cost-20261210)

## 2026-12-10 · 用一条查询把一组值拆成多列

在受测的普通 `SELECT` 中，`(表达式).*` 与 PostgreSQL 18.6 都按声明顺序输出字段，保留实际列名和类型。直接写出的 `ROW` 不必先组装再拆开。在两库的计数例子中，展开一个返回两列的普通函数会调用它两次。[测试范围](test-report.md#composite-expansion-20261210) · [耗时](performance-report-2026-10-30.md#composite-expansion-cost-20261210)

受测的查询 `VALUES` 和 `ROW(...)` 也能先展开字段，再检查列数或转换成指定类型。两库核对了零列、空值及二进制结果。`INSERT … VALUES`、`RETURNING` 中的展开和修改单个字段仍未补齐。[测试范围](test-report.md#composite-list-expansion-20261210) · [耗时](performance-report-2026-10-30.md#composite-list-expansion-cost-20261210)

## 2026-12-10 · 可以读取一组值里的单个字段

本库与 PostgreSQL 18.6 都能用 `(表达式).字段` 读取受测的自定义类型、函数结果和嵌套字段。两库核对了字段名、类型、长度限制、空值和二进制结果。PostgreSQL 能进一步省去计算没有被读取的字段，本库用 `.字段` 访问 `ROW` 时只省去组装整行，仍会计算各项。[读取测试](test-report.md#composite-field-read-20261210) · [读取耗时](performance-report-2026-10-30.md#composite-field-cost-20261210) · [后续写入测试](test-report.md#composite-field-update-20261210)

## 2026-12-01 · 批量删除怎样避免重复取用数据

SQLite 通过页缓存取得 B 树记录，DuckDB 让执行算子一次处理一组值。这里采用的是更局部的做法。本库保留现有行锁和外键检查，锁定本次真正要删除的行后，把同一页中选中的行一次复制出来，不改变各行在结果里的内容。[SQLite 页缓存](https://www3.sqlite.org/matrix/fileio.html) · [DuckDB 执行格式](https://duckdb.org/docs/current/internals/vector) · [实际取用次数](performance-report-2026-10-30.md#delete-shared-page-reads-20261201)

## 2026-12-01 · 触发器怎样看到整批改动

PostgreSQL 18.6 按被改动的表和操作收集记录。同一条语句里的逐行和逐语句触发器可以共用这批记录。SQLite 只在逐行触发器中提供当前行的 `OLD` 和 `NEW`。DuckDB 的 `MERGE … RETURNING` 把改动直接返回给调用方，不是给触发器提供一张可查询的表。[PostgreSQL 如何收集记录](https://raw.githubusercontent.com/postgres/postgres/REL_18_6/src/backend/commands/trigger.c#L4625-L4648) · [SQLite 触发器](https://www.sqlite.org/lang_createtrigger.html#description) · [DuckDB MERGE](https://duckdb.org/docs/stable/sql/statements/merge_into.html#returning)

本库在受测的普通写入中共用一批实际改动的记录，函数读取时不必先写入一张临时表。逐语句触发器在找输入行之前运行其 `BEFORE` 动作，所有行处理完后运行其 `AFTER` 动作。受测的普通表写入也遵循 PostgreSQL 区分存储计算列和虚拟计算列的结果。当前仍未覆盖冲突转更新的一条语句同时触发两种事件，也未把大行集放到磁盘上。[PostgreSQL 执行顺序](https://raw.githubusercontent.com/postgres/postgres/REL_18_6/src/backend/executor/nodeModifyTable.c#L3739-L3798) · [删除测试](test-report.md#trigger-change-sets-20261201) · [普通写入测试](test-report.md#insert-update-trigger-change-sets-20261201)

## 2026-12-01 · 删除或改号时，怎样找到有引用的表

PostgreSQL 18.6 的外键触发器按约束编号取定义，并核对触发器关联的表。SQLite 说明了删除主表记录时如何在已知的引用表中找匹配记录，以及为什么建议给引用列建索引。DuckDB 1.4.4 从已绑定的约束直接获取另一张表，再检查常驻数据及事务中的索引。[PostgreSQL 约束读取](https://raw.githubusercontent.com/postgres/postgres/REL_18_6/src/backend/utils/adt/ri_triggers.c#L2072-L2207) · [SQLite 外键索引](https://sqlite.org/foreignkeys.html#fk_indexes) · [DuckDB 外键检查](https://raw.githubusercontent.com/duckdb/duckdb/v1.4.4/src/storage/data_table.cpp#L491-L553)

本库没有改成 PostgreSQL 的外键触发器体系。事务已锁住数据库定义时，先用已有的表定义找出可能引用目标的表，再按原顺序锁定这些表并重新读取定义。不能依赖事务内的定义时沿用完整检查。这个改动去掉的是无关表的重复定义读取，仍会遍历表名，也没有改变如何查找引用行。[功能测试](test-report.md#incoming-foreign-key-tables-20261201) · [耗时对照](performance-report-2026-10-30.md#incoming-foreign-key-tables-cost-20261201)

## 2026-12-01 · 删除一行后，何时检查触发器条件

PostgreSQL 先删除当前行，再判断它的 `AFTER DELETE` 条件，只把满足条件的动作留到语句结束时执行。SQLite 也能在逐行删除触发器中用 `OLD` 读取删除前的值，但没有 PostgreSQL 的逐语句触发器。本库现对从普通父表和子表删除的受测路径使用真实的旧值和这套条件检查顺序。不会改成等全部行删完再补查条件，也不表示所有触发器写法已经一致。[PostgreSQL 触发器规则](https://www.postgresql.org/docs/18/trigger-definition.html) · [SQLite 触发器规则](https://www.sqlite.org/lang_createtrigger.html#description) · [本库对照测试](test-report.md#inherited-delete-trigger-when-20261201)

## 2026-12-01 · 批量删除怎样记录改动

PostgreSQL 18.6 的删除日志记录包含行在页内的位置，按条件也会记录用于复制的旧键或页图像。SQLite 的日志按被改动的页记录，事务提交由带提交标记的帧确定。DuckDB 为批量删除组织行版本。本库仍使用原有页图像格式。在没有逐行删除触发器的受测普通表中，同一条语句改一页上的多行时，只写一次这一页改动后的内容，撤销仍按原来的行记录完成。[PostgreSQL 18.6 删除源码](https://raw.githubusercontent.com/postgres/postgres/REL_18_6/src/backend/access/heap/heapam.c#L2942-L2997) · [SQLite 日志格式](https://www.sqlite.org/fileformat.html#walformat) · [DuckDB 批量改动](https://duckdb.org/2024/10/30/analytics-optimized-concurrent-transactions) · [本库验证](test-report.md#heap-delete-page-batch-20261201)

## 2026-12-01 · 从总表更新或删除子表数据

PostgreSQL 的普通继承表默认包含子表，`ONLY` 限定到指定的表。SQLite 与 DuckDB 不使用这套 PostgreSQL 表继承语法。本库收集所有后代并逐表锁定，确认关系和列没有变化后才开始写入。返回行按总表的列组合，任何一张目标表发生错误都会撤销同一条命令的改动。[PostgreSQL 继承规则](https://www.postgresql.org/docs/18/ddl-inherit.html) · [实测结果](test-report.md#inherited-table-writes-20261201)

PostgreSQL 在每行改完后检查 `AFTER` 触发器的 `WHEN`，只把条件为真的事件留到语句结束时执行。本库在受测继承更新中也采用这一顺序，条件读取的是实际修改前和修改后的值。该版本的删除触发器仍有差异，后续已修正范围见上节。[两库对照](test-report.md#inherited-table-writes-20261201)

## 2026-12-01 · 只取一页时，哪些数据还需要排序

PostgreSQL 18.6 允许执行器提示排序只需前 N 行，但排序可以忽略这个提示。SQLite 针对限定行数的排序会保留 `LIMIT + OFFSET` 个候选，遇到更靠前的行就替换当前最靠后的一行。DuckDB 的最终合并可以边生成结果边输出，拿够当前页便停止。[PostgreSQL 排序提示](https://raw.githubusercontent.com/postgres/postgres/REL_18_6/src/backend/utils/sort/tuplesort.c#L773-L810) · [SQLite 行数限制](https://raw.githubusercontent.com/sqlite/sqlite/master/src/select.c#L843-L865) · [DuckDB 合并设计](https://duckdb.org/2025/09/24/sorting-again#merging)

本库在需要写临时文件时，也把行数限制用于写入各批以及中间合并。排在任意一批前 N 行之后的行，至少有 N 行排在它前面，所以不可能入选全局前 N 行。这样可以少读写临时文件，输入、并列顺序和最终结果保持不变。这个做法不代表三个数据库的磁盘排序实现相同。[测试对照](test-report.md#disk-sort-page-prefix) · [读写量和查询耗时](performance-report-2026-10-30.md#disk-sort-page-prefix-cost)

## 2026-12-01 · 结果太多时，排序怎样使用临时文件

PostgreSQL 按排序步骤使用 `work_mem`。放不下时会把数据分批排好写进临时文件，再从各批中选出下一行。SQLite 的完整排序也按内存额度生成临时批次，但它的额度来源不是 PostgreSQL 的会话参数。DuckDB 也能一批批合并并输出，分页不必等最后一次合并全部完成。[PostgreSQL 内存设置](https://www.postgresql.org/docs/18/runtime-config-resource.html#GUC-WORK-MEM) · [PostgreSQL 18.6 排序实现](https://raw.githubusercontent.com/postgres/postgres/REL_18_6/src/backend/utils/sort/tuplesort.c#L5-L50) · [SQLite 排序实现](https://raw.githubusercontent.com/sqlite/sqlite/master/src/vdbesort.c#L68-L93) · [DuckDB 排序设计](https://duckdb.org/2025/09/24/sorting-again#merging)

本库让继承分组的排序使用已有的分批合并机制。能在额度内装下的小页仍只保留需要的候选行。临时文件保存已经算好的值和各列的空值标记，不会重复计算汇总。本轮不限制汇总本身的内存，也不改变普通聚合内部的计算方式。[测试与范围](test-report.md#inherited-group-spill-dec01)

## 2026-12-01 · 分组小计怎样参与排序

PostgreSQL 把排序表达式绑定到实际引用的列，再查找能否直接复用结果里的表达式。如果没找到，它可以加一个排序专用的值而不把它返回给客户端。SQLite 同样区分列号、输出别名和一般排序表达式，不过升序默认把空值放在前面。DuckDB 和 PostgreSQL 都能用小计标记区分真正的空值和被小计省略的地区。[PostgreSQL 18.6 排序绑定](https://raw.githubusercontent.com/postgres/postgres/REL_18_6/src/backend/parser/parse_clause.c#L2017-L2075) · [SQLite 排序规则](https://www.sqlite.org/lang_select.html#the_order_by_clause) · [DuckDB 小计标记](https://duckdb.org/docs/current/sql/query_syntax/grouping_sets)

本库对受测继承分组复用已选中的小计标记，或者在需要时仅为排序产生它。分页时，排序最多保留跳过的组加上需要返回的组，但仍处理全部输入，以免漏掉应排进当前页的行。PostgreSQL 也可以用限制行数来缩小排序需要保留的结果。当前优化只限制分组后的排序，分组本身和无行数限制的排序不受这个上限约束。[PostgreSQL 18.6 限量排序](https://raw.githubusercontent.com/postgres/postgres/REL_18_6/src/backend/utils/sort/tuplesort.c#L773-L807) · [本库的测试](test-report.md#inherited-rollup-order-dec01) · [性能对照](performance-report-2026-10-30.md#inherited-rollup-page-cost)

## 2026-12-01 · 每组从哪里读取自己的门槛

PostgreSQL 先检查子查询能否从外层分组读取相应的列。单值子查询没找到记录时返回空值，找到两条或更多时返回 `21000`。对不依赖外层分组的单值子查询，PostgreSQL 可以计算一次并保存结果。SQLite 也在需要时重新运行相关子查询，不过单值形式找到多行时采用第一行。DuckDB 可以把相关子查询改写成连接与汇总，不必为每一组单独查一次。[PostgreSQL 外层分组列检查](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/parser/parse_agg.c#L1459-L1488) · [PostgreSQL 单值子查询](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/executor/nodeSubplan.c#L229-L279) · [PostgreSQL 子查询规划](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/optimizer/plan/subselect.c#L353-L405) · [SQLite 子查询](https://www.sqlite.org/lang_expr.html#correlated_subqueries) · [DuckDB 相关子查询](https://duckdb.org/2023/05/26/correlated-subqueries-in-sql)

本库在受测的普通继承分组中遵循 PostgreSQL 的列和行数检查。不依赖外层的子查询结果可以在同一条语句内使用多次，依赖地区的门槛则按组重新读取。能重新接收分组值的子查询会沿用已经准备好的读取步骤，但没有改写成一次连接。512 笔订单分成 32 组时，直接查询两轮耗时 84.76 和 74.34 毫秒，PostgreSQL 18.6 分别为 2.98 和 2.65 毫秒。带子查询的继承分组暂不能用 `EXPLAIN` 查看。[查询对照](test-report.md#inherited-having-subqueries-dec01) · [计时与复测方法](performance-report-2026-10-30.md#inherited-having-subquery-cost)

## 2026-12-01 · 查看分组统计实际返回的行数

PostgreSQL 把查询编译成一棵计划。普通 `EXPLAIN` 只显示计划，`EXPLAIN ANALYZE` 执行该计划并记录各节点实际输出的行数。DuckDB 也用实际查询来测每个执行步骤输出了几行。SQLite 的 `EXPLAIN QUERY PLAN` 给出扫描和分组要用的结构，例如分组用的临时 B 树。本库在受测继承分组中，让解释命令与普通查询使用同一套扫描、分组、排序和分页操作。[PostgreSQL 18.6 执行器](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/commands/explain.c#L455-L580) · [DuckDB 分析查询](https://duckdb.org/docs/2.0/guides/meta/explain_analyze) · [SQLite 计划说明](https://www.sqlite.org/eqp.html)

## 2026-12-01 · 汇总后的结果怎样筛选

PostgreSQL 在准备好一个分组的汇总结果后检查 `HAVING`，再返回该组。SQLite 和 DuckDB 的文档同样把这个筛选放在分组后。本库在对普通继承表执行分组时，把分组键和汇总值作为带类型的值交给筛选表达式。比如 `HAVING shop IS NULL` 可以选中真实空门店组，也能选中把门店留空的小计或总计。[PostgreSQL 18.6 执行器](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/executor/nodeAgg.c#L1305-L1317) · [SQLite 查询步骤](https://www.sqlite.org/lang_select.html#resultset) · [DuckDB HAVING](https://duckdb.org/docs/2.0/sql/query_syntax/having) · [实际对照](test-report.md#inherited-having-dec01)

## 2026-12-01 · 总表和地区表怎样一起分组统计

在 PostgreSQL 18.6 实际运行 `EXPLAIN (COSTS OFF) SELECT zone,sum(qty) FROM deliveries GROUP BY zone`，计划先扫描总表和地区表，用 `Append` 汇集记录，再用一个 `HashAggregate` 按地区求和。同一地区分别在两张表有订单，结果中仍只有一行。写 `FROM ONLY deliveries` 时只统计总表本身。[PostgreSQL 表继承](https://www.postgresql.org/docs/18/ddl-inherit.html) · [PostgreSQL 分组与筛选](https://www.postgresql.org/docs/18/queries-table-expressions.html#QUERIES-GROUP)

SQLite 的查询说明也将筛选放在分组前，并将分组键为空的记录分到同一组。DuckDB 的并行汇总实现允许多个线程分别统计，再合并相同分组的结果。对于本项目，父子表列顺序可以不同，读取记录时先匹配列名，再对整批记录分组。[SQLite 查询文档](https://www.sqlite.org/lang_select.html) · [DuckDB 并行汇总实现](https://duckdb.org/2022/03/07/aggregate-hashtable)

## 2026-12-01 · 从父表查金额时，用哪张表的公式

在 PostgreSQL 18.6 中，如果总表把金额定义为数量加 10，地区表把金额定义为数量加 20，那么地区表里数量为 2 的同一笔订单，从总表查得到 12，从地区表查得到 22。这适用于查询时计算的列（`VIRTUAL`）。如果两列都在写入时计算（`STORED`），订单写进地区表时就存下 22，两边查到的都是 22。[PostgreSQL 18 生成列](https://www.postgresql.org/docs/18/ddl-generated-columns.html)

PostgreSQL 在合并父表定义时，会记下同名列之间的公式冲突，等读完子表定义再判断。比如东西两区的金额算法不同，子表可以明确写出自己的公式。SQLite 也区分写入时计算和查询时计算，DuckDB 2.0 文档列出的实现支持查询时计算。普通父子表的公式选择以 PostgreSQL 为对照。[PostgreSQL 18.6 建表源码](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/commands/tablecmds.c#L2943-L2968) · [SQLite 生成列](https://www.sqlite.org/gencol.html) · [DuckDB 生成列](https://duckdb.org/docs/2.0/sql/statements/create_table#generated-columns)

## 2026-11-30 · 查询同步名单和等待表锁

本库已支持查询 `pg_publication_tables` 中按表选择和选择所有表的规则。测试覆盖两个连接、普通提交和撤销、保存点、重启后的预备事务和表改名。按列或按行选择、按模式发布、跨服务器订阅仍有差距。[名单实测](test-report.md#publication-membership-session-visibility) · [查询耗时](performance-report-2026-10-30.md#publication-and-lock-query-cost)

PostgreSQL 为同一张表定义八种锁模式。SQLite 让写事务轮流执行，DuckDB 在一个进程内使用多版本数据和乐观并发控制。本库的普通 SQL 表锁按 PostgreSQL 实际行为核对，已验证 64 种模式组合以及保存点和重启后的持有期限。[表锁实测](test-report.md#relation-lock-modes-and-savepoints) · [PostgreSQL](https://www.postgresql.org/docs/18/explicit-locking.html) · [SQLite](https://www.sqlite.org/isolation.html) · [DuckDB](https://duckdb.org/docs/stable/connect/concurrency)

## 2026-11-30 · 清空表时等待其他事务

清空一张或多张表时，`a861d29e` 和 PostgreSQL 18.6 都能报告锁等待超时，保留表里的数据。显式事务清空两张表遇到冲突，在本机两轮测试中本库耗时 30 和 32 毫秒，PostgreSQL 耗时 22 和 22 毫秒，等待上限均设为 20 毫秒。[操作和恢复测试](test-report.md#truncate-locked-group) · [全部计时](performance-report-2026-10-30.md#truncate-locked-group-cost) · [PostgreSQL 的表锁说明](https://www.postgresql.org/docs/18/sql-truncate.html)

## 2026-11-30 · 修改同一条同步规则

`94c48610` 和 PostgreSQL 18.6 各完成 100 轮两人同时加表的测试，每轮都保留双方的改动。预备事务重启后也能阻止同名修改。本库仍可能在提交前使用新规则，撤销预备事务后也可能保留本应撤销的成员，`REPL-08` 仍为部分支持。[并发与重启](test-report.md#publication-name-writers) · [单连接耗时](performance-report-2026-10-30.md#publication-name-lock-timing)

## 2026-11-30 · 同一张表上的并发回滚

一名用户回滚、另一名用户提交时，本库 `bceebddf` 在同一张表的不同行上连续通过 400 轮验证，133 次重启后数据和唯一索引查询结果均正确。两轮同时提交与回滚的耗时分别为 30.963 和 29.345 毫秒，PostgreSQL 18.6 为 0.356 和 0.477 毫秒。显式表锁模式和同步规则修改期间的表锁仍有差距。[并发验证](test-report.md#concurrent-rollback-repair) · [性能对照](performance-report-2026-10-30.md#concurrent-rollback-timing) · [表锁对照](test-report.md#publication-member-lock-baseline)

普通查询返回后，只要事务还开着，PostgreSQL 18.6 就会阻止另一个连接取得能独占该表的锁。本库 `bceebddf` 此时允许独占。对查询、插入、更新、删除和锁定行的查询，共比较 120 次请求，其中 60 次本库没有识别锁模式，18 次本库过早允许了请求。[复现步骤与分项结果](test-report.md#ordinary-table-lock-lifetime)

## 2026-11-30 · 指定发布规则中的表

PostgreSQL 将表的对象编号写入发布规则目录。旧版 `1498718b` 先按目录中的模式和搜索路径解析表，再把存储表名写入规则文件。当前版本也记录表的对象编号。测试覆盖同名表、改名和重新使用旧表名。发布规则的事务可见性仍待修复。[PostgreSQL 发布成员目录](https://www.postgresql.org/docs/18/catalog-pg-publication-rel.html) · [两库对照](test-report.md#publication-qualified-membership)

用完整模式名一次指定 32 张表，本库 `1498718b` 两轮分别耗时 4.878 和 5.316 毫秒，PostgreSQL 18.6 耗时 0.903 和 1.292 毫秒。两边都在每次计时后核对实际成员。另在一笔等待最终确认的事务中切换同步表，PostgreSQL 在最终提交前对其他连接的写入继续使用旧规则，本库仍会提前采用新规则。[设置规则的性能对照](performance-report-2026-10-30.md#publication-storage-lookup-cost) · [预备事务的复制结果](test-report.md#publication-transaction-rollback-baseline)

## 2026-11-30 · 结束后的事务编号可以复用

PostgreSQL 从有效预备事务中按编号查找，已经移除的编号返回 `42704`。本库另外处理磁盘上遗留的状态文件，用事务状态和日志确认第一次决定，随后允许重用编号。已核对提交、撤销、重试和并发争用。[PostgreSQL 预备事务编号](https://www.postgresql.org/docs/18/sql-prepare-transaction.html) · [18.6 源码](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/access/transam/twophase.c) · [本库验证](test-report.md#prepared-terminal-name-reuse)

## 2026-11-30 · 用索引定位重复编号

PostgreSQL 的唯一索引会核对表中的记录版本，遇到正在写入的事务时会等待并复查。SQLite 的普通索引可先找到行号，再按行号读取表中数据。DuckDB 用 ART 索引支持唯一约束和少量记录的精确查找。本库受测的整数编号导入借助索引定位候选，并且仍按事务可见性和实际列值确认冲突。三种实现各有不同的存储和并发规则。[PostgreSQL 唯一性检查](https://www.postgresql.org/docs/18/index-unique-checks.html) · [SQLite 索引查找](https://www.sqlite.org/queryplanner.html#lookup_by_index) · [DuckDB 索引](https://duckdb.org/docs/2.0/sql/indexes) · [本库结果](test-report.md#secondary-index-conflict-hit)

## 2026-11-30 · 写入时怎样判断要同步哪些改动

PostgreSQL 18.6 把一张表是否发布各类操作及规则是否有效保存在关系缓存。发布选项改变后会使有关记录失效。SQLite 用数据库头中的模式版本号判断已准备的语句是否需要重新编译。DuckDB 的表目录条目按模式保存列和约束。本库目前逐份核对文件，读取内容时可以直接比较表名和操作。用发布规则变更通知复用结果仍待设计。[PostgreSQL 关系缓存](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/utils/cache/relcache.c) · [PostgreSQL 规则变更](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/commands/publicationcmds.c) · [SQLite 模式版本号](https://www.sqlite.org/fileformat2.html#schema_cookie) · [DuckDB 表目录](https://github.com/duckdb/duckdb/blob/v1.4.4/src/catalog/catalog_entry/table_catalog_entry.cpp) · [本库测试](test-report.md#publication-rule-read)

## 2026-11-30 · 回滚时怎样保存恢复信息

PostgreSQL 18.6 在事务结束时记录撤销状态，并在后续维护中处理过期行版本。数据页写盘受日志持久化顺序保护。SQLite 的 WAL 读者按最后一条可用的提交记录确定当前可见内容。DuckDB 1.4.4 反向处理撤销缓冲区里的记录。本库的普通表撤销会恢复物理行位置，跨页改动可以一次同步两处恢复日志。[PostgreSQL 撤销流程](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/access/transam/xact.c) · [日志写入规则](https://www.postgresql.org/docs/18/wal-intro.html) · [SQLite WAL](https://www.sqlite.org/wal.html) · [DuckDB 撤销缓冲区](https://github.com/duckdb/duckdb/blob/v1.4.4/src/transaction/undo_buffer.cpp) · [本库验证](test-report.md#paired-undo-wal-validation)

## 2026-11-29 · 按事务寻找准备记录

PostgreSQL 18.6 在共享事务表保存预备事务的准备日志位置，跨检查点时才把状态写进 `pg_twophase`。SQLite 的日志索引让读事务按各自的日志结束位置定位页。DuckDB 1.4.4 的恢复沿日志顺序处理，在找到已经持久化的检查点时可以跳过重放。本库沿当前日志已有的反向位置加快单笔预备事务的状态查找。[PostgreSQL 两阶段事务](https://www.postgresql.org/docs/18/two-phase.html) · [SQLite 日志索引](https://sqlite.org/wal.html#concurrency) · [DuckDB 日志重放](https://github.com/duckdb/duckdb/blob/v1.4.4/src/storage/wal_replay.cpp) · [本库验证](test-report.md#prepared-wal-tail-validation)

## 2026-11-29 · 并发改号时何时可以使用旧主键

PostgreSQL 18.6 的唯一索引可保留多个行版本。遇到同一个键时，检查会进入表文件，等待插入、更新或删除该版本的事务结束，再判断同一个键能否继续使用。SQLite 让写事务轮流执行。DuckDB 1.4 在进程内允许多个写入线程，并在同时修改同一行时报告冲突。本库在已验证的普通表路径上用逻辑编号锁保护正在改动的主键，恢复预备事务时还原编号保护。[PostgreSQL 唯一索引](https://www.postgresql.org/docs/18/index-unique-checks.html) · [SQLite 隔离](https://www.sqlite.org/isolation.html) · [DuckDB 1.4 并发](https://duckdb.org/docs/1.4/connect/concurrency) · [本库双连接对照](test-report.md#primary-key-concurrent-writes)

<a id="upsert-row-policy-order"></a>
## 2026-11-29 · 导入遇到已有记录时怎样检查权限

PostgreSQL 18.6 先对拟插入记录应用 `INSERT` 和 `SELECT` 规则。冲突行满足 `DO UPDATE` 的 `WHERE` 时，再检查旧记录的 `UPDATE USING` 和 `SELECT` 规则，最后对写入的更新结果检查 `UPDATE WITH CHECK` 和 `SELECT`。这些检查仍适用于没有 `RETURNING` 的语句。旧记录的权限检查失败时，整条语句报错。本库行级权限补全按用户要求暂缓。[PostgreSQL 18.6 规则重写](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/rewrite/rowsecurity.c) · [PostgreSQL 18.6 写入执行器](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/executor/nodeModifyTable.c) · [本库对照](test-report.md#upsert-row-policies-baseline)

<a id="repeat-upsert-on-one-row"></a>
## 2026-11-29 · 一批导入两次遇到同一张工单

PostgreSQL 18.6 把每个输入与当前冲突行对应。如果一条插入语句要再次影响已经写过的行，就返回 `21000`。SQLite 按输入行分别处理冲突，用 3.51.1 重跑同一个用例时，两次更新都执行，数量最终为 9。DuckDB 1.4 也提供 `ON CONFLICT DO UPDATE`。本库的兼容性对照以 PostgreSQL 的规则为准。[PostgreSQL 18.6 实现](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/executor/nodeModifyTable.c) · [SQLite 冲突处理](https://www.sqlite.org/lang_upsert.html) · [DuckDB 写入语句](https://duckdb.org/docs/1.4/sql/statements/insert) · [对照用例](test-report.md#upsert-repeated-update-baseline) · [本库四类目标回归](test-report.md#reject-duplicate-updates-one-statement)

## 2026-11-29 · 批量撤销时怎样写盘

PostgreSQL 先把恢复所需的日志写入持久存储，让数据页可以稍后写回。SQLite 的 WAL 模式在检查点先同步日志，再写并同步主文件。DuckDB 1.4.4 通过事务本地存储和撤销缓冲区执行回滚。本库完整回滚普通表时合并数据文件同步，仍在页改动进入缓冲区前同步日志。[PostgreSQL 日志](https://www.postgresql.org/docs/18/wal-intro.html) · [SQLite WAL](https://www.sqlite.org/wal.html) · [DuckDB 回滚](https://github.com/duckdb/duckdb/blob/v1.4.4/src/transaction/duck_transaction.cpp) · [本库验证](test-report.md#rollback-batched-table-sync)

## 2026-11-29 · 提交和回滚竞争同一个事务编号

PostgreSQL 18.6 在共享事务表里把一个编号标记为正在处理。本库使用数据目录内同一文件的字节范围锁，使同一个编号的预备和最终决定互斥，也让普通存储调用遵守同一规则。[PostgreSQL 18.6 实现](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/access/transam/twophase.c) · [本库验证](test-report.md#prepared-name-decisions)

## 2026-11-29 · 直接比较已经存储的整数

PostgreSQL 18.6 的 B 树直接比较 `bigint` 值。SQLite 3.51.0 对满足行布局条件的整数键走专门的比较函数。DuckDB 1.4 通过 ART 索引检查唯一性。本库在受测的单列有符号整数唯一约束上直接比较页中的数值。[PostgreSQL 比较函数](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/access/nbtree/nbtcompare.c) · [SQLite 比较函数](https://github.com/sqlite/sqlite/blob/version-3.51.0/src/vdbeaux.c) · [DuckDB 索引](https://duckdb.org/docs/1.4/sql/indexes) · [本库测试](test-report.md#signed-integer-unique-tests)

## 2026-11-29 · 完成预备事务后唤醒正在写入的连接

PostgreSQL 18.6 记录最终决定、发布事务状态，再释放该预备事务持有的锁。本库的普通非分区表在受测的立即唯一键上支持等待时结束预备事务，并保留其他连接已经写入的记录。跨进程的存储缓存交接与专用索引仍需单独测试。[PostgreSQL 18.6 实现](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/access/transam/twophase.c) · [本库验证](test-report.md#prepared-waiting-writers-tests)

## 2026-11-29 · 导入时跳过正在写入的重复编号

PostgreSQL 18.6 在读已提交下会等待竞争编号的事务，再决定是否插入。可重复读和可串行化还会检查冲突行是否在原来的快照里。SQLite 按每条记录处理 `ON CONFLICT`，并让写事务轮流执行。DuckDB 1.4 用乐观并发控制处理同时修改同一行的写入。[PostgreSQL 隔离规则](https://www.postgresql.org/docs/18/transaction-iso.html) · [SQLite 冲突处理](https://www.sqlite.org/lang_upsert.html) · [SQLite 并发写入](https://www.sqlite.org/isolation.html) · [DuckDB 并发](https://duckdb.org/docs/1.4/connect/concurrency)

本库的受测修改把指定目标列的 `DO NOTHING` 判定放在唯一性检查里，并读取冲突编号的实际事务状态。原来的命令快照继续供语句里的其他查询使用。等到新记录后执行 `DO UPDATE` 仍有差距。重启后等待预备事务的普通插入已有后续修复。[协议、权限与恢复测试](test-report.md#targeted-conflict-ignore-tests) · [性能对照](performance-report-2026-10-30.md#targeted-conflict-ignore-cost)

## 2026-11-29 · 并发写入时怎样核对编号

PostgreSQL 18.6 在插入唯一索引时等待冲突事务，再检查对应记录。SQLite 同一时间只允许一笔写事务。DuckDB 1.4 在单进程内支持多个写入线程，同一行的并发修改由乐观并发控制处理。[PostgreSQL 唯一性检查](https://www.postgresql.org/docs/18/index-unique-checks.html) · [SQLite 隔离](https://www.sqlite.org/isolation.html) · [DuckDB 并发](https://www.duckdb.org/docs/1.4/connect/concurrency)

本库让竞争同一个普通唯一编号的 INSERT 和 UPDATE 使用同一把事务锁。取得锁后，再检查刚提交的记录和本事务已经完成的改动。存在旧记录正被删除的情况时，先结束扫描，等旧记录的事务结束，再重新检查。[双连接和恢复测试](test-report.md#immediate-unique-concurrency-tests) · [性能对照](performance-report-2026-10-30.md#immediate-unique-concurrency-cost)

## 2026-11-29 · 普通唯一编号怎么检查

PostgreSQL 18.6 在 B 树写入时找到同值项，并检查对应记录的事务状态。SQLite 大多数唯一约束也用唯一索引。DuckDB 1.4 为唯一约束建 ART 索引，更新索引列时按批删除并插入，文档列出了跨批次的编号移动可能触发冲突的场景。[PostgreSQL 唯一性检查](https://www.postgresql.org/docs/18/index-unique-checks.html) · [SQLite 建表和约束](https://www.sqlite.org/lang_createtable.html#uniqueconst) · [DuckDB 索引和更新](https://duckdb.org/docs/1.4/sql/indexes#constraint-checking-in-update-statements)

本库这轮优化普通表的唯一键扫描。在同一数据页内复用已结束事务的状态，单列有符号整数直接用存储值比较。普通唯一约束对两笔事务写入同一新编号时的保护仍有差距。[正确性和恢复测试](test-report.md#unique-page-status-tests) · [性能对照](performance-report-2026-10-30.md#unique-page-status-cost)

## 2026-11-29 · 写入旧编号时等待哪笔事务

PostgreSQL 18.6 检查唯一索引时会检查冲突记录的写入或删除事务。在实际检查需要等待时，先释放索引页锁，等原事务结束后再判断。SQLite 同一时刻只允许一个写入事务，实测 3.51.1 的 WAL 模式中，另一连接尝试写入相同或不同的编号均返回 `SQLITE_BUSY`。DuckDB 在同一进程允许多写入线程，修改同一行发生冲突时可直接给出错误。[PostgreSQL 唯一性检查](https://www.postgresql.org/docs/18/index-unique-checks.html) · [PostgreSQL 18.6 实现](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/access/nbtree/nbtinsert.c) · [SQLite 隔离](https://www.sqlite.org/isolation.html) · [DuckDB 并发](https://www.duckdb.org/docs/1.4/connect/concurrency)

本库复用旧记录的行锁。只在相关编号的旧版本正被删除或替换时等待，然后用新视图重查。未提交的新插入行在可延迟模式下触发的等待仍有差距。[双连接和恢复测试](test-report.md#unique-reuse-concurrent) · [性能对照](performance-report-2026-10-30.md#unique-reuse-concurrent-cost)

## 2026-11-29 · 唯一编号什么时候检查

PostgreSQL 18.6 写入可延迟的唯一索引时标记潜在重复，语句结束、提交或切换约束模式时复查。SQLite 3.51.1 的两行普通唯一编号交换触发唯一冲突，语句回滚。DuckDB 的文档列出分块重写索引列时可能过早遇到重复编号的情况。[PostgreSQL 检查时机](https://www.postgresql.org/docs/18/sql-set-constraints.html) · [PostgreSQL 复查实现](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/commands/constraint.c#L23) · [SQLite 冲突处理](https://www.sqlite.org/lang_conflict.html) · [DuckDB 分块更新](https://duckdb.org/docs/lts/sql/indexes#constraint-checking-in-update-statements)

本库会在对应的语句或事务结束时，根据记录的最终版本成组核对单列和多列唯一约束。普通唯一编号仍逐行检查，读取扫到的记录时直接利用该行的空值标记。[协议、并发和恢复测试](test-report.md#deferrable-unique-statements) · [性能对照](performance-report-2026-10-30.md#deferrable-unique-cost)

## 2026-11-29 · 核对同一次修改涉及的多个旧编号

PostgreSQL 18.6 在事务结束前执行排队的检查。`NO ACTION` 先查旧键是否有新的父记录继续提供，再查子表是否仍引用旧键。SQLite 在父行变化时匹配子行并调整待处理的违约计数。DuckDB 为外键建立 ART 索引，供写入时检查。[PostgreSQL 排队检查](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/commands/trigger.c#L4945) · [PostgreSQL 外键查询](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/utils/adt/ri_triggers.c#L687) · [SQLite 外键实现](https://github.com/sqlite/sqlite/blob/master/src/fkey.c#L627) · [DuckDB 索引](https://duckdb.org/docs/current/guides/performance/indexing)

本库用一次最新的可见性检查处理同一普通外键上连续排队的旧键。对需要扫描的常见唯一键，父表、子表各扫一次。判断范围只包括本次修改的旧键，保留 `NOT VALID` 外键早期数据的行为。[回归测试](test-report.md#deferred-parent-batch-tests) · [耗时对照](performance-report-2026-10-30.md#deferred-parent-batch-cost)

## 2026-11-29 · 从索引找到外键引用的记录

PostgreSQL 保存外键查询的执行计划，让规划器为键值查询选择访问方式。SQLite 在写入时查索引并增减待处理的违约计数，也建议为引用列建索引以减少反向扫描。DuckDB 用 ART 索引维护主键、唯一和外键约束。[PostgreSQL 实现](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/utils/adt/ri_triggers.c#L2304) · [SQLite 实现](https://github.com/sqlite/sqlite/blob/master/src/fkey.c#L290) · [SQLite 外键索引](https://www.sqlite.org/foreignkeys.html#fk_indexes) · [DuckDB 索引](https://duckdb.org/docs/current/guides/performance/indexing)

本库延迟检查时借助已有的单列唯一索引定位记录，并核对当前事务能看到的完整行。缺失、过时或不合适的索引条目时仍扫描表。批量移动被引用键还要逐个核对已消失的键，扫描成本仍随规模增长。[测试报告](test-report.md#deferred-key-index-checks) · [各场景耗时](performance-report-2026-10-30.md#deferred-key-index-cost)

## 2026-11-29 · 外键什么时候检查，两个写入什么时候互相等待

PostgreSQL 把处于延迟模式的 `NO ACTION` 加入事务检查，并对查到的键行申请 `FOR KEY SHARE`。SQLite 支持在提交时检查外键，写事务由数据库串行处理。DuckDB 使用 ART 索引维护主键，文档列出部分更新因过早检查外键而报错的情况。[PostgreSQL 实现](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/utils/adt/ri_triggers.c#L344) · [SQLite 外键](https://www.sqlite.org/foreignkeys.html#fk_deferred) · [SQLite 写事务](https://www.sqlite.org/isolation.html) · [DuckDB 索引](https://duckdb.org/docs/current/sql/indexes#over-eager-constraint-checking-in-foreign-keys)

本库把被更新或删除的旧键加入事务检查。对于受测的整数、数值和复合键，不同编号的写入可以继续，同一编号仍会受约束保护。一个被引用表共用一个锁文件。比较规则复杂时，本库仍可能扩大等待范围。批量修改引用时，重复核对键也是与 PostgreSQL 的性能差距之一。[测试和恢复](test-report.md#deferred-parent-keys) · [计时](performance-report-2026-10-30.md#deferred-parent-keys-cost)

## 2026-11-29 · 重算旧数据后怎样检查外键

PostgreSQL 18.6 重算存储公式时重新建立受影响的约束，表重写时会核对已验证的外键。SQLite 的复杂改表流程也把检查外键放在迁移数据之后。本库采用相同的检查时机，重算完成后才核对新旧表之间的引用，因此自引用能看到同表里全部重算后的行。[PostgreSQL 更换公式源码](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/commands/tablecmds.c#L8175) · [PostgreSQL 外键检查源码](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/commands/tablecmds.c#L14797) · [SQLite 改表手册](https://www.sqlite.org/lang_altertable.html#otheralter)

本轮最早的五种对照中，旧版都返回 `0A000`。新版与 PostgreSQL 一样完成三种合法修改，并以 `23503` 拒绝另外两种。两者都保留标为 `NOT VALID` 的外键状态，也都在修改未提交时挡住冲突写入。96 行时，本库重算被引用的唯一列约需 92–93 毫秒，PostgreSQL 约需 2.7–2.9 毫秒。[结果和剩余差异](test-report.md#foreign-key-generation-expression) · [计时条件](performance-report-2026-10-30.md#foreign-key-generation-expression-cost)

## 2026-11-29 · 重算旧数据时怎样换表和维护索引

PostgreSQL 将转换和核查后的行写进新的存储文件，交换新旧文件，再重建索引。SQLite 对复杂改表提供在事务中建新表、迁移记录并重建索引的步骤。DuckDB 为现有表加带默认值的列时，对已有行组和事务本地数据分别应用默认表达式。[PostgreSQL 源码](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/commands/tablecmds.c#L5654) · [SQLite 改表手册](https://www.sqlite.org/lang_altertable.html#otheralter) · [DuckDB 存储源码](https://github.com/duckdb/duckdb/blob/main/src/storage/data_table.cpp)

本库当前在存储公式重算前保存事务回滚备份。此次改动减少了已复制文件的读取量，实测重算耗时有升有降。按关系切换新旧存储及批量写入仍是缩小差距的方向。

同轮测得的外键差异已由后续版本补齐普通表路径。[磁盘和内存耗时](performance-report-2026-10-30.md#transaction-backup-nested-file-cost) · [后续外键对照](test-report.md#foreign-key-generation-expression)

## 2026-11-29 · 修改列定义时需要记录的数据

PostgreSQL 更改默认值时替换系统目录记录，改存储公式时才安排重写表数据。SQLite 的回滚日志保存要修改的页在修改前的内容。DuckDB 把事务内记录的改动写入 WAL。这三种实现说明改少量定义可以只记录相关改动。[PostgreSQL 源码](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/commands/tablecmds.c#L8104) · [SQLite 回滚日志](https://www.sqlite.org/atomiccommit.html) · [DuckDB 事务源码](https://github.com/duckdb/duckdb/blob/main/src/transaction/duck_transaction.cpp)

本库单独执行受测列定义修改时改用较小的恢复记录。服务器重启会根据提交记录决定恢复旧定义还是保留新定义。受测的四种修改更接近 PostgreSQL，但耗时仍有差距。[两轮耗时](performance-report-2026-10-30.md#column-definition-autocommit-cost) · [恢复检查](test-report.md#column-definition-autocommit-tests)

## 2026-11-29 · 改写已有表的计算公式

PostgreSQL 18.6 改存储列的公式时重算已有值、维护索引并清除该列的统计数据。更换虚拟公式只改变以后读取时用的定义，如有非空约束则核查现有记录。取消存储公式会保留结果并把列变为普通列。[PostgreSQL ALTER TABLE](https://www.postgresql.org/docs/18/sql-altertable.html) · [PostgreSQL 18.6 源码](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/commands/tablecmds.c#L8104)

SQLite 对未直接支持的表结构修改提供了新建表再迁移数据的流程。DuckDB 的 ALTER TABLE 文档列出了修改默认值、类型和非空约束等操作，未列出更换生成公式的语法。[SQLite 改表说明](https://www.sqlite.org/lang_altertable.html#otheralter) · [DuckDB 改表说明](https://duckdb.org/docs/stable/sql/statements/alter_table)

本库将虚拟列改公式和存储列取消公式处理为定义修改。改存储公式时重建受影响的表数据和索引，并用事务备份统一保护数据和公式。文件检查确认，前两种操作保留了原数据文件。[订单折扣示例](MANUAL.md#replace-order-formula) · [行为与限制](test-report.md#replace-generation-expression) · [成本对照](performance-report-2026-10-30.md#replace-generation-expression-cost)

## 2026-11-29 · 建表时检查计算公式的列名

PostgreSQL 在处理表定义时解析公式、核对结果类型并检查引用。它禁止引用生成列，包括列自身。SQLite 允许引用其他生成列，只要引用没有绕回自身。DuckDB 支持虚拟生成列，也能推导省略的类型。[PostgreSQL 生成列](https://www.postgresql.org/docs/18/ddl-generated-columns.html) · [PostgreSQL 18.6 源码](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/catalog/heap.c) · [SQLite 生成列](https://www.sqlite.org/gencol.html) · [DuckDB 建表](https://duckdb.org/docs/stable/sql/statements/create_table#generated-columns)

本库在建表和加列时核对公式涉及的表、列及类型，并拒绝受测的子查询、汇总、窗口、返回多行的函数及随机数函数。新定义中引用本表的列会跟随表结构复制。完整的函数和类型规则仍待补齐。[对照结果](test-report.md#generated-formula-checks) · [开销](performance-report-2026-10-30.md#generated-formula-cost)

## 2026-11-29 · 一列的值何时按公式计算

PostgreSQL 18 在读取虚拟生成列时计算结果，显式写 `STORED` 则在写入时计算并保存。省略这两个关键字时，PostgreSQL 和 SQLite 都默认按读取时计算。DuckDB 也支持读取时计算的列。PostgreSQL 在建表时还会检查虚拟列的结果类型及公式中用到的类型和函数。[PostgreSQL 生成列](https://www.postgresql.org/docs/18/ddl-generated-columns.html) · [PostgreSQL 18.6 类型与表达式检查](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/catalog/heap.c) · [SQLite 生成列](https://www.sqlite.org/gencol.html) · [DuckDB 建表说明](https://duckdb.org/docs/stable/sql/statements/create_table#generated-columns)

本库现在用同一规则处理建表和加列。已有表继续使用原定义。对于新建的虚拟列，直接声明受测的自定义域、枚举或复合类型会报错。公式内部的自定义类型和列引用仍有差异。[手册示例](MANUAL.md#generated-minutes) · [逐项对照](test-report.md#generated-kind) · [读写耗时](performance-report-2026-10-30.md#generated-kind-cost)

## 2026-11-29 · 汇总时按多列排序和按整数范围筛选

PostgreSQL 允许在汇总函数里按多列排序，每列分别指定方向和空值位置。PostgreSQL 的执行器会在逐行读取之前把表达式整理为执行指令。SQLite 的虚拟机用比较指令读取寄存器中的值，DuckDB 的比较表达式执行器按数据类型筛选行。[PostgreSQL 汇总函数语法](https://www.postgresql.org/docs/18/sql-expressions.html#SYNTAX-AGGREGATES) · [PostgreSQL 执行器](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/executor/execExpr.c) · [SQLite 指令](https://sqlite.org/opcode.html) · [DuckDB 比较执行器](https://github.com/duckdb/duckdb/blob/main/src/execution/expression_executor/execute_comparison.cpp)

本库在查询开始时识别只涉及一个普通有符号整数列的范围条件。符合条件的写法可以直接比较整数和空值。对自动换算列，每条记录仍读取自己的值。收集数组和拼接字符串时，每个排序条件单独解析。[实际 SQL](MANUAL.md#department-shifts) · [结果与权限限制](test-report.md#shift-order-range) · [同机计时](performance-report-2026-10-30.md#shift-order-range-cost)

## 2026-11-29 · 汇总前按工时筛选

PostgreSQL 18.6 在执行汇总函数时先判断筛选条件，通过后才计算参数和排序表达式。SQLite 3.51.1 的同类查询返回两个部门各一条，其执行指令先比较条件，再将记录计入汇总。DuckDB 的汇总执行器也为带条件的输入准备筛选数据。[PostgreSQL 执行代码](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/executor/execExpr.c) · [SQLite 汇总函数](https://www.sqlite.org/lang_aggfunc.html) · [DuckDB 执行代码](https://github.com/duckdb/duckdb/blob/main/src/execution/operator/aggregate/physical_ungrouped_aggregate.cpp)

本库按真实查询里的表和别名绑定筛选条件，保留每行的空值和计算列定义。能够确定所需列时，可跳过工时报表未使用的长备注。筛选条件也遵循布尔判断的三种输入情况。例如，`IS NOT FALSE` 会接受真值和空值。[PostgreSQL 布尔判断](https://www.postgresql.org/docs/18/functions-comparison.html#FUNCTIONS-COMPARISON-PRED-TABLE) · [示例](MANUAL.md#department-filter) · [测试与限制](test-report.md#group-filter-values) · [同机计时](performance-report-2026-10-30.md#group-filter-cost)

## 2026-11-29 · 汇总时读取需要的列

PostgreSQL 的虚拟生成列在读取时计算。它的哈希汇总代码会收集分组和输出需要的列。SQLite 3.51.1 运行手册中的工时查询，也得到 A 部门 120 分钟、B 部门 0 分钟，C 部门为空。其查询指令读取了表里的部门和小时数。DuckDB 同样支持在读取时计算虚拟列，并在优化器里删除未引用的列。[PostgreSQL 生成列](https://www.postgresql.org/docs/18/ddl-generated-columns.html) · [PostgreSQL 18.6 汇总执行器](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/executor/nodeAgg.c) · [SQLite 生成列](https://www.sqlite.org/gencol.html) · [DuckDB 生成列](https://duckdb.org/docs/stable/sql/statements/create_table.html) · [DuckDB 未引用列的处理](https://github.com/duckdb/duckdb/blob/main/src/optimizer/remove_unused_columns.cpp)

本库在直接扫描普通表、按存储列分组并汇总普通列时，可以跳过其余字段。分组或汇总用到虚拟列时，可以根据该行的基础字段计算所需的值。复杂过滤、生成列分区、带引号的汇总参数仍有已确认的差异。[手册](MANUAL.md#department-minutes) · [对照结果](test-report.md#grouped-input-read) · [计时](performance-report-2026-10-30.md#grouped-input-read-cost)

## 2026-11-29 · 按保存的列或按加法结果分组

PostgreSQL 18.6 先尝试把 `GROUP BY` 中的名字解释为输入列，再查找输出别名。带双引号的 `"a+b"` 是一个列名，去掉引号的 `a+b` 是加法。SQLite 3.51.1 实测也会将这两种写法分成不同的组。DuckDB 的文档同样以分组表达式决定哪些行合在一起。[PostgreSQL 查询规则](https://www.postgresql.org/docs/18/sql-select.html#SQL-GROUPBY) · [PostgreSQL 18.6 对分组名字的处理](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/parser/parse_clause.c) · [SQLite 分组](https://sqlite.org/lang_select.html) · [DuckDB 分组](https://duckdb.org/docs/current/sql/query_syntax/groupby)

本库现在能在同一份结果里分别列出记录中的值和加法算出的值。重复出现的输入列、同一个名字指向不同输出、有引号的列与普通列同时存在，都做了对照。汇总函数内部的加法仍需另行处理，尤其是在表中恰好有列名与该加法同名时。[使用示例](MANUAL.md#shift-hour-groups) · [测试范围](test-report.md#grouped-column-identities) · [两轮计时](performance-report-2026-10-30.md#grouped-column-cost)

## 2026-11-29 · 分组汇总时，排序表达式什么时候执行

PostgreSQL 18.6 的执行器先检查每个汇总函数的过滤条件，再计算输入和排序表达式，随后才判断空值是否跳过。在本机 SQLite 3.51.1 上，用一个记录调用次数的函数作为排序键，过滤后留下的普通值和 NULL 各调用一次。DuckDB 的文档说明，对顺序不敏感的汇总函数可以忽略排序子句。[PostgreSQL 18.6 执行器](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/executor/execExpr.c) · [PostgreSQL 汇总表达式](https://www.postgresql.org/docs/18/sql-expressions.html#SYNTAX-AGGREGATES) · [SQLite 汇总函数](https://sqlite.org/lang_aggfunc.html) · [DuckDB 汇总函数](https://duckdb.org/docs/stable/sql/functions/aggregates.html#order-by-clause-in-aggregate-functions)

本库在按部门汇总整数标记时会执行所需的排序表达式。多个汇总函数取号时，先处理同一行的各次调用。按普通列分组可以直接读取已经解出的列值，省去逐行按名字查找的工作。当时发现的带空格表名问题已通过后续复测。带连接和某些不引用外层行的子查询仍有差异。[带空格表名的复测](test-report.md#grouped-column-identities)[SQL 示例](MANUAL.md#department-checks) · [对照结果](test-report.md#grouped-order-checks) · [两轮计时](performance-report-2026-10-30.md#grouped-order-cost)

## 2026-11-29 · 用整数保存和查询权限标记

PostgreSQL 为三种有符号整数提供按位与、或、异或和取反。移位的右侧参数使用 `integer`。越界和负数移位的结果与平台有关，本次以 x86-64 上的 PostgreSQL 18.6 为基准。SQLite 3.51.1 在同一台机器上执行 `SELECT 1 << 64` 返回 0，PostgreSQL 的 `SELECT 1::bigint << 64` 返回 1。DuckDB 同样提供 `bit_and`、`bit_or` 和 `bit_xor` 三种汇总函数。[PostgreSQL 数学运算](https://www.postgresql.org/docs/18/functions-math.html) · [18.6 运算符定义](https://github.com/postgres/postgres/blob/REL_18_6/src/include/catalog/pg_operator.dat) · [SQLite 运算符](https://sqlite.org/lang_expr.html) · [DuckDB 汇总函数](https://duckdb.org/docs/stable/sql/functions/aggregates.html)

本库采用与 PostgreSQL 一致的整数结果宽度，客户端可以按两、四或八字节读取。全表汇总时，按输入整数自身排序不会改变按位运算的结果。执行器可以逐行计算，并为要求去重的异或保留已见值。在全表汇总中使用其他表达式排序时，仍计算排序表达式。当时发现的两个分组排序问题已在后续版本修复。[分组排序复测](test-report.md#grouped-order-checks) · [SQL 示例](MANUAL.md#export-access) · [测试结果](test-report.md#integer-bitwise-checks) · [性能报告](performance-report-2026-10-30.md#integer-bitwise-cost)

## 2026-11-29 · SQL 如何读取字符编码

PostgreSQL 18.6 在处理 `E` 字符串时会合并相邻的 UTF-16 代理对，检查八进制和十六进制转义产生的字节是否合法。对于 `U&` 字符串，它先读完整段文字和可选的 `UESCAPE`，再把字符编码还原为文字。DuckDB 也用 `E` 前缀表示反斜线转义。SQLite 3.51.1 使用函数，本机执行 `SELECT unistr('\96ea\+01f600')` 得到「雪😀」。[PostgreSQL 字符串](https://www.postgresql.org/docs/18/sql-syntax-lexical.html#SQL-SYNTAX-STRINGS-ESCAPE) · [18.6 扫描器](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/parser/scan.l) · [18.6 Unicode 转换](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/parser/parser.c) · [DuckDB 字符串](https://www.duckdb.org/docs/current/sql/data_types/literal_types#escape-string-literals) · [SQLite unistr](https://www.sqlite.org/lang_corefunc.html#unistr)

当时的版本在 UTF-8、标准字符串设置开启时，通过 180 项转义输入对照。另 93 项查询和操作中有 92 项一致。余下的整数表达式已在后续版本修复。[测试与已知差异](test-report.md#unicode-escape-checks) · [实测耗时](performance-report-2026-10-30.md#unicode-escape-cost)

## 2026-11-29 · SQL 里分行写的文字

PostgreSQL 把隔着换行的两个单引号字符串连成一个值。两段之间可以有 `--` 行注释，块注释会截断这种写法。第一段以 `E'` 开头时，后面的段落也按转义字符串读取。DuckDB 同样支持换行拼接。本机 SQLite 3.51.1 执行 `SELECT '待'` 后换行接 `'发货'`，返回值是“待”，列名是“发货”。显式写 `'待' || '发货'` 才得到“待发货”。[PostgreSQL 字符串](https://www.postgresql.org/docs/18/sql-syntax-lexical.html#SQL-SYNTAX-STRINGS) · [18.6 词法规则](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/parser/scan.l) · [DuckDB 字符串](https://www.duckdb.org/docs/current/sql/data_types/literal_types#implicit-string-literal-concatenation) · [SQLite 表达式](https://sqlite.org/lang_expr.html)

本库在拆分 SQL 语句、读取字符串和查找查询参数时都识别这些边界。保留每段在原始 SQL 里的位置，能在同一条语句中找回真正的参数和结果列名。[写法与示例](MANUAL.md#continued-order-note) · [PostgreSQL 对照测试](test-report.md#continued-text-checks)

## 2026-11-29 · 写一行时怎样找到发布规则和索引

PostgreSQL 18.6 开始维护索引时，从目标表取得索引清单。`pgoutput` 按表缓存适用的发布动作，发布规则变化时会使相应缓存失效。SQLite 把索引和表定义存放在同一张系统表中，预编译语句通过文件头中的版本号判断结构是否变过。DuckDB 的 ART 索引需要维护另一份键值，修改带索引的列时可能把更新拆成删除和插入。[PostgreSQL 索引写入](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/executor/execIndexing.c) · [PostgreSQL 发布规则缓存](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/replication/pgoutput/pgoutput.c) · [SQLite 的结构版本号](https://www.sqlite.org/fileformat2.html#schema_cookie) · [DuckDB 索引更新](https://duckdb.org/docs/2.0/sql/indexes)

本库的发布定义和几类专用索引各自保存在文件里。新版先看文件名，跳过与当前操作无关的普通文件。一次插入 128 行仍会打开数据库目录 256 次。继续减少扫描，需要让其他连接改动规则、建删索引以及目录被替换时都能及时反映在下一次写入上。[写入测量](performance-report-2026-10-30.md#directory-write-cost)

将 `publish` 设为空时，PostgreSQL 18.6 会保留发布，关闭全部四种操作。本库也支持这种写法，实际预览仍使用本项目格式。[PostgreSQL 发布选项](https://www.postgresql.org/docs/18/sql-createpublication.html) · [18.6 选项解析](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/commands/publicationcmds.c) · [复制槽对照测试](test-report.md#publication-action-checks)

## 2026-11-29 · 插入新行时怎样找空位

PostgreSQL 为每个堆数据页记录大致的可用空间，在树的上层保存下层的最大值，这样能跳过放不下新行的页。SQLite 用空闲页列表记录整页可重新分配的位置，跟踪的空间单位不同。[PostgreSQL 空闲空间表](https://www.postgresql.org/docs/18/storage-fsm.html) · [SQLite 空闲页列表](https://www.sqlite.org/fileformat2.html#the_freelist)

本库在内存中按每 64 页记录一组最大值，写入数据前仍会在选中的数据页上核对实际空间。旧版创建的数据目录可以直接打开。本机磁盘两轮测试中，追加并提交 64 行用时 64.97 和 89.93 毫秒，同轮 PostgreSQL 18.6 为 2.42 和 2.59 毫秒。[性能报告](performance-report-2026-10-30.md#map-search-cost)

## 2026-11-29 · 索引顺序和分页

PostgreSQL 可以沿 B 树正向或反向读取，匹配排序条件时可在取够行数后停止。普通索引扫描仍需访问表以判断行是否对当前事务可见。SQLite 也能利用索引顺序省去排序，通过索引中保存的行号回表读取其他列。[PostgreSQL 索引与排序](https://www.postgresql.org/docs/18/indexes-ordering.html) · [PostgreSQL 索引扫描与行可见性](https://www.postgresql.org/docs/18/indexes-index-only-scans.html) · [SQLite 查询计划](https://www.sqlite.org/queryplanner.html)

本库在读取同一数据页上的相邻整数索引项时，能够复用整页和已确定的事务状态。两轮本机磁盘测试中，取前 512 个编号分别用了 17.82 和 9.19 毫秒，同轮 PostgreSQL 18.6 分别用了 0.80 和 0.49 毫秒。[性能报告](performance-report-2026-10-30.md#integer-index-page-cost)

## 2026-11-29 · 哪些行已经提交，重启后如何继续

PostgreSQL 18.6 在查询事务状态时会复用最近一次已提交或已中止的结果。SQLite 在 WAL 模式下让读事务持续看到开始读取时的数据。DuckDB 分批保存行的版本信息。三者都要避免把其他连接尚未提交的写入当成可见数据。[PostgreSQL 事务状态实现](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/access/transam/transam.c) · [SQLite 隔离说明](https://www.sqlite.org/isolation.html) · [DuckDB 事务实现](https://duckdb.org/2024/10/30/analytics-optimized-concurrent-transactions)

本库在扫描一页数据期间保存两小段已发布的事务状态，读取下一页时重新检查。全表计数仍慢于 PostgreSQL 18.6，磁盘上两轮分别为 8.51 对 0.42 毫秒、7.02 对 0.30 毫秒。[扫描性能报告](performance-report-2026-10-30.md#scan-status-cost)

PostgreSQL 的两阶段事务允许从另一连接在重启后决定提交或撤销。在本次普通表测试中，两库均在决定前读到原来的 200 行，提交后读到修改过的 151 行，走撤销分支则保留原来的 200 行。[PostgreSQL 两阶段事务](https://www.postgresql.org/docs/18/sql-prepare-transaction.html) · [恢复测试](test-report.md#prepared-crash-rows)

## 2026-11-29 · 数行和数非空值

PostgreSQL 的 `count(*)` 数可见行，`count(表达式)` 数非 NULL 的结果。无条件全表计数需要扫描整表或覆盖全部行的索引。SQLite 3.51.1 本机运行 `EXPLAIN` 时，无条件数行使用 `Count` 指令，数可空列使用 `Column` 和 `AggStep`。DuckDB 1.4.3 分别实现了数行和数非空值的聚合，输入相同时可以按一批的行数累加。[PostgreSQL 聚合函数](https://www.postgresql.org/docs/18/functions-aggregate.html) · [SQLite 指令](https://www.sqlite.org/opcode.html#Count) · [DuckDB 计数实现](https://github.com/duckdb/duckdb/blob/v1.4.3/src/function/aggregate/distributive/count.cpp)

本库可从普通表已有的可见性和空值标记计算数量。两轮本机磁盘测试中，数 1,120 条日志分别用 8.69、6.85 毫秒。PostgreSQL 用 0.23、0.20 毫秒。虚拟生成列和含表达式的参数仍按实际查询求值。[查询示例](MANUAL.md#count-filled-columns) · [测试结果](test-report.md#mixed-column-count-20261129) · [性能报告](performance-report-2026-10-30.md#mixed-column-count-cost-20261129)

## 2026-11-29 · 把查询结果送到客户端

PostgreSQL 18.6 为每行生成一条消息。服务端把数据放入默认 8 KiB 的发送缓冲区，再写入连接。客户端仍可按消息读取数据行和查询结束状态。SQLite 提供进程内接口，每次调用 `sqlite3_step` 可以取得一行。DuckDB 的 C 接口还支持按数据块读取多行。后两种接口没有本次 TCP 测量中的客户端连接。[PostgreSQL 18.6 发送实现](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/libpq/pqcomm.c) · [PostgreSQL 消息顺序](https://www.postgresql.org/docs/18/protocol-flow.html) · [SQLite 单步执行](https://www.sqlite.org/c3ref/step.html) · [DuckDB 数据块](https://duckdb.org/docs/stable/clients/c/data_chunk.html)

本库现在也会一起发送多行。按编号导出 1,120 条地址记录的本机磁盘测试中，本库约用 18 毫秒，PostgreSQL 18.6 约用 1 毫秒。分批取数时的结束行数、部分预编译查询的报错顺序仍有差异。[查询示例](MANUAL.md#receive-query-rows) · [测试结果](test-report.md#data-row-delivery-20261129) · [性能报告](performance-report-2026-10-30.md#data-row-cost-20261129)

## 2026-11-29 · 用函数写法把地址转成文字

PostgreSQL 优先匹配参数类型完全相同的函数。只有一个参数时，还会考虑名称相同的类型能否直接转换，然后才比较需要隐式转换的函数。例如，同一个数据库里的 `text('::1'::inet)` 可以选中内置网络函数，而 `text('hi')` 可以直接把字面值解释为文字。SQLite 3.51.1 实测接受 `CAST(42 AS TEXT)`，执行 `text(42)` 会提示找不到函数。DuckDB 文档展示了 `CAST` 和 `::` 两种显式转换写法。[PostgreSQL 函数选择规则](https://www.postgresql.org/docs/18/typeconv-func.html) · [PostgreSQL 18.6 源码](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/parser/parse_func.c) · [SQLite 表达式](https://www.sqlite.org/lang_expr.html#castexpr) · [DuckDB 类型转换](https://duckdb.org/docs/stable/sql/expressions/cast.html)

本库已对照默认和自定义查找顺序、带类型的客户端参数、返回类型、NULL 和列查询。命名复合类型等差异见测试报告。[查询示例](MANUAL.md#text-function-address) · [测试结果](test-report.md#text-function-address-20261129) · [性能报告](performance-report-2026-10-30.md#text-function-cost-20261129)

## 2026-11-29 · 读取网络地址与转换成文字

PostgreSQL 18.6 对同一个地址有两种常用输出。直接读取 `inet` 列时，一个 IPv4 主机地址可以显示为 `192.0.2.7`。把它转换为文字时，PostgreSQL 会加上 `/32`。源码中的 `network_show` 实现了后者，字符长度限制随后作用于整个结果。DuckDB 的 inet 扩展也支持 IPv4、IPv6 和前缀长度。SQLite 的内置存储类型中没有专门的网络地址类型。 [PostgreSQL 网络地址函数](https://www.postgresql.org/docs/18/functions-net.html) · [PostgreSQL 18.6 源码](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/utils/adt/network.c) · [DuckDB inet 扩展](https://duckdb.org/docs/2.0/core_extensions/inet) · [SQLite 数据类型](https://sqlite.org/datatype3.html)

本库现已核对直接读取、显式转成文字以及客户端以文本或二进制传参时的结果。函数写法当时还有差异，现已修复。部分自定义域的列描述仍有差异。[查询示例](MANUAL.md#network-address-text) · [测试结果](test-report.md#network-address-text-20261129) · [性能报告](performance-report-2026-10-30.md#network-address-text-cost-20261129)

## 2026-11-29 · 指定排序运算符并倒序分页

PostgreSQL 会检查 `ORDER BY x USING 操作符` 的操作符能否用于 B-tree 排序，并据此确定方向和默认的空值位置。SQLite 的排序语法支持 `ASC` 和 `DESC`，本机 SQLite 3.51.1 对 `SELECT 1 AS n ORDER BY n USING >` 返回语法错误。DuckDB 也支持显式指定方向和空值位置，默认空值排在最后。[PostgreSQL 排序语法](https://www.postgresql.org/docs/18/sql-select.html#SQL-ORDERBY) · [PostgreSQL 18.6 解析源码](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/parser/parse_clause.c) · [SQLite 排序](https://sqlite.org/lang_select.html#orderby) · [DuckDB 排序](https://duckdb.org/docs/2.0/sql/query_syntax/orderby)

本库支持已登记的内置排序运算符，尚不能使用用户自定义的 B-tree 运算符类。实测从 1,536 行中按整数主键倒序取 12 行，本库和 PostgreSQL 都只取 12 行。两轮磁盘测试中本库约 5–6 毫秒，PostgreSQL 18.6 约 0.3 毫秒。复合主键的门店查询在本库仍会扫描全表。[查询示例](MANUAL.md#reverse-order-status) · [测试结果](test-report.md#reverse-order-status-20261129) · [性能报告](performance-report-2026-10-30.md#reverse-order-status-cost-20261129)

## 2026-11-29 · 自定义订单状态的排序

PostgreSQL 按创建枚举时给出的顺序比较标签。18.6 源码对满足排序条件的内部编号直接比较，其他情况通过类型缓存查次序。DuckDB 也用字典中的整数表示枚举。SQLite 的 TEXT 列默认使用 BINARY 排序，本机 SQLite 3.51.1 对五个标签得到空串、`10`、`2`、`alpha`、`zeta`。[PostgreSQL 枚举](https://www.postgresql.org/docs/18/datatype-enum.html) · [PostgreSQL 18.6 枚举比较源码](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/utils/adt/enum.c) · [DuckDB 枚举](https://duckdb.org/docs/stable/sql/data_types/enum.html) · [SQLite 排序规则](https://sqlite.org/datatype3.html#collating_sequences)

本库在一次排序中为每种状态查好位置，再用这些位置比较各行。两个模式即使有同名的状态类型，也分别遵循各自的定义。192 笔订单的磁盘测试中，按视图中的状态排序从 367–414 毫秒降至 11–16 毫秒，PostgreSQL 18.6 约为 1.7 毫秒。[SQL 示例](MANUAL.md#sort-order-status) · [测试结果](test-report.md#sort-order-status-20261129) · [性能报告](performance-report-2026-10-30.md#sort-order-status-cost-20261129)

## 2026-11-29 · 客户端怎样发送订单状态

PostgreSQL 18.6 的枚举二进制输入函数读取标签字节，再按枚举类型和完整标签查找。区分大小写，也保留空格。DuckDB 的 C 接口还允许用该枚举字典中的位置构造一个值。SQLite 3.51.1 的参数接口区分文本、字节串和 NULL，在本机绑定“已发货”、空字符串、三个字节和空值后，`typeof(?)` 分别返回 `text`、`text`、`blob`、`null`。本库的 PostgreSQL 客户端入口现在按 PostgreSQL 的标签规则接收单个状态。[PostgreSQL 18.6 枚举输入源码](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/utils/adt/enum.c) · [PostgreSQL 枚举文档](https://www.postgresql.org/docs/18/datatype-enum.html) · [DuckDB C 接口](https://duckdb.org/docs/lts/clients/c/api#duckdb_create_enum_value) · [SQLite 参数接口](https://www.sqlite.org/c3ref/bind_blob.html)

## 2026-11-29 · 从两列中取第一个有值的状态

PostgreSQL 在读表之前确定 `COALESCE` 的结果类型。若所有候选值都是同一个域，就保留这个域。混合域和基础类型时，按基础类型选择。执行时遇到第一个非空值就可以停止。SQLite 3.51.1 也取第一个非空值，但 `typeof(coalesce(NULL,7))` 返回 `integer`，`typeof(coalesce('已发货',7))` 返回 `text`。空字符串也算有值。DuckDB 同样逐行取第一个非空值，所有候选值为空时返回 `NULL`。[DuckDB 的空值处理](https://duckdb.org/docs/lts/sql/data_types/nulls) · [PostgreSQL 类型选择规则](https://www.postgresql.org/docs/18/typeconv-union-case.html) · [PostgreSQL 条件表达式](https://www.postgresql.org/docs/18/functions-conditional.html#FUNCTIONS-COALESCE-NVL-IFNULL) · [SQLite 内置函数](https://www.sqlite.org/lang_corefunc.html#coalesce) · [订单示例](MANUAL.md#fallback-order-status)

## 2026-11-29 · 两个函数同名时，怎样选中要调用的版本

PostgreSQL 18.6 先查有没有函数与传入的参数类型完全相同。如果没有，再按域的基础类型寻找可用的版本。本库现在也按这个顺序处理订单状态列和带类型的参数。SQLite 按函数名、参数个数和文本编码登记应用函数。在 SQLite 3.51.1 上，用相同参数个数和编码再次登记同名函数，传整数或字符串都会调用后登记的版本。DuckDB 的 SQL 宏可以按参数类型或个数定义多个版本。[PostgreSQL 函数选择规则](https://www.postgresql.org/docs/18/typeconv-func.html) · [SQLite 应用函数](https://www.sqlite.org/appfunc.html) · [DuckDB 宏的多个版本](https://duckdb.org/docs/current/sql/statements/create_macro#overloading)

两库在函数体不使用传入参数时仍可能有不同结果。例如，函数只返回固定文字，实际参数是一个不满足约束的值，PostgreSQL 可以把简单 SQL 函数的结果直接放进查询，从而跳过这个参数。本库在该测试中会先检查约束并报错。[PostgreSQL 优化器实现](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/optimizer/util/clauses.c) · [实测结果](test-report.md#order-status-functions-20261129)

## 2026-11-29 · 按声明的顺序比较订单状态

PostgreSQL 18.6 的枚举最值函数要求输入是枚举类型。在订单状态上定义域后，直接取该域的最小值会报 42883，显式转回枚举就可以查询。PostgreSQL 在内部比较枚举值的编号，必要时查询类型缓存来确定顺序。DuckDB 用字典中的整数表示同一种枚举的标签。两者都能按声明的先后顺序比较。[PostgreSQL 函数参数规则](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/parser/parse_coerce.c) · [PostgreSQL 枚举比较实现](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/utils/adt/enum.c) · [DuckDB 的枚举表示](https://duckdb.org/docs/current/sql/data_types/enum)

本库继续按原格式存储数据。在一次查询中，最值函数可以为各个状态建立顺序表，然后边读边保留最早或最晚的位置。按同一个状态去重或排序时，也只需保留这个位置。另按数量等表达式排序时，仍会执行排序表达式。[手册示例](MANUAL.md#delivery-stage-order) · [耗时](performance-report-2026-10-30.md#delivery-stage-order-cost-20261129)

## 2026-11-28 · 查出最小和最大的编号

PostgreSQL 18.6 为 `SELECT min(id), max(id) FROM jobs` 生成两个子查询。实测整数主键上的索引一次向前读，一次向后读，两次都是读到第一行就停。SQLite 3.51.1 在同类表上单独查最小值或最大值也能读一行就停，同时查两项时则遍历全表。[PostgreSQL 18.6 查询规划源码](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/optimizer/plan/planagg.c) · [SQLite 的最小值与最大值优化](https://sqlite.org/optoverview.html#the_min_max_optimization)

本库对普通表的单列整数主键也能分别从索引两端读取。如果同一条查询还要求统计订单总数，或需要逐行计算筛选表达式，会按相应的查询计划读取数据。对于状态等枚举列，最小、最大值遵循创建类型时给定的顺序。[PostgreSQL 枚举顺序](https://www.postgresql.org/docs/18/datatype-enum.html#DATATYPE-ENUM-ORDERING) · [本库示例](MANUAL.md#order-number-range)

## 2026-11-28 · 统计函数内的排序

PostgreSQL 把排序表达式与函数参数分开处理。聚合同时要求去重时，排序表达式须与参数匹配。SQLite 3.51.1 在价格 2、2、10、NULL 上执行同一条降序去重平均值查询，结果为 6.0，执行计划显示它为排序建立了临时 B 树。DuckDB 会省去不影响部分聚合结果的排序。[PostgreSQL 聚合表达式](https://www.postgresql.org/docs/18/sql-expressions.html#SYNTAX-AGGREGATES) · [SQLite 聚合函数](https://www.sqlite.org/lang_aggfunc.html) · [DuckDB 聚合函数](https://www.duckdb.org/docs/current/sql/functions/aggregates)

本库在不分组的计数、求和、平均值、最值和布尔统计中保留排序表达式、方向与空值位置。对整数去重后计算计数、合计或平均值时，如果排序只重复使用该整数，结果可以直接从已去重的整数得出。浮点平均值仍按指定顺序计算，独立的排序表达式仍需计算。[对照测试](test-report.md#ordered-prices-20261128)

## 2026-11-28 · 各种商品只统计一次

PostgreSQL 18.6 在执行带 `DISTINCT` 的普通聚合时，用排序后的输入和类型对应的等值比较跳过重复值。DuckDB 的不分组聚合使用哈希表存放不同的输入值。本机 SQLite 3.51.1 对同时计算去重计数和平均值的查询，执行计划显示为两项统计分别建立临时 B 树。[PostgreSQL 执行器](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/executor/nodeAgg.c) · [DuckDB 执行器](https://github.com/duckdb/duckdb/blob/v1.4.0/src/execution/operator/aggregate/physical_ungrouped_aggregate.cpp) · [SQLite 聚合函数](https://www.sqlite.org/lang_aggfunc.html)

本库在不分组的整数统计中用哈希集合记录出现过的编号，少做了大量成对比较。每项统计保留自己的筛选条件和输入值，内存需求随不同编号的数量增加。[本机查询耗时](performance-report-2026-10-30.md#distinct-products-cost-20261128)

## 2026-11-28 · 按文本编号查订单

PostgreSQL 的 `btree_gist` 扩展支持文本等值和范围查询。处理 GiST 文本范围时，它把查询使用的排序规则传给文本比较函数。本次在 PostgreSQL 18.6 安装该扩展，用与本库相同的 `en_US.utf8` 规则建列。在 2,048 行里查一个文本编号，执行计划通过 GiST 找到了那一行。返回 1,924 行且要求按整数主键排序时，它通过主键读取并筛选。[PostgreSQL 文档](https://www.postgresql.org/docs/18/btree-gist.html) · [文本比较实现](https://github.com/postgres/postgres/blob/REL_18_6/contrib/btree_gist/btree_text.c)

SQLite 3.51.1 的实测中，使用 `NOCASE` 索引查从 `a` 到 `b`（不含）会找到 `a` 和 `A`。在同一条查询中改为 `COLLATE BINARY` 后，SQLite 改为扫表，只返回 `a`。DuckDB 也区分二进制比较和忽略大小写、重音的排序规则。[SQLite 排序规则](https://www.sqlite.org/datatype3.html#collating_sequences) · [DuckDB 排序规则](https://duckdb.org/docs/stable/sql/expressions/collations.html)

本库对默认排序规则的文本逐项读取索引，匹配后才取对应的行。索引文件仍需完整读取和校验。PostgreSQL 可以在分页的 GiST 树中排除整段数据，大表上的查找能力仍有差距。[逐项耗时](performance-report-2026-10-30.md#text-order-code-cost-20261128)

## 2026-11-28 · 从表中挑几行求和

PostgreSQL 在执行聚合时先检查该项的 `FILTER`，条件成立才计算输入算式。DuckDB 为不同的聚合建立各自的过滤条件，并按批处理数据。SQLite 也只把条件成立的行送给该项聚合。[PostgreSQL 源码](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/executor/execExpr.c) · [DuckDB 1.4.0 源码](https://github.com/duckdb/duckdb/blob/v1.4.0/src/execution/operator/aggregate/physical_ungrouped_aggregate.cpp) · [SQLite 文档](https://sqlite.org/lang_aggfunc.html)

本机 PostgreSQL 18.6 对 2,048 行执行 `sum(v) FILTER (WHERE id<17)` 时扫描全表。把相同条件放进 `WHERE` 后，执行计划通过主键取出 17 行。SQLite 3.51.1 的 `EXPLAIN QUERY PLAN` 也分别显示全表扫描和整数主键搜索。本库现在能利用各项统计要求的编号范围，原来的筛选条件仍逐项检查。即使读取行数更少，本机两轮磁盘测试中 PostgreSQL 的单次请求仍快于本库。[对照耗时](performance-report-2026-10-30.md#aggregate-key-cost-20261128)

## 2026-11-28 · 合计一列整数

PostgreSQL 读取一行就更新一次合计，`sum(integer)` 使用 64 位整数保存中间结果。SQLite 的 `sumStep` 也会逐行更新合计，并区分整数和浮点输入。DuckDB 按输入类型选择合计方法，部分整数计算可以根据数值范围使用更窄的中间结果。[PostgreSQL 执行器](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/executor/nodeAgg.c) · [PostgreSQL 整数求和](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/utils/adt/numeric.c) · [SQLite 实现](https://github.com/sqlite/sqlite/blob/master/src/func.c) · [DuckDB 实现](https://github.com/duckdb/duckdb/blob/main/extension/core_functions/aggregate/distributive/sum.cpp)

本库现在也能在全表合计 `smallint` 和 `integer` 时逐行相加。空值会跳过，所有输入均为空时返回空值。带 `DISTINCT` 或在 `SUM` 内指定排序时仍使用原有算法。扫描和准备查询仍有开销，两轮本机磁盘测试中，PostgreSQL 合计 2,048 行约需 0.36–0.46 毫秒，本库约需 15–17 毫秒。[逐项耗时](performance-report-2026-10-30.md#integer-sum-cost-20261128)

## 2026-11-28 · 默认值可以调用哪些函数

PostgreSQL 18.6 在分析函数调用时检查参数和函数种类。普通默认值中的聚合、窗口函数和返回多行的函数会分别给出错误。模式查找顺序和参数类型可以让同名自定义函数成为合法调用。DuckDB 1.4.0 的常量表达式检查也明确拒绝窗口函数和聚合。 [PostgreSQL 聚合及窗口检查](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/parser/parse_agg.c) · [PostgreSQL 函数检查](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/parser/parse_func.c) · [DuckDB 默认值检查](https://github.com/duckdb/duckdb/blob/v1.4.0/src/planner/expression_binder/constant_binder.cpp)

SQLite 的报错时机有所不同。本机 SQLite 3.51.1 接受 `CREATE TABLE t(v integer DEFAULT (count(*)))`，插入默认行时报告找不到可用的 `count()`。窗口默认值在建表时被拒绝，`abs(-7)` 能建表并在插入时返回 7。本库按 PostgreSQL 的规则处理本次验证的函数，JSON 和字符串函数仍有缺口。 [SQLite 建表规则](https://www.sqlite.org/lang_createtable.html#the_default_clause) · [逐组实测](test-report.md#default-functions-20261128)

## 2026-11-28 · 重复添加同名列

PostgreSQL 的 `ADD COLUMN IF NOT EXISTS` 会跳过同名列，这种改表通常需要对表加独占锁。SQLite 添加无须检查既有行的普通列时，修改保存的建表语句即可。DuckDB 的改表操作可以随事务回滚。 [PostgreSQL 改表](https://www.postgresql.org/docs/18/sql-altertable.html) · [SQLite 加列](https://www.sqlite.org/lang_altertable.html#alter_table_add_column) · [DuckDB 改表](https://duckdb.org/docs/stable/sql/statements/alter_table)

本库对只含加列或修改默认值的命令使用数据库级写锁，拿到锁后再次查找目标。第一次确实要改表时才制作回滚备份。两个连接竞争添加同名列时，本次测试的成功、跳过、提交和回滚结果均与 PostgreSQL 18.6 相同。磁盘上跳过已有列仍比 PostgreSQL 耗时。 [两连接测试](test-report.md#skip-existing-column-20261128) · [耗时](performance-report-2026-10-30.md#skip-existing-column-cost-20261128)

## 2026-11-28 · 建表时如何检查默认值

PostgreSQL 在分析列引用和子查询时会查看表达式所在的位置。用在普通列的默认值中，两者都报 `0A000`。SQLite 也禁止在默认表达式中使用列、子查询和绑定参数。DuckDB 在建表时用专门的默认值检查拒绝列引用和子查询。 [PostgreSQL 建表规则](https://www.postgresql.org/docs/18/sql-createtable.html) · [PostgreSQL 18.6 源码](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/parser/parse_expr.c) · [SQLite 默认值](https://www.sqlite.org/lang_createtable.html#the_default_clause) · [DuckDB 建表](https://github.com/duckdb/duckdb/blob/v1.4.0/src/planner/binder/statement/bind_create_table.cpp) · [DuckDB 表达式检查](https://github.com/duckdb/duckdb/blob/v1.4.0/src/planner/expression_binder/constant_binder.cpp)

本库现在会在写入新表和创建自增序列之前检查显式默认值。对临时表和普通表修改列时，会先检查实际目标。已有列使用 `ADD COLUMN IF NOT EXISTS` 时会跳过，自动编号列和计算列则拒绝设置或删除普通默认值。聚合函数、窗口函数、返回多行的函数和部分类型转换的建表检查仍须补齐。 [实测差异](test-report.md#column-default-rules-20261128)

## 2026-11-28 · 算式要读取哪些列

PostgreSQL 18.6 在准备表达式时按输入来源记录需要取到的最后一个列号。SQLite 的 `Column` 指令按列号读取游标所在记录，DuckDB 执行已确定来源的列引用时按位置取出对应数据。本库现在也利用算式里出现的列名，省去重复整理其他列的开销。带子查询或需要整行信息的表达式仍走原有流程。 [PostgreSQL 表达式执行器](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/executor/execExpr.c) · [SQLite 的 Column 指令](https://www.sqlite.org/opcode.html#Column) · [DuckDB 的列引用](https://github.com/duckdb/duckdb/blob/v1.4.0/src/execution/expression_executor/execute_reference.cpp)

在建表时写 `b integer DEFAULT (i+1)`，PostgreSQL 18.6 会当场报错 `0A000`，在此轮测试的旧版本中，本库接受了这个定义。还在两版上复核了引用不存在的列、为新列指定引用和修改已有列默认值这三种情况，结果相同。 [默认值规则](https://www.postgresql.org/docs/18/ddl-default.html) · [性能对照](performance-report-2026-10-30.md#expression-default-cost-20261128)

## 2026-11-28 · 计算固定默认值需要读取哪些数据

PostgreSQL 执行常量表达式时，直接读取已保存的值及其是否为空。SQLite 的整数指令可以直接把值写进结果寄存器。DuckDB 的常量执行器让结果引用常量本身。这些实现都能在读取常量时省去读取当前行其他列的工作。[PostgreSQL 18.6 表达式执行器](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/executor/execExprInterp.c) · [SQLite 整数指令](https://www.sqlite.org/opcode.html#Integer) · [DuckDB 常量执行器](https://github.com/duckdb/duckdb/blob/v1.4.0/src/execution/expression_executor/execute_constant.cpp)

本库现在也会跳过整理这些无关列的步骤。在 512 列全取固定默认值的磁盘测试中，写一行约 29 毫秒，PostgreSQL 18.6 约 2.2 到 2.3 毫秒。加入返回列后两者的差距更大。 [逐项耗时](performance-report-2026-10-30.md#literal-default-cost-20261128)

## 2026-11-28 · 表里没有列时，怎样计算写入的行数

PostgreSQL 允许用 `DEFAULT VALUES` 插入一行。它在展开 `RETURNING *` 后检查结果至少有一列。SQLite 也用 `DEFAULT VALUES` 写入一行，但这一形式后面不能接它的冲突处理子句。DuckDB 的 `INSERT … SELECT` 按来源查询的行写入，省略的目标列取默认值。[PostgreSQL INSERT](https://www.postgresql.org/docs/18/sql-insert.html) · [PostgreSQL 18.6 的返回列检查](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/parser/analyze.c) · [SQLite INSERT](https://sqlite.org/lang_insert.html) · [DuckDB INSERT](https://duckdb.org/docs/2.0/sql/statements/insert)

本库现在用实际匹配的行数决定写入和返回多少行。删掉最后一列后，仍可写入、删除、回滚和重启。扩展协议的报错时机、部分权限错误码和宽表写入耗时还与 PostgreSQL 有差距。[测试报告](test-report.md#zero-column-writes-20261128) · [实测耗时](performance-report-2026-10-30.md#zero-column-write-cost-20261128)

## 2026-11-28 · 删除列后怎样识别原来的列

PostgreSQL 在系统目录里保留已删列的位置。它将这行标记为已删除，并把类型编号清为 0。SQLite 的 `DROP COLUMN` 会重写表内容，移除这列的数据。DuckDB 的 `ALTER TABLE` 可以随事务回滚，索引等依赖会限制哪些列可以删除。 [PostgreSQL 列目录](https://www.postgresql.org/docs/18/catalog-pg-attribute.html) · [SQLite 删列](https://www.sqlite.org/lang_altertable.html#alter_table_drop_column) · [DuckDB 修改表](https://duckdb.org/docs/2.0/sql/statements/alter_table.html)

本库仍会重写存储行，但列在系统目录中的编号可以保留。查询结果、外键和列默认值都可以继续引用同一列。此前已经重新编号的旧表会从升级时的编号继续。 [SQL 示例](MANUAL.md#dropped-column-numbers) · [测试范围](test-report.md#dropped-columns-20261128)

## 2026-11-28 · 表星号与计算列

PostgreSQL 在分析查询时将星号展开为当前可见的源列。SQLite 也逐项替换结果列表里的 `*` 和 `表名.*`。DuckDB 同样支持按表名选取所有列，还提供从星号结果中排除或替换列的语法。本库这次实现了普通表和计算列混排，保留列的位置、重复项和引用的表别名。[PostgreSQL 结果列](https://www.postgresql.org/docs/18/queries-select-lists.html) · [SQLite SELECT](https://www.sqlite.org/lang_select.html) · [DuckDB 星号表达式](https://duckdb.org/docs/stable/sql/expressions/star) · [本库用法与限制](test-report.md#table-star-20261128)

## 2026-11-28 · 小数列怎样告诉客户端要保留几位

PostgreSQL 在每个结果列的描述中发送类型及其附加信息，`numeric(5,2)` 的总位数和小数位数都能从中取得。DuckDB 也允许在 `DECIMAL` 中声明这两个数。SQLite 的普通表使用类型亲和性，按声明选取存储类型时忽略类型名括号里的数字。本库依据查询中的实际转换和输出列位置生成这项信息。[PostgreSQL 列说明](https://www.postgresql.org/docs/18/protocol-message-formats.html#PROTOCOL-MESSAGE-FORMATS-ROWDESCRIPTION) · [PostgreSQL 数值类型](https://www.postgresql.org/docs/18/datatype-numeric.html) · [DuckDB 数值类型](https://duckdb.org/docs/2.0/sql/data_types/numeric) · [SQLite 类型](https://sqlite.org/datatype3.html#determination_of_column_affinity)

文本和二进制查询现在能读到同样的精度。当时混合 `t.*` 和计算列的三组差异已在后续复测中对齐。 [测试报告](test-report.md#table-cast-20261128) · [性能报告](performance-report-2026-10-30.md#table-cast-cost-20261128)

## 2026-11-28 · 查询怎样确定参数和结果类型

PostgreSQL 在准备语句时分析参数类型，选择函数时先查可见候选，再比较参数类型。SQLite 的准备接口将 SQL 编译为可重复执行的语句。本次在本库已有的类型推断过程中减少重复工作。简单参数可直接取得声明类型，表达式含有函数时才需要查函数定义。 [PostgreSQL 准备语句](https://www.postgresql.org/docs/18/sql-prepare.html) · [PostgreSQL 函数选择](https://www.postgresql.org/docs/18/typeconv-func.html) · [SQLite 准备接口](https://www.sqlite.org/c3ref/prepare.html)

当时的 96 组查询和写入对照中，本库有 87 组与 PostgreSQL 18.6 一致。磁盘测试中，同一条 24 列整数常量查询，本库约 23 毫秒，PostgreSQL 约 0.26 至 0.28 毫秒。[测试报告](test-report.md#input-types-20261128) · [性能报告](performance-report-2026-10-30.md#input-type-cost-20261128)

## 2026-11-28 · 执行写入前查看返回列

PostgreSQL 的语句描述会给出参数与结果列，绑定后的描述会给出客户端选择的结果格式。SQLite 的 `sqlite3_column_count` 和 DuckDB 的 C 接口也允许程序从已准备的语句取得结果列信息。 [PostgreSQL 扩展查询协议](https://www.postgresql.org/docs/18/protocol-flow.html#PROTOCOL-FLOW-EXT-QUERY) · [SQLite 列数](https://www.sqlite.org/c3ref/column_count.html) · [DuckDB 已准备语句](https://duckdb.org/docs/api/c/prepared)

在 16 组对照中，本项目与 PostgreSQL 18.6 对带来源表、带写入子句、带子查询和零行结果的写入给出相同的受测列信息与二进制结果。关系编号按各自数据库的实际对象核对。在已绑定和实际执行之间切换搜索路径仍有差异。 [用法](MANUAL.md#describe-write-results) · [测试报告](test-report.md#returning-describe-20261128) · [性能报告](performance-report-2026-10-30.md#returning-describe-cost-20261128)

## 2026-11-28 · 按修正清单里的店铺和编号找订单

给 2,048 笔订单和八条修正收集统计信息后，PostgreSQL 18.6 的实测更新使用归并连接，订单主键索引提供了 513 行，排序后的八条修正与其中一笔匹配。SQLite 3.51.1 的同一条更新先扫描八条修正，再用店铺和编号查订单的复合主键。DuckDB 的优化器也用统计信息估算连接两侧的行数，选择连接顺序。 [PostgreSQL 执行计划](https://www.postgresql.org/docs/18/using-explain.html) · [SQLite 查询优化](https://www.sqlite.org/optoverview.html#joins) · [DuckDB 连接优化](https://duckdb.org/docs/preview/guides/performance/join_operations)

本项目在来源提供完整复合主键时，可以按不同键查目标索引，并按来源原来的顺序检查每个候选。这个策略也支持部分主键取固定值、部分取自清单。缺少主键列的条件仍有性能差距。 [性能报告](performance-report-2026-10-30.md#joined-source-key-cost-20261128)

## 2026-11-28 · 按店铺和订单号找不到订单时

在 PostgreSQL 18.6 实测中，更新计划先用主键查订单，返回零行，内侧修正表索引的执行次数也为零。另一条删除语句的来源里含有序列调用，这次计划跳过了来源，下一次取号得到 1。SQLite 3.51.1 对同一条更新先用两列主键查订单，再按编号查修正表。DuckDB 的索引文档说明，高选择性的单列等值查找可以使用 ART 索引。 [PostgreSQL 执行计划](https://www.postgresql.org/docs/18/using-explain.html) · [SQLite 连接顺序](https://www.sqlite.org/optoverview.html#joins) · [DuckDB 索引扫描](https://duckdb.org/docs/current/guides/performance/indexing)

本项目保留了原有来源计算顺序。对已知完整复合主键的更新和删除，确认主键不存在后，目标表只需提供一笔可见订单，就会读取整份修正清单。来源查询中的取号和除零仍然生效。这个步骤省去了其他订单与清单的逐行比较。 [测试报告](test-report.md#joined-composite-miss-20261128)

## 2026-11-28 · 带来源表的更新和删除按复合主键找目标

PostgreSQL 的 `UPDATE ... FROM` 和 `DELETE ... USING` 用其他表挑出要改的记录，也可返回来源列。SQLite 3.51.1 在受测的 `UPDATE ... FROM` 中先按两列主键查找目标，再按编号查找来源。DuckDB 也支持 `UPDATE ... FROM` 和 `DELETE ... USING`。 [PostgreSQL 更新](https://www.postgresql.org/docs/18/sql-update.html) · [PostgreSQL 删除](https://www.postgresql.org/docs/18/sql-delete.html) · [SQLite 更新](https://www.sqlite.org/lang_update.html#update_from) · [DuckDB 更新](https://duckdb.org/docs/2.0/sql/statements/update) · [DuckDB 删除](https://duckdb.org/docs/2.0/sql/statements/delete)

本项目把已有的目标主键查找用于带来源表的写入。完整主键已知且索引确认命中时，只检查这条目标记录，从原来的来源行中取值。该版本在未命中时仍扫描目标表。 [测试报告](test-report.md#joined-composite-mutation-20261128)

## 2026-11-28 · 按完整主键定位后检查其他条件

PostgreSQL 可把主键等值条件交给索引扫描，额外的状态条件作为扫描的过滤条件。在 SQLite 3.51.1 上，两种条件书写顺序的更新和删除都用到了复合主键索引。DuckDB 的 ART 可以为多列约束维护索引，ART 索引扫描目前只适用于符合条件的单列索引。 [PostgreSQL 计划说明](https://www.postgresql.org/docs/18/using-explain.html) · [SQLite 查询优化](https://www.sqlite.org/optoverview.html) · [DuckDB 索引扫描](https://duckdb.org/docs/2.0/guides/performance/indexing#art-index-scans)

本项目可以直接按完整主键找候选，再执行原来的 `WHERE`。状态等可确认无副作用的简单条件可以写在主键判断之前。前面的条件可能调用函数或报错时，仍按原顺序处理。 [测试报告](test-report.md#composite-mutation-filter-20261128)

## 2026-11-28 · 多种写入方式共用主键定位

PostgreSQL 的 `ModifyTable` 从下层计划取得候选行，再按写入语义处理。带写入的 `WITH` 共享语句快照。SQLite 允许由索引的连续前导列限制搜索。DuckDB 的 ART 索引用于很小范围的查找和维护主键约束。 [PostgreSQL 写入执行](https://raw.githubusercontent.com/postgres/postgres/REL_18_6/src/backend/executor/nodeModifyTable.c) · [PostgreSQL WITH](https://www.postgresql.org/docs/18/queries-with.html) · [SQLite 查询优化](https://www.sqlite.org/optoverview.html) · [DuckDB 索引](https://duckdb.org/docs/2.0/sql/indexes)

本项目在受测的带 `WITH` 主语句、SQL `EXECUTE` 和更新分析中共用已有的主键定位。完整条件和锁后重查仍由实际写入执行。 [测试报告](test-report.md#bound-mutation-key-20261128)

## 2026-11-28 · 分别显示总耗时和每步耗时

PostgreSQL 用 `TIMING` 控制执行步骤的耗时，用 `SUMMARY` 控制计划和执行的耗时汇总。DuckDB 可分别选择查询总时间和算子耗时等指标。SQLite 提供扫描统计接口，供应用查看单次语句各循环的计数。 [PostgreSQL EXPLAIN](https://www.postgresql.org/docs/18/sql-explain.html) · [DuckDB 性能分析](https://duckdb.org/docs/2.0/dev/profiling) · [SQLite 扫描统计](https://sqlite.org/c3ref/stmt_scanstatus.html)

本项目的文本和 JSON 计划也分别控制这两类输出。计划耗时从解析内层语句开始，到执行计划就绪为止。PostgreSQL 的计划计时范围和输出字段有差异。 [用法](MANUAL.md#explain-summary) · [测试报告](test-report.md#explain-summary-20261128)

## 2026-11-28 · 按需要采集行数和耗时

PostgreSQL 18.6 分别为行数和节点计时启用统计，并保留整个语句的用时。DuckDB 可通过 `tracked_metrics` 选择详细记录哪些指标。SQLite 在编译时启用语句扫描统计接口后，可读取循环数、访问行数等指标。 [PostgreSQL 计划分析](https://raw.githubusercontent.com/postgres/postgres/REL_18_6/src/backend/commands/explain.c) · [DuckDB 性能分析](https://duckdb.org/docs/2.0/dev/profiling) · [SQLite 扫描统计](https://sqlite.org/c3ref/stmt_scanstatus.html)

这一版让普通 SQL 省去执行步骤的耗时和行数。`EXPLAIN ANALYZE` 的 `TIMING OFF` 保留实际行数，`TIMING ON` 显示耗时。后续版本补上了独立的 `SUMMARY`。 [测试报告](test-report.md#explain-timing-20261128)

## 2026-11-28 · 查看直接列出的数据读了几行

PostgreSQL 允许对 `VALUES` 使用 `EXPLAIN`。加上 `ANALYZE` 会执行语句并显示各步骤的实际行数。DuckDB 的 `EXPLAIN ANALYZE` 也执行查询并报告各步骤生成的行数。SQLite 的 `EXPLAIN QUERY PLAN` 提供计划结构。 [PostgreSQL EXPLAIN](https://www.postgresql.org/docs/18/sql-explain.html) · [DuckDB EXPLAIN ANALYZE](https://duckdb.org/docs/2.0/guides/meta/explain_analyze.html) · [SQLite EXPLAIN QUERY PLAN](https://sqlite.org/eqp.html)

本项目用实际执行的 `ValuesScan` 报告基础输入行数。文本和 JSON 都能查看 `LIMIT` 与 `OFFSET` 下的实际读取行数。输出采用本项目的字段和节点结构。 [用法](MANUAL.md#explain-values) · [测试报告](test-report.md#explain-values-20261128)

## 2026-11-28 · 限制 `VALUES` 的返回行数

PostgreSQL 分开执行行数限制和 `VALUES` 扫描。扫到一行时才求出这一行的值，可能求值的行包括 `OFFSET` 跳过的行。SQLite 在普通 `SELECT` 中提供 `LIMIT` 和 `OFFSET`，独立 `VALUES` 语法限制直接附加 `LIMIT`。DuckDB 也把行数限制作为结果修饰。 [PostgreSQL VALUES 扫描](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/executor/nodeValuesscan.c#L131) · [PostgreSQL 行数限制](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/executor/nodeLimit.c) · [SQLite VALUES](https://www.sqlite.org/lang_select.html#the_values_clause) · [DuckDB 行数限制](https://duckdb.org/docs/current/sql/query_syntax/limit)

本项目可在无排序的独立 `VALUES` 中直接读取整型、布尔和已确定为 `text` 的字面值。查询含常量运算、函数、排序或需要计算的行数时，沿用相应执行路径。 [测试报告](test-report.md#literal-values-limit-20261128) · [性能报告](performance-report-2026-10-30.md#literal-values-limit-cost-20261128)

## 2026-11-28 · `VALUES` 的文字类型选择

PostgreSQL 按列选择共同类型，未知类型的字符串和空值在整列都未定型时采用内置 `text`。SQLite 用类型亲和性表达列偏好的存储类型。DuckDB 在集合运算等场景自动选择可以容纳多个输入的类型。 [PostgreSQL 类型选择](https://www.postgresql.org/docs/18/typeconv-union-case.html) · [SQLite 类型亲和性](https://www.sqlite.org/datatype3.html#type_affinity) · [DuckDB 类型转换](https://duckdb.org/docs/stable/sql/data_types/typecasting#combination-casting)

本项目在分析 `VALUES` 时确定内置文字类型，直接保留已解码的字符串和空值。同名枚举及带值计算的转换继续使用各自的类型规则。 [协议与恢复](test-report.md#values-text-literals-20261128) · [性能报告](performance-report-2026-10-30.md#values-text-literals-cost-20261128)

## 2026-11-28 · `VALUES` 中的函数和行锁

PostgreSQL 根据表达式在语句中的位置检查聚合、`GROUPING` 和窗口函数。行锁检查位于普通 `VALUES` 的列与排序分析之后。SQLite 允许窗口函数用于 `SELECT` 的结果列和排序。DuckDB 还允许在 `QUALIFY` 中使用窗口函数。 [PostgreSQL 聚合与窗口检查](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/parser/parse_agg.c#L451) · [PostgreSQL 行锁检查](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/parser/analyze.c#L1606) · [SQLite 窗口函数](https://www.sqlite.org/windowfunctions.html) · [DuckDB 窗口函数](https://www.duckdb.org/docs/current/sql/functions/window_functions)

本项目在分析独立查询和插入行时检查真实的函数类型，独立子查询仍按自己的语句分析。`FOR READ ONLY` 按只读语法处理，实际行锁会在分析阶段拒绝。 [测试报告](test-report.md#values-placement-20261128)

## 2026-11-28 · 直接返回几行数据

PostgreSQL 18.6 在确定 `VALUES` 的列类型后逐列确定共同的文字比较规则。显式规则发生冲突时直接报错。SQLite 把多行 `VALUES` 视为一组通过 `UNION ALL` 合并的表达式，并限制在该语法后直接加 `ORDER BY` 或 `LIMIT`。DuckDB 支持独立运行 `VALUES`、在 `FROM` 中读取，以及用它向表里插入数据。 [PostgreSQL 18.6 实现](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/parser/analyze.c#L1517) · [SQLite VALUES](https://www.sqlite.org/lang_select.html#the_values_clause) · [DuckDB VALUES](https://duckdb.org/docs/stable/sql/query_syntax/values)

本项目把独立 `VALUES` 交给已经处理带排序和行数限制的查询路径，避免为每个表达式重新拼出并解析一条转换语句。2,048 行的算术与类型转换测试中，耗时中位数较旧版下降约 42%–44%，PostgreSQL 18.6 的耗时仍更低。 [测试报告](test-report.md#standalone-values-20261128) · [性能报告](performance-report-2026-10-30.md#standalone-values-cost-20261128)

## 2026-11-28 · 复用文字排序比较器

PostgreSQL 为文字排序使用专用比较函数，部分规则还可使用缩短的排序键。SQLite 可以利用已有索引的顺序减少排序。DuckDB 将排序列转换成可比较的字节，文字键可先编码前缀。本项目复用区域比较器，直接读取已有文字，保留完整文字用于排序和并列判断。 [PostgreSQL 18.6 实现](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/utils/adt/varlena.c) · [SQLite 排序优化](https://www.sqlite.org/optoverview.html#order_by_optimizations) · [DuckDB 排序研究](https://duckdb.org/pdf/ICDE2023-kuiper-muehleisen-sorting.pdf) · [性能报告](performance-report-2026-10-30.md#text-sort-comparison-cost-20261128)

## 2026-11-28 · 合并查询使用共同的文字排序规则

PostgreSQL 按输出位置为集合运算确定共同的排序规则。`UNION ALL` 遇到两条不同的隐式规则时可以继续，在后续排序时才需要确定规则。SQLite 在复合查询的去重中按对应列选择规则，对后缀 `COLLATE` 的优先级处理不同。DuckDB 默认按字节排列字符串，也提供忽略大小写、重音和按语言排序的规则。 [PostgreSQL 18.6 实现](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/parser/analyze.c#L2160) · [SQLite 复合查询](https://www.sqlite.org/lang_select.html#compound_select_statements) · [DuckDB 排序规则](https://duckdb.org/docs/1.5/sql/expressions/collations)

本项目让集合列的类型和规则一起确定。按字节排序的普通字符串和定长字符可直接比较，系统区域排序沿用已有比较器。 [测试报告](test-report.md#set-collation-20261128) · [性能报告](performance-report-2026-10-30.md#set-collation-cost-20261128)

## 2026-11-28 · 在合并结果里继续查询

PostgreSQL 用括号把子查询放在 `FROM` 中，并允许为结果和各列指定别名。SQLite 可以把符合条件的子查询展开到外层，也可以逐行交付结果。DuckDB 支持把 `SELECT` 和 `VALUES` 用作查询来源，也会在满足条件时把筛选提前到读表处。本项目复用已有合并执行器。外层顺序读取合并结果时，可以省去一份中间结果。 [PostgreSQL 子查询](https://www.postgresql.org/docs/18/queries-table-expressions.html#QUERIES-SUBQUERIES) · [SQLite 子查询优化](https://www.sqlite.org/optoverview.html#subquery_flattening) · [DuckDB 查询来源](https://duckdb.org/docs/current/sql/statements/select) · [DuckDB 筛选下推](https://duckdb.org/2024/11/14/optimizers#filter-pull-up--filter-pushdown) · [本项目测试](test-report.md#derived-set-query-20261128)

## 2026-11-28 · 合并括号里的查询结果

PostgreSQL 可以用括号指定 `ORDER BY` 和 `LIMIT` 作用于哪一组。SQLite 把复合查询的排序与行数限制写在整体末尾。DuckDB 的普通 `UNION ALL` 按列的位置合并并保留重复行，也提供按列名合并的写法。本项目在受测表达式中识别括号里的 SQL 查询，按括号范围处理排序、行数限制和结果合并。 [PostgreSQL](https://www.postgresql.org/docs/18/queries-union.html) · [SQLite](https://www.sqlite.org/lang_select.html#compound_select_statements) · [DuckDB](https://duckdb.org/docs/current/sql/query_syntax/setops) · [本项目测试](test-report.md#parenthesized-subquery-20261128)

## 2026-11-28 · 与查询返回的一行比较

PostgreSQL 允许把一组值与子查询返回的一行按列比较，第二行出现时会报错。SQLite 也支持用返回多列的子查询作行比较。DuckDB 的标量子查询会检查只能返回一个结果，也有把相关子查询改写为连接的优化。本项目以已有的逐行执行器读取结果。与外层行无关的子查询在同一次执行中共用一份结果，相关子查询按当前外层行读取。 [PostgreSQL 子查询](https://www.postgresql.org/docs/18/functions-subquery.html#FUNCTIONS-SUBQUERY-ROWCOMPARE) · [SQLite 行值](https://www.sqlite.org/rowvalue.html) · [DuckDB 子查询](https://duckdb.org/2023/05/26/correlated-subqueries-in-sql) · [本项目测试](test-report.md#direct-row-subquery-20261128)

## 2026-11-28 · 直接比较整数

PostgreSQL 的整数比较函数直接比较有符号值，支持 32 位与 64 位整数互比。SQLite 的虚拟机在两个值均为整数时直接读取其中的整数。DuckDB 按物理类型选择批量比较函数。本项目在已确认两侧类型后直接比较整数，使用完整的十进制输入，保持大整数的精度。 [PostgreSQL 整数比较](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/utils/adt/int8.c) · [SQLite 比较指令](https://github.com/sqlite/sqlite/blob/master/src/vdbe.c) · [DuckDB 批量比较](https://github.com/duckdb/duckdb/blob/main/src/common/vector_operations/comparison_operators.cpp) · [本项目性能报告](performance-report-2026-10-30.md#prepared-integer-comparison-cost-20261128)

## 2026-11-28 · 用多列查找匹配的行

PostgreSQL 的多列 `IN` 按字段匹配。查到完全相等的行便可判真，只有仍可能相等的行含空值时才会返回空值。对独立且适合构建哈希表的子查询，PostgreSQL 可用哈希查找完整匹配，并额外检查可能因空值而无法定论的行。SQLite 也根据各字段的相等及空值情况判断整行是否匹配。DuckDB 可以把引用外层数据的子查询改写为连接。本项目按需读取并保留已经读过的独立子查询行。引用外层数据的子查询按照当前外层行重新读取。 [PostgreSQL 子查询](https://www.postgresql.org/docs/18/functions-subquery.html) · [PostgreSQL 执行器](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/executor/nodeSubplan.c) · [SQLite 多列比较](https://www.sqlite.org/rowvalue.html#row_value_in_operators) · [DuckDB 相关子查询](https://duckdb.org/2023/05/26/correlated-subqueries-in-sql)

## 2026-11-28 · 检查查询是否返回数据

PostgreSQL 的 `EXISTS` 通常读到第一条结果就可以停止。用单个值做 `IN` 比较时，子查询必须只有一列，找不到匹配值时仍要考虑空值。SQLite 也按是否读到行来判断 `EXISTS`。DuckDB 能把引用外层列的子查询改写为连接，减少对同一份数据的重复读取。本项目把 `EXISTS (TABLE …)` 和单列 `IN (TABLE …)` 接入已有的逐行查询执行路径。 [PostgreSQL 子查询](https://www.postgresql.org/docs/18/functions-subquery.html) · [SQLite 表达式](https://www.sqlite.org/lang_expr.html#the_exists_operator) · [DuckDB 相关子查询](https://duckdb.org/2023/05/26/correlated-subqueries-in-sql) · [本项目测试](test-report.md#table-query-expressions-20261128)

## 2026-11-28 · 直接查询表的所有列

PostgreSQL 用 `TABLE relation` 简写 `SELECT * FROM relation`。DuckDB 提供以 `FROM` 开头的语法，省略 `SELECT` 时读取所有列。SQLite 在 `SELECT` 的结果列中使用 `*` 读取所有列。本项目让 `TABLE` 与已经绑定列类型的查询共用执行器，可用于普通查询、`WITH`、派生表、集合运算和写入来源。行锁和部分表达式子查询仍有差距。 [PostgreSQL 查询语法](https://www.postgresql.org/docs/18/sql-select.html) · [DuckDB FROM 语法](https://duckdb.org/docs/stable/sql/query_syntax/from) · [SQLite SELECT](https://www.sqlite.org/lang_select.html) · [测试报告](test-report.md#table-query-root-20261128)

## 2026-11-28 · 减少等待备份文件写入的时间

PostgreSQL 的 `pg_basebackup` 默认递归同步备份文件，在 Linux 上也可按文件系统同步。SQLite 的回滚日志保存将修改的页，DuckDB 会按列和批次管理数据版本。PostgreSQL 普通刷新物化视图时可以切换表文件。本项目的内部回滚备份以 16 个文件为起点并行复制或校验文件，逐个同步，全部完成后才发布目录。刷新物化视图仍依赖整库恢复点。 [PostgreSQL 备份](https://www.postgresql.org/docs/18/app-pgbasebackup.html) · [PostgreSQL 刷新实现](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/commands/matview.c) · [SQLite 回滚日志](https://www.sqlite.org/atomiccommit.html) · [DuckDB 事务版本](https://duckdb.org/2024/10/30/analytics-optimized-concurrent-transactions) · [本项目的性能报告](performance-report-2026-10-30.md#ddl-backup-parallel-cost-20261128)

## 2026-11-28 · 读取整张表和刷新物化视图

PostgreSQL 允许用 `TABLE` 读取表的所有列，普通刷新会将结果写入临时表，再切换物化视图的表文件。SQLite 和 DuckDB 的 `CREATE TABLE AS SELECT` 也能把查询结果写入表。SQLite 的回滚日志保留改动页的旧内容。 [PostgreSQL TABLE 语法](https://www.postgresql.org/docs/18/sql-select.html) · [PostgreSQL 刷新实现](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/commands/matview.c) · [SQLite 建表](https://www.sqlite.org/lang_createtable.html#as_select_statements) · [SQLite 回滚日志](https://www.sqlite.org/atomiccommit.html) · [DuckDB 建表](https://duckdb.org/docs/stable/sql/statements/create_table)

本项目在创建物化视图时把 `TABLE` 转成等价的 `SELECT` 定义。普通刷新只有在填充状态改变时才保存对应的关系目录。现有清表恢复会将旧文件放回原位置，刷新后还需要处理随后写入的行及索引，因此刷新仍保留整库恢复点。并发刷新仍待支持。 [测试报告](test-report.md#matview-table-query-20261128) · [性能报告](performance-report-2026-10-30.md#matview-table-query-cost-20261128)

## 2026-11-28 · 跳过已有的物化视图

PostgreSQL 支持 `CREATE MATERIALIZED VIEW IF NOT EXISTS`，同名关系存在时给出提示。SQLite 和 DuckDB 的建表命令也有 `IF NOT EXISTS`。 [PostgreSQL 物化视图](https://www.postgresql.org/docs/18/sql-creatematerializedview.html) · [SQLite 建表](https://www.sqlite.org/lang_createtable.html) · [DuckDB 建表](https://duckdb.org/docs/lts/sql/statements/create_table)

本项目按 PostgreSQL 18.6 的顺序先核对查询引用，再判断是否跳过。跳过时不执行查询，也不复制数据库。物化视图普通刷新在核对保存的列类型之后再准备备份。 [测试报告](test-report.md#matview-ddl-preflight-20261128) · [性能报告](performance-report-2026-10-30.md#matview-ddl-preflight-cost-20261128)

## 2026-11-28 · 同一批写入复用表结构

PostgreSQL 18.6 刷新物化视图时先打开目标关系，再让整次写入共用该关系和批量插入状态。SQLite 把一个 SQL 命令编译成一个字节码程序。DuckDB 的批量写入接口可以直接提交一批数据。 [PostgreSQL 源码](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/commands/matview.c) · [SQLite 架构](https://www.sqlite.org/arch.html) · [DuckDB 批量写入接口](https://duckdb.org/docs/stable/clients/c/appender)

本项目让受独占锁保护的物化视图写入复用已核实的表结构，并在同一条命令内复用可见数据范围。数据页、索引和日志仍通过现有的逐行写入路径处理。 [测试报告](test-report.md#matview-write-metadata-20261128) · [性能报告](performance-report-2026-10-30.md#matview-write-metadata-cost-20261128)

## 2026-11-28 · 创建和刷新物化视图时共用恢复点

PostgreSQL 18.6 会把刷新的行写进临时表，并复用批量插入状态。普通刷新再切换表文件。SQLite 的 `CREATE TABLE AS SELECT` 在一次命令内填入查询结果。DuckDB 的批量写入接口使用连接的事务。 [PostgreSQL 源码](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/commands/matview.c) · [SQLite 建表](https://www.sqlite.org/lang_createtable.html#as_select_statements) · [DuckDB 批量写入](https://duckdb.org/docs/current/data/appender)

本项目保留现有的整句恢复方式，让整批写入共用该命令的恢复点。每行仍使用普通存储写入，保留约束、索引和日志记录。 [测试报告](test-report.md#matview-populate-20261128) · [性能报告](performance-report-2026-10-30.md#matview-populate-cost-20261128)

## 2026-11-28 · 保存带计算列的查询结果

PostgreSQL 物化视图从定义查询得出列名和类型，刷新时重跑保存的查询。SQLite 的 `CREATE TABLE AS SELECT` 也用结果列名，并按表达式的类型亲和性决定列类型。DuckDB 的同类建表语句也能复制查询确定的列名和类型。 [PostgreSQL 物化视图](https://www.postgresql.org/docs/18/sql-creatematerializedview.html) · [PostgreSQL 刷新](https://www.postgresql.org/docs/18/sql-refreshmaterializedview.html) · [SQLite 建表](https://www.sqlite.org/lang_createtable.html#as_select_statements) · [DuckDB 建表](https://duckdb.org/docs/sql/statements/create_table)

本项目让物化视图使用带类型的查询结果。创建时逐行写入，刷新沿用可回滚的替换方式。已与 PostgreSQL 18.6 对照计算列、模式查找和刷新失败。对底表改名或改列的完整依赖维护、普通查询响应中的准确列来源和并发刷新仍有差距。 [测试报告](test-report.md#matview-projection-20261128) · [性能报告](performance-report-2026-10-30.md#matview-projection-cost-20261128)

## 2026-11-28 · 合并可以读取预先定义的视图

PostgreSQL 允许用表、视图以及查询结果作为 `MERGE` 来源，并规定未填充的物化视图不能读。DuckDB 的 `MERGE` 接受查询来源，SQLite 的 `UPDATE FROM` 可以从其他表或派生查询提供更新值。 [PostgreSQL MERGE](https://www.postgresql.org/docs/18/sql-merge.html) · [PostgreSQL CREATE MATERIALIZED VIEW](https://www.postgresql.org/docs/18/sql-creatematerializedview.html) · [DuckDB MERGE](https://duckdb.org/docs/2.0/sql/statements/merge_into.html) · [SQLite UPDATE FROM](https://www.sqlite.org/lang_update.html)

本项目复用现有的带类型查询执行器读取普通视图和物化视图，先取得整批来源行，再开始写入。带 `GROUP BY` 的来源查询仍待支持。4,096 行目标和 16 行来源时，直接读取视图的中位耗时为 9.71 毫秒，手写同一来源查询为 9.51 毫秒，PostgreSQL 18.6 直接读取视图为 0.45 毫秒。 [测试报告](test-report.md#merge-view-source-20261128) · [性能报告](performance-report-2026-10-30.md#merge-view-source-cost-20261128)

## 2026-11-28 · 合并的返回结果可包含整个来源行

PostgreSQL 支持 `RETURNING s.*`，不加别名的 `*` 按来源、目标的顺序展开。SQLite 的 `RETURNING *` 展开被修改的表，DuckDB 的 `MERGE` 示例也使用星号返回目标表列。 [PostgreSQL MERGE](https://www.postgresql.org/docs/18/sql-merge.html) · [SQLite RETURNING](https://sqlite.org/lang_returning.html) · [DuckDB MERGE](https://duckdb.org/docs/2.0/sql/statements/merge_into.html)

本项目已对齐受支持来源的星号展开顺序，包括重复列名、目标和来源同名列以及没有来源行时的空值。来源列在语句开始时确定，直接按位置返回，无需逐行重新分析每一列。 [测试报告](test-report.md#merge-returning-star-20261128) · [性能报告](performance-report-2026-10-30.md#merge-returning-star-cost-20261128)

## 2026-11-28 · 合并时先用少量列筛选

PostgreSQL 可把筛选放进扫描节点，减少向上层交付的行数。SQLite 可把安全的筛选条件推入子查询，减少产生的中间行。DuckDB 会尽早应用筛选并缩小需要读取的列集合。 [PostgreSQL 执行计划](https://www.postgresql.org/docs/18/using-explain.html) · [SQLite 条件下推](https://www.sqlite.org/optoverview.html#the_predicate_push_down_optimization) · [DuckDB 条件和列下推](https://duckdb.org/2022/09/30/postgres-scanner)

本项目把来源整数键整理成集合，扫描目标表时使用记录自己的空值标记和整数值，先筛掉确定不匹配的记录。扫描仍核对目标表里各行的可见性。支持的条件、来源和写入方式见测试报告。 [测试报告](test-report.md#merge-heap-filter-20261128) · [性能报告](performance-report-2026-10-30.md#merge-heap-filter-cost-20261128)

## 2026-11-28 · 合并少量记录时使用普通整数索引

PostgreSQL 可把外侧记录的值作为内侧索引扫描的查找键，并比较顺序扫描、索引扫描及不同连接方式的成本。SQLite 的连接使用嵌套循环，也会为内侧选择合适的索引。DuckDB 可用哈希连接生成的动态筛选条件，在匹配稀疏时查找单列 ART 索引。 [PostgreSQL 查询规划](https://www.postgresql.org/docs/18/planner-optimizer.html) · [SQLite 查询优化](https://www.sqlite.org/optoverview.html#joins) · [DuckDB 索引](https://duckdb.org/docs/2.0/guides/performance/indexing.html#art-index-scans)

本项目把来源中的等值整数键排序去重，批量查找普通单列 B-tree，再确认候选行的可见性、实际键值和完整 `ON`。当前按键数、候选页和内存预算限制探查范围。更广的索引类型、连接规划和跨事务快照索引仍有差距。 [测试报告](test-report.md#merge-secondary-keys-20261128) · [性能报告](performance-report-2026-10-30.md#merge-secondary-keys-cost-20261128)

## 2026-11-28 · 等待行锁后重新决定合并动作

PostgreSQL 在 `READ COMMITTED` 下跟到已提交的目标行版本，从第一条适用的 `WHEN` 重新检查。如果匹配关系消失，可能分别执行两个未匹配分支。SQLite 将写入交给单个写入者，WAL 模式下过时的读取快照转成写入时可能返回 `SQLITE_BUSY_SNAPSHOT`。DuckDB 对同一行使用乐观并发控制，冲突时会报告事务错误。 [PostgreSQL 事务隔离](https://www.postgresql.org/docs/18/transaction-iso.html) · [SQLite 隔离](https://sqlite.org/isolation.html) · [DuckDB 并发](https://duckdb.org/docs/current/connect/concurrency)

PostgreSQL 把目标行的存储位置和来源列一起交给 `MERGE` 执行器，因此内容完全相同的记录可以各自修改。同一目标行被重复修改则报错。SQLite 普通表通常有独立的内部行号。DuckDB 允许无主键表用自定义条件执行 `MERGE`。 [PostgreSQL 执行器](https://www.postgresql.org/docs/18/executor.html) · [PostgreSQL MERGE](https://www.postgresql.org/docs/18/sql-merge.html) · [SQLite rowid](https://www.sqlite.org/rowidtable.html) · [DuckDB MERGE](https://duckdb.org/docs/2.0/sql/statements/merge_into)

本项目用目标行的存储位置关联写入及 `RETURNING` 的来源值，现已覆盖当前格式、未开启行级限制的无主键普通持久表。跟随新版本后，即使两行变成相同内容，也能分别更新或删除。分区及应用行级规则的表仍有未覆盖情形。 [测试报告](test-report.md#merge-unkeyed-target-20261128) · [性能报告](performance-report-2026-10-30.md#merge-unkeyed-target-cost-20261128)

## 2026-11-28 · 用查询结果更新已有记录

PostgreSQL 18 的 `MERGE` 可以从子查询取一行给一组列赋值。零行写入 SQL 空值，多行会报错。SQLite 的普通 `UPDATE` 可以使用同宽的行子查询，其查询表达式在有结果时使用首行。DuckDB 的标量子查询默认会拒绝多行结果。 [PostgreSQL MERGE](https://www.postgresql.org/docs/18/sql-merge.html) · [SQLite 子查询表达式](https://www.sqlite.org/lang_expr.html#subquery_expressions) · [DuckDB 子查询](https://duckdb.org/docs/lts/sql/expressions/subqueries)

本项目用查询规划器读取带类型的结果，只需读到第二行就能发现多行错误。引用外层行时，为每个选中目标重新传入旧值和来源值。无外层引用的子查询只在分支首次执行时读取一次。带行锁、递归以及更广的子查询计划仍待支持。 [测试报告](test-report.md#merge-assignment-query-20261128) · [性能报告](performance-report-2026-10-30.md#merge-assignment-query-cost-20261128)

## 2026-11-28 · 合并时给一组列赋值

PostgreSQL 18 的 `MERGE` 支持用括号中的值、`ROW(...)` 或返回单行的子查询更新一组列。SQLite 的普通 `UPDATE` 也支持用一组值或子查询更新多列，并在写入前取齐各项。DuckDB 的普通 `UPDATE` 提供按 `FROM` 连接或子查询取值的写法。 [PostgreSQL MERGE](https://www.postgresql.org/docs/18/sql-merge.html) · [SQLite 行值](https://www.sqlite.org/rowvalue.html#row_values_in_update_statements) · [DuckDB UPDATE](https://duckdb.org/docs/lts/sql/statements/update)

每个更新分支在语句开始时确定目标列，每行复用同一份修改前的数据来计算各项。 [测试报告](test-report.md#merge-row-assignment-20261128) · [性能报告](performance-report-2026-10-30.md#merge-row-assignment-cost-20261128)

## 2026-11-28 · 合并时将已有列改回默认值

PostgreSQL 18 支持在 `MERGE` 的更新分支中将单列改回默认值。自动编号列会取下一个编号，生成列按更新后的行计算。SQLite 的普通 `UPDATE` 对同一行先计算各项右侧表达式，再修改列值。DuckDB 的 `MERGE` 支持用多个条件选择更新或删除分支，并检查同一目标行被重复修改的情况。 [PostgreSQL MERGE](https://www.postgresql.org/docs/18/sql-merge.html) · [PostgreSQL UPDATE](https://www.postgresql.org/docs/18/sql-update.html) · [SQLite UPDATE](https://www.sqlite.org/lang_update.html) · [DuckDB MERGE](https://duckdb.org/docs/stable/sql/statements/merge_into)

本项目复用普通 `UPDATE` 的默认值解析，语句开始时准备表达式，锁定待更新的行后按行计算。其他赋值读取修改前的数据。 [测试报告](test-report.md#merge-update-default-20261128) · [性能报告](performance-report-2026-10-30.md#merge-update-default-cost-20261128)

## 2026-11-28 · 在合并的插入分支使用默认值

PostgreSQL 省略插入列名时，按表的列顺序匹配提供的值，并为剩余列补值。其 `MERGE` 插入分支支持逐列 `DEFAULT`、整行 `DEFAULT VALUES` 以及两种身份列覆盖选项。SQLite 的普通插入支持 `DEFAULT VALUES`。DuckDB 的普通插入支持按位置或名称填入值，合并还提供按来源行或列名插入的写法。 [PostgreSQL MERGE](https://www.postgresql.org/docs/18/sql-merge.html) · [PostgreSQL INSERT](https://www.postgresql.org/docs/18/sql-insert.html) · [SQLite INSERT](https://www.sqlite.org/lang_insert.html) · [DuckDB INSERT](https://duckdb.org/docs/current/sql/statements/insert) · [DuckDB MERGE](https://duckdb.org/docs/1.5/sql/statements/merge_into)

本项目把缺省列交给现有写入流程计算默认值、自动编号和生成列。每个插入分支保留自己的覆盖方式。 [测试报告](test-report.md#merge-insert-actions-20261128) · [性能报告](performance-report-2026-10-30.md#merge-insert-actions-cost-20261128)

## 2026-11-28 · 按主键查找需要合并的目标行

PostgreSQL 可以把连接外侧的键传给内侧的索引扫描。用 PostgreSQL 18.6 查看本轮的 `MERGE` 计划，1,024 行目标与一行来源、4,096 行目标与 16 行来源都使用循环连接和目标主键索引。4,096 行目标与 256 行来源选择扫描和哈希连接。SQLite 可以按索引在循环连接内查找行。DuckDB 的连接可以把动态过滤条件传给扫描，在只需找少量行时使用单列索引。 [PostgreSQL 连接计划](https://www.postgresql.org/docs/18/using-explain.html) · [SQLite 连接规划](https://www.sqlite.org/optoverview.html#joins) · [DuckDB 索引扫描](https://duckdb.org/docs/current/guides/performance/indexing)

本项目从实际来源行提取整数键，尝试用同一快照读取目标索引中的候选行，然后检查完整条件。当索引读取无法确认快照或预计触及过多数据页时，沿用目标表扫描。执行中仍使用现有的锁、约束及行版本检查。按成本和表分布在多种连接方案间统一选择仍待实现。 [测试报告](test-report.md#merge-primary-key-20261128) · [性能报告](performance-report-2026-10-30.md#merge-primary-key-cost-20261128)

## 2026-11-28 · 合并和更新统计的时机

PostgreSQL 的自动维护服务会把累计插入、更新、删除行数与随表大小变化的阈值比较。SQLite 的 `PRAGMA optimize` 可以按需触发 `ANALYZE`，并限制分析范围。DuckDB 提供显式 `ANALYZE` 重算用于连接顺序的统计。 [PostgreSQL 自动维护](https://www.postgresql.org/docs/18/routine-vacuuming.html#AUTOVACUUM) · [SQLite ANALYZE](https://www.sqlite.org/lang_analyze.html) · [DuckDB ANALYZE](https://duckdb.org/docs/lts/sql/statements/analyze)

本项目让 `MERGE` 沿用写入后的统计维护规则。达到配置的固定阈值时，目前仍在提交请求内执行分析；随表大小调整阈值、后台分析及完整的查询规划统计还待实现。 [验证范围](test-report.md#merge-auto-analyze-20261128) · [性能报告](performance-report-2026-10-30.md#merge-auto-analyze-cost-20261128)

## 2026-11-28 · 用查询生成合并来源

PostgreSQL 的 `MERGE` 支持用 `SELECT` 或 `VALUES` 生成来源行，再把它们与目标表连接。DuckDB 的 `MERGE INTO` 也接受括号中的 `SELECT`。SQLite 的 `INSERT ... SELECT` 同样允许先由查询生成要写入记录，来源可以含排序、行数限制或集合运算。 [PostgreSQL MERGE](https://www.postgresql.org/docs/18/sql-merge.html) · [DuckDB MERGE INTO](https://duckdb.org/docs/stable/sql/statements/merge_into) · [SQLite INSERT](https://www.sqlite.org/lang_insert.html)

本项目复用带类型的查询计划，在目标表发生修改前取齐来源值。已验证来源列的权限及物理来源编号、来源查询的筛选和左连接。1,024 行目标和 128 行来源的同语句对照中，本项目的中位数为 187.982 毫秒，PostgreSQL 为 1.782 毫秒。 [测试与剩余限制](test-report.md#merge-select-20261128) · [性能报告](performance-report-2026-10-30.md#merge-select-cost-20261128)

## 2026-11-27 · 合并时按整数键找候选

PostgreSQL 将 `MERGE` 的候选行交给常规连接规划器。用本轮的 256/32 和 1,024/128 行整型负载查看 PostgreSQL 18.6 的计划，两种规模均选择哈希连接。DuckDB 也有独立的哈希连接算子。SQLite 使用嵌套循环执行连接，并可选择索引和循环顺序。 [PostgreSQL MERGE](https://www.postgresql.org/docs/18/sql-merge.html#SQL-MERGE-NOTES) · [PostgreSQL 连接计划](https://www.postgresql.org/docs/18/using-explain.html) · [DuckDB 哈希连接](https://github.com/duckdb/duckdb/blob/v1.4.3/src/execution/operator/join/physical_hash_join.cpp) · [SQLite 连接规划](https://www.sqlite.org/optoverview.html#joins)

本项目可在当前可见目标记录上按整数键建立语句内查找表，找到候选后继续判断原条件。查找表在内存中，使用行数及条件成本选取不同连接方式仍待实现。 [功能范围](test-report.md#merge-integer-candidates-20261127) · [性能报告](performance-report-2026-10-30.md#merge-integer-candidate-cost-20261127)

## 2026-11-27 · 直接给出 MERGE 的来源数据

PostgreSQL 18.6 接受查询作为 `MERGE` 来源，在找到匹配后按顺序检查 `WHEN`。DuckDB 同样允许使用查询提供来源数据。SQLite 的 `INSERT ... ON CONFLICT` 在主键或唯一约束冲突时决定是否更新。 [PostgreSQL MERGE](https://www.postgresql.org/docs/18/sql-merge.html) · [DuckDB MERGE](https://duckdb.org/docs/stable/sql/statements/merge_into.html) · [SQLite UPSERT](https://sqlite.org/lang_upsert.html)

本项目通过已有的 `VALUES` 查询执行路径生成来源列及行值，再执行 MERGE 的匹配和写入。返回来源列时沿用实际值、空值和类型信息。完整子查询来源及 PostgreSQL 的其他 MERGE 分支语法仍有待补齐。 [测试报告](test-report.md#merge-values-20261127) · [性能报告](performance-report-2026-10-30.md#merge-values-cost-20261127)

## 2026-11-27 · 批量写入时复用表定义

PostgreSQL 18.6 在初始化写入计划时为目标表准备执行状态，其他会话更改目录时通过共享消息通知缓存失效。SQLite 用随表结构变化的版本号检查预编译语句是否需要重编。DuckDB 的插入执行状态持有已经确定的目标表，以批次输入数据。 [PostgreSQL 写入计划](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/executor/nodeModifyTable.c#L4351) · [PostgreSQL 缓存失效](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/utils/cache/inval.c#L861) · [SQLite 表结构版本](https://www.sqlite.org/fileformat2.html#the_schema_cookie) · [DuckDB 插入执行](https://github.com/duckdb/duckdb/blob/v1.4.3/src/execution/operator/persistent/physical_insert.cpp#L94)

本项目在批量写入的一条语句内沿用已读取的目标表定义。修改列定义、撤销目录变更或换一条命令后会重新核对。写入时仍逐行检查约束、执行触发器、维护索引和写日志。 [测试报告](test-report.md#batch-insert-schema-20261127) · [性能报告](performance-report-2026-10-30.md#batch-insert-schema-cost-20261127)

## 2026-11-27 · 写入新记录时确定其位置

PostgreSQL 18.6 持有缓冲页排他锁，在普通插入时按实际页号和槽号写入记录的位置。SQLite 在 B 树页中安放记录并维护页内槽位。DuckDB 的持久表将一批数据按列追加到行组。 [PostgreSQL 堆写入](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/access/heap/hio.c#L24) · [SQLite B 树写入](https://github.com/sqlite/sqlite/blob/version-3.50.4/src/btree.c#L6991) · [DuckDB 行组追加](https://github.com/duckdb/duckdb/blob/v1.4.3/src/storage/table/row_group.cpp#L783)

本项目选定槽位时填好记录的位置，写入完整的页镜像日志后再更新共享缓冲页。普通表上插入 128 行和 COPY 导入 128 行的中位耗时分别为 59.107 和 54.688 毫秒，PostgreSQL 18.6 分别为 0.677 和 0.498 毫秒。 [测试报告](test-report.md#heap-tuple-insert-20261127) · [性能报告](performance-report-2026-10-30.md#heap-tuple-insert-cost-20261127)

## 2026-11-27 · 同页更新合并日志

PostgreSQL 18.6 记录普通更新时，如果旧行和新行在同一页，只登记一次缓冲页。恢复时据此在同一页重放两处更改。SQLite 的日志以页为单位，读事务选择其快照可见的已提交页。DuckDB 按列维护更新向量，在修改索引所需的列时可以走删除和插入。 [PostgreSQL 更新日志](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/access/heap/heapam.c#L8638) · [PostgreSQL 重放](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/access/heap/heapam_xlog.c#L723) · [SQLite 日志](https://github.com/sqlite/sqlite/blob/version-3.50.4/src/wal.c#L99) · [DuckDB 更新算子](https://github.com/duckdb/duckdb/blob/v1.4.3/src/execution/operator/persistent/physical_update.cpp)

本项目在一份现有格式的页镜像内保存同页更新的两个行版本。普通索引仍维护新行位置。PostgreSQL 的 HOT 另外还可在符合条件时复用已有索引项。 [PostgreSQL HOT](https://www.postgresql.org/docs/18/storage-hot.html) · [测试报告](test-report.md#same-page-update-wal-20261127)

## 2026-11-27 · 更新只读取需要的大字段

PostgreSQL 保存未更改字段的页外引用，更新其他列时可以省去读取和写入页外数据的开销。SQLite 记录更新涉及哪些列，再根据外键和触发器加载它们需要的旧值，并准备新的行记录。DuckDB 可以对指定的列进行更新，在涉及索引的情况下重新插入行。 [PostgreSQL TOAST](https://www.postgresql.org/docs/18/storage-toast.html) · [SQLite 更新代码](https://github.com/sqlite/sqlite/blob/version-3.50.4/src/update.c) · [DuckDB 更新算子](https://github.com/duckdb/duckdb/blob/v1.4.3/src/execution/operator/persistent/physical_update.cpp)

本项目可在普通表更新过程中直接沿用未读取的页外 `text` 引用。范围由筛选、赋值、返回表达式和表结构共同决定。触发器、约束和逻辑复制仍能读取旧值和新值。 [测试报告](test-report.md#projected-update-toast-20261127) · [性能报告](performance-report-2026-10-30.md#projected-update-toast-cost-20261127)

## 2026-11-27 · B 树查找复用缓存节点

PostgreSQL 在持有索引缓冲页时直接对页中的键做二分查找。SQLite 通过 B 树游标读取当前页上的索引记录并比较。DuckDB 的普通持久化索引可使用自适应基数树。 [PostgreSQL 18.6 索引查找](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/access/nbtree/nbtsearch.c#L308) · [SQLite 游标代码](https://github.com/sqlite/sqlite/blob/version-3.50.4/src/btree.c#L5661) · [DuckDB ART](https://duckdb.org/docs/1.4/sql/indexes)

本项目在原有 B 树锁下持有只读缓存节点，写入只复制需要修改的节点。索引文件可由旧版和新版互读。直接调用索引查找时耗时下降，完整 SQL 结果随负载变化，测试中的各项完整 SQL 耗时均高于 PostgreSQL 18.6。 [测试报告](test-report.md#btree-shared-nodes-20261127) · [性能报告](performance-report-2026-10-30.md#btree-shared-node-cost-20261127)

## 2026-11-27 · 更新结果沿用已读取的大字段

PostgreSQL 的 `RETURNING` 取自修改时的记录。DuckDB 在更新算子中收集结果批次，再交给下游。SQLite 先在内存中收集 `RETURNING` 结果，修改完成后逐行交给调用方。 [PostgreSQL RETURNING](https://www.postgresql.org/docs/18/dml-returning.html) · [DuckDB 更新算子](https://github.com/duckdb/duckdb/blob/v1.4.3/src/execution/operator/persistent/physical_update.cpp) · [SQLite 结果处理顺序](https://www.sqlite.org/lang_returning.html#processing_order)

本项目从同一次更新中收集结果。只要大字段沿用了原有存储引用，就可以直接复用已经解码的值。更新执行前仍需读取旧行。 [测试报告](test-report.md#toast-update-result-20261127) · [性能报告](performance-report-2026-10-30.md#toast-update-result-cost-20261127)

## 2026-11-27 · 更新时复用没改动的大字段

PostgreSQL 更新行时通常保留未修改的页外引用，省去重新写入这些值。DuckDB 按列维护更新信息。SQLite 的普通行更新从现有记录取得未指定的列，并构造要写入的新记录。 [PostgreSQL TOAST](https://www.postgresql.org/docs/18/storage-toast.html) · [DuckDB 更新实现](https://github.com/duckdb/duckdb/blob/v1.4.3/src/storage/table/update_segment.cpp) · [SQLite 更新实现](https://github.com/sqlite/sqlite/blob/master/src/update.c)

本项目为行的新旧版本保留同一页外引用，要求关系、列和完整内容一致。普通更新仍会读取原字段。已有回滚和页外清理通过旧行的引用保护仍在使用的值。 [测试报告](test-report.md#toast-update-reuse-20261127) · [性能报告](performance-report-2026-10-30.md#toast-update-reuse-cost-20261127)

## 2026-11-27 · 在一列中保存较大的区间数组

PostgreSQL 允许变长区间数组，并用 TOAST 压缩或分块保存页内放不下的值。DuckDB 的 `LIST` 在一批列数据中为每个列表记录偏移和长度，元素放在子向量中。SQLite 的 B 树会把较大的行内容放进溢出页，通过页号串起来。 [PostgreSQL 数组](https://www.postgresql.org/docs/18/arrays.html) · [PostgreSQL TOAST](https://www.postgresql.org/docs/18/storage-toast.html) · [DuckDB 向量](https://duckdb.org/docs/1.4/clients/c/vector) · [SQLite 溢出页](https://www.sqlite.org/fileformat2.html#cell_payload_overflow_pages)

本项目沿用现有的页外分块存储，解除六种内置区间数组的 1,024 字节写入限制。更新需要检查整行时，沿用读取页外值时的 32 位偏移来定位字段。 [测试报告](test-report.md#range-array-storage-20261127) · [性能报告](performance-report-2026-10-30.md#range-array-storage-cost-20261127)

## 2026-11-27 · 给一组区间排序

PostgreSQL 18.6 比较区间时先处理空区间，再按起点和终点依次比较。遇到相同的端点值时，再区分包含与排除。SQLite 比较行值时从左到右处理各项，DuckDB 比较结构体时也逐项处理。它们的行或结构体比较可以表达先比起点再比终点的顺序。区间本身的无界、空、包含端点等状态还需要单独编码。 [PostgreSQL 区间比较](https://www.postgresql.org/docs/18/functions-range.html) · [PostgreSQL 18.6 源码](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/utils/adt/rangetypes.c#L1252) · [SQLite 行值比较](https://www.sqlite.org/rowvalue.html#row_value_comparisons) · [DuckDB 结构体比较](https://duckdb.org/docs/1.4/sql/data_types/struct#comparison-and-ordering)

本项目在 `array_sort` 中为六种内置区间预先解释两个端点，排序时复用这些值。客户端可以读取和传入二进制区间及区间数组。 [测试报告](test-report.md#array-range-sort-20261127) · [性能报告](performance-report-2026-10-30.md#array-range-sort-cost-20261127)

## 2026-11-27 · 给数组里的值排序

PostgreSQL 18 的 `array_sort` 按元素类型排序，多维数组以第一层子数组为单位。本项目沿用这些规则，常用数值类型会先转换排序键，比较时可重复使用转换结果。DuckDB 的 `list_sort` 用参数选择顺序和空值位置。SQLite 可以用 `json_each` 展开 JSON 数组，排序后再用 `json_group_array` 收集。 [PostgreSQL 18.6 源码](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/utils/adt/array_userfuncs.c#L1886) · [DuckDB 列表排序](https://duckdb.org/docs/1.4/sql/functions/list#list_sortlist-col1-col2) · [SQLite JSON 函数](https://www.sqlite.org/json1.html#jeach)

这一轮覆盖常用数值、文字和日期等元素。区间数组的支持见后续更新。 [测试报告](test-report.md#array-sort-20261127) · [性能报告](performance-report-2026-10-30.md#array-sort-cost-20261127)

## 2026-11-27 · 用同一个值填满数组

PostgreSQL 的 `array_fill` 根据第一个值确定元素类型，随后检查各维度的长度和起始下标。本项目沿用这些规则，重复内容只格式化一次，再写入数组。DuckDB 用 `list_resize` 调整列表长度并填入新增元素。SQLite 的 `json_array` 接收要放入数组的各个值。 [PostgreSQL 18.6 源码](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/utils/adt/arrayfuncs.c#L5774) · [DuckDB 列表函数](https://duckdb.org/docs/current/sql/functions/list#list_resizelist-size-value) · [SQLite JSON 数组](https://www.sqlite.org/json1.html#jarray)

文字和整数等常用元素现在复用同一次类型转换。实测完整数组查询从约 2.06 秒降到 23.36 毫秒，PostgreSQL 同一查询的中位耗时为 8.95 毫秒。 [性能报告](performance-report-2026-10-30.md#array-fill-reuse-cost-20261127)

PostgreSQL 的 `cardinality` 用数组记录的各维长度计算总个数。DuckDB 的 `length(list)` 返回列表长度，SQLite 的 `json_array_length` 返回指定 JSON 数组的直接元素数。本项目在直接统计 `array_fill` 生成的数组时，可从已检查的维度直接得到总个数。 [PostgreSQL 18.6 源码](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/utils/adt/arrayfuncs.c#L1693) · [DuckDB 列表函数](https://duckdb.org/docs/lts/sql/functions/list) · [SQLite JSON 数组长度](https://www.sqlite.org/json1.html#jarraylen)

## 2026-11-27 · 日志位置数组

PostgreSQL 18.6 的 `pg_lsn[]` 逐元素比较日志位置。元素相等时，再比较数组的维度和下标。二进制格式带有数组维度和元素类型编号，每个日志位置占 8 字节。本项目沿用这一数组表示和比较规则。SQLite 可以把一组值保存在 JSON 数组中，DuckDB 的 `LIST` 也按元素顺序比较。 [PostgreSQL 类型目录](https://github.com/postgres/postgres/blob/REL_18_6/src/include/catalog/pg_type.dat) · [PostgreSQL 数组源码](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/utils/adt/arrayfuncs.c) · [SQLite JSON 数组](https://www.sqlite.org/json1.html#jarray) · [DuckDB 列表比较](https://duckdb.org/docs/current/sql/data_types/list#comparison-and-ordering) · [测试报告](test-report.md#wal-position-array-20261127)

## 2026-11-27 · 名称类型的转换与传参

PostgreSQL 18.6 对内置 `name` 的文本输入保留不超过 63 字节的完整字符，二进制输入超长时则报错。SQLite 和 DuckDB 的普通文字类型没有这种定长名称规则。本项目将同样的区分用于显式文字转换及客户端 `name`、`name[]` 参数。 [PostgreSQL 名称输入源码](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/utils/adt/name.c#L49) · [SQLite 字符串类型](https://www.sqlite.org/datatype3.html#determination_of_column_affinity) · [DuckDB 文字类型](https://duckdb.org/docs/current/sql/data_types/text) · [测试报告](test-report.md#name-input-20261127)

## 2026-11-27 · 日志位置的显式类型转换

PostgreSQL 18.6 在日志位置与文字类型之间使用类型的输入和输出函数。日志位置在输出时统一使用大写十六进制。转换到其他类型需要有明确的转换关系。SQLite 的转换由目标类型的存储类决定，DuckDB 的文字转换则交由目标类型解析。本项目补齐 `pg_lsn` 标量与文字类型之间的显式转换，使用同一规则判断常量、表列、空值和客户端参数。 [PostgreSQL 类型转换源码](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/parser/parse_coerce.c#L3272) · [SQLite 类型转换](https://www.sqlite.org/lang_expr.html#castexpr) · [DuckDB 类型转换](https://duckdb.org/docs/current/sql/data_types/typecasting) · [测试报告](test-report.md#wal-position-cast-20261127)

## 2026-11-27 · 二进制数值保留小数位

PostgreSQL 18.6 将精确数值分成每组四位十进制数字传输，并单独记录显示小数位数。读取时先验证每组，超出显示小数位的部分会被截掉。SQLite 的十进制扩展以文本表示任意精度值，DuckDB 的定点小数则按声明的位数选用整数存储。 [PostgreSQL 18.6 源码](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/utils/adt/numeric.c#L1078) · [SQLite 十进制扩展](https://www.sqlite.org/floatingpoint.html#the_decimal_c_extension) · [DuckDB 数值类型](https://www.duckdb.org/docs/current/sql/data_types/numeric)

本项目修复现有精度范围内的二进制输入，按显示小数位和有效数字判断数值是否可表示。发送时只解析一次输入，直接生成四位一组的结果。对照仍有两种超出 1000 位的有限数值差异。 [测试报告](test-report.md#numeric-binary-wire-20261127) · [性能报告](performance-report-2026-10-30.md#numeric-binary-wire-cost-20261127)

## 2026-11-27 · 数字分隔符和进制前缀

PostgreSQL 18 在 SQL 数字中接受分隔数字的下划线，以及 `0x`、`0o` 和 `0b` 三种整数前缀。它的 `numeric` 文本解析也能读取这些写法。SQLite 在 SQL 字面量中接受分隔符和十六进制整数，运行时转换十六进制文本遵循另外的规则。DuckDB 也支持下划线分隔，并提供十六进制和二进制文本转整数。 [PostgreSQL SQL 文档](https://www.postgresql.org/docs/18/sql-syntax-lexical.html#SQL-SYNTAX-CONSTANTS-NUMERIC) · [PostgreSQL 18.6 源码](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/utils/adt/numeric.c) · [SQLite SQL 文档](https://www.sqlite.org/lang_expr.html#literal_values_constants) · [DuckDB SQL 文档](https://www.duckdb.org/docs/current/sql/data_types/literal_types)

本项目按 PostgreSQL 18.6 的规则读取普通 SQL 数字和 `numeric` 文本。55 个查询和传参样例中，有 54 个的值、类型和错误码相同。剩下一例是文本参数 `1e1000`，结果需要 1001 位十进制数字，超过本项目的 1000 位上限。 [测试报告](test-report.md#numeric-spelling-20261127) · [性能报告](performance-report-2026-10-30.md#numeric-input-cost-20261127)

## 2026-11-27 · 按字节计算日志位置

PostgreSQL 18.6 使用无符号 64 位的 `pg_lsn` 表示日志位置。两个位置相减得到精确字节差，位置与字节数加减先用十进制计算，再将结果舍入为整字节。SQLite 的十进制扩展在文本上提供精确计算。DuckDB 的定点小数使用不同宽度的整数进行精确加减。本项目直接用整数处理无小数的字节数。有小数时，也按十进制确定舍入方向，以保留最大日志位置附近的精度。[PostgreSQL 运算实现](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/utils/adt/pg_lsn.c#L207) · [SQLite 十进制扩展](https://www.sqlite.org/floatingpoint.html#the_decimal_c_extension) · [DuckDB 数值类型](https://duckdb.org/docs/current/sql/data_types/numeric#arithmetic-and-internal-representation)

支持 `pg_lsn - pg_lsn`、`pg_lsn + numeric`、`numeric + pg_lsn` 和 `pg_lsn - numeric`。直接把日志位置转成普通数值会报告类型不匹配。 [测试报告](test-report.md#wal-position-arithmetic-20261127) · [性能报告](performance-report-2026-10-30.md#wal-position-arithmetic-cost-20261127)

## 2026-11-27 · 记录日志已同步的位置

PostgreSQL 18.6 从共享的写入结果读取已同步位置。SQLite 在需要时同步 WAL 文件，例如在检查点写回数据页之前。DuckDB 将提交标记写入日志后，要求文件写入器同步。本项目的 `pg_current_wal_flush_lsn()` 读取当前数据库已确认同步的日志位置。一次文件同步可以覆盖同一段中等待同步的多条完整记录。[PostgreSQL 读取同步位置](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/access/transam/xlog.c#L6102) · [SQLite WAL 同步](https://github.com/sqlite/sqlite/blob/master/src/wal.c#L2229) · [DuckDB WAL 同步](https://github.com/duckdb/duckdb/blob/v1.4.3/src/storage/write_ahead_log.cpp#L484)

PostgreSQL 按整个集群报告进度。本项目按数据库、在同一服务进程内报告进度，插入与写入仍共用位置。普通客户端在启动恢复完成后连接。[测试报告](test-report.md#wal-flush-position-20261127) · [性能报告](performance-report-2026-10-30.md#wal-flush-position-cost-20261127)

## 2026-11-27 · 合并打开日志时的两遍检查

PostgreSQL 的读取器保留当前日志段，切段后才换文件。SQLite 逐帧验证日志，并在同一次遍历中重建索引。DuckDB 先查找检查点标记，再决定是否重新读取和重放日志。本项目原先在打开日志时执行两遍相同的校验，现在用同一遍读取校验记录并取得日志末端。事务判断和数据恢复仍有各自的读取步骤。[PostgreSQL 日志读取](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/access/transam/xlogreader.c#L1437) · [SQLite 日志索引恢复](https://github.com/sqlite/sqlite/blob/master/src/wal.c#L1445) · [DuckDB 检查点判断与重放](https://github.com/duckdb/duckdb/blob/v1.4.3/src/storage/wal_replay.cpp#L265)

[测试报告](test-report.md#wal-tail-scan-20261127) · [性能对照](performance-report-2026-10-30.md#wal-tail-scan-cost-20261127)

## 2026-11-27 · 恢复时复用已打开的日志段

PostgreSQL 18.6 的日志读取器保存当前日志段的文件描述符，遇到新段或时间线后再换文件。SQLite 从已经打开的日志文件按偏移量读取各帧。DuckDB 将已打开的日志句柄交给带缓冲的读取器。本项目现在也能在一次启动恢复扫描内复用当前日志段，并在换段和扫描结束时核对文件身份及修改状态。[PostgreSQL 日志段读取](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/access/transam/xlogreader.c#L1437) · [SQLite 日志读取](https://github.com/sqlite/sqlite/blob/master/src/wal.c#L1388) · [DuckDB 日志重放](https://github.com/duckdb/duckdb/blob/v1.4.3/src/storage/wal_replay.cpp#L256)

启动仍逐条检查日志记录的边界和校验和，并保留项目已有的恢复顺序。普通读取、时间线选择、归档格式及各引擎的恢复范围见专项测试和对照数据。[测试报告](test-report.md#wal-recovery-reader-20261127) · [性能对照](performance-report-2026-10-30.md#wal-recovery-reader-cost-20261127)

## 2026-11-27 · 按偏移量读写日志

PostgreSQL 18.6 将一组连续的日志页按偏移量写入文件。SQLite 在日志文件的指定位置写帧，并在配置要求的边界同步。DuckDB 的本地文件层可按偏移量读写，日志写入另有缓冲。[PostgreSQL WAL 写入](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/access/transam/xlog.c#L2230) · [SQLite WAL 写入](https://github.com/sqlite/sqlite/blob/master/src/wal.c#L3808) · [DuckDB 本地文件层](https://github.com/duckdb/duckdb/blob/v1.4.3/src/common/local_file_system.cpp#L442) · [DuckDB WAL](https://github.com/duckdb/duckdb/blob/v1.4.3/src/storage/write_ahead_log.cpp#L39)

本项目直接按偏移量读写每段日志，文件替换校验、分段、校验和及同步规则继续生效。内存文件系统上，4,096 行的重启恢复测试耗时下降 13%–34%，PostgreSQL 18.6 在这组场景的恢复时间仍更短。合并多个日志记录的写入仍有空间。[测试报告](test-report.md#wal-positioned-io-20261127) · [性能对照](performance-report-2026-10-30.md#wal-positioned-io-cost-20261127)

## 2026-11-27 · 写入时复用表的存储位置

PostgreSQL 18.6 从已打开的表描述取得文件定位信息，`COPY` 还能成批写入。SQLite 的 B 树对象持有文件页管理器。DuckDB 的插入从目标表对象取得存储并按批追加。[PostgreSQL 的文件访问](https://github.com/postgres/postgres/blob/REL_18_6/src/include/utils/rel.h#L526) · [PostgreSQL 的 COPY 批量写入](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/commands/copyfrom.c#L415) · [SQLite 的 B 树状态](https://raw.githubusercontent.com/sqlite/sqlite/master/src/btreeInt.h) · [DuckDB 的批量插入](https://github.com/duckdb/duckdb/blob/v1.4.3/src/execution/operator/persistent/physical_insert.cpp#L568)

本项目在查找数据和索引文件路径时复用事务已经读到的表空间名称。常规的表定义读取仍校验列的类型和约束。32 行的自动提交批次中，插入和导入的耗时比上一版低约 11%–21%。PostgreSQL 18.6 的写入延迟仍低得多。[测试报告](test-report.md#physical-relation-path-20261127) · [性能对照](performance-report-2026-10-30.md#physical-relation-path-cost-20261127)

## 2026-11-27 · 写入时检查日志位置

PostgreSQL 18.6 将没有指定类型的字符串交给目标列的输入函数。`pg_lsn` 的输入函数要求斜线两端各有 1 到 8 个十六进制数字。SQLite 在 `STRICT` 表中要求值能无损转换到列的类型。DuckDB 将文本转换成目标类型时，无法解析的值会报错。[PostgreSQL 列赋值规则](https://www.postgresql.org/docs/18/typeconv-query.html) · [PostgreSQL 日志位置输入函数](https://raw.githubusercontent.com/postgres/postgres/REL_18_6/src/backend/utils/adt/pg_lsn.c) · [SQLite STRICT 表](https://www.sqlite.org/stricttables.html) · [DuckDB 类型转换](https://duckdb.org/docs/current/sql/data_types/typecasting)

本项目在普通 SQL 赋值时检查日志位置列的输入类型，并在写入时检查值的格式。旧库中的位置仍按原来的文本格式存放。按数值组织的日志位置索引和更完整的类型转换规则仍待补齐。[输入规则](MANUAL.md#保存日志位置时的输入规则) · [测试报告](test-report.md#wal-position-write-20261127) · [性能对照](performance-report-2026-10-30.md#wal-position-write-cost-20261127)

## 2026-11-27 · 按实际日志位置去重和统计

PostgreSQL 18.6 用同一个 64 位数值表示位置，比较和哈希都以该数值为输入。SQLite 的 `DISTINCT` 按值的比较规则去重，相同数量的整数和浮点数可合并。DuckDB 的分组使用哈希表查找已有分组。本项目把每个有效日志位置转换成固定宽度的分组键，供普通去重、分组和集合查询使用。[PostgreSQL 18.6 日志位置源码](https://raw.githubusercontent.com/postgres/postgres/REL_18_6/src/backend/utils/adt/pg_lsn.c) · [SQLite 去重规则](https://www.sqlite.org/lang_select.html#removal_of_duplicate_rows_distinct_processing) · [DuckDB 分组哈希表](https://duckdb.org/2022/03/07/aggregate-hashtable)

数据库可直接读取原来保存的文本位置。客户端看到统一的大写十六进制格式。旧索引仍沿用原有的文本顺序，数据库中的日志位置数组仍待支持。[测试报告](test-report.md#wal-position-grouping-20261127) · [性能对照](performance-report-2026-10-30.md#wal-position-grouping-cost-20261127)

## 2026-11-27 · 按日志位置筛选

PostgreSQL 的日志位置比较函数使用无符号 64 位值，BRIN 提供按日志位置范围查询的运算符类。SQLite 比较前按操作数的类型亲和性判断是否转换。DuckDB 在不同类型比较时选用共同的类型。本项目让普通查询把未定型字符串交给内置 `pg_lsn` 输入函数，按实际位置比较。[PostgreSQL 18.6 比较函数](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/utils/adt/pg_lsn.c) · [PostgreSQL BRIN 运算符类](https://www.postgresql.org/docs/18/brin-builtin-opclasses.html) · [SQLite 比较前的类型转换](https://www.sqlite.org/datatype3.html#type_conversions_prior_to_comparison) · [DuckDB 比较规则](https://duckdb.org/docs/sql/expressions/comparison_operators)

常用单列条件可以在扫描前把字符串转换成整数比较键。旧索引的文本顺序无法覆盖数值条件，匹配结果来自可见行。查询也支持现有的空值、表达式及二进制参数路径。[测试报告](test-report.md#wal-position-filter-20261127) · [性能对照](performance-report-2026-10-30.md#wal-position-filter-cost-20261127)

## 2026-11-27 · 日志位置的排序

PostgreSQL 18.6 直接比较日志位置的无符号 64 位值。SQLite 分别比较数值和带校对规则的文本。DuckDB 将排序条件和数据编码成可直接比较的键。本项目在普通排序接受每行时解析日志位置，沿用现有的 64 位整数键，写入临时文件后也能继续比较同一个键。[PostgreSQL 18.6 比较函数](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/utils/adt/pg_lsn.c) · [SQLite 排序规则](https://www.sqlite.org/datatype3.html#sort_order) · [DuckDB 排序实现](https://duckdb.org/2025/09/24/sorting-again)

旧表和索引仍保留已有格式。已验证的排序从表中读取，再按数值排序。旧索引的字节顺序和 `VALUES` 来源仍有差距。[测试报告](test-report.md#wal-position-sort-20261127) · [性能对照](performance-report-2026-10-30.md#wal-position-sort-cost-20261127)

## 2026-11-27 · 自定义函数使用日志位置类型

PostgreSQL 以无符号 64 位值表示日志位置，协议按 8 字节传输。相同数值范围在 DuckDB 可由 `UBIGINT` 表示。SQLite 的 `INTEGER` 存储类使用有符号整数，客户端可用文本或 BLOB 保存整个范围。本项目保留旧表已有的变长文本布局，函数声明和客户端参数使用 PostgreSQL 的类型编号 3220。 [PostgreSQL 日志位置类型](https://www.postgresql.org/docs/18/datatype-pg-lsn.html) · [PostgreSQL 18.6 的传输实现](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/utils/adt/pg_lsn.c) · [DuckDB 数值类型](https://duckdb.org/docs/current/sql/data_types/numeric) · [SQLite 存储类](https://www.sqlite.org/datatype3.html)

函数的参数和返回类型会保留确定的目录身份。已转换的日志位置在后续求值时沿用该类型。自定义同名类型仍可以单独用于函数声明，给内置差值函数发送文本或二进制参数也能正常执行。 [测试报告](test-report.md#wal-routine-types-20261127) · [性能对照](performance-report-2026-10-30.md#wal-routine-types-cost-20261127)

## 2026-11-27 · 内置日志差值使用已经选定的输入类型

PostgreSQL 从系统目录缓存按函数名取候选，再选定参数类型。SQLite 按函数名在内存查找应用注册和内置函数。DuckDB 从目录取得标量函数条目，经参数绑定选定签名后使用对应的转换。本项目在选中内置日志差值函数后，直接使用已经确定的参数类型转换字符串。 [PostgreSQL 18.6 函数候选](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/catalog/namespace.c#L1225) · [PostgreSQL 函数参数](https://www.postgresql.org/docs/18/typeconv-func.html) · [SQLite 函数查找](https://github.com/sqlite/sqlite/blob/master/src/callback.c) · [DuckDB 函数绑定](https://github.com/duckdb/duckdb/blob/main/src/function/function_binder.cpp)

用自定义同名类型与同名函数验证了查找规则。选中的内置函数按本来的日志位置类型接收输入。普通差值更快，直接查看日志位置和显式指定输入类型的耗时仍待改善。 [功能验证](test-report.md#wal-difference-input-20261127) · [耗时对照](performance-report-2026-10-30.md#wal-difference-input-cost-20261127)

## 2026-11-27 · 用 SQL 查看写入日志的位置

PostgreSQL 18.6 分别报告整个集群的日志插入、写入和刷盘位置。本项目为各数据库维护自己的日志，插入时同步写入，前两个函数都报告当前数据库的写入边界。SQLite 的回调报告提交后日志中的页数，DuckDB 的数据库大小查询报告日志占用。 [PostgreSQL 管理函数](https://www.postgresql.org/docs/18/functions-admin.html) · [SQLite 写入回调](https://www.sqlite.org/c3ref/wal_hook.html) · [DuckDB 数据库大小](https://duckdb.org/docs/2.0/configuration/pragmas#database-size)

`pg_wal_lsn_diff` 计算两个位置相差的字节数，结果为 `numeric`。`pg_lsn` 的文本输入、常用比较和 8 字节二进制格式与 PostgreSQL 18.6 对照验证。 [PostgreSQL 数据类型](https://www.postgresql.org/docs/18/datatype-pg-lsn.html) · [功能验证](test-report.md#wal-position-20261127) · [性能对照](performance-report-2026-10-30.md#wal-position-cost-20261127)

## 2026-11-27 · 崩溃恢复少做重复读取

PostgreSQL 18.6 的 WAL 读取器为跨页记录维护读取缓冲。SQLite 在持有写锁时可以通过日志重建 WAL 索引。DuckDB 的 WAL 重放使用带缓冲的文件读取器，按记录格式核对校验值。本项目这次减少恢复扫描的次数，并对记录头和内容分段进行 CRC32C 计算。 [PostgreSQL WAL 读取](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/access/transam/xlogreader.c) · [SQLite WAL 恢复](https://github.com/sqlite/sqlite/blob/master/src/wal.c) · [DuckDB WAL 重放](https://github.com/duckdb/duckdb/blob/v1.4.3/src/storage/wal_replay.cpp#L256)

同一页上若先出现未提交写入、随后又出现已提交写入，恢复先撤销前者，再重放后者。对照测试复现了同页写入，核对重启后的两行。 [恢复报告](test-report.md#skip-repeated-replay-20261127) · [与 PostgreSQL 18.6 的实测](performance-report-2026-10-30.md#skip-repeated-replay-cost-20261127)

## 2026-11-27 · 写入日志省略全零的页空间

PostgreSQL 18.6 可以省略标准页镜像的空闲区间，并按 `wal_compression` 设置压缩镜像。SQLite 的日志帧保存一整页。DuckDB 可以按批记录插入的数据。本项目仍记录修改前后的页镜像，用位置和长度表示确认全为零的空闲区间。 [PostgreSQL 日志源码](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/access/transam/xloginsert.c#L608) · [PostgreSQL 压缩设置](https://www.postgresql.org/docs/18/runtime-config-wal.html#GUC-WAL-COMPRESSION) · [SQLite 日志格式](https://www.sqlite.org/fileformat.html#wal_file_format) · [DuckDB 日志源码](https://github.com/duckdb/duckdb/blob/v1.4.3/src/storage/write_ahead_log.cpp#L422)

重放重建原始的页字节，随后仍核对页校验值。项目自有日志格式，页级空白省略也尚未覆盖 PostgreSQL 的可选压缩算法和行级日志规则。 [恢复验证](test-report.md#zero-gap-heap-wal-20261127) · [日志大小和 SQL 实测](performance-report-2026-10-30.md#zero-gap-heap-wal-cost-20261127)

## 2026-11-27 · 写入日志时复用表结构

PostgreSQL 18.6 在堆写入时从已打开的关系判断日志要求，批量路径可以一次处理多行。SQLite 用已打开的 B 树游标定位写入表。DuckDB 的插入操作从执行状态取得目标表，再按批处理数据。 [PostgreSQL 堆写入](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/access/heap/heapam.c) · [SQLite B 树源码](https://github.com/sqlite/sqlite/blob/master/src/btree.c) · [DuckDB 插入源码](https://github.com/duckdb/duckdb/blob/v1.4.3/src/execution/operator/persistent/physical_insert.cpp#L568)

本项目的页日志读取事务已经取得的表结构。写入的数据仍使用原有的页日志格式。相同 SQL 的实测拆分了语句执行和提交，可以看到这两段各自的差距。 [性能报告](performance-report-2026-10-30.md#wal-relation-metadata-cost-20261127)

## 2026-11-27 · 减少校验数据和日志的开销

PostgreSQL 18 启用页校验后，写页时计算校验值，读页时验证。它的 CRC32C 实现可根据构建和 CPU 选择硬件指令或软件实现。SQLite 的写入日志用跨帧累积的校验值。DuckDB 的单文件块管理器在写块前计算校验值，读回后核对。 [PostgreSQL 数据页校验](https://www.postgresql.org/docs/18/checksums.html) · [PostgreSQL 18.6 CRC32C 源码](https://github.com/postgres/postgres/blob/REL_18_6/src/include/port/pg_crc32c.h) · [SQLite 日志格式](https://www.sqlite.org/fileformat.html#wal_file_format) · [DuckDB 块校验源码](https://github.com/duckdb/duckdb/blob/v1.4.3/src/storage/single_file_block_manager.cpp#L554)

本项目减少了每次页校验的取余次数，并让写入日志复用支持硬件指令和查表的 CRC32C。两种改动都保持从上一版读写数据和日志的能力。 [测试报告](test-report.md#page-and-wal-checksums-20261127) · [与 PostgreSQL 18.6 的实测](performance-report-2026-10-30.md#page-and-wal-checksum-cost-20261127)

## 2026-11-27 · 记住各页还能写入多少数据

PostgreSQL 的空闲空间图按树汇总可用字节，写入仍在锁住目标页后检查。SQLite 的 B-tree 可利用页内的空闲区，同时用整页空闲链管理更大的分配。DuckDB 的单文件块管理器用空闲集合来复用整块空间。 [PostgreSQL 空闲空间图](https://www.postgresql.org/docs/18/storage-fsm.html) · [PostgreSQL 写入源码](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/access/heap/hio.c) · [SQLite 文件格式](https://www.sqlite.org/fileformat.html#b_tree_pages) · [DuckDB 块分配源码](https://github.com/duckdb/duckdb/blob/v1.4.3/src/storage/single_file_block_manager.cpp)

本项目仍保留原有持久化提示，另外在内存中记录本次运行实测的连续空间。检查过的一组页如果都放不下新行，可以整组跳过。旧文件打开后允许逐页查找未观察过的空间。 [性能报告](performance-report-2026-10-30.md#observed-heap-space-cost-20261127)

## 2026-11-27 · 在逐页寻找空间之前复用空页

PostgreSQL 18.6 的写入可以从缓存的目标页或空闲空间图查找存放位置，拿到页锁后再验证容量。SQLite 的页分配器优先复用空闲链中的整页。DuckDB 1.4.3 在同一个锁中从空闲集合取出块，空闲集合为空时才扩展文件。 [PostgreSQL 源码](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/access/heap/hio.c) · [SQLite 源码](https://www3.sqlite.org/matrix/ev/src/btree.html) · [DuckDB 源码](https://github.com/duckdb/duckdb/blob/v1.4.3/src/storage/single_file_block_manager.cpp)

本项目先尝试现有的候选页，随后可在扫描整张表前取用回收的整页。这个取页操作只复用已有页。没有可复用的整页时，继续走原有的搜索和扩展流程。 [性能报告](performance-report-2026-10-30.md#direct-reclaimed-page-cost-20261127)

## 2026-11-27 · 回收的页交给下一次写入

PostgreSQL 的普通 `VACUUM` 回收失去可见性的旧行空间，并用空闲空间图记录各页可用的空间。SQLite 在文件中另有整页的空闲链。DuckDB 的事务回滚会丢弃该事务所做的修改。 [PostgreSQL 清理](https://www.postgresql.org/docs/18/routine-vacuuming.html#VACUUM-FOR-SPACE-RECOVERY) · [PostgreSQL 空闲空间图](https://www.postgresql.org/docs/18/storage-fsm.html) · [SQLite 空闲页](https://www.sqlite.org/fileformat.html#the_freelist) · [DuckDB 事务](https://duckdb.org/docs/2.0/sql/statements/transactions#rolling-back-a-transaction)

本项目将页内可用空间和整页空闲链独立记录。插入和更新必须先从空闲链取出整页，再开始写入。与 PostgreSQL 18.6 的复现对照核对了 SQL 行值和命令结果。 [测试报告](test-report.md#heap-page-reclaim-20261127)

## 2026-11-26 · 在扫描阶段先筛出待修改的行

PostgreSQL 的扫描节点可以直接筛选记录，再把结果交给更新或删除节点。SQLite 也会先检查从索引即可判断的条件，只有符合条件时才读取表中对应的行。DuckDB 会把筛选移到更早执行的步骤，并按批次处理数据。 [PostgreSQL 执行计划](https://www.postgresql.org/docs/18/using-explain.html) · [SQLite 筛选优化](https://www.sqlite.org/optoverview.html) · [DuckDB 执行机制](https://duckdb.org/docs/2.0/internals/overview)

本项目在必须扫描表时直接比较可见行中的整数编号，符合范围的行才交给原有的条件检查和写入流程。扫描仍遍历表中数据页。 [测试报告](test-report.md#heap-range-mutations-20261126) · [与 PostgreSQL 18.6 的实测](performance-report-2026-10-30.md#heap-range-mutation-cost-20261126)

## 2026-11-26 · 索引定位候选行后核对其余条件

PostgreSQL 把可用于索引的条件交给扫描，再用剩余条件筛选实际行。SQLite 会把 `AND` 分项分析，也可以分开处理可分别用索引的 `OR` 分支。DuckDB 的筛选下推让下层执行步骤尽早丢掉无关记录。 [PostgreSQL 索引扫描](https://www.postgresql.org/docs/18/index-scanning.html) · [SQLite 查询优化](https://www.sqlite.org/optoverview.html) · [DuckDB 优化器](https://duckdb.org/2024/11/14/optimizers)

本项目的普通单表更新和删除可以用整数主键查找候选行，再由原条件判断这行是否应当写入。带函数调用或可能报错的表达式需要保留求值顺序。 [测试报告](test-report.md#filtered-key-mutations-20261126)

## 2026-11-26 · 按主键范围定位待修改的记录

PostgreSQL 18.6 对受测的单段或两段整数范围使用 B-tree 位图扫描定位 `UPDATE` 和 `DELETE` 的目标。行锁等待结束后，会按隔离级别检查最新版本。SQLite 会为 `BETWEEN` 分析上下界，并可对不同 `OR` 分支分别查索引。DuckDB 的最小值和最大值索引会跳过无关数据块，单列 ART 扫描主要用于等值和 `IN` 条件。 [PostgreSQL 索引类型](https://www.postgresql.org/docs/18/indexes-types.html) · [PostgreSQL 事务隔离](https://www.postgresql.org/docs/18/transaction-iso.html) · [SQLite 查询优化](https://www.sqlite.org/optoverview.html) · [DuckDB 索引](https://duckdb.org/docs/current/guides/performance/indexing)

## 2026-11-26 · 用已确定的类型生成列说明

PostgreSQL 的 `Describe`、SQLite 的 `sqlite3_column_name` 和 DuckDB 的列类型接口都可以在执行前取得结果的列信息。本项目在多层视图的列类型已经确定时，用这些类型直接生成协议说明，并按绑定关系追溯列的来源。 [PostgreSQL 消息流程](https://www.postgresql.org/docs/18/protocol-flow.html#PROTOCOL-FLOW-EXT-QUERY) · [SQLite 列名接口](https://www.sqlite.org/c3ref/column_name.html) · [DuckDB 预编译语句接口](https://duckdb.org/docs/lts/clients/c/prepared) · [性能报告](performance-report-2026-10-30.md#bound-column-metadata-cost-20261126)

## 2026-11-26 · 执行前获取多层视图的列说明

PostgreSQL 的扩展查询协议在 `Describe` 时返回列名、类型和来源等信息，即使随后查询结果为空。SQLite 可以在执行前从已准备的语句取得列名。DuckDB 的 C 接口也能从已准备的语句取得列名和逻辑类型。 [PostgreSQL 消息流程](https://www.postgresql.org/docs/18/protocol-flow.html) · [SQLite 列名接口](https://www.sqlite.org/c3ref/column_name.html) · [DuckDB 预编译语句接口](https://duckdb.org/docs/lts/clients/c/prepared)

本项目在受支持的 `WITH` 和子查询读取普通视图时，用已绑定的结果列回复 `Describe`。直接引用的列保留来源视图和列号，测试中的计算列没有来源，列说明阶段不运行查询。 [测试报告](test-report.md#nested-view-columns-20261126)

<a id="forward-view-inputs-comparison-20261126"></a>
## 2026-11-26 · 按需向上层视图交付记录

PostgreSQL 的上层执行步骤会逐行向下取数据，需要排序时由排序节点保存记录。SQLite 的协程子查询可以按需交付单行，多次访问同一个结果时则可能保存中间行。DuckDB 把成批的列数据沿执行计划向前传递。 [PostgreSQL 执行器](https://www.postgresql.org/docs/18/executor.html) · [SQLite 子查询协程](https://www.sqlite.org/optoverview.html#subquery_co_routines) · [DuckDB 执行模型](https://duckdb.org/docs/internals/overview)

本项目在受支持的只读视图查询中停用顺序读取数据源的重复行缓存。需要复用结果的连接输入和 `WITH` 仍由各自的执行步骤管理。排序和最终结果也各自保留所需数据。 [测试报告](test-report.md#forward-view-inputs-20261126) · [性能报告](performance-report-2026-10-30.md#forward-view-input-cost-20261126)

<a id="view-wide-key-ranges-comparison-20261126"></a>
## 2026-11-26 · 按记录位置选择较大范围的读取方式

PostgreSQL 可以用索引生成候选行的位置，再按物理页顺序读表，减少分散取行的成本。SQLite 可以从匹配范围的首个索引项开始向后读取，用行编号访问需要的表记录。DuckDB 可用数据组的最小值和最大值跳过整组，相同条件在数据排列不同的表上会有不同的读取成本。 [PostgreSQL 位图扫描](https://www.postgresql.org/docs/18/indexes-bitmap-scans.html) · [SQLite 范围查找](https://www.sqlite.org/queryplanner.html#multiple_result_rows) · [DuckDB 索引指南](https://duckdb.org/docs/current/guides/performance/indexing#zonemaps)

本项目分批访问受支持的整数主键索引，核对相邻批次的边界。满足内存和页覆盖条件时，按原表的页和行号顺序读取。涉及超过一半数据页时提前结束索引尝试。最后仍要验证行的可见性和主键值。通用代价估算和内存紧张时的有损位图仍有差距。 [测试报告](test-report.md#view-wide-key-ranges-20261126) · [性能报告](performance-report-2026-10-30.md#view-wide-key-range-cost-20261126)

<a id="view-primary-key-ranges-comparison-20261126"></a>
## 2026-11-26 · 通过视图查询编号范围

PostgreSQL 会在索引扫描和表扫描后排序之间估算代价。匹配 `ORDER BY` 的 B 树可以直接给出所需顺序，并在 `LIMIT` 取够记录时停下。SQLite 可沿符合条件的索引顺序取行，对能分别使用索引的 `OR` 条件可以合并行编号。DuckDB 在扫描时利用每组数据的最小值和最大值跳过无关数据组。 [PostgreSQL 索引排序](https://www.postgresql.org/docs/18/indexes-ordering.html) · [SQLite 查询计划](https://www.sqlite.org/queryplanner.html) · [DuckDB 数据范围索引](https://duckdb.org/docs/current/guides/performance/indexing#zonemaps)

本项目沿普通视图的列别名找到原表的单列整数主键。各层必须满足的同列限制取交集。`OR` 的各分支都有同列限制时，可以读取这些编号范围的并集。索引读取检查范围是否完整，按底表原有行顺序交给视图继续筛选。外层的排序和分页照常执行。范围大、分散到太多数据页或索引无法确认当前事务可见性时，使用原有扫描。 [测试报告](test-report.md#view-primary-key-ranges-20261126) · [性能报告](performance-report-2026-10-30.md#view-primary-key-range-cost-20261126)

<a id="indexed-view-reads-comparison-20261126"></a>
## 2026-11-26 · 通过视图按编号查找

PostgreSQL 展开视图定义，再把能合并的子查询提到同一层规划。SQLite 可以合并子查询，也可以在保留子查询的同时把部分条件传进去。SQLite 文档以 `LIMIT` 说明提前筛选可能改变结果。DuckDB 把可提前执行的筛选移到更靠近数据源的位置，减少传给后续步骤的行。 [PostgreSQL 视图规则](https://www.postgresql.org/docs/18/rules-views.html) · [SQLite 条件下推](https://www.sqlite.org/optoverview.html#the_predicate_push_down_optimization) · [DuckDB 优化器](https://duckdb.org/2024/11/14/optimizers#filter-pull-up--filter-pushdown)

本项目沿已经绑定的视图列找到整数主键，在原表索引里查指定编号。各层 `WHERE` 会继续检查找到的记录。带限行、排序、汇总或计算列的视图留在原有路径。当前索引无法回答某个旧快照时，查询会读该快照可见的表行。 [测试报告](test-report.md#indexed-view-reads-20261126) · [性能报告](performance-report-2026-10-30.md#indexed-view-read-cost-20261126)

## 2026-11-26 · 普通视图读取与零行写入

PostgreSQL 把普通视图的保存查询放进调用方的查询树。SQLite 可以展开合适的子查询，或让子查询逐行提供结果。DuckDB 读取普通视图时执行保存的查询。本项目让已有查询计划直接提供受支持的视图结果，省去磁盘临时表。外层条件仍可能在读取底表各行后执行。 [PostgreSQL 视图规则](https://www.postgresql.org/docs/18/rules-views.html) · [SQLite 子查询优化](https://www.sqlite.org/optoverview.html#subquery_flattening) · [DuckDB 视图](https://duckdb.org/docs/2.0/sql/statements/create_view)

实测 PostgreSQL 18.6 在受测的零行更新和删除中未分配事务编号，更新一行时才分配。SQLite 在首次修改页面时打开回滚日志。DuckDB 根据撤销记录和事务本地数据是否有变更决定是否写入 WAL。本项目仍分配事务编号，用既有的无改动检查决定能否省去提交日志和状态文件同步。 [PostgreSQL 提交代码](https://raw.githubusercontent.com/postgres/postgres/refs/tags/REL_18_6/src/backend/access/transam/xact.c#L1262) · [SQLite Pager](https://raw.githubusercontent.com/sqlite/sqlite/master/src/pager.c#L5827) · [DuckDB 事务代码](https://github.com/duckdb/duckdb/blob/main/src/transaction/duck_transaction.cpp) · [性能报告](performance-report-2026-10-30.md#view-read-and-empty-write-cost-20261126)

## 2026-11-26 · 写入时使用视图的计算列

PostgreSQL 会在改写写入语句时，把调用方引用的视图列替换为底层列或视图表达式。SQLite 依靠视图触发器处理写入。DuckDB 的视图保存定义查询，读取时执行该查询。 [PostgreSQL 改写代码](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/rewrite/rewriteHandler.c#L3629-L3645) · [SQLite CREATE VIEW](https://www.sqlite.org/lang_createview.html) · [DuckDB CREATE VIEW](https://duckdb.org/docs/2.0/sql/statements/create_view)

本项目逐层找到可以赋值的原表列，并在查询需要时用对应的行计算视图结果。普通直连列仍按原表位置读取。写入条件、检查选项和 `RETURNING` 分别使用对应的行。 [功能测试](test-report.md#computed-view-writes-20261126) · [性能报告](performance-report-2026-10-30.md#computed-view-write-cost-20261126)

## 2026-11-26 · 在写入前识别只读视图

PostgreSQL 按查询结构判断能否改写为对底表的操作。它还区分直接引用的列和计算列，并按具体命令处理 `INSTEAD OF` 触发器。SQLite 的普通视图可通过 `INSTEAD OF` 触发器处理写入。DuckDB 的普通视图保存查询，读取时执行。 [PostgreSQL 可更新视图](https://www.postgresql.org/docs/18/sql-createview.html#SQL-CREATEVIEW-UPDATABLE-VIEWS) · [PostgreSQL 改写实现](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/rewrite/rewriteHandler.c#L2539-L2649) · [SQLite CREATE VIEW](https://www.sqlite.org/lang_createview.html) · [DuckDB CREATE VIEW](https://duckdb.org/docs/2.0/sql/statements/create_view)

本项目以实际绑定的查询为准，逐层检查视图是否可写。同一判断用于设置写入检查、准备语句和执行写入。已确认只读的形状会提前返回 `55000`。直接对视图定义的匹配触发器仍可处理对应的写入。 [功能测试](test-report.md#read-only-view-writes-20261126) · [性能报告](performance-report-2026-10-30.md#read-only-view-write-cost-20261126)

## 2026-11-26 · 修改视图的检查选项

PostgreSQL 在视图创建时把 `WITH CHECK OPTION` 加到关系选项里，修改选项时校验视图是否可自动更新，并更新 `pg_class` 的选项列。SQLite 的普通视图可通过 `INSTEAD OF` 触发器处理写入。DuckDB 的文档展示了可随事务回滚的视图改名。 [PostgreSQL ALTER VIEW](https://www.postgresql.org/docs/18/sql-alterview.html) · [PostgreSQL CREATE VIEW 实现](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/commands/view.c#L371-L409) · [SQLite CREATE VIEW](https://www.sqlite.org/lang_createview.html) · [DuckDB ALTER VIEW](https://duckdb.org/docs/2.0/sql/statements/alter_view)

本项目把检查选项保存在普通视图的定义里。用简单查询协议单独修改时，回滚备份包含视图定义和关系目录，`ALTER VIEW` 只改写定义文件。显式事务和扩展查询协议仍使用整库回滚备份。 [功能测试](test-report.md#alter-view-check-option-20261126) · [性能报告](performance-report-2026-10-30.md#alter-view-check-option-cost-20261126)

## 2026-11-26 · 同一页上的更新只写一次就能撤销

PostgreSQL 记录事务已撤销，读取时按事务状态判断哪些行版本可见。SQLite 的回滚日志模式会把数据页的旧内容写回数据库。DuckDB 撤销事务时会清理事务的本地存储，再用撤销缓冲区还原改动。 [PostgreSQL 事务撤销](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/access/transam/xact.c#L1650-L1727) · [SQLite 数据页恢复](https://www.sqlite.org/atomiccommit.html#rolling_back_incomplete_changes) · [DuckDB 事务撤销](https://github.com/duckdb/duckdb/blob/main/src/transaction/duck_transaction.cpp#L315-L323)

本项目在撤销普通表的更新时恢复旧行、移除新行并修复索引。前后两个版本在同一页时，先生成同时包含两项改动的页，把它写入日志并同步，再写入数据文件。两个版本在不同页时分别处理。 [功能测试](test-report.md#same-page-update-undo-20261126) · [性能报告](performance-report-2026-10-30.md#same-page-update-undo-cost-20261126)

## 2026-11-26 · 通过视图写入时检查新行

PostgreSQL 将视图条件加入写入计划。在表约束和唯一性检查之后，按从内层到外层的顺序检查最终行。`LOCAL` 检查本层，`CASCADED` 将检查传到下层。SQLite 的普通视图可以借助 `INSTEAD OF` 触发器写入。DuckDB 的 `CREATE VIEW` 文档描述了视图执行查询的方式。 [PostgreSQL 改写代码](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/rewrite/rewriteHandler.c#L3614-L3679) · [PostgreSQL 写入时机](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/executor/nodeModifyTable.c#L1199-L1214) · [SQLite CREATE VIEW](https://www.sqlite.org/lang_createview.html) · [DuckDB CREATE VIEW](https://duckdb.org/docs/2.0/sql/statements/create_view)

本项目把直接读取表列的视图逐层映射到底表。在表约束和索引检查通过后，用收到的最终行运行视图条件。条件为假或空值都会拒绝写入，事务撤销这条语句的改动。 [功能测试](test-report.md#view-check-option-20261126) · [性能报告](performance-report-2026-10-30.md#view-check-option-cost-20261126)

## 2026-11-26 · 给普通视图的列改名

PostgreSQL 直接更新 `pg_attribute` 里的列名，保留列编号。已经解析的视图定义继续引用同一个位置。SQLite 在改表时重新写入模式里保存的 SQL 文本，DuckDB 的 `ALTER VIEW` 文档展示视图改名。 [PostgreSQL 列改名实现](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/commands/tablecmds.c#L3698-L3744) · [PostgreSQL 视图规则](https://www.postgresql.org/docs/18/rules-views.html) · [SQLite ALTER TABLE](https://www.sqlite.org/lang_altertable.html) · [DuckDB ALTER VIEW](https://duckdb.org/docs/2.0/sql/statements/alter_view)

本项目保留普通视图的列编号与注释。对保存了依赖的普通视图，改写受影响的查询并重新检查列位置、列类型和连接键。单独改名时保存会改动的文件，失败后用这些文件恢复。 [功能测试](test-report.md#alter-view-rename-column-20261126) · [性能报告](performance-report-2026-10-30.md#alter-view-rename-column-cost-20261126)

## 2026-11-26 · 通过视图写入原来的数据表

PostgreSQL 根据视图查询树把写入目标映射到原表列，并给更新和删除附上视图的过滤条件。它也支持满足条件的嵌套视图以及 `WITH CHECK OPTION`。SQLite 的普通视图可以用 `INSTEAD OF` 触发器接收写入。DuckDB 的 `CREATE VIEW` 文档提供查询视图的用法。 [PostgreSQL 可更新视图](https://www.postgresql.org/docs/18/sql-createview.html#SQL-CREATEVIEW-UPDATABLE-VIEWS) · [PostgreSQL 重写实现](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/rewrite/rewriteHandler.c#L3075) · [SQLite CREATE VIEW](https://www.sqlite.org/lang_createview.html) · [DuckDB CREATE VIEW](https://duckdb.org/docs/2.0/sql/statements/create_view)

本项目对受支持的单表视图按列在定义中的实际来源写入，查询结果仍使用视图公开的名称。隐藏列的默认值由数据表提供，更新和删除同时应用视图的条件。后续版本补上了这类视图的 `WITH CHECK OPTION`。 [功能测试](test-report.md#writable-view-projection-20261126) · [新行检查](test-report.md#view-check-option-20261126) · [性能报告](performance-report-2026-10-30.md#writable-view-projection-cost-20261126)

## 2026-11-26 · 表改列名后保留依赖视图的列和连接

PostgreSQL 修改目录里的列名，视图规则保存解析过的查询树，能够继续引用原列的位置。SQLite 会改写保存的 SQL 文本，文档指出隐含的 `NATURAL JOIN` 和星号输出可能受改名影响。DuckDB 会更新所涉约束，依赖该列名的视图需要单独处理。 [PostgreSQL 改列名实现](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/commands/tablecmds.c#L3706-L3742) · [PostgreSQL 视图规则](https://www.postgresql.org/docs/18/rules-views.html) · [SQLite ALTER TABLE](https://www.sqlite.org/lang_altertable.html#limitations) · [DuckDB RENAME COLUMN](https://duckdb.org/docs/2.0/sql/statements/alter_table#rename-column)

本项目保存 SQL 文本和已记录的依赖。改列名时根据绑定结果保留星号展开的原有输出名，为按同名列连接的输入保留原来的可见列名。重新绑定后核对来源、列位置、输出类型及连接键。 [功能测试](test-report.md#rename-view-star-and-join-20261126) · [性能报告](performance-report-2026-10-30.md#rename-view-star-and-join-cost-20261126)

## 2026-11-26 · 一次同步两份恢复文件所在的目录

PostgreSQL 先同步写入日志，数据页可以稍后写盘。DuckDB 同样通过检查点把写入日志的内容写回数据库文件。SQLite 的回滚日志模式会在写数据页前同步回滚日志，文档也介绍了复用日志文件以减少目录更新的方法。 [PostgreSQL WAL](https://www.postgresql.org/docs/18/wal-intro.html) · [DuckDB CHECKPOINT](https://duckdb.org/docs/2.0/sql/statements/checkpoint) · [SQLite 持久回滚日志](https://www.sqlite.org/atomiccommit.html#persistent_rollback_journals)

本项目先逐一同步恢复记录和事务信息文件，随后同步一次两者所在的临时目录，最后将目录移到恢复程序会查找的位置并同步数据库目录。这个流程用于首次建立这类恢复文件，涵盖事务内建表、添加注释和单独给普通视图改名或移动。 [功能测试](test-report.md#undo-stage-sync-20261126) · [性能报告](performance-report-2026-10-30.md#undo-stage-sync-cost-20261126)

## 2026-11-26 · 改视图时只保存会变动的文件

PostgreSQL 修改视图所在模式时更新关系目录、模式依赖和行类型，重启按预写日志重放修改。SQLite 的回滚日志在写入数据库前保存涉及页面的旧内容。DuckDB 用预写日志记录提交，由检查点把日志内容写回数据库文件。 [PostgreSQL 视图迁移实现](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/commands/tablecmds.c#L17829-L17910) · [PostgreSQL WAL](https://www.postgresql.org/docs/18/wal-intro.html) · [SQLite 原子提交](https://www.sqlite.org/atomiccommit.html#creating_a_rollback_journal_file) · [DuckDB CHECKPOINT](https://duckdb.org/docs/2.0/sql/statements/checkpoint)

本项目通过简单查询协议单独执行普通视图改名或移动时，在改写前保存相关定义、目录文件和触发器的旧版本。重启用事务日志判定是否保留修改。显式事务和扩展查询协议继续使用整库备份，视图修改仍持有数据库写锁。 [功能测试](test-report.md#alter-view-file-undo-20261126) · [性能报告](performance-report-2026-10-30.md#alter-view-file-undo-cost-20261126)

## 2026-11-26 · 在同一数据库内移动普通视图

PostgreSQL 先锁定源视图，再检查执行者能否在目标模式创建对象。它改写关系的目录记录和模式依赖，视图的行类型也会移动。DuckDB 的 `ALTER VIEW` 文档展示事务内改名，依赖该视图的定义需要单独更新。SQLite 的视图文档介绍创建和删除，`ALTER TABLE` 用于修改表。 [PostgreSQL 实现](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/commands/tablecmds.c#L17765-L17910) · [DuckDB ALTER VIEW](https://duckdb.org/docs/2.0/sql/statements/alter_view.html) · [SQLite CREATE VIEW](https://www.sqlite.org/lang_createview.html) · [SQLite ALTER TABLE](https://www.sqlite.org/lang_altertable.html)

本项目保留视图的编号并更新模式依赖。由于依赖视图保存的是 SQL，移动时还会改写并重新检查引用。视图行类型和只锁定涉及对象的实现仍有差距。 [功能测试](test-report.md#alter-view-set-schema-20261126) · [初版性能报告](performance-report-2026-10-30.md#alter-view-set-schema-cost-20261126)

## 2026-11-26 · 普通视图改名

PostgreSQL 修改目录中的关系名称和该视图的行类型名，其他对象继续按编号引用它。DuckDB 的视图改名随事务提交或回滚，依赖该视图的定义需要单独更新。SQLite 的 `ALTER TABLE` 改名适用于表。 [PostgreSQL ALTER VIEW](https://www.postgresql.org/docs/18/sql-alterview.html) · [PostgreSQL 改名实现](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/commands/tablecmds.c#L4022-L4102) · [DuckDB ALTER VIEW](https://duckdb.org/docs/current/sql/statements/alter_view) · [SQLite ALTER TABLE](https://www.sqlite.org/lang_altertable.html)

本项目保留视图的目录编号，并把依赖它的普通视图写成指向新名字的查询。支持的触发器随视图改名。视图的行类型尚待实现。 [功能测试](test-report.md#alter-view-rename-20261126) · [初版性能报告](performance-report-2026-10-30.md#alter-view-rename-cost-20261126)

## 2026-11-26 · 回滚备份少读一遍文件

PostgreSQL 的物理备份在传输文件时更新校验值，并默认等备份写入磁盘。SQLite 的在线备份按页复制，可以分次进行。DuckDB 通过检查点把日志中的写入合入数据库文件。 [PostgreSQL 备份实现](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/backup/basebackup.c#L1659-L1668) · [PostgreSQL 备份落盘](https://www.postgresql.org/docs/18/app-pgbasebackup.html) · [SQLite 在线备份](https://www.sqlite.org/backup.html) · [DuckDB 检查点](https://duckdb.org/docs/1.5/sql/statements/checkpoint)

本项目的回滚备份在复制顶层文件时计算校验值并同步。普通表改名仍复制整库。PostgreSQL 更新目录里的表名和对应行类型名，表的数据文件无需改名或复制。 [PostgreSQL 改名实现](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/commands/tablecmds.c#L4022-L4102) · [功能测试](test-report.md#transaction-backup-copy-20261126) · [性能报告](performance-report-2026-10-30.md#transaction-backup-copy-cost-20261126)

## 2026-11-26 · 跳过不存在的表

PostgreSQL 在执行普通 `ALTER TABLE` 前查找目标关系，带 `IF EXISTS` 时对缺表发出提示。SQLite 的 `ALTER TABLE` 直接修改保存的建表语句。DuckDB 的 `ALTER TABLE` 修改目录，改动随事务提交或回滚。 [PostgreSQL 实现](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/tcop/utility.c#L1200-L1257) · [SQLite ALTER TABLE](https://www.sqlite.org/lang_altertable.html) · [DuckDB ALTER TABLE](https://duckdb.org/docs/1.5/sql/statements/alter_table)

本项目在支持的表修改中检查 `IF EXISTS`。显式事务遇到缺表时无需先取得数据库独占锁来备份。实际改名继续使用整库恢复文件，保护同一事务内已完成的其他表修改和写入。 [功能测试](test-report.md#alter-if-exists-20261126) · [性能报告](performance-report-2026-10-30.md#alter-if-exists-cost-20261126)

## 2026-11-26 · 改名时检查原名和目标名

PostgreSQL 支持 `ALTER TABLE IF EXISTS ... RENAME TO ...`，原表不存在时发出提示。SQLite 的改名语法更改同一个数据库内保存的表定义。DuckDB 也从目录层修改表名，视图引用需要另行处理。 [PostgreSQL ALTER TABLE](https://www.postgresql.org/docs/18/sql-altertable.html) · [SQLite ALTER TABLE](https://www.sqlite.org/lang_altertable.html) · [DuckDB ALTER TABLE](https://duckdb.org/docs/1.5/sql/statements/alter_table)

项目普通表改名的原表缺失、缺少模式、重名和语法错误已经过对照。单条改名在写文件之前才备份，真正成功的改名仍使用整库备份保护回滚。PostgreSQL 允许用 `ALTER TABLE ... RENAME` 改部分其他关系对象的名字，本项目通过各对象的命令处理这些操作。 [功能测试](test-report.md#rename-name-checks-20261126) · [性能报告](performance-report-2026-10-30.md#rename-name-checks-cost-20261126)

## 2026-11-26 · 备份文件的同步

PostgreSQL 的 `pg_basebackup` 从运行中的集群取备份并生成文件清单，默认在客户端逐个打开并同步文件。SQLite 的在线备份接口按数据库页复制。DuckDB 的 `CHECKPOINT` 将日志同步到数据库文件，`EXPORT DATABASE` 则导出定义和表数据。 [PostgreSQL pg_basebackup](https://www.postgresql.org/docs/18/app-pgbasebackup.html) · [SQLite 在线备份](https://www.sqlite.org/backup.html) · [DuckDB CHECKPOINT](https://duckdb.org/docs/1.5/sql/statements/checkpoint) · [DuckDB EXPORT DATABASE](https://duckdb.org/docs/1.5/sql/statements/export)

项目的物理备份仍使用自己的备份格式。较大的备份可以同时校验和同步多份文件，同一流程也用于表改名等需要整库回滚备份的操作。普通表改名在 PostgreSQL 中只更新目录，项目的整库回滚备份仍是两者的主要成本差别。 [功能测试](test-report.md#backup-file-sync-20261126) · [性能报告](performance-report-2026-10-30.md#backup-file-sync-cost-20261126) · [PostgreSQL 改名](https://www.postgresql.org/docs/18/sql-altertable.html)

## 2026-11-26 · 普通表改名

PostgreSQL 在持有目标关系锁时更新目录里的表名及其行类型名，数据文件不随名称改动。SQLite 在 `sqlite_schema` 中重写表定义和引用，表内容保持原样。DuckDB 在事务中修改目录，改名可以回滚，依赖它的视图需要单独更新。 [PostgreSQL 18.6 实现](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/commands/tablecmds.c#L4022-L4102) · [SQLite ALTER TABLE](https://www.sqlite.org/lang_altertable.html) · [DuckDB ALTER TABLE](https://duckdb.org/docs/1.5/sql/statements/alter_table)

本项目的文件名仍包含表名。这次保留了同一数据库的写入日志和其他表的缓存，仍通过整库备份保护改名。普通表编号、外键、视图和保存点已对照。普通表目前缺少 PostgreSQL 为每张表建立的行类型。 [功能测试](test-report.md#table-rename-caches-20261126) · [性能报告](performance-report-2026-10-30.md#table-rename-caches-cost-20261126)

## 2026-11-26 · 复用表定义和依赖记录

PostgreSQL 在 `pg_depend` 保存对象之间的依赖，用于 `DROP RESTRICT` 和 `DROP CASCADE`，并在提交后让其他进程更新目录缓存。SQLite 使用数据库头里的模式版本识别表结构变化。DuckDB 允许在一个写入进程中缓存目录并通过多版本控制处理并发。 [PostgreSQL 依赖目录](https://www.postgresql.org/docs/18/catalog-pg-depend.html) · [PostgreSQL 缓存更新](https://raw.githubusercontent.com/postgres/postgres/REL_18_6/src/backend/utils/cache/inval.c) · [SQLite 文件格式](https://www.sqlite.org/fileformat2.html#schema_cookie) · [DuckDB 并发](https://duckdb.org/docs/1.5/connect/concurrency)

项目复用已保存的表定义和依赖记录。每次发布继续核对目录文件版本。视图、外键、改名和保存点已做同一组 SQL 对照。当前目录存储仍使用独立文件，并发和完整日志恢复还有差距。 [功能测试](test-report.md#relation-publication-20261126) · [性能报告](performance-report-2026-10-30.md#relation-publication-cost-20261126)

## 2026-11-26 · 复用已保存的列定义

PostgreSQL 在目录记录变更后让其他连接更新相应的缓存。SQLite 通过文件头里的模式版本判断是否需要重新读取表结构。DuckDB 可以在同一写入进程内缓存目录，通过多版本控制处理并发。 [PostgreSQL 目录缓存](https://raw.githubusercontent.com/postgres/postgres/REL_18_6/src/backend/utils/cache/inval.c) · [SQLite 文件格式](https://www.sqlite.org/fileformat2.html#schema_cookie) · [DuckDB 并发](https://duckdb.org/docs/1.5/connect/concurrency)

本项目在未修改列定义的事务中复用已生成的文件内容，同时检查目录文件版本。真实写入仍生成新内容。列数较多时，这也减少普通事务启动和数据查询的成本。 [功能测试](test-report.md#attribute-publication-20261126) · [性能报告](performance-report-2026-10-30.md#attribute-publication-cost-20261126)

## 2026-11-26 · 复用已保存的注释内容

PostgreSQL 记录数据页变更，并在事务提交后通知其他连接更新目录缓存。SQLite 的回滚日志流程保存并写回变更页。DuckDB 的检查点将写入日志合入数据库文件。 [PostgreSQL WAL](https://www.postgresql.org/docs/18/wal-intro.html) · [PostgreSQL 目录缓存](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/utils/cache/inval.c#L7-L33) · [SQLite 原子提交](https://www.sqlite.org/atomiccommit.html#writing_changes_to_the_database_file) · [DuckDB 检查点](https://duckdb.org/docs/1.5/sql/statements/checkpoint)

本项目保留上次生成的注释文件内容，发生修改后才重新生成。事务启动继续检查文件是否被其他连接或进程更新。两版本的完整查询、启动事务、数据改动和注释写入均有实测对照。 [功能测试](test-report.md#description-publication-20261126) · [性能报告](performance-report-2026-10-30.md#description-publication-cost-20261126)

## 2026-11-26 · 按编号定位注释范围

PostgreSQL 18.6 为 `pg_description` 建立了按对象编号、目录编号和列号排序的唯一 B-tree 索引。SQLite 的多列索引可利用开头的列定位记录。DuckDB 使用数据组的最小值和最大值跳过无匹配的组，也可以为部分等值查询使用 ART 索引。 [PostgreSQL 目录索引](https://github.com/postgres/postgres/blob/REL_18_6/src/include/catalog/pg_description.h#L46-L64) · [SQLite 查询规划](https://www.sqlite.org/queryplanner.html#multicolumn) · [DuckDB 索引](https://duckdb.org/docs/1.5/guides/performance/indexing)

项目按内存中的对象编号定位范围，再统计当前可见的记录。两个连接的实测显示，PostgreSQL 在写入注释未提交时读到先前已提交的记录。项目的读请求在事务启动时等写入释放数据库级锁。PostgreSQL 在被注释对象上取得锁，SQLite 的 WAL 模式允许读旧快照，DuckDB 在同一进程内使用多版本并发控制。 [PostgreSQL COMMENT](https://www.postgresql.org/docs/18/sql-comment.html) · [PostgreSQL 事务隔离](https://www.postgresql.org/docs/18/transaction-iso.html) · [SQLite 事务隔离](https://www.sqlite.org/isolation.html) · [DuckDB 并发](https://duckdb.org/docs/1.5/connect/concurrency) · [本项目测试](test-report.md#description-range-20261126)

## 2026-11-26 · 直接统计注释记录

PostgreSQL 可以从索引读取筛选所需的列，并根据该事务能看到的记录计数。SQLite 的精确计数可以在 B-tree 上完成。DuckDB 分批统计输入行，并可以将已确认不含空值的 `COUNT(列)` 转为 `COUNT(*)`。 [PostgreSQL 索引扫描](https://www.postgresql.org/docs/18/indexes-index-only-scans.html) · [SQLite Count 指令](https://www.sqlite.org/opcode.html#Count) · [DuckDB 计数实现](https://github.com/duckdb/duckdb/blob/v1.5.0/src/function/aggregate/distributive/count.cpp)

本项目直接用当前查询可见的注释记录统计总数和分项数量。编号范围仍需逐条比较，注释目录的实体索引和并发读取还有差距。 [测试报告](test-report.md#description-count-20261126) · [性能报告](performance-report-2026-10-30.md#description-count-cost-20261126)

## 2026-11-26 · 比较对象编号时省去重复目录检查

PostgreSQL 18.6 为三种整数到 `oid` 登记隐式转换，32 位整数可以保留原有位模式。它也可以从多列索引中按对象编号查找注释。SQLite 可以用包含查询字段的索引避免回表。DuckDB 的列最值记录可以跳过不可能匹配的数据组。 [PostgreSQL 转换定义](https://github.com/postgres/postgres/blob/REL_18_6/src/include/catalog/pg_cast.dat#L103-L112) · [PostgreSQL 多列索引](https://www.postgresql.org/docs/18/indexes-multicolumn.html) · [SQLite 查询规划](https://www.sqlite.org/queryplanner.html#covidx) · [DuckDB 索引](https://duckdb.org/docs/current/sql/indexes)

本项目执行已选定的编号比较时直接转换整数，显式使用的内置编号常量可以提前解析。用于比较的内置类型与搜索路径中的用户类型分别按各自规则确定。注释计数仍需扫描并检查每条候选记录。 [测试报告](test-report.md#oid-comparison-20261126) · [性能报告](performance-report-2026-10-30.md#oid-comparison-cost-20261126)

## 2026-11-26 · 注释目录可按名称查找

PostgreSQL 18.6 在 `pg_class` 登记注释目录，支持按名称和搜索路径转换为 `regclass`。SQLite 允许查询 `sqlite_schema`，该表没有登记自身。DuckDB 通过 `duckdb_tables()` 和 `duckdb_columns()` 提供对象编号和列信息。 [PostgreSQL 目录定义](https://github.com/postgres/postgres/blob/REL_18_6/src/include/catalog/pg_description.h#L46-L64) · [PostgreSQL 对象编号](https://www.postgresql.org/docs/18/datatype-oid.html) · [SQLite 模式表](https://www.sqlite.org/schematab.html) · [DuckDB 目录函数](https://duckdb.org/docs/current/sql/meta/duckdb_table_functions)

本项目登记固定关系编号 2609、四列及数据库自身分配的行类型。按搜索路径解析同名表，直接选择目录列时向客户端返回来源编号。执行计划显示实际使用的目录扫描，PostgreSQL 在受测的对象编号过滤条件下使用实体索引。本项目尚未补齐 PostgreSQL 的预置注释、注释索引以及 `psql \d` 所查的 `pg_policy`。 [测试报告](test-report.md#description-relation-20261126) · [性能报告](performance-report-2026-10-30.md#description-relation-cost-20261126)

## 2026-11-26 · 只备份注释文件

PostgreSQL 从基础备份重放归档的预写日志，可以在指定位置停止。SQLite 的回滚日志保存旧内容，预写日志模式则把改动写入日志后再合入数据库文件。DuckDB 将对象注释保存为目录元数据。 [PostgreSQL 恢复说明](https://www.postgresql.org/docs/18/continuous-archiving.html) · [SQLite 日志说明](https://sqlite.org/wal.html#how_wal_works) · [DuckDB 注释说明](https://duckdb.org/docs/1.5/sql/statements/comment_on)

本项目只为注释文件保留写入前的内容，随后建表时再补记建表的恢复信息。带恢复目标的启动目前只处理仍在初始时间线、保留完整且有提交时间的日志，并且除了待清理的注释事务之外没有其他目标后的提交。已清理的旧注释改动缺少通用的归档日志重放，带建表记录的日志仍不能按这一途径恢复。 [测试报告](test-report.md#comment-compact-undo-20261126) · [性能报告](performance-report-2026-10-30.md#comment-compact-undo-cost-20261126)

## 2026-11-26 · 保存注释时缩小备份范围

PostgreSQL 18.6 用对象编号定位并修改单条注释记录。SQLite 的回滚日志保存将被修改的页。DuckDB 把注释保存在目录对象的元数据中。 [PostgreSQL 注释写入源码](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/commands/comment.c#L149-L200) · [SQLite 回滚日志](https://sqlite.org/atomiccommit.html#creating_a_rollback_journal) · [DuckDB COMMENT ON](https://duckdb.org/docs/1.5/sql/statements/comment_on)

本项目沿用建表恢复日志，在写入前保存相关目录和旧版兼容注释文件。普通写入只更新这次注释涉及的文件。事务已经需要整库备份，或旧目录需要补登记表结构时，沿用完整备份流程。数据库级写锁仍持有到事务结束。该版本带恢复目标的启动会拒绝尚未清理的这类日志。 [回滚测试](test-report.md#comment-file-undo-20261126) · [性能报告](performance-report-2026-10-30.md#comment-file-undo-cost-20261126)

## 2026-11-26 · 读取已保存的对象注释

PostgreSQL 18.6 的 `pg_description` 用对象编号、所属目录和子对象编号标识注释，`obj_description` 和 `col_description` 读取对应记录。DuckDB 也支持 `COMMENT ON`，可用目录函数查看注释。SQLite 在 `sqlite_schema` 中保存对象的建表或建索引定义。 [PostgreSQL 注释目录](https://www.postgresql.org/docs/18/catalog-pg-description.html) · [PostgreSQL 注释函数源码](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/catalog/system_functions.sql#L274-L310) · [DuckDB COMMENT ON](https://duckdb.org/docs/1.5/sql/statements/comment_on) · [SQLite 模式表](https://sqlite.org/schematab.html)

本项目读取通过 `COMMENT ON` 保存的数据库内注释，并保留多行文本。PostgreSQL 预置的系统对象注释和跨数据库共享对象目录还有缺口。原版 `psql` 的 `\dn+` 还需要暂缓的模式权限字段。 [用法](MANUAL.md#查看对象注释) · [功能测试](test-report.md#object-description-20261126) · [性能对照](performance-report-2026-10-30.md#object-description-cost-20261126)

一条 SQL 先调用会改写注释的函数，再读取注释时，本项目会立即读到新内容。PostgreSQL 18.6 在该语句中仍读到旧内容，下一条语句才读到新内容。 [PostgreSQL 函数可见性说明](https://www.postgresql.org/docs/18/xfunc-volatility.html)

该版本已经能直接查询 `pg_description`。后续版本补齐了按名称查找和执行计划支持。

## 2026-11-26 · 在一次查询中复用模式编号索引

PostgreSQL 18.6 分别按模式名和编号建唯一索引，系统目录缓存使用这些索引。SQLite 用数据库文件头的模式版本检测结构变更。DuckDB 的 `duckdb_schemas()` 初始化时收集模式列表，再分批返回。 [PostgreSQL 18.6 模式目录](https://github.com/postgres/postgres/blob/REL_18_6/src/include/catalog/pg_namespace.h#L50-L55) · [SQLite 文件格式](https://sqlite.org/fileformat2.html#schema_cookie) · [DuckDB 1.5 源码](https://github.com/duckdb/duckdb/blob/v1.5.0/src/function/table/system/duckdb_schemas.cpp#L43-L65)

本项目筛选模式目录时，第一次执行归属判断会读取已经核验的编号索引，后续行可复用同一份索引。旧目录中同一编号存在多条记录时，用原有编号查找选中的名称。若查询执行中改动了模式，后续判断会重新读取目录。 [测试报告](test-report.md#namespace-identity-index-20261126) · [性能报告](performance-report-2026-10-30.md#namespace-identity-index-cost-20261126)

原版 `psql` 18.6 的 `\dn 模式名` 会另查复制发布信息。本项目仍缺这项查询所需的发布目录。`\dn+ 模式名` 也仍缺少模式权限字段。 [psql 模式列表源码](https://github.com/postgres/postgres/blob/REL_18_6/src/bin/psql/describe.c#L4886-L4958)

## 2026-11-26 · 筛选其他连接的临时模式

PostgreSQL 18.6 用模式编号从系统目录缓存查模式名，再判断名称前缀。SQLite 的虚拟机把行值放入寄存器供函数读取，DuckDB 按批向执行算子传递各列的数据。 [PostgreSQL 18.6 模式名称查找](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/catalog/namespace.c#L3483-L3508) · [SQLite Function 指令](https://sqlite.org/opcode.html#Function) · [DuckDB 向量格式](https://duckdb.org/docs/1.5/internals/vector)

前一版读取模式列表时，用该行已有的名称判断归属。一般参数和普通表里的编号仍要查目录。查询期间有模式变动时，会重新按编号查询。 [功能测试](test-report.md#temp-schema-source-reuse-20261126) · [性能对照](performance-report-2026-10-30.md#temp-schema-source-reuse-cost-20261126)

## 2026-11-26 · 查询临时模式的编号和归属

PostgreSQL 的 `pg_my_temp_schema()` 返回当前连接自己的编号。`pg_is_other_temp_schema(oid)` 可按编号排除其他临时模式，也识别 PostgreSQL 用于存放大字段的临时模式名称。SQLite 用 `PRAGMA database_list` 列出当前连接的数据库，DuckDB 提供 `duckdb_schemas()` 查询模式。 [PostgreSQL 18.6 判断源码](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/catalog/namespace.c#L3442-L3509) · [SQLite 数据库列表](https://sqlite.org/pragma.html#pragma_database_list) · [DuckDB 1.4 模式目录](https://duckdb.org/docs/1.4/sql/meta/duckdb_table_functions#duckdb_schemas)

本项目支持两条 SQL 调用，并经实际连接对照参数、编号类型和保存点回滚。项目重启或连接退出会清理自己的临时模式记录，PostgreSQL 可以留下空模式供以后复用。项目的临时表也没有单独的 TOAST 模式。 [测试报告](test-report.md#temp-schema-inspection-20261126) · [PostgreSQL 清理源码](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/catalog/namespace.c#L4321-L4348)

## 2026-11-26 · 按连接识别临时模式

PostgreSQL 18.6 在首次使用临时模式时才初始化它，按连接记录是否已经初始化。SQLite 在首次创建临时表时才创建临时数据库文件。DuckDB 把临时表放在当前连接的 `temp.main` 中。 [PostgreSQL 18.6 初始化源码](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/catalog/namespace.c#L4133-L4252) · [SQLite 临时数据库](https://sqlite.org/tempfiles.html#temp_databases) · [DuckDB 1.4 临时表](https://duckdb.org/docs/1.4/sql/statements/create_table#temporary-tables)

项目的新库也在首次使用时创建临时模式。通过 `pg_temp` 查表编号时，旧库中遗留的目录记录不会让尚未初始化的连接误报表不存在。两边的 `current_schema` 都可以在 `pg_temp` 优先时创建临时模式，并在事务或保存点回滚时撤销。DuckDB 也提供 `current_schema()`，默认返回 `main`。 [首次使用测试](test-report.md#lazy-temp-namespace-20261126) · [当前模式测试](test-report.md#current-schema-temp-20261126) · [PostgreSQL 18.6 搜索路径源码](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/catalog/namespace.c#L4523-L4551) · [DuckDB 1.4 函数说明](https://duckdb.org/docs/1.4/sql/functions/utility#current_schema)

PostgreSQL 在事务或子事务结束时分别处理临时模式的状态。DuckDB 将临时表与连接绑定，SQLite 把临时表放在独立的临时数据库里。本项目现在只登记待撤销的临时模式记录，实例重启后由现有的临时对象清理流程移除孤立记录。首次初始化仍持有目录写入的数据库级锁，事务结束前，其他连接读取普通表也可能等锁超时。 [PostgreSQL 18.6 回滚源码](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/catalog/namespace.c#L4245-L4319) · [DuckDB 1.4 临时表](https://duckdb.org/docs/1.4/sql/statements/create_table#temporary-tables) · [SQLite 临时数据库](https://sqlite.org/tempfiles.html#temp_databases) · [性能报告](performance-report-2026-10-30.md#temp-namespace-row-undo-cost-20261126)

PostgreSQL 创建模式时向带索引的 `pg_namespace` 插入一行。本项目使用模式目录文件，确认整套目录文件仍是当前版本后，只为这次写入编码模式记录。检查发现目录文件缺失或已被其他连接替换时，沿用完整的目录校验和写入流程。 [PostgreSQL 18.6 模式写入](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/catalog/pg_namespace.c#L67-L92) · [本项目性能报告](performance-report-2026-10-30.md#temp-schema-scoped-publication-cost-20261126)

## 2026-11-26 · 表名前带上数据库名

PostgreSQL 将 `数据库名.模式名.表名` 中的数据库名与当前连接的数据库核对，再在指定模式中找表。显式文本转换和未定型字面量对缺失模式使用不同的错误码。SQLite 可以通过两段名称指定主库、临时库或附加数据库。DuckDB 支持分别指定目录和模式。 [PostgreSQL 18.6 名称查找源码](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/catalog/namespace.c#L417-L504) · [PostgreSQL 18.6 转换源码](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/utils/adt/regproc.c#L817-L856) · [SQLite 对象名称](https://sqlite.org/lang_naming.html) · [DuckDB 1.4.2 目录查找源码](https://github.com/duckdb/duckdb/blob/v1.4.2/src/catalog/catalog.cpp#L395-L433)

本项目的 `regclass` 输入现在可以带上当前数据库名。写其他库名返回 `0A000`。普通模式不存在时，文本或变长字符串转换返回 `3F000`，未定型字面量返回 `42P01`。 [用法](MANUAL.md#从文本列查找表的编号) · [测试](test-report.md#regclass-qualified-database-20261126)

## 2026-11-26 · 用查询参数指定要查看的表

PostgreSQL 的索引扫描在执行时计算依赖运行时数据的查找值，重新扫描时会重算。SQLite 将等值条件的右侧求值写入用于查找的寄存器。DuckDB 在支持提前筛选的扫描中遇到参数时，可在执行时重新绑定筛选条件。 [PostgreSQL 18.6 索引扫描源码](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/executor/nodeIndexscan.c#L504-L610) · [SQLite 3.51.0 等值条件源码](https://github.com/sqlite/sqlite/blob/version-3.51.0/src/wherecode.c#L775-L805) · [DuckDB 1.4.2 条件筛选源码](https://github.com/duckdb/duckdb/blob/v1.4.2/src/optimizer/pushdown/pushdown_get.cpp#L8-L30)

本项目在直接查询 `pg_attribute`、第一项条件按对象编号等值筛选时，可先用文本参数查找表编号，再为匹配的列生成查询行。参数值来自本次执行。后续表达式如果改变了查找结果，扫描按原顺序继续交给查询自身筛选。目录元数据仍取自整份快照。 [测试](test-report.md#catalog-runtime-key-20261126) · [性能对照](performance-report-2026-10-30.md#catalog-runtime-key-cost-20261126)

## 2026-11-26 · 从文本查找表

PostgreSQL 18.6 将 `text` 和 `varchar` 转成 `regclass` 时按关系名查找。显示结果时按对象编号读取目录缓存，再决定是否带上模式名。SQLite 的 `PRAGMA table_xinfo` 先定位指定的表，再遍历它的列。DuckDB 按名称查到候选目录项后，选择当前事务可见的版本。 [PostgreSQL 18.6 转换和输出源码](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/utils/adt/regproc.c) · [PostgreSQL 18.6 转换声明](https://github.com/postgres/postgres/blob/REL_18_6/src/include/catalog/pg_cast.dat#L247-L250) · [SQLite 3.51.0 表信息源码](https://github.com/sqlite/sqlite/blob/version-3.51.0/src/pragma.c#L1158-L1205) · [DuckDB 1.4.2 目录查找源码](https://github.com/duckdb/duckdb/blob/v1.4.2/src/catalog/catalog_set.cpp#L538-L550)

该版本用当前事务可见的目录按名称和编号查找对应表，沿用原有的目录文件校验。文本 `007` 可以查到名为 `"007"` 的表，直接写下的 `'007'::regclass` 则表示编号 7。该轮测试中，目录查询还会逐行求值运行时文本。 [测试](test-report.md#regclass-runtime-20261126) · [性能对照](performance-report-2026-10-30.md#regclass-runtime-cost-20261126)

## 2026-11-26 · 按表名查列时怎样确定对象

PostgreSQL 可以在解析阶段把 `regclass` 字面量转换成实际对象编号，在相关对象变更或搜索路径变化时重新分析已准备的语句。SQLite 执行预编译语句时核对结构版本号。DuckDB 用目录版本与身份识别需要重新绑定的语句。 [PostgreSQL 对象编号类型](https://www.postgresql.org/docs/18/datatype-oid.html) · [PostgreSQL PREPARE](https://www.postgresql.org/docs/18/sql-prepare.html) · [SQLite 结构版本](https://www.sqlite.org/fileformat.html#schema_cookie) · [DuckDB 目录版本检查](https://raw.githubusercontent.com/duckdb/duckdb/v1.4.2/src/main/prepared_statement_data.cpp)

本项目复用当前语句校验字面表名时得到的对象编号，用于已绑定为 `oid` 的等值比较。显式文本转换及参数保留运行时查找。已有预编译语句在同名表改名又回滚后的绑定与 PostgreSQL 存在差异。 [测试](test-report.md#regclass-catalog-filter-20261126) · [性能对照](performance-report-2026-10-30.md#regclass-catalog-cost-20261126)

## 2026-11-26 · 用表编号缩小列目录的读取范围

PostgreSQL 转换未知类型的字符串时可在解析阶段生成已定型的常量；`pg_attribute` 有按表编号、列序号查找的索引。SQLite 分析 `WHERE` 的比较条件，再为符合条件的项选择索引。DuckDB 的优化器把可预先计算的表达式变成常量。 [PostgreSQL 18.6 类型转换源码](https://raw.githubusercontent.com/postgres/postgres/REL_18_6/src/backend/parser/parse_coerce.c) · [PostgreSQL 18.6 列目录声明](https://raw.githubusercontent.com/postgres/postgres/REL_18_6/src/include/catalog/pg_attribute.h) · [SQLite 条件分析](https://www.sqlite.org/optoverview.html#where_clause_analysis) · [DuckDB 常量折叠源码](https://raw.githubusercontent.com/duckdb/duckdb/v1.4.2/src/optimizer/rule/constant_folding.cpp)

本项目确认等值条件中的常量实际使用内置 `oid` 类型，再将各种写法转换成同一个编号。用表名转换得到 `regclass` 的情况仍需要查询实际目录。 [测试结果](test-report.md#typed-oid-catalog-filter-20261126) · [性能对照](performance-report-2026-10-30.md#typed-oid-catalog-cost-20261126)

## 2026-11-26 · 关闭时保留目录所需的数据

PostgreSQL 后端按类型编号维护类型缓存，并注册目录变更的失效回调。SQLite 的关闭接口要求先释放连接等资源。DuckDB 的数据库实例先清理附加数据库，再释放调度器、日志管理器和缓冲区。 [PostgreSQL 18.6 类型缓存源码](https://raw.githubusercontent.com/postgres/postgres/REL_18_6/src/backend/utils/cache/typcache.c) · [SQLite 关闭接口](https://www.sqlite.org/c3ref/initialize.html) · [DuckDB 1.4.2 数据库实例源码](https://raw.githubusercontent.com/duckdb/duckdb/v1.4.2/src/main/database.cpp)

本项目把内置类型表保留到进程结束。关闭期间如果需要刷新目录，表结构和索引名称直接从文件读取。 [验证记录](test-report.md#catalog-shutdown-20261126)

## 2026-11-24 · 从文件读取已有目录

PostgreSQL 可以按键查询系统目录缓存，需要修改记录的调用方可显式复制该记录。SQLite 在 `sqlite_schema` 保存定义对象的 SQL，并用文件头的结构版本核对已准备的语句。DuckDB 从目录项集合中查找对象，并按事务决定适用的版本。 [PostgreSQL 18.6 目录缓存源码](https://raw.githubusercontent.com/postgres/postgres/REL_18_6/src/backend/utils/cache/syscache.c) · [SQLite 结构表](https://www.sqlite.org/fileformat.html#storage_of_the_sql_database_schema) · [DuckDB 1.4.2 目录项源码](https://raw.githubusercontent.com/duckdb/duckdb/v1.4.2/src/catalog/catalog_set.cpp)

本项目直接从文件读取目录时仍解析和核对记录，只为可写模型构造发布时的对照副本。Linux 会把同一轮的目录文件检查集中到一个描述符下。直接读取的时间缩短，已有目录模型的 SQL 仍承担重复的文件状态检查。 [性能对照](performance-report-2026-10-30.md#catalog-cold-read-cost-20261124)

## 2026-11-24 · 表结构变化后如何刷新缓存

PostgreSQL 记录系统目录变更，在命令结束、提交或回滚时按可见性规则处理缓存失效。SQLite 用数据库文件头中的结构版本号检查预编译语句。DuckDB 对预编译语句核对所依赖数据库的目录身份和版本。 [PostgreSQL 18.6 缓存失效源码](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/utils/cache/inval.c) · [SQLite 文件格式](https://www.sqlite.org/fileformat.html#schema_cookie) · [DuckDB 1.4.2 预编译语句源码](https://github.com/duckdb/duckdb/blob/v1.4.2/src/main/prepared_statement_data.cpp)

本项目的表定义和索引名称分别保存在文件里。再次读取时核对文件身份、长度和时间，命中时可复用已解析的内容。数据库原有的事务读取规则照常生效。 [用例和恢复验证](test-report.md#witnessed-index-files-20261124) · [性能对照](performance-report-2026-10-30.md#witnessed-index-files-cost-20261124)

## 2026-11-24 · 读取索引定义时如何识别函数

PostgreSQL 在分析 SQL 时为函数调用选择具体函数编号和结果类型。`pg_get_indexdef` 执行时通过系统目录缓存按编号取得索引记录。SQLite 可以用 `PRAGMA index_xinfo` 查询索引列，DuckDB 通过 `duckdb_indexes()` 的 `sql` 字段给出索引定义。 [PostgreSQL 18.6 函数绑定](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/parser/parse_func.c) · [PostgreSQL 18.6 索引定义](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/utils/adt/ruleutils.c) · [SQLite 索引列](https://www.sqlite.org/pragma.html#pragma_index_xinfo) · [DuckDB 索引目录](https://duckdb.org/docs/current/sql/meta/duckdb_table_functions#duckdb_indexes)

本项目在行执行阶段沿用已绑定的返回类型。定向跟踪显示，五列索引详情查询的目录文件状态检查从约 396–408 次减为 276 次，表定义和索引名称文件各打开 6 次。 [性能对照](performance-report-2026-10-30.md#bound-catalog-results-cost-20261124)

## 2026-11-24 · 检查表和索引的列信息

PostgreSQL 在 `pg_attribute` 上按表编号和列序号建索引，并为按列序号查找保留缓存。SQLite 的 `PRAGMA table_xinfo` 返回指定表的列。DuckDB 通过 `duckdb_columns()` 返回各表的列信息。 [PostgreSQL 18.6 源码](https://github.com/postgres/postgres/blob/REL_18_6/src/include/catalog/pg_attribute.h) · [SQLite 列说明](https://www.sqlite.org/pragma.html#pragma_table_xinfo) · [DuckDB 列信息](https://duckdb.org/docs/current/sql/meta/duckdb_table_functions#duckdb_columns)

本项目读取已有列目录时，先按对象编号归拢系统列，再检查每个对象应有的列。对象增多时，检查次数随列数和对象数增长，省去为每张表重复扫描整个目录的开销。读取单个对象的操作仍会经过目录校验。 [性能对照](performance-report-2026-10-30.md#system-attribute-validation-cost-20261124)

## 2026-11-24 · 查询索引的列

PostgreSQL 在 `pg_attribute` 为索引的每一列保存一条记录，`psql` 通过 `pg_index.indnkeyatts` 确定哪些列是键。SQLite 的 `PRAGMA index_xinfo` 区分键和辅助定位列。DuckDB 的 `duckdb_indexes()` 列出显式创建的索引和对应的建索引语句。 [PostgreSQL 列目录](https://www.postgresql.org/docs/18/catalog-pg-attribute.html) · [PostgreSQL 索引目录](https://www.postgresql.org/docs/18/catalog-pg-index.html) · [SQLite 索引列](https://www.sqlite.org/pragma.html#pragma_index_xinfo) · [DuckDB 索引目录](https://duckdb.org/docs/current/sql/meta/duckdb_table_functions#duckdb_indexes)

本项目普通 B 树和哈希索引使用已有目录文件保存列记录，原版 `psql` 可读取。简单的五列索引详情查询在本机测得约 8–9 毫秒，PostgreSQL 18.6 约 0.3–0.5 毫秒。 [功能测试](test-report.md#index-attributes-20261124) · [性能对照](performance-report-2026-10-30.md#index-attributes-cost-20261124)

<a id="index-predicate-comparison-20261124"></a>
## 2026-11-24 · 部分索引条件如何保存和显示

PostgreSQL 在 `pg_index.indpred` 中保存条件的表达式树，用 `pg_get_expr` 生成可读 SQL。SQLite 的部分索引也只收录条件为真的行，建索引语句保存在 `sqlite_schema`。DuckDB 的分区范围摘要可以依据筛选条件跳过部分行组。 [PostgreSQL 的索引目录](https://www.postgresql.org/docs/18/catalog-pg-index.html) · [SQLite 部分索引](https://www.sqlite.org/partialindex.html) · [SQLite 结构目录](https://www.sqlite.org/schematab.html) · [DuckDB 的范围摘要](https://duckdb.org/docs/current/guides/performance/indexing#zonemaps)

本项目在原有索引文件中保留条件的 SQL。从目录读取时，用实际列号、列类型和 PostgreSQL 内置运算符编号生成所支持的表达式树。条件的转换范围及查询规划限制见验证记录。 [功能测试](test-report.md#index-predicate-20261124) · [性能对照](performance-report-2026-10-30.md#index-predicate-cost-20261124)

<a id="catalog-join-filter-comparison-20261124"></a>
## 2026-11-24 · 目录连接的筛选顺序

PostgreSQL 会在生成执行计划时选择访问路径，`EXPLAIN` 可以显示筛选发生在哪个环节。SQLite 记录外连接中的 `ON` 条件来源，以保留和 `WHERE` 不同的语义。DuckDB 会把等值条件传给其他等价列，再将条件下推到数据读取。 [PostgreSQL 执行计划](https://www.postgresql.org/docs/18/using-explain.html) · [SQLite 的条件分析](https://www.sqlite.org/optoverview.html#where_clause_analysis) · [DuckDB 的优化方法](https://duckdb.org/docs/current/internals/overview)

本项目在三个目录的连接中，沿已绑定的对象编号相等条件缩小读取范围。左连接只向可补空值的一侧传递条件。原查询中的 `ON` 和 `WHERE` 仍参与执行。此路径用于符合条件的目录连接，通用连接优化继续跟踪。 [验证范围](test-report.md#catalog-join-filter-20261124) · [性能对照](performance-report-2026-10-30.md#catalog-join-filter-cost-20261124)

<a id="primary-constraint-comparison-20261124"></a>
## 2026-11-24 · 主键、外键与索引的关联

PostgreSQL 的 `pg_constraint` 保存约束编号、定义中的列号和相关索引编号。主键和引用该主键的外键会指向同一个索引。SQLite 用 `PRAGMA foreign_key_list` 查看外键声明。DuckDB 的 `duckdb_constraints()` 提供约束位置、列名和外键引用目标。 [PostgreSQL 约束目录](https://www.postgresql.org/docs/18/catalog-pg-constraint.html) · [SQLite 外键列表](https://www.sqlite.org/pragma.html#pragma_foreign_key_list) · [DuckDB 约束信息](https://duckdb.org/docs/1.5/sql/meta/duckdb_table_functions#duckdb_constraints)

本项目在已有的约束目录中登记主键约束编号，并关联实际使用的主键索引。外键列与被引用的主键是同一组列时，关联该主键索引。其他唯一键及完整的约束依赖仍待实现。 [验证范围](test-report.md#primary-constraint-20261124) · [性能对照](performance-report-2026-10-30.md#primary-constraint-cost-20261124)

<a id="primary-index-comparison-20261124"></a>
## 2026-11-24 · 主键索引的编号和来源

PostgreSQL 为主键约束和支撑它的索引分别分配编号，并用 `pg_constraint.conindid` 连接两者。SQLite 可以用 `PRAGMA index_list` 的 `pk` 标记识别主键索引。DuckDB 的 `duckdb_indexes()` 列出显式索引，主键可通过 `duckdb_constraints()` 查询。 [PostgreSQL 约束目录](https://www.postgresql.org/docs/18/catalog-pg-constraint.html) · [SQLite 索引列表](https://www.sqlite.org/pragma.html#pragma_index_list) · [DuckDB 索引信息](https://duckdb.org/docs/current/sql/meta/duckdb_table_functions#duckdb_indexes)

本项目从表定义读取主键列，登记独立索引编号，数据仍由表原有的主键索引维护。`pg_index` 及索引列信息可按编号查询。 [查询示例](MANUAL.md#查询主键索引) · [性能报告](performance-report-2026-10-30.md#primary-index-cost-20261124)

<a id="pg-index-comparison-20261124"></a>
## 2026-11-24 · 按表查询索引

PostgreSQL 的 `pg_index` 记录索引与表的对象编号，分开记录键列数和总列数。SQLite 的 `PRAGMA index_list` 区分显式索引、主键和唯一约束，`PRAGMA index_xinfo` 可读取索引列。DuckDB 在 `duckdb_indexes()` 中列出显式创建的索引，并通过 `duckdb_constraints()` 提供约束信息。 [PostgreSQL 索引目录](https://www.postgresql.org/docs/18/catalog-pg-index.html) · [SQLite 索引列表](https://www.sqlite.org/pragma.html#pragma_index_list) · [DuckDB 索引信息](https://duckdb.org/docs/current/sql/meta/duckdb_table_functions#duckdb_indexes)

本项目使用已经保存的索引编号、所属表和索引定义。按表号或索引号等值筛选时，只读取匹配对象的定义。 [使用说明](MANUAL.md#按表查询索引) · [性能报告](performance-report-2026-10-30.md#pg-index-cost-20261124)

<a id="index-definition-comparison-20261124"></a>
## 2026-11-24 · 查询索引的定义

PostgreSQL 根据索引编号读取索引目录，再用当前的表名、列名、访问方式和附带列生成建索引语句。SQLite 的 `sqlite_schema` 保存建索引 SQL，`PRAGMA index_xinfo` 提供索引列。DuckDB 的 `duckdb_indexes()` 可以列出显式索引及其定义。 [PostgreSQL 源码](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/utils/adt/ruleutils.c) · [SQLite 结构目录](https://www.sqlite.org/schematab.html) · [SQLite 索引列](https://www.sqlite.org/pragma.html#pragma_index_xinfo) · [DuckDB 索引信息](https://duckdb.org/docs/current/sql/meta/duckdb_table_functions#duckdb_indexes)

本项目从实际索引编号和依赖关系找到所属表，只读取该表保存的索引定义。可以还原普通表上显式创建的普通 B 树、唯一 B 树及哈希索引，也可读回受支持的 `date_trunc` 表达式。 [使用说明](MANUAL.md#查询索引的定义) · [性能报告](performance-report-2026-10-30.md#index-definition-cost-20261124)

<a id="array-subquery-comparison-20261124"></a>
## 2026-11-24 · 把查询结果收进数组

PostgreSQL 逐行收集 `ARRAY(SELECT ...)` 的结果，并保留列类型和空值。DuckDB 的同类语法返回列表。SQLite 可用 `json_group_array` 生成 JSON 数组，列表的顺序可在聚合调用中指定。 [PostgreSQL 表达式说明](https://www.postgresql.org/docs/18/sql-expressions.html#SQL-SYNTAX-ARRAY-CONSTRUCTORS) · [PostgreSQL 执行器源码](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/executor/nodeSubplan.c) · [DuckDB 子查询](https://duckdb.org/docs/current/sql/expressions/subqueries#array-subqueries) · [SQLite JSON 聚合](https://www.sqlite.org/json1.html#array_and_object_aggregate_functions)

本项目直接从已绑定的子查询读取带类型的值，按子查询实际输出次序生成数组。只在本次查询内复用不依赖外层行的结果。分组读取需要按外层行分别执行对应的子查询。 [查询示例](MANUAL.md#把查询结果收进数组) · [性能对照](performance-report-2026-10-30.md#array-subquery-cost-20261124)

<a id="roles-view-comparison-20261124"></a>
## 2026-11-24 · 公开角色视图

PostgreSQL 从共享角色目录读取角色属性，将密码字段替换为固定的掩码，并从角色设置目录加入全局默认配置。SQLite 把访问检查交给宿主应用的授权回调。DuckDB 的嵌入式进程也由宿主控制数据库访问。 [PostgreSQL 视图源码](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/catalog/system_views.sql) · [SQLite 授权接口](https://www.sqlite.org/c3ref/set_authorizer.html) · [DuckDB 安全模型](https://duckdb.org/security#security-model)

本项目的 `pg_roles` 从当前实例的共享目录读取真实编号和属性。明确按编号查找时，只取对应角色。查询结果始终使用固定掩码。角色级的默认配置、角色成员目录和行访问规则目录仍待实现。 [使用说明](MANUAL.md#列出数据库角色) · [测试报告](test-report.md#roles-view-20261124)

<a id="partition-ancestors-comparison-20261124"></a>
## 2026-11-24 · 查询分区归属

PostgreSQL 18.6 用继承目录的表编号连接子分区与父表。`pg_partition_ancestors` 从输入的分区开始向上查找。SQLite 的 `PRAGMA table_list` 提供每张表的基本信息，虚拟表可以提供带参数的行来源。DuckDB 的 Hive 分区读取器从目录结构取得分区键，可以跳过与查询条件无关的文件。 [PostgreSQL 分区函数源码](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/utils/adt/partitionfuncs.c) · [PostgreSQL 父表查询源码](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/catalog/partition.c) · [SQLite 表清单](https://www.sqlite.org/pragma.html#pragma_table_list) · [SQLite 虚拟表](https://www.sqlite.org/vtab.html#table_valued_functions) · [DuckDB 文件分区](https://duckdb.org/docs/current/data/partitioning/hive_partitioning)

本项目用表的实际目录编号和已保存的分区定义查找。普通表走按编号查找，可直接结束。旧版的子分区需要有明确的目录标记和唯一匹配的父表定义。普通继承关系不参与查询。独立子分区、分区索引和 PostgreSQL 的完整分区目录仍有差距。 [使用说明](MANUAL.md#查询分区归属) · [测试报告](test-report.md#partition-ancestors-20261124)

<a id="foreign-key-definition-comparison-20261124"></a>
## 2026-11-24 · 还原外键的 SQL 定义

PostgreSQL 18.6 按约束编号读取当前定义。它根据列号取得当前列名，根据搜索路径决定是否写出引用表所在的模式，并省略默认的 `NO ACTION`。SQLite 的 `PRAGMA foreign_key_list` 把动作与引用列分字段返回。DuckDB 的 `duckdb_constraints()` 还提供约束的 SQL 片段。 [PostgreSQL 函数源码](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/utils/adt/ruleutils.c) · [SQLite 查询外键](https://www.sqlite.org/pragma.html#pragma_foreign_key_list) · [DuckDB 约束信息](https://duckdb.org/docs/current/sql/meta/duckdb_table_functions#duckdb_constraints)

本项目由已登记的普通外键、当前表定义和验证状态还原相应 SQL，同时提供 `confupdtype` 和 `confdeltype`。旧版已经合并保存的动作沿用记录中的 `RESTRICT`。更新或删除被引用行时，`NO ACTION` 与 `RESTRICT` 的完整执行时机差异仍待补齐。 [测试报告](test-report.md#foreign-key-definition-20261124)

<a id="foreign-key-catalog-comparison-20261124"></a>
## 2026-11-24 · 查询外键和它引用的列

PostgreSQL 18.6 把约束登记为 `pg_constraint` 对象，外键行关联本表、引用表和两侧的列号。约束名只需在同一张表内唯一，约束编号可以独立查找。SQLite 用 `PRAGMA foreign_key_list` 列出指定表的外键。DuckDB 的 `duckdb_constraints()` 返回约束名称、定义、列和引用目标，也提供该约束在表定义中的位置。 [PostgreSQL 目录源码](https://github.com/postgres/postgres/blob/REL_18_6/src/include/catalog/pg_constraint.h) · [SQLite 外键查询](https://www.sqlite.org/pragma.html#pragma_foreign_key_list) · [DuckDB 约束信息](https://duckdb.org/docs/current/sql/meta/duckdb_table_functions#duckdb_constraints)

本项目沿用实际执行外键的表定义，从目录分配并保存独立编号。查询用当前表的列号和现有约束状态生成结果。这一轮覆盖具备目录身份的普通表外键，随后加入了定义显示。分区约束、其他约束类型和支持外键的索引编号仍待补齐。 [目录测试](test-report.md#foreign-key-catalog-20261124) · [定义显示](test-report.md#foreign-key-definition-20261124)

<a id="catalog-oid-lookup-comparison-20261124"></a>
## 2026-11-24 · 按编号查找类型和排序规则

PostgreSQL 18.6 为 `pg_type.oid` 和 `pg_collation.oid` 定义唯一 B 树索引，两者也用于系统目录缓存。SQLite 在关联子查询中可以使用可用索引缩小读取范围。DuckDB 对关联子查询执行去关联改写，可以把逐行子查询转换为连接等操作。 [PostgreSQL 类型目录源码](https://github.com/postgres/postgres/blob/REL_18_6/src/include/catalog/pg_type.h) · [PostgreSQL 排序规则目录源码](https://github.com/postgres/postgres/blob/REL_18_6/src/include/catalog/pg_collation.h) · [SQLite 查询计划](https://www.sqlite.org/eqp.html) · [DuckDB 关联子查询](https://duckdb.org/2023/05/26/correlated-subqueries-in-sql)

本项目在这两张系统表组成的查询中，利用外层已有的对象编号，只把匹配的目录记录转换成行，再执行原有筛选条件。类型记录继续取自执行开始时持有的目录快照。类型目录仍需扫描快照中的编号，跨查询的持久索引和更普遍的子查询改写仍有差距。 [测试范围](test-report.md#catalog-oid-lookup-20261124) · [性能对照](performance-report-2026-10-30.md#catalog-oid-lookup-cost-20261124)

<a id="collation-catalog-comparison-20261124"></a>
## 2026-11-24 · 查询列使用的排序规则

PostgreSQL 用 `pg_attribute.attcollation` 连接 `pg_collation`，目录包含实现方式、编码、区域设置和版本。`psql` 只在列的排序规则与类型默认值不同时显示名称。SQLite 的 `PRAGMA collation_list` 列出连接可用的排序规则。DuckDB 用 `PRAGMA collations` 返回可用名称。 [PostgreSQL 排序规则目录](https://www.postgresql.org/docs/18/catalog-pg-collation.html) · [psql 18.6 源码](https://github.com/postgres/postgres/blob/REL_18_6/src/bin/psql/describe.c) · [SQLite PRAGMA](https://www.sqlite.org/pragma.html#pragma_collation_list) · [DuckDB PRAGMA](https://duckdb.org/docs/stable/configuration/pragmas#collations)

本项目从实际列定义登记支持的内置排序规则。共有的 `default`、`C`、`POSIX` 和 `ucs_basic` 使用 PostgreSQL 的编号，项目自带的三个比较规则使用保留编号。用户自定义规则、操作系统提供的其他规则及完整 ICU 支持仍需补齐。 [功能验证](test-report.md#collation-catalog-20261124) · [性能对照](performance-report-2026-10-30.md#collation-catalog-cost-20261124)

<a id="column-default-expression-comparison-20261124"></a>
## 2026-11-24 · 查询列的默认值

PostgreSQL 在 `pg_attrdef.adbin` 保存表达式树。`pg_get_expr` 从树中生成 SQL，并在需要时用当前关系解释列编号。SQLite 的 `PRAGMA table_xinfo` 直接提供默认值。DuckDB 的 `information_schema.columns` 提供 SQL 格式的默认表达式。 [PostgreSQL 默认值目录](https://www.postgresql.org/docs/18/catalog-pg-attrdef.html) · [PostgreSQL 18.6 显示实现](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/utils/adt/ruleutils.c) · [SQLite 列信息](https://www.sqlite.org/pragma.html#pragma_table_xinfo) · [DuckDB 列信息](https://duckdb.org/docs/current/sql/meta/information_schema#columns-columns)

本项目读取已登记的默认值，按实际类型生成受支持的常量节点，并用存下来的对象编号查找当前名称。只查默认值编号或列号时跳过表达式。普通运算、序列调用和生成列引用还需要其他节点的实现。 [功能验证](test-report.md#column-default-expression-20261124) · [性能对照](performance-report-2026-10-30.md#column-default-expression-cost-20261124)

<a id="format-type-comparison-20261124"></a>
## 2026-11-24 · 查询列的类型和长度

PostgreSQL 从类型目录缓存获取指定编号的类型及数组元素，按搜索路径决定是否加上模式名。长度和精度来自列保存的修饰值，按类型的输出函数生成。SQLite 的 `PRAGMA table_xinfo` 直接给出列声明中的类型及隐藏列标记。DuckDB 的 `duckdb_columns()` 把类型名、类型编号、精度和小数位数分别列出。 [PostgreSQL 18.6 类型格式化实现](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/utils/adt/format_type.c) · [SQLite 列信息](https://www.sqlite.org/pragma.html#pragma_table_xinfo) · [DuckDB 列信息](https://duckdb.org/docs/stable/sql/meta/duckdb_table_functions.html#duckdb_columns)

本项目也从类型编号生成显示名称，使用类型和数组元素间的真实目录关联，并读取列实际保存的长度或精度。可以从不可变的内置类型声明确定结果时，跳过整个目录的读取和复制。搜索路径可能选中同名用户类型时，使用当前目录判断。 [功能验证](test-report.md#format-type-20261124) · [性能对照](performance-report-2026-10-30.md#format-type-cost-20261124)

<a id="pg-access-method-comparison-20261124"></a>
## 2026-11-24 · 查表和索引的访问方式

PostgreSQL 通过 `pg_class.relam` 关联 `pg_am`，并通过 `pg_get_userbyid` 将所有者编号转为角色名。SQLite 的 `pragma_index_list` 报告每张表的索引来源，包括主键、唯一约束和显式索引。DuckDB 将显式索引和约束的元数据分别放在 `duckdb_indexes()` 与 `duckdb_constraints()`。 [PostgreSQL 访问方式目录](https://www.postgresql.org/docs/18/catalog-pg-am.html) · [PostgreSQL 18.6 目录编号](https://github.com/postgres/postgres/blob/REL_18_6/src/include/catalog/pg_am.dat) · [SQLite 索引元数据](https://www.sqlite.org/pragma.html#pragma_index_list) · [DuckDB 元数据函数](https://duckdb.org/docs/stable/sql/meta/duckdb_table_functions.html)

本项目复用实际的索引维护方式和持久化索引名称。堆表和 PostgreSQL 共有的访问方式采用相同编号，项目自己的 Bloom 和全文索引使用保留编号。复合 B 树按 B 树显示。访问方式的处理函数、自定义访问方式以及索引和约束目录仍有差距。 [测试](test-report.md#pg-access-method-20261124) · [性能](performance-report-2026-10-30.md#pg-access-method-cost-20261124)

<a id="psql-catalog-discovery-comparison-20261124"></a>
## 2026-11-24 · psql 按名称查找表

PostgreSQL 的 `psql` 通过 SQL 连接 `pg_class` 和 `pg_namespace`，用正则匹配表名，再通过 `pg_table_is_visible` 处理搜索路径里的同名关系。PostgreSQL 用目录缓存查找关系，并按模式、选项和排序规则复用已编译的正则表达式。SQLite 的 `.tables` 从各个已连接数据库的 `sqlite_schema` 读取名称。DuckDB 可用 SQL `DESCRIBE` 直接查看表或查询的列。 [psql 18.6 源码](https://github.com/postgres/postgres/blob/REL_18_6/src/bin/psql/describe.c) · [PostgreSQL 搜索路径](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/catalog/namespace.c) · [PostgreSQL 正则缓存](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/utils/adt/regexp.c) · [SQLite 命令行工具](https://www.sqlite.org/cli.html#querying_the_database_schema) · [DuckDB DESCRIBE](https://duckdb.org/docs/stable/sql/statements/describe.html)

本项目使用现有目录中的关系编号与名称索引完成搜索路径判断。正则匹配在每个执行线程中保留最近使用的四个模式。普通表的名称查找已经通过原版 `psql` 18.6 验证。 [测试](test-report.md#psql-catalog-discovery-20261124) · [性能对照](performance-report-2026-10-30.md#psql-catalog-discovery-cost-20261124)

<a id="scram-libpq-comparison-20261124"></a>
## 2026-11-24 · 原版 psql 通过 SCRAM 登录

PostgreSQL 从连接启动消息选择账户。libpq 在 SCRAM 第一条消息中将用户名留空。服务端的认证挑战和最终签名使用消息长度界定数据。DuckDB 的 PostgreSQL 扩展使用 libpq 连接参数。SQLite 由调用进程直接打开数据库文件。 [PostgreSQL 18 SASL 认证](https://www.postgresql.org/docs/18/sasl-authentication.html) · [PostgreSQL 18 消息格式](https://www.postgresql.org/docs/18/protocol-message-formats.html) · [DuckDB PostgreSQL 扩展](https://duckdb.org/docs/current/core_extensions/postgres.html) · [SQLite 进程模型](https://www.sqlite.org/serverless.html)

本项目接受 libpq 留空的认证用户名，并按协议长度发送挑战和签名。认证仍基于启动账户的验证器，客户端显式填写非空用户名时还会核对它是否与启动账户一致。实际对照覆盖原版 `psql` 18.6 的本地 TCP 登录、失败密码及分页查询。 [协议验证](test-report.md#scram-libpq-20261124) · [计时](performance-report-2026-10-30.md#scram-libpq-cost-20261124)

<a id="sql-bound-page-comparison-20261124"></a>
## 2026-11-24 · 用 SQL 准备并复用分页查询

PostgreSQL `PREPARE` 分析查询并保留参数声明。`EXECUTE` 先计算参数，再根据缓存设置和使用情况选择具体计划或通用计划。规划器可用已知的行数和偏移估计读取量。SQLite 的客户端可以调用 `sqlite3_bind_int64` 给已经准备的语句绑定整数。DuckDB 允许用 SQL 准备语句，并通过 `EXECUTE` 传入位置参数。 [PostgreSQL 18 PREPARE](https://www.postgresql.org/docs/18/sql-prepare.html) · [PostgreSQL 18.6 EXECUTE](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/commands/prepare.c#L149-L182) · [SQLite 参数绑定](https://www.sqlite.org/c3ref/bind_blob.html) · [DuckDB 预编译语句](https://duckdb.org/docs/current/sql/query_syntax/prepared_statements)

本项目把 SQL `EXECUTE` 的参数求值结果直接交给普通 `SELECT` 的页大小、偏移和 `oid` 范围读取。`EXPLAIN EXECUTE` 可以查看这次运行的读取方式。已有的事务可见性和索引适用条件同样生效。该执行方式每次使用当次参数形成计划，通用计划缓存和任意分页表达式仍有待实现。 [功能验证](test-report.md#sql-bound-page-20261124) · [性能对照](performance-report-2026-10-30.md#sql-bound-page-cost-20261124)

<a id="bound-row-count-comparison-20261124"></a>
## 2026-11-24 · 应用传入分页行数

PostgreSQL 将 `LIMIT` 和 `OFFSET` 的表达式转换为 `bigint`，执行时先取偏移再取行数。绑定的空行数表示不限制，空偏移按 0 处理。`FETCH … WITH TIES` 中直接写 `NULL` 会报错，参数传 `NULL` 可以返回余下全部记录。SQLite 同样允许行数表达式，但其 `LIMIT NULL` 会报错，负上限表示不限制。DuckDB 提供预编译语句的位置参数以及 `LIMIT` 和 `OFFSET`。 [PostgreSQL 18.6 类型转换](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/parser/parse_clause.c#L1743-L1785) · [PostgreSQL 18.6 执行](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/executor/nodeLimit.c#L328-L413) · [SQLite 行数规则](https://www.sqlite.org/lang_select.html#the_limit_clause) · [DuckDB 预编译语句](https://duckdb.org/docs/current/sql/query_syntax/prepared_statements) · [DuckDB 查询末尾子句](https://duckdb.org/docs/current/sql/statements/select)

本项目在普通外层 `SELECT` 和其 `EXPLAIN` 中确认直接分页参数的类型和位置，再将每次绑定的小页数交给原有查询计划。编号过滤或投影中再次使用同一参数时保留原来的类型。执行检查覆盖负值、偏移与行数同时为负时的报错顺序，以及并列结果。任意行数表达式、嵌套子查询中的分页参数及更一般的重复参数类型推断仍有差距。 [验证范围](test-report.md#bound-row-count-20261124) · [性能测试](performance-report-2026-10-30.md#bound-row-count-cost-20261124)

<a id="oid-page-comparison-20261124"></a>
## 2026-11-24 · 按对象编号排序并取前几条

PostgreSQL 可直接沿 B 树正读或倒读，配合 `LIMIT` 时可在读够行数后停止。SQLite 也可以沿索引顺序读出数据，省去排序。DuckDB 的 TopN 优化在扫描输入时维护所需的最前几行，减少排序开销。 [PostgreSQL 18 索引排序](https://www.postgresql.org/docs/18/indexes-ordering.html) · [SQLite 查询规划](https://www.sqlite.org/queryplanner.html#sorting_by_index) · [DuckDB 查询优化](https://duckdb.org/2024/11/14/optimizers)

本项目的普通表在单个 `oid` 列上有完整 B 树时，沿编号顺序取够 `OFFSET + LIMIT` 行即可停止。`WITH TIES` 会继续读取相同编号，直到读到下一种编号或查完范围。读出的记录仍会检查事务可见性和实际编号。当前索引省略空值，因此需要查空值组成的前缀或并列组时会扫描表。交叉列筛选、多列排序、行级安全策略和无法使用索引检查事务可见性的情况也保留表扫描。 [结果及执行计划验证](test-report.md#oid-page-20261124) · [性能对照](performance-report-2026-10-30.md#oid-page-cost-20261124)

<a id="oid-range-comparison-20261124"></a>
## 2026-11-24 · 用索引查一段对象编号

PostgreSQL 18.6 的 B 树通过 `oid_ops` 支持等值和四种大小比较，按无符号 32 位编号排序。SQLite 为 `BETWEEN` 生成两个可用于索引的边界。DuckDB 根据每个数据块的最小值和最大值跳过不可能匹配的块。 [PostgreSQL 操作符类](https://github.com/postgres/postgres/blob/REL_18_6/src/include/catalog/pg_amop.dat#L159-L169) · [PostgreSQL 的编号比较](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/utils/adt/oid.c#L299-L332) · [SQLite 范围优化](https://sqlite.org/optoverview.html#the_between_optimization) · [DuckDB 数据块过滤](https://duckdb.org/docs/1.4/guides/performance/indexing#zonemaps)

本项目合并同一普通表列上的范围边界，在完整的单列 B 树中找出候选位置。实际读取仍核对可见性和表中存储的值。候选位置分布在过多表页时保留表扫描。混合条件和宽范围仍有进一步优化空间。 [功能验证](test-report.md#oid-range-20261124) · [性能对照](performance-report-2026-10-30.md#oid-range-cost-20261124)

<a id="oid-column-comparison-20261124"></a>
## 2026-11-24 · 在普通表保存对象编号

PostgreSQL 的 `oid` 是 4 字节无符号对象编号。文本输入支持十进制、十六进制和八进制，也接受可用 32 位有符号整数表示的负值作为原始位模式。DuckDB 的 `UINTEGER` 同样用 4 字节保存完整的无符号范围。SQLite 用整数存储类，按值选择磁盘上的编码宽度。 [PostgreSQL 对象编号](https://www.postgresql.org/docs/18/datatype-oid.html) · [PostgreSQL 18.6 文本输入](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/utils/adt/numutils.c#L852) · [DuckDB 整数类型](https://duckdb.org/docs/lts/sql/data_types/numeric) · [SQLite 存储类型](https://www.sqlite.org/datatype3.html)

本项目复用已有的对象编号读写逻辑，普通表可保存整个无符号范围，可按数值排序、创建主键或单列索引。`oid[]` 和其他对象引用类型的完整目录解析仍待实现。范围索引见上方的后续更新。 [功能验证](test-report.md#oid-column-20261124) · [性能对照](performance-report-2026-10-30.md#oid-column-cost-20261124)

<a id="integer-cast-join-limit-comparison-20261123"></a>
## 2026-11-23 · 连接得到足够结果后停止读行

PostgreSQL 18.6 的执行器按 `LIMIT` 向子计划取行，规划时也会考虑返回首批行前的开销。SQLite 的子查询可以通过协程逐行交给外层，也可以在需反复读取时暂存结果。DuckDB 的流式限制算子按批处理，取够所需行后就结束。 [PostgreSQL 执行器](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/executor/nodeLimit.c) · [PostgreSQL 计划示例](https://www.postgresql.org/docs/18/using-explain.html) · [SQLite 子查询协程](https://www.sqlite.org/optoverview.html#subquery_co_routines) · [DuckDB 流式限制算子](https://github.com/duckdb/duckdb/blob/v1.4.4/src/execution/operator/helper/physical_streaming_limit.cpp)

PostgreSQL 把 `smallint` 和 `integer` 转成 `oid` 时按 32 位无符号编号解释，`bigint` 则必须位于 0 到 4,294,967,295 之间。本项目的受测整数转换采用同样的结果和错误码。 [PostgreSQL 转换表](https://github.com/postgres/postgres/blob/REL_18_6/src/include/catalog/pg_cast.dat) · [PostgreSQL bigint 转换](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/utils/adt/int8.c#L1311)

本项目让已绑定的整数等值连接直接使用两侧的查询结果。子查询可直接转换作为连接键的整数列。子查询只在外层需要时读行，连接仍可重用已读的右侧行，排序和筛选继续由 SQL 计划处理。完整的连接顺序和启动代价选择仍待实现。 [功能验证](test-report.md#integer-cast-join-limit-20261123) · [性能对照](performance-report-2026-10-30.md#integer-cast-join-limit-cost-20261123)

<a id="oid-join-comparison-20261123"></a>
## 2026-11-23 · 用表编号连接目录

PostgreSQL 18.6 给 `pg_inherits` 创建了以子表编号和父表序号为键的 B 树，也给父表编号单独建索引。是否从索引查找由查询计划选择。SQLite 在预计有大量重复查找时可创建语句级 B 树。DuckDB 可以先按连接键建立哈希表，再用另一侧的键查找候选行。 [PostgreSQL 18.6 目录索引](https://github.com/postgres/postgres/blob/REL_18_6/src/include/catalog/pg_inherits.h) · [PostgreSQL 执行计划](https://www.postgresql.org/docs/18/using-explain.html) · [SQLite 临时索引](https://www.sqlite.org/optoverview.html#automatic_query_time_indexes) · [DuckDB 哈希连接](https://duckdb.org/2022/05/27/iejoin)

本项目沿用整数等值连接已有的查找方法。完成对右侧的首次读取后，连续编号可以直接定位行，其他编号可以在内存用量允许时通过已排序的键定位。原来的等值条件继续核对候选。目录查询仍会读取各输入的数据和表结构。 [测试报告](test-report.md#oid-join-20261123) · [性能报告](performance-report-2026-10-30.md#oid-join-cost-20261123)

<a id="pg-inherits-comparison-20261123"></a>
## 2026-11-23 · 查询直接表继承关系

PostgreSQL 的 `pg_inherits` 为每个直接父子关系返回表编号与父表顺序，也覆盖分区索引及分区正在解除的状态。SQLite 的 `sqlite_schema` 记录表、索引、视图和触发器，DuckDB 提供查询表和约束等信息的目录函数。 [PostgreSQL pg_inherits](https://www.postgresql.org/docs/18/catalog-pg-inherits.html) · [SQLite 目录](https://www.sqlite.org/schematab.html) · [DuckDB 目录函数](https://www.duckdb.org/docs/1.5/sql/meta/duckdb_table_functions)

本项目通过同一份继承记录向查询和系统目录提供普通表之间的直接关系。解除继承后保留其余父表的原序号，重新加入时取当前最大序号加一。目录返回 `pg_class` 里实际的表编号。已有分区使用父表内部的存储文件，独立分区表和分区索引仍需接入。 [功能和恢复验证](test-report.md#pg-inherits-20261123) · [性能对照](performance-report-2026-10-30.md#pg-inherits-cost-20261123)

<a id="qualified-inheritance-comparison-20261123"></a>
## 2026-11-23 · 继承关系按完整表名选择父表

PostgreSQL 的 `INHERITS` 会保存父子关系，普通父表查询包含子表数据，未限定的名字由搜索路径解析。SQLite 和 DuckDB 的 `CREATE TABLE AS SELECT` 提供按查询结果创建独立表的方式，DuckDB 还给出了只复制列名和类型的写法。 [PostgreSQL 建表](https://www.postgresql.org/docs/18/sql-createtable.html) · [PostgreSQL 搜索路径](https://www.postgresql.org/docs/18/ddl-schemas.html#DDL-SCHEMAS-PATH) · [SQLite 建表](https://www.sqlite.org/lang_createtable.html) · [DuckDB 建表](https://duckdb.org/docs/lts/sql/statements/create_table)

本项目的建表、加入和移除继承现在可用 schema 限定的父表名。重启后仍按写入时选中的表读取，修改搜索路径可以影响后续建表。受测范围是普通表的命名、绑定和持久化。完整目录接口、约束和权限传播仍有差距。 [测试报告](test-report.md#qualified-inheritance-20261123) · [性能报告](performance-report-2026-10-30.md#qualified-inheritance-cost-20261123)

<a id="timetz-ties-comparison-20261123"></a>
## 2026-11-23 · 按时间分页时从索引读取页尾并列记录

PostgreSQL 的 `WITH TIES` 在正常页尾后继续向下游取行，直到排序键变化。兼容排序的 B 树能按需提供这些行。SQLite 也可以按索引顺序读，DuckDB 的 TopN 则在排序输入中只保留当前领先的一部分。 [PostgreSQL 执行器源码](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/executor/nodeLimit.c) · [SQLite 索引排序](https://www.sqlite.org/queryplanner.html#sorting_by_index) · [DuckDB TopN](https://duckdb.org/2024/11/14/optimizers#optimizers)

本项目可以在普通单列 `TIMETZ` 查询用索引读到 `OFFSET` 之后的页尾，继续核对同键记录，并将第一条不同记录交给现有分页执行器判断。排序键仍按换算后的 UTC 时钟和偏移区分。索引跳过空值，因此空值可能影响边界时会读取完整输入。候选行、索引页和内存都有上限。覆盖索引、多列排序的提前停止仍有差距。 [测试报告](test-report.md#timetz-ties-20261123) · [性能报告](performance-report-2026-10-30.md#timetz-ties-cost-20261123)

<a id="timetz-page-comparison-20261123"></a>
## 2026-11-23 · 按带偏移的时间翻页

PostgreSQL 可以正向或反向读 B 树，在找到 `LIMIT` 所需的行数后停下。SQLite 也可正反向读取索引来满足排序。DuckDB 的 TopN 在输入中保留当前最靠前的 N 行，以减少排序和内存开销。 [PostgreSQL 索引与排序](https://www.postgresql.org/docs/18/indexes-ordering.html) · [SQLite 索引排序](https://www.sqlite.org/queryplanner.html#sorting_by_index) · [DuckDB TopN](https://duckdb.org/2024/11/14/optimizers#optimizers)

本项目在普通单列 `TIMETZ` 的小页查询中，用索引读到 `OFFSET + LIMIT` 所需的行，再从表里核对完整键和可见性。常规排序和行数限制仍处理这批已经缩小的候选。由于现有索引跳过空值，空值可能影响页首或页尾时继续使用完整排序。带并列记录的分页见上方更新。 [功能验证](test-report.md#timetz-page-20261123) · [性能对照](performance-report-2026-10-30.md#timetz-page-cost-20261123)

PostgreSQL 选索引时使用计划器已收集的表索引信息，DuckDB 在已有的逻辑计划中识别可合并的排序和行数限制。本项目的普通小页查询也由执行计划根据已解析的列类型选择索引。移除了针对带偏移时间的额外表结构查询，整数主键排序也随之少做一次查询。 [PostgreSQL 收集索引信息](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/optimizer/util/plancat.c) · [PostgreSQL 选择索引路径](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/optimizer/path/indxpath.c) · [DuckDB TopN 实现](https://github.com/duckdb/duckdb/blob/main/src/optimizer/topn_optimizer.cpp)

<a id="timetz-range-comparison-20261123"></a>
## 2026-11-23 · 用索引查找一段带偏移的时间

PostgreSQL 可以用 B 树查找小于、大于或介于两个端点之间的值。`TIMETZ` 先比较换算后的 UTC 时钟，再比较偏移。SQLite 分析 `BETWEEN` 时为索引生成两个边界。DuckDB 可以用数据块的最小值和最大值跳过范围之外的块。 [PostgreSQL B 树](https://www.postgresql.org/docs/18/indexes-types.html#INDEXES-TYPES-BTREE) · [PostgreSQL 18.6 时间比较实现](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/utils/adt/date.c#L2368) · [SQLite 范围优化](https://www.sqlite.org/optoverview.html#the_between_optimization) · [DuckDB 数据块过滤](https://duckdb.org/docs/1.4/guides/performance/indexing#zonemaps)

本项目可为普通单列索引合并同列的上下界。读取会限制访问的索引页和候选行数量，按实际表数据核对时间值与事务可见性。包含大量候选行或仍在读取旧版本时可以改走表扫描。 [功能验证](test-report.md#timetz-range-20261123) · [性能对照](performance-report-2026-10-30.md#timetz-range-cost-20261123)

<a id="timetz-index-comparison-20261123"></a>
## 2026-11-23 · 用索引查找指定的带偏移时间

PostgreSQL 18.6 给 `TIMETZ` 定义了 B 树比较规则，可用于等值和范围查询。普通索引读取用行位置访问数据页并检查记录可见性。SQLite 的普通索引也根据行号读取数据页。DuckDB 的单列 ART 索引用于符合条件的高选择性等值和 `IN` 查询。 [PostgreSQL 18.6 操作符类](https://github.com/postgres/postgres/blob/REL_18_6/src/include/catalog/pg_opclass.dat#L129) · [PostgreSQL 索引读取](https://www.postgresql.org/docs/18/indexes-index-only-scans.html) · [SQLite 按索引查找](https://www.sqlite.org/queryplanner.html#lookup_by_index) · [DuckDB 索引](https://duckdb.org/docs/1.4/guides/performance/indexing#art-index-scans)

本项目在普通表的单列 `TIMETZ` 等值查找中复用现有 B 树和行可见性检查。查到行位置后核对实际值。只有索引覆盖整列且能服务当前视图时，查询才可以从空的查找结果直接返回。历史快照使用数据页上的旧版本。部分索引的条件推断及仅从索引读取仍有差距。单列范围查询见上方本轮更新。 [功能验证](test-report.md#timetz-index-20261123) · [性能对照](performance-report-2026-10-30.md#timetz-index-cost-20261123)

<a id="timetz-storage-comparison-20261123"></a>
## 2026-11-23 · 保存带 UTC 偏移的一天内时间

PostgreSQL 18.6 分别保存本地微秒和 UTC 偏移，排序先比较换算后的时钟，再按向西偏移的秒数区分同一时刻的值。DuckDB 提供带偏移的 `TIMETZ`，其文档示例以 UTC 显示。SQLite 日期时间函数将输入中的偏移换算到 UTC，可以用文本、实数或整数列保存日期时间。 [PostgreSQL 比较实现](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/utils/adt/date.c#L2368) · [DuckDB 时间类型](https://duckdb.org/docs/1.4/sql/data_types/time) · [SQLite 日期时间存储](https://www.sqlite.org/datatype3.html#date_and_time_datatype)

本项目的 `TIMETZ` 标量列用 12 字节记录本地时钟和偏移。普通表写入时按列精度舍入，同样的比较规则用于筛选、排序和索引键。会话时区推断、命名时区输入与数组存储还有差距。 [功能验证](test-report.md#timetz-storage-20261123) · [性能报告](performance-report-2026-10-30.md#timetz-storage-cost-20261123)

<a id="timetz-precision-comparison-20261123"></a>
## 2026-11-23 · 带 UTC 偏移的时间精度

PostgreSQL 18.6 保存本地时钟和 UTC 偏移，转换到 `TIMETZ(p)` 时只舍入本地时钟。二进制表示为本地微秒数和向西偏移的秒数。DuckDB 也有微秒精度的 `TIMETZ`，其文档示例的显示结果换算为 UTC。SQLite 的日期时间函数使用 UTC，将输入中的偏移用于换算。 [PostgreSQL 源码](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/utils/adt/date.c#L2207) · [DuckDB 时间类型](https://duckdb.org/docs/1.4/sql/data_types/time) · [SQLite 日期时间函数](https://www.sqlite.org/lang_datefunc.html#time_values)

本项目在转换明确写出数值偏移的时间时舍入小数，并支持协议中明确声明的 `TIMETZ` 标量参数。列写入在后续通过同一解析器实现。 [使用说明](MANUAL.md#日期时间类型) · [转换测试](test-report.md#timetz-precision-20261123)

<a id="temp-prepare-subqueries-comparison-20261123"></a>
## 2026-11-23 · 准备语句时检查子查询引用的临时表

PostgreSQL 18.6 在事务中记住临时对象的访问，并拒绝对该事务执行 `PREPARE TRANSACTION`。SQLite 的临时表属于创建它的连接，关闭连接时销毁临时数据库。DuckDB 的临时表也随连接结束而删除。 [PostgreSQL 准备事务说明](https://www.postgresql.org/docs/18/sql-prepare-transaction.html) · [PostgreSQL 源码](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/access/transam/xact.c#L2419) · [SQLite 临时数据库](https://www.sqlite.org/tempfiles.html#temp_databases) · [DuckDB 临时表](https://duckdb.org/docs/1.4/sql/statements/create_table#temporary-tables)

本项目在 SQL `PREPARE` 和协议 `Parse` 中检查子查询、表函数的参数、行数限制及 `WITH` 主体等位置。拒绝准备事务时沿用现有的顶层回滚。完整的两阶段提交资源恢复仍需继续验证。 [协议与恢复测试](test-report.md#temp-prepare-subqueries-20261123)

<a id="extended-query-syntax-comparison-20261123"></a>
## 2026-11-23 · 扩展查询在一条消息内共用语法分析

PostgreSQL 18.6 在收到 `Parse` 消息后完成语法和参数分析，存入客户端命名或未命名的语句。SQLite 的 `sqlite3_prepare_v2` 把 SQL 编译为可执行的语句对象。DuckDB 支持先准备带参数的语句，再提供实际值执行。 [PostgreSQL 18.6 消息处理源码](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/tcop/postgres.c#L1403) · [PostgreSQL 扩展查询流程](https://www.postgresql.org/docs/18/protocol-flow.html#PROTOCOL-FLOW-EXT-QUERY) · [SQLite 语句编译](https://www.sqlite.org/c3ref/prepare.html) · [DuckDB 预编译语句](https://duckdb.org/docs/1.4/sql/query_syntax/prepared_statements)

本项目让同一条协议消息中的语法检查和字段说明共用解析结果。绑定和目录检查继续按各自的阶段运行。128 行 VALUES 的准备耗时从约 13 毫秒降到约 5 毫秒。同轮 PostgreSQL 18.6 约需 0.2 毫秒。 [测试与解析次数](test-report.md#extended-query-syntax-20261123) · [性能对照](performance-report-2026-10-30.md#extended-query-syntax-cost-20261123)

<a id="between-bind-types-comparison-20261123"></a>
## 2026-11-23 · 参数类型由第一项范围比较决定

PostgreSQL 把 `BETWEEN` 按顺序展开成两项比较。第一项比较可确定参数类型，后续位置读取同一个类型。SQLite 的参数在运行时绑定，两个比较可分别应用类型亲和性。DuckDB 的范围比较会把三个输入转换为同一类型。 [PostgreSQL 18.6 范围比较](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/parser/parse_expr.c#L1231) · [PostgreSQL 18.6 参数绑定](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/parser/parse_param.c#L170) · [SQLite 类型亲和性](https://www.sqlite.org/datatype3.html#type_conversions_prior_to_comparison) · [DuckDB 范围比较](https://duckdb.org/docs/1.4/sql/expressions/comparison_operators#between-and-is-not-null)

本项目在已支持的单值整数和位串范围查询中，先从第一项比较确定参数的输入类型，再按实际 SQL 编号报告类型。完整的参数推断和改写规则仍有差距。 [协议对照](test-report.md#between-bind-types-20261123) · [准备与执行用时](performance-report-2026-10-30.md#between-bind-types-cost-20261123)

<a id="primary-key-projection-comparison-20261123"></a>
## 2026-11-23 · 按主键翻页时跳过未用的长文本

PostgreSQL 通常在需要某个值时才读取另存的 TOAST 数据。SQLite 能从包含所需列的覆盖索引直接返回结果。DuckDB 读取 Parquet 时可以只读取查询需要的列。本项目会在有序单列整数主键读取和部分小范围读取中跳过未使用的外部值，继续从表页检查行及事务可见性。覆盖索引和可见性映射仍需验证和实现。 [PostgreSQL TOAST](https://www.postgresql.org/docs/18/storage-toast.html) · [PostgreSQL 18.6 读取源码](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/access/common/detoast.c) · [SQLite 覆盖索引](https://www.sqlite.org/queryplanner.html#covidx) · [DuckDB 列读取](https://duckdb.org/docs/1.4/data/parquet/overview#partial-reading) · [性能对照](performance-report-2026-10-30.md#primary-key-projection-cost-20261123)

<a id="ordered-heap-pages-comparison-20261123"></a>
## 2026-11-23 · 有序主键分页可以按表页合并读取

PostgreSQL 的位图扫描会按表页访问候选，查询要求索引顺序时还要排序。仅索引扫描可在表页的可见性标记满足条件时省去读表。SQLite 的覆盖索引可直接按键顺序取所需列，DuckDB 的列式执行可以按块读取，并跳过无需查看的数据。本项目仍在同一事务快照下核对各条记录，可以先把本批候选按表页分组，读取后再还原主键顺序。仅索引读取、覆盖列以及可见性映射的维护仍有差距。 [PostgreSQL 位图扫描](https://www.postgresql.org/docs/18/indexes-bitmap-scans.html) · [PostgreSQL 仅索引扫描](https://www.postgresql.org/docs/18/indexes-index-only-scans.html) · [SQLite 覆盖索引](https://www.sqlite.org/queryplanner.html#covidx) · [DuckDB 索引与数据块](https://www.duckdb.org/docs/1.5/guides/performance/indexing) · [取页对照](performance-report-2026-10-30.md#ordered-heap-pages-cost-20261123)

<a id="integer-primary-or-comparison-20261123"></a>
## 2026-11-23 · `OR` 连接的整数范围可以合并读取

PostgreSQL 18.6 查找能分别用索引的 `OR` 分支，可将它们的行位置合并成位图，再按表页访问。SQLite 尝试把同列等值条件改写为 `IN`，其他适用分支可以分别执行索引查找。DuckDB 可把同列常量比较交给扫描器，连续整数等值条件可以合成一段范围，其他条件可以用于跳过数据块。 [PostgreSQL 路径选择源码](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/optimizer/path/indxpath.c) · [PostgreSQL 位图扫描](https://www.postgresql.org/docs/18/indexes-bitmap-scans.html) · [SQLite 查询优化](https://www.sqlite.org/optoverview.html#or_optimizations) · [DuckDB 筛选合并源码](https://github.com/duckdb/duckdb/blob/main/src/optimizer/filter_combiner.cpp)

本项目对同一整数主键的 `OR` 合并重叠和相邻的范围，共用一次快照读取。候选很多或位置分散时，可以在读表时按这些范围直接筛选。跨列或带小数的两类主键排序查询继续走表达式筛选，并按整数顺序排序。通用多索引位图和依赖统计信息的选择仍待覆盖。 [对照测试](test-report.md#integer-primary-or-20261123) · [性能对照](performance-report-2026-10-30.md#integer-primary-or-cost-20261123)

<a id="explicit-between-comparison-20261123"></a>
## 2026-11-23 · 显式指定 `BETWEEN` 是否考虑端点顺序

PostgreSQL 18.6 将 `SYMMETRIC` 展开为两组比较，分别用原顺序和反向顺序进行判断。对空值使用 SQL 的三值逻辑，执行时可能重复求值。`ASYMMETRIC` 与普通 `BETWEEN` 含义相同。SQLite 文档中的普通 `BETWEEN` 只对被比较的值求值一次。DuckDB 的优化器可以把同一列的常量上下界合并为范围。 [PostgreSQL 比较谓词](https://www.postgresql.org/docs/18/functions-comparison.html) · [PostgreSQL 18.6 转换源码](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/parser/parse_expr.c) · [SQLite 范围比较](https://www.sqlite.org/lang_expr.html#the_between_operator) · [DuckDB 筛选合并源码](https://github.com/duckdb/duckdb/blob/main/src/optimizer/filter_combiner.cpp)

本项目的两种显式范围模式复用现有比较和索引读取。可确认的非空整数端点在规划时确定顺序，动态端点按实际比较求值。已验证普通筛选、分页、现有整数范围分区、约束和重启后的视图。更广泛的比较类型和通用索引合并仍待覆盖。 [对照验证](test-report.md#explicit-between-20261123) · [查询用时](performance-report-2026-10-30.md#explicit-between-cost-20261123)

<a id="disjoint-integer-primary-comparison-20261123"></a>
## 2026-11-23 · 用主键索引查找不相连的几段编号

PostgreSQL 可以把不同索引扫描得到的行位置合并成位图。位图按表页顺序访问，查询要求索引键排序时还要排序。SQLite 可对分别满足索引条件的 `OR` 分支进行查找，再按行位置合并，并通过估算选择路径。DuckDB 用最小值和最大值跳过无关数据块，单列 ART 索引面向高选择性的等值及 `IN` 查询。 [PostgreSQL 位图扫描](https://www.postgresql.org/docs/18/indexes-bitmap-scans.html) · [SQLite 查询优化](https://www.sqlite.org/optoverview.html#or_optimizations) · [DuckDB 索引](https://www.duckdb.org/docs/1.5/guides/performance/indexing)

本项目从常量整数 `NOT BETWEEN` 及附加边界算出单列主键仍可取到的几段编号。读全部匹配项时，共用候选数量和表页覆盖限制。只按主键取一页时，沿指定方向读够就停。通用 `OR` 的索引合并、多索引位图和基于统计信息的代价估计仍有差距。 [读行验证](test-report.md#disjoint-integer-primary-20261123) · [性能对照](performance-report-2026-10-30.md#disjoint-integer-primary-cost-20261123)

<a id="integer-not-between-comparison-20261123"></a>
## 2026-11-23 · 读取整数范围以外的数据

PostgreSQL 把普通 `NOT BETWEEN` 转成两个由 `OR` 连接的不等式，并可根据分区边界排除无关分区。SQLite 对每项都能用索引的部分 `OR` 条件，可以分别读取再合并。DuckDB 在列存表上用数据块统计信息判断哪些块可跳过。 [PostgreSQL 比较语法源码](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/parser/parse_expr.c) · [PostgreSQL 分区文档](https://www.postgresql.org/docs/18/ddl-partitioning.html#DDL-PARTITION-PRUNING) · [SQLite 查询优化](https://www.sqlite.org/optoverview.html) · [DuckDB 块统计跳过](https://github.com/duckdb/duckdb/blob/main/src/storage/table/row_group.cpp)

这一版复用原有的整数分区判断。普通表上，若其他条件和主键的取值范围把结果缩成一个连续区间，就可直接定位主键。剩下两段时，这一版仍读取整表并直接比较整数。 [验证](test-report.md#integer-not-between-20261123) · [性能](performance-report-2026-10-30.md#integer-not-between-cost-20261123) · [后续的多段读取](#disjoint-integer-primary-comparison-20261123)

<a id="integer-between-range-comparison-20261123"></a>
## 2026-11-23 · 将 `BETWEEN` 交给范围读取

PostgreSQL 18 的语法分析会把普通 `BETWEEN` 转换成包含两端的两个比较。SQLite 为索引选择增加等价的上界和下界，在两个条件都用到索引时可省去运行时的原条件。DuckDB 的筛选合并器会把常量端点交给比较条件合并。 [PostgreSQL 源码](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/parser/parse_expr.c) · [SQLite 查询优化](https://www.sqlite.org/optoverview.html#the_between_optimization) · [DuckDB 源码](https://github.com/duckdb/duckdb/blob/main/src/optimizer/filter_combiner.cpp)

本项目在普通表的有符号整数读路径中提取可确认的上下界，同时保留原 SQL 表达式供其他路径使用。适用主键索引时，`BETWEEN` 与两个比较可以读取同样的候选行。对任意可比较类型的范围选路、分区裁剪和更通用的代价判断仍有差距。 [验证与限制](test-report.md#integer-between-range-20261123) · [性能对比](performance-report-2026-10-30.md#integer-between-range-cost-20261123)

这一版用反向端点对照了显式 `SYMMETRIC` 和 `ASYMMETRIC` 及各自的否定写法。PostgreSQL 18.6 的四条查询均返回布尔值，这一版均返回 `42703`。普通的 `NOT BETWEEN` 在同一组反向及空值端点用例中与 PostgreSQL 一致。 [后续的显式范围语法](#explicit-between-comparison-20261123)

<a id="integer-primary-page-reuse-comparison-20261123"></a>
## 2026-11-23 · 同页的候选记录共用一次表页读取

PostgreSQL 的位图堆扫描让索引标出记录的位置，再按物理顺序读取表页。同一页中还有候选时，继续在页内取下一条。SQLite 的 B 树游标也利用同一页内移动的低成本，表和索引分开的查询仍可能需要按行号查表。DuckDB 在列存表里按一组行检查可见性和筛选条件，再读取这一组需要的列。 [PostgreSQL 执行计划](https://www.postgresql.org/docs/18/using-explain.html) · [PostgreSQL 位图堆扫描源码](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/executor/nodeBitmapHeapscan.c) · [SQLite 多行查询](https://www.sqlite.org/queryplanner.html#multiple_result_rows) · [DuckDB 表扫描源码](https://github.com/duckdb/duckdb/blob/main/src/storage/table/row_group.cpp)

本项目为同一页上的相邻候选复用一份表页副本，每次最多保留一页。有序读保持主键顺序，无排序的小范围读保持表内顺序。按主键查出的记录分散时，仍可能逐条取页。通用位图扫描的批量读页和基于代价的选择仍需覆盖更多索引和查询。 [测试范围](test-report.md#integer-primary-page-reuse-20261123) · [计时对照](performance-report-2026-10-30.md#integer-primary-page-reuse-cost-20261123)

<a id="complete-integer-range-comparison-20261123"></a>
## 2026-11-23 · 先用主键索引定位范围，再读取记录

PostgreSQL 可为 B-tree 范围比较选择索引扫描或位图堆扫描，命中范围扩大时也可能选择整表扫描。SQLite 根据条件估计可排除多少记录，决定使用哪一个索引。DuckDB 用分组的最小值和最大值跳过区间外的数据，单列 ART 索引另有选择性阈值。本项目先读取符合范围的有序整数键，只有能完整取得所有候选且这些记录集中在少量表页时才从该索引读取记录。 [PostgreSQL 索引类型](https://www.postgresql.org/docs/18/indexes-types.html#INDEXES-TYPES-BTREE) · [PostgreSQL 执行计划](https://www.postgresql.org/docs/18/using-explain.html) · [SQLite 范围优化](https://www.sqlite.org/optoverview.html#range_queries) · [DuckDB 索引](https://www.duckdb.org/docs/1.5/guides/performance/indexing)

<a id="stored-integer-identity-comparison-20261123"></a>
## 2026-11-23 · 化简不改变整数值的运算

DuckDB 的算术化简规则能去掉整数加零、减零和乘一等运算，并保留原返回类型。在 2,048 行、单整数主键的本地对照中，PostgreSQL 18.6 对 `id<=128` 选用主键索引，对 `id+0<=128` 选用顺序扫描。SQLite 3.51.1 的计划也从主键范围访问切换到全表扫描。两个数据库都支持为表达式建立索引。本项目这一轮仍扫描普通表的可见行，把符合条件的整数表达式在扫描中直接按原值比较。 [DuckDB 算术化简](https://github.com/duckdb/duckdb/blob/main/src/optimizer/rule/arithmetic_simplification.cpp) · [PostgreSQL 表达式索引](https://www.postgresql.org/docs/18/indexes-expressional.html) · [SQLite 表达式索引](https://www.sqlite.org/expridx.html)

<a id="stored-where-reuse-comparison-20261123"></a>
## 2026-11-23 · 重用扫描已经完成的条件检查

PostgreSQL 为索引扫描保留尚未满足的条件，索引给出的近似匹配仍会用实际记录复查。SQLite 在生成字节码时可以跳过索引已能保证的条件，并考虑外联接和传递条件的限制。DuckDB 区分完全交给扫描的条件和只下推了一部分的条件。本项目在扫描确认一行满足完整的整数和空值条件后，把检查结果交给同一条语句的上层筛选。缓存行和联接输出会按原条件判断。 [PostgreSQL 索引计划](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/optimizer/plan/createplan.c) · [PostgreSQL 索引复查](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/executor/nodeIndexscan.c) · [SQLite 条件字节码](https://github.com/sqlite/sqlite/blob/master/src/wherecode.c) · [DuckDB 下推实现](https://github.com/duckdb/duckdb/blob/main/src/optimizer/pushdown/pushdown_get.cpp)

<a id="stored-filter-prefix-comparison-20261123"></a>
## 2026-11-23 · 在构造结果行之前筛选

PostgreSQL 18.6 的扫描执行器先取出一行，检查查询条件，通过后才计算结果列。SQLite 为 `UNION`、`INTERSECT` 和 `EXCEPT` 的每个分支分别生成访问计划，分支可以使用索引只访问满足范围的记录。DuckDB 会将适用的条件下推到表扫描，尽早缩小中间结果。项目这次让已支持的整数和空值检查持续作用于当前扫描，减少交给上层查询的行。测试中的表扫描仍读取可见行。 [PostgreSQL 扫描执行器](https://github.com/postgres/postgres/blob/REL_18_6/src/include/executor/execScan.h) · [SQLite 复合查询计划](https://www.sqlite.org/eqp.html#compound_queries) · [DuckDB 查询优化](https://duckdb.org/2024/11/14/optimizers#filter-pull-up--filter-pushdown) · [本项目性能报告](performance-report-2026-10-30.md#stored-filter-prefix-cost-20261123)

<a id="ordinary-set-comparison-20261123"></a>
## 2026-11-23 · 普通集合运算逐对确定类型

PostgreSQL 按语法树从内向外应用共同类型规则。两个 `NULL` 先合并时，这一对得到文本类型，与外层整数合并会报类型错误。DuckDB 在规划集合运算时逐个给子计划加必要的类型转换。SQLite 复合查询的重复行比较保留值原有的存储类型。本项目把普通 `SELECT` 的逐对类型结果交给同一棵执行树，包括上层用于报告列类型的子查询和只读 `WITH`。[PostgreSQL 共同类型规则](https://www.postgresql.org/docs/18/typeconv-union-case.html) · [DuckDB 转换规划](https://github.com/duckdb/duckdb/blob/main/src/planner/binder/query_node/plan_setop.cpp) · [SQLite 复合查询](https://www.sqlite.org/lang_select.html#compound_select_statements)

<a id="set-input-types-comparison-20261123"></a>
## 2026-11-23 · 集合运算在比较之前转换输入

PostgreSQL 按输出列选择共同类型，并把无类型的常量转换到该类型，再执行合并、求交和求差。DuckDB 先根据各个子查询确定输出类型，再在规划阶段为输入加入相应的转换。SQLite 的复合查询按输入值比较重复行，比较时保留值原有的存储类型。本项目让适用的集合运算读取已经转换的行，然后按类型比较这些值。[PostgreSQL 18.6 分析器](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/parser/analyze.c) · [DuckDB 类型推断](https://github.com/duckdb/duckdb/blob/main/src/planner/binder/query_node/bind_setop_node.cpp) · [DuckDB 转换规划](https://github.com/duckdb/duckdb/blob/main/src/planner/binder/query_node/plan_setop.cpp) · [SQLite 复合查询](https://www.sqlite.org/lang_select.html#compound_select_statements)

<a id="array-set-comparison-20261123"></a>
## 2026-11-23 · 把数组展开的结果与其他查询合并

PostgreSQL 逐层分析集合运算的左右查询，并在执行前为相应的列选择共同类型。DuckDB 的绑定器先分析子查询，再为集合运算确定输出列的类型。SQLite 的复合查询按值比较重复行，比较时保留值原有的存储类型。项目沿用 PostgreSQL 的共同类型规则，并让适用的 `UNION ALL` 由同一个查询计划逐行读取两边的数据。[PostgreSQL 共同类型规则](https://www.postgresql.org/docs/18/typeconv-union-case.html) · [DuckDB 集合运算绑定器](https://github.com/duckdb/duckdb/blob/main/src/planner/binder/query_node/bind_setop_node.cpp) · [SQLite 复合查询](https://www.sqlite.org/lang_select.html#compound_select_statements)

<a id="query-syntax-reuse-comparison-20261123"></a>
## 2026-11-23 · 重用一次查询中的语法信息

PostgreSQL 的普通查询先生成原始语法树，再逐条执行名称和类型分析。DuckDB 客户端上下文从语句迭代器取得已解析的语句，再交给规划器。SQLite 在准备语句时把 SQL 编译成供执行器使用的字节码。本项目在当前调用的结果说明检查中共用一份未绑定的语法树，各检查仍使用各自的目录和类型分析规则。[PostgreSQL 普通查询入口](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/tcop/postgres.c) · [DuckDB 客户端查询入口](https://github.com/duckdb/duckdb/blob/main/src/main/client_context.cpp) · [SQLite 准备语句](https://sqlite.org/c3ref/prepare.html)

<a id="array-query-startup-comparison-20261123"></a>
## 2026-11-23 · 减少 SQL 解析中的重复分词

PostgreSQL 的原始解析入口把词法扫描器交给语法分析器，之后再解析列和类型。DuckDB 的解析器先分词，再用标记游标遍历各条语句并保留原文位置。SQLite 在准备语句时将 SQL 编译成执行所用的字节码。本项目在一次语法解析内复用已有的词法标记，并让数组里的独立数字直接形成常量表达式。[PostgreSQL 原始解析](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/parser/parser.c) · [DuckDB 解析](https://github.com/duckdb/duckdb/blob/main/src/parser/parser.cpp) · [SQLite 准备语句](https://sqlite.org/c3ref/prepare.html)

<a id="integer-array-cast-comparison-20261123"></a>
## 2026-11-23 · 数组展开前如何处理元素类型

PostgreSQL 在构造数组时使用已确定的元素类型，逐项展开时保存数组遍历状态。DuckDB 展开列表时按位置读取已求值的子向量。SQLite 的虚拟表先在 `xFilter` 接收输入，再通过游标逐行读取。本项目复用三种内置整数类型的固定定义，避免为每个元素复制数据库目录。元素转换、求值顺序和用户命名类型的查询沿用原规则。[PostgreSQL 数组构造](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/executor/execExprInterp.c) · [PostgreSQL 数组展开](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/utils/adt/arrayfuncs.c) · [DuckDB 展开实现](https://github.com/duckdb/duckdb/blob/main/src/execution/operator/projection/physical_unnest.cpp) · [SQLite 游标接口](https://sqlite.org/vtab.html#the_xfilter_method)

<a id="unnest-from-comparison-20261123"></a>
## 2026-11-23 · 从数组读取数据行

PostgreSQL 在分析 `FROM` 时，把符合条件的多参数 `unnest` 拆成多个内置单参数调用，再按位置合并输出。DuckDB 支持在同一 `SELECT` 中并排展开多个列表，短列表补空值。SQLite 的 `json_each` 可以逐行读取 JSON 数组的直接元素。本项目把 `FROM unnest` 接到已有的函数来源执行逻辑，沿用类型、空值和行号处理。[PostgreSQL 解析实现](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/parser/parse_clause.c) · [PostgreSQL 数组函数](https://www.postgresql.org/docs/18/functions-array.html) · [DuckDB 列表展开](https://www.duckdb.org/docs/1.5/sql/query_syntax/unnest) · [SQLite `json_each`](https://sqlite.org/json1.html#jeach)

<a id="function-projection-comparison-20261123"></a>
## 2026-11-23 · 传递已经生成的函数列

PostgreSQL 在单函数且结果类型一致时直接把数据读入扫描槽。DuckDB 对直接列引用复用输入向量，只为计算列另行准备输出缓冲。SQLite 的虚拟表通过当前行游标按列返回值。本项目让查询执行器按已绑定的列位置直接提供函数值，并复用同一次执行中已经确定的类型名称。[PostgreSQL 函数扫描](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/executor/nodeFunctionscan.c) · [DuckDB 投影执行](https://github.com/duckdb/duckdb/blob/main/src/execution/operator/projection/physical_projection.cpp) · [SQLite 取列接口](https://sqlite.org/vtab.html#the_xcolumn_method) · [性能测试](performance-report-2026-10-30.md#function-projection-cost-20261123)

<a id="rows-from-comparison-20261123"></a>
## 2026-11-23 · 并排读取多个函数

PostgreSQL 的 `ROWS FROM` 让多个函数按各自的结果顺序并排列出，较短的结果用 `NULL` 补齐。首次取行时，函数扫描会保存各函数的完整结果。DuckDB 在同一 `SELECT` 中展开多个列表时，也会为短列表补空值。SQLite 把 `generate_series` 之类的函数接到虚拟表接口，由虚拟表游标提供行。本项目使用已有的逐行函数执行器组合结果。[PostgreSQL 表函数](https://www.postgresql.org/docs/18/queries-table-expressions.html#QUERIES-TABLEFUNCTIONS) · [PostgreSQL 扫描源码](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/executor/nodeFunctionscan.c) · [DuckDB 展开列表](https://duckdb.org/docs/lts/sql/query_syntax/unnest) · [SQLite 虚拟表](https://www.sqlite.org/vtab.html)

<a id="series-function-comparison-20261123"></a>
## 2026-11-23 · 从函数读取等差序列

PostgreSQL 的 `generate_series` 支持整数、小数和时间，`WITH ORDINALITY` 会接在结果后面添加从 1 开始的 `bigint` 行号。其普通函数扫描第一次取行时把函数结果存入临时行集。SQLite 的实现用虚拟表逐行生成整数，可在适用时把范围与条数限制交给函数。DuckDB 按批生成结果，包含终点的 `generate_series` 与排除终点的 `range` 各有一套入口。[PostgreSQL 函数](https://www.postgresql.org/docs/18/functions-srf.html) · [PostgreSQL 函数扫描](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/executor/nodeFunctionscan.c) · [SQLite 实现](https://github.com/sqlite/sqlite/blob/master/ext/misc/series.c) · [DuckDB 实现](https://github.com/duckdb/duckdb/blob/main/src/function/table/range.cpp)

本项目在受支持的查询中按需生成序列，`WITH ORDINALITY` 会在筛选和排序前为函数输出编号。参数求值和列说明分别由实际执行与查询绑定完成。函数参数引用同级其他表列的用法仍待补齐。[测试](test-report.md#series-source-20261123) · [性能](performance-report-2026-10-30.md#series-source-cost-20261123)

## 2026-11-23 · 写入 CTE 需要声明可读取的输出

PostgreSQL 和 DuckDB 允许在 `WITH` 里写入数据。后续查询读取的是写入命令的 `RETURNING` 输出。PostgreSQL 仍会执行语句中未被引用的写入。SQLite 将 `RETURNING` 的输出交给客户端，当前语法无法把它接到后续查询。本项目用 PostgreSQL 18.6 核对普通语句中的引用错误、表内容与序列值。[PostgreSQL WITH](https://www.postgresql.org/docs/18/queries-with.html) · [DuckDB WITH](https://duckdb.org/docs/2.0/sql/query_syntax/with) · [SQLite RETURNING](https://sqlite.org/lang_returning.html) · [测试报告](test-report.md#cte-command-visibility-20261123)

## 2026-11-23 · 保留零列查询的结果行

PostgreSQL 允许普通 `SELECT` 省略列清单，并在每条数据行消息中写入零列计数。SQLite 的 `SELECT` 语法要求结果列，DuckDB 的 `FROM` 简写默认选择全部列。此次以 PostgreSQL 的行数、报错和消息顺序为对照。[PostgreSQL SELECT](https://www.postgresql.org/docs/18/sql-select.html) · [PostgreSQL 数据行格式](https://www.postgresql.org/docs/18/protocol-message-formats.html) · [SQLite SELECT](https://sqlite.org/lang_select.html) · [DuckDB FROM](https://duckdb.org/docs/2.0/sql/query_syntax/from)

本项目的普通表、只读 CTE 和派生表中的受支持查询会发送真实空行；无筛选或排序的普通表扫描可以跳过读取大字段。当时尚未支持的普通零列表写入和撤销已在[后续写入与恢复测试](test-report.md#zero-column-writes-20261128)中复核。[测试](test-report.md#zero-width-read-20261123) · [性能](performance-report-2026-10-30.md#zero-width-read-cost-20261123)

## 2026-11-23 · 外层查询按需读取内部结果

PostgreSQL 的普通 `LIMIT` 在达到条数后停止从子节点取行。单次引用且符合条件的只读 CTE 也可与外层合并。SQLite 使用 `MATERIALIZED` 作为查询优化的边界，DuckDB 通常先保留 CTE 并根据使用方式决定是否合并。[PostgreSQL WITH](https://www.postgresql.org/docs/18/queries-with.html) · [PostgreSQL LIMIT 实现](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/executor/nodeLimit.c) · [SQLite WITH](https://sqlite.org/lang_with.html) · [DuckDB WITH](https://duckdb.org/docs/2.0/sql/query_syntax/with)

本项目的受支持只读 CTE 和派生表现在按外层需求提供数据，保持内部列类型及 NULL。复杂 CTE 合并、表达式消除和任意查询形状仍待补齐。[测试](test-report.md#logical-read-demand-20261123) · [性能](performance-report-2026-10-30.md#logical-read-demand-cost-20261123)

## 2026-11-23 · 普通查询出错时返回的结果

PostgreSQL 在结果接收器启动时发送列说明，执行中逐行发送数据，发生错误时结束当前查询。SQLite 和 DuckDB 的 C API 也可以分别取得已准备语句的列信息及执行结果，只有 PostgreSQL 的比较涉及网络消息顺序。[PostgreSQL 消息规则](https://www.postgresql.org/docs/18/protocol-flow.html#PROTOCOL-FLOW-SIMPLE-QUERY) · [PostgreSQL 结果接收器](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/access/common/printtup.c) · [SQLite 列说明](https://www.sqlite.org/c3ref/column_count.html) · [DuckDB 预编译接口](https://duckdb.org/docs/1.5/clients/c/prepared)

本项目的普通 `Query` 消息已能在受支持的只读查询执行失败时，先发送列说明和已经完成的行，再返回错误。列名、类型及 NULL 由实际结果接收器提供。[协议对照](test-report.md#simple-query-runtime-result-20261123) · [性能](performance-report-2026-10-30.md#simple-query-runtime-result-cost-20261123)

## 2026-11-23 · 判断计数条件是否可能成立

PostgreSQL 区分条件必为 `FALSE` 和条件无法为 `TRUE` 两种结论，并将后者用于识别互相矛盾的筛选。DuckDB 合并同一表达式上的常量比较，发现冲突时可生成空结果。SQLite 在选择表和索引访问条件时，会沿等式关系寻找可以使用的常量比较。[PostgreSQL 条件证明](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/optimizer/util/predtest.c) · [DuckDB 条件合并](https://github.com/duckdb/duckdb/blob/v1.5.6/src/optimizer/filter_combiner.cpp) · [SQLite 查询条件](https://github.com/sqlite/sqlite/blob/version-3.54.1/src/where.c)

本项目已在普通单表计数中判断受支持的 `AND` 条件是否可能为真。范围越界和比较冲突的普通请求中位数分别为 4.196 和 4.387 毫秒，同轮 PostgreSQL 为 1.064 和 1.092 毫秒。更一般的条件推导仍需覆盖多列关系、连接和更多表达式。[测试](test-report.md#ordinary-count-constraints-20261123) · [性能](performance-report-2026-10-30.md#ordinary-count-constraints-cost-20261123)

## 2026-11-23 · 单表计数

PostgreSQL 的聚合节点随输入行更新聚合状态，整表 `COUNT(*)` 需要扫描表或包含全部行的索引。SQLite 的 `Count` 指令可遍历 B-tree 页来获得精确行数。DuckDB 用批次行数累计 `COUNT(*)`，按列计数时检查有效值。[PostgreSQL 聚合实现](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/executor/nodeAgg.c) · [PostgreSQL 计数文档](https://www.postgresql.org/docs/18/functions-aggregate.html) · [SQLite 指令](https://www.sqlite.org/opcode.html) · [DuckDB 计数实现](https://github.com/duckdb/duckdb/blob/v1.5.6/src/function/aggregate/distributive/count.cpp)

本项目在普通表行通过快照检查后直接累计受支持的计数，同一个查询里的多个计数共用一次扫描。实测 8,355 行且全部符合筛选条件时，普通请求中位数为 31.299 毫秒，PostgreSQL 为 3.433 毫秒。扫描仍逐行读取并检查数据，列向量聚合、并行聚合、覆盖索引计数和完整的分组聚合能力仍有差距。[测试](test-report.md#ordinary-stored-count-20261123) · [性能对照](performance-report-2026-10-30.md#ordinary-stored-count-cost-20261123)

## 2026-11-23 · 在读取表行时应用已准备的比较条件

PostgreSQL 在执行器初始化时把表达式整理成一组步骤，SQLite 把查询生成字节码后执行。DuckDB 的算子处理固定大小的列向量，并有专门的常量向量表示。[PostgreSQL 执行器](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/executor/README) · [SQLite 字节码](https://www.sqlite.org/opcode.html) · [DuckDB 执行格式](https://duckdb.org/docs/1.5/internals/vector)

本项目把受支持的文字长度、文字和整数比较准备成直接检查，普通表和复合主键分页共用。普通表在取回可见行后筛选，减少送去组装和排序的行。通用表达式求值、列向量处理和任意筛选下推仍有差距。[验证](test-report.md#ordinary-stored-predicate-20261123) · [性能](performance-report-2026-10-30.md#ordinary-stored-predicate-cost-20261123)

## 2026-11-23 · 后续索引批次与数据页复用

PostgreSQL 的 B-tree 扫描可继续访问下一页，其成本模型考虑索引顺序与表中物理顺序的相关性。SQLite 使用游标定位和逐步移动。DuckDB 可使用区段的最小值和最大值排除不相关行组。[PostgreSQL 扫描](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/access/nbtree/nbtsearch.c) · [PostgreSQL 成本计算](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/optimizer/path/costsize.c) · [SQLite 游标](https://www.sqlite.org/opcode.html#btree) · [DuckDB 索引](https://duckdb.org/docs/1.5/guides/performance/indexing)

本项目在固定的复合主键组内从上批末尾续读，核对相同物理键处已读过的条目。连续命中同一个数据页时使用同一份页副本，并按相邻或跳跃读页估计成本。结果仍经事务快照和完整键校验。可以通过区间末尾确认无匹配，超出成本或页数预算时回到表扫描。通用游标、跨组顺序和基于统计信息的成本估计仍有差距。[协议测试](test-report.md#composite-primary-refill-20261123) · [性能对照](performance-report-2026-10-30.md#composite-primary-refill-cost-20261123)

## 2026-11-23 · 边筛选边读取有序的复合主键分页

PostgreSQL 可以在索引扫描中追加筛选，`LIMIT` 取够符合条件的行便结束请求。SQLite 会比较有序索引扫描和其他访问路径的成本。DuckDB 将 `ORDER BY` 与 `LIMIT` 合并成 TopN，减少排序所需的内存和工作量。[PostgreSQL 执行计划](https://www.postgresql.org/docs/18/using-explain.html) · [SQLite 排序规划](https://sqlite.org/optoverview.html#order_by_optimizations) · [DuckDB 优化器](https://duckdb.org/2024/11/14/optimizers)

本项目可以在固定复合主键前导列后，检查受支持的文字长度、空值和简单比较，再按整数末列顺序交出满足条件的一页。查找和筛选的成本超过预算时会改用原查询路径。通用筛选、稀疏筛选的成本估计，以及跨组有序读取仍有差距。[协议测试](test-report.md#composite-primary-filtered-order-20261123) · [性能对照](performance-report-2026-10-30.md#composite-primary-filtered-order-cost-20261123)

## 2026-11-23 · 从区间的一端读取一页复合主键结果

PostgreSQL 的 B-tree 支持正向或反向读取，符合排序的索引可在达到 `LIMIT` 时停止。SQLite 在多列索引中先定位前导等值组，再按后续列读取。DuckDB 1.5 文档中的 ART 扫描面向单列筛选，未用于消除排序。[PostgreSQL 索引排序](https://www.postgresql.org/docs/18/indexes-ordering.html) · [SQLite 查找与排序](https://sqlite.org/queryplanner.html#searching_and_sorting_with_a_multi_column_index) · [DuckDB 索引](https://duckdb.org/docs/1.5/guides/performance/indexing)

本项目使用已有的 `0xC556` 格式，从整数范围的一端读取一页，并在返回前核对表里的主键值、顺序和事务可见性。索引存储前导键的摘要，如果读到的候选未能组成完整的一页，可以回到表扫描。当前按索引排序的范围是一组前导等值键。跨组排序、不同列的混合顺序和任意查询的有序索引选择仍有差距。[协议测试](test-report.md#composite-primary-prefix-20261123) · [性能对照](performance-report-2026-10-30.md#composite-primary-prefix-cost-20261123)

## 2026-11-23 · 用已有顺序读取一页复合主键结果

PostgreSQL 可以正向或反向读 B-tree 来满足对应的 `ORDER BY`，并在取够 `LIMIT` 所需的行后结束。SQLite 可以先在多列索引中定位前导等值组，再按后续列顺序读取。DuckDB 1.5 的 ART 查询路径以选择性筛选为主，文档所述的 ART 查询扫描不会消除排序。[PostgreSQL 索引排序](https://www.postgresql.org/docs/18/indexes-ordering.html) · [SQLite 查找与排序](https://sqlite.org/queryplanner.html#searching_and_sorting_with_a_multi_column_index) · [DuckDB 索引](https://duckdb.org/docs/1.5/guides/performance/indexing)

本项目在已有的 `0xC556` 索引上核对前导列并按整数末列顺序输出。执行后确认实际使用了范围索引才省去排序。支持正向和反向读取。简单分页可以在取得 `OFFSET + LIMIT` 条符合条件的行时停止读取表行。索引页读取仍使用有上限的候选遍历。多个前导组间的全局顺序、任意排序键和更大的候选范围仍有差距。[协议测试](test-report.md#composite-primary-order-20261123) · [性能对照](performance-report-2026-10-30.md#composite-primary-order-cost-20261123)

## 2026-11-23 · 表扫描前准备比较条件

PostgreSQL 18.6 在初始化执行器时把查询条件转换成可执行步骤，扫描时读取当前行和参数。SQLite 在生成字节码时翻译筛选条件。DuckDB 的筛选算子用已经绑定的表达式批量选出符合条件的行。[PostgreSQL 执行器](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/executor/README) · [SQLite 架构](https://www.sqlite.org/arch.html) · [DuckDB 筛选算子](https://github.com/duckdb/duckdb/blob/v1.5.6/src/execution/operator/filter/physical_filter.cpp)

本项目在一次扫描开始前准备可确认类型的文本相等比较和有符号整数比较，包括参数落入普通扫描中后的内置类型常量。执行器使用行的实际 NULL 状态和完整值，整数按 64 位比较。复杂表达式、会忽略大小写等区别的比较规则和有错误的转换继续走原有表达式路径。[协议测试](test-report.md#stored-literal-filter-20261123) · [性能对照](performance-report-2026-10-30.md#stored-literal-filter-cost-20261123)

## 2026-11-23 · 给定前导键的范围查询

PostgreSQL 的多列 B-tree 可用前导列的等值和相邻列的范围限制索引扫描，也可按索引顺序输出。SQLite 用多列索引定位第一个匹配项后顺序查找相邻记录，查询前导列等值时可按后一列的索引顺序返回。DuckDB 1.5 的 ART 查询扫描适用于无表达式的单列索引，区间筛选还可借助数据块的最小值和最大值。[PostgreSQL 多列索引](https://www.postgresql.org/docs/18/indexes-multicolumn.html) · [PostgreSQL 索引排序](https://www.postgresql.org/docs/18/indexes-ordering.html) · [SQLite 查找与排序](https://sqlite.org/queryplanner.html#searching_and_sorting_with_a_multi_column_index) · [DuckDB 索引](https://duckdb.org/docs/1.5/guides/performance/indexing)

本项目在 20 字节键中使用前导列摘要和有序的整数末列。确定前导等值键后可只读取期望区间的索引页，原 SQL 仍核对真实值。这轮计时包含显式排序。[正确性与恢复](test-report.md#composite-primary-range-20261123) · [性能对照](performance-report-2026-10-30.md#composite-primary-range-cost-20261123)

## 2026-11-23 · 共享长前缀的复合主键

PostgreSQL 的多列 B-tree 按列比较完整键，支持使用前导列的等值条件及相邻列的范围条件来缩小扫描。其哈希索引只支持单列等值搜索，表中的值仍要复核。SQLite 的 B-tree 记录按列从左到右比较。DuckDB 1.5 用 ART 实施约束，查询中的 ART 索引扫描适用于无表达式的单列索引。[PostgreSQL 多列索引](https://www.postgresql.org/docs/18/indexes-multicolumn.html) · [PostgreSQL 哈希索引](https://www.postgresql.org/docs/18/hash-index.html) · [SQLite 记录排序](https://sqlite.org/fileformat.html#record_sort_order) · [DuckDB 1.5 索引](https://duckdb.org/docs/1.5/guides/performance/indexing)

这轮测试中的 `0xC555` 格式沿用 4 KiB 的 B+ 树页，并保存完整键的固定宽度摘要以定位等值候选。数据库逐列核对表中的原值。事务锁仍按旧前缀选择，同一前缀的写入仍可能等待。[功能验证](test-report.md#composite-primary-fingerprint-20261123) · [与 PostgreSQL 18.6 的计时](performance-report-2026-10-30.md#composite-primary-fingerprint-cost-20261123)

## 2026-11-23 · 用索引定位要修改或删除的行

PostgreSQL 用语句快照选择目标，默认隔离级别下遇到并发修改会等待，再在已提交的新版本上检查原条件。SQLite 的 `UPDATE` 和 `DELETE` 用通用条件规划器定位行，并按语句特点选择直接写入或先收集行标识。DuckDB 将部分更新改写为删除再插入，带主键或唯一约束的表需要维护 ART 索引。[PostgreSQL 事务隔离](https://www.postgresql.org/docs/18/transaction-iso.html) · [SQLite 更新](https://github.com/sqlite/sqlite/blob/master/src/update.c) · [SQLite 删除](https://github.com/sqlite/sqlite/blob/master/src/delete.c) · [DuckDB 索引](https://duckdb.org/docs/1.5/sql/indexes)

本项目可以用完整复合键定位单表修改或删除的候选。语句快照与当前索引对不上时，沿用表扫描。进入写入前仍使用原有行锁及重查流程，带来源表、范围条件及分区表的复合主键写入路径仍有差距。[并发验证](test-report.md#composite-primary-mutation-20261123) · [性能](performance-report-2026-10-30.md#composite-primary-mutation-cost-20261123)

## 2026-11-23 · 多列条件一起定位记录

PostgreSQL 的多列 B-tree 优先根据前导列的等值条件和相邻范围列缩小扫描。SQLite 的多列索引也能同时处理用 `AND` 连接的多个条件。DuckDB 1.5 用 ART 实施主键和唯一约束，文档中的查询索引扫描适用于单列索引。[PostgreSQL 多列索引](https://www.postgresql.org/docs/18/indexes-multicolumn.html) · [SQLite 查询规划](https://www.sqlite.org/queryplanner.html#multi_column_indices) · [DuckDB 1.5 索引](https://duckdb.org/docs/1.5/guides/performance/indexing)

这轮测试中的 `0xC554` B+ 树保存完整复合键的前 20 字节，多个键可能落在同一前缀下。数据库按原表值核对候选。旧快照、部分键和范围查询使用原有扫描。[测试](test-report.md#composite-primary-lookup-20261123) · [性能](performance-report-2026-10-30.md#composite-primary-lookup-cost-20261123)

## 2026-11-23 · 多列一起构成的主键

PostgreSQL 的多列唯一 B-tree 逐列判等，所有索引列相等时才产生冲突，并结合行版本判断唯一性。SQLite 给索引记录保留每列的类型和值，并按列比较。DuckDB 自动创建 ART 索引来实施复合主键和唯一约束。[PostgreSQL 多列唯一索引](https://www.postgresql.org/docs/18/indexes-unique.html) · [PostgreSQL 唯一性检查](https://www.postgresql.org/docs/18/index-unique-checks.html) · [SQLite 记录格式](https://www.sqlite.org/fileformat.html#record_format) · [DuckDB 约束](https://duckdb.org/docs/current/sql/constraints)

这轮测试中的 `0xC554` 索引先按 20 字节前缀查找候选，再读取完整列值，逐列确认重复。`0xC552` 复合索引和会跨物理键判等的比较规则使用表扫描。同一前缀的并发写入可能等待。[测试报告](test-report.md#composite-primary-keys-20261123) · [性能报告](performance-report-2026-10-30.md#composite-primary-keys-cost-20261123)

## 2026-11-23 · 开头相同的长主键

PostgreSQL 的 B-tree 可保存同键的多个物理行版本，约束检查结合完整键和行可见性。SQLite 在索引记录放不下一页时把其余内容放在溢出页。DuckDB 由 ART 按编码键查找，并用它支持主键约束。[PostgreSQL 唯一性检查](https://www.postgresql.org/docs/18/index-unique-checks.html) · [SQLite 索引格式](https://sqlite.org/fileformat.html#b_tree_pages) · [DuckDB 索引](https://duckdb.org/docs/current/guides/performance/indexing)

本项目在普通单列文本主键索引中保留同前缀的行位置，取出可见候选后比较完整值。长前缀下的候选越多，等值查找需要核对的行也越多。复合主键编码和分区表的跨分区约束仍有差距。[测试](test-report.md#long-text-primary-keys-20261123) · [性能](performance-report-2026-10-30.md#long-text-primary-keys-cost-20261123)

## 2026-11-22 · 按键定位索引记录

PostgreSQL 的 B-tree 能根据扫描条件和页边界结束查找。SQLite 按记录格式比较索引键，较长的键可以跨到溢出页。DuckDB 的 ART 按完整编码键定位叶节点，再返回该键的行位置。[PostgreSQL 扫描](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/access/nbtree/nbtsearch.c#L1713) · [SQLite 索引格式](https://sqlite.org/fileformat.html#b_tree_pages) · [DuckDB ART](https://github.com/duckdb/duckdb/blob/main/src/execution/index/art/art.cpp#L739)

本项目的多行等值查找读取键所在的叶页范围。长度超出 20 字节时，现有索引保存前缀。本项目的二级索引能保留有同一前缀的多个行位置。这一轮试验中，旧主键索引仍会遗漏同一前缀下的其他位置。[历史试验](test-report.md#bounded-btree-equality-20261122) · [性能](performance-report-2026-10-30.md#bounded-btree-equality-cost-20261122)

## 2026-11-22 · 表内文字相等和约束检查

PostgreSQL 对确定性规则下的文本相等比较先检查长度，然后比较字节。`CHAR` 在计算长度时跳过尾部空格。SQLite 的 `BINARY` 和 `RTRIM` 也区分保留或跳过尾部空格的比较。DuckDB 默认使用字节比较，并可另选忽略大小写、重音或规范化的规则。[PostgreSQL 文本](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/utils/adt/varlena.c#L1632) · [PostgreSQL CHAR](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/utils/adt/varchar.c#L701) · [SQLite 排序规则](https://www.sqlite.org/datatype3.html#collating_sequences) · [DuckDB 排序规则](https://duckdb.org/docs/1.5/sql/expressions/collations)

本项目的默认文本相等比较使用同样的字节规则。批量检查唯一键和外键时，适用的列可按完整键查找，从而省去逐行两两比较。同机 512 行无索引文本等值查询在本项目约需 10–12 毫秒，PostgreSQL 18.6 约需 0.26–0.34 毫秒。[测试报告](test-report.md#stored-text-equality-20261122) · [性能报告](performance-report-2026-10-30.md#stored-text-equality-cost-20261122)

## 2026-11-22 · 用文本函数筛选行

PostgreSQL 在初始化表达式时，根据已解析的函数编号准备可重复调用的函数和参数空间。SQLite 在编译表达式时把函数定义写入虚拟机指令。DuckDB 在执行已绑定的函数时按数据块计算参数和结果。[PostgreSQL 表达式执行](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/executor/execExpr.c#L2557) · [SQLite 表达式编译](https://github.com/sqlite/sqlite/blob/master/src/expr.c#L5550) · [DuckDB 函数执行](https://github.com/duckdb/duckdb/blob/main/src/execution/expression_executor/execute_function.cpp)

本项目将受支持的普通文本函数筛选交给已绑定的查询执行器，扫描时直接计算每行的参数。PostgreSQL 的 `substring(... FROM ... FOR ...)` 专用语法指定系统函数。本项目也按此处理，逗号参数形式仍按 `search_path` 解析。[PostgreSQL 语法](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/parser/gram.y#L15019)

同样查找 512 行，新版的截取筛选约需 12–15 毫秒，PostgreSQL 18.6 约需 0.22–0.36 毫秒。普通 `label = ...` 对照在本项目还是 22–24 毫秒。[测试报告](test-report.md#ordinary-text-function-filter-20261122) · [性能报告](performance-report-2026-10-30.md#ordinary-text-function-filter-cost-20261122)

## 2026-11-22 · 文本相等比较

PostgreSQL 18.6 对确定性排序规则下的文本相等和不等比较使用字节比较，大小顺序则使用对应的排序规则。SQLite 区分逐字节比较的 `BINARY`、忽略大小写的 `NOCASE` 和忽略末尾空格的 `RTRIM`。DuckDB 默认逐字节比较，并提供忽略大小写、重音和规范化后比较的选项。[PostgreSQL 文本比较代码](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/utils/adt/varlena.c#L1628) · [SQLite 排序规则](https://www.sqlite.org/datatype3.html#collating_sequences) · [DuckDB 排序规则](https://www.duckdb.org/docs/2.0/sql/expressions/collations)

本项目对现有确定性内置规则的文本相等比较直接核对字节。`CHAR` 先执行原有的尾部空格处理。大小顺序、`NOCASE` 和显式系统区域设置继续调用相应的比较规则。[测试报告](test-report.md#text-equality-deterministic-20261122) · [性能报告](performance-report-2026-10-30.md#text-equality-deterministic-cost-20261122)

## 2026-11-22 · 用 SQL 查询当前设置

PostgreSQL 18.6 的 `pg_settings` 是一个普通视图，数据来自 `pg_show_all_settings()`，因此查询可以使用表达式、筛选、分组和连接。SQLite 把只读 PRAGMA 的结果提供为表函数。DuckDB 的 `duckdb_settings()` 也返回可以用普通 SQL 查询的行。[PostgreSQL 系统视图](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/catalog/system_views.sql) · [SQLite 表函数](https://www.sqlite.org/pragma.html#pragma_functions) · [DuckDB 设置表函数](https://www.duckdb.org/docs/current/sql/meta/duckdb_table_functions#duckdb_settings)

本项目让已有三个设置字段作为普通查询来源，通过绑定查询确定列信息，执行时才读取当前连接的值。已支持数值转换、排序和连接。设置字段和分组功能仍需补齐。[测试](test-report.md#pg-settings-expressions-20261122) · [性能](performance-report-2026-10-30.md#pg-settings-expressions-cost-20261122)

## 2026-11-22 · 改名后继续使用序列

PostgreSQL 用 `regclass` 保存序列的对象编号。改名后，已经保存的编号仍指向同一序列。`nextval` 分出的值在回滚后仍视作已用。SQLite 的 `AUTOINCREMENT` 按表在 `sqlite_sequence` 中记录编号。DuckDB 的改名回归仍期望 `ALTER SCHEMA ... RENAME TO` 返回功能尚未实现。[PostgreSQL 对象编号](https://www.postgresql.org/docs/18/datatype-oid.html) · [PostgreSQL 序列函数](https://www.postgresql.org/docs/18/functions-sequence.html) · [SQLite 编号分配](https://www.sqlite.org/autoinc.html) · [DuckDB 改名测试](https://github.com/duckdb/duckdb/blob/main/test/sql/alter/rename_schema/rename_schema.test)

本项目在同一事务中移动序列文件、更新列所有权和受支持的授权记录。普通视图可保存序列编号，回滚或恢复时序列继续保留已经发出的值。无法确定旧视图引用的序列时，改名会被拒绝。[测试与限制](test-report.md#schema-rename-sequences-20261122) · [性能报告](performance-report-2026-10-30.md#schema-rename-sequences-cost-20261122)

## 2026-11-22 · 整个 schema 改名

PostgreSQL 18.6 检查 schema 所有权和数据库的建 schema 权限，随后更新原目录记录中的名称，保留对象编号。SQLite 使用已附加数据库的名字限定表。DuckDB 的回归测试要求 `ALTER SCHEMA ... RENAME TO` 返回功能尚未实现的错误。[PostgreSQL 改名实现](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/commands/schemacmds.c#L230) · [SQLite 对象名称](https://www.sqlite.org/lang_naming.html) · [DuckDB 回归测试](https://github.com/duckdb/duckdb/blob/main/test/sql/alter/rename_schema/rename_schema.test)

本项目的表和视图文件使用 schema 名称。改名沿用原目录编号，把文件、依赖视图和权限记录在同一事务中一起更新。含物化视图、自定义类型或例程的 schema 仍需继续实现。[测试](test-report.md#schema-rename-20261122) · [性能](performance-report-2026-10-30.md#schema-rename-cost-20261122)

## 2026-11-22 · 表改名或迁移后的视图

PostgreSQL 按原对象编号更新表名，视图保存的引用仍指向同一张表。SQLite 会更新受影响的视图定义文本。DuckDB 的表改名条款说明引用该表的视图需要另行更新。[PostgreSQL 改表名实现](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/commands/tablecmds.c#L4022) · [SQLite ALTER TABLE](https://www.sqlite.org/lang_altertable.html#alter_table_rename) · [DuckDB ALTER TABLE](https://www.duckdb.org/docs/current/sql/statements/alter_table#rename-table)

本项目通过原对象编号找到依赖视图，再更新定义中绑定到它的表名和列前缀。重新绑定会校验引用的对象、列和输出类型。视图更新与改表名或移动表一起提交。[行为和恢复](test-report.md#view-table-rename-20261122) · [性能](performance-report-2026-10-30.md#view-table-rename-cost-20261122)

## 2026-11-22 · 创建视图时确定来源

PostgreSQL 在创建或替换视图时查找其来源，保存绑定后的查询。SQLite 把持久视图的读取范围限制在同一个数据库。DuckDB 读取视图时用独立的绑定器，并优先查找视图所在的 catalog 和 schema。[PostgreSQL CREATE VIEW](https://www.postgresql.org/docs/18/sql-createview.html) · [SQLite 来源绑定](https://github.com/sqlite/sqlite/blob/master/src/attach.c) · [DuckDB 视图绑定](https://github.com/duckdb/duckdb/blob/main/src/planner/binder/tableref/bind_basetableref.cpp)

本项目保存新建或替换视图时选中的来源 schema。查询按保存的 schema 找表。缺少依赖记录的旧视图和视图的权限规则仍待完成。[正确性与恢复](test-report.md#view-source-identity-20261122) · [性能](performance-report-2026-10-30.md#view-source-identity-cost-20261122)

## 2026-11-22 · 查询时连接普通视图

PostgreSQL 先把视图展开成查询树，再由计划器处理可合并的子查询。SQLite 在满足条件时把视图的查询合并到外层，以减少临时表。DuckDB 的普通视图在被引用时执行保存的查询。[PostgreSQL 视图规则](https://www.postgresql.org/docs/18/rules-views.html) · [SQLite 的子查询合并](https://www.sqlite.org/optoverview.html#subquery_flattening) · [DuckDB 普通视图](https://duckdb.org/docs/sql/statements/create_view)

本项目将已绑定的视图作为连接输入，沿用现有的连接算子。受支持的连接视图可以把行直接交给外层查询。扩展协议从绑定结果取得列描述，描述阶段无需执行视图。[对照范围](test-report.md#join-ordinary-views-20261122)

## 2026-11-22 · 基础表改列名后保留已有视图

PostgreSQL 18.6 更新目录中的列名，视图仍按原表和列编号读取。SQLite 在解析时标出引用的位置，改相关建表 SQL 后检查是否仍能解析。DuckDB 的列改名重新绑定修改后的表定义和约束。[PostgreSQL 改列名](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/commands/tablecmds.c#L3618) · [PostgreSQL 视图规则](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/rewrite/rewriteDefine.c) · [SQLite 改列名](https://www.sqlite.org/lang_altertable.html#alter_table_rename_column) · [DuckDB 改列名](https://github.com/duckdb/duckdb/blob/main/src/catalog/catalog_entry/duck_table_entry.cpp#L391)

本项目按目录里的依赖查找相关普通视图，从绑定结果识别同名列的来源。改写后再次绑定，检查物理依赖、列引用、连接键和输出类型。原有视图目录保留其输出列名，修改后的文件随改名一起提交。[验证范围](test-report.md#rename-dependent-views-20261122)

## 2026-11-22 · 改列名后保留检查和计算

PostgreSQL 18.6 保留列编号，只更新目录中的名称。保存的表达式用列编号定位，显示时读取新名字。SQLite 保留建表 SQL，从已解析的列引用找到需要修改的原文位置。DuckDB 修改检查表达式中的列引用，再绑定新的表定义。[PostgreSQL 改名](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/commands/tablecmds.c#L3618) · [PostgreSQL 表达式显示](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/utils/adt/ruleutils.c#L7161) · [SQLite 改名实现](https://github.com/sqlite/sqlite/blob/master/src/alter.c#L1037) · [DuckDB 改名实现](https://github.com/duckdb/duckdb/blob/main/src/catalog/catalog_entry/duck_table_entry.cpp#L391)

本项目的表结构保存表达式文本。改名从已解析的列引用定位原文，保留字符串、函数名和表名等其他内容，再解析改写后的表达式进行核对。普通表的检查、生成列、事务和重启已分别验证。[测试范围](test-report.md#rename-quoted-column-references-20261122)

## 2026-11-22 · 导入时检查自定义类型的约束

PostgreSQL 18.6 先把字段转换成域的基础类型，再执行域约束。约束拒绝了该值时可跳过该行。检查表达式执行出错时会中止导入。DuckDB 可以用 `CREATE TYPE` 为基础类型起别名，其 CSV 读取也提供跳过转换错误的选项。SQLite 的 `STRICT` 表会拒绝无法无损转换的值。[PostgreSQL 域输入实现](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/utils/adt/domains.c) · [DuckDB 类型别名](https://duckdb.org/docs/2.0/sql/statements/create_type) · [DuckDB CSV 错误处理](https://duckdb.org/docs/2.0/data/csv/reading_faulty_csv_files) · [SQLite STRICT](https://www.sqlite.org/stricttables.html)

本项目在导入字段中使用当前域定义，核对了标量、继承和数组域，以及被跳过行的默认值求值。新建表能识别写入表结构的域检查，避免对同一输入重复执行。旧表中没有记录来源的检查仍按原来方式执行。[测试范围](test-report.md#copy-domain-input-20261122)

## 2026-11-22 · 跳过字段转换失败的行

PostgreSQL 18.6 的 `ON_ERROR ignore` 可以跳过字段类型转换失败的记录，超过 `REJECT_LIMIT` 时会报错并撤销导入。参考测试中，两个被跳过的记录仍调用了列清单之外的序列默认值。DuckDB 的 CSV 读取还可跳过结构错误，并选择把坏行记入临时表。SQLite 命令行通过 `.import` 按 CSV 格式读取数据，可为表启用 `STRICT` 类型检查。[PostgreSQL 导入实现](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/commands/copyfromparse.c) · [DuckDB 错误处理](https://duckdb.org/docs/2.0/data/csv/reading_faulty_csv_files) · [SQLite 导入](https://www.sqlite.org/cli.html#importing_files_as_csv_or_other_formats) · [SQLite STRICT](https://www.sqlite.org/stricttables.html)

本项目在启动写入前处理字段转换。跳过一行后，列清单之外的默认值仍会求值。超过上限、默认表达式失败或表约束失败时，整批导入会撤销。[对照测试](test-report.md#copy-ignore-bad-rows-20261122)

## 2026-11-22 · 字段中的默认值先于后续字段求值

PostgreSQL 18.6 在转换文本或 CSV 记录时处理字段中的默认值标记，随后计算列清单之外的默认值。SQLite 的 `INSERT` 按位置匹配列清单和 `VALUES` 中的值，省略的列采用默认值。DuckDB 的 `INSERT` 也区分显式 `DEFAULT` 和未提供的列。本项目使用现有的写入转换处理带标记的导入行，并核对了序列与整数、字符长度错误的先后顺序。[PostgreSQL 导入实现](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/commands/copyfromparse.c) · [SQLite INSERT](https://www.sqlite.org/lang_insert.html) · [DuckDB INSERT](https://duckdb.org/docs/2.0/sql/statements/insert) · [测试范围](test-report.md#copy-default-evaluation-order-20261122)

## 2026-11-22 · 导入身份列与转换错误

PostgreSQL 18.6 的 `COPY FROM` 直接采用文件中的身份列值。导入时省略该列，或者为该字段使用默认值标记，会从序列取号。本项目在普通表的客户端文本和 CSV 导入中接入了这条规则，并对比了显式编号、序列取号和回滚结果。[PostgreSQL COPY](https://www.postgresql.org/docs/18/sql-copy.html) · [对照报告](test-report.md#copy-identity-input-20261122)

## 2026-11-22 · 导入时使用列默认值

PostgreSQL 18.6 在解析 COPY 字段时识别默认值标记，再调用当前列默认表达式。DuckDB 的 `INSERT` 支持省略列或显式写 `DEFAULT`。SQLite 的 `INSERT` 也支持通过省略列或使用 `DEFAULT VALUES` 来采用默认值。[PostgreSQL COPY](https://www.postgresql.org/docs/18/sql-copy.html) · [PostgreSQL 导入实现](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/commands/copyfromparse.c) · [DuckDB INSERT](https://duckdb.org/docs/2.0/sql/statements/insert) · [SQLite INSERT](https://www.sqlite.org/lang_insert.html)

本项目用原有的写入代码求取默认值。所测的列默认值、域默认值及序列均可通过标记写入，`DEFAULT NULL::text` 的定义存储仍有差异。二进制和服务器文件的更多选项仍待实现。[正确性](test-report.md#copy-default-marker-20261122) · [性能](performance-report-2026-10-30.md#copy-default-marker-cost-20261122)

## 2026-11-22 · CSV 导入

PostgreSQL 18.6 读取完整的 CSV 记录，再解释字段和空值。引号内换行会保留，`HEADER MATCH` 按导入列的顺序核对列名。DuckDB 可自动识别 CSV 格式，也支持指定空值标记并行读取文件。SQLite 的命令行通过 `.import` 读取带引号的 CSV。[PostgreSQL 导入实现](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/commands/copyfromparse.c) · [DuckDB CSV 导入](https://duckdb.org/docs/2.0/data/csv/overview) · [SQLite 导入](https://www.sqlite.org/cli.html#importing_files_as_csv_or_other_formats)

本项目在解析当前记录时保留引号、转义和换行状态，同一条记录可以跨多个客户端数据消息。写入仍使用现有的 COPY 事务。并行读取服务器文件和更多编码仍有差距。[导入测试](test-report.md#copy-csv-in-20261122) · [性能报告](performance-report-2026-10-30.md#copy-csv-in-cost-20261122)

## 2026-11-22 · CSV 导出

PostgreSQL 18.6 对文本值是否需要加引号单独判断。CSV 的空值和同字样的文本用引号区分，列名行单独发送。DuckDB 支持设置 CSV 文件的分隔符、空值与强制加引号的列。SQLite 在命令行用 CSV 模式格式化查询结果。[PostgreSQL 18.6 实现](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/commands/copyto.c) · [DuckDB COPY](https://duckdb.org/docs/2.0/sql/statements/copy) · [SQLite 导出](https://www.sqlite.org/cli.html#export_to_csv)

本项目已将 CSV 输出接入已有的逐行导出。编码时复用一行的输出空间，列名和数据都使用所选格式。二进制格式及服务器端文件选项仍有差距。[协议测试](test-report.md#copy-csv-out-20261122) · [性能报告](performance-report-2026-10-30.md#copy-csv-out-cost-20261122)

## 2026-11-22 · 并发事务和目录写入

PostgreSQL 按查询访问的表取得相应的锁，普通 `SELECT` 使用 `ACCESS SHARE`。SQLite 在事务无法取得文件访问权时可返回 `SQLITE_BUSY`，应用可设置最长等待时间。DuckDB 在单个进程内用多版本数据和乐观并发控制，发生实际写入冲突时返回事务冲突。[PostgreSQL 锁](https://www.postgresql.org/docs/18/explicit-locking.html) · [SQLite 事务](https://www.sqlite.org/lang_transaction.html) · [DuckDB 并发](https://duckdb.org/docs/current/connect/concurrency)

本项目的连接会在开始事务前检查目录文件。新版遇到同一进程里正在保存目录的连接时，先释放本次取得的数据库锁，再按锁等待时间重试。更细粒度的目录锁和跨进程锁队列仍待补齐。[测试报告](test-report.md#begin-catalog-contention-20261122) · [性能报告](performance-report-2026-10-30.md#begin-catalog-contention-cost-20261122)

## 2026-11-22 · 导出查询结果

PostgreSQL 18.6 可以把查询计划执行出来的行直接交给 COPY 编码器，再逐行发给客户端。它也支持把带 `RETURNING` 的写入结果交给同一个导出入口。DuckDB 支持把查询结果导出为 CSV、Parquet 或 JSON 等文件。SQLite 的命令行工具执行普通查询，再用 `.mode` 和 `.once` 把结果写到文件。[PostgreSQL 18.6 实现](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/commands/copyto.c) · [PostgreSQL COPY](https://www.postgresql.org/docs/18/sql-copy.html) · [DuckDB COPY](https://duckdb.org/docs/2.0/sql/statements/copy) · [SQLite 导出](https://www.sqlite.org/cli.html#export_to_csv)

本项目使用现有查询计划逐行读取结果，再用现有的 COPY 文本传输发送。需要排序等处理时，仍由查询计划决定需要暂存的数据。写入语句的结果、更多输出格式和查询导出到服务器文件仍有差距。[测试报告](test-report.md#copy-query-stdout-20261122) · [性能报告](performance-report-2026-10-30.md#copy-query-stdout-cost-20261122)

## 2026-11-22 · 按编号查询系统类型

PostgreSQL 18.6 在 `pg_type.oid` 上建有唯一 B-tree 索引。实测查询已知编号和不存在的编号都使用了 `pg_type_oid_index`。SQLite 把 `sqlite_schema` 存在普通表的 B-tree 中，按 `rowid` 可点查，按对象名时实测扫描这张表。DuckDB 1.4.3 的 `duckdb_types()` 收集已登记的类型，再分批返回数据。[PostgreSQL 类型目录索引](https://github.com/postgres/postgres/blob/REL_18_6/src/include/catalog/pg_type.h#L265-L269) · [SQLite 文件格式](https://www.sqlite.org/fileformat2.html#storage_of_the_sql_database_schema) · [DuckDB 类型目录实现](https://github.com/duckdb/duckdb/blob/v1.4.3/src/function/table/system/duckdb_types.cpp#L60-L84)

本项目在内存目录快照中先按明确的常量编号筛选，再为匹配记录生成查询结果。快照依然按原路径读取，直接利用持久索引定位目录记录和目录的完整多版本存储仍有差距。[测试报告](test-report.md#pg-type-oid-source-20261122) · [性能报告](performance-report-2026-10-30.md#pg-type-oid-source-cost-20261122)

## 2026-11-22 · COPY 按实际表导入和导出

PostgreSQL 为 `COPY` 打开实际表并取得相应的锁，然后检查列和权限。SQLite 的命令行工具用 `.import --schema` 指定导入位置，导出时执行查询。DuckDB 在绑定 `COPY` 时确定导入表或导出查询，支持将数据导出到多个文件格式。[PostgreSQL 18.6 COPY 源码](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/commands/copy.c#L123-L206) · [SQLite 导入导出](https://www.sqlite.org/cli.html#csv_import) · [DuckDB COPY](https://duckdb.org/docs/stable/sql/statements/copy)

本项目让客户端的 `COPY` 先取得事务的数据访问权，再绑定实际表和输出列。对同名 `pg_type`，系统表、用户表和临时表按连接设置选择。系统表已能按列输出部分数据，系统表导入和更多文件格式仍有差距。[测试报告](test-report.md#copy-relation-selection-20261122) · [性能报告](performance-report-2026-10-30.md#copy-relation-selection-cost-20261122)

## 2026-11-22 · 查找已经存在的同名表

PostgreSQL 18.6 按顺序查找 `search_path`，自动补上省略的 `pg_catalog` 和当前连接的临时模式。两者可通过显式写出改变位置。SQLite 使用固定的临时库、主库、附加库顺序。DuckDB 先查临时表和配置指定的路径，再查默认系统目录。[PostgreSQL 18.6 查找实现](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/catalog/namespace.c#L65-L86) · [SQLite 对象查找](https://sqlite.org/lang_naming.html) · [DuckDB 查找实现](https://github.com/duckdb/duckdb/blob/v1.4.3/src/catalog/catalog_search_path.cpp#L254-L270)

本项目采用 PostgreSQL 的顺序查找 `pg_type`，并将选出的表身份用于列绑定、普通查询、协议结果描述和写入目标。支持普通和临时同名表，写入系统目录返回 `0A000`。其他系统表和建表、维护命令的查找仍需分别接入和验证。[测试报告](test-report.md#pg-type-search-path-20261122) · [性能报告](performance-report-2026-10-30.md#pg-type-search-path-cost-20261122)

## 2026-11-22 · 查看列表查询的计划

PostgreSQL 使用列统计估算 `IN` 一类列表条件，也可以在 `ANALYZE` 后用扩展统计估算有关联的同表条件。SQLite 将 `ANALYZE` 采集的表和索引统计留给优化器，DuckDB 的 `ANALYZE` 用于更新选择连接顺序所需的统计。本项目在生成 `EXPLAIN` 的过滤节点时复用同一列的统计和表结构。列表条件仍逐值估算，相关多列的估算算法仍有差距。[PostgreSQL 统计](https://www.postgresql.org/docs/18/planner-stats.html) · [PostgreSQL 列表估算源码](https://raw.githubusercontent.com/postgres/postgres/REL_18_6/src/backend/utils/adt/selfuncs.c) · [SQLite ANALYZE](https://www.sqlite.org/lang_analyze.html) · [DuckDB ANALYZE](https://duckdb.org/docs/2.0/sql/statements/analyze) · [性能报告](performance-report-2026-10-30.md#explain-filter-statistics-cost-20261122)

## 2026-11-22 · 事务开始时检查目录的开销

PostgreSQL 18.6 在事务提交时通知其他连接哪些目录数据需要重新读取。SQLite 在数据库文件头维护表结构版本，运行已准备的语句时会检查它。DuckDB 用目录标识和版本判断是否需要重新分析已准备的语句。本项目仍逐个检查目录文件，在热目录上用同一轮检查决定是否需要写入并核对冲突。收到其他实例发布的版本后，目录服务加载新的对象，已有连接可用完所持有的版本。[PostgreSQL 目录通知](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/utils/cache/inval.c#L1097-L1158) · [SQLite 表结构版本](https://sqlite.org/fileformat.html#schema_cookie) · [DuckDB 目录版本](https://github.com/duckdb/duckdb/blob/v1.4.3/src/main/prepared_statement_data.cpp#L26-L74) · [性能报告](performance-report-2026-10-30.md#catalog-publication-one-scan-cost-20261122)

## 2026-11-22 · 单独查询连接设置的开销

PostgreSQL 先给事务分配虚拟编号，持久编号通常在第一次写入时分配。SQLite 在 SQL 实际访问数据库时开启相应的读写事务，部分连接级 `PRAGMA` 可以直接执行。DuckDB 也提供读取当前连接设置的 `current_setting` 函数。本项目在确认调用属于 `pg_catalog` 且参数为基础类型后，直接读写连接设置。单条普通查询使用已有的语句设置快照，扩展请求以自身的同步周期提交或撤销设置。[PostgreSQL 事务编号](https://www.postgresql.org/docs/18/transaction-id.html) · [SQLite 事务](https://www.sqlite.org/lang_transaction.html) · [DuckDB 设置](https://duckdb.org/docs/2.0/configuration/overview)

## 2026-11-22 · 通过查询读写连接设置

PostgreSQL 通过 `current_setting` 读取运行中的设置，`set_config` 使用与 `SET` 相同的事务机制。DuckDB 也有 `current_setting`，用 `SET` 或 `PRAGMA` 更改设置。SQLite 为部分只读 `PRAGMA` 提供可查询的表函数。本项目将两种 SQL 函数接入原有标量函数和事务设置处理，覆盖工作内存和三项超时。预编译时只确定输入和输出类型，执行时才读取或更改当前连接。[PostgreSQL 函数文档](https://www.postgresql.org/docs/18/functions-admin.html#FUNCTIONS-ADMIN-SET) · [PostgreSQL 18.6 实现](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/utils/misc/guc_funcs.c) · [DuckDB 配置](https://duckdb.org/docs/2.0/configuration/overview) · [SQLite PRAGMA 表函数](https://www.sqlite.org/pragma.html#pragma_functions)

## 2026-11-22 · 锁等待时间与事务设置

PostgreSQL 为事务中的参数变更保存可回滚的历史，普通 `SET` 在提交后保留，`SET LOCAL` 在事务结束时恢复。SQLite 的 `busy_timeout` 属于连接，按等待时间累计决定是否返回 `SQLITE_BUSY`。DuckDB 支持会话级设置，并用乐观并发控制处理对同一行的冲突写入。本项目复用保存点的设置快照，并用版本号在服务器更新三项超时默认值后刷新连接。普通请求只需查看一次版本号，无需为每次读取默认值加锁。[PostgreSQL SET](https://www.postgresql.org/docs/18/sql-set.html) · [PostgreSQL 18.6 参数实现](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/utils/misc/guc.c) · [SQLite busy timeout](https://www.sqlite.org/c3ref/busy_timeout.html) · [DuckDB 并发](https://duckdb.org/docs/2.0/connect/concurrency)

## 2026-11-22 · 表锁和数据页锁升级

PostgreSQL 18.6 的表锁按模式检查冲突，并保留同一事务已持有的锁。页内读写由缓冲区锁协调。SQLite 的写入锁按数据库文件管理，DuckDB 用乐观并发控制处理同一行写入。本项目在转换表锁和数据页锁时保留原锁，在 Linux 上原子转换底层文件锁。当前 SQL 对照覆盖单表 `ACCESS SHARE` 和 `ACCESS EXCLUSIVE`，数据页锁由本项目原生用例验证。[PostgreSQL 表锁](https://www.postgresql.org/docs/18/sql-lock.html) · [PostgreSQL 18.6 缓冲区源码](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/storage/buffer/bufmgr.c) · [SQLite 锁机制](https://www.sqlite.org/lockingv3.html) · [DuckDB 并发](https://duckdb.org/docs/current/connect/concurrency)

## 2026-11-22 · 共享行锁升级

PostgreSQL 18 在多笔事务要升级互相冲突的行锁时会检测死锁。回滚到保存点时，保存点前的锁仍有效。SQLite 以数据库文件为单位协调写入，DuckDB 用乐观并发控制处理对同一行的写入冲突。本项目保留等待升级的原共享锁，连接间的死锁由同一个服务进程识别。Linux 进程间的行锁也在原有文件描述上转换，使失败的升级不释放原锁。[PostgreSQL 锁机制](https://www.postgresql.org/docs/18/explicit-locking.html#LOCKING-ROWS) · [SQLite 锁机制](https://www.sqlite.org/lockingv3.html) · [DuckDB 并发](https://duckdb.org/docs/current/connect/concurrency) · [Linux 行锁文档](https://man7.org/linux/man-pages/man2/fcntl_locking.2.html)

## 2026-11-22 · 查询时锁住分区表记录

PostgreSQL 18.6 的 `LockRows` 按实际目标关系和记录位置取得指定强度的锁。多笔事务可同时持有共享行锁，更新和删除需等待。`LIMIT` 达到读取数量后停止加锁，经过 `OFFSET` 跳过的记录仍被锁住。SQLite 的写入协调以数据库事务为单位。DuckDB 的并发写入采用乐观冲突检测。[PostgreSQL 锁机制](https://www.postgresql.org/docs/18/explicit-locking.html#LOCKING-ROWS) · [PostgreSQL 18.6 行锁源码](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/executor/nodeLockRows.c) · [SQLite 事务](https://sqlite.org/lang_transaction.html) · [DuckDB 并发](https://duckdb.org/docs/current/connect/concurrency)

本项目在普通单表查询中采用实际分区的共享或排他行锁。并发修改提交后，默认隔离级别可继续检查同一分区的新版本。发生跨分区移动时返回 `40001`。较弱的 PostgreSQL 行锁模式以及复杂查询组合仍有差距。[测试报告](test-report.md#partition-share-20261122)

## 2026-11-22 · 更新分区表中的记录

PostgreSQL 18.6 在记录不再符合原分区条件时，删除旧版本，再把新版本写入匹配的分区。它把跨分区移动记在旧版本的行指针上，等待这条记录的另一笔写入据此返回 `40001`。SQLite 和 DuckDB 的 `UPDATE` 文档同样允许用原来的列值计算新值。本项目用锁定后的原记录计算本行的全部赋值，同分区保留新旧行的关联，跨分区则保留实际的来源和写入位置。[PostgreSQL UPDATE](https://www.postgresql.org/docs/18/sql-update.html) · [PostgreSQL 18.6 执行源码](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/executor/nodeModifyTable.c) · [SQLite UPDATE](https://sqlite.org/lang_update.html) · [DuckDB UPDATE](https://duckdb.org/docs/2.0/sql/statements/update)

目前覆盖已经配好的部分持久分区表。独立叶关系、分区索引、带来源表的更新和完整的分区行锁组合仍有差距。[测试报告](test-report.md#partition-update-20261122) · [性能报告](performance-report-2026-10-30.md#partition-update-cost-20261122)

## 2026-11-22 · 删除分区表中的记录

PostgreSQL 18.6 用实际目标关系和元组位置调用表访问方法，在需要时等待并发修改并重新检查。SQLite 可为没有筛选、返回列或触发器的整表删除选择清空路径。DuckDB 的事务实现使用撤销信息保留旧版本可见性。[PostgreSQL 删除执行源码](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/executor/nodeModifyTable.c) · [SQLite DELETE](https://sqlite.org/lang_delete.html#the_truncate_optimization) · [DuckDB 事务](https://duckdb.org/2024/10/30/analytics-optimized-concurrent-transactions)

本项目在受支持的现有分区布局中，按实际叶分区锁定和删除行。预写日志包含父表物理身份和叶编号，回滚按实际叶页面恢复原记录。`ONLY` 指定父表自身时返回零行，普通 `RETURNING` 保留空值。独立叶关系、分区索引、带来源的 `DELETE USING` 及更广的分区事务支持仍待补齐。[测试报告](test-report.md#partition-delete-20261122) · [性能报告](performance-report-2026-10-30.md#partition-delete-cost-20261122)

## 2026-11-22 · 减少分区扫描中重复的表定义查找

PostgreSQL 18.6 对已经解析的分区边界做二分查找。SQLite 对有序索引先定位范围起点，再顺序读匹配记录。DuckDB 用数据组的边界跳过无法匹配的组。[PostgreSQL 分区裁剪源码](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/partitioning/partprune.c) · [SQLite 查询规划](https://sqlite.org/queryplanner.html) · [DuckDB 最小值和最大值索引](https://duckdb.org/docs/2.0/guides/performance/indexing)

本项目减少单个整数条件的区间分配，并在普通分区扫描中复用已经加锁读取的表定义和数据目录。这也包括所有分区都需要读取的情况。与 PostgreSQL 的通用边界索引、多列分区键和独立叶关系仍有差距。[测试报告](test-report.md#partition-scan-reuse-20261122) · [性能报告](performance-report-2026-10-30.md#partition-scan-reuse-cost-20261122)

## 2026-11-22 · 按整数范围跳过无关分区

PostgreSQL 18.6 依据分区边界和查询条件生成裁剪步骤，用交集处理 `AND`，用并集处理 `OR`，也可以在执行时根据参数进一步缩小范围。SQLite 在满足条件时分别使用索引处理各个 `OR` 条件，再合并行位置。DuckDB 利用每组数据的最小值和最大值跳过不可能命中的数据组。[PostgreSQL 分区裁剪](https://www.postgresql.org/docs/18/ddl-partitioning.html#DDL-PARTITION-PRUNING) · [PostgreSQL 18.6 源码](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/partitioning/partprune.c) · [SQLite OR 优化](https://sqlite.org/optoverview.html#or_optimizations) · [DuckDB 最小值和最大值索引](https://duckdb.org/docs/2.0/guides/performance/indexing)

本项目用已经存储的范围边界检查整数分区列的直接比较和空值条件。数据库可以在普通查询和符合条件的排序查询中跳过无关的分区文件，读取后仍逐行核对完整条件。多列分区键的通用裁剪、对任意运行时参数的重新裁剪，以及独立分区表的创建和维护仍有差距。[测试报告](test-report.md#integer-range-pruning-20261122) · [性能报告](performance-report-2026-10-30.md#integer-range-pruning-cost-20261122)

## 2026-11-22 · 分页后读取要返回的长字段

PostgreSQL 18 可以在排序和分页后计算某些输出表达式，并保留排序、去重和分组所需的值。SQLite 的排序引用优化可以在排序记录中保存数据行的定位信息，稍后再读取需要的列。DuckDB 也有按需回取列值的优化。[PostgreSQL SELECT](https://www.postgresql.org/docs/18/sql-select.html) · [SQLite 排序引用源码](https://github.com/sqlite/sqlite/blob/master/src/select.c#L1060-L1110) · [DuckDB 延迟读取研究](https://www.duckdb.org/library/selective-late-materialization/)

本项目对符合条件的分区分页在排序中保存原始行和该行的空值信息，跳过 `OFFSET` 指定的行后再展开当前页的长值。候选可按同一格式写入排序临时文件。排序键、行过滤和易变表达式仍由相应的执行计划处理。[验证范围](test-report.md#partition-offset-output-20261122) · [性能报告](performance-report-2026-10-30.md#partition-offset-output-cost-20261122)

## 2026-11-22 · 分区排序按页接收记录

PostgreSQL 18.6 给排序器传入所需记录数，符合条件时用有界堆保留排名靠前的记录。SQLite 在已保留 `LIMIT + OFFSET` 条时比较新记录，只有排得更靠前才替换当前最后一条。DuckDB 的优化器也会将符合条件的排序和 `LIMIT` 合并为 `TopN`。[PostgreSQL 排序节点](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/executor/nodeSort.c) · [PostgreSQL 有界堆](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/utils/sort/tuplesort.c) · [SQLite 排序源码](https://github.com/sqlite/sqlite/blob/master/src/select.c#L843-L866) · [DuckDB 优化器](https://duckdb.org/2024/11/14/optimizers)

本项目原有的有界排序已经按 `LIMIT + OFFSET` 保留候选。符合条件的分区查询现在按页送入记录，在内存中先比较排序键，再为可能入选的记录读取其他字段。排序仍要检查每个分区。遇到内存不足时，现有排序器将数据写入临时文件。[功能验证](test-report.md#partition-order-input-20261122) · [性能报告](performance-report-2026-10-30.md#partition-order-input-cost-20261122)

## 2026-11-22 · 分区查询按 LIMIT 停止读取

PostgreSQL 18.6 的 `Limit` 节点按需要从下游请求记录，`Append` 可以按顺序向各子计划取行。SQLite 的 `OffsetLimit` 指令计算分页需要读取的行数。DuckDB 的文档将 `LIMIT` 定义为作用于查询结果的操作，并说明无排序时结果顺序可能变化。[PostgreSQL Limit 源码](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/executor/nodeLimit.c) · [PostgreSQL Append 源码](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/executor/nodeAppend.c) · [SQLite 指令](https://www.sqlite.org/opcode.html) · [DuckDB LIMIT 文档](https://duckdb.org/docs/2.0/sql/query_syntax/limit)

本项目在符合条件且只查询一张分区表时，取到 `OFFSET + LIMIT` 条匹配记录就停止读取。这次改动沿用分区过滤、事务可见性和输出处理。独立分区关系、通用按需扫描及 PostgreSQL 客户端按批取行的交互还有差距。[验证范围](test-report.md#partition-limit-prefix-20261122) · [性能报告](performance-report-2026-10-30.md#partition-limit-prefix-cost-20261122)

## 2026-11-22 · 读取分区时复用表定义

PostgreSQL 的 `Append` 从各叶分区的扫描节点取行，长字段可在真正需要时再展开。SQLite 在执行已编译语句时检查模式变更，必要时重新编译。DuckDB 的扫描支持只读取查询所需的列。它们分别说明了扫描状态复用、模式失效检查和按需读列的做法。[PostgreSQL Append 源码](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/executor/nodeAppend.c#L335-L352) · [PostgreSQL 长值存储](https://www.postgresql.org/docs/18/storage-toast.html) · [SQLite 语句编译](https://sqlite.org/c3ref/prepare.html) · [DuckDB Parquet 扫描](https://duckdb.org/docs/data/parquet)

本项目在已持有表锁的分区扫描中共用一次读到的父表定义和存储目录。处理每个叶分区时仍核对实际文件，行级权限也使用这次读取的表定义。固定长度的行直接交给后续操作，已有行缓冲可以交接给排序和输出。长文本继续按原顺序读取、解码和报错。[验证范围](test-report.md#partition-scan-schema-20261122) · [性能报告](performance-report-2026-10-30.md#partition-scan-schema-cost-20261122)

## 2026-11-22 · 分区查询中的 OR 和空值

PostgreSQL 用 `Append` 等节点合并子计划，各叶分区有自己的行身份。优化器只剪掉条件明确排除的分区。SQLite 可以分别用索引查找各个 `OR` 条件，再按同一张表的行身份合并。DuckDB 用选择向量关联数据位置，并维护单独的空值标记。[PostgreSQL Append 源码](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/executor/nodeAppend.c#L335-L352) · [分区裁剪](https://www.postgresql.org/docs/18/ddl-partitioning.html#DDL-PARTITION-PRUNING) · [SQLite OR 优化](https://www.sqlite.org/optoverview.html#or_optimizations) · [DuckDB 数据向量](https://duckdb.org/docs/current/internals/vector) · [DuckDB 空值标记](https://duckdb.org/docs/current/clients/c/vector)

本项目的各分区仍由父表管理。读取时逐行判断 `OR` 条件，每个命中的实际记录进入结果一次。两个分区的记录可以有相同的页号和槽号，也可以投影出同样的值，这两种情况下都应各自返回。数据库从实际记录提取空值标记，并随原行保留到排序和输出。

## 2026-11-22 · 向分区表写入并处理回滚

PostgreSQL 18.6 在执行插入时选择实际的叶关系，首次写到某一叶关系时才准备相应的写入状态。执行器的行容器同时保留来源表编号、行位置和各列是否为空。SQLite 的隐式事务在语句执行结束时提交，显式事务由提交或回滚结束。DuckDB 为批量修改记录撤销信息，提交后可用预写日志恢复数据。[PostgreSQL 分区](https://www.postgresql.org/docs/18/ddl-partitioning.html) · [写入路由源码](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/executor/execPartition.c#L194-L253) · [行容器源码](https://github.com/postgres/postgres/blob/REL_18_6/src/include/executor/tuptable.h#L104-L125) · [SQLite 事务](https://www.sqlite.org/lang_transaction.html) · [DuckDB 事务实现](https://duckdb.org/2024/10/30/analytics-optimized-concurrent-transactions)

本项目仍由父表管理分区文件。事务写入记录父表的物理编号、写入的分区以及分区内的位置，提交和撤销操作都定位到实际的数据文件。查询从同一份记录读取数据和空值标记，两个分区恰好使用相同的页和槽时仍能区分。独立子表身份、支持分区的行索引，以及更新、删除和两阶段提交仍需后续工作。[测试范围](test-report.md#transactional-partition-insert-20261122) · [性能报告](performance-report-2026-10-30.md#transactional-partition-insert-cost-20261122)

## 2026-11-22 · 清空分区表的恢复范围

PostgreSQL 的各个叶分区有自己的关系编号。清空父表时会处理各叶分区，单独清空一个叶分区时保留兄弟分区的数据。PostgreSQL 为需要回滚的关系切换文件编号。SQLite 可以直接清空符合条件的无条件 `DELETE`，DuckDB 为批量修改记录撤销信息。[PostgreSQL TRUNCATE](https://www.postgresql.org/docs/18/sql-truncate.html) · [PostgreSQL 18.6 源码](https://raw.githubusercontent.com/postgres/postgres/REL_18_6/src/backend/commands/tablecmds.c#L2079-L2131) · [SQLite DELETE](https://www.sqlite.org/lang_delete.html#the_truncate_optimization) · [DuckDB 事务实现](https://duckdb.org/2024/10/30/analytics-optimized-concurrent-transactions)

本项目的叶分区文件由父表管理。符合条件的父表可以一起保存各分区的恢复文件，清空会释放对应的缓存，重放日志时核对要写的文件。对照使用原生接口准备本项目的实际数据分区，用 SQL 比较父表的查询和清空。该轮对照早于上面的事务插入改动。通过 SQL 创建独立叶分区，以及为重用名称的分区分配独立文件身份，仍有差距。[验证范围](test-report.md#truncate-partition-undo-20261122)

## 2026-11-22 · 一次清空多张普通表

PostgreSQL 可以在一条 `TRUNCATE` 里清空多张表，整组由事务决定是否生效。SQLite 在回滚日志模式下以一份共同记录决定多个数据库文件的事务结果。DuckDB 用事务的撤销记录找回原来的数据，再由提交决定哪些修改生效。[PostgreSQL 18 的 TRUNCATE](https://www.postgresql.org/docs/18/sql-truncate.html) · [SQLite 多文件原子提交](https://www.sqlite.org/atomiccommit.html#multi_file_commit) · [DuckDB 事务实现](https://duckdb.org/2024/10/30/analytics-optimized-concurrent-transactions)

本项目在开始清空前，为语句涉及的整组普通持久表准备一份恢复记录。每张表分别核对文件归属和物理编号，共用一份统计文件备份。提交前任何一张表失败，恢复会处理整组。显式事务、重置自增编号及包含外部表空间表等不符合条件的组合使用全库备份，独立物理存储代仍待实现。[恢复测试](test-report.md#truncate-multi-table-undo-20261122)

## 2026-11-22 · 清空一张表时按表保存回滚数据

PostgreSQL 18.6 为需要保留回滚能力的表分配新文件编号，让旧文件留到事务结束。SQLite 的回滚日志保存将被改写的原始页面。DuckDB 的撤销缓冲区记录事务涉及的数据变化。[PostgreSQL 18.6 源码](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/commands/tablecmds.c#L2079-L2131) · [SQLite 原子提交](https://www.sqlite.org/atomiccommit.html#creating_a_rollback_journal_file) · [DuckDB 事务实现](https://duckdb.org/2024/10/30/analytics-optimized-concurrent-transactions)

这一轮先支持单独清空默认位置中一张有物理编号的普通持久表。数据库复制目标表的数据、附属文件和共享统计文件。提交前退出后，可按日志决定是否还原这些文件。[恢复测试](test-report.md#truncate-table-undo-20261122) · [同等日志同步下的性能测试](performance-report-2026-10-30.md#truncate-table-undo-cost-20261122)

## 2026-11-21 · 清空表日志与事务结果

PostgreSQL 18.6 清空既有表时分配新的文件编号，并按事务结果清理多余的文件代。SQLite 的 WAL 模式把修改后的页面追加到日志，用提交记录确定生效位置。DuckDB 用 WAL 恢复已提交的数据变更，并用撤销缓冲区保存事务涉及的变化。[PostgreSQL 18.6 清空表源码](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/commands/tablecmds.c#L2079-L2131) · [PostgreSQL 提交及中止时的文件清理](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/catalog/storage.c#L613-L684) · [SQLite WAL](https://www.sqlite.org/wal.html#how_wal_works) · [DuckDB 并发事务](https://duckdb.org/2024/10/30/analytics-optimized-concurrent-transactions)

本项目在这一轮为独立执行、具有持久物理编号的 SQL `TRUNCATE` 加入事务号。恢复只为有提交记录且在恢复时间点内的清空建立重做边界。受测版本用全库备份保留旧文件及其附属状态，显式事务中的清空和保存点仍由原流程处理。[测试报告](test-report.md#transactional-truncate-wal-20261121)

## 2026-11-21 · 清空表时保存回滚数据的成本

PostgreSQL 18.6 可以为既有表创建新的空存储，把旧文件留到提交后回收。SQLite 通过回滚日志保存即将修改的原始页面。DuckDB 用撤销缓冲区记录发生变化的数据，并用预写日志恢复已提交的更改。这些做法将事务记录限制在有关的数据。[PostgreSQL 源码](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/commands/tablecmds.c#L2105-L2131) · [SQLite 原子提交](https://www.sqlite.org/atomiccommit.html#creating_a_rollback_journal_file) · [DuckDB 的事务实现](https://duckdb.org/2024/10/30/analytics-optimized-concurrent-transactions)

这一轮的 SQL `TRUNCATE` 使用全库备份，其中包括无关表和外部表空间。这里的测试减少了备份内的文件遍历，读文件计算校验值时，在同一文件描述符上同步数据。底层清空日志的提交归属在后续一轮加入。[测试报告](test-report.md#backup-manifest-sync-20261121) · [性能报告](performance-report-2026-10-30.md#backup-manifest-sync-cost-20261121) · [清空表日志](#2026-11-21--清空表日志与事务结果)

## 2026-11-21 · 清空表后只生成一份空索引

PostgreSQL 18.6 对既有表切换到新的空存储后，重建一次表索引和长值索引。SQLite 在满足条件的整表 `DELETE` 中免去逐行访问。DuckDB 的无条件 `DELETE` 和 `TRUNCATE` 走同一路径，部分空间可以在检查点回收。[PostgreSQL 源码](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/commands/tablecmds.c#L2105-L2131) · [SQLite 的清空优化](https://www.sqlite.org/lang_delete.html#the_truncate_optimization) · [DuckDB TRUNCATE](https://duckdb.org/docs/lts/sql/statements/delete#the-truncate-statement)

本项目确认表的数据文件刚重置后，直接生成空索引。普通 `REINDEX` 仍从表中读取有效记录。重建沿用已有的文件切换和恢复机制，旧索引中独有的定义和参数保留到新索引发布。先前清空后的再次打开和重建已省去。[测试报告](test-report.md#truncate-single-index-rebuild-20261121) · [性能报告](performance-report-2026-10-30.md#truncate-single-index-rebuild-cost-20261121)

## 2026-11-21 · 清空表和改列名时保护索引

PostgreSQL 18.6 对既有表执行事务性的 `TRUNCATE` 时，分配空的物理存储，重建索引，并在提交时处置旧文件。SQLite 可在符合条件的全表 `DELETE` 中清空表内的数据，免去逐行访问。DuckDB 将 `TRUNCATE` 作为无条件 `DELETE` 处理，磁盘空间通常到检查点才回收。[PostgreSQL 源码](https://raw.githubusercontent.com/postgres/postgres/REL_18_6/src/backend/commands/tablecmds.c) · [SQLite 的清空优化](https://www.sqlite.org/lang_delete.html#the_truncate_optimization) · [DuckDB TRUNCATE](https://duckdb.org/docs/lts/sql/statements/delete#the-truncate-statement)

本项目在清空表前检查会删除和重建的文件，保留邻表的所有文件。改列名前也检查索引目标路径，并按计划更新文件和索引定义。两次实际文件路径冲突仍被拒绝，PostgreSQL 能分别保存两个索引。默认和外部共享表空间的普通操作以及事务回滚对照一致。[测试报告](test-report.md#truncate-column-ownership-20261121)

## 2026-11-21 · 建索引时核对文件归属

PostgreSQL 18 用索引自己的文件编号定位物理文件。SQLite 在 `sqlite_schema` 中为索引记录 B 树根页。DuckDB 将索引放在数据库文件内部。这些实现能分别保存表 `a` 的列 `b_c` 和表 `a_b` 的列 `c` 上的索引。本项目按名称拼接文件路径，遇到同一物理路径时会拒绝写入以保留已有索引。消除这类名称冲突仍需要按独立编号定位索引。[PostgreSQL 文件布局](https://www.postgresql.org/docs/18/storage-file-layout.html) · [SQLite 文件格式](https://www.sqlite.org/fileformat.html#storage_of_the_sql_database_schema) · [DuckDB 存储说明](https://duckdb.org/faq#can-duckdb-save-data-to-disk) · [本项目测试](test-report.md#index-file-ownership-20261121)

## 2026-11-21 · 表改名和旧名重用

PostgreSQL 18.6 在 `pg_class` 中改表名，表和索引文件仍通过各自的编号定位。SQLite 通过改写 `sqlite_schema` 中的 SQL 定义来重命名，表里的数据不必重写。DuckDB 在目录操作中复制并更改表项的名称，同时更新受影响的约束表达式。[PostgreSQL 重命名源码](https://raw.githubusercontent.com/postgres/postgres/REL_18_6/src/backend/commands/tablecmds.c) · [PostgreSQL 文件布局](https://www.postgresql.org/docs/18/storage-file-layout.html) · [SQLite ALTER TABLE](https://www.sqlite.org/lang_altertable.html) · [DuckDB 目录源码](https://raw.githubusercontent.com/duckdb/duckdb/main/src/catalog/catalog_entry/duck_table_entry.cpp)

本项目当前的文件名包含表名。重命名先核对归属，只移动目标表的文件，建表也可以区分旧名留下的冲突文件和仍由邻表使用的文件。默认及共享外部表空间的 64 项对照与 PostgreSQL 18.6 一致。真有两个对象指向同一物理路径时，仍需报错保护已有文件。按编号区分文件的存储设计仍待完成。[测试报告](test-report.md#rename-table-file-ownership-20261121) · [存储布局差距](issue-sto-02-relation-storage-namespace.md)

## 2026-11-21 · 删除表时核对索引文件归属

PostgreSQL 18 用 `relfilenode` 编号定位普通表和索引的文件，表的 SQL 名称在目录中维护。SQLite 在 `sqlite_schema` 中分别记录对象名和 B 树根页。DuckDB 把多张表及其索引保存在同一个数据库文件里。这三种布局都允许仅因名称有共同前缀的表使用各自的存储空间。[PostgreSQL 文件布局](https://www.postgresql.org/docs/18/storage-file-layout.html) · [PostgreSQL 18.6 重命名源码](https://raw.githubusercontent.com/postgres/postgres/REL_18_6/src/backend/commands/tablecmds.c) · [SQLite 文件格式](https://www.sqlite.org/fileformat.html#storage_of_the_sql_database_schema) · [DuckDB 持久化说明](https://duckdb.org/faq)

本项目仍按表名和索引键拼接物理文件名。普通删表现在对可能属于多张表的文件核对持久定义，保留属于邻表的文件。两张表声明同一路径时会拒绝删除。直接删表在默认和共享外部表空间的 46 项正常操作均与 PostgreSQL 18.6 对照一致。[测试报告](test-report.md#drop-table-file-ownership-20261121) · [存储布局差距](issue-sto-02-relation-storage-namespace.md)

## 2026-11-21 · 两列文字沿用已确定的比较方式

PostgreSQL 18.6 在一列使用默认规则、另一列声明了非默认规则时选用后者。比较按 `C` 排序的文本时可以使用字节顺序，定长 `CHAR` 先去掉填充空格。SQLite 也区分按字节比较的 `BINARY` 和忽略尾空格的 `RTRIM`。DuckDB 在选定二进制规则时省去生成排序键的步骤。[PostgreSQL 规则选择](https://raw.githubusercontent.com/postgres/postgres/REL_18_6/src/backend/parser/parse_collate.c) · [PostgreSQL 文本比较](https://raw.githubusercontent.com/postgres/postgres/REL_18_6/src/backend/utils/adt/varlena.c) · [PostgreSQL 定长字符比较](https://raw.githubusercontent.com/postgres/postgres/REL_18_6/src/backend/utils/adt/varchar.c) · [SQLite 比较规则](https://www.sqlite.org/datatype3.html#collation) · [DuckDB 比较规则绑定](https://raw.githubusercontent.com/duckdb/duckdb/main/src/planner/collation_binding.cpp)

本项目在普通单表筛选中先确定两列的位置。选定的是二进制规则且两侧是 `TEXT` 或 `VARCHAR` 时，可以逐行直接比较这两个值。带 `LIMIT` 的普通表筛选复用这一比较方式，扫描打开后再核实表定义和列位置。两列同用数据库默认规则时，在等权重时区分不同字节。定长 `CHAR` 由现有字符比较处理。[测试报告](test-report.md#declared-binary-comparison-20261121)

## 2026-11-21 · 处理两列声明的排序规则冲突

PostgreSQL 18.6 根据规则对象判断两列是否使用同一规则，即使两个规则的排序结果相同。不同的列声明会形成未确定的规则，真正执行需要规则的比较时才报错。文字拼接可以生成结果，规则冲突由外层需要比较时处理。SQLite 的比较采用不同的选择顺序，先看显式指定的规则，再按左右操作数选择列声明。DuckDB 的文档说明，比较两个不同规则的输入时需要显式选定共用的规则。[PostgreSQL 排序规则](https://www.postgresql.org/docs/18/collation.html) · [PostgreSQL 规则推导源码](https://raw.githubusercontent.com/postgres/postgres/REL_18_6/src/backend/parser/parse_collate.c) · [SQLite 选择顺序](https://www.sqlite.org/datatype3.html#assigning_collating_sequences_from_sql) · [DuckDB 排序规则](https://duckdb.org/docs/preview/sql/expressions/collations)

本项目在普通单表筛选中用已绑定的列位置读取声明规则，分开处理规则对象和实际比较方式。由 `CASE`、`COALESCE` 和 `||` 产生的文字保留外层比较需要的规则信息。显式覆盖仍优先。独立声明的规则采用相同语言设置时，仍能识别两者的冲突。[测试报告](test-report.md#implicit-collation-filter-20261121)

## 2026-11-21 · 查询可以指定文本的比较规则

PostgreSQL 18.6 先核实类型和排序规则名，再决定比较要使用哪一条规则。语句中指定的规则优先于列的声明，两条显式规则必须指向同一个对象。使用索引时比较和索引的规则也需匹配。SQLite 单独记录比较两侧的显式规则，并按其自身的先左后右顺序选择。DuckDB 在绑定比较时把所选规则接到类型化表达式上。[PostgreSQL 名称和类型检查](https://raw.githubusercontent.com/postgres/postgres/REL_18_6/src/backend/parser/parse_expr.c) · [PostgreSQL 规则推导](https://raw.githubusercontent.com/postgres/postgres/REL_18_6/src/backend/parser/parse_collate.c) · [PostgreSQL 索引规则](https://raw.githubusercontent.com/postgres/postgres/REL_18_6/src/backend/optimizer/path/indxpath.c) · [SQLite 比较](https://raw.githubusercontent.com/sqlite/sqlite/master/src/expr.c) · [DuckDB 比较绑定](https://raw.githubusercontent.com/duckdb/duckdb/main/src/planner/binder/expression/bind_comparison_expression.cpp)

本项目保留 `WHERE` 中的完整比较，先解析规则身份，再把所选规则用于文本比较。普通筛选支持内置规则和现有 libc 自定义规则，包括用 schema 限定的名称。规则的名称和它实际使用的语言设置分别处理。这样，两个都使用 `C` 设置的不同规则仍可识别为冲突。[测试报告](test-report.md#explicit-collation-filter-20261121)

## 2026-11-21 · 比较同一行的两个列值

PostgreSQL 18.6 检查索引条件中另一侧是否也引用了当前表，用有符号 64 位整数直接比较 `BIGINT`。SQLite 记录比较两侧分别引用了哪些表，用这些信息判断条件能否作为索引查找。DuckDB 先绑定两个操作数，再确定它们的比较类型。[PostgreSQL 索引条件](https://raw.githubusercontent.com/postgres/postgres/REL_18_6/src/backend/optimizer/path/indxpath.c) · [PostgreSQL BIGINT 比较](https://raw.githubusercontent.com/postgres/postgres/REL_18_6/src/backend/utils/adt/int8.c) · [SQLite 筛选分析](https://raw.githubusercontent.com/sqlite/sqlite/master/src/whereexpr.c) · [DuckDB 比较绑定](https://raw.githubusercontent.com/duckdb/duckdb/main/src/planner/binder/expression/bind_comparison_expression.cpp)

本项目保留普通查询中列引用的含义。`id = peer_id` 逐行比较，`id = 7` 仍可通过 `id` 的索引查找。当比较两侧是支持的有符号整数列，或使用相同普通比较规则的 `TEXT` 列时，执行前确定两列的位置，每行只读取这两个值进行比较。[测试报告](test-report.md#same-row-select-20261121) · [性能报告](performance-report-2026-10-30.md#same-row-select-cost-20261121)

## 2026-11-21 · 查询区分数字和带引号的列名

PostgreSQL 18.6 分别处理列引用和常量。SQLite 以表达式节点识别筛选条件实际引用的列。DuckDB 把解析出的列名绑定到当前查询的输入。本项目在普通筛选条件中保留解析得到的右侧含义。数字可以作为索引键。双引号列名保留完整的列对列比较，由运行时读取两个值并按实际类型比较。确定操作数形状和确定字面量类型时可复用同一次解析。[PostgreSQL 表达式分析](https://raw.githubusercontent.com/postgres/postgres/REL_18_6/src/backend/parser/parse_expr.c) · [SQLite 筛选分析](https://raw.githubusercontent.com/sqlite/sqlite/master/src/whereexpr.c) · [DuckDB 列绑定](https://raw.githubusercontent.com/duckdb/duckdb/main/src/planner/binder/expression/bind_columnref_expression.cpp) · [本项目验证](test-report.md#narrow-select-20261121)

## 2026-11-21 · 删除时筛选记录并保留数字常量

PostgreSQL 18.6 将筛选后的行交给删除步骤，并在并发事务已更新该行时按需要重新检查。SQLite 根据查询和约束选择在扫描中直接删行，或先收集标识再删除。DuckDB 把筛选放在删行节点之前。本项目继续先收集候选行，然后加锁并执行删除。对受测有符号整数等值条件，可在首次扫描时借用已经读取的空值信息，省去按行重复查找。[PostgreSQL 删除执行](https://raw.githubusercontent.com/postgres/postgres/REL_18_6/src/backend/executor/nodeModifyTable.c) · [SQLite 删除执行](https://raw.githubusercontent.com/sqlite/sqlite/master/src/delete.c) · [DuckDB 删除绑定](https://raw.githubusercontent.com/duckdb/duckdb/main/src/planner/binder/statement/bind_delete.cpp)

数字常量通过筛选步骤时保留为数值，避免 `id = 7` 被误当成 `id = "7"`。首次筛选和等待其他事务后的重查都已核对。当时显式 `RESTRICT` 阻止删除时返回 `23503`。现在对保留了动作名称的定义[返回 `23001`](#incoming-keys-20261226)。[本项目验证](test-report.md#narrow-delete-20261121) · [PostgreSQL 外键错误](https://raw.githubusercontent.com/postgres/postgres/REL_18_6/src/backend/utils/adt/ri_triggers.c)

## 2026-11-21 · 更新时筛选记录，查询时复用列类型

PostgreSQL 18.6 的扫描节点先检查条件，再把匹配记录交给后续步骤。SQLite 用 `WHERE` 扫描逻辑生成要更新的记录。DuckDB 先绑定实际目标表，将条件作为筛选步骤放在更新之前。本项目在受支持的普通整数等值更新中也先筛选，可以省去重新读取明显不匹配的整行。原 SQL 比较仍负责最终决定，并在并发修改后对锁定的新行重新检查。[PostgreSQL 扫描](https://raw.githubusercontent.com/postgres/postgres/REL_18_6/src/include/executor/execScan.h) · [SQLite 更新](https://raw.githubusercontent.com/sqlite/sqlite/master/src/update.c) · [DuckDB 更新绑定](https://raw.githubusercontent.com/duckdb/duckdb/main/src/planner/binder/statement/bind_update.cpp)

PostgreSQL 把已打开的表登记在本次执行的数据结构里供后续步骤使用，`LIMIT` 也会在取够后停止向子节点取行。本项目的普通表 `LIMIT 1` 本来就会停止读行。这轮省去的是查询为直接列引用准备输出时，重复初始化函数类型推断的工作。[PostgreSQL 表绑定](https://raw.githubusercontent.com/postgres/postgres/REL_18_6/src/backend/executor/execUtils.c) · [PostgreSQL LIMIT](https://raw.githubusercontent.com/postgres/postgres/REL_18_6/src/backend/executor/nodeLimit.c)

## 2026-11-20 · 普通表支持更多列

PostgreSQL 18.6 规定表最多 1,600 列，实际还受行大小限制，并用行头的位图区分空值。SQLite 默认最多 2,000 列，也提醒宽列声明可能增加语句准备成本。DuckDB 的列式存储把同一列的值放在一起，并用单独的位图记录空值。本项目把内存里的表定义改为按实际列数保存，沿用原有的磁盘定义和空值位图。普通表的列数上限可到 1,600，某些列组合仍受固定字段占用和单页行宽约束。[PostgreSQL 限制](https://www.postgresql.org/docs/18/limits.html) · [PostgreSQL 行头定义](https://raw.githubusercontent.com/postgres/postgres/REL_18_6/src/include/access/htup_details.h) · [SQLite 限制](https://sqlite.org/limits.html) · [DuckDB 列式数据](https://duckdb.org/docs/2.0/clients/c/vector) · [本项目验证](test-report.md#wide-table-20261120)

## 2026-11-20 · 重复查看两表连接计划

PostgreSQL 18.6 的 `EXPLAIN` 把已分析的查询交给规划器，随后按选项决定是否执行计划。SQLite 为 `SELECT` 解析表和列名，补充类型后再生成指令。DuckDB 的计划提取也把解析结果交给规划器，再由优化器处理。本项目在构建旧式两表连接计划时复用本次已核验的表结构。普通 `EXPLAIN` 命中缓存时可直接返回已有结果，表和连接列仍按实际引用重新核验。[PostgreSQL 计划生成](https://raw.githubusercontent.com/postgres/postgres/REL_18_6/src/backend/commands/explain.c) · [SQLite 的 SELECT 准备](https://raw.githubusercontent.com/sqlite/sqlite/master/src/select.c) · [DuckDB 计划提取](https://raw.githubusercontent.com/duckdb/duckdb/main/src/main/client_context.cpp) · [实测结果](test-report.md#legacy-join-explain-reuse-20261120)

## 2026-11-20 · 查看带筛选或分页的整数等值连接

PostgreSQL 18.6 先规划查询，只有 `EXPLAIN ANALYZE` 才运行查询以取得实际行数等指标。DuckDB 让被分析的计划正常执行，再由性能统计模块生成报告。SQLite 的 `EXPLAIN QUERY PLAN` 主要展示计划结构和索引选择。本项目让受支持的整数等值连接在普通查询和 `EXPLAIN` 中使用同一计划构建器。加入 `ANALYZE` 后，报告真实执行过的节点行数。[PostgreSQL 执行计划](https://www.postgresql.org/docs/18/sql-explain.html) · [DuckDB 执行报告](https://raw.githubusercontent.com/duckdb/duckdb/main/src/execution/operator/helper/physical_explain_analyze.cpp) · [SQLite 查询计划](https://sqlite.org/eqp.html) · [本项目验证](test-report.md#integer-join-explain-20261120)

## 2026-11-20 · 按连续整数键直接找到连接记录

PostgreSQL 18.6 为归并连接估算成本时，可以利用输入已有的顺序。SQLite 对按 `rowid` 排序的查询也可以沿原有顺序读取，包括反向读取。DuckDB 的连接执行器在单整数键的值域足够小、键无重复时，可以按键计算数组位置。本项目在已有连接扫描上验证另一种情况。右侧整批键按读取顺序连续递增或递减时，编号之差就是缓存中的位置，额外空间只需存下起点、方向和行数。[PostgreSQL 归并连接规划](https://raw.githubusercontent.com/postgres/postgres/REL_18_6/src/backend/optimizer/path/joinpath.c) · [SQLite 查询规划](https://sqlite.org/queryplanner.html#sorting_by_rowid) · [DuckDB 整数键连接](https://github.com/duckdb/duckdb/blob/main/src/execution/operator/join/perfect_hash_join_executor.cpp) · [本项目实测](test-report.md#integer-join-direct-20261120)

## 2026-11-20 · 减少整数等值连接的重复比较

PostgreSQL 的哈希连接会先建立右侧的哈希表，之后按左侧的键查找候选行。右连接和全连接还要补回没有匹配的右侧行。DuckDB 的哈希连接也将建立查找表、查找候选和读取未匹配行分成不同阶段，内存不足时还可分批处理。SQLite 发现同一侧会被反复查找时，可以为当前语句建立临时索引。[PostgreSQL 哈希连接](https://raw.githubusercontent.com/postgres/postgres/REL_18_6/src/backend/executor/nodeHashjoin.c) · [DuckDB 哈希连接](https://github.com/duckdb/duckdb/blob/main/src/execution/operator/join/physical_hash_join.cpp) · [SQLite 临时索引](https://sqlite.org/optoverview.html#automatic_query_time_indexes)

本项目利用连接已有的右侧记录。第一次扫描读到末尾后，下一次查找才按整数键和原行号建立有序索引。候选仍由原连接条件确认。索引受 `work_mem` 限制，输出一小批就停止的查询也能保持原来的读取顺序。

## 2026-11-20 · 连接或子查询中的表继承

PostgreSQL 将是否读取后代保存在每次表引用的解析结果上。两次引用同一张表时，可以只给其中一次加 `ONLY`。连接和子查询的规划器据各自的表引用展开后代。本项目也按单次表引用使用继承扫描，并在相关子查询重用扫描时更新其外层行。[PostgreSQL 表引用语法](https://raw.githubusercontent.com/postgres/postgres/REL_18_6/src/backend/parser/gram.y) · [PostgreSQL 绑定](https://raw.githubusercontent.com/postgres/postgres/REL_18_6/src/backend/parser/parse_relation.c)

SQLite 根据查询形状选择展开 `FROM` 子查询、保存临时结果，或逐行向外层查询提供数据。DuckDB 会把相关子查询转换成其他关系运算，例如连接和汇总，以减少对同一份数据的反复扫描。本项目这轮复用了现有的子查询执行和关联参数绑定，查询仍可能为多条外层记录重复扫描。[SQLite 子查询优化](https://sqlite.org/optoverview.html#subquery_co_routines) · [DuckDB 相关子查询](https://duckdb.org/2023/05/26/correlated-subqueries-in-sql)

## 2026-11-20 · 查询有多层继承的表

PostgreSQL 18.6 在规划时找出父表和所有后代，为每张表加锁。同一张后代表经由多条继承路径找到时，只加入一次。各表的列顺序可以不同，规划器按列名找到对应列，再检查类型、类型修饰值和排序规则。`ONLY` 则把读取范围限定在指定的表。[PostgreSQL 继承说明](https://www.postgresql.org/docs/18/ddl-inherit.html) · [查找后代表](https://raw.githubusercontent.com/postgres/postgres/REL_18_6/src/backend/catalog/pg_inherits.c) · [列对应关系](https://raw.githubusercontent.com/postgres/postgres/REL_18_6/src/backend/optimizer/util/appendinfo.c)

SQLite 的 `UNION ALL` 也会合并多个查询结果，由末尾的 `ORDER BY` 和 `LIMIT` 处理完整结果。DuckDB 的 `UNION ALL BY NAME` 支持按列名合并显式指定的输入。本项目的普通继承查询从继承关系确定输入，按父表定义读取各表，再对合并结果执行查询的筛选、汇总、排序和分页。[SQLite SELECT](https://sqlite.org/lang_select.html#compound_select_statements) · [DuckDB 按列名合并](https://duckdb.org/2025/01/10/union-by-name)

## 2026-11-20 · 字符串函数接收完整表达式

PostgreSQL 18.6 会先检查和化简参数。选中的函数声明为严格函数、且某个参数已知为 `NULL` 时，可把调用化简为同类型的 `NULL`。从数据行读到的空值则属于执行阶段，其他参数已按顺序求值。SQLite 的函数语法也接收表达式，DuckDB 提供同名的文本函数。本项目用完整查询的解析结果执行普通单表投影，并在执行前检查所选函数的声明和常量参数。三套数据库的类型选择和副作用仍应分别验证。[PostgreSQL 常量化简](https://raw.githubusercontent.com/postgres/postgres/REL_18_6/src/backend/optimizer/util/clauses.c) · [PostgreSQL 参数求值](https://raw.githubusercontent.com/postgres/postgres/REL_18_6/src/backend/executor/execExpr.c) · [SQLite 表达式语法](https://sqlite.org/lang_expr.html) · [DuckDB 字符串函数](https://duckdb.org/docs/stable/sql/functions/text.html) · [对照结果](test-report.md#scalar-string-arguments-20261120)

## 2026-11-20 · 建表恢复记录的清理可以重试

PostgreSQL 18.6 按物理关系标识登记事务结束时要删除的文件。它的磁盘管理实现还区分立即删除和检查点后删除的文件。SQLite 的回滚日志模式先同步修改后的数据，再删除回滚日志。DuckDB 把目录变更纳入事务。本项目的建表撤销记录由多个文件组成。先把清理凭据同步到数据库目录，再逐项删除用过的记录，下一次启动就能识别剩余文件。[PostgreSQL 关系文件](https://raw.githubusercontent.com/postgres/postgres/REL_18_6/src/backend/catalog/storage.c) · [PostgreSQL 文件清理](https://raw.githubusercontent.com/postgres/postgres/REL_18_6/src/backend/storage/smgr/md.c) · [SQLite 回滚日志](https://www.sqlite.org/atomiccommit.html) · [DuckDB 事务](https://duckdb.org/2024/09/25/changing-data-with-confidence-and-acid) · [本项目测试](test-report.md#create-undo-cleanup-20261120)

## 2026-11-20 · 外部表空间暂时不可用时的建表恢复

PostgreSQL 18 的外部表空间与主数据目录一起构成数据库实例。在 PostgreSQL 18.6 实测中，崩溃后能查询已提交表，也能重用未提交的表名。前两次重启后旧文件仍在，同名新表分配了另一个文件编号。本项目按表名组织文件。启动先确认待清理的外部目录可用，核对新表的物理编号并同步文件删除，再移除表定义。目录恢复可用后才能继续清理。[PostgreSQL 表空间](https://www.postgresql.org/docs/18/manage-ag-tablespaces.html) · [两套系统的实测](test-report.md#external-create-recovery-20261120)

## 2026-11-20 · 撤销事务里新建的表

PostgreSQL 18.6 以关系标识登记需要随事务撤销的文件，并按子事务归属处理保存点。SQLite 的回滚日志保存修改前的数据页。DuckDB 将表结构变更纳入事务。本项目在普通建表前保存受影响的目录文件，并登记新表的物理编号。启动在处理后续整库备份后撤销早先的新表，其他行修改继续由现有日志恢复处理。持有同一数据库的目录写入锁会增加并发建表期间的等待或锁冲突。[PostgreSQL 存储回滚](https://raw.githubusercontent.com/postgres/postgres/REL_18_6/src/backend/catalog/storage.c) · [SQLite 回滚日志](https://www.sqlite.org/atomiccommit.html) · [DuckDB 事务](https://duckdb.org/2024/09/25/changing-data-with-confidence-and-acid) · [恢复验证](test-report.md#ordinary-create-durable-undo-20261120)

## 2026-11-20 · 表清单更名后的目录同步

PostgreSQL 18.6 的 `durable_rename` 把写入文件和同步父目录作为持久更名的不同步骤。SQLite 的回滚日志模式先确保数据落盘，再删除日志以结束事务。DuckDB 的表结构变更可以随事务撤销。本项目的表清单已完成文件写入和更名时，才会在目录同步失败后重试。这一步用于确认清单已落盘。撤销整条建表语句还需要记录事务私有文件和目录变更。[PostgreSQL 18.6 文件同步](https://raw.githubusercontent.com/postgres/postgres/REL_18_6/src/common/file_utils.c) · [SQLite 回滚日志](https://sqlite.org/atomiccommit.html) · [DuckDB 事务](https://duckdb.org/2024/09/25/changing-data-with-confidence-and-acid) · [本项目测试](test-report.md#table-list-directory-sync-20261120)

## 2026-11-20 · 普通建表的文件写入与事务撤销

PostgreSQL 18.6 用物理关系编号登记事务中创建的文件，撤销动作随子事务层级管理。SQLite 在回滚日志模式中先保存将要改写的数据页，再写入数据库文件。DuckDB 把表结构变更纳入事务，可以随事务回滚。本项目先让新表的物理编号和完整定义同时落盘，为恢复时核对归属提供依据。显式事务仍需要记录并撤销整次建表的后续文件和目录变更。[PostgreSQL 18.6 关系文件](https://raw.githubusercontent.com/postgres/postgres/REL_18_6/src/backend/catalog/storage.c) · [SQLite 回滚日志](https://sqlite.org/atomiccommit.html) · [DuckDB 事务](https://duckdb.org/2024/09/25/changing-data-with-confidence-and-acid) · [实际对照](test-report.md#create-schema-publication-20261120)

## 2026-11-20 · 验证时间点恢复的归档输入

PostgreSQL 使用时间线历史文件判断混合归档中的日志属于哪个恢复分支。SQLite 的在线备份提供一致的数据文件快照。DuckDB 的检查点将日志同步到数据库文件。本项目按基础备份选中的时间线合并外部归档，在独立目录核对连续性和重叠字节，再发布恢复后的目录。完整的时间线历史选择以及更多恢复目标仍待实现。[PostgreSQL 时间线](https://www.postgresql.org/docs/18/continuous-archiving.html#BACKUP-TIMELINES) · [SQLite 在线备份](https://sqlite.org/backup.html) · [DuckDB 检查点](https://duckdb.org/docs/2.0/sql/statements/checkpoint) · [本项目恢复验证](test-report.md#pitr-stage-archive-20261120)

## 2026-11-19 · 从活动日志与归档判定事务结果

PostgreSQL 的连续归档恢复需要保留从备份开始的连续 WAL 段。本项目在普通启动时，也要从活动日志与归档核对遗留事务备份的提交结果。新版继续读过切换段产生的填充，归档回收后则验证备份末段的重叠字节和所需记录链。对旧版生成的部分活动日志，可按物理顺序继续读到最后一条有效记录。当轮尚未完成完整的时间线历史选择和普通建表的持久撤销。[PostgreSQL 18 连续归档](https://www.postgresql.org/docs/18/continuous-archiving.html) · [本项目验证](test-report.md#wal-switch-terminal-recovery-20261119)

SQLite 用每个日志页记录的版本标记和累积校验和区分有效记录与上次检查点留下的内容。DuckDB 的检查点会把日志内容同步到数据库文件，并协调正在运行的事务。本次采用的是本项目自己的段和记录格式。[SQLite 日志文件格式](https://www.sqlite.org/fileformat2.html#the_write_ahead_log) · [DuckDB 检查点](https://duckdb.org/docs/2.0/sql/statements/checkpoint)

## 2026-11-19 · 建表时先检查是否需要写入

PostgreSQL 先解析创建表的命名空间，`IF NOT EXISTS` 遇到已存在的关系就发提示并返回。SQLite 和 DuckDB 也允许用这个选项跳过已存在的表。本项目把自动提交普通建表的事务备份移到检查之后，避免为跳过或无效的语句复制已有数据。这一轮实际创建新表仍使用整库事务备份。[PostgreSQL 18.6 创建检查](https://raw.githubusercontent.com/postgres/postgres/REL_18_6/src/backend/parser/parse_utilcmd.c#L170-L202) · [SQLite 建表](https://www.sqlite.org/lang_createtable.html) · [DuckDB 建表](https://duckdb.org/docs/2.0/sql/statements/create_table#if-not-exists) · [实测结果](performance-report-2026-10-30.md#create-validate-before-backup-cost-20261119)

## 2026-11-19 · 未提交建表与崩溃恢复

PostgreSQL 18.6 的受测事务先改写已有表，再建两张表。崩溃后，原有表恢复到已提交状态，两张新表均不可见。PostgreSQL 为持久关系写入物理创建日志，并在事务中按关系身份登记待清理文件。SQLite 将结构定义保存在 `sqlite_schema`，建表走写事务。DuckDB 的事务也隔离未提交修改，并在回滚时撤销修改。[PostgreSQL 关系存储](https://raw.githubusercontent.com/postgres/postgres/REL_18_6/src/backend/catalog/storage.c) · [SQLite 事务](https://www.sqlite.org/lang_transaction.html) · [SQLite 结构目录](https://www.sqlite.org/schematab.html) · [DuckDB 事务](https://duckdb.org/docs/2.0/sql/statements/transactions)

本项目复现了普通建表在崩溃后留下空表的问题。整库复制原型通过了新表清理测试，成功建表的额外代价过高，未合入。后续的关系级恢复需要能验证目录项和文件属于哪一次建表，并在跨越提交、回滚到保存点、日志回收和同名重建时保留这一证据。[行为对照](test-report.md#ddl-image-sequence-recovery-20261119) · [原型性能](performance-report-2026-10-30.md#ordinary-create-recovery-cost-20261119)

当前的表、列、默认值和依赖记录分别写入文件。进程可能在只写完部分文件时中断。按新表撤销前，需要在写入前记录物理表和目录对象的身份，恢复时按身份清理已经写出的部分。回滚到保存点还需要记录每张表各自的撤销结果，因为外层事务之后仍可以提交。[实现入口](../src/commands/DdlExecutor.cpp) · [目录写入](../src/catalog/catalog.cpp)

## 2026-11-19 · 临时表与崩溃恢复

PostgreSQL 将临时表数据文件绑定到会话，持久表的数据页才进入通常的 WAL 路径。重启回收遗留文件，临时命名空间也有独立的清理过程。本项目现有日志可包含临时表页镜像，恢复时借助创建记录核对其归属并跳过该页，普通表继续按物理关系编号恢复。两边受测的结果包括已提交普通表数据仍可读取，失效会话的临时表消失，表名可以重新使用。[PostgreSQL 存储创建](https://raw.githubusercontent.com/postgres/postgres/REL_18_6/src/backend/catalog/storage.c) · [PostgreSQL 临时命名空间](https://raw.githubusercontent.com/postgres/postgres/REL_18_6/src/backend/catalog/namespace.c) · [本项目验证](test-report.md#temporary-table-crash-recovery-20261119)

## 2026-11-19 · 为后续更新预留页内空间

PostgreSQL 和本项目现在都能在普通堆表建表时指定 `FILLFACTOR`，默认值为 100。受测的合法值、越界值、重复设置和跳过已有表的结果一致。PostgreSQL 保存通用关系选项并从 `pg_class.reloptions` 公开；本项目将填充比例保存在表的参数文件里供存储层读取，目录查询和其他表级选项仍有缺口。[PostgreSQL 18 文档](https://www.postgresql.org/docs/18/sql-createtable.html) · [本项目对照](test-report.md#create-table-fillfactor-20261119)

## 2026-11-19 · 插入记录时怎样查找空位

PostgreSQL 优先尝试上次插入的页，再从分层空闲空间映射取候选，或者在缺少线索时尝试尾页。锁住页后会再次确认实际空间，淘汰不合适的候选时可更新映射。本项目的空闲空间记录按页保存百分比，先尝试最多两条推荐和尾页，然后回退到原有逐页查找。分层搜索、上次插入页缓存和批量写入的缓冲区策略仍有差距。[PostgreSQL 选页源码](https://raw.githubusercontent.com/postgres/postgres/REL_18_6/src/backend/access/heap/hio.c) · [空闲空间源码](https://raw.githubusercontent.com/postgres/postgres/REL_18_6/src/backend/storage/freespace/freespace.c) · [本项目验证](test-report.md#insert-page-choice-20261119)

## 2026-11-19 · 更新后的新版本写到哪里

PostgreSQL 和本项目都可优先使用原页，并利用空闲空间记录选择其他页。本项目的空闲空间记录仍是按页保存的百分比，推荐失效时回退扫描。PostgreSQL 的分层空闲空间搜索、选择性跳过索引写入和版本链清理仍有差距。[PostgreSQL 选页实现](https://raw.githubusercontent.com/postgres/postgres/REL_18_6/src/backend/access/heap/hio.c) · [PostgreSQL 更新实现](https://raw.githubusercontent.com/postgres/postgres/REL_18_6/src/backend/access/heap/heapam.c) · [本项目测试](test-report.md#update-version-placement-20261119)

## 2026-11-19 · 并发修改同一行时怎样处理

在 `READ COMMITTED` 下，PostgreSQL 先按语句开始时能看到的数据寻找目标行。遇到其他事务正在修改的行时，它等该事务结束，并对最新版本重查条件。较强隔离级别下，另一事务已经提交的修改会导致 `40001`。PostgreSQL 的 `EvalPlanQual` 还能重新检查连接等更复杂的执行计划。[PostgreSQL 隔离级别](https://www.postgresql.org/docs/18/transaction-iso.html) · [PostgreSQL 18.6 修改执行器](https://raw.githubusercontent.com/postgres/postgres/REL_18_6/src/backend/executor/nodeModifyTable.c)

SQLite 同时只允许一个写事务。在 WAL 模式下，持有旧快照的读事务尝试升级为写事务时，会收到 `SQLITE_BUSY_SNAPSHOT`。DuckDB 1.4 允许不同线程同时写不同的行，两个线程修改同一行时，后一个操作收到冲突错误。[SQLite 隔离说明](https://www.sqlite.org/isolation.html) · [DuckDB 1.4 并发说明](https://duckdb.org/docs/1.4/connect/concurrency)

项目采用 PostgreSQL 的语义处理所测普通写入，并扩展到使用类型绑定执行的 `UPDATE ... FROM` 和 `DELETE ... USING`。两个数据库都用原先匹配的来源记录重查新目标值。项目的旧版退回路径、完整的执行计划重查、分区行移动和锁级别仍待补齐。[普通写入验证](test-report.md#same-row-writes-20261119) · [带来源表的对照](test-report.md#joined-row-writes-20261119)

## 2026-11-19 · 用主键找要更新或删除的行

PostgreSQL 可以从执行计划的索引扫描取得要修改的行。项目现在可借单列整数主键索引直接定位部分 `UPDATE` 和 `DELETE` 的目标。旧快照、索引未命中及复杂条件仍走表扫描。[PostgreSQL 修改执行器](https://raw.githubusercontent.com/postgres/postgres/REL_18_6/src/backend/executor/nodeModifyTable.c) · [测试报告](test-report.md#integer-primary-key-mutation-20261119)

项目把这种查找扩展到带来源表的常见写入。受测的整数主键命中可以绕开与目标无关的数据页。受测主键未命中时，项目仍扫描目标并计算来源，而 PostgreSQL 18.6 的对照语句省去了来源计算。面向连接的通用计划选择仍有差距。[PostgreSQL 执行计划](https://www.postgresql.org/docs/18/using-explain.html) · [对照结果](test-report.md#joined-primary-key-target-20261119)

## 2026-11-19 · 分区表统计和重写参数

两边的父表统计进度都按已完成分区数以及当前分区的采样页数报告。PostgreSQL 可报告当前分区的表编号，默认还会继续更新各个子表自己的统计。项目当前支持父表管理的物理分区，单独的子表编号和统计仍待实现。两边都拒绝指定正数并行工作数的 `VACUUM FULL`，允许 `PARALLEL 0`。[PostgreSQL 进度字段](https://www.postgresql.org/docs/18/progress-reporting.html) · [实测范围](test-report.md#partition-analyze-vacuum-parallel-20261119)

## 2026-11-19 · 重写表时怎样找空位

PostgreSQL 18.6 的堆重写会在当前页填入记录，达到页空间限制后按页批量提交并切到下一页。项目重写保留原有的放置规则，使用内存里的可用空间记录直接找到第一个够用的页，因此还能回填较早的页。两边都在重写时避开从头查找每个可能的页。文件格式和页空间策略各有不同。[PostgreSQL 堆重写实现](https://raw.githubusercontent.com/postgres/postgres/REL_18_6/src/backend/access/heap/rewriteheap.c)

## 2026-11-19 · 三个表维护进度视图

PostgreSQL 18.6 和本项目都把 `VACUUM FULL` 进度放在 `pg_stat_progress_cluster` 中。普通清理和统计更新各有自己的视图。项目按实际页和已写入的行计数，表编号来自目录。数据库编号、分区统计、限速等待时间、自动维护进程和视图组合查询仍有差距。[PostgreSQL 进度说明](https://www.postgresql.org/docs/18/progress-reporting.html) · [本项目用法](MANUAL.md#查看表维护进度)

## 2026-11-19 · 指定要分析的列

PostgreSQL 18.6 和本项目都支持在 `ANALYZE` 或 `VACUUM (ANALYZE)` 的表名后指定列。共同检查覆盖按列刷新、多表、重复和缺失列、带引号的列名，以及重写后继续读取未选列的统计。采样实现、统计类型覆盖、继承统计和命令进度视图仍有差距。[PostgreSQL ANALYZE](https://www.postgresql.org/docs/18/sql-analyze.html) · [本项目验证](test-report.md#vacuum-target-columns-20261119)

## 2026-11-19 · 默认重写同时整理主表和长值

PostgreSQL 18.6 默认在一次事务中替换主表、长值附表及其索引。本项目现在也能用同一条 `VACUUM FULL` 重写主表和已有的长值存储。两边都用带实际删除记录的样本验证了文件缩小、剩余值和索引查找。文件格式、维护统计、带列清单的 `VACUUM` 和跨重写时间点恢复仍有差距。[PostgreSQL 重写实现](https://raw.githubusercontent.com/postgres/postgres/REL_18_6/src/backend/commands/cluster.c) · [本项目验证](test-report.md#vacuum-combined-full-20261119)

## 2026-11-18 · 可分别清理主表和长值

与 PostgreSQL 18.6 一样，普通 `VACUUM` 可分别指定主表和长值清理。`ANALYZE` 可以独立运行。两者也都支持用 `VACUUM (FULL, PROCESS_MAIN FALSE)` 只重写长值数据和索引。本项目使用自己的文件格式和恢复记录。带列清单的 `VACUUM`、完整的长值重写历史回放和 PostgreSQL 的维护统计仍有差距。[PostgreSQL VACUUM](https://www.postgresql.org/docs/18/sql-vacuum.html) · [本项目验证](test-report.md#vacuum-toast-full-20261118)

## 2026-11-18 · 普通清理和长值

PostgreSQL 从关系目录确定是否需要清理长值附表。本项目先确认自己的长值文件存在并含数据页，再扫描主表来确定哪些值被引用。这个改进覆盖无外置长值的情况。列的存储方式、压缩算法和可见性范围仍有差距。[PostgreSQL 清理实现](https://raw.githubusercontent.com/postgres/postgres/REL_18_6/src/backend/commands/vacuum.c) · [本项目测试](test-report.md#vacuum-empty-toast-20261118)

## 2026-11-18 · 重写后的 BRIN 摘要

PostgreSQL 的 `VACUUM FULL` 用新文件重写表并重建关联索引。本项目已修复该操作完成后 BRIN 仍指向旧表标识的问题。BRIN 使用项目自己的文件格式，自动摘要和完整的索引维护仍有差距。[PostgreSQL 表重写代码](https://raw.githubusercontent.com/postgres/postgres/REL_18_6/src/backend/commands/cluster.c) · [本项目测试](test-report.md#brin-vacuum-full-generation-20261118)

PostgreSQL 18.6 可以清除单个范围的摘要、补建单个范围的摘要，或补建所有缺少的摘要。52 次参考操作覆盖了重复调用、追加数据和事务回滚。去掉一个摘要后，查询仍会读取该范围里的数据页。本项目目前重建整份摘要。要实现按范围维护，需要区分「没有摘要，必须读取原数据」和「该范围确实没有行」。[PostgreSQL BRIN 维护](https://www.postgresql.org/docs/18/brin.html#BRIN-OPERATION) · [维护函数](https://www.postgresql.org/docs/18/functions-admin.html#FUNCTIONS-ADMIN-INDEX)

## 2026-11-18 · 写入时查找要维护的索引

PostgreSQL 从系统目录取得索引清单，并通过关系缓存复用清单。本项目现在为五种索引共用一次目录遍历。文件名仍参与识别索引，统一的索引目录与逐行维护是后续差距。[PostgreSQL 18.6 关系缓存](https://raw.githubusercontent.com/postgres/postgres/REL_18_6/src/backend/utils/cache/relcache.c) · [本项目测试](test-report.md#specialized-index-discovery-20261118)

## 2026-11-18 · 整数主键按索引顺序分页

PostgreSQL 可以按数值顺序读 B 树并在取够行时结束。本项目在默认表空间的普通单列整数主键索引上也支持这一行为。范围条件由同一整数主键与整数字面量或这次传入的非空有符号整数参数组成时，项目可以按范围定位起点。实际取得有序主键页后，可保留输入顺序，仍会读取和验证这些行。复合键、通用代价选择以及部分未声明参数类型的协议行为仍有差距。[按参数定位](test-report.md#prepared-integer-primary-key-range-20261118) · [复用索引顺序](test-report.md#presorted-integer-primary-key-page-20261118)

PostgreSQL 的有序索引扫描可以在读取行后检查额外的筛选条件，再用 `LIMIT` 控制返回行数。本项目已支持其中直接检查普通整数、布尔和文本列是否为 NULL 的用法。通用筛选表达式和索引选择仍有差距。[测试范围](test-report.md#integer-primary-key-null-filter-20261118) · [性能报告](performance-report-2026-10-30.md#integer-primary-key-null-filter-cost-20261118)

## 2026-11-18 · 排序后计算查询结果

PostgreSQL 可以按索引顺序读取，也可以先扫描再排序。实测中，走索引时会按需转换数组，普通堆表排序会先做简单转换，较昂贵的转换可放在排序之后。该批改善了项目版的取行行为。[测试范围](test-report.md#ordered-projection-20261118) · [实际性能](performance-report-2026-10-30.md#ordered-projection-cost-20261118) · [随后实现的整数主键分页](test-report.md#integer-primary-key-page-20261118)

## 2026-11-18 · 从包含联接的子查询写入

补齐所测普通嵌套 `INSERT … SELECT`，旧版通过 260 项，新版与 PostgreSQL 18.6 均通过 273 项。覆盖多层子查询、数组域、有限取数、延迟错误、重新绑定参数及崩溃恢复。写入性能比较项目新旧版本。视图、带 `WITH` 的写入和集合查询的完整组合仍待验证。[测试范围](test-report.md#nested-insert-20261118) · [性能报告](performance-report-2026-10-30.md#nested-insert-cost-20261118)

## 2026-11-18 · 按整数数组查找联接行

这一批核对重复匹配、不同数组值落入同一查找位置、有限取数和崩溃恢复。PostgreSQL 18.6 作为结果对照，查询耗时比较本项目的新旧版本。通用哈希联接和超出内存后的磁盘分批执行仍有差距。[测试范围](test-report.md#array-lookup-20261118) · [实际性能](performance-report-2026-10-30.md#array-lookup-cost-20261118)

## 2026-11-18 · 整数数组联接与带域类型的空值

新对照覆盖三种整数数组、重复匹配、不同形状和下界、空值、多个联接键和取数顺序，并验证普通同域空值写入。PostgreSQL 18.6 与当时的项目版均通过 218 项。需要先排序的来源仍有已知差异。[正反向测试](test-report.md#integer-array-join-20261118) · [实际性能](performance-report-2026-10-30.md#integer-array-join-cost-20261118) · [嵌套写入后续修复](test-report.md#nested-insert-20261118)

## 2026-11-18 · 用数组列连接表

新增 128 项对照，旧版通过 69 项，新版与 PostgreSQL 18.6 全部通过。覆盖四种联接、类型和字段来源、数组长度限制，以及相同或不同域的查询写入。不同基础类型的数组需要先统一类型。独立的跨数组比较和部分 `JOIN ON` 转换仍有差距。外联接空值写入的后续结果见上节。[测试与剩余差距](test-report.md#array-using-20261118) · [实际性能](performance-report-2026-10-30.md#array-using-cost-20261118)

## 2026-11-18 · 派生表里的数组

所测派生查询和 `INSERT … SELECT` 保留了普通数组和数组域的实际类型、下界、引用编号与 NULL。原始 106 项对照从 58 项提高到 95 项，余下差异涉及 PostgreSQL 展开后多次执行的域检查、视图结果类型和视图写入。新增回归覆盖查询写入、数组排序和去重，两边均通过 149 项。[矩阵与剩余差距](test-report.md#derived-arrays-20261118) · [实际性能](performance-report-2026-10-30.md#derived-array-cost-20261118)

## 2026-11-18 · 内置数组的域支持

双方所测的 244 项读写和协议结果一致，覆盖默认值、约束、继承、显式转换、数组元素长度及回滚。PostgreSQL 可以修改已有数组域列和域约束，本项目对所测结构修改会返回 `0A000`。数组元素为域、触发器和 NULL 赋值规则仍有差距。派生表读写的后续结果见上节。原功能总账的 273 项状态保持。[矩阵和实际失败](test-report.md#array-domains-20261118)

本批与 PostgreSQL 对照正确性。耗时测量比较本项目的新旧版本，覆盖查询、插入、更新和建表。此前与 PostgreSQL 的速度倍率仍对应其原始的小表测试。[本批性能测量](performance-report-2026-10-30.md#array-domain-cost-20261118)

## 2026-11-17：引用字段的查询进展

类型和表引用的所测普通查询现在返回名称，引用数组排序、去重、临时表类型和父子表统一排序分页已有实际回归。新增 243 条协议检查在本项目与 PostgreSQL 18.6 上均通过，29 个选定 C++ 入口通过。完整对照仍发现继承 CAST 漏读子表、来源属性编号差异；当时的数组域建表和从视图 INSERT SELECT 返回不支持。两份完整诊断保留全部正向预期，原 273 项状态及用户暂缓范围不变。[测试结果与剩余差距](test-report.md#stored-reference-output-20261117)。

本次只比较项目新旧版本，没有重测与 PostgreSQL 的速度倍率。2,688 次实际 SQL 计时均保留并独立核对，六项比较都超过预设波动门槛，尚不能确认稳定提速或排除回退。[逐项性能结果](performance-report-2026-10-30.md#stored-reference-output-cost-20261117)。下文较早的倍率仅适用于其当时冻结的程序与工作负载。

## 2026-11-08：锁升级和两阶段事务的未完成差距

原生锁升级失败测试的 866 项断言中有 258 项失败，涉及旧锁保留和保存点恢复；这是测试断言数量，不是 SQL 或 PostgreSQL 对照结果。另在单一共享锁场景的 43 对分配注入中，原实现有 3 个故障点；独立进程锁抽样也观察到部分失败清理后无法取得锁，但其子探针未保存 syscall、errno 和原始 wait 状态。[测试范围和限制](test-report.md#native-lock-fault-review-20261108)。

两阶段锁交接的原生诊断在一次分配失败后观察到锁所有权交接不完整及进程锁继续阻塞；尚无该故障的 SQL PREPARE、WAL 或重启结果，不能推断持久化损坏。上述问题未修复，不能宣称事务锁行为达到 PostgreSQL；功能账目仍保持开放，R51 DROP DATABASE/cache contention 等用户暂缓范围不变。

## 2026-11-08：与 PostgreSQL 的小表查询对照

同机单连接的七项查询中，五项达到预设计时门槛：D43 耗时为 PostgreSQL 18.6 的 23.50～65.52 倍（各项三轮中位数）；另两项因 PostgreSQL CPU 批次过短而未计算倍率。测试仅覆盖指定的 64 行暖运行和常量查询，共享主机负载及前后基线漂移明显，不能外推为全库或生产负载倍率。[测试方法、逐项结果及限制](performance-report-2026-10-30.md#pg18-d43-cross-20261108)。

**当前查询差距：** 普通表零列投影可能漏发真实行，并受未选大字段故障影响；某些函数参数中的转义引号和拼接会产生错误成功值。所测写入及冷重启控制与 PostgreSQL 一致，不能将查询反例扩展为已证实的持久化错误。[测试与限制](test-report.md#zero-projection-argument-audit-20261108)。

在冻结基线的所测 `replace` 查询中，参数内的序列调用和除零错误被遗漏；实际 PostgreSQL 对照以及严格 UDF、CASE 和 COALESCE 的范围控制见[标量参数副作用对照](test-report.md#ordinary-scalar-effects-20261108)。该结果不能泛化为所有严格函数或所有执行路径，现有功能账目不变。

扩展到 89 条普通 SQL 和冷重启动作后，含页 pin 修复的冻结版本仍有 13 条语义差异，包括非 NULL 参数的序列副作用和一条动态 DDL 重入观察；所测写入及重启值与 PostgreSQL 一致。另在项目私有存储格式中，三个变长字段目录损坏样例虽有有效页校验和，查询仍返回错误成功值；这不是 PostgreSQL 磁盘格式对照，详见[损坏目录验证](test-report.md#row-variable-directory-corruption-20261108)。两项缺口均未修复。

## 2026-11-08：numeric 十进制对数

`ln`、`log` 和 `log10` 的 numeric 路径改为十进制计算，修复已复现的高精度错误值和默认值冷重启反例；浮点重载保留。最终 CMake 程序、选定 SQL／事务／冷重启与独立原语测试的范围见[测试报告](test-report.md#numeric-log-decimal-20261108)。Numeric 精度和 scale 仍各限 1000 位，部分错误诊断与 PostgreSQL 不同；长除数的所有舍入边界尚未证明完全一致。零列缺陷仍开放。

本次新旧性能对照在共享主机上波动较大，部分查询有变慢结果，后续复测也有正有负，不能宣称稳定提速或没有回退。[逐项结果与限制](performance-report-2026-10-30.md#numeric-log-cost-20261108)。

## 2026-11-08：内置函数签名缓存

内置函数的固定签名改为只读、进程生命周期的共享声明，避免在绑定和调用时反复创建；数组位置函数的参数相关签名仍逐次生成，同名函数覆盖和参数求值路径保持既有语义。选定回归与异常分配注入的范围见[测试报告](test-report.md#d43-signature-cache-20261108)。

在共享主机上，同项目新旧版本的 64 行查询中，部分函数有改善，但旧版自身漂移较大，不能据此宣称全库提速；逐项结果与限制见[性能报告](performance-report-2026-10-30.md#d43-signature-cache-20261108)。D43 的对数精度与零列缺陷当时仍未修复，详见测试报告。

**D40/D42/D43 的历史数据正确性问题：** 高精度 `ln`／`log` 可能返回错误成功值，并可通过 DEFAULT 写入、跨重启保留；零列查询可能漏发实际行，零列表部分读写也失败。D43 的零列反例和对数默认值冷重启问题均已复现；该段保留旧版实测；当前对数结果见上方，零列问题仍开放。详见[对数测试](test-report.md#numeric-log-gap-20261108)与[零列测试](test-report.md#zero-column-gap-20261108)。

## 2026-11-08：十进制指数与浮点函数类型

`exp(numeric)` 改用十进制计算，保留 PostgreSQL 18.6 的结果标度与中间舍入行为；`exp`、`ln`、`log` 和 `log10` 按参数类型区分 numeric 与 double precision 重载。此前 `exp(100::numeric)` 和 `exp(-40::integer)` 的错误结果可能被写入默认值，现有针对这些示例的查询及持久化回归用于防止再次发生。

实现参考 [PostgreSQL 18.6 numeric.c](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/utils/adt/numeric.c) 和 [float.c](https://github.com/postgres/postgres/blob/REL_18_6/src/backend/utils/adt/float.c)。[SQLite 数学函数](https://www.sqlite.org/lang_mathfunc.html)通常返回近似值，[DuckDB 的 exp 实现](https://github.com/duckdb/duckdb/blob/v1.5.6/extension/core_functions/scalar/math/numeric.cpp)使用 double；两者不能替代 PostgreSQL numeric 结果作为精度判据。

本项目 Numeric 的有效精度和 scale 仍各限 1000 位，部分 PostgreSQL 可计算的结果返回 `22003`；D40 的 `ln`／`log` 高精度数值路径存在差距（当前状态见上方），D39 的部分 binary Numeric 输入边界在 D40 尚未重新验证。有限测试不代表全面 PostgreSQL 兼容；六条简单 SQL 的新旧测量波动较大，部分变慢，不能宣称全库提速。详见[测试报告](test-report.md#d40-numeric-exp-20261108)及[性能报告](performance-report-2026-10-30.md#d40-numeric-exp-cost-20261108)。

## 2026-11-08：大数和超越函数差距（D39 历史）

本轮修复部分大 numeric 定点／`V` 格式在展示补零或移位时触及项目内部精度上限的问题；限定的模板与类型现在按十进制舍入。整数长除法改为复用局部余数缓冲区，减少反复分配；不改变 1000 位上限。`exp`／`ln`／`log` 不再把部分超出 double 范围的 numeric 静默当成零，精确的 10 的幂采用逐位验证和范围检查。无法精确支持的部分输入会明确返回 `22003`，不是 PostgreSQL 等价。

**D39 历史风险：** `exp(100::numeric)` 曾与 PostgreSQL 不同，某些 integer／float8 的极小 `exp` 曾错误返回零，这些值可作为默认值持久化。后续实现及当前限制见上方最新状态；D39 并未解决完整十进制超越函数、默认值来源或复杂格式模板。

D39 正常冻结候选的 61 个选定原生入口与 27 组既有协议对照通过，完整套件未运行。针对定点格式的每版本 1,365 个动作涵盖直接查询、事务和冷重启，已测 `FMPL` 默认值与 PG 一致；复杂模板仍有差距。组件基准有 CPU 改善，真实 SQL 窗口有快有慢且漂移明显，不能声称整体数据库提速。详情见[测试报告](test-report.md#d39-numeric-20261108)与[性能报告](performance-report-2026-10-30.md#d39-numeric-cost-20261108)。



## 2026-11-08：数值科学格式与目录差距

本轮修正 `div(NaN, 0)` 的处理顺序：NaN 先于零除数处理；有限值和无穷除以零仍报 `22012`。简单 `9`／`0`／小数点模板的 numeric 和 bigint `EEEE`／`eeee` 科学记数格式改为精确十进制舍入，避免极大或极小值因转换成二进制浮点而静默显示为零。integer 等其他类型仍沿原路径；含 `G`、引号、`FM` 等复杂模板的既有差异未在本轮解决。

Linux 上，目录发布状态的一次扫描复用已打开的父目录句柄，仍逐个检查目录文件的身份和时间戳，并在结束前核对路径仍指向同一目录；描述符不可用时回退旧检查路径，非 Linux 保留旧路径。扫描期间目录换出后又换回等竞态仍不能保证检出，不能称作跨进程线性一致。

D37 正常冻结候选的 58 个选定原生入口实际退出 0；27 组既有协议的 1,105 对回复没有未解释变化。NaN 的 82 个动作在 PG18.6 对照中结果、SQLSTATE 和事务状态一致；简单科学格式的 210 个样例与 PG 的结果及描述符一致。完整套件未运行，其他模板、无约束 numeric 范围、错误回复帧及默认值来源仍有差距。此前文档称 `div(NaN,0)` 不同属于历史结果，已被本节覆盖。详情见[测试报告](test-report.md#d37-numeric-catalog-20261108)和[性能报告](performance-report-2026-10-30.md#d37-catalog-scan-20261108)。



## 2026-11-08：数值与默认值差距

本轮修正部分 numeric 范围错误被 DEFAULT 当作字面量回退的问题：已求值的算术范围异常转换为 `22003`，整数商和余数使用直接整数除法，避免舍入或过大的中间乘积；`to_char` 已绑定的数值格式化范围异常也转换为 `22003`。这些处理仅覆盖对应异常和已测路径，其他无结构错误仍可能回退原文。旧式原生默认值兼容有变化：原文恰为这些会越界的表达式时，现在报错。

PostgreSQL 18 的无约束 numeric 支持的范围远大于项目当前 1000 位内部上限；合法输入、中间值和结果都可能触及项目限制。[PostgreSQL 数值类型](https://www.postgresql.org/docs/18/datatype-numeric.html)。`div(NaN, 0)` 的既有差异、其他函数的未结构化错误回退、目录锁等待和 `pg_attrdef.adbin` 等差距仍未解决。旧 D30 正文对所测算术默认值“写入原文”的描述属于历史结果，已由本节局部修复；不代表所有默认值问题均已修复。

D35 冻结候选 55 个标准原生入口与 1 个二进制入口均实际退出 0；11 组数值和默认值协议对照、27 组 D34→D35 逐动作比较和选定 SSI 对照已完成。`to_char` 大数默认值现返回 `22003`，已测 INSERT、UPDATE、批量插入和 ADD COLUMN 不再写入 SQL 原文；PostgreSQL 对该合法输入返回格式化值，仍不等价。未运行完整测试套件。详细计数、旧失败与性能测量限制见[测试报告](test-report.md#d35-numeric-tochar-20261108)及[性能报告](performance-report-2026-10-30.md#d35-numeric-tochar-performance-20261108)。



## 2026-11-08：D30 目录与事务差距

本轮对普通 `pg_attrdef`／`pg_depend` SELECT 使用实际目录字段的按需快照，声明与数据在同一把锁下复制；公共完整快照仍保留默认表达式和依赖。`pg_attrdef.adbin` 的 PostgreSQL 节点树仍未实现，不声称目录完整等价。活动事务与 SSI 登记改为进程寿命，避免全局数据库对象退出时访问已析构的登记容器。

D30 实际通过 52 个选定标准原生入口及 1 个独立二进制入口，合计 53；23 组协议与 D28 的 994 条成对回复在行、tag、SQLSTATE、Ready、T7 和错误／通知上相同。针对投影的 PG／D27／D28／D30 热冷对照共 76 条回复，按实际 OID 对应后选定行、tag、SQLSTATE、Ready 无差异，但 PG 原始行描述符 T7 仍有 4 项差异。完整发现审计的 2,023 条回复包含历史和参照，不能说成 2,023 条新测试；未运行完整测试套件。

已知缺陷仍未修复：合法默认表达式 `(('1e500'::numeric * '1e500'::numeric)::text)` 在 PostgreSQL 18.6 得到 1001 位结果，而 D27／D28／D30 会把 SQL 源文写入 TEXT；现有无约束 numeric、持久默认值来源和无 SQLSTATE 回退均需继续修复。并发对照中 PostgreSQL 可在另一会话 DDL 未提交时立即读取旧目录，D27／D28／D30 的同类查询等待超过 5 秒，ROLLBACK 后才返回；未采集线程等待栈，库级锁路径只是依据代码和时间顺序的推断。

仅对选定单连接暖缓存工作负载测量：D27→D30→D27 固定顺序的目录读取窗口为 27 个实际正常退出进程、27,648 条 SQL；事务窗口为 9 个进程、3,456 条计时 SQL，另有 324 条控制 SQL。两窗口完整回复字节一致、无 mismatch。各场景结果有正有负，ordinary `pg_attrdef` 相对前／后基线墙钟分别退化 5.8%／6.5%，两项生产变更同时存在且每角色仅 3 次，不能据此归因或证明投影改善，也不能宣称整体提速或与 PostgreSQL 性能等价。

设计与差距参考 [PostgreSQL 默认值](https://www.postgresql.org/docs/18/ddl-default.html)、[pg_attrdef](https://www.postgresql.org/docs/18/catalog-pg-attrdef.html)、[numeric 范围](https://www.postgresql.org/docs/18/datatype-numeric.html)、[SQLite DEFAULT](https://www.sqlite.org/lang_createtable.html) 和 [DuckDB v1.4.1 默认值绑定实现](https://raw.githubusercontent.com/duckdb/duckdb/v1.4.1/src/planner/binder/statement/bind_insert.cpp)。SQLite 与 DuckDB 行为不等同于 PostgreSQL。


## D27 DEFAULT 错误对照与限制（2026-11-08）

本轮修正 INSERT 遗漏列 DEFAULT 求值中已有 SQLSTATE 或有效结尾 SQLSTATE 标记的错误传播，并对 substring 负长度保留 `22011`；目录声明读取按需省去 DEFAULT 对象图复制，公共默认快照仍完整。没有 SQLSTATE 且没有有效标记的旧/native 求值失败仍可退回原始字面量；域、旧数据及全部错误类型不构成全面兼容承诺。

D24 的 `catalog_default_snapshot_demand_test` 实际退出 `-11`，诊断指向进程退出时内置目录声明生命周期问题；D27 的 ASan 只注入运行时库而非全核心插桩，该控制正常退出 0，不能称为完整 ASan 构建。D26 的 `regexp_replace('abc','[','z')` DEFAULT 在热态和冷重启后均错误写入表达式文本；D27 返回 PostgreSQL 的 `2201B` 且未写入行。历史失败记录保留。

最终 D27 49 个常规原生入口加 1 个二进制控制，共 50 个实际退出 0；22 个协议族独立审计覆盖 1,998 SQL、76 个正常结束 Main。五族 DEFAULT 错误独立对照记录 342 SQL、48 个正常结束 Main，所比较语义字段没有候选差异；两个族的原始行描述符 T7 仍有差异，不能称为完整 wire 或 PostgreSQL 等价。未运行完整测试套件，功能仍为未接受草稿。

指定成本测试为共享服务器暖缓存、单连接、32 行热表：D23 与 D27 按每场景旧版前/新版/旧版后各 3 个进程固定顺序执行，共 27 个正常结束 Main、36,720 条 SQL；各场景完整回复字节一致。24 组墙钟和 CPU 结果有正有负，narrow 前后基线波动尤大；没有证明整体加速，也没有 PostgreSQL 速度对比。 本次对照只说明所列语义字段，并不证明 PostgreSQL 全功能、协议完全等价或生产性能差距。 [报告](performance-report-2026-10-30.md#default-runtime-snapshot-evidence-20261108)。


## 最新 P43/D23（2026-11-07）：DEFAULT 真实对象依赖

依据PG18.6实际运行和固定版本源码实现对象常量早绑定、默认对象独立身份、所属列自动依赖及正常引用。50条主对照在实际目标OID对应后，返回值／标签／SQLSTATE／Ready无差异；扩展32条仍保留晚绑定序列缺失错误码和删列目录占位差异。完整T7另列，不能从这些用例推导全库兼容。

46个选定原生入口及两份正式协议脚本通过。原273项保持22 complete／166 partial／70 unverified／15用户暂缓，292条历史保持。P43未接受，正常性能NOTRUN，目录全行／通用表达式依赖与其他非暂缓缺口继续推进。[证据与边界](performance-report-2026-10-30.md#attribute-default-objects-draft-20261107)。


<!-- P43-D20 unaccepted draft checkpoint -->
## 最新 P43/D20（2026-11-07）：普通旧数组目录取得有限闭环

本轮对照真实PG18.6的类型／字段目录和内建类型省略依赖的处理，完成有实际物理schema佐证的普通表数组升级；保留已存在的正常类型边并调整其目标，不补造缺失的内建依赖。真实旧库21条操作链的值、NULL、事务状态和tag一致，按各自真实表OID对应后完整7字段T7也一致；这只覆盖选定用例。

原273项保持22 complete／166 partial／70 unverified／15用户暂缓。REGCLASS默认依赖、完整序列与恢复、目录全行、其他非暂缓功能及性能差距仍开放；正常成本未测，不能据此缩小整库速度差距。[结果和未完项](performance-report-2026-10-30.md#physical-array-catalog-upgrade-draft-20261107)；下方D18及更早数据为对应历史版本。


<!-- P43-D18 unaccepted draft checkpoint -->
## 最新源代码检查点：P43/D18 仍未接受（2026-11-07）

目录／类型有实际进展：保存真实 `pg_type`／`pg_attribute`／`pg_class` 声明和系统属性元数据，110个已有内建类型的有限物理属性投影与实际PG参照一致；6个目录字段改用真实 `C` 排序规则，选定 `pg_type` 别名／CTE的完整来源描述匹配PG。元数据声明不等于实现全部值、堆格式或SQL系统列；未提供真实值生产者的字段仍拒绝，不能把短schema或虚构NULL称为完整目录。

原273项仍为22 complete／166 partial／70 unverified／15用户暂缓，未关闭任何项目。REGCLASS依赖、旧数组迁移、序列完整语义和恢复、生成列ALTER TYPE、错误阶段及其他非暂缓功能仍需补齐；本批正常性能未测试，无法据此缩小整库性能差距。版本、全部观察及边界见[草稿报告](performance-report-2026-10-30.md#identity-sequence-catalog-draft-20261107)。下方性能数字保留对应历史程序口径。


## 最新 P42（2026-11-07）：读取提交成本的局部进展

参考PG18.6未分配持久XID／未写WAL的提交分支和DuckDB ChangesMade检查，为本项目已证实无持久事务变更的读取消除无用COMMIT／CLOG同步；项目仍在BEGIN分配内部保留ID，尚非PG完整惰性XID／事务实现。95条SQL在实际PG／旧／新程序完整跑完，模型值／NULL／tag／事务状态正确，旧新请求回复逐字节一致；映射实际items OID后仍保留8处catalog或未映射TEMP／aux来源观察，不称为全PG协议等价。

621次正常成本与全部负向、33项选定原生中的2个未通过项详见[报告](performance-report-2026-10-30.md#no-effect-transaction-publication-20261107)。这是本项目两版对照，没有新增PG速度基准；原273状态仍22／166／70／15，Goal active，继续补齐普通功能和性能。

<!-- P41 large-varchar-toast-search begin -->
<a id="large-varchar-toast-search-current"></a>
## 2026-11-07：长VARCHAR接近PG，功能和性能仍partial

新增VARCHAR逻辑字符长度元数据：显式长度支持1..10485760字符，未指定长度使用独立的无界标记，名义物理dsize仍不超过65535。列声明、pg_attribute／RowDescription、普通写入／更新、数组元素、domain／generated赋值、ALTER及项目逻辑导出使用真实长度。标量不再把65535字节误当成字符上限；已验证70000字符／245000字节UTF8和1MiB无界值。内部无界字节上限为1073741819，但没有实际验收1GiB值或整个PG字符类型族。CHAR旧限制、完整encoding／collation语义仍开放。

参考[PostgreSQL18字符类型说明](https://www.postgresql.org/docs/18/datatype-character.html)及[固定varchar.c](https://raw.githubusercontent.com/postgres/postgres/724edf9bde9d356724ad384a2e196edc3c9f80f7/src/backend/utils/adt/varchar.c)的字符计数、上限和无界语义；[固定hio.c](https://raw.githubusercontent.com/postgres/postgres/724edf9bde9d356724ad384a2e196edc3c9f80f7/src/backend/access/heap/hio.c)的bulk-insert当前缓冲与目标页说明了保留搜索位置的设计。这里仅实现每个长值的局部游标，并保留串行物理布局证明。[SQLite](https://www.sqlite.org/datatype3.html)和[DuckDB](https://duckdb.org/docs/stable/sql/data_types/text)通常忽略VARCHAR(n)长度，不作为PG有界语义依据。PG／SQLite原HTTP字节及固定PG源码、响应头与SHA保存；DuckDB直接抓取HTTP403的响应也保留，另存官方网页提取结果，不将它说成HTTP200原文。未进行跨数据库速度排名。

新141条VARCHAR SQL在独立PG18.6、旧bf9、候选C6均完整执行，三角色共423条核心SQL、305行／1249单元／132 NULL、228,538,937字节；10个正常Main0及2个预期SIGKILL -9。全值、顺序、重复数、NULL、状态／tag／Ready和全部七个描述字段与实际PG核对，关系OID只用各自真实探针映射。C6普通数据要求通过，仍有17个pg_class来源描述差异，以及3个大常量ADD DEFAULT的PG实现限制差异：PG对70000字节常量报54000，随后读取／DROP列报42703，项目接受并正确存取；这些差异保持开放，strict PG=false。137条V1参考模型的4个假设被真实PG否定，首次actual1及全部原始数据保留；141条V2在任何候选执行前冻结，另加4097字节默认值成功控制，没有按候选结果降低要求。

旧typeMod=-1按原dsize字符上限读取，不从65535猜测成无界；新显式正长度和私有-2保存在已有ITM1扩展，-2输出PG时为-1。旧数据可以由新版读取；旧程序没有识别这些新VARCHAR修饰符，不能承诺降级读取新写的schema。旧无界意图缺少可判定来源时不自动迁移，须明确新DDL／ALTER。名义dsize、SQL字符数和实际UTF8字节数分别处理。没有改变元组布局、校验、TOAST指针格式或WAL格式；仍是项目自定义存储，不是PG物理格式等价。

本批功能有进展，长值写入部分提速；全面提速尚未成立。新增1MiB混合插入墙钟中位1801.508072ms，相对旧bf9首测／同旧回测-10.720%／-10.799%；更新RETURNING 411.759537ms，-13.372%／-12.280%；重新插入1431.222130ms，-9.197%／-10.414%。对应服务器CPU分别-12.689%／-12.822%、-20.934%／-21.267%、-12.666%／-12.762%。

负向保持OPEN：新长值DELETE RETURNING墙钟43.553088ms，+9.954%／+23.830%，服务器CPU+67.962%／+39.067%；首次VACUUM墙钟25.753918ms，+22.574%／+1.265%；FULL墙钟218.226818ms，+32.204%／+21.215%，服务器CPU+7.756%／+1.774%。新增完整值读取墙钟+2.080%／-2.014%，结果混合。通用270项矩阵的30个区域，墙钟6低于两旧／18高于两旧／6居间；服务器CPU10／8／12，客户端CPU6／14／10。没有排除、重采或把漂移归因为已证实的产品原因；全部负向与原因继续开放。

原273状态不变，新增partial历史291；无PG性能排名。[完整报告](performance-report-2026-10-30.md#large-varchar-toast-search-20261107)。
<!-- P41 large-varchar-toast-search end -->

<!-- P40 vacuum-full-relation-snapshot begin -->
<a id="vacuum-full-relation-snapshot-current"></a>
## 2026-11-07：FULL开销有限改善，仍非PG功能／性能等价

普通VACUUM FULL在备份前与重建后，只刷新目标逻辑关系及其分区／TOAST缓存，避免把其他表的脏页一并刷出。物理文件已同步，且在任何重建写入前全部unlink：这些文件优先用硬链接保留旧inode作为回滚映像，失败则完整复制；schema和specialized-dirty元数据继续独立复制。每份备份的fsync、完整大小／模式／SHA256校验，以及manifest、pending、替换文件／schema、WAL、COMMIT和undo的持久化顺序全部保留。本批只改TableManage.cpp的vacuumFull，没有修改全局缓存、index_file、WAL格式、CRC或恢复授权规则。

参考[固定PostgreSQL18 bulk_write.c源码](https://raw.githubusercontent.com/postgres/postgres/724edf9bde9d356724ad384a2e196edc3c9f80f7/src/backend/storage/smgr/bulk_write.c)的关系fork同步与批量写入/WAL安排；[SQLite原子提交说明](https://www.sqlite.org/atomiccommit.html)说明恢复日志、数据页与提交标志之间的持久化顺序；[DuckDB single_file_block_manager.cpp](https://raw.githubusercontent.com/duckdb/duckdb/main/src/storage/single_file_block_manager.cpp)的WriteHeader在发布新header前后同步。三份本批HTTP200原文、响应头及SHA256均入证据，DuckDB main以保存的快照SHA为准。这些资料支持限定刷盘范围及保留提交屏障的设计判断；本项目仍使用自身备份／代次协议，没有实现三个数据库算法等价，也没有进行三库速度排名。

本批只证明固定字段FULL墙钟低于两侧旧版：-11.57%／-1.51%；单长／多长FULL服务器CPU均较低，墙钟各为-3.35%／+1.84%、-1.35%／+3.87%，结果混合。没有证明数据库全面提速，也没有追回P39相对更早84bb的全部恢复成本。

明显负向保持OPEN：首次普通VACUUM多长字段墙钟C1中位67.010218ms，旧c8ca首测30.951480ms／回测25.722458ms，即+116.501%／+160.512%。原三次样本分别为C1 [71.510152,26.679347,67.010218]ms、旧首测[35.992784,30.951480,25.821788]ms、旧回测[25.722458,23.927581,29.365169]ms，全部保留。单长字段大批重新插入的墙钟也+51.70%／+58.00%。未因负向重跑、排除样本或更改预期。

本批仍只验收未来普通关系FULL的有限重写／关闭／强杀／回滚恢复。不能修复已被旧FULL写坏且没有新pending／退休授权的旧集群；P38实际损坏库继续保留。跨FULL的PITR／物理基备未验收；数据库排他锁范围仍大于PG表级锁，未验收分区FULL冷开或高并发等价。硬链接需要文件系统支持，实际失败会走复制回退；不宣称所有平台／文件系统已验证。原15项安全／TDE及额外用户暂缓范围保持，这六种FULL故障不是已暂缓的通用IO／分配器／保存点矩阵，也未恢复执行图／child-provider或retained planning／portal工作。

原22、62、72、28条SQL及实际wide OID控制全部重新执行，共185完整请求／2588行／11613单元／969NULL／45,817,233请求回复字节，8个正常Main0和1个预期SIGKILL -9，2315个闭库文件核对。全部完整请求与回复逐字节等于P39真实c8ca观察，再由独立解码器检查完整值／NULL／全部T7／错误／NOTICE／tag／Ready。原PG18.6参照逐字节复用，未声称本批新跑PG；62条中的9项、72条中的7项、28条中的3项SQL子分区差异继续开放，strict PG=false。

原273状态不变，新增partial历史290；下方旧批按历史程序解释。[完整报告](performance-report-2026-10-30.md#vacuum-full-relation-snapshot-20261107)。
<!-- P40 vacuum-full-relation-snapshot end -->

<!-- P39 vacuum-full-wal-generation begin -->
<a id="vacuum-full-wal-generation-current"></a>
## 2026-11-07：普通FULL恢复取得有限进展

修复普通VACUUM FULL仍沿用旧物理身份、冷启动把旧页镜像重放到压缩后堆的问题。每次重写分配新物理代次；同一内部事务记录出生、旧代次退休意图／完成及COMMIT。替换前先持久化只属于该关系的原文件、完整模式／大小／SHA256清单及pending记录，替换文件与schema全部落盘后才提交。失败和未提交崩溃先恢复旧文件／schema，再重放WAL；已提交只清理备份。完成回滚的durable receipt防止遗留备份覆盖后续已提交DML。旧09 schema仅在FULL成功时发布新代次及专门的0x23完成记录，普通旧名称重用仍拒绝错误归属。没有放宽CRC、物理身份或页缺口校验。

参考[固定PostgreSQL18源码cluster.c](https://raw.githubusercontent.com/postgres/postgres/724edf9bde9d356724ad384a2e196edc3c9f80f7/src/backend/commands/cluster.c)中的新堆／文件交换与事务索引重建，以及[PG18 VACUUM](https://www.postgresql.org/docs/18/sql-vacuum.html)对FULL的ACCESS EXCLUSIVE锁与额外空间说明；[SQLite VACUUM](https://www.sqlite.org/lang_vacuum.html)通过临时库及rollback journal／WAL替换保证恢复。[DuckDB2.0 VACUUM文档](https://duckdb.org/docs/2.0/sql/statements/vacuum.html)不支持FULL，并将ART回收放在checkpoint存储维护中。前三份原文／HTTP200／响应头／SHA已保存，DuckDB原文和原始HTTP200 receipt从P38逐字节复用。本实现采用本项目的每关系备份与代次方案，没有实现三库算法等价或三库速度排名。

本批没有证明全面提速。270项原样读写矩阵保留27个全新数据库、54个正常Main及1098条完整回复。30个区域的墙钟：7低于两旧／13高于两旧／10居间；服务器CPU：5低于两旧／14高于两旧／11居间；客户端CPU：7低于两旧／12高于两旧／11居间。所有90项比较均列出，性能原因OPEN。 vacuum-full-fixed墙钟 +64.55%／+78.39%；vacuum-full-fixed服务器CPU +10.12%／+10.45%；vacuum-full-single墙钟 +78.30%／+112.77%；vacuum-full-single服务器CPU +17.97%／+38.94%；vacuum-full-overflow墙钟 +131.53%／+114.90%；vacuum-full-overflow服务器CPU +18.05%／+13.79%（相对旧84首测／同旧回测，正数为更慢）。

本批验收只覆盖未来普通关系FULL的有限重写／关闭／强杀／回滚恢复情形。不能修复已被旧FULL写坏且没有新pending／退休授权的旧集群；P38实际失败库仍保留。跨FULL的PITR／物理基备重建未验收，不能仅凭新生命周期记录重建重写后的完整堆。内部事务暂时使用数据库排他锁，再取表锁和cache锁，并非PG表级并发等价；热态分区既有回归通过，不宣称分区冷开闭环。原始15项安全／TDE暂缓与额外用户暂缓记录保持；这六项不是已暂缓的通用IO／分配器／保存点故障矩阵，也未修改执行图／child-provider、retained planning／portal或CPU-sort interrupt。

原62、72、28条SQL及一条实际wide OID控制在本批C1重新执行，共163请求、458行／1800单元／231NULL／33,383,364字节，6个正常Main0和1个预期SIGKILL -9。所有完整请求与回复均与P38实际84bb逐字节一致，独立第二解码器核对全部值、NULL、T7、错误、NOTICE、tag和Ready；复用的是已认证归档中的真实PG18.6参照，没有本批新跑PG的声明。原62的9项差异、72的7项差异及28的3项SQL子分区差异继续保留，strict PG=false。

原273状态不变，新增partial历史289；下方旧批的OPEN说明保留其历史身份。[完整报告](performance-report-2026-10-30.md#vacuum-full-wal-generation-20261107)。
<!-- P39 vacuum-full-wal-generation end -->

<!-- P38 scalar-text-logical-limit begin -->
<a id="scalar-text-logical-limit-current"></a>
## 2026-11-07：TEXT容量进展与仍存在的恢复／性能差距

修复标量TEXT把持久化名义宽度65535误当逻辑值上限的问题：统一的字符字节限制函数对非数组TEXT使用1,073,741,819字节上限，并让旧式UPDATE校验也使用该函数。既有TOAST读回、插入和行构造因此一致处理完整长值；表结构dsize仍为65535，内联引用和存储格式不变。实际验证到1MiB，未进行接近1GiB的端到端容量验证。旧数据可由新程序读取；旧程序不能读取新写入的超64KiB TEXT，不能据此承诺降级后的值兼容。

原62条SQL重新用旧版和当前执行，共124请求、4个Main正常0，完整请求与回复逐字节一致，真实PG18.6原始oracle和既有9项差异保持。P37原28条维护SQL计划字节不变，另在真实PG／旧版／最终C2重新执行，共84核心请求、144行、553单元、129NULL、2,873,498字节、6个Main正常0；额外4条实际OID／PG版本控制单列。原TEXT70003插入、立即读回、冷开读回3个确切缺口现与PG完整值和T7相符，其余25条旧／新完整回复字节不变。28条中24项值／状态／tag匹配、1项按各库真实正OID核对，仍有SQL子分区创建0A000、子表目录身份及冷开身份缺行3项差异，strict PG=false。

本批完整1500次正常计时没有证明全面提速。仅ID查询服务器CPU比旧版首测／回测高1.78%／1.86%；单长字段首次VACUUM CPU高10.98%／13.76%，墙钟高3.66%／9.08%。多长字段首次VACUUM墙钟低18.80%／高3.52%，CPU低0.33%／高3.27%，属于混合结果。全部负向、旧版漂移、首轮与长尾保留，原因OPEN；本批交付为TEXT容量修复，没有用局部结果宣称整体性能改善。

新发现的普通VACUUM FULL／WAL恢复缺陷仍OPEN，属于下一项必须处理的非暂缓工作。原始旧模式22条矩阵，两版各完成初开16条并正常退出0；当前16条全值正确，但之后冷启动失败，两版各6条冷开SQL未运行。旧版首次观察器的cleanup断言遮蔽了已退出子进程的wait状态，因此其冷开actual exit未记录；修正观察器后只继续原先未启动的当前角色，实际冷开退出-6，未重跑或补写旧版状态。提前运行的独立审计也因缺少完整receipt实际退出1，失败保留。独立CRC32C核对定位LSN6784528的有效8192字节页镜像：cv_sig、物理身份3、旧块22；FULL后同身份的堆仅18页，重放拒绝跨越4页的缺口。CRC为0xd116b066，名义行宽0是合法format2而非本次原因。本批未修改恢复代码；需要正确的重写物理代次／恢复边界，不能靠忽略错误或无界补页关闭。实际失败快照和正常旧模式混合长值种子均保留在本地。

参考PG／SQLite／DuckDB的逻辑长度与表示约束，原文存档，没有三库性能排序。原273项状态不变，历史288为partial，Goal active。[完整报告](performance-report-2026-10-30.md#scalar-text-logical-limit-20261107)。
<!-- P38 scalar-text-logical-limit end -->

<!-- P37 vacuum-physical-references begin -->
<a id="vacuum-physical-references-current"></a>
## 2026-11-07：维护安全修复与仍有差距的成本

修复普通 VACUUM 的长字段引用收集：在原有页锁和 pin 内，直接读取所属物理元组的 NULL 位图、变长字段目录和有界字节跨度，不再通过可能读取调用者 RID/NULL 状态的执行器取值接口。固定区大小与变长列索引每次维护预先计算，普通内联值无需复制整行或逐值构造字符串。活动快照保护、所有物理存活槽的遍历、锁／pin、索引／分块校验和回收策略保持。

本批1500项完整正常计时没有证明全面提速。在共同的真实after-DELETE种子上，单长字段首次VACUUM服务器CPU比旧版及旧版回测低8.36%／7.73%；多长字段首次VACUUM墙钟高9.83%／27.97%，CPU分别低1.92%／高35.29%。在共同after-UPDATE种子上，仅选ID的CPU高8.43%／8.39%，墙钟高9.77%／14.77%；三个全列查询墙钟也高于两次旧版，完整正负结果保留，原因OPEN。

本批实际PG缺口包括：TEXT70003字符INSERT在产品返回22023而PG成功，立即读取与冷开读取缺该行；SQL `CREATE TABLE ... PARTITION OF` 返回0A000，子表目录身份及冷开身份读取缺行。原生分区物理存储控制不代表这项SQL功能已实现，也不代表逻辑分区扫描已通过。

PostgreSQL所属tuple值／NULL及SQLite溢出页引用作为机制参考，原文存档；没有PG速度对比。新28条SQL中21项值／状态／tag相符、1项实际OID分别核对、6项差异保留，原62条中的9项差异仍在。功能总账273项状态不变，历史287仍partial，Goal active。[完整报告](performance-report-2026-10-30.md#vacuum-physical-references-20261107)。
<!-- P37 vacuum-physical-references end -->

<!-- P36 physical-row-null-reuse begin -->
<a id="physical-row-null-reuse-current"></a>
## 2026-11-06：普通查询执行开销进一步降低

扫描展开长字段时，借用该物理行已捕获的 NULL 位图；排序后的投影在核对真实来源、具体 Sort 类型和全部物理列声明后，借用排序已保存的位图。借用仅存在于一次取行调用内，退出与异常均恢复原绑定；表结构不匹配、Sort 子类及其他来源继续原路径。没有新增页／allocator 缓存或改变文件身份检查本身。

固定数据下的 720 次完整查询对照中，固定字段排序、单长字段排序、多长字段全列无排序的墙钟中位数分别下降约 27%～29%、23%～24%、10%～11%。只选 ID 的服务器 CPU 高于两次旧版约 12.37%／5.00%，墙钟居间；不能称所有查询或数据库操作都更快。

原样 270 操作矩阵的 30 个区域，墙钟 19 低于两旧／2 高于两旧／9 居间，服务器 CPU 为 12／9／9，客户端 CPU 为 9／16／5。单长字段 VACUUM 墙钟高约 22.90%／28.87%，多长字段 VACUUM 高约 19.10%／4.85%；另有 9 个区域服务器 CPU 高于两旧，全部保留，原因仍 OPEN。

PostgreSQL tuple slots、SQLite排序记录取列及DuckDB validity mask作为机制参考；没有三库速度对比或完整PG等价结论。原273项状态不变，新增历史记录仍partial；TOAST既有断言与原9条PG协议差异仍OPEN。[完整对照](performance-report-2026-10-30.md#physical-row-null-reuse-20261106)。
<!-- P36 physical-row-null-reuse end -->

<!-- P35 view-column-dependencies begin -->
<a id="view-column-dependencies-current"></a>
## 2026-11-06：进一步补齐静态视图依赖（P35-C4）

创建／兼容替换视图时，从已绑定的真实来源、具体列及查询子树记录依赖，覆盖投影、谓词、排序、分组、窗口、子查询与 USING/NATURAL 键。删除前先检查依赖；RESTRICT 返回 2BP01，未引用列仍可删除。CASCADE 按依赖顺序删除相关视图，后续子命令失败时由已有 DDL 快照恢复文件和目录记录。列序号压缩后，剩余引用沿用已有重映射。

28 条真实依赖删除得到 2BP01，29 条普通事务／保存点的值与状态匹配 PG；201 条主矩阵、42 条真实旧库升级、13 条整表／视图删除和 12 条编译目录视图仍完整保留。主矩阵 3、旧库 5、编译目录别名 1 条运行差异仍 OPEN；完整声明／诊断并未归一化成 PG 通过。普通 pg_attribute 89 条调研已保存，SQL 来源尚未补齐。

原 273 项和 22／166／70／15 状态不变，新增历史记录为 partial；没有关闭整个 CAT-02/06/07/10/16 家族。正常 270+27 操作表明本轮没有整体提速，创建视图墙钟更高，负向原因继续跟进。[完整结果](performance-report-2026-10-30.md#view-column-dependencies-20261106)。本批范围是普通 SQL 的静态 DDL 关系／列依赖。视图来源 T7 的零 origin、列别名运行时重绑定、部分嵌套视图、字面量／envelope 运行时、含歧义历史的旧视图、物化视图、函数／类型依赖及大量视图的扩展性仍有缺口；普通 pg_attribute 查询尚未补齐。用户暂缓范围保持，未修改执行图／child-provider、portal 或通用故障矩阵。
<!-- P35 view-column-dependencies end -->

<!-- P34 projected-toast-demand begin -->
<a id="projected-toast-demand-current"></a>
## 2026-11-06：投影需求读取的有限进展

调研 PostgreSQL tuple slot、SQLite Column 和 DuckDB 投影下推后，直接物理部分列查询采用需求字段解码。仅取 id 的单长字段表墙钟相对旧首测/旧回测为 -54.47% / -47.06%，多长字段表为 -61.28% / -61.63%。全列仍使用原路径；所有写入、维护和普通 SELECT 的完整对照及负向见[报告](performance-report-2026-10-30.md#projected-toast-demand-20261106)，没有 PostgreSQL 速度等价结论。

原严格协议 9 项差异和额外 41 查询中的 24 项差异仍开放；`pg_class` 仍为 34 列声明/7 列可执行值的有限实现。总账状态保持 22 complete/166 partial/70 unverified/15 deferred_by_user。本次只增加部分进展，未关闭 QRY-01、QRY-13 或 STO-06。
<!-- P34 projected-toast-demand end -->

<!-- P33 pg-class-declaration begin -->
<a id="pg-class-declaration-current"></a>
## 2026-11-06 pg_class declaration: implemented subset and open gaps

The accepted candidate is normal CMake C++17/O2 C2 `280ad4a8`; the first C1 is rejected and retained as evidence. This is a partial catalog feature, with no speed improvement or full PostgreSQL compatibility claim.

Primary design references at the pinned PostgreSQL18.6 source commit: [pg_class.h](https://raw.githubusercontent.com/postgres/postgres/724edf9bde9d356724ad384a2e196edc3c9f80f7/src/include/catalog/pg_class.h), [pg_type.dat](https://raw.githubusercontent.com/postgres/postgres/724edf9bde9d356724ad384a2e196edc3c9f80f7/src/include/catalog/pg_type.dat), and [AclItem layout](https://raw.githubusercontent.com/postgres/postgres/724edf9bde9d356724ad384a2e196edc3c9f80f7/src/include/utils/acl.h). Declared identities/layout are kept separate from this engine's implemented value capabilities.

| Area | Actual evidence | Remaining work |
|---|---|---|
| Owned declaration | One real class1259;34 continuous attributes; rowtype83/array273; actual field-type closure. Persisted34 rows match PG on six declaration fields each. | No physical catalog heap/MVCC; the `pg_attribute` SQL route remains42P01. |
| Type declarations | Five actual type rows match PG on nine identity/layout fields each; `pg_type` SQL returns those rows. `aclitem` is16 bytes/alignment `d`. | Value/result codecs, including NULL, are unsupported0A000; no ACL semantics are added. |
| Ordinary pg_class queries | Self identity is now present; seven values remain executable. All60 other replies in the old62-request pair are byteexact. | Source origins,27 value columns and wildcard are unfinished. New41 strict PG reference passes; product17/41 match,24 differ. |
| Persistence/lifecycle | Real old-program database copy upgrades, then restarts normally;20 replies equal fresh C2 bytes; prior class/type/attribute rows remain exact. | This finite normal-path evidence does not close generic IO/OOM/savepoint fault matrices. |
| Ordinary SQL cost | One complete270-timing cohort,27 DB contexts/54 Main normal0, all raw data retained. | Wall medians13/30 and CPU16/30 are above both old medians; no general acceleration claim, causes remain open. |

The first candidate's12-byte `aclitem` and NULL output labeled TEXT25 are rejected, retained observations. They are corrected by C2's16-byte declaration and explicit unavailable-input error. Raw native qualified quoted table DDL has four unchanged failed checks in the initial fixtures; the corresponding normalMain quoted DDL passes. These API observations are kept separately. Original273 ledger states and user deferrals are unchanged. [Performance and artifact report](performance-report-2026-10-30.md#pg-class-declaration-20261106).
<!-- P33 pg-class-declaration end -->

<!-- CURRENT_LEGACY_LOG_APPEND_20261106 -->

## 普通日志追加与实际查询成本（2026-11-06，P32-C1）

正常CMake C++17/O2、旧版→C1→同旧版各三轮的固定矩阵完整结束：27个数据库上下文、54个正常Main、270个计时区间，校验1098响应、96624行/386388单元/27864个NULL。30案例的服务器CPU为16项低于两旧、6项高于两旧、8项居间；墙钟为13低/5高/12居间。固定/单BYTEA直接仅id查询有有限收益，但多LOB直接全列和仅id的服务器CPU均高于两旧，其中仅id墙钟也回退，全列墙钟居间。全部负向、旧回测漂移及长尾保留，未证明一致SQL提速、稳定吞吐或PG速度等价；原因仍OPEN，P30原负向证据保持。

原58个严格协议目标及4个额外冷锚控制全部保留，两代产品各完成62请求、目标各53/58，原9项普通差异未关闭，strict CLI仍为1；全部62请求/响应原始字节一致。每代实际207行/848单元/156个NULL，4个初始/冷Main均取得真实子进程wait0、PID/组消失。复用此前真实PG18.6参考，没有重跑PG，没有把目录来源元数据或选中错误的TEZ/EZ差异改成PASS或暂缓。

本批优化本地普通日志路径，不是PG性能对照；未执行新的PG参考或关闭catalog/CAT02、IDX-07与其他未完成能力。日志字节回归通过不等于全部SQL或事务恢复等价，用户暂停范围保持。[本批完整报告](performance-report-2026-10-30.md#legacy-log-append-20261106)与可逆原始证据（可选本地文件 `benchmarks/legacy-log-append-20261106.json.gz`）。以下历史保留。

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

本次优化完整验证后才发布候选，零字节旧文本文件不再被误认为可信空集。合法V2/V3和非空旧文本继续兼容，V2空键覆盖限制不变。与先前实际PG18.6记录作75项离线对照，全部值及七字段描述符相同，原始帧73项相同；两处DELETE额外T差异仍使严格全协议通过为false。两端关系OID仅按各自真实目录锚定，未重跑PG或比较PG速度。

读取设计参考固定版本的[PG18.6 gistScanPage](https://raw.githubusercontent.com/postgres/postgres/724edf9bde9d356724ad384a2e196edc3c9f80f7/src/backend/access/gist/gistget.c)、[SQLite3.50.4 payload读取](https://raw.githubusercontent.com/sqlite/sqlite/8ed5e7365e6f12f427910188bbf6b254daad2ef6/src/btree.c)和[DuckDB1.4.3 ART查找](https://raw.githubusercontent.com/duckdb/duckdb/d1dc88f950d456d72493df452dabdcd13aa413dd/src/execution/index/art/art.cpp)。PG有页锁、split NSN和一致性重检；SQLite借用本地payload并为溢出提供拥有缓冲；ART有真正树查找。本地小文件缓冲仍完整遍历flat sidecar，没有这些引擎的树、WAL和并发等价。

机制计数减少C++read调用和new请求，同时增加累计请求字节；正常SQL是否改善只能看[本轮完整对照](performance-report-2026-10-30.md#gist-probe-reader-20261106)，不能用instrumented单次时钟替代。既有普通缺口、完整GiST目标和用户暂缓边界均保持。

<!-- CURRENT_GIST_EMPTY_BOUNDS_20261106 -->

## GiST 空字符串、边界与 LIKE 检索（2026-11-06，P26-C4）

当前物理heap格式的存储列构建/REINDEX会写GiST V3，覆盖真实非NULL空字符串；NULL仍由真实位图区分。V2编码本来允许零长度，缺陷在旧producer省略空键，V3标记新的覆盖保证。旧V2/文本文件继续严格读取；无法证明覆盖、CRC、文件归属或可见性时交回原堆来源。有限空端点、缺失端点、严格/非严格边界和字面DEL分别表示；最终完整谓词、MVCC、NULL及TOAST仍检查。

LIKE必要字节前缀使用单独的tryGiSTSearchLikePrefix，保留原pattern/escape角色；默认locale下不把字节前缀的权限推广到SQL标量比较。无有效Unicode上界时保留无上界，避免DEL哨兵截断。普通EXPLAIN的>=空串不再独立触发全宽索引遍历；JSON usedIndex仅在真实索引候选读取成功时为true。

实现依据分别保留固定版本的[PostgreSQL btree_gist源码](https://raw.githubusercontent.com/postgres/postgres/724edf9bde9d356724ad384a2e196edc3c9f80f7/contrib/btree_gist/btree_utils_var.c)、[PG text consistent](https://raw.githubusercontent.com/postgres/postgres/724edf9bde9d356724ad384a2e196edc3c9f80f7/contrib/btree_gist/btree_text.c)、[SQLite记录格式](https://www.sqlite.org/fileformat2.html#record_format)和[DuckDB ART键实现](https://raw.githubusercontent.com/duckdb/duckdb/d1dc88f950d456d72493df452dabdcd13aa413dd/src/execution/index/art/art_key.cpp)。空数据、NULL、端点存在性分别处理；PG btree_gist的text叶项可精确判断，不将PG全部GiST称为有损。23份官方源码/许可证与研究行锚随归档保存；研究不是运行验收。

真实PG18.6安装并加载btree_gist后重放75条共享SQL；最终C4逐项比较3231行/19382单元（661个NULL）、248列描述符的1736个元数据字段。75/75语义及描述符一致，73/75完整帧一致；两次DELETE本项目额外发送零字段T，PG只发CZ，严格全协议通过仍为false。两端关系OID各由真实目录锚定；PG正常退出、PID已回收，未比较PG访问方法格式、路径或速度。

固定九进程、七类相同SQL的wall中位数有4项低于两次旧版、3项高于两次旧版；服务器CPU为5低/2高。非空等值wall减少84.385%/83.171%，密集非NULL查询减少80.038%/77.317%；高端范围wall增加26.674%/50.555%，不存在范围增加62.435%/60.745%，低端含空范围增加0.617%/3.536%。REINDEX wall增加6.065%/6.366%，其V3多写298个真实非NULL空键，不能当等字节重建速度比较。完整首轮/同旧回测和全部三时钟如下，主键与无索引控制变化不作因果归因，未证明统一提速或PG性能等价。

本地GiST仍是flat sidecar，每次候选检索完整校验文件，并非PG的分页GiST树、opclass/KNN/WAL/concurrent全功能。虚拟键仍保留旧覆盖来源；native-only丢失定义、虚拟Bloom NEW NULL、既有missing-memory协议失败及其不完整旧版配对仍开放。下划线文件名歧义现在安全回堆，物理文件命名/关系身份布局仍需后续改造。原用户暂缓范围保持，Goal active；本批为partial。

当前清单为2383个测试文件：原2378中2374份逐字保持，4份只迁移当前GiST格式断言并加强V2兼容/空串真实RID检查，另增4个CPP及1个协议测试。顶层CPP1119（含链接桩）、全部CPP1124/其中子目录5；登记681个driver/661个独立E2E。源248/头177，754份Markdown、725份保护记录保持；25份旧gzip逐字保持，新增第26份。原273项及22complete/166partial/70unverified/15用户暂缓状态、原276条历史逐字保持，仅prepend第277条partial。

详细表格见[本轮报告](performance-report-2026-10-30.md#gist-empty-bounds-20261106)。以下 P25 及更早段落均保留当时的实现、计数和未完事项；本轮状态以本节为准。


<!-- CURRENT_REINDEX_ACCESS_METHODS_20261106 -->

## 普通访问方法 REINDEX 与空文本生命周期（2026-11-06）

本批补入普通 `REINDEX TABLE` 的 B-tree/Hash/Bloom/FTI/GIN/GiST/SPGiST/BRIN 重建、物理 Bloom NULL/空文本维护与 UPPER/LOWER 表达式索引 SQL 桥接。有效旧头的 BRIN `pages_per_range` 与 Bloom `k` 保留；`m` 随真实新键集按既有 loader 默认128 bitsPerEntry重算。旧头损坏/缺失时回退宽64/k7。默认程序仍为 `425165…`，没有服务重启或默认升级。

当前统计：2378 测试文件（原2375字节不变加2 CPP及1协议），顶层CPP1115（含链接桩）、总CPP1120/其中子目录5；登记680个driver/660个独立E2E。源248/头177，754 Markdown、725保护记录；24份旧gzip逐字保持，归档总计25份。原273项22/166/70/15及275条历史保持，仅新增partial第276条。

GiST 空文本编码、native-only 丢失定义、虚拟 Bloom NEW NULL 和上述失败均保留普通未完；不关闭原273项。

完整代别、首轮失败、工作量差异与全部成本表见[本批报告](performance-report-2026-10-30.md#普通访问方法-reindex-与空文本生命周期2026-11-06)。以下P24及更早段落保留当时历史，不把旧数字当作当前统计。


### 实现机制与源码依据

[PostgreSQL 18.6 index.c](https://raw.githubusercontent.com/postgres/postgres/724edf9bde9d356724ad384a2e196edc3c9f80f7/src/backend/catalog/index.c) 的普通 TABLE 重建遍历该关系全部索引，使用原目录/关系描述符定义、建立新物理代，并由事务与 WAL 管理。`BuildIndexInfo` 提取键数/列号、表达式和谓词等；AM routine、opclass/collation/reloptions 仍依附实际 relation，不能称都由该函数复制。[SQLite 3.50.4 build.c](https://raw.githubusercontent.com/sqlite/sqlite/8ed5e7365e6f12f427910188bbf6b254daad2ef6/src/build.c) 复用 existing Index 定义并经 sorter 重填；其[ pager.c](https://raw.githubusercontent.com/sqlite/sqlite/8ed5e7365e6f12f427910188bbf6b254daad2ef6/src/pager.c) 承担 pager/journal 的提交与回滚。[DuckDB 1.4.3 CREATE ART](https://raw.githubusercontent.com/duckdb/duckdb/d1dc88f950d456d72493df452dabdcd13aa413dd/src/execution/operator/schema/physical_create_art_index.cpp) 是构建机制参考，不作为 PG REINDEX 兼容 oracle。

本地采用真实权威定义、先私有构建后统一发布，并将可共享的一次扫描限制到最多8个 builder；mixed V2 标记提供本项目文件交换/恢复协议，不声称完整 PG transactional WAL 或并发等价。23份固定版本官方源码和许可证均归档；源码研究与最终实际执行的24条 PG18.6 共享对照分别保留证据。

下方 P24 及更早段落为历史记录。


<!-- CURRENT_BRIN_OPERATOR_CONSISTENCY_20261106 -->

最新P24-C2将普通BRIN摘要比较改为运算符专用路径；仍校验min<=max、所有文件/CRC/identity/dirty/snapshot fences与完整heap Filter复核，NULL flags不新增求值，legacy timestamp原路径保留。实际功能门禁及全部首次结果、固定9进程的完整维护/查询wall、CPU、长尾、负数与漂移见[性能报告](performance-report-2026-10-30.md)和压缩证据（可选本地文件 `benchmarks/brin-operator-pruning-20261106.json.gz`）；不称完整PG BRIN、所有SQL提速或因果已隔离。性能外层runner因label覆盖退出1、九backend正常0，二者分开记录；原source/plan/complete=false回执保留，后续仅离线finalize，不重采样、不当产品故障。默认425保持，partial、Goal active。旧2374测试逐字不变+1 native=2375；679/659 roster、源248/头177、顶层CPP1113/全部1118、754MD/725保护记录保持，历史275，旧23gzip保持+新24。下方P23及更早段落为历史记录。


<!-- CURRENT_BRIN_MAINTENANCE_OPTIONS_20261106 -->

最新P23-C1修复BRIN在VACUUM FULL、加列、删列和TRUNCATE/reset重建时丢失pages_per_range：健康V3配置在重建前保存，宽度1和SQL默认128均保持；缺失/旧格式/损坏仍沿用64回退。生产只改TableManage.cpp四处捕获/四次传参。新协议42命令/12镜像/4路径检查、25相关原生、6专项协议、3自动统计均正常0；PG18.6共享35SQL/19,327字段、11真实metapage一致；恢复7worker/2477检查。

固定9个正常socket进程测量完整VACUUM FULL及其后7类查询，所有wall/CPU、尾部、控制项和负数见[性能报告](performance-report-2026-10-30.md)及压缩证据（可选本地文件 `benchmarks/brin-maintenance-options-20261106.json.gz`）。该修复保留用户配置，不代表所有操作均提速；REINDEX仅Btree、完整PG BRIN AM/增量维护/WAL、规划重复验证开销、Bloom/GiST非NULL空文本覆盖和P22数组ROLLBACK间歇超时仍开放。前批密集CPU回测+6.64%负面记录保持。本批partial、Goal active。源248/头177，2373旧测试字节不变+1=2374，679注册/659独立E2E；原273item状态不变、历史274；754MD/725保护记录/22旧gzip保持。下方P22及更早段落为历史记录。


<!-- CURRENT_BRIN_TYPED_SCAN_20261105 -->

最新 P22-C10 修复 BRIN 数值边界/NULL 状态并接入真实候选页扫描，支持普通 SQL/绑定后五类比较和 NULL 谓词、反向常量及 pages_per_range。23页 extent 的原生候选 cursor 实际只 fetch1页；完整谓词仍复核。格式组件 O2/ASan各5588、新原生1834、新协议101命令/25路径断言、真实PG18.6共享73SQL/10490字段及7恢复worker/2477检查通过。有限81原生80正常0+1父代TOAST中止；旧32协议29正常0+3父代相同失败，全部保留。

固定9个正常socket进程、4096×4、七类查询，服务器CPU减少（首轮／同旧回测）：高端窄范围 41.19%／42.36%；低端窄范围 48.68%／49.29%；非主键等值 25.78%／20.13%；不存在的范围 94.22%／94.12%；密集范围控制 -7.44%／-6.64%；主键控制 30.31%／28.42%；无对应索引列控制 7.79%／4.38%。所有wall/CPU/控制负数、原始帧和尾部见[性能报告](performance-report-2026-10-30.md)与压缩证据（可选本地文件 `benchmarks/brin-typed-scan-20261105.json.gz`）。新BRIN文件V3，旧1/2只作兼容读取/安全回堆，旧二进制不能读取V3；当前物理heap2保持，暂缓format2仍指wire/output，NetworkServer.cpp未改。REINDEX尚仅Btree、部分重写配置保存、PG opclass/revmap/增量维护/WAL/concurrent、SSI及特殊类型/来源路径等仍开放，不声称全部数据库操作或PG性能等价。本批partial，Goal active。源248/头177、测试2373，678注册/658独立E2E；原273对象状态不变、历史273，754MD/725保护记录和21旧gzip保持。下方P21及更早段落为历史记录。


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

详见[性能报告](performance-report-2026-10-30.md)与压缩原始证据（可选本地文件 `benchmarks/like-prefix-scan-20261105.json.gz`）。本批仍为partial，Goal active。


<!-- CURRENT_ORDINARY_QUERY_PROFILE_20261105 -->

## 普通查询的规划元数据与解析开销（2026-11-05，P16-C2）

本批在一次普通查询规划内复用关系schema，并按需各读取一次B-tree/Hash/Bloom/GiST列清单；主键与不可能使用位图/GiST的条件省去无用发现。普通表达式先排除不可能的类型常量前缀，避免对数字、表达式分隔符前的列名做推测类型解析及异常处理。真正的限定/引号/修饰/复合类型常量与显式CAST仍使用原声明语法。

交错的8倍调用补测，父代／最终C2／同一父代回测各3进程；wall中位数变化（正数为减少，相对首轮／回测）为：热点等值（3200行）12.15%／-1.12%；低频等值（1行）15.17%／18.32%；不存在等值（0行）17.94%／14.60%；主键等值（1行）25.52%／19.68%。全部短时及补测的正负结果保留，不能推广为全部操作或PG速度。

最终C2通过原生13068与独立冷读105检查、32个规划/存储入口和14个语法入口；另2个冷目录原生入口保留父代完全相同的严格失败。新65条协议命令含10个实际扫描断言，原有73条等值协议通过；另30个相关旧协议入口27通过、3个严格失败与父代完整观察相同。实际PG18.6的共享25条SQL仍为7331/7331逻辑单元格、9/9行估计一致，8/9路径相同；不是完整兼容验收。

详见[性能报告](performance-report-2026-10-30.md)与压缩原始证据（可选本地文件 `benchmarks/ordinary-query-profile-20261105.json.gz`）。本批是普通读取partial进展，Goal active。


<!-- CURRENT_EQUALITY_SCAN_COST_20261105 -->

## 普通等值查询的实际扫描选择与完整网络成本（2026-11-05，P15-C7）

本批让普通原生标量堆表查询实际消费基于ANALYZE频率的扫描选择：热点等值可选顺序扫描，低频等值和主键保留索引路径。此前只修改规划器时，无ORDER BY的普通查询仍绕开物理计划；现在结构化输出已接通，并修复无可用索引OR的显示文本合并，以保留重复行、NULL、空串和换行。B-tree、位图AND/OR与GiST在探测前取得语句快照，并在快照不适合当前索引或探测期间提交边界改变时读取完整可见堆候选，再做原条件检查。

这是普通读取的partial进展，使用现有原生 `.stats` 中的MCV/计数；尚未让优化器全面消费新的typed `.analyzed_statistics` 槽。普通EXPLAIN的文本缓存键现包含精确的实时成本设置；没有修改已暂缓的retained/custom/generic规划、参数、portal/format2或mutation/provider生命周期。当前私有普通后端P15-C7 SHA256为 `3ff5f16a9cc3a223d6618db87d8a5bbe85240dfd4c08cfdceafeb6ba49c03d3a`。默认根程序425与既有服务保持；Goal active，PostgreSQL整体功能仍partial。
同一4096行×3列、同一真实SQL与完整网络返回，父代／最终C7／同一父代回测各3进程，固定9个完成测量的进程，不重试计时查询；另两次在基线装载/启动阶段失败、没有计时样本，完整保留。wall中位数相对首轮父代／回测的变化（正值为减少、负值为增加）：热点等值（3200行）12.51%／2.45%；低频等值（1行）-5.57%／-5.47%；不存在等值（0行）77.31%／77.36%；主键等值（1行）-11.11%／9.44%。正负变化均如实保留；仅代表这四个普通读取负载，不能推广为全部操作、通用吞吐或PG速度。

新原生13068检查与独立冷读105检查通过，纯频率组件O2及ASan/UBSan各17检查（启用泄漏检测）。24个相关原生入口实际正常0，含完整7worker恢复1974检查和14份子进程完整输出；这些入口实际链接最终C7的61个核心对象。新73条普通协议命令正常0，验证实际扫描计数、全部行值/NULL及旧快照；26个旧协议入口中23正常0，另3保留与父代一致的严格失败，未称全套通过。真实PG18.6对共享25条命令的7331个逻辑单元格全部逐字相同，9个EXPLAIN行数相同，8个扫描选择相同、1处成本边界扫描选择不同。

原始测量、失败与独立复核见压缩机器归档（可选本地文件 `benchmarks/equality-scan-cost-20261105.json.gz`）和[性能报告](performance-report-2026-10-30.md)。


<!-- CURRENT_PG_STATS_SOURCE_20261105 -->

## pg_stats 完整基础查询与读取成本（2026-11-05，P14-C6）

本批接通实际 `pg_catalog.pg_stats` 的17列基础SQL查询、参数为零的纯Describe、文本/二进制/混合结果格式，以及实际 owning anyarray 输出；支持已测的过滤、投影、排序、LIMIT、别名、CTE和JOIN。每次查询只读取当前数据库的真实统计与目录，重用本次查询内的关系/属性索引和每关系一次的物理模式校验，减少逐列重复扫描、模式复制和文件散列。

本节更新下方P13当时“17列SQL尚未接通”的结论；下方历史批次保留当时事实，当前状态以本节为准。当前私有普通后端P14-C6为 `9362b02aba17d45038702211ba42a6a1d797ef3580d97edb8ffabce80e0f63b6`。默认根程序425和既有服务未切换，Goal保持active；整体PostgreSQL功能仍为partial。
同功能未索引C2／最终C6／同一C2回测各3进程，每进程先1次不计时完整查询，再计时3次完整17列SQL查询API。16张表×30列×32行，实际512行/15360存储单元格/1696个NULL；每次查询返回480行×17列。wall中位数384.334／245.178／379.841ms，降低36.21%／35.45%；process CPU中位数392.205／254.151／387.508ms，降低35.20%／34.41%。这是该负载的完整原生SQL API对照，不是任意查询、网络端到端、已发布父代或PostgreSQL速度对照。所有9个样本及长尾保留。

新原生109检查与独立冷读90检查、投影组件O2和ASan/UBSan各548检查通过；34个相关原生入口全部正常0，包含完整7worker恢复1974检查及14份完整子进程输出。普通后端新协议26条SQL及旧标量25/数组19/范围19条自动统计协议通过。真实PG18.6同26条协议命令991个字段值：938逐字相同、53处严格差异保留；17列二进制153项中145相同、8处为实际存储宽度差异，六种范围的24个直接二进制值全部相同。另510个有限float4输入的文本和二进制身份均与PG一致。没有全库SAN或整体PG等价结论。

原始测量、失败及逐字复核见压缩机器归档（可选本地文件 `benchmarks/pg-stats-source-20261105.json.gz`）与[性能报告](performance-report-2026-10-30.md)。


<!-- CURRENT_ANALYZED_RANGE_COLLECTOR_20261105 -->

## 范围统计采集与完整 ANALYZE 成本（2026-11-05，P13-C2）

本批新增六种内置范围类型int4range/int8range/numrange/daterange/tsrange/tstzrange及实际范围域的ANALYZE采集：独立排序下界和上界、保存范围边界与长度直方图、空范围比例、NULL比例和实际存储宽度。边界保留包含关系、无界端点和子类型语义；本次样本局部缓存解析键，避免排序时反复解析。

最终私有普通后端P13-C2为 `3593b23e5e142605fe71149daec3347015003fb7a84d8a2505c80578e4e77a5d`，默认根程序425保持。完整pg_stats目录/17列SQL及output-only anyarray尚未接通，两条实际探针仍严格失败0A000。多范围尚缺真实目录/存储拥有者；本批仍为采集阶段的partial进展，Goal active。
本批同功能未缓存C1／缓存C2／同一C1回测，各3进程；每进程2048行、1个整数和六种范围，先1次不计时预检，再计时3次完整ANALYZE API。process CPU中位数388.224／201.363／391.997ms，降低48.13%／48.63%；wall中位数441.019／250.031／456.067ms，降低43.31%／45.18%。所有9次原始测量均保留；这不是任意SELECT、父代已发布后端或PG速度对照。

原生范围845检查及冷读262通过；组件O2和ASan/UBSan各43检查（启用泄漏检测，非全库SAN）。21个相关原生入口含完整7worker恢复1574检查全部正常0。原数组786+冷读191、标量641+冷读2、范围19条/数组19条/标量25条协议SQL通过。真实PG18.6同一520条SQL对照18列243项：229相同，14处严格差异保留（13处存储宽度、1处numeric NaN长度排序）。没有PG整体通过结论。

原始测量、失败和复核见压缩机器归档（可选本地文件 `benchmarks/analyzed-range-collector-20261105.json.gz`）及[性能报告](performance-report-2026-10-30.md)。


<!-- CURRENT_ANALYZED_ARRAY_COLLECTOR_20261105 -->

## 数组统计采集与完整 ANALYZE 成本（2026-11-05，P12-C3）

本批把真实数组存储输入接到同一次ANALYZE采样：保存整数组MCV/直方图/相关性，以及常见元素、按非NULL数组计算的成员频率和不同元素数直方图。实际验证integer/text/numeric/boolean/float8数组的NULL、空数组、字面NULL、重复值、多维/下界和冷读；其他元素类型及全部PostgreSQL功能仍需分别验收。

最终私有普通后端P12-C3为 `7d3cc2a1353c105ecac62579a919ec96d088cd325fa74234bc47252061e1029a`，默认根程序425保持。完整pg_stats目录/17列SQL与output-only anyarray尚未接通，两条实际探针仍严格失败0A000；本批是采集阶段的partial进展，Goal active。
完整ANALYZE对照为本批同功能未缓存C2／缓存C3／同一C2回测，各3进程；每进程2048行、1个整数和3类数组，先1次不计时预检，再计时3次完整API。process CPU中位数1243.545／164.180／1296.411ms，降低86.80%／87.34%；wall降低85.86%／86.87%。最终版685.690ms wall长尾保留。此结果限于该负载，未测任意SELECT或PG速度。

原生数组786检查及冷读191通过；计算组件O2和ASan/UBSan各32检查（启用泄漏检测，非全库SAN）；17个相关原生入口含完整7worker恢复1574检查全部正常0。原标量641+冷读2、数组19条协议SQL和原标量25条协议SQL通过。真实PG18.6同一554条SQL对照14列325项：301相同，24处严格差异保留（11宽度、11collation OID、2处相同频率元素的截断选择）。没有PG整体通过结论。

原始测量、失败和复核见压缩机器归档（可选本地文件 `benchmarks/analyzed-array-collector-20261105.json.gz`）及[性能报告](performance-report-2026-10-30.md)。


<!-- CURRENT_ANALYZED_SCALAR_COLLECTOR_20261105 -->

## 标量统计采集与 ANALYZE 优化（2026-11-05，P11-C4）

本批把真实ANALYZE扫描接入标量统计快照：保留NULL、实际存储宽度和原始扫描顺序，按统计目标维护有界样本，生成signed float4 distinct、MCV、排除MCV后的直方图及相关性。数组/范围专用采集、完整继承/表达式索引统计、真实pg_stats目录源和anyarray输出仍待完成；不是完整17列SQL功能验收。

最终私有普通后端为P11-C4 `e1cab6f6…`；默认根程序425保持。原生641检查及fresh冷读2检查通过，统计计算组件O2与ASan/UBSan各22检查通过（启用泄漏检测，非全库SAN），16个相关原生入口全部正常0。普通Main的CREATE/INSERT/ANALYZE/SELECT四条命令通过，464B实际快照独立解码核对两列；两条完整pg_stats SQL探针仍严格失败0A000，服务器正常0。

相同输入、匹配en_US默认排序规则的真实PG18.6对照共189项：184相同，保留3处实际存储宽度差异和文本槽2处collation OID差异（本地0/PG100）。样本边界按独立样本检查有效范围，不要求随机结果相同。原C-locale参考的文本相关性差异也保留；没有修改SQL语料以取得通过。

仍不能称为PostgreSQL等价：完整17列目录源/真实view与属性身份、anyarray输出、其他类型采集、继承/索引所有者、DDL/恢复和既有权限消费者尚未完整验收。CPU52%左右为本批同功能ANALYZE对照，非PG速度或全库提速。原273项状态22/166/70/15不变、历史262、Goal active。见[性能报告](performance-report-2026-10-30.md)。


<!-- CURRENT_ANALYZED_STATS_SNAPSHOT_20261105 -->

## 完整统计视图的快照基础（2026-11-05，P10）

P10完成完整17字段/7类槽的拥有值快照基础，保存真实的关系/属性/继承键、类型声明、操作符和collation身份及可空numbers/values。真实PG18.6确认数组列MCV的元素OID1007、常见元素23、范围长度701，以及多范围bounds使用范围3904；本模型可保存这些不同身份。

SQL侧尚未接入：两条完整17列探针仍0A000，采集算法、真实view/attribute来源、anyarray输出和现有权限消费者接入仍待实现，不以内部组件通过关闭pg_stats或原功能族。编码CPU对照只针对本批新组件，未测PostgreSQL性能或普通SQL提速。[报告](performance-report-2026-10-30.md#完整统计视图的快照基础2026-11-05p10)与归档（可选本地文件 `benchmarks/analyzed-statistics-snapshot-20261105.json.gz`）。

原273项仍为22 complete /166 partial /70 unverified /15 deferred_by_user；Goal active。下方旧节保留各批次当时结果。


<!-- CURRENT_STORAGE_LIFETIME_20261105 -->

## 存储退出期生命周期（2026-11-05，P9-C2）

P9-C2 `30c57ca8…` 补的是本项目存储生命周期可靠性：两处实际use-after-free已修复，原七阶段恢复及完整Memcheck本次通过。它不等于PostgreSQL完整恢复/epoch/跨进程准入或所有退出时序等价。正常Main保留5项探针元数据差异，完整17字段pg_stats仍为后续工作。

本批9次完整恢复对照未证明稳定提速；没有重测PostgreSQL速度或全部35操作/36查询。默认425保持。原失败与新版本证据见[报告](performance-report-2026-10-30.md#存储退出期生命周期2026-11-05p9-c2)及归档（可选本地文件 `benchmarks/relation-list-engine-lifetime-20261105.json.gz`）。

原273项仍为22 complete /166 partial /70 unverified /15 deferred_by_user，Goal active。下方旧节保留当时版本的结果。


<!-- CURRENT_RESTORE_TRANSACTION_HORIZON_20261105 -->

## 物理恢复事务号水位（2026-11-05，P8-C3）

本批P8-C3 `d778afbd…` 参照恢复后事务分配器必须超过导入事务号的原则，补入本项目公开恢复的只读水位扫描和持久推进；这不等于PostgreSQL的WAL恢复、epoch/wrap或并发机制。较早目标首次探针1→4行得到实际验证，正常Main仍有5项探针元数据差异，最终七阶段原生验收仍因advance阶段异常退出而严格失败。

第二轮仅比较本项目旧P7-C1/C2/C3/旧P7-C1：C3 wall p50较两次旧版低4.16%/6.42%，process CPU低2.47%/3.17%。第一轮C2慢项、6.8秒与18.5秒长尾不删除；没有PostgreSQL速度或完整35/36新结论，默认425未提升。跨进程准入、完整恢复失败及完整17字段pg_stats仍开放，不能把少数字段renderer当视图完成。详见[完整报告](performance-report-2026-10-30.md#物理恢复事务号水位2026-11-05p8-c3)和机器归档（可选本地文件 `benchmarks/restore-transaction-horizon-20261105.json.gz`）。

原273项仍为22 complete /166 partial /70 unverified /15 deferred_by_user；Goal active。下方旧节保留各批次当时结果，不能覆盖本节的失败与范围。


<!-- CURRENT_BACKUP_ANALYZE_20261104 -->

## 备份摘要与 virtual 列统计（2026-11-04，P7-C1）

当前 P7-C1 `724c1147…` 按PG18.6跳过virtual列统计，普通/STORED与真实NULL/TOAST控制通过。原生20控制修复6项失败，SQL34仍17项差异，qualified pg_stats视图、部分语法与协议帧尚待补齐；原273项没有功能族关闭。

本批只有内部C8/C1/C8速度对照：完整备份wall p50为737.771→587.376→677.477ms，较两次旧版低20.38%/13.30%；四DDLwall p50为2快/2慢，ALTER与TRUNCATE慢于两次旧版。没有新的PostgreSQL速度采样或整库倍率。原有旧→旧恢复探针失败及独立四组成功对照分别保留，完整35操作/36查询未验收，默认425保持。[完整数据与边界](performance-report-2026-10-30.md)。

原273项仍为22 complete /166 partial /70 unverified /15 deferred_by_user；Goal active。下方按批次保留当时记录，当前状态以本节为准。


<!-- CURRENT_GENERATED_DEMAND_20261104 -->

## 虚拟生成列读值需求与完整 SQL 实测（2026-11-04）

当前源码P6-C8 `45264111…` 的针对性258观察为238通过/20差异，新增82整项通过、无整项回退；另保留6个Simple描述符组件损失。原767观察仍129差异，完整结果与冻结旧版/C6一致。原273族状态不变，未认定完整类型、DML、目录或协议族完成。

正常C2/C8/C2的四条100行/八virtual SQL全部正确，SELECT * p50为923.223/80.538/916.453ms，CASE未选g1为863.623/21.730/871.064ms。PG18.6本批仅有功能参考，没有新的PG速度采样或整库倍率。完整35操作/36查询尚未对C8验收，默认425保持；[全部数据和剩余边界](performance-report-2026-10-30.md)。

原273项仍为22 complete /166 partial /70 unverified /15 deferred_by_user；Goal active。下方旧批次保留当时事实，当前状态以本节为准。


## ANALYZE 与 REINDEX 成本优化（2026-11-04）

本批源码 P5-C2（a3baaca6…）优化同次 ANALYZE 的类型/locale 比较和真实行 NULL 位图，以及 REINDEX 逻辑 map 保留。C++17、原维护频率/持久化和用户暂缓边界保持。ANALYZE p50 369–403→74 ms，范围 UPDATE 600–650→389 ms；完整 35 操作为4快/28慢/3居间，36组查询为4快/6慢/26居间，整体性能提升尚未验收，默认仍为425，现有服务未重启。

本批是425/C2/425内部实测，没有新PG速度测量或功能族关闭。原273仍22 complete /166 partial /70 unverified /15 deferred_by_user，生成列需求/赋值与更多组合仍开放；Goal active。

详见[完整性能报告](performance-report-2026-10-30.md)和本批机器归档（可选本地文件 `benchmarks/analyze-reindex-main-costs-20261104.json.gz`）。下方旧批次保留其当时结论，当前以本节与报告首节为准。

## C4功能与完整成本记录（2026-11-04）

当前源码C4（9d85c688…）补入RETURNING纯声明与真实来源元数据、虚拟列拥有值及部分MERGE来源输出。新增123原生控制122通过/1个严格元数据差异，新132协议对照全过，原56项为55通过/1差异；273项状态未变，Goal继续active。

实际35操作为7快/19慢/9居间，范围UPDATE及REINDEX仍慢；36组完整查询25快/2慢/9居间。未通过本机默认程序的整体性能提升验收，默认仍为425（425165af…），现有服务未重启。独立API512行的分配/CPU收益及空表/单行负值分开报告，不能概括为所有数据库操作已提速。

固定301仍188匹配/113差异，其他四组结果未变；生成列赋值/需求、历史位图、quoted routine元数据、更多目录/输入/来源形式仍开放。原273为22 complete /166 partial /70 unverified /15 deferred_by_user，251项未标记完成。新数据为内部425/C4/425对照，没有新增PG速度测量或稳定跨版本倍率。

详见[本批报告](performance-report-2026-10-30.md#returning-声明真实行值与操作热路径2026-11-04)及机器归档（可选本地文件 `benchmarks/returning-declarations-hotpaths-20261104.json.gz`）。以下为历史记录。

## 本批局部能力与距离（2026-11-03）

C3 `425165af…` 在真实RETURNING所有者内保存已经求值的拥有值，并补入实际目标及OLD/NEW物理数组的输入物化；正常binary结果中的记录字段、数组形状和NULL有新增严格控制。固定301与PG18.6参考为188匹配/113差异，相对S3的201差异改善88项；新56项从C8的20差异降至8。剩余6项别名描述符、虚拟数组和历史位图仍是普通缺口，没有认定完整类型/协议/DML族完成。

辅助求值循环的请求次数与字节减少，但公开游标512行分配不变、单次冷CPU20.750→35.862ms变慢；没有新的PG速度对照，也不能将局部构造收益解释为整SQL或所有数据库操作加速。

只读共享内置函数注册表用于减少重复构造，同时保留实际实例覆盖、时钟及参数求值期间的回调替换；这属于本项目内部实现，不代表与PG执行器等价。C3原生选取57为56/1，协议选取32为24/8；最终S3/C3/S3全部36组查询p50低于两次S3：相对首/末降低2.05–33.76%/1.76–29.81%，基线漂移−22.57%至+11.58%。另一组C8/C3/C8的35类操作仍为18快/2慢/15居间，保留update_range、reindex慢项及−90.28%至+130.91%漂移；两种对照不拼成跨版本稳定倍率，没有新的PG速度对照或统计显著性结论。完整代别与原失败见[本批报告](performance-report-2026-10-30.md#内置函数注册与复合-returning2026-11-03)。原273仍22 complete /166 partial /70 unverified /15 deferred_by_user；独立机器归档见全部原始统计（可选本地文件 `benchmarks/function-registry-returning-20261103.json.gz`）。以下C8/C7为历史评估。

## 当前评估（2026-11-03）

C8 `91d339db…` 保留原始类型行物化的局部分配优化，没有扩大类型、目录或DML的兼容范围。26原生/31协议选取集及301/83/111/68/16固定观察与C7连续，301仍有114差异、REGTYPE68仍有11普通缺口；原273状态不变。

512行公开游标累计请求与字节减少，但完整查询36组为5快/18慢/13居间：64kB为0/9/3，4MB为4/2/6，16MB为1/7/4。两次S3基线漂移全部保留，不能用跨窗口数据构造稳定C7→C8倍率，也没有新的PostgreSQL速度采样。源码保留该优化，默认安装仍为S3；详见[本批报告](performance-report-2026-10-30.md#原始类型行物化分配优化2026-11-03)及机器归档（可选本地文件 `benchmarks/owned-datum-primitive-20261103.json.gz`）。

前批C7评估（保留原结论）：

C7 `f135335e…` 将真实复合值、声明元数据与普通格式 1 的结果编码连通，并补入 REGTYPE/REGTYPE[] 的持久身份。固定 PG18.6 参考的 301 项观察仍有 114 差异；相对 AA52 的 201 差异改善 87 项，没有把剩余或旧失败算作通过。83 项数组位图/CAST 与 111 项多态数组控制各保留两项 SHOW/UTC 配置差异；REGTYPE 物理 68 项为 57 通过/11 差异，正常参数 16 项通过。

新原生三个入口共 38 控制通过；C7 最终选取的 26 原生入口全过，31 协议入口为 24 通过/7 个既有失败入口。C5 完整 106 原生的 105/1 与 95 协议的 86/9 继续按 C5 代别记录，不能称 C7 全量 106/95 重跑。全部原始差异、来源和未完边界见[本批功能与成本报告](performance-report-2026-10-30.md#拥有值的复合类型输出与引用类型存储2026-11-03)。

复合 binary RETURNING、更多 UPDATE WHERE/SET 输入加载、域数组/命名复合目录、数组位图历史、legacy typmod 和 ALTER USING 仍是普通缺口，未新增暂缓。资源55通过；36组速度为4快/23慢/9居间，C7未通过默认安装性能门，根目录保持S3。分配与字节额外成本也已记录；没有新的PostgreSQL速度对照；原 273 仍为 22 complete /166 partial /70 unverified /15 deferred_by_user。以下为前批记录，保留其当时输入与结论。

上一批未接受研究记录：

最新调查基于 `3d576b8b`：两版窗口暂存候选均未接受，安装程序仍为S3 `aa52b5fe…`。scratch2虽减少重复分配，整SQL36组仍为12快/8慢/16居间，4MB+16MB为2/8/14；基线漂移全部保留，未获得稳定跨预算收益，不能引用单一快项宣称整体改善。
新增固定301类型协议观察的实际PG18.6参考通过严格结构/预期错误/原始值验证；S3和两候选逐项相同，各保留201差异。普通REGTYPE物理声明/存储、domain-array身份、named composite、真实record/array二进制值传递等仍有缺口；隔离提案未应用，R151暂停子项不恢复。没有新的PG性能采样，也不更新旧35操作速度倍率。
原273仍22complete/166partial/70unverified/15originaldeferred；完整数据与接受边界见[本批报告](performance-report-2026-10-30.md#窗口暂存分配与类型输出调研2026-11-03)。以下记录继续按各自历史输入解释。

本页总账及 35 类 PG 性能对照以源码输入 `9b71e118` 为准；随后在 `e7dcd673` 上完成下述 Top-N 批次。
之后在 `17df7ff3` 上补充普通非分区 TableScan 按页扫描，局部验证范围分别记录，不重写历史 PG 样本。
随后以 `bcde5b3e` 补充普通 LIMIT 接入及正常格式下的顶层 SQL 运行错误前缀，见下方最新局部记录。
再以 `d09cb6c1` 实现普通物理排序的内存预算、匿名临时文件归并和受支持的真实 SQL 接入，其他排序分流仍分别开放。
随后基于 `471dad3f` 完成普通物理 Sort 最终按需归并、NULL 绑定恢复和错误清理；其他查询慢值仍未解决。
再基于 `049c0bce` 接通会话 work_mem 与普通物理 Sort 的实际预算，配置函数和完整例程/算子治理仍开放。
随后基于 `d8533bc9` 为普通类型化/多键排序增加预算、完整快照和比较缓存，其他排序/算子边界继续分别开放。
再基于 `8a8532a0` 接入普通 UNION ALL/VALUES 的预算排序、真实 VALUES 查询子句和枚举输出描述符；其他集合分流及完整参数推导继续开放。
前批基于 `baba4bcb` 扩展普通 UNION ALL 全局计数表达式、VALUES/集合根 FETCH `c_expr` 和实际选中上下文的参数声明推导。
前批基于 `9f019ffa`，最终 C9 程序 `c696d3b2` 接入 Main/Core/真实 SQL 子查询共用的类型化窗口宿主；
窗口内存治理、通用 Core JOIN lowering、完整参数推导及其他 PostgreSQL 能力仍开放。
随后基于 `b04db801`，C1 程序 `56d06bca` 仅补入窗口私有整数键缓存；窗口预算和上述功能边界不变。
本批基于 `d7793044`，当前 S3 程序 `aa52b5fe` 保留 S2 的实际窗口定义/排序投影共享规则，并让结果映射和顺序均未改变的 stage 使用原类型化执行循环；仍不是任意表达式或所有 volatile 调用的全局合并。
产品仍为 0.2.0 / C++17，仓库既定行为基线为 **PostgreSQL 18.6**。
本项目已有真实的单机数据库内核，但距离 PostgreSQL 级别的通用功能、规模扩展和生产验收仍有明显差距。
这次更新复核总账、当前源码和测量记录，不重新认定 273 项要求已经验收，也不变更用户暂缓范围。

功能差距不能用 SQL 关键字数估算；性能差距也不能从本项目优化前后的倍率推算。
当前有限子集可用于独立数据目录中的开发和研究；尚无证据支持无差别替换 PostgreSQL、完整扩展生态或生产 SLA。
兼容性声明继续受[契约](compatibility-contract.md)约束：客户端互操作 A 门、行为兼容 B 门均未宣告通过。

## 功能距离：273 项总账仍有 251 项未标记完成

| 总账状态 | 数量 | 应如何理解 |
| --- | ---: | --- |
| `complete` | 22 | 总账已有完成标记及历史引用；本次没有逐项重新验收 |
| `partial` | 173 | 存在实现或局部验证，仍有语义、边界或验收缺口 |
| `unverified` | 78 | 尚待验证是否满足该项要求 |
| `deferred_by_user` | 0 | 此前暂停的工作均已恢复 |
| 合计 | 273 | 仍有 251 项未标记完成 |

**22/273 = 8.1% 只是总账条目的标记比例，不是 PostgreSQL 功能完成率。**
22 项中，13 项属于项目语法偏移/拒绝假成功，3 项属于工程与版本策略；各条目工作量也不相同。
不能据此说“只实现了 8.1%”，更不能沿用旧页未证实的“95% 语法覆盖”作为成熟度。
[细化条款](review-requirement-clauses.json)目前只拆解了原始 273 项中的 3 项，另 270 项待拆解；
局部测试通过不能自动关闭整个功能族。

以下计数直接来自 [gap-progress.json](gap-progress.json)，与[原始审计](postgresql-18-gap-audit.md)保持一致：

| 功能族 | 总项数 | complete | partial | unverified | 用户暂缓 |
| --- | ---: | ---: | ---: | ---: | ---: |
| P0前置条件 | 16 | 0 | 15 | 1 | 0 |
| SQL/目录/类型/函数/约束 | 72 | 4 | 67 | 1 | 0 |
| 查询与DML | 19 | 0 | 19 | 0 | 0 |
| 优化器与执行器 | 17 | 0 | 8 | 9 | 0 |
| 索引 | 15 | 0 | 4 | 11 | 0 |
| 事务/锁/VACUUM | 16 | 2 | 10 | 4 | 0 |
| 存储与WAL | 16 | 0 | 15 | 1 | 0 |
| 复制/备份/HA | 17 | 0 | 12 | 5 | 0 |
| 协议与客户端 | 14 | 0 | 8 | 6 | 0 |
| 安全 | 13 | 0 | 0 | 13 | 0 |
| 监控与运维 | 16 | 0 | 7 | 9 | 0 |
| 扩展与FDW | 13 | 0 | 1 | 12 | 0 |
| 工程与生产验收 | 15 | 3 | 1 | 11 | 0 |
| 项目语法偏移 | 14 | 13 | 0 | 1 | 0 |

2026-12-26 [恢复全部暂停项](deferred-scope.md)。原有 15 项重新计入待验证，其他单独暂停的问题仍归到所属功能项。

前批类型化排序局部记录：39 原生全过、完整所选 26 协议为 25/1，新 108 在 PG/最终程序全过，既有 463/40 暂缓差异保持。
9 项实际 Main 资源检查证明普通无 ARRAY 的多键/表达式排序也在低预算落盘；输入边界分配显著下降，但全查询峰值与普遍加速没有由此获得证明。
三个预算及一次高预算复测的 1,584 个延迟样本完整列于[本批报告](performance-report-2026-10-30.md#普通类型化排序的预算与比较缓存2026-11-02)，不能沿用历史倍率代表最新版本。

前批集合/VALUES 局部记录：44 原生全过，新 347 协议控制及额外 52 类型阶段观察在 PG/最终程序全过。
完整 31 协议首轮 29/2，未发 SQL 的启动连接失败同源复测通过；既有 463/40 暂缓观察逐字节不变，最终逐入口复核为 30/1。
新增52永久协议入口独立验证通过；全部32个已运行入口按各自最终结果复核为31/1。
七项 Main 资源、35 类操作有限检查及匿名文件内强杀/重开通过；完整新旧速度对照和未解决的慢值见[集合排序与 VALUES 报告](performance-report-2026-10-30.md#集合排序预算与-values-查询子句2026-11-02)，不能用历史倍率代表最新版本。

前批集合键优化：45原生全过，33协议32/1；新66在PG/前版/新版全过，原463/40暂缓日志相同。
实际整数排序窗口改善；1980样本保留全部漂移和慢控制，见[集合键缓存报告](performance-report-2026-10-30.md#集合整数键缓存与比较参数复制2026-11-02)。原273状态与整体PG差距不因该局部优化关闭。

当前已接入的普通 UNION ALL 支持全局 LIMIT/OFFSET 表达式，括号与未括号根共用实际执行路径；VALUES/集合根还支持 FETCH 的参数、函数调用和括号表达式等 `c_expr` 计数。
全局计数只看到空本层及真实祖先作用域，不把集合输出别名或分支 FROM 误当作可用变量；分支自己的局部计数单独生效。
执行时 OFFSET 先于 LIMIT，计数为零时不打开分支；动态 NULL count 不限行数，区别于裸 NULL FETCH WITH TIES 的分析错误。
有限且加法安全的动态上限可用于 Top-N，逐次重置；后续 NULL/不限行数撤销旧界限，WITH TIES 不截断同行输入。
未知 OID 输入按实际选中上下文推导声明的支持仍为 partial，计数结果 bigint 不等于所有输入类型 bigint。
受支持的合法窗口标量子查询现已使用真实窗口宿主；本层计数直接调用窗口函数仍经 AST 分析报 `42P20`。
其他集合运算、普通 SELECT 动态计数、完整函数签名推导和原始 QRY-06 功能族未完成。

窗口宿主执行真实行源、过滤、窗口投影和最终子句，支持已验证的 derived/CTE、Main SourceContexts JOIN 与外层关联，
按实际原始子句保留命名继承、ROWS/RANGE/GROUPS/EXCLUDE 和 frame 初始化身份。
排名及受支持的普通窗口聚合保留实际结果类型、NULL 和对象元数据；有限 INTERVAL 除法及 AVG 修正余数换算与舍入。
完整输入键每行按需求只求值一次，匹配的投影、窗口参数/FILTER 和后续 stage 复用拥有值；
241 项输入键协议的规范化值、计数及消息字节与 PG 18.6 一致，frame offset 不参与这种共享。
实际生产者保证最终 ORDER 为既有顺序的兼容前缀时省去最终 Sort，反向/不同表达式等反例仍保留排序；
窗口 WITH TIES 使用已有键并保留边界行预读、OFFSET 和投影/参数的求值需求。

这仍是有限实现：窗口 stage 排序、分区和历史行驻留内存，不受 work_mem 约束且没有 spill；
统计窗口聚合的合法签名仍报 `0A000`，window DISTINCT、内部 ORDER BY、数组值 ARRAY_AGG、
完整聚合族及 temporal in_range 尚未完成。正常执行的这些改进不改变保留计划、参数帧/provider、
portal 或其他既有暂缓范围，也不关闭 QRY-06、QRY-08 或原 273 项。
前批 C9 的 1,000 行共同窗口对照中，first/last/nth 组合相对旧回测约快 5.15–5.84 倍，其他七类在各预算仍较慢；
旧窗口最终排序与新TypedSort的资源策略也不同，不能称全部查询加速或据此更新历史PG倍率。
前批宿主证据和速度限制见[类型化窗口宿主报告](performance-report-2026-10-30.md#类型化窗口宿主与有序输出复用2026-11-03)；
历史失败与慢值保留，不能据此宣称普遍加速或完整回归全绿。

前批 C1 的唯一生产变化是私有窗口实现 `85aef835`：仅在实际非 NULL、非枚举比较中，
双方原始类型相同且为 `smallint`/`integer`/`bigint`，真实已绑定 OID 为对应的 21/23/20 时，
按拥有值的 stage/key 单元惰性解析并缓存精确整数。OID 0、真实 domain、缺权威 OID 的类型别名或隐藏表达式、
全串解析失败或范围溢出均回到原比较 owner；原本支持的表达式不会因此新增拒绝。
三类参数来源、frame/context/provider、Main、共享比较器和 R185 helper 原文不变。

每个缓冲 Input 都增加 vector 头及外层容量占用，回退行也不例外；payload 和 stage OID 元数据按需分配，
close 释放行内 payload/元数据后，外层容量仍可保留至图销毁。窗口仍无 work_mem/spill，累计分配请求下降不等于 RSS 下降。
额外 allocator 18 进程/162 快照全部完成：整数 1,000 行控制首/末行 uordblks 中位差 +68,160 B，
文本 +22,544 B、单行 +48 B，close 后仍有容量保留；快照不能证明精确 live、真实峰值或 RSS 改善。
该 C1 批次的 71 个 native 入口通过（新 36 控制），61 个协议入口为 56 通过、5 失败；
新 143 控制的 14 项既有差异与 C9 全部 actual 相同，原四个失败入口的观察也保持不变。
共同八类 public cursor 独立执行阶段进程 CPU p50 降低 41.85–61.90%、C++ 分配请求减少 53.89–63.96%。
另行完成的整 SQL 24 组中，4 MB/16 MB 的 16 项 p50 均比两次 C9 低 22.3–39.1%；
64 kB 仅 2 项比两旧都快、3 项比两旧都慢（partition_lag、running_sum、partition_full_sum），其余混合。
C9 首/回测在 64 kB 的漂移 +13.2% 至 +75.8% 全部保留；不据此宣布七类慢值全清、统一加速或改写 old58/PG 倍率。
前批 35 项数据正确但 shutdown 失败的整入口仍为失败，本批未重跑。
方法、准入和限制见[窗口整数键缓存报告](performance-report-2026-10-30.md#窗口整数键缓存与实际执行成本2026-11-03)。

中间候选 S2 在同一真实窗口 stage 内复用等价非 volatile 调用；含 volatile 参数的复用还要求真实最终 Sort 保留下层排序输入投影，
并只用于最后一个实际需要的窗口 stage。先保留必须提前计算的完整目标，再抽取推迟目标中的完整窗口节点，
共享与执行次序都服从该序列；不能跨不同 winref、独立 SQL child 或保留包装表达式的子节点随意合并。
原调用/结果列/需求、参数 frame/context/provider 均保留；代表按本次实际需求选取并分发完整拥有值，末个别名 move，不跨行或重开缓存结果。
准备期 v4 惰性构造可能匹配者的身份，并只在本次准备 memo 原 AST 元数据，不改原规划、分组聚合或共享排序 helper。

新 220 项严格 PG 18.6 对照在 S2 全过，前 C1 的 27 项差异全部消除；原 143 项由 14 失败降至 8，原四个失败入口的 1641 项观察保持原样。
72 个 native 入口通过；首次完整协议 62 个入口为 56/6，其中一次连接启动失败时尚未执行该入口的 190 项 SQL。
保留初失败后，同源 S2 独立 190 项复核 0 预期差异，最终 62 个独立入口为 57/5，未把复核计作新增入口或删除失败历史。
以下为相同 512 行 heap、真实已绑定 public cursor 的 warm 区域累计 C++ 分配请求；包含 restart、完整消费、关闭和 owning 接收，初次建图在外。

| 查询控制 | C1 请求次数 | S2 请求次数 | C1 / S2 请求字节 |
| --- | ---: | ---: | ---: |
| LAG 一份 | 226489 | 226490 | 25625206 / 25625214 |
| LAG 两份 | 419723 | 232335 | 48048290 / 26317466 |
| LAG 四份 | 806565 | 244394 | 92906086 / 27713486 |
| SUM 两份 | 44542 | 43514 | 4621224 / 4432054 |

单份控制的额外请求保留；这些不是 SQL 延迟、malloc 全量、live/峰值或 RSS 数据，也不证明 v4 准备时间已改善。
独立资源 55 项全部符合预期，含 40 次完整读取、一次预期终止及 14 项 SET，校验 40,000 行/118,000 单元；64 kB 最终 TypedSort 最多观察到两个临时 FD，EOF 无残留且同目录重开通过。
资源测试不证明窗口预算治理、任意写入恢复或 R15 停机问题已修复。
三预算整 SQL 对照完成 1296 次计时、324 次预热、18 项 SET/SHOW，全部 1,620,000 行/4,725,000 单元符合固定预期。
36 项中仅 10 项的 S2 p50 低于两次 C1，19 项高于两旧、7 项位于两旧之间或相等；共同八类的 24 项有 17 项高于两旧。
重复两份/四份 LAG(length) 的三预算控制分别较两旧降低 37.95–41.66%/64.46–66.16%，单份和重复 SUM 表现混合，不能用重复调用收益代表整体查询提速。
全部慢值、旧版漂移及资源边界见[窗口结果共享报告](performance-report-2026-10-30.md#窗口结果共享与排序投影2026-11-03)。
尚未补齐完整已分析常量/cast 等价、复合 binary 输出或窗口预算治理，原 273 项和旧 C9 停机失败继续保留，不宣称整体兼容或全面提速。

当前 S3 的原类型化循环只用于全 stage 的 base/sorted owner 均未变化、无外部别名指入且两个过滤后调用顺序都等于原序的情况。
其余形状继续使用 S2 通用路径，包括隐藏 ORDER 调用重排、共享组和仅别名被需求的组；原实际需求、参数 frame/provider 及 owning 结果不变。
S3 的 72 个 native 入口通过，完整 62 个协议入口首轮为 57/5。新 220 和原 143 的所有原始观察与 S2 相同，原四个失败入口的 1641 项也保持。
190 项此次首轮完整通过，全部服务端原始观察与 S2 独立复核相同；仅请求中的随机私有命名不同，S2 的首轮 0 SQL 失败及随后复核均保留。
同一 512 行 warm public cursor 中，S3 的 LAG 一份/两份/四份及 SUM 两份请求分别为 226489/232335/244394/43514 次，
请求字节分别为 25625203/26317460/27713474/4432054 B。单份次数与 C1 相同，3 B 差异不视为内存收益；这些也不是 SQL 时钟或 RSS。
同范围资源 55 项独立通过；S3 三预算整 SQL 对照保留 1296 次计时、324 次预热和 18 项 SET/SHOW，共 1,638 次请求，1,620,000 行/4,725,000 单元全部符合固定预期。
全部 36 项按 p50 数值为 11 项低于两次 C1、19 项高于两旧、6 项居间；共同八类的 24 项为 3 低/16 高/5 居间，64 kB 共同八项全部高于两旧。
这是数值分类，不证明统计显著性或全面加速。重复两份/四份 LAG(length) 的三预算控制较两旧分别降低 37.94–40.83%/63.65–66.34%，
C1 首/回测漂移 -11.01% 至 +11.92% 完整保留。这些独立 C1/S3/C1 窗口不是同窗 S3/S2 比值，也不能沿用前批 C1 的改善当作 S3 结论。
S2 全部 36 项及此前两轮 68 请求、48 进程公开 API 分阶段诊断继续在报告中单列，未用诊断推导所有慢项的单一原因。

## 主要能力差距及实际影响

| 领域 | 当前已有能力 | 距离 PostgreSQL 18 的主要差距 |
| --- | --- | --- |
| SQL、类型、目录与 DML | typed AST、常用查询/约束、集合/子查询和多种数据类型的真实执行子集；UNION ALL/VALUES 计数表达式及 FETCH `c_expr`；Main/Core/SQL 子查询的受支持 typed WindowAgg | parse/analyze/rewrite/planner 边界、其余窗口族与帧/类型组合、普通 SELECT 动态计数、完整参数/函数重载推导、目录字段/依赖和事务化 DDL 仍不完整；命令能解析不等于所有组合语义正确 |
| 优化器与计划 | 顺序/受限索引扫描、三类 JOIN、基础统计和代价选择、部分参数化查询 | 缺完整候选 path 搜索、等价类、参数化路径、多表 JOIN 搜索和统计模型；计划质量不能随 SQL 复杂度稳定扩展，见 [OPT-01](issue-opt-01-path-planner-audit.md) |
| 执行内存与并行 | 部分 heap page-range 多线程扫描、排序协作中断；类型化有序 LIMIT 有界堆、非分区 TableScan 按页游标；普通物理单键、已接入的普通类型化/多键及 UNION ALL/VALUES Sort 的会话预算与外部按需归并 | 聚合/HAVING/未接入集合分流、哈希/窗口/JOIN、结果接收器和部分源仍可能全量物化；配置函数/完整例程 GUC、完整资源治理及 worker 生命周期仍缺，见[条款](review-requirement-clauses.json) |
| 索引与修改路径 | B+Tree、Hash 和其他访问方法的有限实现；部分 SELECT 使用真实索引候选 | 其余 AM/opclass、并发/WAL/谓词范围规则和 index-only/bitmap 能力不完整；本轮 UPDATE/DELETE 整数预筛选仍是堆扫描，不是物理索引定位，见[实现与实测](performance-report-2026-10-30.md) |
| 事务与并发 | MVCC、保存点、行/表锁、死锁检测、SSI/2PC 的子集；advisory lock 和 NOTIFY 有完成标记 | 不能写成“没有行锁”；缺完整 snapshot/command counter、子事务、MultiXact、EPQ、索引范围谓词锁和 DDL 回滚一致性，见审计 TXN/VAC 族 |
| 存储、恢复和维护 | 8 KiB 页、缓冲池、TOAST、WAL/CLOG、校验、归档、单节点恢复/PITR 子集；近期修复 WAL 截断后重开 | 自有磁盘格式，不能打开 PostgreSQL 数据目录；全资源 WAL、freeze/HOT/VM、调度节流、多时间线/升级恢复和长期故障验证仍有缺口 |
| 复制与高可用 | 复制槽/发布管理对象和项目格式变更预览 | [复制模块](../src/replication/README.md)没有完整物理流复制、standby、真实订阅接收/应用；变更流仍在内存中，不能承诺故障切换和远端同步确认 |
| 协议与客户端 | wire protocol 3.0、SCRAM、Simple/Extended Query 和部分 binary I/O 的真实子集 | 全消息/类型/错误/portal/COPY/工具行为和客户端版本矩阵未完整验收；当前 CMake 实测产物为 TLS stub，不能据此通过真实 TLS 的 A 门 |
| 监控、配置和运维 | 部分 `pg_stat_*` / `pg_settings`、配置持久化/reload、维护和备份入口 | 视图列/快照、wait events、进度/资源保护和运维演练不完整；`buffer_pool_frames` 未接到实际池，`checkpoint_timeout` 显示与后台间隔不一致，见[手册](MANUAL.md#25-guc-参数配置) |
| 扩展与生态 | 少量内置能力与项目扩展命令 | `CREATE EXTENSION` / FDW 等没有 PostgreSQL 插件运行时；缺 extension/fmgr ABI、hooks、动态后台 worker 和常用扩展兼容，不应视为可直接运行 PostGIS 等扩展 |

PostgreSQL 的对标能力以官方文档为准：[并行扫描/JOIN/聚合](https://www.postgresql.org/docs/18/parallel-query.html)、
[工作内存和临时文件](https://www.postgresql.org/docs/18/runtime-config-resource.html)、
[物理复制与 standby](https://www.postgresql.org/docs/18/high-availability.html)、
[逻辑复制接收/应用](https://www.postgresql.org/docs/18/logical-replication.html)、
[扩展安装运行时](https://www.postgresql.org/docs/18/sql-createextension.html)。
这些是能力差距，不意味着开启并行或 JIT 就必然加速所有 SQL。

## 性能距离：分别看内部改善与 PostgreSQL 对照

2026-10-30 的[性能报告](performance-report-2026-10-30.md)证明了本项目部分路径的改善：
UPDATE、DELETE、保存点、排序和小表 ALTER 收益明显；普通点查和单行 INSERT 没有证明稳定提速。
35 类操作、315 个最终样本和旧/新各 210 个公共窗口样本，只比较本项目版本，不能用来推算与 PostgreSQL 的速度差。

本次对 PostgreSQL 18.6 补测了相同的 35 类操作，每侧 210 个计时样本，现有 oracle 均通过。
以下为其中几个代表操作，完整 35 类结果和方法见[新增对照](performance-report-2026-10-30.md#postgresql-186-同机对照2026-11-02)：

| 1,000 行夹具中的操作 | 本项目 p50 ms | PostgreSQL 18.6 p50 ms | 本项目/PG 延迟比 |
| --- | ---: | ---: | ---: |
| 普通主键点查 | 15.280 | 0.360 | 42.5× |
| INSERT 单行自动提交 | 20.323 | 0.625 | 32.5× |
| UPDATE 主键单行 | 55.423 | 0.653 | 84.9× |
| DELETE 主键单行 | 26.934 | 0.573 | 47.0× |
| ALTER ADD COLUMN（5 行） | 920.287 | 0.916 | 1004.3× |
| CHECKPOINT | 19.966 | 13.762 | 1.5× |

这是两边采用各自默认内存/维护参数的单客户端、热缓存小样本；没有统一内存额度或进行长时间压测。它只回答指定 SQL、夹具、默认设置及采样窗口的往返延迟，
不证明大表、冷缓存、并发吞吐、p99、故障下的可用性或完整业务负载达到 PostgreSQL 水平。
不能把某一条 SQL 的倍率当作“整体性能百分比”，也不能与 10 月 30 日的内部倍率相乘。

当前代码仍有明确的性能扩展瓶颈：

- 普通修改和部分 DDL 的物理快照、摘要校验及目录/文件工作量随数据库状态增加；5 行 ALTER 变快不等于大表在线 DDL。
- UPDATE/DELETE 的必要条件堆预筛选减少了解码，但没有消除整表扫描；整数 JOIN 预筛选也没有消除全部候选组合和物化。
- 普通类型化排序 LIMIT 已限制候选，普通非分区 TableScan 已按页供给；其他旧分流、分区/RLS/并行等物化及完整工作内存/spill 仍未完成。
- WAL、提交持久化和后台维护等待仍影响单行与尾延迟；不能用关闭 fsync、放宽语义或忽略错误来换取“对标”。
- 完整代价/统计/多表搜索、并行执行和异步 I/O 能力仍有差距；先消除当前常见路径的额外工作，再判断高级加速是否值得。

后续 Top-N 批次已修复可支持的单表有序 LIMIT 在执行分流中丢失多键顺序或提前计算投影的问题：
新增 48 条协议检查在 PG 18.6 与新版全过，旧版有 11 条失败；独立旧/新/旧的 1,000 行 LIMIT/OFFSET 延迟约改善 1.4 倍。
这批比较没有重新测量 PG 延迟，不能用新值除以上表旧 PG 样本；详细边界见[性能报告](performance-report-2026-10-30.md#有界排序-top-n2026-11-02)。

按页扫描批次又完成 23 个原生/17 个协议入口及 35 类操作有限回归。已有类型化数组投影 LIMIT 1 在最终 1,000 行夹具窗口约快 1.38–1.47 倍，
该扫描批次尚未优化普通列投影 LIMIT 1；新增写函数快照 13 条与 PG 18.6 一致。内存改善只指扫描保留行数据，
不是全进程/RSS 或所有查询均已流式，见[扫描报告](performance-report-2026-10-30.md#按页物理扫描2026-11-02)。

最新普通 LIMIT 批次将可支持的单表查询接入该扫描链：完整 62 条专项在 PG 18.6/候选全过，冻结旧版 9 条失败，
普通列 LIMIT 1 在相邻 1,000 行旧/新/旧窗口约快 2.3 倍。24 原生入口通过，完整所选 21 协议为 20 通过、1 失败；
后者是 R304/R305 已暂缓的完整 463，旧/新相同 40 处差异原样保留。没有恢复其调查或把整批写成全绿。
不限 portal 行数的运行错误前缀已支持，完整 portal/网络流式和其余原始功能族仍开放；详见[普通 LIMIT 报告](performance-report-2026-10-30.md#普通-limit-按需执行与错误前缀2026-11-02)。

普通物理排序批次以 `d09cb6c1` 为输入，把实例工作预算和临时文件归并接入受支持的真实单表单键排序。
完整 47 条 PG 18.6/最终程序全过，冻结旧版 1 条整数序号排序失败；当批 core 29 原生通过，实际 Main 所选 22 协议为 21/1。
已有暂缓 Bind 的 463/40 观察一致；前一候选 COPY 超时及隔离旧/新/旧失败仍保留，最终通过不证明 R197 已修复。
单键无界排序在最终两个窗口约快 1.27–1.40 倍，部分其他控制更慢；没有重测 PG 延迟或证明所有查询无回退。
该排序历史批次尚未接入会话 SET，类型化/多键等其余排序、其他算子及结果缓冲仍需推进，见[外部排序报告](performance-report-2026-10-30.md#普通物理排序的内存预算与外部归并2026-11-02)。

最新普通物理 Sort 完成最终按需归并及绑定恢复，31 原生通过，完整 22 协议仍为 21/1，排序 47 条 PG/新版全过。
64 KiB、8,192×2 KiB 的原生外排对照约快 1.78–1.86 倍；504 个小表 SQL 样本未证明稳定提速，不推算与 PG 的延迟倍率。
既有暂缓差异保留，完整范围及慢值见[最终归并报告](performance-report-2026-10-30.md#最终归并按需输出与排序绑定恢复2026-11-02)。

最新会话 work_mem 批次支持 utility SET/LOCAL/SHOW/RESET、启动与重载优先级、事务/保存点，并接入上述普通物理 Sort。
36 原生及新 163 控制通过；完整所选 25 协议为 24/1，新 470 条在 PG/最终程序全过，旧版 404 不符，原有 463/40 暂缓差异保留。
实际 Main 31 个资源控制/4,000 单元格核验通过；504 SQL 样本与 600 CPU 诊断仍含慢值，不宣称性能等价或全面无回退，见[会话工作内存报告](performance-report-2026-10-30.md#会话工作内存与实际排序预算2026-11-02)。

## 应如何缩小差距

以下是基于现有缺口的技术顺序，不是工期承诺，也不恢复用户暂缓项：

1. **先明确可支持的子集及正确性门槛。** 对常用 SELECT/INSERT/UPDATE/DELETE/事务/DDL 建立值、类型、SQLSTATE、可见性、回滚和重开的一致回归。
2. **降低常见操作的固定和随库增长的开销。** 在保留 MVCC/SSI/RLS 和持久化保证的前提下减少物理快照/扫描/物化、增加真正的 DML 索引候选定位。
3. **完成资源治理和计划选择。** 把内存参数接入执行、实现 spill 与可取消的 worker/I/O；补非暂缓范围内的统计与访问路径/多表计划选择。
4. **验证规模和长期运行。** 同机分级数据量、1/4/16/32 客户端、只读/写多/混合负载，记录吞吐、p50/p95/p99、CPU/RSS/I/O/WAL、错误与恢复；明确后台维护及相同耐久性语义。
5. **再扩大生产与生态目标。** 完成非暂缓的恢复/备份/复制/工具链门；安全、权限、TDE 和已明确暂缓的专项仍按原范围处理，缺口继续如实列出。

PostgreSQL [pgbench 的测试建议](https://www.postgresql.org/docs/18/pgbench.html)要求足够长的重复测量，并提醒数据规模、
竞争、死元组/维护和客户端瓶颈会改变结果。正式性能目标应预先约定工作负载与验收线，不能先拿小表最佳样本再反推“达到 PostgreSQL”。

## 本次更新与核查范围

本页替换了旧对比页中失效的代码行数、开发年限、137+2 测试数、95% 语法覆盖等估计，以及“没有行锁/完全没有并行”等过时总结。
旧版本可以从 Git 历史查看；逐项失败和局部修复证据仍在[审查索引](review-index.md)，没有因重写对比页删除。
273 项总账、原子条款和暂缓文件未改；[最新构建与文档核查](documentation-inventory.md)和[功能测试报告](test-report.md)继续限定各自批次。
