# 兼容版本契约

> 历史基准原始数据不随 Git 仓库提供。本文中的 `benchmarks/` 路径仅指可能存在的本地可选证据；新克隆仓库没有这些文件，原始结果只能在另行取得数据后复核。文中的测试与性能摘要仍保留。

## 2026-12-13 · 复制 IP 和 MAC 地址

普通表可通过文件和客户端读写四种网络地址及其数组。查询结果也可以导出。二进制 `COPY` 根据接收列判断地址是否必须表示网段，忽略发送方附带的网段标记。错误的地址族、前缀或地址长度返回 `22P03`，字段截断返回 `08P01`。这项规则仅适用于 `COPY`。[使用示例](MANUAL.md#copy-binary-network) · [测试范围](test-report.md#copy-network-20261213)

## 2026-12-13 · 二进制复制几何类型

表和查询可将七种内置几何类型及其数组导出为二进制文件或发给客户端。普通表支持从文件或客户端导入。路径和多边形的长度由实际顶点决定。点数组按数组校验，不能作为单点建立 SP-GiST 索引。与 PostgreSQL 仍有差别，本库拒绝非有限点坐标，并限制单行几何和数组解码后的合计长度。[使用手册](MANUAL.md#copy-binary-geometry) · [测试](test-report.md#copy-geometry-20261213)

## 2026-12-13 · 整表导出的时间和坐标

直接将表导出为文本或 CSV 时，`timestamptz` 使用会话时区，`point` 保留括号。依赖旧版 UTC 字符串的脚本可在导出前执行 `SET TIME ZONE 'UTC'`。二进制时间戳的格式不变。已导出的旧文件不会自动修改。[示例](MANUAL.md#copy-output) · [验证范围](test-report.md#copy-output-20261213)

## 2026-12-13 · 查询结果写入服务器文件

管理员可以用 [`COPY (查询) TO '/绝对路径'`](MANUAL.md#copy-query-file) 写出文本、CSV 和支持的二进制类型。默认是无表头的制表符分隔文本。只读查询采用与 `TO STDOUT` 相同的行格式，客户端只收到完成消息和行数。文件操作沿用管理员限制，只有表读取权限时返回 `42501`。查询导出的相对路径返回 `42602`。事务回滚不会撤销文件写入。旧式整表命令仍接受相对路径。

## 2026-12-13 · 二进制查询中的整数和数组

输出整数时，编码器会检查整个值和声明位宽。直接调用编码器的程序不能依赖 `12x` 这类非法值被截成 `12`。普通 SQL 的整数转换规则保持不变。数组仍按原顺序输出各维起始下标、元素类型和空值标记，不需要迁移已有表。[验证结果](test-report.md#stored-array-query-20261213)

## 2026-12-13 · 二进制复制数组

普通表文件、客户端导入导出、查询导出支持[这些数组](MANUAL.md#copy-binary-arrays)。数组字段包含元素类型编号、维数和各维起始下标。内置元素类型不匹配会报 `42804`。导入按目标列的声明精度处理时间和数值。普通写入也会保留文本元素首尾的制表符和换行。旧数据里已经丢失的字符需要从原始数据重新导入。[验证结果](test-report.md#copy-binary-arrays-20261213)

## 2026-12-12 · 二进制复制

普通表支持 `COPY FROM` 和 `COPY TO` 的 `FORMAT binary`。服务器文件和客户端使用相同的二进制内容，查询结果可以发给客户端或写入服务器文件。客户端收到的整体格式和每列格式均为 1。行数不含文件头和结束标记。文件不含列类型，表结构须另行确认。不支持的列应在输出文件打开或客户端进入复制状态前返回 `0A000`。[支持的类型](MANUAL.md#copy-binary) · [回归结果](test-report.md#copy-binary-20261212)

## 2026-12-12 · 文本导入的表头和行结束符

文件和客户端的 `FORMAT text` 导入都能使用 `HEADER` 和 `HEADER MATCH`。以前按 LF 切行的脚本请检查换行方式。现在反斜杠可以转义实际换行，未转义的独立 `\.` 行会结束导入。格式混乱或表头错误返回 `22P04`，非法 UTF-8 和零字节返回 `22021`。为避免转义歧义，文本分隔符不能是反斜杠、句点、小写英文字母或数字。旧式无参数文件复制仍按原 CSV 规则处理。[示例](MANUAL.md#copy-text-input)

## 2026-12-12 · 文件复制的返回值和失败处理

服务器文件 `COPY` 成功时，协议命令标签从 `COPY` 改为 `COPY n`。导入只计入实际写入的行，导出只计入数据行。显式指定 `FORMAT csv` 时，文件和客户端共用 CSV 规则。只有省略列清单和全部选项的文件复制沿用旧格式，导出带列名，导入忽略空白行。旧格式现在区分未加引号的空值标记 `NULL` 和文字 `"NULL"`。依赖旧行为的脚本请去掉空值标记外的引号。[文件示例](MANUAL.md#copy-csv-files)

导入源为目录时返回 `42809`。自动提交模式下，类型转换抛出异常会回滚文件导入并结束内部事务。显式事务仍需按原有规则回滚。显式指定的 `ON_ERROR ignore` 只跳过可忽略的输入转换错误，不能跳过重复主键和表约束错误。[使用说明](MANUAL.md#copy-batch)

## 2026-12-12 · TIMETZ 的输入与存储

`TIMETZ` 标量接受带日期的地区时间，并按日期确定偏移。回拨时采用切换后的偏移，跳过一段时间时采用切换前的偏移。数据库沿用原有时钟和偏移量格式，无需改写表或重建索引。切换时区不会改变已存值。[输入示例](MANUAL.md#timetz-zones)

可存偏移的绝对值小于 16 小时。PostgreSQL 18.6 在部分 POSIX 名称中接受更大的值，如 `UTC+24`，本库返回 `22009`。地区规则来自 ICU，历史时间的结果可能受时区数据库版本影响。没有日期且使用会话时区时按输入时的当地日期判断，跨午夜长事务仍可能与 PostgreSQL 不同。

## 2026-12-12 · 普通单列整数索引的文件格式

新版为普通的 `smallint`、`integer` 和 `bigint` 列新建或重建完整的单列 B 树辅助索引时，使用按数值排列的格式（`0xC55A`）。带条件的索引、表达式索引和主键沿用各自的格式。打开旧库时，已有的十进制文本索引（`0xC552`）仍按原格式读写。要让旧索引支持直接跳过编号空缺，可执行 [REINDEX INDEX](MANUAL.md#batch-gaps)。

旧版程序不识别新格式。如果需要保留回退能力，请在升级前备份数据目录。回退时使用与旧版匹配的备份。[跨版本测试](test-report.md#signed-secondary-range-20261212)

## 2026-12-12 · 表抽样

`TABLESAMPLE SYSTEM` 按数据页抽样，`BERNOULLI` 按行抽样。比例使用 `real`，取值为 0 到 100。可选的 `REPEATABLE` 接受 `double precision` 数值，用于在存储布局未变时重现样本。抽样使用查询当前可见的数据，并保留列权限和行级安全检查。虚拟系统目录、自定义抽样方法和抽样后加行锁仍有兼容差距。[用法](MANUAL.md#table-sample) · [测试](test-report.md#table-sample-20261212)

## 2026-12-12 · 扫描选定列

适用的普通扫描在打开后确认所需列的物理位置。读取变长列时仍校验整份目录，空值沿用该行的位图。外置值取回后，内容即使长得像存储标记，也按普通文本返回。需要读取的外置值失败时，查询报告错误。[测试](test-report.md#bound-row-projection-20261212)

## 2026-12-12 · 单表整数分组

普通单表分组中的 `SUM(qty*price)` 等汇总先计算每行的算式，再将结果加入所在分组。适用的查询只解码所需的有符号整数列。直接按列的简单分组由专用执行器处理。`WHERE`、`HAVING`、汇总内筛选以及排序按查询规则执行。实际的空键与合计行由 `GROUPING` 区分。分组过多时使用现有的临时文件流程。[测试](test-report.md#stored-group-projection-20261212)

## 2026-12-12 · 单表整数算式汇总

在适用的普通单表查询中，`COUNT`、`SUM`、`AVG`、`MIN` 和 `MAX` 可以在读表时计算由内置有符号整数、常量、加减乘除、求余和整数转换组成的输入算式。每一步按结果类型检查范围，溢出返回 `22003`，非空整数除以零或对零求余返回 `22012`。数据库先检查该行是否符合汇总的 `FILTER`；被排除的行不计算算式。可参与优化的算式仍按查询快照和访问权限读取。[测试](test-report.md#stored-integer-expression-20261212)

## 2026-12-12 · 单表文本长度汇总

适用的普通单表查询可直接读取 `text` 或 `varchar` 列，将内置的 `length`、`char_length`、`character_length` 和 `octet_length` 用作计数、求和、平均值或极值的输入。字符数与字节数各按原有函数规则计算。空文本计为零长度，空值不进入汇总。固定宽度字符、`bytea`、自定义函数及不符合扫描条件的形态交给通用执行器。[测试](test-report.md#stored-text-length-20261212)

## 2026-12-12 · 单表整数汇总

在适用的普通单表查询中，`COUNT` 可以与直接引用 `smallint`、`integer`、`bigint` 列的 `SUM`、`AVG`、`MIN` 和 `MAX` 共用物理扫描。汇总按同一查询快照计算。空输入时计数返回零，其他汇总返回空值。分组、复杂表达式、去重和行级安全规则交给普通执行流程。[测试](test-report.md#stored-integer-aggregate-20261212)

## 2026-12-12 · 数据页完整性校验

数据页继续使用同样的 Fletcher-16 校验范围与存储格式。构建启用 SSE2 时可以一次计算 16 个字节。逐字节计算与成组计算给出相同的校验值，旧版的数据文件和恢复记录可以继续使用。[测试](test-report.md#heap-page-fletcher-20261212)

## 2026-12-12 · B 树索引页校验

已有的 B 树格式继续使用相同的 CRC32C。适用格式将页号一并计入校验，以发现两个完整页面被交换的情况。处理器指令与软件计算给出相同的校验值，可继续使用既有索引。[测试](test-report.md#btree-page-checksum-20261212)

## 2026-12-12 · 合并返回列表按编号查找

没有分区或继承子表的普通表可以用单列整数主键，为 `MERGE ... RETURNING` 和普通 `SELECT` 中按同类型整数等值比较的关联子查询提供索引查找。事务已有写入或持有较早的读视图时，查到的记录须通过可见性检查。索引不能确定查询结果时，读取原读视图中的表记录。串行化事务和适用的行级权限仍按原规则处理。[测试](test-report.md#merge-returning-index-20261212)

## 2026-12-12 · 合并返回列表中的子查询

`MERGE ... RETURNING` 的子查询可以引用目标行的旧值、新值、来源值和本行实际执行的动作名。标量子查询应返回一列，零行返回空值，多行报告 `21000` 并撤销本次语句的写入。子查询在语句的读视图中读取表，同时可以通过关联列取得写入后的值。[测试](test-report.md#merge-returning-subquery-20261212)

## 2026-12-12 · 合并返回的操作名称可以参与计算

在 `MERGE ... RETURNING` 中，使用无引号、无模式限定的 `merge_action()` 可以返回本行执行的 `INSERT`、`UPDATE` 或 `DELETE`。该名称可用于受支持的标量函数、拼接、`CASE` 和数组构造。[测试](test-report.md#merge-action-expression-20261212)

## 2026-12-12 · 按需扫描合并目标表

函数用 `MERGE ... RETURNING ... INTO` 接收单条结果时，合并可逐条读取符合条件的普通持久目标表。普通继承表也可以依次读取父表和子表，`ONLY` 将目标限制在指定表。收到第二条返回结果后停止读取。当前来源需要读完目标时，已经读取的记录可供下一条来源复用，并维持原来的事务快照与匹配顺序。包含 `WHEN NOT MATCHED BY SOURCE` 的合并也可以逐条检查剩余目标。检查从确认所有来源的匹配情况后开始。[普通表测试](test-report.md#merge-heap-demand-20261212) · [继承表测试](test-report.md#merge-inherited-demand-20261212) · [来源缺失测试](test-report.md#merge-by-source-demand-20261212)

## 2026-12-12 · 合并按整数列的普通索引查找目标

函数按需接收 `MERGE ... RETURNING ... INTO` 时，可用整数列上完整的普通 B 树索引查找一个值对应的多条目标。数据库按语句读视图和原来的行顺序判断匹配。索引范围过大、读视图较旧、候选无法完整验证或 `ON` 条件还需检查空值时，使用快照扫描。[测试](test-report.md#merge-secondary-demand-20261212)

采用整数等值条件合并普通继承表时，父表和各级子表可以分别使用各自的主键或完整普通索引。某张表需要扫描时，其他表仍可使用自己的索引。只指定父表的 `ONLY` 也可使用父表的索引。[测试](test-report.md#merge-inherited-index-20261212)

## 2026-12-12 · 合并确认整数主键缺失

按需执行的 `MERGE ... RETURNING ... INTO` 在索引与语句读视图一致、且本事务没有移除对应旧编号时，可直接确认该编号缺失。同一条语句可以复用最近一次确认缺失的编号。若编号已被本事务改写，可以通过修改记录找到旧行并核对它的可见性。并发事务或旧快照导致这一判断无法成立时沿用快照扫描。[测试](test-report.md#merge-missing-key-20261212)

## 2026-12-12 · 合并按整数主键查找目标

函数用 `MERGE ... RETURNING ... INTO` 接收单条结果时，使用整数等值条件连接的普通表可以按主键查找目标。记录必须在语句的事务读视图中可见。索引找不到可确认的记录时，使用原有读视图扫描目标表。同一条合并中写入的新记录仍对匹配不可见，重复修改同一条目标仍报告 `21000`。[测试](test-report.md#merge-target-demand-20261212)

## 2026-12-12 · 合并按需读取直接连接的来源表

函数用 `MERGE ... RETURNING ... INTO` 接收单条结果时，可逐条读取由当前格式的普通持久表构成的 `INNER JOIN` 或 `CROSS JOIN`。筛掉的组合仍会继续读取，直到来源读完或产生第二条合并结果。来源为空时，`WHEN NOT MATCHED BY SOURCE` 仍可处理目标记录。带行级安全策略的来源由原有权限检查路径读取。[测试](test-report.md#merge-join-demand-20261212)

## 2026-12-12 · 合并按需读取直接引用的来源表

函数执行 `MERGE ... RETURNING INTO` 时，可以按需读取当前存储格式的普通持久来源表。读取使用同一事务读视图，跳过的来源记录仍计入读取量。来源启用行级安全策略时，沿用执行权限策略的读取路径。已对照来源返回值、未提交的并发更新及同表读写。[测试](test-report.md#merge-table-demand-20261212)

## 2026-12-12 · 合并按需读取查询来源

可按行加锁的持久表以单个查询作为 `MERGE` 来源时，函数在收到第二条合并结果后停止读取。来源查询可以是直接子查询或 `WITH` 中的读取语句。被跳过的来源行需要继续读取，直到收到足够结果或来源读完。写入型 `WITH` 仍执行所有写入。[测试](test-report.md#merge-source-demand-20261212)

## 2026-12-12 · 函数接收合并的返回结果

可按行加锁的持久表执行 `MERGE ... RETURNING INTO` 时，函数在第二条结果后结束合并。`DO NOTHING` 和触发器跳过的记录不算返回结果。此前已处理的记录仍执行行级 `AFTER` 触发器，语句级 `AFTER` 触发器在读完结果后执行。此规则也适用于用 `WITH` 提供来源的合并。[测试](test-report.md#merge-returning-demand-20261212)

## 2026-12-12 · 触发器中的查询使用自身的读取条数

普通表直接写入时，外层 `RETURNING INTO` 的两行读取规则只约束外层语句。触发器内的 `PERFORM` 读取该查询要求的记录，`LIMIT` 和 `SELECT INTO` 仍按各自的规则工作。覆盖行级触发器和读取 `NEW TABLE` 的语句级触发器。[测试](test-report.md#nested-trigger-read-demand-20261212)

## 2026-12-12 · 函数提前结束插入或更新时的触发器

普通表的直接插入和单表更新中，语句级 `BEFORE` 触发器开始时执行。函数用 `RETURNING INTO` 收到第二条结果后，已经处理的行仍执行行级 `AFTER` 触发器。语句级 `AFTER` 触发器在结果读完后执行，包括普通 SQL 取完结果以及函数得到零条或一条结果的情况。[测试](test-report.md#returning-trigger-end-20261212)

## 2026-12-12 · 函数接收单表删除的返回结果

对未启用行级安全策略的普通非分区表，直接 `DELETE ... RETURNING ... INTO` 在第二条返回结果后停止。被触发器跳过的记录不占返回条数。已处理的记录仍执行外键检查和行级 `AFTER DELETE` 触发器，语句级 `AFTER DELETE` 触发器在读完结果时才执行。严格模式遇零行报 `P0002`，收到两行报 `P0003`，计算返回结果或检查外键发生的错误按对应的 SQLSTATE 报出。[测试](test-report.md#delete-returning-demand-20261212)

## 2026-12-12 · 函数接收单表更新的返回结果

对未启用行级安全策略的普通非分区表，函数内的直接 `UPDATE ... RETURNING ... INTO` 在第二条返回结果后停止，并返回 `P0003`。跳过的记录不计入返回行。已验证返回的 `OLD`、`NEW` 值，严格模式无行时的 `P0002`，以及第二条结果中的表达式错误。[测试](test-report.md#update-returning-demand-20261212)

## 2026-12-12 · 函数接收直接插入的返回结果

普通表的 `INSERT ... RETURNING ... INTO` 用第二条返回记录确定 `P0003`。单行可赋值，零行赋空值，`STRICT` 遇零行返回 `P0002`。冲突跳过或触发器取消的输入不计为返回记录。第二条返回记录上的表达式错误按原 SQLSTATE 报出，整条函数调用失败时撤销写入。[测试](test-report.md#insert-returning-demand-20261212)

## 2026-12-12 · 按主键查找后检查其他条件

普通单表子查询的整数主键等值条件，可以和经确认只读取当前行的筛选条件一起使用。受测的条件包括整数比较、文本等值、空值判断和已绑定的整数下限。数据库先定位候选，再用原有 `WHERE` 判断。筛选条件包含有副作用或可能抛错的表达式时，保留原有求值路径。[测试](test-report.md#correlated-filter-20261212)

## 2026-12-12 · 按空编号查主键时跳过读取

普通表的单列整数主键用 `=` 和外层同类型的整数列比较时，空编号可以直接得出零条匹配行。标量结果为 `NULL`，`EXISTS` 返回假，`count(*)` 返回零。表已启用行级规则或使用可串行化事务时，空编号仍经过既有扫描路径。非空编号查索引前后核对事务快照，索引无法覆盖快照时读取可见的表记录。[测试](test-report.md#correlated-null-key-20261212)

## 2026-12-12 · 同一条查询内重复使用主键查找计划

普通 `SELECT` 的简单子查询可重复使用同一个按整数主键查找的计划。每次查找仍按该条语句的读视图读取当前编号的数据。复用限于本次语句、角色和数据库目录读锁。子查询包含需要调用的函数、复杂表达式或行级规则时，继续按原有方式执行。[验证](test-report.md#correlated-reuse-20261212)

## 2026-12-12 · 管理旧版遗留的函数定义

旧版只留下函数文件时，`DROP FUNCTION` 可以删除输入类型对应的定义。若编号已分配给另一份仍存在的函数，会保留它的目录记录。记录的依赖或目录归属无法确认时返回 `58030`。如果原目录记录仍能对应到同一份函数，改名或移动时会同步当前函数体和属性，并保留已有的所有者。目录行缺失时，直接替换或改名仍会报错。[验证](test-report.md#routine-old-catalog-20261212)

## 2026-12-12 · 保存函数的定义和系统目录

普通标量函数的创建、替换、改名、移到其他模式和删除在事务提交前写入对应的系统目录。按输入类型查找要改名或删除的函数，目录与函数定义在异常重启后仍一致。事务未提交时，两者一同恢复。[验证](test-report.md#routine-catalog-recovery-20261212)

## 2026-12-12 · 函数参数名在同一声明内必须唯一

`CREATE FUNCTION` 和 `CREATE OR REPLACE FUNCTION` 对重复声明的参数名返回 `42P13`。不加双引号的名字按小写处理，双引号保留大小写，仍可省略参数名并使用 `$1`、`$2`。替换由函数名、所在模式和按顺序排列的输入类型定位。不同输入类型可创建同名函数，替换已有定义时不能改动既有的参数名或返回类型。[测试范围](test-report.md#routine-parameter-names-20261212)

<a id="correlated-select-lookup"></a>

## 2026-12-12 · 查询可按当前行的编号查另一张表

普通 `SELECT` 的子查询可以用外层同类型的普通整数列，等值查询实际表的单列主键。当前事务可用索引时直接查找，较早的事务读视图或事务内已有写入时仍核对可见的数据。列授权和行级规则在原来的读取路径中执行。标量查询无匹配时返回 SQL 空值，匹配多行时报 `21000`。[验证](test-report.md#correlated-select-lookup-20261212)

受测的整表读权限和行级规则可以同时生效。扩展协议使用子查询经绑定的输出类型和类型修饰信息。已核对整数的二进制返回、`bigint`、布尔结果和 `varchar(8)` 的长度声明。[列描述对照](test-report.md#scalar-subquery-descriptor-20261212)

<a id="correlated-primary-lookup"></a>

## 2026-12-12 · 合并更新按整数主键查表

合并的 `SET` 子查询可用当前行中同一类型的 `smallint`、`integer` 或 `bigint` 查询普通表的单列主键。现有事务状态允许时查主键索引。使用较早的事务读视图、串行化事务或事务内已有写入时，仍按事务可见的行判断。外层值为空或没有匹配记录时，赋值结果是 SQL 空值。[验证](test-report.md#correlated-primary-lookup-20261212)

<a id="with-merge-assignment"></a>

## 2026-12-12 · 合并更新可用外层 `WITH` 查询和值

受测的普通表合并允许 `SET` 中的读查询引用同一条命令的外层 `WITH`。匹配分支可使用目标行和来源行，未匹配来源的分支可使用目标行。查询返回零行时赋 SQL 空值，多行报 `21000`，输出列数与目标列数不符时返回 `42601`。已核对函数参数、同名查询、保存点和强制重启。[用法](MANUAL.md#merge-with-lookup) · [验证范围](test-report.md#with-merge-assignment-20261212)

<a id="with-merge"></a>

## 2026-12-12 · 合并可读取前置 `WITH` 的结果

受测的普通表 `MERGE` 可以直接使用前置 `WITH` 的查询结果，也可以在 `USING` 的子查询中读取这些结果。主命令可使用前置写入的 `RETURNING`。`WITH` 中的 `MERGE` 可把返回行交给后续查询，无 `RETURNING` 的写入也会执行。合并失败时撤销这条语句的写入。[用法](MANUAL.md#merge-with-source) · [验证范围](test-report.md#with-merge-20261212)

<a id="plpgsql-merge-variables"></a>

## 2026-12-12 · 函数可把参数交给 `MERGE`

在受测的普通表合并中，可以在 `USING (VALUES ...)` 和 `USING (SELECT ...)` 中使用 PL/pgSQL 参数。`ON`、`WHEN`、插入值、普通赋值、查询赋值和 `RETURNING` 也可引用过程变量。绑定时按各分支可见的列检查名称，同名时返回 `42702`。可用表别名限定列，或用函数名限定参数。[用法](MANUAL.md#merge-function-parameters) · [验证范围](test-report.md#plpgsql-merge-variables-20261212)

<a id="plpgsql-mutation-found"></a>

## 2026-12-12 · 函数可检查写入是否改动了记录

在已支持的普通表 `INSERT`、`UPDATE`、`DELETE` 和 `MERGE` 中，PL/pgSQL 按主命令实际改动的行更新 `FOUND`。没有目标行、冲突跳过或行级触发器取消写入时，`FOUND` 为假。主命令为零行时，独立 CTE 中的写入也不会改变这个结果。

`RETURNING ... INTO` 可以把一行的结果赋给标量变量。无行时赋空值，`STRICT` 无行报 `P0002`。修改语句返回多行时，普通和严格模式都报 `P0003`，调用失败时撤销本次写入。原生接口已核对其支持的普通 `INSERT`。[验证范围](test-report.md#plpgsql-mutation-found-20261212)

<a id="plpgsql-literal-assignment"></a>

## 2026-12-12 · 函数内查询的字符串和空值赋值

PL/pgSQL 中的 `SELECT` 将仍未确定类型的输出按 `text` 传递，给变量赋值时再按目标类型转换。原生查询执行与协议执行都可区分空字符串、文本 `'null'` 和 SQL 空值。严格赋值先检查行数。整数格式错误和超出范围分别返回 `22P02`、`22003`，调用失败时撤销本次写入。[验证范围](test-report.md#plpgsql-literal-assignment-20261212)

`PERFORM` 完成查询后，会根据实际返回的行更新函数内的 `FOUND`。返回任意行时为真，未返回行时为假。[验证范围](test-report.md#plpgsql-literal-assignment-20261212)

<a id="routine-search-path-scope"></a>

## 2026-12-12 · 事务结束后恢复临时搜索路径

PL/pgSQL 函数里的 `SET LOCAL search_path` 在当前事务中生效。事务提交时恢复连接级设置，回滚时恢复事务开始前的设置。自动提交的单条命令、简单协议的隐式批次和扩展协议的 `Sync` 都按本身的事务边界处理。函数里的普通 `SET search_path` 或 `RESET search_path` 随提交生效，失败时撤销。单独发送 `SET LOCAL search_path` 且当前没有事务块时，返回 `25P01` 警告并保留原路径。[验证范围](test-report.md#routine-search-path-scope-20261212)

<a id="plpgsql-repeated-read"></a>

## 2026-12-12 · 同一条命令中的函数可复用查询准备结果

数据库在持有目录共享锁时，可为 PL/pgSQL 中符合条件的 `SELECT` 或 `VALUES` 保留已绑定的查询结构。同一查询第二次出现时才保留结构。每条外层命令最多记录 16 条查询，每条最多 16 KiB、128 个输入声明。复用要求连接、搜索路径、角色、时区和参数声明一致。目录修改或命令结束后须重新准备。每次执行填入当前参数，创建执行计划，并重新读取数据。

行锁读取、带写入的查询、视图、系统表和有临时表或触发器变更表的执行环境沿用各自的查询路径。同一查询正在使用时，递归进入的调用自行准备。[测试](test-report.md#plpgsql-repeated-read-20261212)

<a id="plpgsql-body-reuse"></a>

## 2026-12-11 · 重复执行函数时可复用解析结果

PL/pgSQL 按完整函数体文本复用解析结果。每个执行线程最多保留最近用过的 16 个函数体，每个文本最多 16 KiB。更长的函数体在每次调用时解析。程序仍按实际函数定义、行值和类型执行，读取到 `CREATE OR REPLACE FUNCTION` 更新后的定义或保存点回滚恢复的定义。同一函数体用在不同参数类型上时，分别使用各自声明的类型。[测试](test-report.md#plpgsql-body-reuse-20261211)

同一条 SQL 命令持有保护目录的数据库锁时，也可复用最多 16 个触发函数的定义。打开下一条命令后重新查找。触发函数在执行中替换自身时，目录锁升级和定义版本变化会让下一次调用重新查找。[验证](test-report.md#plpgsql-body-reuse-20261211)

<a id="before-delete-trigger-result"></a>

## 2026-12-11 · 删除前可以保留当前记录

普通持久表和受支持的继承目标执行 `DELETE` 或 `MERGE` 的删除动作时，行级 `BEFORE DELETE` 函数可用 `RETURN NULL` 保留当前记录并跳过该行余下的触发器。`RETURN OLD` 允许删除，后续触发器和 `RETURNING` 读取实际删除前的记录。即使所有行都被跳过，删除后的语句级触发器仍会运行，变更表为空。

只对实际删除的行维护索引、执行外键删除动作、记录删除后审计并计算受影响行数。合并的后续来源还可处理被跳过的记录。分区、视图以及更广泛的外键与触发器时序有独立验证范围。[示例](MANUAL.md#keep-protected-orders) · [测试](test-report.md#before-delete-trigger-result-20261211)

<a id="merge-repeated-trigger-target"></a>

## 2026-12-11 · 合并跳过一次匹配后仍可处理下一次

普通持久目标表及已支持的继承目标中，同一条记录可能匹配多个来源。`DO NOTHING` 和写入前触发器跳过的动作不会占用这条记录。后续来源仍可更新或删除它。整条命令只计算实际写入的记录，`RETURNING` 包含产生这次写入的来源值。

同一目标已发生实际更新或删除时，后续再次尝试修改会返回 `21000`。触发器另发一条命令修改了当前目标时可返回 `27000`。整条命令失败时撤销表和审计写入。已运行的序列取值保留，客户端不会收到失败合并的部分 `RETURNING` 结果。分区目标和受行级规则限制的目标仍有独立范围。[示例](MANUAL.md#merge-skip-first-stock-change) · [验证](test-report.md#merge-repeated-trigger-target-20261211)

<a id="before-update-trigger-result"></a>

## 2026-12-11 · 更新前可以修改或跳过这条记录

普通持久表的行级 `BEFORE UPDATE` 触发器可改写 `NEW`，可返回 `OLD` 作为替换行，也可返回 `NULL` 跳过更新。同一行上的触发器按名字运行，后一个会看到前一个返回的值。生成列与约束使用最终记录，`RETURNING` 和更新后的审计只接收实际写入的记录。

普通 `UPDATE`、`ON CONFLICT DO UPDATE` 和 `MERGE` 更新分支可使用这些结果。`MERGE` 改动继承子表时运行实际所在表的行级触发器。重复匹配时可继续处理被跳过的记录。[示例](MANUAL.md#before-update-stock-rules) · [重复匹配](#merge-repeated-trigger-target) · [验证](test-report.md#before-update-trigger-result-20261211)

<a id="before-insert-trigger-result"></a>

## 2026-12-11 · 插入前可修改或跳过这条记录

普通表可以用 `RETURNS trigger` 声明 PL/pgSQL 函数。`BEFORE INSERT FOR EACH ROW` 按名字执行。函数可读取和修改 `NEW` 的字段，修改会传给同一行后续执行的触发器。`RETURN NULL` 跳过这次插入，跳过的记录不进入 `RETURNING`、受影响行数或写入后的审计。`MERGE` 的插入分支对指定的父表执行这套规则。普通表的 `INSERT`、`COPY FROM STDIN` 和 `MERGE` 已对照验证。

`RETURN NEW` 保存返回记录的字段。生成列和约束使用修改后的值。语句级和写入后触发器也可用 `RETURNS trigger`，其返回值不影响写入。返回任意完整记录和视图 `INSTEAD OF` 的行返回处理仍待补齐。[示例](MANUAL.md#before-insert-stock-rules) · [更新前处理](#before-update-trigger-result) · [验证](test-report.md#before-insert-trigger-result-20261211)

<a id="merge-trigger-scope"></a>

## 2026-12-11 · 合并会执行各动作的触发器

普通持久目标表和受支持的继承树可执行 `MERGE` 的 `BEFORE STATEMENT`、`AFTER ROW` 和 `AFTER STATEMENT` 触发器。语句级触发器属于指定目标表，按语句声明的插入、更新或删除动作执行。改动子表时，子表的 `AFTER ROW` 触发器接收实际物理行。同一行上的触发器按名字执行。

带 `REFERENCING` 的触发器可按动作读取相应的完整变更记录，无匹配时相应记录集为空。失败的触发器使本条 `MERGE` 及审计写入一并撤销。连接上下文各自保存诊断值和变更表。插入分支执行目标父表的写入前行级触发器，更新和删除分支执行记录所在表的写入前行级触发器。[审计示例](MANUAL.md#merge-audit-stock-changes) · [更新前处理](#before-update-trigger-result) · [删除前处理](#before-delete-trigger-result) · [验证](test-report.md#merge-trigger-events-20261211)

<a id="merge-inherited-target-scope"></a>

## 2026-12-11 · 合并可以更新目标父表及其子表

`MERGE INTO parent` 和 `MERGE INTO parent *` 匹配同一份普通持久继承树。一个子表即使有多个父表也只参与一次。命中的记录在物理表上执行更新或删除，未匹配来源走插入分支时写入父表。`MERGE INTO ONLY parent` 把匹配限于父表。相同编号可在不同物理表里分别命中。

使用父表的列权限、更新默认值和虚拟列表达式。存储生成列由记录所在表的表达式计算，约束由实际写入表检查。行锁竞争后按原始匹配条件重查。继承路径要求当前格式的普通持久表，启用行级访问规则时会在写入前报错。受测的语句级和写入后行级触发器可以执行。[触发器范围](#merge-trigger-scope) · [示例](MANUAL.md#merge-update-warehouse-tables) · [验证](test-report.md#merge-inherited-target-20261211)

<a id="merge-inherited-source-scope"></a>

## 2026-12-11 · 合并时可以直接读取来源表和各级子表

`MERGE INTO target USING parent` 读取普通持久父表和各级继承子表。`USING parent *` 的范围相同，`USING ONLY parent` 只读父表。子表多出来的列不会进入来源结果，`RETURNING` 保持父表列的顺序、类型和来源信息。具有多个父表的同一子表只读一次。受测角色拥有父表的读取权限。直接使用有继承关系的来源表时，启用行级访问规则、旧存储格式和分区来源返回 `0A000`。普通持久表也可用作继承写入目标。[目标支持范围](#merge-inherited-target-scope)

来源和目标以多组普通有符号整数等值相连时，可用整组整数找候选。完整 `ON` 继续用于核对候选和并发目标重查。带其他条件或超出 `work_mem` 的查询使用原有匹配路径。[用法](MANUAL.md#merge-inherited-inventory) · [验证](test-report.md#merge-inherited-source-20261211)

<a id="partial-unique-batch-inserts-scope"></a>

## 2026-12-11 · 批量导入可继续从部分唯一索引查重

普通持久表在读已提交级别下，如果此前只插入了行且已写好索引，后续新编号仍可用索引查重。同一条多行 `INSERT`、`INSERT ... ON CONFLICT`、`COPY FROM STDIN` 和同一事务里的后续插入都可以继续用索引。查到相同编号时，仍按约束或指定的冲突动作处理。

适用的索引只覆盖存在完整标记的单列有符号整数键。前面有更新、删除、未完成的插入或表定义修改，以及遇到其他未结束的事务时，使用原有的查表检查。回到保存点后，只有已保留且完成索引写入的记录可以继续用于这项优化。[测试](test-report.md#partial-unique-batch-inserts-20261211)

<a id="partial-unique-integer-probe-scope"></a>

## 2026-12-11 · 新整数编号的查重可以从索引完成

普通持久表上新建或重建的单列有符号整数部分唯一索引会记录表、列、键类型和索引条件。建索引会纳入表中现有的有效行，包括在建索引事务取得旧快照之后由其他事务提交的记录。`INSERT` 及指定该索引条件的 `ON CONFLICT` 可以在 `READ COMMITTED` 下，用一次完整的索引查找确认新编号尚未使用。查找前后须有一致的事务视图，索引文件和记录的定义也须匹配。

旧文件、无法确认已完成索引写入的改动、未结束的并发事务、较旧快照、索引损坏和定义无法核对时继续查表。多列键、表达式键和启用行级权限的表仍走原有检查。带新标记的索引文件需要支持该格式的程序读取。[用法](MANUAL.md#partial-unique-integer-probe) · [验证](test-report.md#partial-unique-integer-probe-20261211)

<a id="partial-conflict-target-scope"></a>

## 2026-12-11 · 导入时用条件选择检查重复的索引

普通表支持 `ON CONFLICT (键列) WHERE 条件 DO UPDATE` 和 `DO NOTHING`。索引键列按集合匹配，条件可以用受支持的整数比较、布尔条件、空值判断及逻辑组合证明索引适用。已绑定的整数和布尔参数可以参与判断。整列唯一索引也可以匹配相同的键列。找不到适用索引时返回 `42P10`。

检查一条待写入记录时，使用各个已选索引自己的条件。指定的冲突目标不会消除其他唯一检查。`DO UPDATE SET` 后的 `WHERE` 仍用来决定要不要改掉那条已有记录。复杂目标表达式、表达式键、自定义排序规则和运算符类，以及分区和启用行级权限的更新场景仍待补齐。[用法](MANUAL.md#partial-conflict-target) · [验证](test-report.md#partial-conflict-target-20261211)

<a id="unique-partial-index-scope"></a>

## 2026-12-11 · 只对符合条件的记录查重

普通持久表支持使用一个或多个普通列作为部分唯一 B 树的键。`WHERE` 可以使用受支持的整数和布尔比较、空值判断及其逻辑组合。记录满足 `WHERE` 才参加查重，参与比较的任一键列为 SQL 空值时可以保留多条。`INCLUDE` 列只随索引定义记录。建索引、重建、插入和更新都检查这条规则。

无目标的 `ON CONFLICT DO NOTHING` 可以跳过此类冲突。指定目标列时，可以附上条件选择部分唯一索引。表达式键、自定义排序规则和运算符类、`NULLS NOT DISTINCT`、并发创建及分区场景仍待实现或验证。[用法](MANUAL.md#unique-partial-index) · [验证](test-report.md#unique-partial-index-20261211)

<a id="partial-btree-query-scope"></a>

## 2026-12-11 · 查询可使用覆盖部分行的 B 树

普通持久表上的部分 B 树可以用于单列有符号整数的等值查找、受支持的单列时间范围，以及为 `date_trunc` 创建的单键索引。规划器用内置整数和布尔比较、空值条件和受支持的逻辑组合，证明查询结果落在部分索引的覆盖范围。整数键以现有的十进制文本查找等值。已存在的部分 `date` 索引仍使用原有路径。

索引读取后继续核对 SQL 条件和事务可见性。覆盖范围无法确定、事务快照过旧、同一事务已有写入或命中候选过多时，查询交给原有执行路径。任意表达式的条件推导以及有序分页仍待补齐。[用法示例](MANUAL.md#query-with-partial-index) · [验证](test-report.md#partial-btree-scan-20261211)

<a id="date-trunc-expression-index-scope"></a>

## 2026-12-11 · 按指定时区的时间段建索引

普通持久表支持单键非唯一 B 树 `date_trunc('单位', timestamp列)` 和 `date_trunc('单位', timestamptz列, '时区')`。时间单位和时区在建索引时确定。带时区的输入省略时区参数会返回 `42P17`。查询可以用与索引相同的函数筛选等值或范围。带 `WHERE` 的部分索引随写入维护，查询条件能证明覆盖范围时也能用来定位。事务快照过旧或候选过多时可以扫描表。

索引定义可通过 `pg_get_indexdef` 读取。对于这两种写法，`pg_index.indexprs` 提供表达式目录值，`pg_attribute` 提供索引键的实际时间类型。任意表达式、唯一索引、并发创建和分区索引仍待补齐。[使用方法](MANUAL.md#date-trunc-expression-index) · [验证](test-report.md#date-trunc-expression-index-20261211)

## 2026-12-11 · 日期列的索引范围

普通持久表的单列 `date` 主键和完整 B 树，支持按 `date`、`timestamp` 和 `timestamptz` 的固定值定位。完整日期索引在新建或重建时统一键的写法，旧版索引的混合时间条件由表扫描处理。与带时区的时间比较时使用连接时区，时间偏移切换附近可能多读候选并逐条核对。当前日期列的存储范围为公元 1 年至 9999 年，日期列的无穷值存储仍待补齐。[验证](test-report.md#date-column-index-20261211)

## 2026-12-11 · 时间类型混合比较的索引范围

普通持久表上，`timestamp` 列与 `timestamptz` 固定值的比较可以使用已有 B 树，交换两种类型也可以。时间列还支持与 `date` 固定值比较。支持 `=`、`<`、`<=`、`>` 和 `>=` 筛选，索引边界使用执行当时的连接时区。时间偏移切换附近如需扩大候选范围，数据库会再次检查原条件，再应用条数限制。任意时间表达式的索引仍需单独支持。[验证](test-report.md#mixed-timestamp-index-20261211)

## 2026-12-11 · 比较当地时间和带时区的时间

`date` 或 `timestamp` 与 `timestamptz` 比较时，把不带时区的一侧按连接时区换算为实际时刻，保留微秒。对于夏令时跳过的当地时刻，使用跳变前的偏移。对重复的当地时刻使用跳变后的偏移。比较两个无时区值时按日期和时钟比较，比较两个带时区值时按实际时刻比较。新的生成列若直接依赖连接的时区进行这种比较，会返回 `42P17`。[验证](test-report.md#mixed-timestamp-comparison-20261211)

## 2026-12-11 · `date_trunc` 筛选可使用已有时间 B 树索引

普通持久表的 `timestamp` 列，以及显式用 `'UTC'` 截断的 `timestamptz` 列，可以把内置 `date_trunc` 的 `=`、`<`、`<=`、`>` 和 `>=` 条件转成原时间列的范围。适用的单位从微秒到千年，包括周和季度。十年截断或指定其他时区时，可为所用的表达式单独建索引。数据库会核对事务可见性和原始筛选条件，范围过宽时可以扫描表。[验证](test-report.md#date-trunc-index-range-20261211)

## 2026-12-11 · 固定输入的 `date_trunc` 可提前计算

普通查询中的内置 `date_trunc` 使用已解析的参数类型。固定参数的 `timestamp`、`interval` 和明确指定时区的 `timestamptz` 写法，可在读表前算一次。若计算依赖连接时区，包括把 `timestamp` 转成 `timestamptz` 的情况，仍在执行时求值。新定义的生成列依赖这些连接设置时返回 `42P17`。[验证](test-report.md#date-trunc-fold-20261211)

## 2026-12-11 · `date_trunc` 按时间精度或日历截断

`date_trunc(text, timestamp)`、`date_trunc(text, timestamptz)` 和 `date_trunc(text, interval)` 返回与第二个参数相同的类型。`date_trunc(text, timestamptz, text)` 使用第三个参数指定时区。分组和预编译结果使用相应的时间类型。带时区的时间在天及更大的单位上重新计算边界处的时区偏移；按小时截断秋季重复时段时保留输入所属的那一次。计算范围受本库现有日期范围和时区数据约束。[验证](test-report.md#date-trunc-20261211)

## 2026-12-11 · `date_bin` 按固定时间间隔划分时刻

支持 `date_bin(interval, timestamp, timestamp)` 和相应的 `timestamptz` 重载。返回区间左端，起点之前也向较早的边界取整，保留微秒。月和年不能用作固定时长，零和负时长报错。带时区的时间按实际瞬间计算，输出仍按会话时区显示。现有日期范围和输入限制不变。[验证](test-report.md#date-bin-20261211)

## 2026-12-11 · 普通表支持查询范围内的列别名列表

`FROM table AS t(a,b)` 给查询中可见的头两列改名，不会变更表定义。直接引用、星号及受支持的筛选和排序按新的名字绑定，列描述仍使用实际表编号、列号和类型限制。给出的名字太多报 `42P10`，重复名字可出现在星号结果里，但单独引用会报 `42702`。没有扩大到所有连接别名或保留计划策略。[验证](test-report.md#table-column-alias-list-20261211)

## 2026-12-11 · 查询普通视图时保留列来源

在受支持的普通视图查询中，直接引用视图列时返回视图本身的对象编号和真实列号，不返回底表编号。别名及星号不改变来源，引用同一视图两次时仍按各自绑定的列识别。新计算的表达式不借用同名列的来源。对象编号由各数据库自己分配，不要求和其他实例使用同一数字。[验证](test-report.md#ordinary-view-column-origin-20261211)

## 2026-12-11 · 支持八个使用角度的三角函数

`sind`、`cosd`、`tand`、`cotd`、`asind`、`acosd`、`atand` 和 `atan2d` 接受 `double precision`，结果仍为同类型。支持普通隐式数值转换，不把显式声明的 `text` 当成数字。校对了常用角度的精确值、无穷、`NaN`、正负零、空值和越界错误。其他角度的末位可能随数学库而异，不承诺浮点结果逐位一致。[用法](MANUAL.md#degree-trigonometry) · [对照](test-report.md#degree-trigonometry-20261211)

## 2026-12-11 · 常量对数先计算，逐行错误仍由执行处理

普通查询中可以在规划阶段折叠受支持的内置 `ln`、`log` 和 `log10`，保持实际选中的 `numeric` 或 `double precision` 重载。无效的固定输入在普通查询返回列描述之前报错，不能用空表或 `LIMIT 0` 隐藏。已确定不会执行的 `CASE` 和 `COALESCE` 分支仍跳过，列和用户函数不当成固定值执行。扩展协议的 Parse/Describe 不执行这一步，也不承诺错误在 Bind 和 Execute 间的阶段与 PostgreSQL 完全一致。[对照](test-report.md#numeric-log-planning-20261211)

## 2026-12-11 · 精确小数去掉末尾的零

`trim_scale(numeric)` 返回 `numeric`，只去掉小数部分无意义的零，不改变数值或原来保存的字段定义。`NULL`、`NaN` 和正负无穷保留各自的行为。整数可以按已有隐式转换规则传入，显式声明为浮点数或文本的值不能直接传入。现有 `numeric` 精度和标度限制不变。[用法](MANUAL.md#trim-decimal-zeros) · [对照](test-report.md#numeric-trim-scale-20261211)

## 2026-12-11 · 翻页时从同一行读取空值

时间、带时区的时刻和 OID 索引支持的小页中，字段内容和空值标记来自同一个可见版本。SQL `NULL` 不会被当成整数 0、空字符串或文字 `NULL`。不改变旧快照、空值位置以及其他需要回退的情形，不改变存储格式。[对照](test-report.md#ordered-page-null-bitmap-20261211)

## 2026-12-11 · 小页查询按需读取长字段

受支持的索引小页只展开能确定查询要用的长字段。筛选、输出和排序实际引用的字段都要保留，包括未出现在输出中的排序列。`SELECT *`、无法确定列依赖的表达式和普通索引范围扫描不采用此优化。读取必要字段失败时仍报错，不会把读不到的字段当成空值。[用法](MANUAL.md#list-events-without-body) · [对照](test-report.md#ordered-page-projection-20261211)

## 2026-12-11 · 筛选后再计算一页有几条

时间或 OID 索引可为符合条件的少量记录提供候选。固定宽度的有符号整数比较和普通列的空值检查，可以在准备这一批记录时使用。不匹配的记录不计入 `LIMIT` 或 `OFFSET`。部分查询可同时给出用于翻页的时间和编号。还会保留原来的 SQL 筛选，并在无法确认索引完整覆盖结果时退回原计划。任意文字和运行时函数筛选没有接入这条路径。[用法](MANUAL.md#filtered-event-pages) · [对照](test-report.md#filtered-btree-page-20261211)

## 2026-12-11 · 从上一页最后一条继续查

若行比较的列与排序开头一致，查询可以先用完整的首列索引定位起点，再用原 SQL 比较剩余字段。游标时间相同的记录不能占掉后续页的读取额度。受支持的行边界由普通内置列和已确认的常量或参数组成。没能证明过滤条件与索引范围一致时仍按原计划执行，不改变行比较遇到 `NULL` 的规则。[用法](MANUAL.md#seek-page-after-cursor) · [对照](test-report.md#row-cursor-page-20261211)

## 2026-12-11 · 用单列索引缩小多列排序的范围

排在第一位的列有完整的时间或 OID 索引，且后续排序条件是支持的普通列时，可用已有索引挑出包含边界并列值的一小批记录，再按所有排序条件取页。`LIMIT`、`OFFSET` 和 `FETCH … WITH TIES` 以完整排序条件为准。任意表达式和一般的多列索引规划不属于这项支持。用一对值作为分页起点的写法见上一节。[用法](MANUAL.md#page-events-with-ties) · [对照](test-report.md#ordered-prefix-page-20261211)

## 2026-12-11 · 按时间索引取一页

普通表的 `TIME`、`TIMESTAMP` 和 `TIMESTAMPTZ` 列，可用兼容的单列 B 树快速取少量排好序的行。可比较同类型上下界，也可查到时间戳的无限值。若索引不能覆盖需要的空值或不能保证数据可见性，继续按原查询查表。现有索引文件格式不变。多列排序中利用第一列索引的情况见上一节。[用法](MANUAL.md#latest-events-with-index) · [对照](test-report.md#temporal-index-page-20261211)

## 2026-12-11 · 时间排序保留微秒

受测普通查询、`DISTINCT ON` 和 `UNION ALL` 的排序能直接比较实际时间值。日期按日，时间保留微秒，带时区的时间戳按时间线排序，带偏移但没有日期的时钟则保留其偏移作为第二比较键。空值位置及相同时间值的处理不因使用磁盘而改变。未扩大历史日期范围、时区输入格式或索引排序覆盖范围。[用法](MANUAL.md#sort-by-event-time) · [对照](test-report.md#temporal-order-20261211)

## 2026-12-11 · 带时区的时间窗口

类型化窗口接受 `TIMESTAMPTZ` 和 `TIMETZ` 的有限 `INTERVAL` 距离。`TIMESTAMPTZ` 的月份及天数按当前连接时区计算，之后再加实际经过的时间。跳过的当地时刻按换钟前的偏移处理，重复的当地时刻按换钟后的偏移处理。`TIMETZ` 不使用会话时区，不把时钟跨午夜绕回，并保留相同换算时刻的偏移次序。无需修改参数值的生命周期。不因此新增全局时区算术或无限间隔的支持。[用法](MANUAL.md#zoned-window-range) · [对照](test-report.md#zoned-window-range-20261211)

## 2026-12-11 · 按日期和时间距离取窗口

类型化窗口支持给 `DATE`、不带时区的 `TIMESTAMP` 和 `TIME` 指定有限 `INTERVAL` 距离。日历月份先计算到目标月份，遇到月末再按当月天数截断。时钟范围不用普通时钟加法的跨午夜回绕。受测命名窗口、空排序值和反向排序遵循相应规则。带时区的类型见上一节，无限间隔仍不支持。[使用示例](MANUAL.md#calendar-window-range) · [验证范围](test-report.md#temporal-window-range-20261211)

## 2026-12-11 · 窗口边界和排除行

受测 `ROWS`、`GROUPS` 和数值距离 `RANGE` 的窗口成员结果保持不变。`COUNT(*)` 排除行后只数仍在范围内的行。带筛选或参数的计数与其他聚合不跳过其参数求值。内存或磁盘存储使用同一个成员定位规则。这不代表已支持所有日期或自定义类型的 `RANGE` 距离、所有窗口函数或索引排序计划。[用法](MANUAL.md#nearby-window-rows) · [测试范围](test-report.md#window-indexed-frames-20261211)

## 2026-12-11 · 排序引用拼接后的文字

受测普通单表查询按排序条件各自的规则比较。`ORDER BY` 用列名或编号引用输出表达式时，空格和大小写按该表达式的比较规则处理，未选出的排序列仍可用自己的规则。覆盖默认 `en_US.utf8` 和 `C` 的对照，不代表每个数据库可配置的规则提供方、版本管理及所有表达式已经齐全。[示例](MANUAL.md#order-by-computed-text) · [测试范围](test-report.md#projected-text-order-20261211)

## 2026-12-11 · 每组的第一条

受测 `DISTINCT ON` 与 PostgreSQL 一样，用 `ORDER BY` 的领先排序条件决定哪些行是一组，保留同组排在最前的一条。缺少排序时不承诺代表行。受测键包括别名、列编号和记录数组。`FETCH ... WITH TIES` 只比较原 SQL 写出的排序条件，不比较为分组加入的条件。不承诺全部数据类型、查询形状或索引路径。[使用示例](MANUAL.md#first-row-per-group) · [测试范围](test-report.md#ordered-distinct-on-20261211)

## 2026-12-11 · 查询构造的记录和记录数组去重

`DISTINCT` 和集合运算按实际字段识别重复值。十进制显示位数不参与相等判断，数组的形状和起始下标仍会参与。集合运算的 `ALL` 保留相应的出现次数。不涉及 `DISTINCT ON`、任意自定义字段类型或去重表的写盘上限。[使用示例](MANUAL.md#deduplicate-inline-record-arrays) · [测试范围](test-report.md#anonymous-compound-equality-20261211)

## 2026-12-11 · 查询临时构造的记录数组排序

由 `ARRAY[ROW(...)]` 产生的记录数组用实际类型、字段和数组形状比较。受测普通排序、分页、分组、合并及窗口键支持该写法，达到内存额度时排序可用临时文件。外层 `NULLS FIRST` 或 `NULLS LAST` 不改变数组和记录内部的空值顺序。这不增加匿名记录的文本输入支持，也不是任意类型组合、索引或所有运算符的支持承诺。[使用示例](MANUAL.md#order-inline-record-arrays) · [测试范围](test-report.md#anonymous-record-array-sort-20261211)

## 2026-12-11 · 组合查询的分组设内存预算

受测连接和派生来源上的类型化分组参考 `work_mem`。新组放不下时只写已求值的数据，不在回读时再次求值。回读保留类型、空值和组内输入顺序。单个已留在内存中的分组仍可能因自身累计值而超预算。这不改变普通表的其他分组执行路径。[验证](test-report.md#composed-group-spill-20261211) · [性能报告](performance-report-2026-10-30.md#composed-group-spill-cost-20261211)

## 2026-12-11 · 分组规则去重独立于结果行去重

受测普通表、继承表和用它们写成的报表可以组合 `GROUPING SETS`、`ROLLUP`、`CUBE`。`GROUP BY DISTINCT` 按绑定后的表达式去掉重复分组定义，默认和 `ALL` 则保留。单个分组内重复列不改变分组键，空分组即使没有符合条件的输入也有总计。每条语句最多展开 4,096 个原始分组定义，先检查这个上限再去重。不等同于对结果行使用 `SELECT DISTINCT`。受测连接、派生表和无 `FROM` 的查询也可使用这些规则，包括基本聚合、聚合筛选及分组后的筛选。组合来源上仍未覆盖所有键类型、聚合和窗口函数。[验证](test-report.md#distinct-grouping-sets-20261211)

## 2026-12-11 · 普通继承关系变化后不用旧清单

直接子表探查、普通读写的后代展开和显式递归锁表共用按父表索引的文件内容，但分别保持原有的临时表可见范围和锁语义。已替换、改写或删除的文件不继续使用旧内容。无法读取的关系文件返回错误，不当成没有子表。此项不改变通用查询计划缓存或分区快照规则。[验证](test-report.md#inheritance-adjacency-20261211)

## 2026-12-11 · 普通继承不跨连接读取临时表

受测普通父表的读取、行锁、更新和删除只访问当前连接拥有的临时后代。多个连接用相同名字建临时子表，也不会混用。`ONLY` 仍只访问指定表。显式递归 `LOCK TABLE` 和结构依赖检查仍使用完整父子关系，这与能否读取子表记录是两件事。[使用说明](MANUAL.md#session-local-inheritance) · [验证](test-report.md#inherited-session-visibility-20261211)

## 2026-12-11 · 普通表清空单独检查权限

`TRUNCATE` 是独立的表权限，不代表 `SELECT`、`DELETE` 或序列所有权。显式列出的表以及外键级联加入的表必须通过检查。因普通继承自动包含的子表不另查权限，显式再列出该子表时仍要检查。检查失败不会清空一部分表。无法读取外键定义时也不会把它当作没有外键。[使用说明](MANUAL.md#grant-table-truncate-privilege) · [验证](test-report.md#truncate-privilege-20261211)

## 2026-12-11 · 普通表的部分授权和撤销

普通表显式权限列表按表选一个实际能转授的角色。它可以完成其中一部分，并给出 `01007` 或 `01006` 的表级警告。没有任何表权限时返回 `42501`。数据库不以列级再授权资格发放整张表的权限。没有修改角色成员选项、多来源授权或逐列警告规则。[使用示例](MANUAL.md#partly-available-table-privileges) · [测试结果](test-report.md#table-grant-authority-20261211)

## 2026-12-11 · 普通表权限列表先校验再写入

支持普通表显式的 `SELECT`、`INSERT`、`UPDATE`、`DELETE` 列表和多个已有角色。其授权来源与原权限一起撤回或恢复。受测的普通写入按所选表核对权限，不能因同名表而借用其他表的权限。列级与表级混用、旧 `ALL` 授权的拆分和复合授权来源没有扩展。[使用说明](MANUAL.md#manage-table-privilege-lists) · [测试结果](test-report.md#table-privilege-lists-20261211)

## 2026-12-11 · 清单索引只负责找写入候选

普通单表 `UPDATE` 与 `DELETE` 仍按清单实际值筛选。默认隔离级别在等锁后检查新版本，可重复读遇到并发修改仍返回 `40001`。旧索引、旧快照、行级权限、先前的写入或候选不完整时使用原路径。这不是 `UPDATE FROM`、`DELETE USING` 或分区写入的能力扩展。[使用说明](MANUAL.md#change-orders-by-record-array) · [测试结果](test-report.md#record-array-mutation-20261211)

## 2026-12-11 · 清单列表比较按相同的命名类型判断

受测普通表的 `IN` 和 `NOT IN` 对命名记录数组使用相同的类型和字段规则。不同的命名记录类型不因字段看起来一样而匹配。未匹配且列表中有 `NULL` 时保留未知值。普通查询以及受测锁定查询可用少量同列常量初筛。旧索引和有并发影响时保留查表，未涵盖相关子查询或不同列的索引联合。[使用说明](MANUAL.md#find-orders-by-record-array-list) · [测试结果](test-report.md#record-array-list-20261211)

## 2026-12-11 · 普通单表的锁定读取按清单实际值判断

受测 `FOR UPDATE` 和 `FOR SHARE` 保留比较条件及列的真实声明。`READ COMMITTED` 在锁到更新版本后重新判断条件，已经删除的行不返回。可重复读遇到已提交的并发修改返回 `40001`。当前索引只找候选，不能替代对真实行和可见性的检查。没有扩展相关分区、联接与行级安全的实现。[使用说明](MANUAL.md#lock-order-by-record-array) · [测试结果](test-report.md#record-array-lock-20261211)

## 2026-12-11 · 扁平清单的单列唯一索引也可用于普通等值查询

普通表的直接列等于有效清单字面量时，可用与声明一致的新版单列显式唯一索引找行。明确类型的字面量和省略类型的写法按同一规则转换。仍核对 SQL 条件、行可见性及索引条目，激活旧快照、行级权限或可串行化隔离时不使用该路径。未改变索引或表格式，不包括范围查询、按索引排序、复杂条件或锁定读。[使用说明](MANUAL.md#find-order-by-record-array) · [测试结果](test-report.md#record-array-point-20261211)

## 2026-12-11 · 扁平清单的单列唯一索引可按实际值查重

受支持的单列显式唯一索引新建或重建时使用带校验和的新格式。旧索引可继续使用。索引位置只是候选，同一候选仍要比较完整值。仅在稳定视图下，允许用完整的索引结果排除重复。暂不包括相关多列索引、嵌套清单、任意排序规则或普通查询按索引排序。采用新索引格式的文件不能直接给旧程序打开。[使用说明](MANUAL.md#record-array-disk-keys) · [测试范围](test-report.md#record-array-disk-keys-20261211)

## 2026-12-11 · 写入时可以先用索引查找可能的重复清单

旧索引的文本前缀只供查重使用，找到候选位置后仍核对实际值和事务可见性。未命中、超出读取限制或没有有效候选时继续从表中检查。索引不提供完整的类型化查找能力，也不改变数据文件格式。[范围](test-report.md#record-array-key-probe-20261211)

## 2026-12-11 · 按实际内容检查清单是否重复

受测普通表的单列和多列唯一约束、显式唯一索引、插入冲突处理及重建，按字段和形状判断清单是否重复。整列 `NULL` 与清单中的空项不是同一种情况。按前缀存放的旧索引不能提供实际清单的查找顺序。清单主键和外键、部分或表达式索引、任意字段类型及修改有索引依赖的字段，不在本项验证范围内。[使用说明](MANUAL.md#unique-record-arrays) · [对照测试](test-report.md#stored-record-array-unique-20261211)

## 2026-12-11 · 清单比较按字段的实际类型处理

普通表中受测的命名记录数组支持整列相等比较、范围比较和排序。清单内的数值按数值比较，未知类型的字面量用另一侧已声明的清单类型读入。内容相等时仍会区分维数、长度和起始下标。查询及受测的更新、删除不依赖旧的清单文本索引判断是否匹配。相关索引直接排序、唯一键、域和任意字段类型仍有限制。[使用说明](MANUAL.md#compare-whole-record-arrays) · [对照测试](test-report.md#stored-record-array-comparison-20261211)

## 2026-12-11 · 修改清单字段时保留无关索引

普通表修改命名记录或清单项的字段时，可以保留不使用相关列的索引。数据库检查索引键、附带列、已支持的表达式以及能证明无关的简单索引条件。旧记录按新字段定义读取，相关表的数据文件和无关索引不必重建。受测索引包括唯一 B 树、多列部分索引、简单表达式索引、哈希和 BRIN。依赖项布局真正变化的索引、无法确认独立的条件、视图和域不在此范围内。[使用说明](MANUAL.md#change-record-fields-with-indexes) · [测试结果](test-report.md#stored-record-index-dependencies-20261211)

## 2026-12-11 · 程序可以按原类型读取整张清单

普通表中已存的命名记录数组可用二进制结果返回，包含旧字段布局、两维及自定义起始下标、空数组、空元素、空字段、嵌套数组和磁盘排序。类型来自值本身的声明，而不是由显示文本猜测。本节不覆盖带域的记录数组、任意来源的复合值、二进制参数输入或枚举数组。[使用说明](MANUAL.md#read-whole-record-array) · [测试结果](test-report.md#stored-record-array-binary-20261211)

## 2026-12-11 · 清单里的记录可以增删字段

普通持久表中的受测命名记录数组支持 `ALTER TYPE` 增删字段，也支持在多层记录里使用这些清单。数组的维数、起始下标、顺序和空项不变。新字段在旧记录中留空，重加同名字段不会找回旧值。普通文本查询直接返回数组时使用它自己的类型编号。清单中每个记录原来使用的字段顺序独立于普通内层记录，已有表不必重写或重新登记列类型。[使用示例](MANUAL.md#change-record-array-fields) · [测试结果](test-report.md#stored-record-array-evolution-20261211)

当前不在此范围内的包括域、有相关索引或依赖视图的表、改变已存字段的数据类型，以及通过旧程序重开变更后的目录。旧版不一定报错，也可能返回未整理的数据。只升级程序并不改变旧目录格式。

## 2026-12-11 · 更改带索引的数组列类型

受测的 SQL `ALTER TABLE … ALTER COLUMN … TYPE` 在同一事务里改变普通表的数组列、数据及索引。验证覆盖整数扩宽、两维及非 `1` 起始下标、定点数和字符数组的受测转换，以及错误后原值仍在。不包括数组域、任意 `USING` 表达式或更改数组内命名记录的字段定义。[使用示例](MANUAL.md#alter-indexed-array-type) · [测试结果](test-report.md#indexed-array-rewrite-20261211)

## 2026-12-11 · 从已存的清单选一项来读

普通表保存的命名记录数组可以用下标再取字段。测试包含两维数组、自定义起始下标、空项、单层切片和记录内部的数组。新建列登记真正的数组类型，读旧列时仍认得旧目录。对受测的普通单表查询，即便已经更改元素字段，也能只整理直接按下标选中的记录。数据库仍检查清单格式，读取整列时会核验所有记录。[示例](MANUAL.md#read-record-array-item) · [测试结果](test-report.md#stored-array-projection-demand-20261211)

## 2026-12-11 · 已存内层记录可以增删字段

对受测普通表中的多层命名记录，数据按实际类型和字段的原位置读取，不按字段名猜测。第一次改变已存内层记录时，数据库单独记住变更前的内层顺序，因为它可以与同一类型在表中直接保存时的早期顺序不同。旧版可以读未变更的旧格式，不能读采用新内层格式的定义。数组、域和依赖对象的自动变更不在本节范围内。[示例](MANUAL.md#change-nested-composite) · [测试](test-report.md#stored-composite-nested-20261211)

## 2026-12-10 · 删除已存字段时不重用旧位置

对受测的普通表直接列，可删除一个或多个字段，也可在同一条命令里新增同名字段。新值会写下使用的字段顺序。读取旧值时按字段的原始位置找到仍存在的值，不按新名字或字段数猜测。删掉的字段不出现在查询或二进制结果中，原始字节不保证立即擦除。修改已有字段类型、数组、域和有依赖表达式的场景仍不在支持范围内。[示例](MANUAL.md#drop-stored-composite) · [测试范围](test-report.md#stored-composite-drop-20261210)

新版能读取以前的类型定义。第一次删除已存字段后，这个类型的定义采用记录字段位置历史的新格式，旧版程序不能读取该定义。仅启动新版不会把已有类型转换成新格式。

## 2026-12-10 · 给已存的数据追加字段

对受测的普通表直接列，可在多字段值末尾追加一项或多项。仅做过追加时，数据库记下以前合法的字段数，旧行读取时保留原来的值并补上 `NULL`，不会把不认识的长度当作历史记录。输入新值仍要求新字段数。这里不包括含额外索引、依赖视图、触发器或约束表达式的表，以及嵌套、数组和域中的已存值。[示例](MANUAL.md#append-stored-composite) · [测试范围](test-report.md#stored-composite-append-20261210)

## 2026-12-10 · 同一条命令可以改多个字段

对未被依赖列使用的多字段类型，`ALTER TYPE` 支持以逗号分隔的新增、删除和类型修改。先删除，再改类型，最后新增，全部通过后才保存。删掉字段再加同名字段不会重用旧位置。改名仍是单独命令，显式 `COLLATE` 和已存值的增删字段不在此范围内。[示例](MANUAL.md#batch-composite-attributes) · [测试范围](test-report.md#composite-attribute-batch-20261210)

## 2026-12-10 · 已存入表的多字段值可以改字段名

改名保留字段在组内的位置和类型编号，不改行里的值。改变字段的数据类型前，数据库沿嵌套类型、数组和域查找实际使用该类型的表列。有存储依赖就拒绝，不先复制数据库。这个改名测试不覆盖已存字段删除，普通表追加字段另有验证。[用法](MANUAL.md#rename-composite-attribute) · [测试范围](test-report.md#composite-layout-ddl-20261210)

## 2026-12-10 · 将 SQL 文本读成一组有类型的值

普通 `CAST`、`::` 以及受测的 `INSERT … VALUES` 和普通 `UPDATE` 文字输入，按每个已声明字段的类型转换。整数范围、布尔输入和文字长度不对会报错，空字符串和空值保持区别。已经明确声明为 `text` 的表达式要显式转换到目标类型，不能直接当成多字段值写入。这里不是客户端 Bind 输入协议，也不承诺读入所有字段类型。[使用示例](MANUAL.md#input-composite-text) · [测试范围](test-report.md#named-record-input-20261210)

## 2026-12-10 · 直接更新普通表的一个内部字段

`UPDATE … SET 列.字段` 读取同一条记录的旧值，更新目标字段后保存整组。支持受测的嵌套字段和同组多次赋值。未指定的字段不变，整组为空时可以新建一组并留下其他空字段。未覆盖通过视图写入、`UPDATE … FROM`、数组下标组合、带约束的复合域和其他写入语句。[使用示例](MANUAL.md#update-composite-field) · [测试范围](test-report.md#composite-field-update-20261210)

## 2026-12-10 · 从普通表读回多字段值

受测的普通表列从同一份目录定义恢复实际字段与类型编号。空字段、空字符串、整个值为空以及所有字段都为空但值存在是不同的。旧目录可以直接打开，普通读取、字段选择和 `ORDER BY` 无需先改写表。复合值中引用其他数据库对象的字段还缺少持久对象编号，不能从已有字符串推断。[用法](MANUAL.md#store-composite-fields) · [测试范围](test-report.md#stored-composite-values-20261210)

## 2026-12-10 · 多字段值按字段比较和排序

受测的自定义类型值从左往右比较，按每个字段的真实类型决定顺序。两边的整个值都存在时，对应的两个空字段相等，一个空字段比非空字段大。整个值为空时，普通比较仍返回空值。已删除的字段不参加比较。访问到类型不同的字段时报错，前面已有明确结果时不再检查后续字段。普通 `ORDER BY` 使用同一套规则。[用法](MANUAL.md#compare-composite-fields) · [测试范围](test-report.md#composite-comparison-20261210)

## 2026-12-10 · 把一组值展开成多列

在 `SELECT` 的输出列表中，`(表达式).*` 按顺序输出每个字段。已删除的字段不占输出位置，整个值为空时各列都为空。直接写 `ROW(...)` 时，每项计算一次。对普通函数返回值，展开成两列时函数可能调用两次。[用法](MANUAL.md#expand-composite-fields) · [测试](test-report.md#composite-expansion-20261210)

查询中的 `VALUES` 和用来组合字段的 `ROW(...)` 也能展开 `(表达式).*`。先展开再检查每行的列数和目标类型。零字段的 `ROW()` 可以不贡献任何列。`INSERT … VALUES`、`RETURNING` 和普通函数参数列表尚未涵盖。[用法](MANUAL.md#expand-fields-in-values-and-row) · [测试](test-report.md#composite-list-expansion-20261210)

## 2026-12-10 · 从多个值中只取一个字段

对受测的自定义复合类型，可用 `(表达式).字段` 读取一个字段，包括从 SQL 函数的结果、子查询的一列和嵌套字段中读取。删除一个字段不会让后面的字段读错值，改名后用新名字读取。新建类型会按 SQL 规则处理双引号和大小写，不自动改写旧目录里已存错的带引号名称。修改单个字段仍未支持。[使用示例](MANUAL.md#read-composite-field) · [验证和限制](test-report.md#composite-field-read-20261210)

<a id="trigger-change-sets-20261201"></a>
## 2026-12-01 · 触发器可以读取一次删除的全部记录

普通表 `DELETE` 和 `DELETE FROM ONLY` 的 `AFTER DELETE` 触发器可以读取 `OLD TABLE`。逐语句触发器运行一次，即使删了零行也会收到一个空结果。逐行触发器可读取整批记录，包括没通过该触发器 `WHEN` 条件的行。从普通父表删除时，记录按父表列排列，也包括实际删掉的子表行。普通继承更新的逐语句触发器可以分别读取 `OLD TABLE` 和 `NEW TABLE`，声明顺序可以交换。

受测的 PL/pgSQL 函数可以从这批记录查询或使用 `INSERT … SELECT` 复制。受测的 `MERGE` 可以把它作为来源，不能把它当成修改目标。显式写出模式名可访问同名普通表。显式要求锁住这批记录时返回 `0A000`。不支持的声明会在建触发器时拒绝，包括 `BEFORE` 声明行集、在普通继承子表上给逐行触发器声明行集，或者把已有这类逐行触发器的表改为继承子表。

普通表的独立 `INSERT` 可读取实际插入的 `NEW TABLE`。这包括 `VALUES`、`SELECT`、`DEFAULT VALUES`，以及 `ON CONFLICT DO NOTHING` 未跳过的行。独立的单表 `UPDATE`、`UPDATE ONLY` 可同时读取前后的行。逐语句触发器在零行时也会运行，逐行触发器先于写入后的逐语句触发器执行。表中保存的计算列保持真实值，虚拟计算列在行集中为空，不影响直接查询或 `RETURNING`。[插入和更新测试](test-report.md#insert-update-trigger-change-sets-20261201)

在受测的触发器函数中，写入普通表的 `INSERT … SELECT` 也按一批处理。归档表触发器读取的是自己的插入记录，外层删除触发器继续读取自己的删除记录。[嵌套写入测试](test-report.md#nested-insert-trigger-change-set-20261201)

新增的普通表触发器行为不涵盖 `INSERT … ON CONFLICT DO UPDATE`、普通单表的 `UPDATE … FROM`、写入式 `WITH`、分区写入、约束触发器或声明多个触发事件。也未覆盖需要锁住混合真实表来源的查询或带连接的 `MERGE` 来源子查询。[删除示例](MANUAL.md#archive-deleted-orders) · [库存示例](MANUAL.md#record-stock-adjustments) · [删除和重启检查](test-report.md#trigger-change-sets-20261201)

## 2026-12-01 · 删除或改号时仍按原外键规则处理

删除普通表记录或更新被引用的键时，可以跳过与这张表无关的定义。受测的阻止写入、级联更新、级联删除和置空效果不变。事务内改名、删除和重建约束后，写入使用当前定义，回到保存点则使用撤销后的定义。此项优化没有改变并发改表的锁，也不增加新的外键动作。[功能和重启测试](test-report.md#incoming-foreign-key-tables-20261201)

## 2026-12-01 · 更新或删除普通继承表

对普通表执行受测的 `UPDATE`、`DELETE`、`UPDATE … FROM` 或 `DELETE … USING` 时，默认也处理符合条件的后代。支持表名后的 `*` 和 `ONLY (表名)`。同一子表经多条关系被找到时只处理一次，按列名匹配子表里的实际列。返回列按命令指定的表确定，保存点和两阶段事务能一起撤销或保存多张表的改动。

对这些继承更新，逐行的 `AFTER UPDATE … WHEN` 能比较 `OLD` 和 `NEW`。从普通父表删除且同时访问子表时，逐行的 `BEFORE DELETE` 和 `AFTER DELETE` 条件都能从 `OLD` 区分真实空值、空字符串与文字 `NULL`。`AFTER` 条件在每行删除之后判断，通过条件的函数在整条语句结束时运行。条件报错会撤销已做的改动。单表删除、`ONLY`、分区表、行级权限以及更广泛的触发器写法不在本轮触发器验证范围内。[继承表写入](MANUAL.md#update-and-delete-inherited-records) · [删除触发器示例](MANUAL.md#log-deleted-orders-without-notes) · [触发器测试](test-report.md#inherited-delete-trigger-when-20261201)

<a id="deferred-parent-key-rules"></a>
## 2026-11-29 · 提交时检查被引用的键

普通表上，如果外键使用可延迟的 `NO ACTION` 且当前处于延迟模式，可以先更新或删除被引用的键，再在同一事务内修复引用。提交、准备事务或切换为立即检查时，仍存在失效的引用会返回 `23503`。同一事务若补回旧键，原来的引用可以继续使用。

同一事务重命名表、列或约束后，已记下的检查仍会执行。尝试删除有待处理检查的外键会返回 `55006`。普通整数、数值及受测复合键上的独立编号可以并行检查。使用复杂比较规则的列仍可能使不同编号互相等待。显式 `RESTRICT` 会立即拒绝冲突写入，本库报 `23503`，PostgreSQL 18.6 报 `23001`。[配送区示例](MANUAL.md#change-delivery-zone-code) · [测试范围](test-report.md#deferred-parent-keys)

<a id="foreign-key-generation-rules"></a>
## 2026-11-29 · 修改存储公式时检查外键

普通表重算存储列后，会检查使用该列且已经验证的外键，包括引用其他表、被其他表引用和引用自身三种情况。找不到对应记录时返回 `23503`，本条命令中的所有修改都会撤销。此次改表不会执行 `ON UPDATE CASCADE` 等逐行更新动作。

标记为 `NOT VALID` 的外键仍保留这个状态，之后普通写入继续受该外键约束。若目标表在当前事务中还有待处理的延迟外键检查，重算会返回 `55006`。[商品编号示例](MANUAL.md#change-generated-product-code) · [已验证的情况](test-report.md#foreign-key-generation-expression)

## 2026-11-29 · 单独修改公式或默认值

客户端以普通 SQL 请求单独在普通表执行换虚拟公式、取消存储公式、设置默认值或删除默认值时，程序保存本次修改所需的恢复文件。虚拟列带非空约束时仍验证现有行。显式事务、扩展协议的隐式事务和同一语句中的多项修改采用事务备份。[回滚和重启检查](test-report.md#column-definition-autocommit-tests)

## 2026-11-29 · 修改已有计算列

普通表使用 `ALTER COLUMN … SET EXPRESSION AS (公式)` 换公式。存储列已有的值会重算，虚拟列在查询时使用新公式。使用 `DROP EXPRESSION` 可停止存储列的计算，已有值和约束仍有效。`DROP EXPRESSION IF EXISTS` 对普通列给出提示，对不存在的列或虚拟列仍报错。[用法](MANUAL.md#replace-order-formula) · [通过的范围和限制](test-report.md#replace-generation-expression)

## 2026-11-29 · 声明计算公式时检查引用

公式引用不到的列返回 `42703`，引用其他表返回 `42P01`，引用生成列返回 `42P17`。新建虚拟列的公式不能直接使用受测的自定义类型和函数。新定义中的本表限定名在 `LIKE INCLUDING GENERATED` 和继承后会指向新表中的对应列。[用法](MANUAL.md#order-formula) · [已验证的情况](test-report.md#generated-formula-checks)

## 2026-11-29 · 生成列的计算方式

建表或加列时，`GENERATED ALWAYS AS (公式)` 默认采用 `VIRTUAL`。普通可空列在读取值时计算，有 `NOT NULL` 或引用该列的检查约束时，写入也会检查公式的结果。`STORED` 在写入时保存结果。升级保留现有列的定义。普通整数、整数数组和自定义类型的具体支持范围见测试报告。[SQL 示例](MANUAL.md#generated-minutes) · [兼容性测试](test-report.md#generated-kind)

## 2026-11-28 · TABLE 查询

`TABLE` 读取普通表、普通视图或已填充物化视图的所有列，支持受测的模式限定、继承、`ONLY`、排序、行数限制以及 `WITH`、`FROM`、集合运算、普通视图定义和 `INSERT` 来源。参数化的 `LIMIT` 可通过客户端协议设置。用 `EXPLAIN TABLE` 查看执行计划。直接在 `TABLE` 关系名之后添加别名或 `WHERE` 会报语法错误。 [表查询测试](test-report.md#table-query-root-20261128)

`TABLE` 子查询可用于 `EXISTS`、`IN`、`NOT IN`、`ANY`、`ALL`、标量子查询和 `ARRAY`。左侧为行构造器时，`IN`、`NOT IN`、`ANY` 和 `ALL` 要求两侧列数一致。单值和数组子查询仍要求一列。`TABLE … FOR UPDATE` 仍有差距。未填充的物化视图会返回 `55000`。 [表达式和物化视图测试](test-report.md#table-query-expressions-20261128) · [多列比较测试](test-report.md#row-subquery-20261128)

左侧为行构造器时，也可以写成 `(a,b) = (TABLE source)`，并使用 `<>`、`!=`、`<`、`<=`、`>` 或 `>=`。子查询列数须与左侧一致。零行返回 SQL 空值，两行或以上会报 `21000`。 [单行比较测试](test-report.md#direct-row-subquery-20261128)

取单个值、比较一行及受测的 `IN`、`ALL` 和 `EXISTS` 表达式可以使用带括号的 `UNION` 或 `UNION ALL` 子查询。受测的 `ORDER BY`、`LIMIT`、`OFFSET` 和 `FETCH` 按括号范围处理。取单个值或比较一行时，合并后超过一行会返回 `21000`。 [示例](MANUAL.md#parenthesized-subquery) · [测试报告](test-report.md#parenthesized-subquery-20261128)

普通查询的 `FROM` 或 `JOIN` 可以引用受测的 `TABLE`、`SELECT` 和 `VALUES` 合并结果。`UNION` 可以去掉重复行，`UNION ALL` 保留重复行，`INTERSECT ALL` 和 `EXCEPT ALL` 按行的出现次数计算结果。外层可用别名引用列，也可以筛选或排序。合并列的二进制描述使用共同类型。 [示例](MANUAL.md#derived-set-query) · [测试报告](test-report.md#derived-set-query-20261128)

合并查询的文字列会按规则的实际身份处理 `COLLATE`。两个显式规则指向不同对象时返回 `42P21`。`UNION ALL` 可保留继承了不同规则的两边数据。受测的排序用到无法确定规则的列时返回 `42P22`。定长 `CHAR` 参加集合比较时忽略末尾填充空格。 [示例](MANUAL.md#set-collation) · [测试范围](test-report.md#set-collation-20261128)

受测的文字排序在内存中和写入临时文件时使用一致的次序。合并结果按规则比较后，`WITH TIES` 根据同一组排序列确定是否并列。确定性区域规则把顺序权重相同的不同文字再按字节排开。 [测试范围](test-report.md#text-sort-comparison-20261128)

## 2026-11-28 · 用 TABLE 作为物化视图的来源

`CREATE MATERIALIZED VIEW … AS TABLE source` 继承查询输出列的名称和类型，可以显式重命名输出列。`TABLE ONLY` 省略继承子表，来源也可以按列排序并限制行数。刷新沿用定义创建时选中的来源模式。设置或撤销 `WITH NO DATA` 时，已有数据及目录中的填充状态一起提交或回滚。查询的行锁子句在物化视图定义中仍待支持。 [测试范围](test-report.md#matview-table-query-20261128)

## 2026-11-28 · 可以跳过已经存在的物化视图

`CREATE MATERIALIZED VIEW IF NOT EXISTS` 先核对查询引用的表、列及类型。同名关系存在时返回 `42P07` 提示和 `CREATE MATERIALIZED VIEW` 命令结果，不执行查询。已经存在但尚未填充的视图仍需用 `REFRESH MATERIALIZED VIEW` 填充。 [测试范围](test-report.md#matview-ddl-preflight-20261128)

## 2026-11-28 · 创建和刷新物化视图整句提交或回滚

创建或刷新物化视图时，一条命令可统一保护该批写入。较早的建表或建视图已经改变当前事务的文件时，后续命令可以在自己的恢复点撤销，后续仍可按用户创建的保存点回滚。重复键失败后仍可以读取先前保存的视图数据和索引。 [测试范围](test-report.md#matview-populate-20261128)

## 2026-11-28 · 物化视图按查询结果建列

物化视图支持受测的单表查询、列别名、计算列、筛选和显式列名。刷新按列位置写入保存的表结构，核对列数、类型及已声明的精度或长度。新定义保留创建时解析出的来源模式。`WITH NO DATA` 建立列结构时不执行表达式。刷新失败时保留原数据和填充状态。完整的依赖变更及并发刷新仍待支持。 [测试范围](test-report.md#matview-projection-20261128)

## 2026-11-28 · 合并可以使用视图作为来源

`MERGE USING view_name` 支持简单视图、受支持的嵌套视图及已填充的物化视图。普通视图也可以作为 `USING (SELECT ...)` 的读取来源。已验证来源别名及列别名、计算列、带引号的名称、读取目标表时的语句快照和真实视图列的二进制描述。刷新物化视图后，后续合并读取刷新结果。未填充的物化视图返回 `55000`。受测的普通按列分组及 `HAVING` 也可用于来源视图。 [验证范围](test-report.md#merge-view-source-20261128) · [2026-12-11 复核](test-report.md#merge-inherited-source-20261211)

## 2026-11-28 · 合并可以用星号返回来源列

对受支持的 `MERGE` 来源，`RETURNING s.*` 按来源声明的列顺序返回，包括重复列名。缺少来源行时这些列为 SQL 空值。`RETURNING *` 先列来源，再列目标。客户端描述和数据帧使用同一顺序，普通列保留实际列类型、宽度、表编号和位置。 [验证范围](test-report.md#merge-returning-star-20261128)

## 2026-11-28 · 按整数匹配时可以少读目标列

当前格式且未开启行级限制的普通持久表，在 `ON` 以受支持的整数等值比较开头时，可以在表扫描中先读整数键。进入后续处理的行仍按完整 `ON` 判断。`BY SOURCE` 分支会读取所有目标行。若等值后还有条件，目标空值会保留，来源出现空值时使用完整读取。 [验证范围](test-report.md#merge-heap-filter-20261128)

## 2026-11-28 · 合并可用普通整数索引找候选行

默认表空间中，当前格式且未开启行级限制的普通持久表可以用完整的单列整数 B-tree 索引进行少量等值查找。同一编号下的各条记录会全部参与匹配。表达式索引、带 `WHERE` 的部分索引、旧快照、同一事务已写入、`SERIALIZABLE`、`BY SOURCE` 分支和超出探查范围的情形会扫描目标表。`ON` 还有其他条件时，如果等值项可能为 SQL 空值，也会扫描以保留条件求值。 [使用方法](MANUAL.md#merge) · [验证范围](test-report.md#merge-secondary-keys-20261128)

## 2026-11-28 · 合并等待另一笔事务后可重新检查目标

当前格式且未开启行级限制的普通持久表，`READ COMMITTED` 下的 `MERGE` 会跟随目标行的并发更新，然后以原有来源重查匹配和 `WHEN`。已验证更新和删除互换、跳过、目标行消失后插入，以及失去匹配后分别执行两个未匹配分支。失去匹配的目标行走 `BY SOURCE` 分支时，`RETURNING` 保留原先配对的来源值。`REPEATABLE READ` 看到并发提交的目标行变化时返回 `40001`。 [用法](MANUAL.md#merge) · [有主键验证](test-report.md#merge-lock-recheck-20261128) · [无主键验证](test-report.md#merge-unkeyed-target-20261128)

两条内容相同的目标行可以分别更新或删除，重复修改同一条目标行返回 `21000`。并发重检及按物理行识别目标的范围仍限于上述普通持久表。 [验证范围](test-report.md#merge-unkeyed-target-20261128)

## 2026-11-28 · 合并的更新分支可读取子查询

普通表的 `MERGE` 可以从 `SELECT` 或 `VALUES` 给单列或一组列赋值。子查询必须产生相同的列数和兼容的类型。无结果时写入 SQL 空值，多行报 `21000` 并撤销本条命令。匹配分支可引用来源及旧目标行，`BY SOURCE` 分支可引用旧目标行。带行锁或递归的子查询仍待支持。 [用法](MANUAL.md#merge) · [验证范围](test-report.md#merge-assignment-query-20261128)

## 2026-11-28 · 合并的更新分支可给一组列赋值

普通表的 `MERGE` 支持 `SET (a,b) = (value1,value2)` 和 `SET (a,b) = ROW(value1,value2)`，可以同其他赋值一起写。列名和右侧的值按位置对应，每项表达式读取旧行。两侧数量不同时返回 `42601`。 [用法](MANUAL.md#merge) · [验证范围](test-report.md#merge-row-assignment-20261128)

## 2026-11-28 · 合并的更新分支可使用默认值

在普通表的 `WHEN MATCHED` 和 `WHEN NOT MATCHED BY SOURCE` 更新分支中，`SET column = DEFAULT` 使用当前列或域的默认值，对未配置默认值的普通列使用 SQL 空值。同一分支内其他赋值仍读取更新前的行。自动编号和其他会取新值的默认表达式只对实际执行的更新求值，生成列由存储层按新数据计算。 [用法](MANUAL.md#merge) · [测试范围](test-report.md#merge-update-default-20261128)

## 2026-11-28 · 合并的插入分支可使用默认值

省略列名时，按目标表的列顺序匹配提供的值。`DEFAULT` 和省略的列按表定义补值，`INSERT DEFAULT VALUES` 为整行补值。每个分支可以单独指定身份列覆盖选项。显式 `NULL` 保留空值。权限在语句开始时检查，包括最终未执行的插入分支。 [用法](MANUAL.md#merge) · [测试范围](test-report.md#merge-insert-actions-20261128)

## 2026-11-28 · 合并遵循自动统计设置

`MERGE` 与普通写入共用 `auto_analyze` 和 `auto_analyze_threshold`。达到阈值后，统计更新读取提交后的数据。普通提交和 `COMMIT PREPARED` 都会计入变动，回滚及撤销到保存点会舍弃对应变动。关闭自动分析时，可以执行显式 `ANALYZE`。 [用法](MANUAL.md#merge) · [验证范围](test-report.md#merge-auto-analyze-20261128)

## 2026-11-28 · 合并前可以查询来源数据

`MERGE USING (SELECT ...)` 可筛选来源数据并在 `RETURNING` 中取回实际来源列。已验证的查询包括排序和整数行数限制、左连接、只读 `WITH` 和 `UNION ALL`。已复核按普通列 `GROUP BY` 求和。写入型或递归 `WITH` 在来源中返回 `0A000`。 [用法](MANUAL.md#merge) · [验证范围](test-report.md#merge-select-20261128)

<a id="heap-wal-page-format"></a>
## 2026-11-27 · 页日志的空白省略与版本边界

新版可读取旧 WAL 中未省略空白的页镜像。新版产生的 WAL 可以混合存储原样镜像和省略全零区间的镜像，恢复时统一还原成原有页格式。旧版无法重放新版省略空白的记录。归档恢复请使用支持新记录的程序，切回旧版时使用升级前的数据目录和对应归档。 [恢复验证](test-report.md#zero-gap-heap-wal-20261127)

## 2026-11-26 · 可以用计算列筛选和返回写入结果

逐层读取单个来源的普通视图可以用计算列筛选 `UPDATE` 和 `DELETE` 的目标，也可以在更新表达式、写入检查和 `RETURNING` 中引用计算列。直接给计算列赋值会返回 `0A000`，并指出实际定义该计算列的视图。只有计算列的视图可以按条件删除对应的表行，插入和更新返回 `55000`。 [用法](MANUAL.md#9-视图与物化视图) · [验证范围](test-report.md#computed-view-writes-20261126)

未出现的 `OLD` 或 `NEW` 行为全空值。实际访问到的表达式按所在层的行求值，整条写入会在返回结果计算失败时撤销。使用 `MERGE`、`ON CONFLICT`、视图触发器的逐层转发，以及分区表上的逐层写入检查仍待覆盖。 [配置与范围](postgresql-18-gap-audit.md)

## 2026-11-26 · 用文本查找表的编号

普通表中的 `text` 或 `varchar` 可通过 `::regclass` 按名称查找关系。结果可以显示名称，也可以通过 `::oid` 返回实际对象编号。若输入是 `'007'::text`，会按表名查找 `"007"`。直接写 `'007'::regclass` 表示对象编号 7。查询在执行时按当前搜索路径处理同名表，支持用 `pg_temp` 指定会话自己的临时表。 [用法](MANUAL.md#从文本列查找表的编号) · [测试报告](test-report.md#regclass-runtime-20261126)

表名可以带上当前数据库，例如 `shop.public.orders`。指定其他数据库返回 `0A000`。模式不存在时，显式文本转换返回 `3F000`，直接输入的 `regclass` 字面量返回 `42P01`。 [名称解析测试](test-report.md#regclass-qualified-database-20261126)

新库不预置临时模式。旧库里的 `pg_temp_1` 目录记录由原数据保留，`pg_temp` 按当前连接实际使用的临时模式解析。回滚首次创建后，显式文本转换返回 `3F000`。成功创建之后，删除临时对象或执行 `DISCARD TEMP` 仍保留本连接的临时模式。 [临时模式测试](test-report.md#lazy-temp-namespace-20261126)

当 `pg_temp` 是查找顺序里第一项可用的模式时，求值 `current_schema` 可以初始化它。只读事务也可执行此查询。首次初始化随事务回滚，查询的输出类型仍为 `name`。回滚只删除本次新建的目录记录，已经存在的旧库记录保留原编号。 [当前模式测试](test-report.md#current-schema-temp-20261126) · [旧库与回滚测试](test-report.md#temp-namespace-row-undo-20261126)

`pg_my_temp_schema()` 返回当前连接已启用的临时模式编号，类型为 `oid`。尚未启用或首次启用已回滚时返回 0。`pg_is_other_temp_schema(oid)` 对其他临时模式返回 true，对当前连接的模式、普通模式及不存在的编号返回 false。空参数返回空值。两个函数只读目录。 [协议用例](test-report.md#temp-schema-inspection-20261126)

## 2026-11-24 · 系统目录函数的返回类型

查询绑定到内置 `format_type`、`pg_get_indexdef`、`pg_get_constraintdef` 或 `pg_get_expr` 时，执行沿用该调用确定的结果类型。明确使用 `pg_catalog` 的调用保留内置函数的文本结果。未指定模式的调用按搜索路径及参数类型选择函数。 [测试报告](test-report.md#bound-catalog-results-20261124)

## 2026-11-24 · 查看显式索引的列

普通表和临时表上用列名创建的 B 树、哈希索引可在 `pg_attribute` 读取列信息。B 树按键列和 `INCLUDE` 列的顺序编号。索引键保留排序规则，附带列的排序规则编号为 0。哈希索引按 PostgreSQL 的目录约定显示 `integer` 键，原表列的类型不变。表列改名时保留原索引列名，`pg_get_indexdef` 显示当前表列名。表达式索引目前支持受测的 `date_trunc` 写法。 [使用说明](MANUAL.md#用-psql-查看索引的列) · [测试报告](test-report.md#index-attributes-20261124)

## 2026-11-24 · 查看部分索引的条件

普通 B 树的完整索引返回空的 `pg_index.indpred`。部分索引中支持的整数比较、布尔条件和空值判断以 `pg_node_tree` 返回，可由 `pg_get_expr` 输出 SQL。索引定义也会包含这些条件。目录暂不支持转换函数、文本比较和表达式索引的键。 [查询示例](MANUAL.md#查看部分索引的条件) · [测试报告](test-report.md#index-predicate-20261124)

## 2026-11-24 · 查看普通表的主键约束

普通非临时表的主键约束拥有独立的 `pg_constraint.oid`。可读取列号、定义和索引编号 `conindid`。外键引用已登记的主键时使用同一个索引编号。`conindid` 对尚未登记的唯一键返回空值。 [查询示例](MANUAL.md#查询主键和外键使用的索引) · [测试报告](test-report.md#primary-constraint-20261124)

## 2026-11-24 · 查看普通表的主键索引

普通非临时表的主键索引有独立的目录编号，通过 `pg_index.indisprimary` 标识。可按编号查看索引定义、键列及其类型，也能在 `psql` 中列出索引及所有者。分区表、临时表的隐式索引和唯一约束自动创建的索引仍待补齐。 [查询示例](MANUAL.md#查询主键索引) · [测试报告](test-report.md#primary-index-20261124)

## 2026-11-24 · 按表查询索引

`pg_index` 对已登记的显式索引提供索引编号、表编号、列数和状态字段。总列数包括附带列。`indisclustered` 和 `indisreplident` 读取保存的索引指定项。表达式和列向量字段仍待支持。 [查询示例](MANUAL.md#按表查询索引) · [测试报告](test-report.md#pg-index-20261124)

## 2026-11-24 · 查询索引的定义

`pg_get_indexdef` 按索引编号读取已登记的普通 B 树、唯一 B 树和哈希索引。未知编号或普通表编号返回空值。用三参数形式指定列序号，可查看索引键及附带列。读出的名称随表或列改名更新。受支持的 `date_trunc` 表达式也可读回。 [查询示例](MANUAL.md#查询索引的定义) · [测试报告](test-report.md#index-definition-20261124)

## 2026-11-24 · 把查询结果收进数组

`ARRAY(SELECT ...)` 接受恰好一列，按子查询给出的顺序收集元素。零行产生相应类型的空数组。标量列里的 SQL 空值作为数组元素保留。数组列会增加一维，输入中的空数组、空值或不同的维度和下标均报错。简单和扩展协议使用实际数组类型。 [查询示例](MANUAL.md#把查询结果收进数组) · [测试报告](test-report.md#array-subquery-20261124)

## 2026-11-24 · 列出数据库角色

`pg_catalog.pg_roles` 提供实际角色编号、名称、权限标志、登录选项和密码有效期。视图返回固定掩码 `********`。配置列 `rolconfig` 返回 SQL `NULL`，角色级配置仍待支持。本项目协议字段引用实际 `pg_roles` 视图及其列编号。 [查询示例](MANUAL.md#列出数据库角色) · [测试报告](test-report.md#roles-view-20261124)

## 2026-11-24 · 查询分区归属

`pg_catalog.pg_partition_ancestors(regclass)` 返回 `regclass` 行。分区根表返回自身，旧目录中有可确认父表的子分区按由近到远的顺序返回自身和父表。普通表、普通继承表、未知表编号和 SQL `NULL` 返回零行。若按名称指定的表不存在，则返回 `42P01`。旧目录记录与分区定义不能确定唯一父表时会报错。独立分区表、分区索引及完整的关联函数查询仍待补齐。 [查询示例](MANUAL.md#查询分区归属) · [测试记录](test-report.md#partition-ancestors-20261124)

## 2026-11-24 · 查询列的排序规则

`pg_collation` 提供 `default`、`C`、`POSIX`、`ucs_basic` 及项目自带的 `nocase`、`reverse` 和 `C.utf8`。目录列保留各自的 SQL 类型，包括名称、对象编号、编码和可空的区域设置。普通表显式使用这些规则时，`pg_attribute.attcollation` 指向对应记录。用户创建的排序规则及完整区域设置目录仍待补齐。 [查询示例](MANUAL.md#查询列的排序规则) · [测试记录](test-report.md#collation-catalog-20261124)

## 2026-11-24 · 查询列的默认值

`pg_attrdef.adbin` 可返回受支持的 `pg_node_tree` 常量节点。`pg_get_expr` 用两种参数形式将该节点显示为 SQL，支持常见 `integer`、`bigint`、`boolean`、`text` 常量和既有的 `regclass`、`regtype` 标量与数组常量。对象引用根据编号和当前搜索路径显示。旧数据目录中的已登记普通常量也可以读取。所选表达式没有支持的节点时返回 `0A000`，该行的默认值编号和列号仍可查询。通用节点序列化和用户输入的 `pg_node_tree` 仍未开放。 [查询示例](MANUAL.md#查询列的默认值) · [测试记录](test-report.md#column-default-expression-20261124)

## 2026-11-24 · 查询列的类型

`pg_catalog.format_type(oid, integer)` 返回 `text`，用列目录中的类型编号和修饰值显示名称、长度和精度。覆盖内置的常见标量、数组和目录登记的枚举及域。查找普通类型名时使用当前连接的搜索路径和真实类型编号。空类型编号返回 SQL `NULL`，编号 `0` 返回 `-`，不存在的编号返回 `???`。自定义类型的修饰值输出函数和未登记到 `pg_type` 的用户复合类型仍待补齐。 [查询示例](MANUAL.md#查询列的类型) · [测试记录](test-report.md#format-type-20261124)

独立 `CREATE TYPE ... AS (...)` 创建的复合类型有自己的目录编号和字段记录。可以用 `ROW(...)` 构造，再按实际字段类型转换。受测的 SQL 函数可以传递和返回真实字段，普通查询与二进制结果保留类型编号。任意复合文本或客户端二进制输入、复合数组及有其他依赖时的部分修改和删除仍有限制。[示例与边界](MANUAL.md#composite-function-declaration) · [验证](test-report.md#named-row-values-20261210)

## 2026-11-24 · 列出普通表及其访问方式

原版 `psql` 18.6 的 `\dt` 可列出普通表，覆盖按名称筛选、指定模式、搜索路径及临时表。所有者名称来自当前目录中的实际角色。 `pg_am` 提供访问方式编号、名称和种类，普通堆表与已登记的显式索引通过 `pg_class.relam` 关联。项目专有方法采用系统保留编号。 `amhandler`、约束隐式索引的完整目录、`\d` 的列详情以及 `\di` 仍待补齐。 [测试记录](test-report.md#pg-access-method-20261124)

## 2026-11-24 · 按名称和搜索路径查找表

`pg_catalog.pg_table_is_visible(oid)` 根据当前连接的 `search_path` 检查该编号对应的关系。能在路径中优先找到时返回 `true`，路径中没有该模式或前面有同名关系时返回 `false`。编号不存在或为空时返回 SQL `NULL`。查询读取真实目录，识别当前连接的临时表。完整的模式授权检查仍待补齐。

普通查询支持用 `OPERATOR(pg_catalog.~)` 按模式匹配名称，也支持 `~*`、`!~`、`!~*` 及 `COLLATE pg_catalog.default`。正则语法和字符分类沿用 C++ 标准库。PostgreSQL 的完整正则语法和区域设置规则仍待补齐。 [测试记录](test-report.md#psql-catalog-discovery-20261124)

## 2026-11-23 · 在 FROM 中展开数组

受支持的 `FROM unnest` 将单个数组的元素按顺序送入查询，未限定名称的多参数调用按位置展开所有数组。较短的数组补 `NULL`，每列保留元素类型。行号在外层筛选和排序前生成，普通查询与扩展协议使用同一列定义。返回记录的列定义、通过别名取完整多列记录和引用同级其他表列的用法仍有差距。[测试与限制](test-report.md#unnest-from-20261123)

## 2026-11-23 · 并排读取表函数

受支持的 `ROWS FROM` 成员各提供一列。最长的一组决定结果行数，较短的一组按本列类型补 `NULL`。单值函数贡献一行。`WITH ORDINALITY` 在筛选和排序前添加一个从 1 开始的 `bigint` 行号。已覆盖逐列别名、重复列名、普通联接和只读 `WITH`。相关函数来源和返回记录的函数仍有差异。[测试与限制](test-report.md#rows-from-20261123)

## 2026-11-23 · 读取 `generate_series` 的结果

受支持的查询可将 `generate_series` 作为 `FROM` 来源。绑定阶段确定函数重载、列名和类型。函数开始被读取时才求值参数，`WITH ORDINALITY` 增加从 1 开始的 `bigint` 行号。普通查询、扩展协议的列说明及执行使用同一列定义。相关函数来源和写入 CTE 与函数来源的组合仍有差异。[测试与限制](test-report.md#series-source-20261123)

## 2026-11-23 · 写入 CTE 的可读取输出

在受支持的普通语句里，把没有 `RETURNING` 的写入 CTE 当作表读取，会在语句执行前返回 `0A000`。名称检查按查询作用域进行，覆盖同名实体表、内层同名定义、其他 CTE 和集合查询。未被引用的写入仍可执行，并省去创建空临时表的操作。[测试](test-report.md#cte-command-visibility-20261123) · [性能](performance-report-2026-10-30.md#cte-command-visibility-cost-20261123)

## 2026-11-23 · 查询返回零列结果

受支持的普通 `SELECT` 查询可以省略输出列。每条满足条件且进入结果的记录发送一条零字段行消息。规划错误直接返回错误，执行错误保留已完成的空行。`LIMIT`、`OFFSET`、只读 CTE、派生表和简单 `UNION ALL` 均有覆盖。函数来源和零列 `UNION` 去重仍有差异。[测试](test-report.md#zero-width-read-20261123)

## 2026-11-23 · 按需读取只读子查询

符合条件的只读 `WITH` 和 `FROM (SELECT ...)` 通过绑定后的结果列向外层逐行提供数据。适用的内部查询最终读取一张普通表，各层只输出直接列或字面值。已覆盖外层算术、筛选、计数、求和与固定 `LIMIT/OFFSET`。执行过程共享 CTE 结果和事务快照，`EXPLAIN ANALYZE` 执行相同的读取路径。直接由 `VALUES` 提供数据的 CTE、递归 CTE、写入 CTE 及多处引用的 `NOT MATERIALIZED` 适用各自的规则。[测试](test-report.md#logical-read-demand-20261123)

## 2026-11-23 · 普通查询的执行错误

普通 `Query` 消息运行受支持的只读 `SELECT` 时，语句通过绑定和计划创建后，如果求值出错，客户端先收到列说明和执行器已产出的行，再收到错误和事务状态。解析、绑定或计划创建失败时直接返回错误。失败的语句没有成功结束消息，同一请求中排在错误后的语句不会执行。显式事务与保存点沿用原有的回滚规则。[测试](test-report.md#simple-query-runtime-result-20261123)

## 2026-11-23 · 判断计数条件是否可能成立

普通表的计数可用已绑定的同列整数范围、文本等值与不等值、文字长度和空值条件，判断 `AND` 条件能否同时为真。证明使用声明的整数取值范围。多个计数分别合并 `WHERE` 和自己的 `FILTER`，只有所有计数都确定为零时才跳过行读取。数据库在表锁下重新核对关系与字段存储位置，并保留权限检查和读快照。自定义函数、算术表达式或行级权限策略要求的求值沿用正常执行规则。[测试](test-report.md#ordinary-count-constraints-20261123)

## 2026-11-23 · 单表计数

普通非分区表只含受支持的文本和有符号整数列时，裸 `COUNT(*)` 和 `COUNT(列名)` 可以在扫描中累计。多个计数共用一次扫描，各自的 `FILTER` 可使用已支持的空值、文本、文字长度和整数比较。结果为 `bigint`，空结果返回 `0`，SQL NULL 与空字符串分开处理。计数使用语句快照和现有行可见性规则，同样检查读取大字段时发生的错误。

复杂表达式、分组、去重、带排序的聚合及需要执行行级权限策略的表沿用已有路径。普通非去重、无聚合排序的 `COUNT(表达式)` 也会即时累计，表达式和 `FILTER` 仍按正常规则求值。[测试](test-report.md#ordinary-stored-count-20261123) · [性能](performance-report-2026-10-30.md#ordinary-stored-count-cost-20261123)

## 2026-11-23 · 复合主键的前导等值与末列范围

普通非分区表的复合主键末列为有符号 `smallint`、`integer` 或 `bigint` 时，新建或重建索引可以定位一个前导键组内的末列范围。前面的所有列都须给出受支持的等值条件。末列可省略条件，或用 `<`、`<=`、`>`、`>=`、`BETWEEN` 缩小范围。普通语句及受支持的命名语句参数均可使用。原 SQL 条件继续核对实际行，宽范围、旧格式及旧快照可使用原有扫描。跨不同前导键组的索引排序和范围搜索仍有差距。[验证](test-report.md#composite-primary-range-20261123)

只按末列升序或降序排序，且执行实际选择了范围索引时，可以使用索引顺序。受支持的直接列投影和固定 `LIMIT/OFFSET` 可以从区间端点读起，确认完整键、事务可见性和筛选结果后再提前结束。可附加用 `AND` 连接的普通文本和有符号整数列的 `IS NULL` 或 `IS NOT NULL`、按字节的文本等值或不等比较、整数常量比较，以及将内置 `length` 的文本长度与整数常量比较。符合条件的行不足一页时，可分批继续查找。索引页数、候选数、`work_mem` 或读页成本超出限制时，回到原路径取得完整结果。用户自定义函数和可能抛出算术或转换错误的表达式沿用原流程。[分页验证](test-report.md#composite-primary-refill-20261123)

## 2026-11-23 · 提前筛选普通表的文本和整数

普通非分区表只含受支持的文本和有符号整数列时，已绑定的单表查询可在行进入上层执行器前检查受支持的 `AND` 筛选条件。文字长度按字符计数，SQL NULL、空字符串与文字 `NULL` 各自保留含义。旧行格式、需要执行行级策略的表、用户自定义函数和可能报错的表达式沿用普通路径。读表仍按事务快照判断可见性。[筛选验证](test-report.md#ordinary-stored-predicate-20261123)

## 2026-11-23 · 复合主键索引按完整键定位

普通非分区表的 `0xC555` 索引使用完整键的摘要定位候选。即使多条记录共用同一个店铺编号，订单号也能参与定位。如果摘要相同，数据库仍核对各列的真实值。新旧索引按文件格式继续读取、写入。完整主键的等值定位适用下述条件。[索引格式](PACKAGING.md#复合主键索引格式) · [验证](test-report.md#composite-primary-fingerprint-20261123)

## 2026-11-23 · 按完整复合主键修改或删除

普通表的单表 `UPDATE` 和 `DELETE` 可以在事务首次写入时，用完整复合主键的等值条件查找目标。适用的列类型和比较规则与按复合主键查询相同。数据库按语句快照检查可见性、核对完整键，再进入原有的加锁、触发器和约束流程。`0xC552` 复合索引、旧快照及事务内已有写入使用表扫描。[协议测试](test-report.md#composite-primary-mutation-20261123)

## 2026-11-23 · 按完整复合主键查找

普通表的等值查询可以用完整复合主键查找记录。支持受测的文本、变长字符和有符号整数列，要求使用默认或按字节比较的规则、当前快照和完整索引。读取候选后核对各列的实际值，再执行查询的其余条件。使用 `0xC552` 复合索引、旧事务快照或部分键时沿用普通扫描。带别名的部分参数查询及复合键范围查询仍使用原有路径。[测试](test-report.md#composite-primary-lookup-20261123)

## 2026-11-23 · 复合主键按每列的值查重

在普通非分区表上，复合主键的各列都相等时，插入或改键才会因主键重复报 `23505`。同一个索引键可以关联多个记录位置。旧数据目录可直接打开，重建索引后，使用默认比较规则的写入可从索引定位候选。分区表的跨分区约束仍待验证。[索引格式](PACKAGING.md#复合主键索引格式) · [测试范围](test-report.md#composite-primary-keys-20261123)

## 2026-11-23 · 单列文本主键

在普通非分区表上，两个单列文本主键可以有相同的长前缀。按完整值查找、插入、更新、删除或引用这些键时，数据库会区分它们。完全相等的主键仍报 `23505`。旧数据可以直接读取，重建索引后，用索引的等值查询可直接定位候选记录。[索引格式](PACKAGING.md#单列文本主键索引格式) · [测试范围](test-report.md#long-text-primary-keys-20261123)

## 2026-11-22 · 文本键和唯一索引

默认规则下，文本等值比较区分大小写、重音写法和空字符串。`CHAR` 比较忽略尾部空格。在已有重复值的列上建立普通唯一索引会返回 `23505`。[验证](test-report.md#stored-text-equality-20261122)

<a id="ordinary-text-function-filter-contract"></a>
## 2026-11-22 · 按文字的一部分查找记录

普通表可用 `WHERE substring(label FROM 1 FOR 1) = '张'` 按名称的第一个字符查找。`FROM` 和 `FOR` 接受整数表达式，按字符计数。输入为空值时返回 `NULL`，负长度返回 `22011`。

这种关键字写法调用系统函数。用逗号传参时，数据库按当前的 `search_path` 查找函数。可用 `pg_catalog.substring(label, 1, 1)` 明确指定系统函数。[测试范围](test-report.md#ordinary-text-function-filter-20261122)

<a id="pg-settings-expressions-contract"></a>
## 2026-11-22 · 查询当前设置

`pg_catalog.pg_settings` 的 `name`、`setting` 和 `unit` 三列可用于普通查询。已验证 `CASE`、类型转换、数值排序、`DISTINCT`、`COUNT(*)`、列别名、派生表及与用户表连接。没有单位的设置返回 SQL `NULL`，`SET LOCAL` 与保存点回滚会反映在查询结果中。

`SELECT *`、未实现的设置列以及受测的 `GROUP BY` 聚合返回 `0A000`。设置清单及字段仍是 PostgreSQL 18.6 的子集。[测试范围](test-report.md#pg-settings-expressions-20261122)

<a id="schema-rename-contract"></a>
## 2026-11-22 · schema 改名

管理员可重命名空 schema，或仅含受支持的普通表、索引、普通视图和序列的用户 schema。原 schema 编号、表数据、外键、已记录的普通视图引用和受支持的授权随事务保留。序列保留对象编号、已发编号和对应的 `SERIAL` 或 `IDENTITY` 列。新建或替换普通视图时，已解析的序列字面量按对象编号保存。显式 `text` 参数执行时按当前名称查找。

命名冲突或无法确定归属的旧序列引用会阻止改名。含自定义类型、例程或受影响的物化视图时仍会拒绝改名。更改所有者、按 PostgreSQL 的所有者权限模型执行改名、`public` 改名以及类型默认值和例程里的序列引用仍待补齐。[表与视图测试](test-report.md#schema-rename-20261122) · [序列测试](test-report.md#schema-rename-sequences-20261122)

## 2026-11-22 · 表改名或迁移后保留普通视图

普通表改名或移到另一个 schema 时，受测的依赖视图仍读取原表，结果列名和类型保持原样。视图定义和表变更一起提交或恢复。提交后创建同名表，旧视图仍读原表。缺少依赖记录的旧定义、已被同名对象遮住的旧定义和物化视图的相应行为仍需补齐。[验证范围](test-report.md#view-table-rename-20261122)

## 2026-11-22 · 普通视图保留来源表所在的 schema

新建或替换普通视图时，查询定义保存了这次绑定选中的表及视图所在的 schema。查询者更改 `search_path` 或创建同名临时表后，受测的直接查询、连接及导出仍读取原先选中的来源。旧视图中未写明 schema 的引用和视图所有者的完整权限规则仍待补齐。[对照范围](test-report.md#view-source-identity-20261122)

## 2026-11-22 · 查询时连接普通视图

受支持的 SELECT 可以连接普通视图和表，也可以连接两个普通视图。所测的外连接保留空值，结果列的名称和类型在扩展协议准备阶段由绑定结果提供。本项目对这条执行路径检查整个视图及实际读取的基础来源的权限。视图所有者权限的完整 PostgreSQL 行为、更多聚合与特殊 FROM 形式仍需补齐。[对照范围](test-report.md#join-ordinary-views-20261122)

## 2026-11-22 · 普通视图中的列引用随基础表改名

改普通表列名会更新受支持的普通视图定义。输出列名和类型按原目录提供。受测的计算、条件、显式连接、派生查询、相关子查询及层叠视图可继续查询。受影响的 `JOIN USING` 键和因查找顺序变化而指向其他表的定义会导致改名撤销。物化视图、写入视图及更多依赖形式仍需验证和补齐。[对照范围](test-report.md#rename-dependent-views-20261122)

## 2026-11-22 · 改列名时更新保存的表达式

普通表改列名时会更新受支持的 `CHECK`、生成列及已保存的默认表达式中的实际列引用。带双引号、大小写不同及带表名限定的引用按解析后的列名处理。[测试范围](test-report.md#rename-quoted-column-references-20261122)

## 2026-11-22 · 客户端导入中的自定义域约束

文本和 CSV 导入会在读取字段时检查所支持的标量域和数组域。显式值违反 `CHECK` 或 `NOT NULL` 时，可按 `ON_ERROR ignore` 跳过。域检查表达式的运行错误、无效默认值和表约束错误仍会撤销本次导入。历史表结构中缺少来源信息的约束仍按表检查处理。[对照范围](test-report.md#copy-domain-input-20261122)

## 2026-11-22 · 客户端导入的坏行处理

文本和 CSV `COPY … FROM STDIN` 接受 `ON_ERROR stop`、`ON_ERROR ignore`、`REJECT_LIMIT` 和 `LOG_VERBOSITY`。所测的整数和布尔转换错误可跳过，主键、表约束、格式及默认值错误会撤销导入。[用法](MANUAL.md#用客户端复制数据) · [对照范围](test-report.md#copy-ignore-bad-rows-20261122)

## 2026-11-22 · 导入默认值的求值顺序

客户端文本和 CSV 导入按列清单的顺序处理行中的默认值标记。在默认的遇错停止模式中，后续字段出现转换错误或缺列时，已取过的序列编号会保留，导入记录随语句回滚。域约束的检查顺序和部分类型转换的错误码仍有差距。[对照范围](test-report.md#copy-default-evaluation-order-20261122)

## 2026-11-22 · 导入已有编号

普通表的文本和 CSV `COPY … FROM STDIN` 支持给 `GENERATED ALWAYS` 和 `GENERATED BY DEFAULT` 身份列导入显式值，也可以省略这些列或用 `DEFAULT` 标记生成编号。[对照范围](test-report.md#copy-identity-input-20261122)

## 2026-11-22 · COPY 中的默认值标记

CSV 和文本 `COPY … FROM STDIN` 支持 `DEFAULT '标记'`。遇到标记时采用列的当前默认值，列没有默认值时返回 `22P04`。原有的目标表与列限制仍适用。用 `DEFAULT NULL::text` 创建普通文本列时，本项目保留了默认表达式，PostgreSQL 会在所测写法下省略它，使用标记时两者行为有差异。[用法](MANUAL.md#用客户端复制数据) · [对照范围](test-report.md#copy-default-marker-20261122)

## 2026-11-22 · CSV 导入

`COPY … FROM STDIN` 支持 UTF-8 CSV，包括带换行的字段、`HEADER`、`HEADER MATCH`、自定义分隔符与空值、`FORCE_NULL` 和 `FORCE_NOT_NULL`。每次导入沿用已有的列、写入权限和事务限制。二进制及服务器文件的 CSV 选项仍待实现。[用法](MANUAL.md#用客户端复制数据) · [验证范围](test-report.md#copy-csv-in-20261122)

## 2026-11-22 · CSV 导出

`COPY … TO STDOUT` 支持 CSV 和可选列名行，适用于原有的表和查询来源。CSV 导出支持单字节分隔符、引号、转义字符、自定义空值和指定列加引号。默认文本格式也可输出列名。[用法](MANUAL.md#用客户端复制数据) · [验证范围](test-report.md#copy-csv-out-20261122)

## 2026-11-22 · 事务开始时的锁等待

同一进程内有连接正在保存目录时，等待中的 `BEGIN` 或查询可在保存完成后继续。锁等待超过 `lock_timeout` 返回 `55P03`。真实的文件错误仍按原错误报告。[验证范围](test-report.md#begin-catalog-contention-20261122)

## 2026-11-22 · 导出查询结果

客户端可以用 `COPY (查询) TO STDOUT` 导出结果。支持查询执行器已实现的 `SELECT`、`VALUES` 和只读 `WITH`。导出会采用查询的列、筛选和排序，在事务中按实际读取的列检查权限。通过视图导出需要有读取整个视图的权限。现已支持[服务器文件和二进制导出](MANUAL.md#copy-query-file)。暂不支持写入并返回记录的查询或锁定结果行的查询。[用法](MANUAL.md#用客户端复制数据) · [验证范围](test-report.md#copy-query-stdout-20261122)

## 2026-11-22 · COPY 查找同名表

通过客户端导入或导出时，数据库在事务内确定实际表和列。`COPY pg_type` 按连接的 `search_path` 选择系统、用户或临时表。只读事务只可向选中的临时表导入。系统 `pg_type` 支持按列导出已实现的字段，整表、函数引用列和系统表导入仍有差距。[使用手册](MANUAL.md#用客户端复制数据) · [验证范围](test-report.md#copy-relation-selection-20261122)

## 2026-11-22 · 查找同名的 `pg_type`

普通查询及 `INSERT`、`UPDATE`、`DELETE` 和 `MERGE` 选择实际的 `pg_type`。默认查当前连接的临时表，再查系统目录。明确列出的 `pg_temp` 和 `pg_catalog` 按各自位置查找，写出模式名可直接选择表。支持查询系统表的已实现列，写入系统表会返回 `0A000`。部分无效写入的报错时机、参数类型推断、带写入的 `WITH` 结果描述以及其他系统表的名称查找仍有差距。[使用手册](MANUAL.md#查找与系统表同名的-pg_type) · [验证范围](test-report.md#pg-type-search-path-20261122)

## 2026-11-22 · 单独查询连接设置

单独选择一个带 `pg_catalog` 限定的设置函数，且传入文本、布尔值、空值或对应的直接参数时，查询可在另一连接持有改表锁时完成。扩展请求的设置仍在同步时提交，后续语句失败时会撤销。显式事务中的解析和绑定会按 PostgreSQL 规则记录本事务已开始查询。同名用户函数和复合查询走通常的类型和名称解析。[验证范围](test-report.md#session-setting-path-20261122)

## 2026-11-22 · 查询里的连接设置函数

`current_setting` 和 `set_config` 支持 `work_mem`、`lock_timeout`、`statement_timeout`、`deadlock_timeout`，返回与 `SHOW` 一致的文本。查询可以绑定参数，准备阶段不会修改设置。执行失败或回滚时恢复对应的值。`search_path`、其他参数和自定义设置仍待接入这两个函数。更改死锁检查时间需要管理员权限。[使用手册](MANUAL.md#在-sql-表达式里读取和修改设置) · [验证范围](test-report.md#session-setting-functions-20261122)

## 2026-11-22 · 超时设置随事务恢复

`lock_timeout`、`statement_timeout` 和 `deadlock_timeout` 支持当前连接和当前事务两种作用域。提交保留普通 `SET`，回滚撤销它，保存点恢复当时的设置。普通或扩展请求中的失败也会恢复该次事务的设置。显式 `SET` 和连接启动选项可以覆盖服务器默认值。继承服务器默认值的连接会在后续请求中采用重载后的值。`deadlock_timeout` 的独立设置和重置限管理员，参数级授权仍待实现。[使用手册](MANUAL.md#在事务里临时调整超时) · [验证范围](test-report.md#transactional-timeouts-20261122)

## 2026-11-22 · 表锁和数据页锁升级

单表 `LOCK TABLE` 支持 `ACCESS SHARE`、`ACCESS EXCLUSIVE`、省略模式和 `NOWAIT`。等待升级期间，原表锁和页锁继续生效。回滚到保存点可以将升级成功的锁恢复到原模式。跨进程文件锁的转换也会保留原锁直到升级成功。其余 PostgreSQL 表锁模式、复杂的锁目标和完整跨进程等待图仍有差距。[使用手册](MANUAL.md#在事务里锁住一张表) · [验证范围](test-report.md#table-page-lock-upgrade-20261122)

## 2026-11-22 · 共享行锁升级和回滚

普通表和受支持的分区表在等待升级期间保留共享行锁。发生锁超时后回滚到保存点，原锁仍生效。回滚已成功的升级时，可恢复共享模式。同一服务进程内，两个共享持有人同时升级可检测到死锁。跨进程的等待图和更多行锁模式仍有差距。[使用手册](MANUAL.md#查询时锁住分区表记录) · [测试报告](test-report.md#row-lock-upgrade-20261122)

## 2026-11-22 · 分区表查询的共享行锁和分页

符合条件的现有持久分区表支持单表 `FOR SHARE` 和 `FOR UPDATE`。锁定记录使用实际分区身份，同一行可有多个共享锁，写入需等待。锁定截止点遵循受测的 `LIMIT` 和 `OFFSET`，`SKIP LOCKED` 会继续寻找下一条可锁记录。加入行级规则、其他锁强度和复杂查询组合仍有缺口。[使用手册](MANUAL.md#查询时锁住分区表记录) · [验证范围](test-report.md#partition-share-20261122)

## 2026-11-22 · 分区表的 UPDATE 和行移动

符合条件的现有范围、列表和哈希分区支持单表 `UPDATE`、`ONLY` 和 `RETURNING`。修改分区键时可移动记录，并支持保存点和事务回滚。两笔事务更新同一行时，默认隔离级别下可重新检查同一分区中的新记录，遇到跨分区移动则返回 `40001`。分区索引、独立分区关系、使用来源表的更新和适用的行级访问规则仍有差距。[使用手册](MANUAL.md#修改分区表中的记录) · [验证范围](test-report.md#partition-update-20261122)

## 2026-11-22 · 分区表读取和排序

受测的单表查询保留每条匹配的分区记录。`OR` 多次匹配同一条记录时只返回一次，两条记录有同样的值时仍各自返回。空值标记用于筛选、排序和返回结果。单独的分区行锁身份和并行分区扫描仍待验证或补齐。[使用手册](MANUAL.md#15-分区表) · [测试范围](test-report.md#plain-partition-or-20261122)

## 2026-11-22 · 分区表的 INSERT 和回滚

已有分区可以接受父表的普通 `INSERT`，包括多行插入和 `RETURNING`。范围和列表分区在没有匹配项和默认分区时返回 `23514`。列表分区的空分区键可以进入默认分区，哈希分区也可以存储空分区键。

此路径适用于有物理编号且记录写入日志的持久分区表，要求没有主键、唯一约束、外键、排斥约束、可延迟约束或索引。仍有分区写入待提交时，改变文件的表定义操作和 `PREPARE TRANSACTION` 会被拒绝。已经保存用于回滚的全库副本的事务也会拒绝分区插入。独立子表的 SQL 定义仍待实现。[使用手册](MANUAL.md#向分区表写入) · [验证范围](test-report.md#transactional-partition-insert-20261122)

已配好范围、列表或哈希分区的部分持久表支持单表 `DELETE` 和普通 `RETURNING`，包括提交、回滚和保存点。`ONLY` 指定父表自身时返回零行。分区表上的索引、删除触发器、需要执行的行级规则、外键引用及 `USING` 仍有限制。[使用手册](MANUAL.md#删除分区表中的记录) · [验证范围](test-report.md#partition-delete-20261122)

## 2026-11-21 · 按事务结果恢复清空表

新版可读取旧的 `TRUNCATE` 日志。单独执行的 SQL `TRUNCATE` 会在支持物理编号的持久表日志中写入事务号。恢复涉及这种记录的日志时，需要使用本次或更新的程序。[恢复测试](test-report.md#transactional-truncate-wal-20261121)

## 2026-11-20 · 连接和子查询中的继承表

普通表可以作为受测的内连接、左连接、右连接和全连接的数据来源，也可以放进派生表、公共表表达式及读取外层行的标量子查询。每次表引用独立处理 `ONLY`，继承数据按父表列名对应，外连接仍会为没有匹配的行补空值。新增路径适用于具备整表读取权限的普通表。分区、视图组合、递归查询、行权限及扩展协议仍需分别验证。部分协议列描述中的来源表和列编号仍为零。[测试范围](test-report.md#nested-inherited-tables-20261120)

<a id="inherited-table-source"></a>
## 2026-11-20 · 普通父表查询会读取各层子表

建立或移除普通表的继承关系时，父表名可以写成 `schema.table`，也可以使用带引号的标识符。省略 schema 时使用会话的搜索路径。当前继承文件以竖线和换行分隔数据，表名含竖线或换行时会拒绝建立关系。 [跨 schema 验证](test-report.md#qualified-inheritance-20261123)

以一张普通表为来源的查询会按父表的列名和类型读取后代表，每张表只参与一次。所测的列和函数、条件、汇总、排序、分页以及引用外层列的子查询共享这批输入行。`ONLY` 支持带括号或不带括号的写法。分区、临时表、虚拟生成列、行权限、分组、窗口查询和扩展协议不在这组验证范围内。[测试范围](test-report.md#inherited-table-source-20261120)

## 2026-11-20 · 单表查询中的字符串函数参数

普通单表查询中的 `upper`、`lower`、`length` 和 `replace` 接收完整的参数表达式。查询会检查引号内的内容、列的实际来源、类型和所选函数。可以提前确定的 `NULL` 与执行中读到的空值按不同规则处理。所测运行时参数错误进入失败事务状态。这个范围涵盖普通查询消息，完整的继承查询组合和扩展协议仍待验证。[测试范围](test-report.md#scalar-string-arguments-20261120)

## 2026-11-20 · 重启后撤销未提交的普通建表

显式事务在首次写入普通表之前，保存建表会改动的目录文件，并记录要创建的表的物理编号。事务提交或完成回滚后清理记录，仍有未决记录时保留所需的日志。异常退出后，启动先处理可能在同一事务中稍后生成的整库备份，再用本次建表记录还原目录和清理已确认归属的文件。较旧的可执行程序无法处理这类未决记录，升级后的崩溃副本应使用支持该格式的版本恢复。[恢复验证](test-report.md#ordinary-create-durable-undo-20261120)

待撤销的新表位于外部表空间时，启动先检查数据库子目录是否可用。目录缺失会让这次启动失败，并保留撤销记录和表定义。目录恢复后，启动会先同步文件删除，再移除表定义。[外部表空间测试](test-report.md#external-create-recovery-20261120)

删除建表撤销记录时，先在原数据库目录同步清理凭据。删除中断后，启动按凭据核对目录身份和剩余文件，再继续清理。新版也识别仍在固定位置、带有有效旧凭据的记录目录。旧版本留下的随机暂存目录不会被自动清除。[清理测试](test-report.md#create-undo-cleanup-20261120)

## 2026-11-20 · 表清单写入后重新同步目录

表清单已完成文件同步和更名后，如果父目录同步失败，数据库再同步一次父目录。再次失败仍报告写入错误。更名前的错误直接返回。[故障测试](test-report.md#table-list-directory-sync-20261120)

## 2026-11-20 · 建表写入完整定义后再发布

存储引擎完成表定义的写入和同步后，才发布正式的定义文件。目标路径已被占用时，建表保留原路径并返回错误。显式事务中新建普通表的崩溃撤销仍有缺口，包括带保存点的场景。[故障测试与对照](test-report.md#create-schema-publication-20261120)

## 2026-11-20 · 时间点恢复先验证归档

时间点恢复在发布基础备份之前，先合并其选中时间线的归档段并核对重叠字节。将要发布的全部时间线及新导入的日志都参与事务编号上界检查。归档缺失、重叠不符或日志损坏会让作业在替换当前数据库前失败。成功的作业准备好恢复目标，重新启动时回放日志。[恢复测试](test-report.md#pitr-stage-archive-20261120)

## 2026-11-19 · 跨段读取 WAL 与处理遗留事务备份

普通重启会检查 `SWITCH WAL` 产生的零填充，并读到后续有效记录。新写入的记录接到最新的实际记录。旧版产生的跳跃链接在活动日志中，只有指向已验证的首个切段前驱时才能兼容读取。活动日志已回收、且需要判定旧事务备份时，数据库会核对备份里的日志字节与同一时间线的归档。证据不足时停止启动，并保留备份。归档证明要求连续的记录链。指定时间点的恢复使用已有流程，其限制见测试报告。[恢复与兼容性测试](test-report.md#wal-switch-terminal-recovery-20261119)

## 2026-11-19 · 自动提交建表先做检查

数据库从检查表名开始就持有原有的独占数据库锁。自动提交的普通建表遇到已存在的表或能提前发现的无效定义时，直接返回相应提示或错误。需要创建新表时，首次写入表文件或新建自增序列之前会保存事务备份。[测试范围](test-report.md#create-validate-before-backup-20261119)

## 2026-11-19 · 恢复表结构时保留序列值

普通启动恢复识别到可用的事务备份时，撤销未提交的结构变更并保留仍存在的序列当前的分配状态。备份恢复失败会阻止服务启动。显式物理恢复和指定时间点的恢复仍沿用各自的备份状态。旧版本生成的崩溃副本如果缺少建表撤销记录，仍可能残留未提交的表。[详细验证](test-report.md#ddl-image-sequence-recovery-20261119)

## 2026-11-19 · 崩溃恢复中的临时表

启动恢复会验证页镜像记录的格式，再用创建日志核对物理关系编号和临时表的会话归属。创建记录已归档时，会按需沿同一时间线验证归档日志。归属一致且没有持久关系编号冲突时，跳过失效会话的临时页，随后清理临时文件和目录记录。同一会话内重命名的临时表也适用。缺少可信的创建记录时，仍会按身份检查的结果停止启动。[恢复与保护性失败测试](test-report.md#temporary-table-crash-recovery-20261119)

## 2026-11-19 · 建表时保存填充比例

`CREATE TABLE ... WITH (FILLFACTOR = ...)` 保存普通堆表的填充比例，供后续插入和重启后的写入读取。`CREATE TABLE` 和 `ALTER TABLE ... SET` 按 10 至 100 校验，重复或非法的 `FILLFACTOR` 返回 `22023`。`IF NOT EXISTS` 跳过已有表时保留它的设置。默认模式下分区父表不能设置此项。项目把有效值保存为规范整数，`pg_class.reloptions` 的显示仍待实现。自动清理仍使用实例级配置。[使用手册](MANUAL.md#建表) · [验证范围](test-report.md#create-table-fillfactor-20261119)

## 2026-11-19 · 插入时可以跳过忙页

`INSERT` 为已有页选位置时，最多尝试两个空闲空间提示和最后一页，尝试获取页锁时不等待。在实际写入的表或分区中核对页容量和 `fillfactor`，这些位置均不可用时，仍按顺序查找和扩页。新的备选页读取失败时继续查找，原有首个提示或顺序扫描上的读取错误、写入开始前的日志错误仍会报告。`ctid` 反映实际写入位置。[测试范围](test-report.md#insert-page-choice-20261119)

## 2026-11-19 · 更新优先复用旧记录所在页

事务性 `UPDATE` 优先尝试原页，再尝试空闲空间映射给出的页。两次都是非等待尝试，只有持有独占页锁且页结构和实际空间检查通过才写入。空间记录未知、过期或候选页忙时，回到原来的逐页扫描和扩页逻辑。索引维护、日志恢复和旧版本可见性继续生效。访问路径只检查实际读取的数据页，离线校验仍检查整份文件。[测试范围](test-report.md#update-version-placement-20261119)

## 2026-11-19 · 更新和删除遇到其他事务写入同一行

隐式 SQL 事务从默认的 `READ COMMITTED` 开始。普通表的单目标 `UPDATE` 和 `DELETE` 等到行锁后检查提交状态。先前写入回滚时可沿用原行。对已提交的更新，`READ COMMITTED` 和 `READ UNCOMMITTED` 可找到最新版本，在该版本上重新检查原有条件。已删除的行或条件不再成立的行会跳过。`REPEATABLE READ` 和 `SERIALIZABLE` 遇到其他事务已经提交的改动时返回 `40001`。

当前支持范围包括受测的普通写入、无来源表的 `WITH UPDATE` 和扩展协议执行。常用的 `UPDATE ... FROM` 和 `DELETE ... USING` 在重查时会保留最初匹配的来源记录，用最新目标值重新执行条件、赋值和 `RETURNING`。旧的按行值缓存的执行路径遇到这种冲突时仍返回 `40001`。触发器重新写入同一行、分区行移动和更细的行锁级别仍需验证或实现。[使用手册](MANUAL.md#同时修改同一行) · [带来源表的验证](test-report.md#joined-row-writes-20261119)

## 2026-11-19 · 按整数主键更新和删除

单列 `smallint`、`integer` 或 `bigint` 主键的简单整数等值条件可用新版主键索引定位目标。事务必须使用 `READ COMMITTED` 或 `REPEATABLE READ`，且尚无其他写入，快照仍可使用当前索引。索引命中后验证实际行、主键和语句快照。命令接着走现有的行锁、约束、索引维护和事务流程。索引未命中、读页失败或快照变化时继续使用表扫描。[使用手册](MANUAL.md#按整数主键更新或删除)

带来源表的常用 `UPDATE ... FROM` 和 `DELETE ... USING` 可以检查位于 `WHERE` 开头的同类型整数主键等值条件。索引未命中或事务不能使用当前索引时，候选查找和来源计算沿用原方式。命中后也会检查完整的来源匹配，遇到并发更新时重新检查原条件。目标有虚拟生成列时继续用原方式查找。[锁页与并发验证](test-report.md#joined-primary-key-target-20261119)

## 2026-11-19 · 分区表统计进度和并行清理参数

`ANALYZE` 会报告父表的分区采样阶段、要扫描和已完成的实际分区数，以及当前分区的页数。分区文件由父表管理，当前分区编号为 `0`。单独更新每个子表的统计仍待实现。`VACUUM FULL` 在修改文件前拒绝正数 `PARALLEL`，允许串行的 `PARALLEL 0`。普通清理支持 0 到 1,024 的并行工作数。[使用手册](MANUAL.md#查看表维护进度) · [验证范围](test-report.md#partition-analyze-vacuum-parallel-20261119)

## 2026-11-19 · 重写时更快找到可写的页

`VACUUM FULL` 重写主表时按各页真实空位选择最靠前的可写页。每行在写入前确定页号和槽号。现有表和索引格式可继续使用。原文件的替换和恢复沿用原有事务流程。[使用手册](MANUAL.md#分开清理主表和长值)

## 2026-11-19 · 查看表维护进度

`VACUUM`、`ANALYZE` 和 `VACUUM FULL` 分别使用 `pg_stat_progress_vacuum`、`pg_stat_progress_analyze` 和 `pg_stat_progress_cluster`。三个视图支持单表投影、`SELECT *`、简单筛选和分页。详情可以由发起角色、有其权限的角色、管理员或 `pg_read_all_stats` 读取。其他角色看到进程号和数据库名。数据库编号及无法确认的表编号以 SQL `NULL` 表示。[使用示例](MANUAL.md#查看表维护进度)

## 2026-11-19 · 只更新指定列的统计

`ANALYZE` 和 `VACUUM (ANALYZE)` 可按表指定要更新的列。未选列保留原有统计和采样行数。已有的统计能在 `VACUUM FULL` 完成或恢复后继续使用。带引号的列名按原拼写查找，统计的类型覆盖沿用现有收集器。项目的联合统计命令仍可使用。[使用手册](MANUAL.md#只更新指定列的统计) · [验证范围](test-report.md#vacuum-target-columns-20261119)

## 2026-11-19 · 默认重写同时整理主表和长值

`VACUUM FULL` 在一次事务中替换主表、已有的长值文件及相应索引，保留仍在使用的长值编号。两组文件及其加密配套文件使用同一份恢复记录。限定的写入故障和重启测试验证了整组恢复。跨越该重写的时间点恢复仍待验证。[使用手册](MANUAL.md#分开清理主表和长值) · [恢复测试](test-report.md#vacuum-combined-full-20261119)

## 2026-11-18 · 选择普通清理的对象

普通 `VACUUM` 可用 `PROCESS_MAIN FALSE` 跳过主表清理，也可用 `PROCESS_TOAST FALSE` 跳过长值清理。多个同名选项采用最后一个有效值。`ANALYZE` 独立于两个清理选项。只做普通长值清理时，如果当前库内有活跃事务，会延后回收。

`VACUUM (FULL, PROCESS_MAIN FALSE)` 重写长值文件和对应的索引，保留主表文件、主表索引和长值编号。在替换文件前保留原文件副本，同一次提交决定整组文件的结果。[使用手册](MANUAL.md#分开清理主表和长值) · [验证范围](test-report.md#vacuum-toast-full-20261118)

## 2026-11-18 · 普通清理的长值处理

`VACUUM` 在没有长值文件，或有效长值堆只有文件头时，跳过长值回收阶段的主表扫描。已有长值仍按原有快照和文件检查规则回收。[使用手册](MANUAL.md#清理表占用的空间) · [验证范围](test-report.md#vacuum-empty-toast-20261118)

## 2026-11-18 · BRIN 在表重写后的可用性

`VACUUM FULL` 完成时，BRIN 摘要包含当前表标识和磁盘上的当前表定义。原有范围宽度与文件格式可以继续使用。回滚恢复旧表和旧索引，读取方仍会校验表标识、范围、文件校验和和快照。[验证范围](test-report.md#brin-vacuum-full-generation-20261118)

## 2026-11-18 · 写入后的索引维护

写入和部分表重写一次遍历目录来发现全文、GIN、GiST、SP-GiST 和 BRIN 索引。原有索引文件、本地表空间布局及 BRIN 范围宽度可以继续使用。需要维护这些索引的表在修改数据前会写入失效标记。提交、回滚和恢复沿用各自的原有流程。[测试范围](test-report.md#specialized-index-discovery-20261118)

## 2026-11-18 · 整数主键分页

默认表空间中无过滤条件的普通单表查询，可按单列 `smallint`、`integer` 或 `bigint` 主键加常量 `LIMIT` 和 `OFFSET` 读取分页。主键按数值升降序排列，仍会计算 `OFFSET` 跳过行的输出表达式。索引能用于当前快照且预算允许时，只读取需要的表行。新格式索引可以沿指定方向取够就停，原有十进制索引仍遍历所有键。其余查询由已有计划处理。[实际测试](test-report.md#signed-primary-key-prefix-20261118) · [索引格式](PACKAGING.md#整数主键索引格式)

新格式索引也支持用同一个主键与整数字面量、非空的有符号整数参数或已确认有效的内置整数常量转换作 `<`、`<=`、`>` 或 `>=` 比较。比较可反写，也可用 `AND` 取交集。空参数、小数及含列引用或函数的转换采用原查询计划。[范围与参数测试](test-report.md#prepared-integer-primary-key-range-20261118)

由普通有符号整数、布尔和文本列组成的表，可以在按主键分页时直接筛选列的 `IS NULL` 或 `IS NOT NULL`，也可用 `AND` 与上述主键范围组合。`OFFSET` 只计算符合条件的记录。生成列、域、数组及表达式筛选沿用原查询计划。[空值筛选测试](test-report.md#integer-primary-key-null-filter-20261118)

实际打开的整数主键页与所需排序列和方向一致时，直接保留输入顺序。需要临时文件时按该顺序写入并读出。表达式仍按原有顺序计算，回退到表扫描时仍按查询要求排序。[排序测试](test-report.md#presorted-integer-primary-key-page-20261118)

## 2026-11-18 · 排序查询的结果求值

支持的普通查询按基表的单列整数主键排序时，在实际取行时计算非排序输出。带 `LIMIT` 的普通堆表排序也可推迟识别出的高成本内置整数数组与文本转换。排序键、对应输出别名及序号仍在排序前计算。`OFFSET` 会求值它跳过的行。PostgreSQL 所选计划还受索引、数据量和代价等因素影响。[实际测试](test-report.md#ordered-projection-20261118)

## 2026-11-18 · 普通嵌套查询写入

普通 `INSERT … SELECT` 接受所测的含联接 `FROM` 子查询，包括多层子查询和联接的一侧来自子查询的情形。数组值保留实际类型和下标，同域空值可原样复制，转入其他域时按目标规则检查。`LIMIT` 取得所需行后结束，`OFFSET` 会读取它跳过的行。排序等必须先消耗输入的操作仍按其计划执行。若读取需要的行时报错，整条写入不提交任何一行。[实际测试](test-report.md#nested-insert-20261118)

## 2026-11-18 · 整数数组联接与带域类型的空值

使用 `smallint[]`、`integer[]` 或 `bigint[]` 作为全部 `USING` 联接键时，已绑定的直接列可在合并两行前排除明显不相等的键。所测重复行、数组下界和形状、两种 NULL、外联接补行和逐步读取行为与原路径一致。

如果右侧已经读完且需要处理下一条左侧输入，普通查询和普通查询写入可在当前会话的 `work_mem` 内建立一张临时查找表。每个候选仍按数组值比较，重复匹配仍逐条返回。需要更多内存时继续逐行查找。`work_mem` 在这里限制新增的查找表，联接此前保存的右侧行和比较摘要另外占用内存。[实际测试](test-report.md#array-lookup-20261118)

所测普通 `INSERT … SELECT` 可以把外联接补出的空值写回同一个数组域，即使域本身声明 `NOT NULL`。目标列声明 `NOT NULL` 时会返回 `23502`。没有同域身份的空值仍需执行域检查。[空值测试](test-report.md#integer-array-join-20261118) · [嵌套查询写入](test-report.md#nested-insert-20261118)

## 2026-11-18 · 数组列的联接

所测 `JOIN … USING` 和 `NATURAL JOIN` 保留已绑定的数组类型。相同域的两列合并后仍是原域，不同域降为共同的普通数组。普通数组的长度限制一致时保留该限制。`RIGHT JOIN` 的合并值来自右侧，`FULL JOIN` 取有值的一侧。只有未经转换、直接来自原列的合并值才报告原表和列编号。不同基础数组类型在绑定阶段返回 `42883`，包括 `LIMIT 0`。

已经检查过的同域值通过普通 `INSERT … SELECT` 复制时复用检查结果，混合域的结果写入目标域时重新检查。部分 `JOIN ON` 显式转换仍有缺口。[实际测试](test-report.md#array-using-20261118) · [外联接空值](test-report.md#integer-array-join-20261118) · [嵌套查询写入](test-report.md#nested-insert-20261118)

## 2026-11-18 · 派生表数组

所测普通派生查询和 `INSERT … SELECT` 保留数组的实际类型、维度、下界、NULL 和引用编号。结果直接来自原表字段时保留该字段的来源。相同数组域的直接引用保持域身份。普通数组与域值通过 `UNION ALL` 或 `VALUES` 合并时按共同类型处理，写入域列会执行域检查。

普通派生查询可按所测数组类型排序、去重并返回与边界行并列的结果。`LIMIT 0`、假条件和空来源保留列描述。非法字面量在绑定时报错，执行时的转换错误带有列描述。视图写入和可展开派生表达式的域检查次数仍有差距。[实际测试](test-report.md#derived-arrays-20261118)

## 2026-11-18 · 数组域

`CREATE DOMAIN ... AS integer[]` 等已实现的内置数组声明保留独立的域类型编号。元素转换后执行整个数组的约束。普通表可使用所测域的继承、默认值、显式转换及增改操作。直接赋值或选中分支完整保留已检查的同域值时复用检查结果。混用域与普通数组的条件表达式以及切片会产生普通数组，写入域列时执行域检查。

`CREATE DOMAIN` 和 `ALTER DOMAIN ... SET DEFAULT` 会检查普通数组字符串的格式和元素声明。默认值中的函数与域规则仍在实际写入时执行。已验证的修改可随事务和保存点回滚。

非空表添加数组域列、把现有列改成或改出数组域、修改域的规则及重命名目前会返回 `0A000`。所测先前登记为标量的错误数组域在使用时会返回 `XX001`。项目保留原目录，需要单独迁移此类旧声明。派生表类型、数组元素域、已有域类型的 NULL、触发器时序和长数组仍有差距。[测试与限制](test-report.md#array-domains-20261118)

## P42 当前事务提交补充（2026-11-07）

无写入事务仍保留内部txid、快照、SSI和锁生命周期；同一物理WAL owner位置未变且所有保守条件满足时，不为未被持久变更引用的保留ID写COMMIT或CLOG。不能据READ ONLY或SQL前缀省略写事务同步。目录失效与序列写入单独标记，UNLOGGED DDL／TEMP提交动作及检测到共享WAL推进时保留原路径。没有引入异步写入提交，没有改变磁盘／协议编码或校验。

新95条SQL与旧版回复逐字节一致，完整数据与实际崩溃恢复通过；原PG描述符来源差异仍可见，未声称整体PG等价。仍C++17／O2，根目录默认程序未提升。参见[最新边界、失败和性能证据](performance-report-2026-10-30.md#no-effect-transaction-publication-20261107)；原273和既有暂缓保持，Goal active。

## 2026-11-17：变长字段目录损坏

读取非 NULL 变长字段时，目录不完整、越界、重叠或不符合现有连续布局会返回 `XX001`，不再成功返回空字符串或其他字段字节。检查完整的行内目录，但不为检查而读取未选中的外部大字段。固定字段与由位图确定的 NULL 保留各自读取路径。实现仍使用项目原有磁盘与临时行格式，不与 PostgreSQL 数据目录互通；结构合法的内容替换及其他损坏类型并未全部验证。[测试与限制](test-report.md#variable-row-directory-20261117)。

<!-- P41 large-varchar-toast-search begin -->
<a id="large-varchar-toast-search-current"></a>
## VARCHAR逻辑长度与新旧元数据边界

新增VARCHAR逻辑字符长度元数据：显式长度支持1..10485760字符，未指定长度使用独立的无界标记，名义物理dsize仍不超过65535。列声明、pg_attribute／RowDescription、普通写入／更新、数组元素、domain／generated赋值、ALTER及项目逻辑导出使用真实长度。标量不再把65535字节误当成字符上限；已验证70000字符／245000字节UTF8和1MiB无界值。内部无界字节上限为1073741819，但没有实际验收1GiB值或整个PG字符类型族。CHAR旧限制、完整encoding／collation语义仍开放。

旧typeMod=-1按原dsize字符上限读取，不从65535猜测成无界；新显式正长度和私有-2保存在已有ITM1扩展，-2输出PG时为-1。旧数据可以由新版读取；旧程序没有识别这些新VARCHAR修饰符，不能承诺降级读取新写的schema。旧无界意图缺少可判定来源时不自动迁移，须明确新DDL／ALTER。名义dsize、SQL字符数和实际UTF8字节数分别处理。没有改变元组布局、校验、TOAST指针格式或WAL格式；仍是项目自定义存储，不是PG物理格式等价。

新141条VARCHAR SQL在独立PG18.6、旧bf9、候选C6均完整执行，三角色共423条核心SQL、305行／1249单元／132 NULL、228,538,937字节；10个正常Main0及2个预期SIGKILL -9。全值、顺序、重复数、NULL、状态／tag／Ready和全部七个描述字段与实际PG核对，关系OID只用各自真实探针映射。C6普通数据要求通过，仍有17个pg_class来源描述差异，以及3个大常量ADD DEFAULT的PG实现限制差异：PG对70000字节常量报54000，随后读取／DROP列报42703，项目接受并正确存取；这些差异保持开放，strict PG=false。137条V1参考模型的4个假设被真实PG否定，首次actual1及全部原始数据保留；141条V2在任何候选执行前冻结，另加4097字节默认值成功控制，没有按候选结果降低要求。

相关48个原有正式测试按当前要求：46个actual0；toast_test仍在604行 !corruptScan.open() 断言actual -6、后续NOTRUN；declared_type_cold_binding_test旧bf9与C6都actual1，12项中2个初始catalog条件失败，保留OPEN。全套未运行，full suite=false。原type_registry_test把65536声明当错误，旧源码在C6实际-6的首次观察保留；依据已冻结PG声明范围，扩充为65536／10485760成功及10485761／非法修饰符拒绝，更新源码在旧版-6、C6为0。没有删除负向或改掉其余要求。加上两个新测试，共50个不同正式测试，当前48个0和上述两个失败；另外的历史原断言失败单列保存。旧26项对照来自相同bf9正常核心／源码的P40实测，另外22项旧版在本批真实重跑；70个原源码终态及全库文件／模式独立核对。

所有正常窗口关闭后，项目DUMP扩展补测15条完整SQL、3个正常Main0：有界／无界VARCHAR及两类数组的真实逻辑导出，在全新数据库恢复并再次冷开，全值／NULL／全部七个描述字段正确。只验收这组类型声明与值，不声称项目DUMP已完整保留所有PG对象／约束。

[完整证据与保留差异](performance-report-2026-10-30.md#large-varchar-toast-search-20261107)。不关闭整个类型或存储族，用户暂缓范围不变。
<!-- P41 large-varchar-toast-search end -->

<!-- P40 vacuum-full-relation-snapshot begin -->
<a id="vacuum-full-relation-snapshot-current"></a>
## 当前FULL刷盘、备份与恢复边界

普通VACUUM FULL在备份前与重建后，只刷新目标逻辑关系及其分区／TOAST缓存，避免把其他表的脏页一并刷出。物理文件已同步，且在任何重建写入前全部unlink：这些文件优先用硬链接保留旧inode作为回滚映像，失败则完整复制；schema和specialized-dirty元数据继续独立复制。每份备份的fsync、完整大小／模式／SHA256校验，以及manifest、pending、替换文件／schema、WAL、COMMIT和undo的持久化顺序全部保留。本批只改TableManage.cpp的vacuumFull，没有修改全局缓存、index_file、WAL格式、CRC或恢复授权规则。

新增vacuum_full_relation_snapshot_test，以完全相同源码链接旧c8ca与正常C1核心。两个模式各有256行目标表／删除后16行、12行无关表、真实脏缓存、主键／二级／hash／bloom索引、70003字节以上TEXT、UTF8、空串／字面NULL／SQL NULL。旧版父actual1：6个优化断言失败，两次setup为1、四次冷开均0；所有热态／冷态完整值和RID NULL位图已正确，不是旧版数据损坏复现。C1父actual0且6子阶段全部0：成功模式实际10份同inode／nlink≥2物理备份；故障钩子对10次硬链接实际返回EXDEV，随后完整复制回退并通过热态及两次新进程冷开。无关堆同步2→0，无关脏页保留给自身owner，之后自身flush正常完成。所有拦截实际调用真实系统同步，未跳过fsync；EXDEV是显式故障控制，不冒充真实跨文件系统部署验证。

原22、62、72、28条SQL及实际wide OID控制全部重新执行，共185完整请求／2588行／11613单元／969NULL／45,817,233请求回复字节，8个正常Main0和1个预期SIGKILL -9，2315个闭库文件核对。全部完整请求与回复逐字节等于P39真实c8ca观察，再由独立解码器检查完整值／NULL／全部T7／错误／NOTICE／tag／Ready。原PG18.6参照逐字节复用，未声称本批新跑PG；62条中的9项、72条中的7项、28条中的3项SQL子分区差异继续开放，strict PG=false。

六种FULL专属有限故障控制在C1均首次尝试通过：schema发布前强杀、发布后提交前强杀、COMMIT后清理前强杀、发布报错后回滚schema期间再次强杀、提交后清理失败、回滚后清理失败。共120条完整SQL与4条真实中断FULL、10400行／48966单元／3696NULL／64,393,755字节，4个预期SIGKILL -9、8个正常Main0，6285个实际映像文件，一个预期XX000。6087条／47,972,984字节WAL独立核对CRC／prev链、COMMIT／ABORT／未提交边界和代次不可复用；两种清理失败后的后续DML与显式CHECKPOINT顺序及冷开全值正确。使用P39已接受V2钩子的同一字节，仅初开进程插桩，冷开正常C1；P39原V1漏拦截remove的失败属于历史保留，不是本批重试，未覆盖原记录。

本批仍只验收未来普通关系FULL的有限重写／关闭／强杀／回滚恢复。不能修复已被旧FULL写坏且没有新pending／退休授权的旧集群；P38实际损坏库继续保留。跨FULL的PITR／物理基备未验收；数据库排他锁范围仍大于PG表级锁，未验收分区FULL冷开或高并发等价。硬链接需要文件系统支持，实际失败会走复制回退；不宣称所有平台／文件系统已验证。原15项安全／TDE及额外用户暂缓范围保持，这六种FULL故障不是已暂缓的通用IO／分配器／保存点矩阵，也未恢复执行图／child-provider或retained planning／portal工作。

正式测试库存2402个文件（1135顶层／1140总C++），2401个旧测试逐字节不变；注册E2E684／独立E2E664不变。250个生产文件只改TableManage.cpp，正常CMake C++17/O2 C1为bf9ad7ae，旧c8ca0215、更早84bbadb4；61核心对象冻结。默认425165af不变。754个Markdown路径、725份保护记录保持，只在已有8文档插入说明。原273项和22 complete／166 partial／70 unverified／15 deferred_by_user不变；289条历史保持，新增partial第290条；IDX-07仍unverified/evidence[]。Goal active，直接master提交，未推送或替换默认程序。下方各批是各自历史程序的记录。 [完整报告](performance-report-2026-10-30.md#vacuum-full-relation-snapshot-20261107)。
<!-- P40 vacuum-full-relation-snapshot end -->

<!-- P39 vacuum-full-wal-generation begin -->
<a id="vacuum-full-wal-generation-current"></a>
## 当前FULL恢复能力与边界

修复普通VACUUM FULL仍沿用旧物理身份、冷启动把旧页镜像重放到压缩后堆的问题。每次重写分配新物理代次；同一内部事务记录出生、旧代次退休意图／完成及COMMIT。替换前先持久化只属于该关系的原文件、完整模式／大小／SHA256清单及pending记录，替换文件与schema全部落盘后才提交。失败和未提交崩溃先恢复旧文件／schema，再重放WAL；已提交只清理备份。完成回滚的durable receipt防止遗留备份覆盖后续已提交DML。旧09 schema仅在FULL成功时发布新代次及专门的0x23完成记录，普通旧名称重用仍拒绝错误归属。没有放宽CRC、物理身份或页缺口校验。

原先因冷开退出-6中断的同一旧库22条SQL计划，现在C1完整执行22条／2130行／9813单元／738NULL／12,433,869请求回复字节，两个正常Main实际0，944个闭库文件核对。初开16条完整请求和回复与P38旧84bb原观察逐字节一致，新增完成原先未运行的6条冷开。原始旧库种子334个名字／模式／字节不变；P38原失败、被旧观察器遮蔽的旧终态及缺失阶段保持原记录。

六种FULL专属有限故障控制全部经独立完整值／NULL／全部T7／错误／tag／Ready核对：schema发布前强杀、发布后提交前强杀、COMMIT后清理前强杀、发布报错后回滚schema期间再次强杀、提交后清理失败、回滚后清理失败。共120条完整SQL、4条确实发出后被中断的FULL、10400行／48966单元／3696NULL／64,393,755字节，4个预期SIGKILL -9和8个正常Main0，6285个实际映像文件；一个预期XX000保留。6087条WAL／47,972,984字节独立CRC与prev链核对，并核实各自COMMIT／ABORT／未提交及不可复用代次。两种清理失败后继续UPDATE，再显式CHECKPOINT，检查点确实晚于该DML提交；冷开值未被旧备份覆盖。只在初开Main加载版本化syscall钩子，冷开使用未插桩的同一正常C1。

原62、72、28条SQL及一条实际wide OID控制在本批C1重新执行，共163请求、458行／1800单元／231NULL／33,383,364字节，6个正常Main0和1个预期SIGKILL -9。所有完整请求与回复均与P38实际84bb逐字节一致，独立第二解码器核对全部值、NULL、T7、错误、NOTICE、tag和Ready；复用的是已认证归档中的真实PG18.6参照，没有本批新跑PG的声明。原62的9项差异、72的7项差异及28的3项SQL子分区差异继续保留，strict PG=false。

本批验收只覆盖未来普通关系FULL的有限重写／关闭／强杀／回滚恢复情形。不能修复已被旧FULL写坏且没有新pending／退休授权的旧集群；P38实际失败库仍保留。跨FULL的PITR／物理基备重建未验收，不能仅凭新生命周期记录重建重写后的完整堆。内部事务暂时使用数据库排他锁，再取表锁和cache锁，并非PG表级并发等价；热态分区既有回归通过，不宣称分区冷开闭环。原始15项安全／TDE暂缓与额外用户暂缓记录保持；这六项不是已暂缓的通用IO／分配器／保存点故障矩阵，也未修改执行图／child-provider、retained planning／portal或CPU-sort interrupt。

正式库存2401个测试文件（1134顶层／1139总C++），2399个旧测试逐字节不变，注册E2E684／独立E2E664不变。源码250个文件，正常CMake C++17/O2候选C1为c8ca0215，旧84bbadb4、更早56aad0c0；默认425165af不变。754个Markdown路径和725份保护记录保持，只在8份已有文档插入本批说明。原273项和22 complete／166 partial／70 unverified／15 deferred_by_user不变，既有288条历史保持、新增partial第289条；IDX-07仍unverified/evidence[]。Goal active，直接master分批提交，未推送或替换默认程序。下方各批均为对应历史程序的记录。 [完整报告](performance-report-2026-10-30.md#vacuum-full-wal-generation-20261107)。
<!-- P39 vacuum-full-wal-generation end -->

<!-- P38 scalar-text-logical-limit begin -->
<a id="scalar-text-logical-limit-current"></a>
## 2026-11-07：标量TEXT长值及实际兼容边界

修复标量TEXT把持久化名义宽度65535误当逻辑值上限的问题：统一的字符字节限制函数对非数组TEXT使用1,073,741,819字节上限，并让旧式UPDATE校验也使用该函数。既有TOAST读回、插入和行构造因此一致处理完整长值；表结构dsize仍为65535，内联引用和存储格式不变。实际验证到1MiB，未进行接近1GiB的端到端容量验证。旧数据可由新程序读取；旧程序不能读取新写入的超64KiB TEXT，不能据此承诺降级后的值兼容。

新增72条SQL分别在真实PG18.6、旧版56aad0c0和当前程序执行：216条核心请求、507行、1935单元、80NULL、73,199,459请求／回复字节，7个Main正常0、2个主动SIGKILL终态-9。独立解码器核对完整值、NULL、全部T7、tag、Ready、错误及NOTICE，当前目标TEXT用例通过；严格PG比较仍有7项差异：4项系统目录列来源OID元数据，以及大声明／无界／多字节大VARCHAR的3项差异。初轮强杀前已删除1MiB行，其最大存活TEXT为200006字节；该组1MiB重写后的冷开来自正常关闭，不把它计作1MiB崩溃恢复证据。

实际旧版30412452创建、正常闭库并冷开验证的after-DELETE种子，334个名字／模式／字节在本批前后完全一致，固定／单长／多长字段人口241／241／113。另做不含FULL的18条普通维护控制，每角色18条，共36请求／3070行／14670单元／1110NULL／16,337,172字节，4个Main正常0；当前在旧模式中写入70003字节及1MiB TEXT后，普通VACUUM和新Main冷开全值／T7通过，未改动固定／单长字段完整wire。再以相同原始种子做独立18条崩溃控制，共36请求及相同全值工作量，2个主动SIGKILL -9、2个新Main正常0，确认提交后完整1MiB TEXT存活并读回。两项控制各有1600个闭库／崩溃映像文件核对；它们不替代下面失败的原始FULL测试。

原62条SQL重新用旧版和当前执行，共124请求、4个Main正常0，完整请求与回复逐字节一致，真实PG18.6原始oracle和既有9项差异保持。P37原28条维护SQL计划字节不变，另在真实PG／旧版／最终C2重新执行，共84核心请求、144行、553单元、129NULL、2,873,498字节、6个Main正常0；额外4条实际OID／PG版本控制单列。原TEXT70003插入、立即读回、冷开读回3个确切缺口现与PG完整值和T7相符，其余25条旧／新完整回复字节不变。28条中24项值／状态／tag匹配、1项按各库真实正OID核对，仍有SQL子分区创建0A000、子表目录身份及冷开身份缺行3项差异，strict PG=false。

新发现的普通VACUUM FULL／WAL恢复缺陷仍OPEN，属于下一项必须处理的非暂缓工作。原始旧模式22条矩阵，两版各完成初开16条并正常退出0；当前16条全值正确，但之后冷启动失败，两版各6条冷开SQL未运行。旧版首次观察器的cleanup断言遮蔽了已退出子进程的wait状态，因此其冷开actual exit未记录；修正观察器后只继续原先未启动的当前角色，实际冷开退出-6，未重跑或补写旧版状态。提前运行的独立审计也因缺少完整receipt实际退出1，失败保留。独立CRC32C核对定位LSN6784528的有效8192字节页镜像：cv_sig、物理身份3、旧块22；FULL后同身份的堆仅18页，重放拒绝跨越4页的缺口。CRC为0xd116b066，名义行宽0是合法format2而非本次原因。本批未修改恢复代码；需要正确的重写物理代次／恢复边界，不能靠忽略错误或无界补页关闭。实际失败快照和正常旧模式混合长值种子均保留在本地。

10项相关原生测试在旧版与当前均actual0：vacuum_toast_test、parallel_vacuum_test、vacuum_page_lock_test、vacuum_full_test、bytea_large_toast_test、ordinary_project_toast_demand_test、sorted_projection_null_bitmap_cost_test、view_column_dependency_test、vacuum_toast_physical_reference_test、alter_column_toast_generation_test。旧版前9项使用既有相同源码／对象／ELF的真实终态，第10项重新执行；当前10项均本批执行。既有toast_test两版仍在第604行 `!corruptScan.open()` 断言中止（actual -6），后续检查NOTRUN，未改预期，full suite=false。

strict PG=false，没有关闭整个功能族。[完整报告](performance-report-2026-10-30.md#scalar-text-logical-limit-20261107)。
<!-- P38 scalar-text-logical-limit end -->

<!-- P37 vacuum-physical-references begin -->
<a id="vacuum-physical-references-current"></a>
## 2026-11-07：物理TOAST引用不依赖调用者NULL绑定

当调用者仍绑定一次真实 TableScan 的正 RID，特别是另一个数据库中同名表的 NULL 行时，旧收集器可能漏掉仍在使用的 TOAST 引用并回收这些对象；新代码只使用正在检查的物理元组。该触发由原生维护接口复现，未将正常 SQL 对照中的旧／新相同结果伪称为 SQL 数据丢失复现。

修复普通 VACUUM 的长字段引用收集：在原有页锁和 pin 内，直接读取所属物理元组的 NULL 位图、变长字段目录和有界字节跨度，不再通过可能读取调用者 RID/NULL 状态的执行器取值接口。固定区大小与变长列索引每次维护预先计算，普通内联值无需复制整行或逐值构造字符串。活动快照保护、所有物理存活槽的遍历、锁／pin、索引／分块校验和回收策略保持。

原62条SQL在旧版30412452和C1全部执行，4个初开／冷开Main正常0，完整请求／回复逐字节相同，沿用并核对真实PostgreSQL18.6原始oracle，既有9条协议差异仍在。另以真实PG18.6、旧版和C1各执行28条新维护SQL及冷开读取，共84请求／142行／549单元／129NULL／2733516字节，6个Main正常0；第二套解码器核对全值、NULL、完整T7、tag、Ready和原始错误／NOTICE。28条中旧／新完整wire一致；21项值／状态／tag与PG相符，1项用各库真实正OID分别核对，另6项PG差异保留，strict PG=false。

本批实际PG缺口包括：TEXT70003字符INSERT在产品返回22023而PG成功，立即读取与冷开读取缺该行；SQL `CREATE TABLE ... PARTITION OF` 返回0A000，子表目录身份及冷开身份读取缺行。原生分区物理存储控制不代表这项SQL功能已实现，也不代表逻辑分区扫描已通过。

8项相关原生测试在旧版和C1均actual0：vacuum_toast_test、parallel_vacuum_test、vacuum_page_lock_test、vacuum_full_test、bytea_large_toast_test、ordinary_project_toast_demand_test、sorted_projection_null_bitmap_cost_test、view_column_dependency_test。其中旧版后3项复用相同源码／冻结对象／ELF的既有正常终态，其余均本批实际执行。既有toast_test在旧版与C1仍于第604行 `!corruptScan.open()` 断言中止（actual -6），保留失败，后续断言未运行；未修改测试预期，full suite=false。

未扩大PG兼容承诺；[真实正负开销与边界](performance-report-2026-10-30.md#vacuum-physical-references-20261107)。
<!-- P37 vacuum-physical-references end -->

<!-- P36 physical-row-null-reuse begin -->
<a id="physical-row-null-reuse-current"></a>
## 2026-11-06：当前物理行 NULL 状态的局部复用

扫描展开长字段时，借用该物理行已捕获的 NULL 位图；排序后的投影在核对真实来源、具体 Sort 类型和全部物理列声明后，借用排序已保存的位图。借用仅存在于一次取行调用内，退出与异常均恢复原绑定；表结构不匹配、Sort 子类及其他来源继续原路径。没有新增页／allocator 缓存或改变文件身份检查本身。

选中的虚拟列仍读取实际依赖并保留运行时错误；未扩大投影需求或修改 Sort 子类的虚调用。内存／落盘排序与NULL/空串/文本NULL、二进制、长字段均有完整值检查。

原 62 条 SQL 在旧版与 C1 全部重新运行，初开／冷开 4 个 Main 正常0，完整请求／回复逐字节一致；全部 T7、值／NULL、SQLSTATE、诊断、tag 与 Ready 保留。既有 9 条 PostgreSQL 差异仍在，strict PG=false；沿用并核对真实 PostgreSQL18.6 的固定原始 oracle，没有运行 PG 速度对比。

另外 7 项相关原生回归在旧版和 C1 均实际 exit0。既有 toast_test 在两版均于第 604 行 `!corruptScan.open()` 断言中止（actual -6）；保留为失败，后续断言未运行，未修改测试预期或调查／修复该故障模块。首个原生控制器因此停止，后续仅执行原计划尚未启动的 11 个运行，没有重跑已完成项，也没有宣称全套通过。

只接受有限执行优化，未承诺所有操作变快；[完整开销与未解决项](performance-report-2026-10-30.md#physical-row-null-reuse-20261106)。
<!-- P36 physical-row-null-reuse end -->

<!-- P35 view-column-dependencies begin -->
<a id="view-column-dependencies-current"></a>
## 2026-11-06：普通 SQL 视图依赖与删除契约

创建／兼容替换视图时，从已绑定的真实来源、具体列及查询子树记录依赖，覆盖投影、谓词、排序、分组、窗口、子查询与 USING/NATURAL 键。删除前先检查依赖；RESTRICT 返回 2BP01，未引用列仍可删除。CASCADE 按依赖顺序删除相关视图，后续子命令失败时由已有 DDL 快照恢复文件和目录记录。列序号压缩后，剩余引用沿用已有重映射。

CREATE/REPLACE 从纯绑定声明记录真实关系 OID 与列号，不执行表达式推断值；星号固定当前展开，列别名映射回实际来源。有效旧视图在删除前只读绑定，单来源旧星号需历史输出前缀的明确证据；歧义旧定义会失败，不猜测已丢失的数据。编译目录来源不要求物理堆／view 文件。

删除保护在注释清理、堆重写前执行；IF EXISTS 的缺失列不删除视图。CASCADE 包含依赖视图与其子视图，失败恢复由已有 DDL 事务快照负责。普通保存点恢复经真实 SQL 验证，未扩展到通用注入故障矩阵。

本批范围是普通 SQL 的静态 DDL 关系／列依赖。视图来源 T7 的零 origin、列别名运行时重绑定、部分嵌套视图、字面量／envelope 运行时、含歧义历史的旧视图、物化视图、函数／类型依赖及大量视图的扩展性仍有缺口；普通 pg_attribute 查询尚未补齐。用户暂缓范围保持，未修改执行图／child-provider、portal 或通用故障矩阵。

完整 T7、NOTICE／错误明细等 PG 差异仍保留，未声称完整协议等价。[测试](test-report.md#view-column-dependencies-current)及[真实开销](performance-report-2026-10-30.md#view-column-dependencies-20261106)给出本批界限。
<!-- P35 view-column-dependencies end -->

<!-- P34 projected-toast-demand begin -->
<a id="projected-toast-demand-current"></a>
## 2026-11-06：普通物理部分列投影

普通物理游标上的部分列投影按实际选择解码字段，复用当前行 NULL 位图，仅解析被选中长字段的 TOAST 引用。选中长字段读取失败仍在行输出前报错，输出值、NULL、RID 与旧路径的列顺序保持。全列/星号投影继续原 materialization 路径；选中虚拟列保留原完整输入。过滤、索引、排序、缓冲和不同 schema 的子路径仍由各自已有执行路径处理。

原生用例覆盖真实缺失 TOAST 文件、SQL NULL/空串/字面 NULL、marker-looking 字符串、UTF8、换行、BYTEA 和虚拟列错误。普通协议的完整 RowDescription/数据/NULL/错误/tag/Ready 与旧版一致；原 PostgreSQL 差异仍保留。本批适用于当前普通执行器，保留既有存储格式；retained/参数/portal/wire-format2、未选中显式 CAST 分析和用户暂缓边界保持。详见[完整报告](performance-report-2026-10-30.md#projected-toast-demand-20261106)。
<!-- P34 projected-toast-demand end -->

<!-- P33 pg-class-declaration begin -->
<a id="pg-class-declaration-current"></a>
## 2026-11-06 pg_class declaration and value boundary

The accepted candidate is normal CMake C++17/O2 C2 `280ad4a8`; the first C1 is rejected and retained as evidence. This is a partial catalog feature, with no speed improvement or full PostgreSQL compatibility claim.

The mutable CatalogService startup owner now creates and persists actual relation1259, rowtype83/array273 and34 sequential attributes. The extra actual types are `pg_node_tree`194, `aclitem`1033 (16 bytes/alignment `d`) and `_aclitem`1034. Cold metadata snapshots neither bootstrap nor allocate or publish. A loaded incompatible class/type/attribute/dependency declaration raises `XX001`; the finite tested conflicts do not claim an exhaustive corruption/fault matrix.

Type discoverability does not grant a value codec. Selected CAST/typed-literal conversions for these metadata-only declarations, including NULL/array input, raise `0A000`. No input/output function OID is invented. The generic declaration resolver and unselected explicit-CAST input analysis are unchanged. Ordinary qualified user types with the same basename remain separate.

The ordinary `pg_class` renderer still implements only `oid, relname, relnamespace, relkind, relnatts, relpersistence, relowner`; the other27 values and wildcard remain unsupported. Virtual source origins still differ from PG; the tested `pg_attribute` SQL route still fails `42P01`. This does not provide a catalog heap/MVCC, ACL/security semantics, retained planning/portal/format2 work or full CAT02 closure. [Full unfiltered evidence](performance-report-2026-10-30.md#pg-class-declaration-20261106).
<!-- P33 pg-class-declaration end -->

<!-- CURRENT_LEGACY_LOG_APPEND_20261106 -->

## 本批有限日志契约（P32-C1）

普通日志 `::log` 仍按 time、四个空格、user、四个空格、operation 和换行追加原始字节；每次实际打开当前路径，以 `O_APPEND` 和六段 `writev` 写入，EINTR 重试、正短写继续消费未写后缀，零进展或其他写错误停止并关闭。打开失败仍输出 `error 1` 并返回0；权限、已有前缀、rename/unlink 与真实 symlink 重新解析保持。`getTime`、`auditLog` 正文字节未变，没有持久缓存日志FD或改服务端协议发送。

验证限本地普通文件与默认char-codecvt环境；真实短记录并发、轮转及有限系统调用控制不构成NFS、大记录事务原子性、fsync持久性或完整故障矩阵承诺。本批不改协议、目录/参数帧/retained/provider边界；58目标仍53通过、4冷锚仍失败，共9项普通差异未豁免。产品、PG行为目标和wire格式版本仍分别定义。[本批完整报告](performance-report-2026-10-30.md#legacy-log-append-20261106)与可逆原始证据（可选本地文件 `benchmarks/legacy-log-append-20261106.json.gz`）。以下原契约不变。

[R145](issue-review-r145-search-path-value-identity.md)有限支持SQL SET search_path的
逐参数list-quote、原样名字数据、空名字及FROM CURRENT真实事务赋值。
PG3573、Root18/clean10及独立复核通过；不据此宣称startup raw GUC格式、
全部数字/Unicode标识符语法、quote_all_identifiers或其它参数事务语义完整。
R144应用名规范化按用户要求暂缓，没有在本项接受。

本契约定义 DBMS_C_plus_plus 可以对外作出的兼容性声明。它把产品版本、
PostgreSQL 行为目标、wire protocol 和项目扩展分开版本化，避免把“psql 能连接”
误写成“与 PostgreSQL 等价”。当前总账状态仍只取自
[`postgresql-18-gap-audit.md`](postgresql-18-gap-audit.md) 与
[`gap-progress.json`](gap-progress.json)。

## 四个独立版本轴

| 版本轴 | 当前值 | 含义 | 不代表什么 |
| --- | --- | --- | --- |
| 产品版本 | `0.2.0` | 本项目自己的 SemVer；唯一代码事实源是 `src/common/version.h`，并与 CMake、包和 CHANGELOG 校验 | 不等于 PostgreSQL server 版本 |
| 行为兼容目标 | `PostgreSQL 18`，差分基线 `18.6` | `postgresql18` 模式要逐项逼近的 SQL、catalog、事务、错误和协议行为 | 当前尚未达到该目标 |
| wire protocol 上限 | `3.0` (`196608`) | 本地实现的最高协议版本；3.x 新 minor 会通过 `NegotiateProtocolVersion` 降到 3.0 | 不表示实现 PostgreSQL 18 的全部前后端消息或 libpq 行为 |
| 扩展契约 | `extended` | 显式启用项目自己的非 PostgreSQL SQL 和管理入口 | 不是 PostgreSQL、MySQL 或其磁盘格式兼容模式 |

这四个值可以独立变化。产品发版不能暗示 PostgreSQL 行为目标已经完成；修改
wire protocol 不能自动提升行为兼容声明；增加 extended 命令也不能扩大
`postgresql18` 模式的声明范围。

## 对外定位和模式边界

在 273 项审计全部达到验收门之前，本项目的准确定位是：

> 一个提供 PostgreSQL wire protocol 3.0 子集、可供部分 PostgreSQL 客户端连接的
> 自有 DBMS，正在以 PostgreSQL 18.6 为差分基线建设行为兼容性。

不得使用“PostgreSQL 18 compatible”、“drop-in replacement”、“PG18 equivalent”
或同义的无范围限定声明。

`postgresql18` 是默认模式。它只能接受 PostgreSQL 18 语法或项目已经实现并验证的
对应行为；未实现能力必须返回稳定且合适的 SQLSTATE，不能写入 sidecar 后伪造成功。
项目语法必须被拒绝，不能因默认值、客户端或调用入口不同而泄漏。

`extended` 只能由 `DBMS_COMPATIBILITY_MODE=extended` 或会话级
`SET compatibility_mode = extended` 显式进入。它可以开放项目命令，但不会把没有
运行时的 PostgreSQL 对象变成成功操作。切换模式不改变产品版本、wire protocol
版本、数据格式或当前 database。

模式分派只匹配完整目标参数名，不扫描普通SET的值内容；相似或带点名称
不是该builtin。普通参数的TO/等号分隔符从引号外定位，不把数据中的等号当语法。
[R141](issue-review-r141-set-parameter-identity.md)仅验证这些有限边界，不代表完整GUC
语法、参数域、quoted模式值或事务级LOCAL已经实现。

[R143](issue-review-r143-show-guc-protocol-results.md)仅覆盖application_name、
client_encoding、search_path、lc_monetary四个已实现标量SHOW的固定text结构与值传输：
支持Simple及已Describe的Extended text/binary，空串与文字NULL不冒SQL NULL，
路径换行不拆行。这不代表完整SHOW族、应用名值规范化或全部GUC事务语义完成。

[R142](issue-review-r142-quoted-set-parameter.md)将完整单token的quoted普通SET目标
按GUC大小写无关规则解码，覆盖已实现应用名/编码/路径/locale与LOCAL搜索路径；
原始@变量语法不由quoted目标进入。值解析、未知参数错误映射与其它事务作用域
没有扩展，不意味着完整GUC或TimeZone暂缓语法完成。

进程启动必须通过 `-D/--data-dir` 或 `DBMS_DATA_DIR` 显式选择本项目数据根。
`DBMS_CONTROL` 的项目 magic 和 system identifier 只声明 DBMS-C++ 自有 cluster
身份，不代表磁盘格式与 PostgreSQL 兼容；含 `PG_VERSION` 的 PostgreSQL cluster
会被拒绝，运行状态不会写入调用者的启动 CWD。

## 本项目时间列的物理版本

schema9/A/B/C中的Legacy秒列保持原物理单位；新SQL标量TIME/TIMESTAMP/
TIMESTAMPTZ使用schema-D的TCM1逐列标签及int64微秒。timestamp基准为2000年，
不能按槽宽或typmod猜单位，也不能用旧程序打开新格式后静默降级解释。
具体写入、转换、索引及冷读的限定验证见[R136](issue-review-r136-temporal-microsecond-storage.md)；
完整升级/降级、TIMETZ、数组precision与全部时间输入域仍不得推导为已验收。
这不改变产品0.2.0、wire3.0、目标18.6或A/B门状态。

## 两级验收标准

### A. “PostgreSQL 客户端可连接”

只有同时满足下列条件，才可对明确列出的客户端版本声明“通过 PostgreSQL wire
protocol 子集连接”：

1. 真实 TLS 构建完成 startup、认证、ParameterStatus、简单查询、扩展查询、取消、
   通知和错误恢复的协议测试；未覆盖的消息必须列为限制。
2. 服务器正确协商其真实最高 wire 版本；不得把 `server_version` 或协议协商值用作
   行为兼容证据。
3. 对支持的消息和 SQL，返回的帧顺序、字段、OID、command tag、SQLSTATE 和事务状态
   有差分回归；畸形输入 fail-closed，不能崩溃或使后续连接失步。
4. 发布说明列出测试过的客户端、版本、TLS/认证方式及已知缺口。仅“psql 能启动”
   或单条 `SELECT 1` 成功不通过此门。

通过 A 门只允许声明 wire/client interoperability 的限定子集，不能声明 PostgreSQL
行为兼容。

### B. “PostgreSQL 18 行为兼容”

只有同时满足下列条件，才可声明 PostgreSQL 18 行为兼容：

1. [`postgresql-18-gap-audit.md`](postgresql-18-gap-audit.md) 的 273 项全部为
   `complete`；`partial`、`unverified` 和 `deferred_by_user` 均阻止该声明。
2. 183 个 PostgreSQL 18 命令及 SQL/type/function/catalog/transaction/storage/
   replication/protocol/operations 各功能族都有可重复的 PostgreSQL 18.6 差分矩阵；
   值、类型元数据、错误、可见性和副作用均一致，不能只比较文本成功与否。
3. PostgreSQL regression/isolation、协议客户端、崩溃恢复、故障注入、升级/降级、
   sanitizer、fuzz、soak 和并发 history 验证达到审计中对应门槛，并为 clean worktree
   生成机器可读发布报告。
4. `postgresql18` 模式下所有项目扩展均有负向测试；未实现能力明确失败，不存在
   compatibility-record 假成功。
5. 发布文档逐项限定二进制、扩展 ABI、catalog、逻辑/物理复制及 on-disk 格式。
   除非它们各自通过专项验收，不得推导为兼容。

## 发布声明矩阵

| 状态 | 允许的声明 | 禁止的推导 |
| --- | --- | --- |
| A 门未通过 | “实现中的 PostgreSQL protocol 接口” | 任何客户端兼容或 PG 行为兼容声明 |
| 仅 A 门通过 | “已验证客户端 X/Y 可通过 wire 3.0 子集连接”，并链接报告和限制 | PostgreSQL-compatible、SQL/catalog/transaction 等价 |
| A、B 门均通过 | “对 PostgreSQL 18.6 行为兼容”，并链接全量报告与仍不兼容的非目标接口 | PostgreSQL 二进制、extension ABI、物理复制或磁盘格式兼容，除非另有专项证明 |

当前状态是 **A 门和 B 门均未宣告通过**。任何发版、README、包描述和客户端握手
字段都必须遵守这张矩阵；实时进度变化由总账决定，而不是修改本文中的结论。

## 变更规则

- PostgreSQL 主版本目标、差分 patch baseline 或 wire 上限变化，需要独立变更记录、
  对应矩阵刷新和测试更新。
- 行为差异必须进入 273 项总账对应条目；没有条目时先新增审计项，不能只改营销文案。
- 只有 `scripts/check_gap_progress.py --require-complete` 成功且 B 门的发布证据齐全，
  才能把 B 门状态改为通过。
- `server_version` 为客户端解析所需的互操作字段，不是产品身份或兼容认证；产品身份
  始终使用 `DBMS_VERSION_STRING`。
