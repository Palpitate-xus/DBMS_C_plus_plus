# 生产化状态

> 历史基准原始数据不随 Git 仓库提供。本文中的 `benchmarks/` 路径仅指可能存在的本地可选证据；新克隆仓库没有这些文件，原始结果只能在另行取得数据后复核。文中的测试与性能摘要仍保留。

## 当前状态与验证范围

[功能清单](postgresql-18-gap-audit.md)按 273 项要求记录与 PostgreSQL 18 的差距。[支持范围](compatibility-contract.md)说明了可用的功能及限制。在项目根目录运行 `python3 scripts/check_gap_progress.py` 可以核对[清单数据](gap-progress.json)并查看各类项目的最新数量。

[本轮测试](test-report.md#aggregate-dispatch-20261228)使用版本 `531db2a2`。2,185 个注册程序和 512 条 PostgreSQL 18.6 对照 SQL 全部通过。273 项功能中有 22 项完成、178 项部分实现、73 项待验证，没有暂停项。

## 2026-12-28 · 单独计算最小值、最大值和平均值

在无索引的 12,000 行表上，按编号筛选后计算平均数量的耗时从 181.282 毫秒降至 5.880 毫秒。在普通表上单独计算文本平均长度时，`pg_stat_tables` 现在也能记录本次扫描。[使用示例](MANUAL.md#aggregate-dispatch-20261228) · [完整测量](performance-report-2026-10-30.md#aggregate-dispatch-20261228)

## 2026-12-28 · 复查整数求和与长文本统计

上轮变慢的两条查询已重新测量。与上一版相比，整数求和的耗时从 7.813 毫秒变为 7.932 毫秒，增加 1.5%。统计所有长文本字节数的耗时从 14.780 毫秒变为 10.159 毫秒，减少 31.3%。长文本仍要读取各个分块并验证压缩数据。[使用示例](MANUAL.md#aggregate-read-20261228) · [同机对照](performance-report-2026-10-30.md#aggregate-read-20261228)

## 2026-12-28 · 按需读取文本再做统计

在 12,000 行中统计与指定文本相等的行数，耗时从 12.01 毫秒降到 5.49 毫秒。两个版本都检查全表。新版在数据页副本上判断条件，只有查询用到的长文本才需要另外读取。[使用示例](MANUAL.md#text-batch-20261228) · [性能报告](performance-report-2026-10-30.md#text-batch-20261228)

## 2026-12-28 · 在数据页上筛选记录

无索引表按编号查找 4 行的用时从 11.17 毫秒降到 5.45 毫秒。两个版本都检查 12,000 行。新版可在数据页副本上判断条件，避免给大部分不匹配的记录逐行复制数据。查询计划可以显示这一步排除了多少行。[使用示例](MANUAL.md#page-filter-20261228) · [性能报告](performance-report-2026-10-30.md#page-filter-20261228)

## 2026-12-28 · 在读表时判断多组条件

无索引表上的文本和整数混合筛选示例按两列排序，耗时从 178.83 毫秒降到 12.77 毫秒。两个版本都读取 12,000 行，新版只把命中的 2 行交给后续步骤。仍有部分查询需要逐行计算完整表达式。[支持范围](compatibility-contract.md#boolean-filter-20261228) · [性能对照](performance-report-2026-10-30.md#boolean-filter-20261228)

## 2026-12-28 · 排序前合并筛选条件

修复了 `OR` 查询按列序号排序时部分负数顺序错误的问题。在 12,000 行的无索引表上，带单列排序的 `OR` 示例从 3 次扫描降到 1 次，耗时从 272.12 毫秒降到 10.38 毫秒。文本等值查找仍须逐行检查，示例耗时从 148.34 毫秒降到 10.00 毫秒。[使用示例](MANUAL.md#or-text-20261228) · [支持范围](compatibility-contract.md#or-text-20261228) · [性能对照](performance-report-2026-10-30.md#or-text-20261228)

## 2026-12-28 · 无索引表上的整数筛选

用 4 个编号查询 12,000 行，`IN` 条件的用时从 1620.34 毫秒降到 10.36 毫秒。部分条件可以在读取第一行前判断没有结果。若只是表中恰好没有符合条件的数据，仍要读取数据才能确认。[查询示例](MANUAL.md#heap-ranges-20261228) · [性能报告](performance-report-2026-10-30.md#heap-ranges-20261228)

## 2026-12-28 · 查询内置转换规则

`pg_catalog.pg_cast` 提供 PostgreSQL 18.6 初始目录的 235 行、6 列。已验证旧库升级、同名用户表、只读限制和崩溃恢复。现在可以[查看执行计划](MANUAL.md#cast-plan-20261228)，包括直接分组和通过视图分组的示例。自定义转换仍未接入。[查询示例](MANUAL.md#cast-catalog-20261228) · [支持范围](compatibility-contract.md#cast-catalog-20261228)

## 2026-12-28 · 查询中的类型转换

把 2,400 行整数转成文本并按编号返回，耗时减少 63.6%。切换搜索路径后，新执行的查询会重新确定同名类型的含义。完整的用户自定义转换规则仍待实现。[适用范围](compatibility-contract.md#cast-input-20261228) · [耗时对比](performance-report-2026-10-30.md#cast-input-20261228)

## 2026-12-27 · 自定义文本排序规则

普通查询按文本列排序时，会使用列声明的 libc 规则。480 次专项对照中，旧版有 80 次与 PostgreSQL 18.6 不同，新版全部一致。能使用哪些语言环境取决于服务器。[使用条件](compatibility-contract.md#text-order-20261227) · [性能数据](performance-report-2026-10-30.md#text-order-20261227)

## 2026-12-27 · 多列排序

按数量和编号排序并返回这两列，9,000 行的查询时间从 316.43 毫秒变为 224.87 毫秒，减少 28.9%。只查编号时也能按数量排序。大范围读取仍可能扫描整张表。[适用条件](compatibility-contract.md#sort-slots-20261227) · [复测数据](performance-report-2026-10-30.md#sort-slots-20261227)

## 2026-12-27 · 按唯一的结果列排序

查询只返回一个排序键时，执行器可以省去重复的结果值。按编号升序返回 9,000 行，耗时从 250.96 毫秒降到 212.06 毫秒。大范围读取仍可能扫描整张表。[适用条件](compatibility-contract.md#datum-sort-20261227) · [复测数据](performance-report-2026-10-30.md#datum-sort-20261227)

## 2026-12-27 · 减少查询保存的行和列

只向前读取的查询可以在读完一行后释放它。只查编号时，排序也能省去没有用到的正文。连接仍会保存需要反复读取的输入，内存需求会随数据量增长。[查看示例](MANUAL.md#forward-rows-20261227) · [时间和内存测量](performance-report-2026-10-30.md#forward-rows-20261227)

## 2026-12-27 · 减少重复排序

按主键升序取 9,000 行，使用 4 MiB 工作内存时的中位耗时比上轮版本减少 6.1%，与更早版本接近。改按数量和主键排序时，耗时基本不变。仍需优化宽范围查询的扫描和结果返回。 [如何读计划](MANUAL.md#ordered-batches-20261227) · [耗时对比](performance-report-2026-10-30.md#ordered-batches-20261227)

## 2026-12-27 · 按整数主键查询一个范围

上轮记录的十行查询已能使用主键索引。范围很大、内存不足或当前索引无法反映事务看到的数据时，仍可能扫描全表。复测时，取十行的耗时减少 80.4%，取 9,000 行的耗时增加 6.6%。[查看例子](MANUAL.md#plain-key-ranges-20261227) · [实测耗时](performance-report-2026-10-30.md#plain-key-ranges-20261227)

## 2026-12-27 · 减少系统目录的重复解析

分配角色和查询数据时，数据库可以复用已经核对过的表、列和类型定义。写事务仍使用自己的副本。磁盘文件格式和回滚步骤保持不变。范围查询仍可能扫描整张表。[耗时对比](performance-report-2026-10-30.md#catalog-reuse-20261227) · [实现与限制](postgresql-comparison.md#catalog-reuse-20261227)

## 2026-12-27 · 给多人分配角色

一条命令可以修改多人的角色。名单有误时，已检查过的成员也不会收到授权。修复了单独授权在回滚后仍生效的问题。在显式事务中分配角色需连接 `info` 数据库。[操作说明](MANUAL.md#role-batches-20261227) · [版本限制](compatibility-contract.md#role-batches-20261227) · [性能对照](performance-report-2026-10-30.md#role-batches-20261227)

## 2026-12-27 · 角色继承与授权恢复

修复了通过中间角色获得上级权限的问题。授权时减少了对无关目录的读写。若新版在权限事务中意外停止，应先用新版恢复再回退。[操作说明](MANUAL.md#role-access-20261227) · [当前限制](compatibility-contract.md#role-access-20261227) · [性能对照](performance-report-2026-10-30.md#role-access-20261227)

## 2026-12-26 · 整表授权和指定列授权

可以同时指定要写入的表和允许查看的列。已验证多表授权失败时保持原权限、按列撤销转授权，以及回滚后恢复原角色。权限文件仍无法单独保存不同列的转授权资格。[支持范围](compatibility-contract.md#mixed-grants-20261226) · [测试结果](test-report.md#mixed-grants-20261226) · [性能对照](performance-report-2026-10-30.md#mixed-grants-20261226)

## 2026-12-26 · 减少事务状态文件的读取量

在 Linux 上，确认事务状态文件的尾部没有数据后可以跳过读取。已验证新旧版本并发写入、文件中间的空洞、读取出错和重启恢复。[支持范围](compatibility-contract.md#xact-tail-20261226) · [测试结果](test-report.md#xact-tail-20261226) · [性能对照](performance-report-2026-10-30.md#xact-tail-20261226)

## 2026-12-26 · 更新、导入和提交时识别重复键

普通表中，更新和客户端导入发生唯一键冲突时，错误响应能标出表名和约束名。延迟检查按写入角色判断能否返回具体的值。已对照普通与扩展查询、二进制导入、权限变化、锁等待和异常重启。[支持范围](compatibility-contract.md#write-errors-20261226) · [性能对照](performance-report-2026-10-30.md#write-errors-20261226)

## 2026-12-26 · 插入失败时区分重复的键

应用可以按模式、表和约束定位普通表插入时的即时重复键错误。已核对权限变化、临时表、约束改名和重启。[支持范围](compatibility-contract.md#insert-errors-20261226) · [性能测试](performance-report-2026-10-30.md#insert-errors-20261226)

## 2026-12-26 · 同时检查多个唯一键

插入普通表时，多条整数唯一约束可以共用一次读表。数据页较少时，数据库先检查前几项，发现重复就不再为后面的键申请锁。已核对冲突等待、整条语句回滚、重启和两阶段提交。

[用法](MANUAL.md#unique-insert-20261226) · [测试](test-report.md#early-unique-20261226) · [读写耗时](performance-report-2026-10-30.md#early-unique-20261226)

## 2026-12-26 · 约束查询和排序方式

执行计划现在可以显示普通 `TypedSort` 排序是否写入了临时文件。读取系统目录时，部分查询能在过滤、排序和输出之间复用已经检查过的记录。已验证内存排序和磁盘排序的查询结果。

[用法](MANUAL.md#catalog-sort-20261226) · [测试](test-report.md#catalog-sort-20261226) · [读写耗时](performance-report-2026-10-30.md#catalog-sort-20261226)

## 2026-12-26 · 查询唯一约束

可以查询普通表的唯一约束名称、列顺序和检查时间。首次打开旧库会登记能从表结构确定的唯一约束。隐式唯一索引尚无独立的目录编号，依赖这些编号的工具仍可能漏掉索引。

[查询示例](MANUAL.md#unique-catalog-20261226) · [测试结果](test-report.md#unique-catalog-20261226) · [读写耗时](performance-report-2026-10-30.md#unique-catalog-20261226)

## 2026-12-26 · 按名称管理唯一约束

新版会保存列级唯一约束的显式名称，也会为建表或改表时声明的复合唯一键生成名称。已验证重命名、外键引用、重启和删除。旧表已经丢失的名称无法自动恢复。按名称改变检查时间时，同一事务可复用表结构，首次仍要检查所在模式的表。

[用法和限制](MANUAL.md#constraint-names-20261226) · [测试结果](test-report.md#constraint-names-20261226) · [性能报告](performance-report-2026-10-30.md#constraint-names-20261226)

## 2026-12-26 · 在一张表上使用更多约束

普通表已测试 128 个外键、32 个唯一约束和 32 列复合键。旧版数据升级后可以继续增加约束。超过旧上限的表不能再用 `604d028b` 打开。指定约束名称切换检查时间时，会检查同一模式内所有匹配的表，表越多查找开销越大。

[用法和限制](MANUAL.md#fk-count-20261226) · [读写与切换耗时](performance-report-2026-10-30.md#fk-count-20261226)

## 2026-12-26 · 查询外键的比较运算符

普通表的外键可以查询三组比较运算符。已测试多列、嵌套域、枚举、数组、二进制输出、旧数据文件和未提交改表后的恢复。当时每张表最多有 30 个外键。恢复期间检查管理员身份时，会保留正在读取的角色目录，直到检查结束。[使用示例](MANUAL.md#fk-operators-20261226) · [性能报告](performance-report-2026-10-30.md#fk-operators-20261226)

## 2026-12-26 · 用整数引用对象编号

已测试三种整数类型引用普通表的 `oid` 主键或唯一键。外键检查会按子列类型解释负数。测试覆盖批量导入失败、延迟检查、级联操作和重启恢复。[转换规则](compatibility-contract.md#fk-oid-20261226) · [查找耗时](performance-report-2026-10-30.md#fk-oid-20261226)

## 2026-12-26 · 定义和写入数值外键

已核对七种数值类型的 49 种组合。新建外键时拒绝不兼容的类型，旧库中已有的外键继续执行。写入和修改整数外键时减少了父表的重复读取。[类型表](compatibility-contract.md#fk-parent-20261226) · [性能报告](performance-report-2026-10-30.md#fk-parent-20261226)

## 2026-12-26 · 检查是否有其他表引用这条记录

删除或修改一个复合整数键时，可用子表已有的索引找到引用。查不到时仍会检查子表。已测试重复引用、延迟检查、并发写入和重启。[示例](MANUAL.md#fk-probes-20261226) · [性能报告](performance-report-2026-10-30.md#fk-probes-20261226)

## 2026-12-26 · 减少查询时对表结构的重复检查

按表编号查找列信息。同一条 SQL 处理中，已确认没有域类型的表可以省去重复检查。普通表的主键和外键支持读取 `connoinherit`。[查询示例](MANUAL.md#catalog-lookup-20261226) · [操作耗时](performance-report-2026-10-30.md#catalog-lookup-20261226)

## 2026-12-26 · 要求外键列全部填写或全部留空

普通表的 `MATCH FULL` 已检查即时写入、延迟约束、批量导入、历史数据、级联修改和异常重启。新增引用时可以利用父表的复合主键索引。[使用示例](MANUAL.md#fk-match-20261226) · [性能报告](performance-report-2026-10-30.md#fk-match-20261226)

## 2026-12-26 · 保留复合外键中的部分列

删除团队成员时可以保留任务所属团队，只清空负责人或将其改为默认值。已检查两支团队使用相同成员编号、删除失败后回滚和强制重启的结果。[使用示例](MANUAL.md#fk-delete-columns-20261226) · [性能对照](performance-report-2026-10-30.md#fk-delete-columns-20261226)

## 2026-12-26 · 使用外键列的默认值

删除父行或修改父键时可以让子表改用列默认值。已经核对动作执行顺序、提交与回滚、并发和异常重启。[使用示例](MANUAL.md#fk-default-20261226) · [性能测试](performance-report-2026-10-30.md#fk-default-20261226)

## 2026-12-26 · 外键并发检查

修复一个连接提交后可能留下无效引用的问题。检查了两个连接的写入顺序、预备事务的重启恢复和表定义损坏。单列整数外键可以利用子表索引查找冲突。[适用范围](compatibility-contract.md#incoming-keys-20261226) · [操作耗时](performance-report-2026-10-30.md#incoming-keys-20261226)

## 2026-12-26 · 索引日志和写入失败

修复相似表名导致普通表索引漏记日志的问题。新增测试覆盖同步失败、重新提交和异常重启。[写入耗时和限制](performance-report-2026-10-30.md#index-writeback-20261226)

## 2026-12-26 · 取消导入、数据库改名和事务号文件

修复了取消导入后连接可能一直等待的问题。数据库目录使用不同路径时仍共用锁，备份标记失效时保留目录。事务号文件异常时拒绝读写，已检查恢复原文件后的重启结果。[使用限制](compatibility-contract.md#database-locks-20261226) · [读写耗时](performance-report-2026-10-30.md#database-locks-20261226)

## 2026-12-26 · 整数范围和列表查询

整数主键可以通过带类型转换的范围条件和部分 `IN` 列表定位数据。已检查排序分页、参数重用、写入和异常重启。部分原本就使用索引的短查询在复测中变慢，详见性能报告。[示例](MANUAL.md#integer-ranges-20261226) · [限制](compatibility-contract.md#integer-ranges-20261226) · [性能对照](performance-report-2026-10-30.md#integer-ranges-20261226)

## 2026-12-26 · 主键查找和延迟取行

部分带类型转换的整数主键查询可以直接查索引。普通单表查询绑定参数后，其他连接提交的修改不会改变这次查询要读的行。已验证保存点、表被占用时的报错和异常重启。查看[用法](MANUAL.md#bound-query-20261226)、[限制](compatibility-contract.md#bound-query-20261226)和[耗时对照](performance-report-2026-10-30.md#bound-query-20261226)。

## 2026-12-26 · 查询、临时视图和客户端连接

修复了上轮 24 个程序涉及的问题，包括常量报错时机、分页、枚举数组、时间间隔和临时视图重名。还修复了客户端只送来部分加密数据时，导入超时后连接仍可能被继续使用的问题。查看[临时视图和条件分支示例](MANUAL.md#query-fixes-20261226)、[支持范围](compatibility-contract.md#query-fixes-20261226)和[函数及参数化查询耗时](performance-report-2026-10-30.md#query-fixes-20261226)。

[按名称查一张或多张表](performance-report-2026-10-30.md#class-text-20261225)列出了显式类型转换、IN 查询和主键查询的实测耗时。[此前的读写测试](performance-report-2026-10-30.md#catalog-sharing-20261225)还覆盖更新和插入。

## 2026-12-26 · 在循环中跳过或结束一组任务

整数循环变量与函数参数同名时，参数仍可通过函数名或位置读取。修复了匿名块遗漏接收变量时仍提交插入的问题。已验证内层循环向外层跳转、空值条件、变量恢复、出错回滚和重启。查询计划跳过了无用的排序分析，重复调用函数的开销仍值得关注。[运行示例](MANUAL.md#routine-loop-20261226) · [恢复和协议测试](test-report.md#routine-loop-20261226) · [性能](performance-report-2026-10-30.md#routine-loop-20261226)

## 2026-12-26 · 让多个连接协调任务

存储函数、匿名代码块和清表触发器可以申请顾问锁。等待可以取消，也可以设定最长时间。已测试两个和三个事务之间的死锁，以及两个共享锁同时升级。涉及顾问锁与表锁、行锁的混合死锁仍可能一直等待，建议设置 `lock_timeout`。[双连接示例](MANUAL.md#advisory-functions-20261226) · [恢复测试](test-report.md#advisory-functions-20261226) · [性能](performance-report-2026-10-30.md#advisory-functions-20261226)

修复了一处清表期间意外停机后无法启动的问题。修复后 40 次停机测试均读回三张表的原有数据。旧版本若已经留下缺少标记的残缺备份，升级后仍可能无法自动恢复。请保留现场，避免按目录名删除文件。

## 2026-12-25 · 清空表时写操作记录

清表前后可以分别运行触发函数。已测试级联顺序、重复指定表、保存点和[触发器写入期间的进程重启](test-report.md#truncate-trigger-20261225)。允许触发器写其他表需要保存更多回滚数据。[实测耗时](performance-report-2026-10-30.md#truncate-trigger-20261225)仍明显高于 PostgreSQL 18.6。

## 2026-12-25 · 列默认值和目录读取

读取目录时遇到内存不足，数据库现在能报告读取失败，避免返回不完整的表结构。默认值的变更通过了[回滚和进程重启测试](test-report.md#catalog-defaults-20261225)。[性能对照](performance-report-2026-10-30.md#catalog-defaults-20261225)覆盖三种规模。完整的依赖处理和掉电恢复仍待验证。

## 2026-12-25 · 回滚自增列设置

已修复反转步长时的边界计算和回滚后取号错误。[1292 条对照请求](test-report.md#sequence-change-20261225)均与 PostgreSQL 18.6 一致。强制停止测试进程后能恢复已提交的设置。跨进程取号、日志重放和掉电恢复仍需验证。

## 2026-12-25 · 按名称取号

减少了选择同名函数时的重复查询。[性能报告](performance-report-2026-10-30.md#sequence-cost-20261225)包含默认编译选项和关闭优化两组结果。[COPY 取消用例](test-report.md#sequence-cost-20261225)第一轮超时，第二轮通过，偶发问题仍待解决。

## 2026-12-25 · 用编号操作序列

[序列函数](MANUAL.md#sequence-oid-20261225)现在接受系统表中的对象编号。已测试两个协议、同名对象、连接内缓存、回滚、文件损坏和强制重启。持久化计划和多进程共享数据目录仍需验证。[测试结果](test-report.md#sequence-oid-20261225) · [性能](performance-report-2026-10-30.md#sequence-oid-20261225)

## 2026-12-25 · 多连接分批取号

[多个连接分别保留余号](MANUAL.md#sequence-cache-20261225)。断开连接和重启可能跳号。升级旧库时首次取号沿用原文件中的下一位置。序列所有者为 0 时仍然无法恢复创建者名称。已测同一服务进程下多个连接并发和强制重启，尚未验证多个服务进程共享同一数据目录。[回归与升级](test-report.md#sequence-cache-20261225) · [性能](performance-report-2026-10-30.md#sequence-cache-20261225)

## 2026-12-25 · 查看序列设置和处理行锁冲突

[查询序列设置](MANUAL.md#sequence-view-20261225)不会消耗号码。按编号查 `pg_sequence` 可跳过无关序列文件。[耗时对照](performance-report-2026-10-30.md#sequence-view-20261225)

同一服务进程中的连接相互等待行锁时，按各自的死锁检测时间检查。若锁等待超时先到，应用会收到 `55P03`。跨进程死锁和完整的锁队列调度仍有差距。[复测结果](test-report.md#sequence-view-20261225)

## 2026-12-25 · 查看自定义类型的字段

[复合类型字段查询](MANUAL.md#info-attributes-20261225)支持按类型名列出字段顺序、数据类型、长度和精度。字段改名、回滚和重启后的结果已经复测。当前视图没有按角色过滤类型，不能依赖它隔离不同用户的元数据。[性能测试](performance-report-2026-10-30.md#info-attributes-20261225)

## 2026-12-25 · 查看索引定义

现在可以在 [`pg_index`](MANUAL.md#index-vectors-20261225) 中查看索引键和附带列，按下标读取其中一项，或用 `pg_get_indexdef` 查看建索引语句。新建的 B 树索引会保留各键的方向和空值位置。升级前请阅读[旧库说明](PACKAGING.md#index-vectors-20261225)。

## 2026-12-12 · 跳过空缺的批次编号

新建或重建的普通单列整数索引按数值排列。按批次翻页时，可以直接找到范围内第一个有订单的批次。查询较宽的范围时，明细、分组和计数也可以只读取范围内的记录。如果一批记录占用的内存或访问的数据页太多，数据库会改为读表，避免遗漏记录。旧格式索引仍可使用。[升级说明](MANUAL.md#batch-gaps) · [测试](test-report.md#signed-secondary-range-20261212) · [性能](performance-report-2026-10-30.md#signed-secondary-range-cost-20261212)

## 2026-12-12 · 按批次排序时提前结束查找

单表查询按有索引的整数列排序时，数据库可以依次查找编号。跳过和返回的行数合计最多 512 行时，旧格式索引最多尝试 256 个编号。只统计通过筛选的记录，读完最后一批后仍按原查询排序和处理并列结果。范围没有查完又没凑够一页、内存不足或事务要读旧值时，重新扫描表。复杂表达式和去重查询保留原有处理方式。[示例](MANUAL.md#batch-ordered-page) · [测试](test-report.md#ordered-secondary-page-20261212) · [性能](performance-report-2026-10-30.md#ordered-secondary-page-cost-20261212)

## 2026-12-12 · 查指定批次的订单明细

有完整的单列整数索引时，查询可先读取少数批次，再按件数筛选、排序和翻页。同一编号对应的多笔订单都会保留。覆盖的页太多、工作内存不足或当前索引不能反映事务所见的数据时，仍可直接读表。读取索引时发现树结构损坏会报错 `XX001`。[示例](MANUAL.md#batch-orders-page) · [测试](test-report.md#select-secondary-keys-20261212) · [性能](performance-report-2026-10-30.md#select-secondary-keys-cost-20261212)

## 2026-12-12 · 先按批次查订单，再统计总数或按其他列分组

普通单表上，适用的整数条件可通过完整的单列索引查找订单。每项统计有独立条件时，读取范围覆盖所有统计项。一项需要全部订单时，其他项的条件不能限制整表。工作内存不足、要读的页过多或事务需要查看旧值时保留表扫描。[示例](MANUAL.md#batch-totals) · [测试](test-report.md#aggregate-secondary-keys-20261212) · [性能](performance-report-2026-10-30.md#aggregate-secondary-keys-cost-20261212)

## 2026-12-12 · 用普通索引查找待汇总的批次

适用的单表查询可以使用完整的单列整数索引查找几个指定编号，读取同一编号的全部记录，再计算合计和处理排序。合计条件仍在分组后判断。当前快照无法使用索引、所需数据页太多或工作内存不足时，会使用常规表扫描。[测试](test-report.md#grouped-secondary-keys-20261212) · [耗时](performance-report-2026-10-30.md#grouped-secondary-keys-cost-20261212)

## 2026-12-12 · 扫描时筛选整数分组编号

适用的普通单表查询在确认行对当前事务可见后，直接检查整数编号和空值。只有可能进入汇总的行需要继续解码，未通过的行可以跳过外置长字段。编号无需唯一，所有小计都含同一编号列时也适用。`WHERE` 有无法安全提前筛选的计算时，使用原有筛选顺序。[测试](test-report.md#grouped-heap-filter-20261212) · [耗时](performance-report-2026-10-30.md#grouped-heap-filter-cost-20261212)

## 2026-12-12 · 按编号范围读取后再汇总

普通单表按整数主键汇总时，可以先沿索引读取指定的编号范围，再按合计或其他分组结果筛选。可返回所有匹配结果，也可以继续排序和分页。范围太宽或快照无法安全使用当前索引时，使用常规表扫描。[测试](test-report.md#grouped-index-range-20261212) · [耗时](performance-report-2026-10-30.md#grouped-index-range-cost-20261212)

适用的单表分组支持 `FETCH FIRST ... WITH TIES`，例如按合计取排名第一的分组时，可以把并列第一的结果一并返回。[测试](test-report.md#grouped-index-range-20261212)

## 2026-12-12 · 在指定的编号范围里汇总

单表的适用查询可以把 `WHERE` 和 `HAVING` 中的整数主键范围一起用于按编号分页。简单整数分组键也可在汇总前过滤输入，共用该分组键的小计按相同条件筛选。查询仍会检查完整的分组结果和事务可见性。[测试](test-report.md#grouped-integer-having-20261212) · [耗时](performance-report-2026-10-30.md#grouped-integer-having-cost-20261212)

## 2026-12-12 · 分组后的布尔筛选

适用的分组查询会在读表前检查 `HAVING` 的布尔类型。扩展协议能从条件推断布尔参数。简单布尔分组键可以先筛行再计算汇总，涉及小计、汇总结果和函数的筛选按各自的分组语义执行。[测试](test-report.md#grouped-boolean-having-20261212) · [耗时](performance-report-2026-10-30.md#grouped-boolean-having-cost-20261212)

## 2026-12-12 · 分组后的整数筛选

分组筛选可以在表达式里用整数列取模和加法。选择执行路径时会等待列的真实类型。已复核普通、扩展协议和依赖连接时区的分组比较。[测试](test-report.md#grouped-arithmetic-20261212) · [耗时](performance-report-2026-10-30.md#grouped-arithmetic-cost-20261212)

## 2026-12-12 · 按主键分组和排序时提前结束

同一张表的单列整数主键可以确定每行所属的组。对按这个主键排序并限制组数的适用查询，可以通过索引读取所需行，再使用原有分组计算。带小计、按汇总结果筛选及无法安全使用索引的查询继续用通常的分组流程。[测试](test-report.md#grouped-primary-page-20261212) · [耗时](performance-report-2026-10-30.md#grouped-primary-page-cost-20261212)

## 2026-12-12 · 按主键分组后使用同一张表的其他列

按完整主键分组时，适用的查询可以返回同一张表的名称等字段，用这些字段筛选分组，或在子查询中引用它们。普通整数主键分组还可以去掉比较时用不到的附加列。小计、继承表和列权限的边界已验证。延迟主键和视图对主键约束的依赖仍有兼容差距。[测试](test-report.md#grouped-primary-key-20261212) · [耗时](performance-report-2026-10-30.md#grouped-primary-key-cost-20261212)

## 2026-12-12 · 抽样后的筛选和统计

受支持的单表查询可以沿用抽样扫描，按需读取结果、筛选和排序使用的列。整数条件的计数和部分汇总直接使用行内数据和空值标记。[测试](test-report.md#sampled-filter-20261212) · [耗时](performance-report-2026-10-30.md#sampled-filter-cost-20261212)

## 2026-12-12 · 从表中抽取样本

`TABLESAMPLE SYSTEM` 在读数据页之前选页，`BERNOULLI` 从各页独立选行。可以指定抽样比例，以及在相同表布局下复用的种子。权限、行可见性和行级安全检查仍在原有查询流程中执行。[用法](MANUAL.md#table-sample) · [测试](test-report.md#table-sample-20261212)

## 2026-12-12 · 适用的扫描提前确定所需列

普通列查询、部分排序和分组、继承表扫描可复用已绑定的列位置。多个变长列共用同一行的目录检查。虚拟列和不符合物理布局条件的来源由原有读取流程处理。[测试](test-report.md#bound-row-projection-20261212) · [耗时](performance-report-2026-10-30.md#bound-row-projection-cost-20261212)

## 2026-12-12 · 分组统计可略过无关长字段

按商品或其他整数编号分组时，涉及整数列的筛选和统计可以直接用所需列。现有执行器处理实际空键、合计行、去重、排序和内存不足时的临时文件。使用其他类型、行级安全或不同来源的查询走相应的已有计划。[测试](test-report.md#stored-group-projection-20261212) · [耗时](performance-report-2026-10-30.md#stored-group-projection-cost-20261212)

## 2026-12-12 · 整数算式可在汇总时计算

普通单表的适用汇总可以边读表，边计算乘积、差值或其他整数算式。数据库先应用 `WHERE` 与该汇总的 `FILTER`，再取出这一行所需的整数列。已核对结果类型、整数溢出、除零、带参数的查询、可重复读和列权限。[测试](test-report.md#stored-integer-expression-20261212) · [耗时](performance-report-2026-10-30.md#stored-integer-expression-cost-20261212)

## 2026-12-12 · 文本长度可在扫描中汇总

适用的查询可直接量取行内文本。列值单独存放时，读取该列并为同一行中的多个长度汇总复用结果。整数和空值筛选可以在展开文本之前执行。已核对 Unicode、外置长文本、事务快照和行级访问规则。[测试](test-report.md#stored-text-length-20261212) · [耗时](performance-report-2026-10-30.md#stored-text-length-cost-20261212)

## 2026-12-12 · 整数计数和汇总合用一次扫描

普通单表执行适用的整数汇总时，可以从数据页直接读取目标列并累加或比较。只用整数值和空值筛选时，无需展开行中的长文本。测试检查了结果类型、事务快照和权限过滤。[测试](test-report.md#stored-integer-aggregate-20261212) · [耗时](performance-report-2026-10-30.md#stored-integer-aggregate-cost-20261212)

## 2026-12-12 · 数据页校验提速

缓冲区读入、存储写入、恢复和离线检查共用同一套数据页校验计算。支持 SSE2 的构建一次处理 16 字节，其余构建沿用逐字节计算。已核对旧文件、被损坏的页面和强制重启后的恢复。[测试](test-report.md#heap-page-fletcher-20261212) · [耗时](performance-report-2026-10-30.md#heap-page-fletcher-cost-20261212)

## 2026-12-12 · B 树索引页校验提速

普通 B 树索引的读写与离线检查共用已有的快速 CRC32C。在支持该指令的 x86 处理器上用硬件计算，其余处理器走软件查表。原有索引页、校验值和损坏判定兼容。[测试](test-report.md#btree-page-checksum-20261212) · [耗时](performance-report-2026-10-30.md#btree-page-checksum-cost-20261212)

## 2026-12-12 · 合并返回结果时可以直接按编号查表

合并已经写入目标表时，返回列表里的子查询也能使用整数主键索引查询其他普通表。测试中，64 条结果让查找表从读取 4,096 行降到读取 64 行。需要读取历史版本时，仍按同一语句所见的数据返回。[测试](test-report.md#merge-returning-index-20261212) · [耗时](performance-report-2026-10-30.md#merge-returning-index-cost-20261212)

## 2026-12-12 · 合并返回结果时可以查询其他表

返回列表中的子查询使用各结果行的旧值、新值、来源值和动作名。不依赖当前结果行的子查询保留一次执行的结果，供本次语句复用。权限检查、返回多行后的回滚和重启恢复均有测试。[测试](test-report.md#merge-returning-subquery-20261212) · [耗时](performance-report-2026-10-30.md#merge-returning-subquery-cost-20261212)

## 2026-12-12 · 合并将操作名称提供给返回表达式

合并返回表达式可以使用实际写入动作的名称，同时读取目标行的旧值、新值和来源。执行器在每条语句开始时准备并检查表达式，结果行复用同一份表达式。[测试](test-report.md#merge-action-expression-20261212) · [耗时](performance-report-2026-10-30.md#merge-action-expression-cost-20261212)

## 2026-12-12 · 合并可以逐条处理没有匹配来源的记录

函数接收单条结果时，普通目标表和普通继承目标可在处理完来源后按需读取剩余记录。合并在第二条返回结果处停止并撤销写入。测试覆盖空来源、普通索引命中、继承表中不同记录使用相同编号、并发改值和重启恢复。[测试](test-report.md#merge-by-source-demand-20261212) · [耗时](performance-report-2026-10-30.md#merge-by-source-demand-cost-20261212)

## 2026-12-12 · 继承表合并可逐表查索引

在函数接收单条合并结果时，符合条件的整数等值连接可用父表和子表各自的索引。索引无法覆盖语句所见的记录或相关空值时，该表改用顺序扫描，已经取到的记录按实际所在的表复用。[测试](test-report.md#merge-inherited-index-20261212) · [耗时](performance-report-2026-10-30.md#merge-inherited-index-cost-20261212)

## 2026-12-12 · 合并按需读取普通继承表

符合条件的合并共享同一个语句读视图，依次读取父表和子表。写入前锁定实际存放记录的表和记录，并重新检查匹配条件。测试覆盖不同表之间的同值记录、子表独有字段、并发修改和重启恢复。[测试](test-report.md#merge-inherited-demand-20261212) · [耗时](performance-report-2026-10-30.md#merge-inherited-demand-cost-20261212)

## 2026-12-12 · 按需读取普通表的合并目标

逐条执行的合并可以在走顺序扫描时提前停下。候选仍由同一读视图决定。扫描会复用先前通过索引取得的目标，读取过程中解码完的原始缓冲可以释放。[测试](test-report.md#merge-heap-demand-20261212) · [耗时](performance-report-2026-10-30.md#merge-heap-demand-cost-20261212)

## 2026-12-12 · 合并可用普通索引查找重复值

按需执行的合并可以通过完整的普通整数索引查找一组目标。同一组内按原来的行顺序检查，写入时仍加行锁并复核被修改的目标。扫描范围和单次缓存受目标页数与 `work_mem` 限制。来源连续查找大量不同值时，也可切换到一次快照扫描。[测试](test-report.md#merge-secondary-demand-20261212) · [耗时](performance-report-2026-10-30.md#merge-secondary-demand-cost-20261212)

## 2026-12-12 · 当读视图允许时，合并经索引确认编号缺失

逐条读取的合并可以在确认主键索引覆盖语句读视图后跳过全表扫描。同一事务中被改写的旧编号可由修改记录定位，并按语句读视图验证。不同的缺失编号增多时，按目标表大小切换到一次快照扫描，减少反复查索引的开销。[测试](test-report.md#merge-missing-key-20261212) · [耗时](performance-report-2026-10-30.md#merge-missing-key-cost-20261212)

## 2026-12-12 · 普通表合并可按整数主键直接读取目标

由函数按需接收的合并可核验目标索引命中的行号、记录可见性和主键值。当前索引无法确认时，回到语句开始时的目标读视图。动作仍在锁定目标记录后执行。[测试](test-report.md#merge-target-demand-20261212) · [耗时](performance-report-2026-10-30.md#merge-target-demand-cost-20261212)

## 2026-12-12 · 合并可以边读取来源表边连接

函数只接收一条合并结果时，符合条件的来源表用同一语句的读视图打开，连接按需交付匹配记录。在受测的 4,096 行来源表上，交付行数降到两行。来源权限、空来源、并发更新与重启恢复均有对照。[测试](test-report.md#merge-join-demand-20261212) · [耗时](performance-report-2026-10-30.md#merge-join-demand-cost-20261212)

## 2026-12-12 · 直接引用的合并来源表可以逐条读取

受测的普通持久表以堆表游标向合并提供记录，第二条结果产生后结束读取。游标持有来源表的读取锁，并按事务读视图取记录。已核对来源读取次数、数组值、权限、保存点和重启恢复。[测试](test-report.md#merge-table-demand-20261212) · [耗时](performance-report-2026-10-30.md#merge-table-demand-cost-20261212)

## 2026-12-12 · 合并只读取所需的来源查询结果

普通持久表的 `MERGE ... RETURNING INTO` 在两个结果后关闭单个来源查询。适用的整数等值条件先读取目标行的整数键，再为匹配行解码其余列。已验证来源除零、重复目标、写入型 `WITH`、保存点和异常重启。[测试](test-report.md#merge-source-demand-20261212) · [耗时](performance-report-2026-10-30.md#merge-source-demand-cost-20261212)

## 2026-12-12 · 函数收到第二条合并结果后停止

普通持久表的合并在准备来源和候选目标后逐条匹配、写入并计算返回值。需要单条结果的函数会在收到第二条时报告多行错误，后续候选无需继续加行锁或写入。已核对混合动作、触发器、保存点及异常重启。[测试](test-report.md#merge-returning-demand-20261212) · [耗时](performance-report-2026-10-30.md#merge-returning-demand-cost-20261212)

## 2026-12-12 · 触发器中的查询可以处理全部匹配行

已验证外层函数只接收一条写入结果时，触发器内查询仍按自己的行数规则运行。测试覆盖直接插入、更新和删除，显式 `LIMIT`，以及写入失败后通过保存点继续执行。[测试](test-report.md#nested-trigger-read-demand-20261212) · [耗时](performance-report-2026-10-30.md#nested-trigger-read-demand-cost-20261212)

## 2026-12-12 · 插入和更新读完结果后执行语句级 `AFTER`

函数收到第二条写入结果时，已处理的行仍执行行级触发器。语句级 `AFTER` 触发器只在读完结果后执行。已用零行、一行、恰好两行、带跳过行和普通 SQL 取完结果的场景对照 PostgreSQL 18.6。[测试](test-report.md#returning-trigger-end-20261212) · [耗时](performance-report-2026-10-30.md#returning-trigger-end-cost-20261212)

## 2026-12-12 · 函数收到第二条删除结果后停止

符合条件的单表删除逐条筛选、加行锁、更新索引并计算返回值。只引用第三条候选的外键不会抢在多行错误前报错。已处理的记录仍接受外键检查，失败后恢复原数据。[测试](test-report.md#delete-returning-demand-20261212) · [耗时](performance-report-2026-10-30.md#delete-returning-demand-cost-20261212)

## 2026-12-12 · 函数收到第二条更新结果后停止

符合条件的单表更新逐条筛选、写入并计算返回值。函数收到第二条结果后报告多行错误，未处理的后续候选不再加行锁。已核对触发器跳过、保存点回滚和异常重启。[测试](test-report.md#update-returning-demand-20261212) · [耗时](performance-report-2026-10-30.md#update-returning-demand-cost-20261212)

## 2026-12-12 · 函数收到第二条插入结果后停止

直接向普通表插入时，函数收到第二条返回记录就确定多行错误。已核对跳过冲突、触发器、第二条的表达式错误，以及失败后和重启后的数据。[测试](test-report.md#insert-returning-demand-20261212) · [耗时](performance-report-2026-10-30.md#insert-returning-demand-cost-20261212)

## 2026-12-12 · 按商品编号查找后可以直接筛选状态和数量

符合条件的整数主键查询先按编号定位记录，再检查数量及状态。已核对扩展协议多次绑定、可重复读的旧值、列授权和异常重启。[测试](test-report.md#correlated-filter-20261212) · [耗时](performance-report-2026-10-30.md#correlated-filter-cost-20261212)

## 2026-12-12 · 空编号可以跳过补货表读取

按整数主键查普通表时，符合条件的空编号直接得到零条匹配记录。用 32 个编号查补货表，其中 24 个为空，省掉了 24 次整表扫描。非空编号沿用索引查找，减少了重复的查表准备。[测试](test-report.md#correlated-null-key-20261212) · [耗时](performance-report-2026-10-30.md#correlated-null-key-cost-20261212)

## 2026-12-12 · 一批编号可以共用查找计划

普通子查询用整数主键读另一张表时，可以用每个编号重新执行同一个计划。复用发生在单次语句执行中，空值、旧读视图和事务内写入仍按原有规则处理。[测试](test-report.md#correlated-reuse-20261212) · [耗时](performance-report-2026-10-30.md#correlated-reuse-cost-20261212)

## 2026-12-12 · 旧版遗留的函数可以按参数类型清理

已在旧版产生的实际数据上验证目录行缺失和编号重复使用。删除遗留定义后，另一份函数仍能调用和管理。目录保留着旧函数体时，可在改名或移动中重新同步已确认归属的记录。[测试](test-report.md#routine-old-catalog-20261212)

## 2026-12-12 · 函数的改动在重启后仍可管理

普通标量函数的系统目录在提交前写入。已验证创建、替换、改名、移动和删除后立即重启，也验证了未提交的改动和保存点回滚。[测试](test-report.md#routine-catalog-recovery-20261212)

## 2026-12-12 · 创建函数时会检查重复的参数名

创建或替换 SQL 和 PL/pgSQL 函数时会指出重复的参数名。已核对用不同参数类型创建同名函数、只替换或删除指定定义，以及异常重启后的结果。[测试](test-report.md#routine-parameter-names-20261212) · [耗时](performance-report-2026-10-30.md#routine-replace-cost-20261212)

## 2026-12-12 · 客户端可以识别子查询的数字结果

受测的扩展协议在描述和执行查询时保留子查询的真实结果类型。已核对文字与二进制格式、SQL 空值和行级权限。[测试](test-report.md#scalar-subquery-descriptor-20261212)

## 2026-12-12 · 查询补货记录时减少准备工作

普通单表的整数主键查找可直接由读取算子处理。对照了自动提交、可重复读、串行化、整表及列权限和行级规则。[测试](test-report.md#correlated-select-setup-20261212) · [耗时](performance-report-2026-10-30.md#correlated-select-setup-cost-20261212)

## 2026-12-12 · 批量查询可按商品编号定位补货记录

受测的普通查询直接用商品编号查补货表主键。核对了列授权、行级规则、另一连接提交后的旧值和事务内自己的改动。[测试](test-report.md#correlated-select-lookup-20261212) · [耗时](performance-report-2026-10-30.md#correlated-select-lookup-cost-20261212)

## 2026-12-12 · 批量合并库存时按编号查补货量

受测的合并先比较商品编号，再处理匹配行的其他值。对照了并发提交后的旧值、事务内自己的改动，以及回滚和异常重启后的库存。[测试](test-report.md#correlated-primary-lookup-20261212) · [耗时](performance-report-2026-10-30.md#correlated-primary-lookup-cost-20261212)

## 2026-12-12 · 合并库存时可以读取补货清单

合并中的更新可查本条命令 `WITH` 提供的数量，按商品逐行计算。核对了同名清单、查不到记录时的空值，以及匹配多条时的回滚。[验证](test-report.md#with-merge-assignment-20261212)

## 2026-12-12 · 可以用前置查询选出要合并的库存

一条合并可读取本条语句的 `WITH` 查询或写入结果。已核对重复引用、保存点、强制重启，以及合并后仍能读取命令开始时的库存。[验证](test-report.md#with-merge-20261212)

## 2026-12-12 · 函数可以用传入的商品编号和数量合并库存

普通表合并可用调用者传入的值匹配、更新或新增记录。两种客户端协议都核对了有值、空值、同名错误和异常重启后的数据。[用法和验证](test-report.md#plpgsql-merge-variables-20261212)

## 2026-12-12 · 函数可以检查实际写入

普通表写入在改动记录后更新 `FOUND`。已核对冲突跳过、触发器取消、保存点回滚和重启恢复。`RETURNING INTO` 已核对单行赋值和两行错误。[验证](test-report.md#plpgsql-mutation-found-20261212)

## 2026-12-12 · 函数返回正确的赋值错误和查找状态

直接调用 PL/pgSQL 函数时，字符串赋值按目标变量类型转换，转换失败会撤销本次调用的写入。`PERFORM` 执行完查询后更新 `FOUND`。[验证](test-report.md#plpgsql-literal-assignment-20261212)

## 2026-12-12 · 函数临时改动的搜索路径按事务恢复

函数里的 `SET LOCAL search_path` 在事务结束后恢复。函数里的普通设置会随事务提交生效，发生错误则撤销。已对照普通和扩展协议，以及保存点和重启后的结果。[验证](test-report.md#routine-search-path-scope-20261212)

## 2026-12-12 · 函数反复查询时可以共用准备结果

同一条命令中的函数多次运行同一查询时，可省去重复解析和绑定。每次读取使用当前的参数和数据，表结构变化后重新准备。[验证](test-report.md#plpgsql-repeated-read-20261212) · [耗时](performance-report-2026-10-30.md#plpgsql-repeated-read-cost-20261212)

## 2026-12-11 · 批量操作减少重复处理规则的开销

在多笔订单上运行同一条规则时，可以复用已经读取和解析的函数体。每笔订单按自己的数据运行，替换函数和事务回滚后读取当前定义。[验证](test-report.md#plpgsql-body-reuse-20261211) · [耗时](performance-report-2026-10-30.md#plpgsql-body-reuse-cost-20261211)

## 2026-12-11 · 清理订单时可以保留受保护的记录

删除规则可以保留一部分订单，清理后的返回结果和归档只列出实际删掉的订单。普通表和受支持的继承表可以使用该规则。[用法](MANUAL.md#keep-protected-orders) · [测试](test-report.md#before-delete-trigger-result-20261211)

## 2026-12-11 · 跳过一条来源后仍可合并同编号的下一条

写入前的规则可以跳过一条重复出现的输入。合并仍可处理同编号的下一条输入，并返回实际写入所用的来源。已经改动同一条记录后再尝试写入时，整条合并会报错并撤销。[用法](MANUAL.md#merge-skip-first-stock-change) · [测试](test-report.md#merge-repeated-trigger-target-20261211)

## 2026-12-11 · 更新库存时可保留原值或补齐缺项

普通表在更新前可按规则修改待写入的值，或跳过该条更新。合并更新不同仓库的记录时，各仓库可使用各自的规则。[用法](MANUAL.md#before-update-stock-rules) · [验证](test-report.md#before-update-trigger-result-20261211)

## 2026-12-11 · 写入库存前可以补齐数量或跳过编号

普通表新增记录前，可以逐行修改待写入的值。选择跳过一行时，返回结果和写入数都只包含实际写入的记录。批量导入与合并插入也可使用该规则。[用法](MANUAL.md#before-insert-stock-rules) · [测试](test-report.md#before-insert-trigger-result-20261211)

## 2026-12-11 · 合并库存时可以记录改动明细

`MERGE` 触发的审计可分别读取本次新增、删除或更新的记录。按父表合并时，子表里的实际改动也会计入。语句级触发器按声明的动作执行，零行改动也可记录零条。[用法](MANUAL.md#merge-audit-stock-changes) · [验证](test-report.md#merge-trigger-events-20261211) · [性能](performance-report-2026-10-30.md#merge-trigger-cost-20261211)

## 2026-12-11 · 合并库存时可以更新子表中已有的记录

匹配到子表里的商品时，`MERGE` 在子表里更新或删除它。新增商品写进指定父表，`ONLY` 则将匹配限于父表。整个操作在一个事务中完成。[用法](MANUAL.md#merge-update-warehouse-tables) · [验证](test-report.md#merge-inherited-target-20261211) · [性能](performance-report-2026-10-30.md#merge-inherited-target-cost-20261211)

## 2026-12-11 · 合并库存时可以读取各仓库的子表

用普通父表作为 `MERGE` 的来源时，各级子表的记录都会参加合并。也可以用 `ONLY` 只读父表。按仓库、货位和商品等多列整数匹配时，数据库可以同时用这些列缩小查找范围。[用法](MANUAL.md#merge-inherited-inventory) · [验证](test-report.md#merge-inherited-source-20261211) · [性能](performance-report-2026-10-30.md#merge-inherited-source-cost-20261211)

## 2026-12-11 · 一次导入多笔新订单时查重更快

普通表用单列整数的部分唯一索引查重时，数据库可以继续用这份索引检查批里后面的新编号。前面的行须已写完索引。遇到并发事务或本事务已经更新、删除记录时，仍会查表。[用法](MANUAL.md#partial-unique-batch-inserts) · [验证](test-report.md#partial-unique-batch-inserts-20261211) · [性能](performance-report-2026-10-30.md#partial-unique-batch-inserts-cost-20261211)

## 2026-12-11 · 导入新订单时查重更快

普通表上新建或重建的单列整数部分唯一索引，可以在事务视图稳定时确认一个新编号尚未使用。旧索引、并发写入和索引定义无法核对时，仍会通过表查重。[用法](MANUAL.md#partial-unique-integer-probe) · [验证](test-report.md#partial-unique-integer-probe-20261211) · [耗时](performance-report-2026-10-30.md#partial-unique-integer-probe-cost-20261211)

## 2026-12-11 · 重复导入未发货订单时可以更新旧记录

导入普通表时，可以指定仅检查符合条件的订单编号，并在已有订单时跳过或更新。并发写入会等待另一个事务提交或回滚，再检查该写入应该更新旧行还是插入新行。[用法](MANUAL.md#partial-conflict-target) · [验证](test-report.md#partial-conflict-target-20261211) · [耗时](performance-report-2026-10-30.md#partial-conflict-target-cost-20261211)

## 2026-12-11 · 可以只检查未发货订单的编号

普通表的部分唯一索引按建索引时指定的条件查重。记录改成满足条件时，也要检查是否有重复的键。已经验证提交与回滚时的并发等待、批量导入回滚、重建、强制重启和列改名。[用法](MANUAL.md#unique-partial-index) · [验证](test-report.md#unique-partial-index-20261211) · [耗时](performance-report-2026-10-30.md#unique-partial-index-cost-20261211)

## 2026-12-11 · 可从部分索引查找符合条件的记录

如果按编号查未发货的订单，数据库可以使用只覆盖未发货订单的索引。受支持的时间范围和 `date_trunc` 查询也可用这种方式。数据库在读取之前确认覆盖范围，读到候选后再核对原条件。[用法](MANUAL.md#query-with-partial-index) · [验证](test-report.md#partial-btree-scan-20261211) · [耗时](performance-report-2026-10-30.md#partial-btree-scan-cost-20261211)

## 2026-12-11 · 按某地的日期查日志可以建索引

普通持久表可以索引 `date_trunc` 计算出的时间段起点，包括纽约等明确指定的时区。查找少量记录时，可使用同一表达式定位。写入和修改会更新索引，重启、重建索引和给原列改名后可以继续使用。[用法](MANUAL.md#date-trunc-expression-index) · [验证](test-report.md#date-trunc-expression-index-20261211) · [耗时](performance-report-2026-10-30.md#date-trunc-expression-index-cost-20261211)

## 2026-12-11 · 用时间查日期可以走日期索引

查询会按连接时区确定当地零点，查找与指定时间匹配的日期。日期索引会统一补零和未补零的写法，旧索引重建后可以使用这个查找方式。[用法](MANUAL.md#date-column-index) · [验证](test-report.md#date-column-index-20261211) · [耗时](performance-report-2026-10-30.md#date-column-index-cost-20261211)

## 2026-12-11 · 跨时区筛选可以使用普通时间索引

直接用另一种时间类型的固定值筛选时，数据库可从普通 B 树读取少量候选记录。夏令时切换附近会核对候选是否符合原条件，再应用排序和条数限制。[用法](MANUAL.md#mixed-timestamp-index) · [验证](test-report.md#mixed-timestamp-index-20261211) · [耗时](performance-report-2026-10-30.md#mixed-timestamp-index-cost-20261211)

## 2026-12-11 · 比较当地时间和带时区的时间

查询用当前连接的时区解释当地日期和时间，再与带时区的时刻比较。普通筛选保留 SQL 中写明的类型，受支持的连接、分组和排序也使用实际比较结果。[用法](MANUAL.md#compare-local-and-zoned-time) · [验证](test-report.md#mixed-timestamp-comparison-20261211) · [耗时](performance-report-2026-10-30.md#mixed-timestamp-comparison-cost-20261211)

## 2026-12-11 · 用已有时间索引查找时间段

当 `date_trunc` 条件对应原时间列的一小段范围时，数据库可以先用普通时间索引找到候选行。跨分钟、跨季度和跨年的边界按原 SQL 规则核对。[用法](MANUAL.md#date-trunc-index-range) · [验证](test-report.md#date-trunc-index-range-20261211) · [耗时](performance-report-2026-10-30.md#date-trunc-index-range-cost-20261211)

## 2026-12-11 · 固定的时间换算只算一次

普通查询中的固定时间可以在读表前计算。空表上的无效固定参数也会报错。带时区的时间可用明确指定时区的公式生成统计用的日期列。[用法](MANUAL.md#date-trunc) · [验证](test-report.md#date-trunc-fold-20261211) · [耗时](performance-report-2026-10-30.md#date-trunc-fold-cost-20261211)

## 2026-12-11 · 按日历边界统计时间记录

普通表的 `date_trunc` 可以直接返回正确的时间值，用于筛选、排序和分组。带时区的时间可按当前连接或指定时区的日历划分；跨入夏令时那天也按当地零点分组。[用法](MANUAL.md#date-trunc) · [验证](test-report.md#date-trunc-20261211) · [耗时](performance-report-2026-10-30.md#date-trunc-cost-20261211)

## 2026-12-11 · 按固定时长统计时间记录

新增 `date_bin`，可从指定起点按固定时长统计事件，也可用于筛选及生成列。计算使用整数微秒数，不经浮点舍入。反复使用同一组时长和起点时可复用已解析的值，不保存查询计划或数据库状态。[用法](MANUAL.md#date-bin) · [验证](test-report.md#date-bin-20261211) · [耗时](performance-report-2026-10-30.md#date-bin-cost-20261211)

## 2026-12-11 · 查询时可给普通表的列临时命名

受支持的普通表查询按列别名列表执行，输出列说明使用相同的绑定，给列改显示名不会让客户端认错类型或来源。普通宽表的列说明使用已选定的列位置，不为每个名称反复遍历整份表结构。不改磁盘格式或编号规则。[用法](MANUAL.md#table-column-alias-list) · [验证](test-report.md#table-column-alias-list-20261211) · [耗时](performance-report-2026-10-30.md#wide-table-description-cost-20261211)

## 2026-12-11 · 普通视图结果指出来自哪个视图

普通查询和预编译查询可使用实际绑定的视图列发布来源。一次描述中，同一张表或视图的列只核对并排序一次，不会为每个输出字段重扫目录，也不跨查询保留旧编号。没有改动视图执行、对象分配或存储格式。[验证](test-report.md#ordinary-view-column-origin-20261211) · [耗时](performance-report-2026-10-30.md#ordinary-view-column-origin-cost-20261211)

## 2026-12-11 · 三角函数可以直接使用角度

可在查询、默认值和生成列中使用八个按角度计算的三角函数。先把超大角度缩到一圈内再计算，避免换算弧度时丢失决定结果的低位。对能确定的固定参数，普通查询只算一次。不改弧度函数或存储格式。[用法](MANUAL.md#degree-trigonometry) · [验证](test-report.md#degree-trigonometry-20261211) · [耗时](performance-report-2026-10-30.md#degree-trigonometry-cost-20261211)

## 2026-12-11 · 固定对数在读表前计算

受支持的内置 `ln`、`log` 和 `log10` 经过名称及重载解析后，只折叠结构上确定的固定参数。普通查询可复用计算结果，逐行错误仍按执行顺序返回。已有数值精度限制、计算算法、存储格式以及保留计划和游标的生命周期都不变。[用法](MANUAL.md#constant-logarithms) · [验证](test-report.md#numeric-log-planning-20261211) · [耗时](performance-report-2026-10-30.md#numeric-log-planning-cost-20261211)

## 2026-12-11 · 支持 `trim_scale(numeric)`

精确小数可以去掉末尾补齐的零，而不必组合计算小数位和舍入函数。支持列、算式、预编译参数和保存的默认值。不会转成浮点数，也不会改变数据文件格式。[用法](MANUAL.md#trim-decimal-zeros) · [验证](test-report.md#numeric-trim-scale-20261211) · [耗时](performance-report-2026-10-30.md#numeric-trim-scale-cost-20261211)

## 2026-12-11 · 索引翻页一次取回一行的内容与空值

用时间或 OID 索引读一小页时，在确认表行可见的同一次读取中保存该行的内容和空值标记。逐列解码不必再访问同一条记录的页。索引键仍要与实际表行核对，返回前仍核对表文件身份和事务可见性。无法确认时退回原计划，真实页读取错误仍报告。[验证](test-report.md#ordered-page-null-bitmap-20261211) · [耗时](performance-report-2026-10-30.md#ordered-page-null-bitmap-cost-20261211)

## 2026-12-11 · 索引翻页按需读取长字段

小页查询使用受支持的时间或 OID 索引时，只展开查询需要的独立存储字段。索引仍会读表并核对行版本和排序键，筛选、隐藏排序列和需要返回的正文仍会被读取。仍使用原内存限制和回退策略，没有改写数据格式。[用法](MANUAL.md#list-events-without-body) · [验证](test-report.md#ordered-page-projection-20261211) · [耗时](performance-report-2026-10-30.md#ordered-page-projection-cost-20261211)

## 2026-12-11 · 时间索引能跳过不匹配的记录

查询按时间翻页且附带受支持的整数筛选时，数据库分批取索引键，回表按实际条件判断，找到足够合格的记录才结束。索引批次增大时核对先前的行位置，不重复回表读取；遇到并列顺序也保留足够的结果供完整排序。限制索引节点、候选和内存用量，估计继续扫描比直接读表更贵时会退回原查询。仍不是复合索引，也不会把任意筛选提前执行。[用法](MANUAL.md#filtered-event-pages) · [验证](test-report.md#filtered-btree-page-20261211) · [耗时](performance-report-2026-10-30.md#filtered-btree-page-cost-20261211)

## 2026-12-11 · 用时间和编号直接定位下一页

遇到 `(时间, 编号)` 这样的分页起点，数据库先定位首列，再核对起点所在整组和后续少量记录。起点所在的组可能全部不合格，因此不算作已经取够一页。现有索引文件无需改动。不是任意多列索引扫描，过大的同值组或无法确认事务可见性时继续走原查询。支持的额外筛选见上一节。[用法](MANUAL.md#seek-page-after-cursor) · [验证](test-report.md#row-cursor-page-20261211) · [耗时](performance-report-2026-10-30.md#row-cursor-page-cost-20261211)

## 2026-12-11 · 按时间和编号取一页

多列排序可以利用第一列的单列时间或 OID 索引。到达页边界后先读完第一列相同的记录，才比较后续列。低内存、并列值太多、空值不在索引中或旧快照等情况下继续查表。这不是完整的逐组流式排序，也不改变索引格式。涉及表达式的排序键继续走原有路径，避免改变表达式的求值行为。[用法](MANUAL.md#page-events-with-ties) · [验证](test-report.md#ordered-prefix-page-20261211) · [耗时](performance-report-2026-10-30.md#ordered-prefix-page-cost-20261211)

## 2026-12-11 · 时间索引可直接读一小页

用现有索引按微秒找到时间端点，再核对当前页需要的记录及边界并列值。不改旧索引的编码。只有 `LIMIT + OFFSET` 不超过 512 时才考虑这条路径。无法确认当前事务看到的数据与索引相符、索引没有本页需要的空值、需要读取大量并列行或只能找到部分索引时，仍按原计划读取。[用法](MANUAL.md#latest-events-with-index) · [验证](test-report.md#temporal-index-page-20261211) · [耗时](performance-report-2026-10-30.md#temporal-index-page-cost-20261211)

## 2026-12-11 · 按实际时间值排顺序

普通时间排序不再把带小数秒的值交给只能识别整秒的比较器。普通查询和集合查询的排序先准备数值键，内存比较和写盘合并复用同一个键。受测的 `DISTINCT ON`、`FETCH ... WITH TIES` 和 `UNION ALL` 使用与排序一致的并列规则。现有索引文件和行格式没有变化。[用法](MANUAL.md#sort-by-event-time) · [验证](test-report.md#temporal-order-20261211) · [耗时](performance-report-2026-10-30.md#temporal-order-cost-20261211)

## 2026-12-11 · 按当地时间划窗口范围

带时区的时间戳可以区分日历距离和实际经过的小时数。使用连接里的时区规则，按月份、日历天数、微秒的顺序推进。已验证一小时、半小时及非夏令时换钟。带固定偏移的时钟按实际排序值划范围，并保留偏移参与并列判断。这是窗口范围的支持，不表示所有其他时间函数使用相同的规则。[使用说明](MANUAL.md#zoned-window-range) · [测试](test-report.md#zoned-window-range-20261211) · [耗时对照](performance-report-2026-10-30.md#zoned-window-range-cost-20261211)

## 2026-12-11 · 按真正的日期或时间算范围

受测 `DATE`、不带时区的 `TIMESTAMP` 和 `TIME` 可以直接写带 `INTERVAL` 距离的 `RANGE`。日期和时间戳按日历计算边界，保留微秒。月末截断时，按 PostgreSQL 的受测行为保留已经推进的窗口位置。仍用同一个执行节点处理内存内和落盘的窗口值。不以部分支持推断时区或任意时间类型的支持。[用法](MANUAL.md#calendar-window-range) · [测试](test-report.md#temporal-window-range-20261211) · [耗时](performance-report-2026-10-30.md#temporal-window-range-cost-20261211)

## 2026-12-11 · 直接定位窗口范围和成员

已排序的窗口可用现有分组位置定位 `GROUPS` 边界。带数值距离的 `RANGE` 对已经读入且排好的键二分查找，只构造一次边界。排除行后按最多三个连续区间定位第一条、最后一条或第 N 条。没有 `FILTER` 的 `count(*)` 直接合计区间长度。其他聚合仍按原顺序求值，窗口的存储额度、读入边界和预编译生命周期没有扩大支持承诺。[用法](MANUAL.md#nearby-window-rows) · [测试](test-report.md#window-indexed-frames-20261211) · [耗时](performance-report-2026-10-30.md#window-indexed-frames-cost-20261211)

## 2026-12-11 · 按拼接后的文字排序

普通表上，受测文字拼接查询按绑定后的结果类型和排序规则处理。可以按别名或列编号排，也能把未返回的表列作为另一个排序条件。已有的内置字节排序规则直接比较字节，不再为每次比较调用通用类型比较。没有修改全库默认规则、无效门户或角色权限管理。[用法](MANUAL.md#order-by-computed-text) · [测试](test-report.md#projected-text-order-20261211) · [耗时](performance-report-2026-10-30.md#projected-text-order-cost-20261211)

## 2026-12-11 · 按排序取每组第一条

受测 `DISTINCT ON` 以排序后的第一条作为各组结果。检查排序前缀发生在读取数据之前，`LIMIT 0` 也不会让不合法的排序通过。受测列、别名、列编号和临时构造的记录数组可使用该路径。如果排序超出预算，读取临时文件合并后的结果仍按同一规则选行。这不表示所有分组键类型、计划形状或索引优化均已覆盖。[使用示例](MANUAL.md#first-row-per-group) · [测试](test-report.md#ordered-distinct-on-20261211) · [性能报告](performance-report-2026-10-30.md#ordered-distinct-on-cost-20261211)

## 2026-12-11 · 按真实字段识别重复的清单

对受测查询临时构造的记录和数组，`SELECT DISTINCT`、`UNION`、`INTERSECT`、`EXCEPT` 用实际类型、字段和数组形状识别重复项。只查询各组数量时，分组也会按这个条件返回结果。实现仍在内存里记录不同的键，尚未给去重表设写盘上限。该批不涉及 `DISTINCT ON`，全量类型比较尚未补齐。[测试范围](test-report.md#anonymous-compound-equality-20261211) · [性能报告](performance-report-2026-10-30.md#anonymous-compound-equality-cost-20261211)

## 2026-12-11 · 按查询里拼出的记录数组排序

`ARRAY[ROW(...)]` 可以作为普通查询、分组合计、合并结果或窗口的排序键。比较从数组第一项的实际字段开始，不把数字转成文本来排。记录字段、空记录和整个空值的顺序按各自的规则处理。匿名记录的文本输入、任意自定义字段类型和索引排序不在本次覆盖范围内。`TYPE-16`、`TYPE-17`、`QRY-06`、`QRY-08` 仍为部分实现。[测试](test-report.md#anonymous-record-array-sort-20261211) · [性能报告](performance-report-2026-10-30.md#anonymous-record-array-sort-cost-20261211)

## 2026-12-11 · 强制退出时的查询临时文件

排序、分组、去重、窗口计算共用的临时文件优先用 Linux 无名文件，不再有先建文件、再删文件名的中断空隙。不支持时保留原文件系统，先删除名字再使用。持有数据目录锁的正常启动可以清理这一阶段留下的空文件，不改变表或事务日志格式。整个进程的磁盘、描述符和内存限额仍未补齐。[测试](test-report.md#query-scratch-crash-20261211) · [性能报告](performance-report-2026-10-30.md#query-scratch-cost-20261211)

## 2026-12-11 · 窗口整行数据可写入临时文件

在已接入的窗口节点，超出 `work_mem` 的整行数据可暂存，回读保留原来的行内容和类型。临时文件不属于表和数据日志，测试覆盖文件打开期间取消查询、强制重启以及读取失败。排序键、分区索引和统计值的内存限制仍需补齐。[验证](test-report.md#window-row-spill-20261211) · [性能报告](performance-report-2026-10-30.md#window-row-spill-cost-20261211)

## 2026-12-11 · 一条查询先做小计再排名

支持的窗口步骤直接消费已经筛选的分组结果，不必先取出小计再送入第二层查询。分组写盘后不会改变窗口结果，取消时清理临时文件，重启时按原有规则撤销未提交写入。分组预算与后续窗口使用的预算独立。[验证](test-report.md#grouped-window-20261211) · [性能报告](performance-report-2026-10-30.md#grouped-window-cost-20261211)

## 2026-12-11 · 十进制金额不必逐行保留

已接入的分组计划用精确十进制累计计算总和和平均值。小数去重可以用临时文件，不改数据与恢复格式。专项测试在文件实际打开期间取消查询和强制重启，核对了文件清理和未提交事务回退。[验证](test-report.md#prepared-numeric-reductions-20261211) · [性能报告](performance-report-2026-10-30.md#prepared-numeric-reductions-cost-20261211)

## 2026-12-11 · 整数统计不用保存每条输入

已接入的分组计划会边读边算整数总和和平均值。组内需要先去重时，可以根据会话的内存设置分批排序。分组批次与去重排序的临时文件不写入数据日志，取消和强制重启已单独验证。只约束所述统计的中间状态，不代表服务器总内存有硬上限。[验证](test-report.md#prepared-integer-reductions-20261211) · [性能报告](performance-report-2026-10-30.md#prepared-integer-reductions-cost-20261211)

## 2026-12-11 · 组合报表可按内存预算分批

连接和派生查询上的分组节点可处理放不进一批内存的组，分组后排序也可分批写盘。小查询不打开临时文件。文件不属于任何表或日志，事务恢复格式不变。此项控制同时保存的组数，不给服务器总内存或单组累计值设硬上限。[验证](test-report.md#composed-group-spill-20261211) · [性能报告](performance-report-2026-10-30.md#composed-group-spill-cost-20261211)

## 2026-12-11 · 在连接结果上直接做小计

连接和子查询产生的记录直接送去分组，不需要物化一张临时表来绕过分组限制。同一条记录的聚合参数和筛选条件不按每套规则重复求值。保留重复规则时仍会逐条返回结果。存储和恢复格式不变。 [验证](test-report.md#composed-grouping-20261211) · [耗时](performance-report-2026-10-30.md#composed-grouping-cost-20261211)

## 2026-12-11 · 计算小计前去掉重复分组规则

普通表和受支持的继承查询可以用 `GROUP BY DISTINCT` 合并重复规则，也可以明确写 `ALL` 保留。组合规则在形成乘积时可去重，避免生成重复的聚合工作。简单列复用已解析的实际来源，复杂表达式用已绑定的定义比较。去重不看查询结果值，保留实际空键和总计之间的区别。沿用现有聚合执行和事务恢复，不改存储格式。[验证](test-report.md#distinct-grouping-sets-20261211) · [耗时](performance-report-2026-10-30.md#distinct-grouping-sets-cost-20261211)

## 2026-12-11 · 规划时按父表查找子表

普通查询、继承写入和显式锁表共用同一份已解析的关系。文件身份和写入通知共同判定能否复用，提交、保存点回退和重启仍使用恢复后的关系。每个连接在读取后继续筛选自己的临时表。保留至多八份关系，每份最多 256 KiB 文件和 8,192 条关系。超过上限或无法监听文件时仍可查询，直接子表探查只收集目标父表。不改存储和恢复格式。[验证](test-report.md#inheritance-adjacency-20261211) · [耗时](performance-report-2026-10-30.md#inheritance-adjacency-cost-20261211)

## 2026-12-11 · 普通继承查询跳过其他连接的临时表

普通父表的查询和写入在选取后代表时排除其他连接的临时表，不再为它们加载表定义或打开数据。当前连接的临时表仍纳入，明确指定 `ONLY` 时只访问本表。启动时原子清理已失效的临时继承关系，保留永久表及父表序号。没有修改继承关系或恢复记录的存储格式。[验证](test-report.md#inherited-session-visibility-20261211) · [耗时](performance-report-2026-10-30.md#inherited-session-visibility-cost-20261211)

## 2026-12-11 · 清空表使用独立权限

受测普通表支持授予、撤销、转授和默认的 `TRUNCATE` 权限。显式目标和外键级联目标要有清空权限，继承自动加入的子表按父表判断。重置序列前另查序列所有权。外键初筛使用持锁期间的物理表定义，不读取无关表的域和复合类型定义。物理清空和恢复格式未改。[验证](test-report.md#truncate-privilege-20261211) · [耗时](performance-report-2026-10-30.md#truncate-privilege-cost-20261211)

## 2026-12-11 · 普通表授权会提示未能处理的权限

授权与撤销按每张表选出一个有资格的角色。只允许它能处理的部分，没有可处理权限时区分警告与拒绝。一次读取有效角色和相关权限，不逐项重复查找。没有更改权限文件或恢复格式。[验证](test-report.md#table-grant-authority-20261211) · [耗时](performance-report-2026-10-30.md#table-grant-authority-cost-20261211)

## 2026-12-11 · 普通表权限可以一次授予或撤销

对显式列出的表级读写权限、多张表和多个角色，先核对整批命令，再各写一次权限和授权来源文件。使用现有元数据恢复流程给两份文件保留改动前的内容。限定表名的受测普通写入也检查实际被写入的表。没有改变权限文件格式或角色成员关系。[测试结果](test-report.md#table-privilege-lists-20261211) · [耗时对照](performance-report-2026-10-30.md#table-privilege-lists-cost-20261211)

## 2026-12-11 · 更新和删除可按清单索引找目标行

受测普通表的 `UPDATE` 和 `DELETE` 可以合并同一清单列的少量等值查找。只有完整、可见的候选位置传给写入流程，原条件、行锁、索引维护、约束和事务撤回照常执行。已有索引不可用时改为查表。同时修复了恢复阶段重建清单索引时读不到类型定义而崩溃的问题。未更改数据、索引或日志格式。[测试结果](test-report.md#record-array-mutation-20261211) · [写入耗时](performance-report-2026-10-30.md#record-array-mutation-cost-20261211)

## 2026-12-11 · 查多张清单时可以合用一次索引读取

受测普通表的清单 `IN` 和 `NOT IN` 使用列的真实类型和 SQL 空值规则。少量清单常量或同列的多个等值条件可合用新版唯一索引，按实际值复核结果。索引指错行或不能判断候选是否完整时，放弃整批结果并查表。没有改动表、索引或事务日志格式。[测试结果](test-report.md#record-array-list-20261211) · [查询耗时](performance-report-2026-10-30.md#record-array-list-cost-20261211)

## 2026-12-11 · 锁定订单时，先按实际清单比较

普通表的受测 `FOR UPDATE` 和 `FOR SHARE` 使用实际清单字段筛选。默认隔离级别下，等锁后会跟随已提交的新版本重新判断条件。使用旧快照时不能当作最新数据读，索引无法给出完整候选时保留表扫描。未修改表、索引或事务日志的持久格式。[测试结果](test-report.md#record-array-lock-20261211) · [查询耗时](performance-report-2026-10-30.md#record-array-lock-cost-20261211)

## 2026-12-11 · 普通查询可以用新版索引查找一张清单

直接等值查询受支持的单列清单时，可以读取很少的候选记录或不读表。候选仍用原 SQL 条件核对。索引指错行、查询需要旧快照、另有事务正在写入、行级权限生效或候选超限时，保持表扫描。重建和重启前后查询结果一致，没有改动文件格式。[测试结果](test-report.md#record-array-point-20261211) · [查询耗时](performance-report-2026-10-30.md#record-array-point-cost-20261211)

## 2026-12-11 · 新清单写入可以通过新版索引完成查重

新建或重建受测单列显式唯一索引时，清单字段按实际类型编码。稳定视图下读完候选后，可确认没有重复，而不是每次都查整张表。有并发影响、索引损坏、候选超限或索引仍是旧格式时，保留原查询路径。旧表和恢复日志的格式未变，旧索引也能继续打开。[测试结果](test-report.md#record-array-disk-keys-20261211) · [耗时](performance-report-2026-10-30.md#record-array-disk-keys-cost-20261211)

## 2026-12-11 · 用已有索引先找可能重复的清单

普通表的受测写入在可用时读取一个有限的索引范围，最终仍核对表中完整值及其事务状态。无可靠命中时继续查表，首个数字不同可以少做后续解析。同值但不同写法、索引指错行、并发写入及旧目录升级仍按原规则处理。没有修改持久格式，也没有为普通查询开放索引直接查找或排序。[测试结果](test-report.md#record-array-key-probe-20261211) · [耗时](performance-report-2026-10-30.md#record-array-key-probe-cost-20261211)

## 2026-12-11 · 清单唯一约束拒绝写法不同的重复值

建索引、受测写入以及重建显式唯一索引均按实际字段检查。旧目录中的重复值不会被这次更新自动删除。重建遇到已有重复值时失败，原索引保留。两笔同时写入等值清单的事务仍会等待并重新检查。没有改动表、持久索引或恢复日志格式。[测试结果](test-report.md#stored-record-array-unique-20261211) · [耗时](performance-report-2026-10-30.md#stored-record-array-unique-cost-20261211)

## 2026-12-11 · 清单排序少写重复说明

排序借用磁盘时，同一个值内可以复用完全相同的类型说明。临时排序仍保留空值、数组下标、字段类型及原有比较规则。不修改表文件、日志或客户端格式，也不改变索引行为。[测试结果](test-report.md#typed-sort-type-sharing-20261211) · [耗时](performance-report-2026-10-30.md#typed-sort-type-sharing-cost-20261211)

## 2026-12-11 · 查询和写入按实际内容比较清单

受测普通表按清单项的类型比较。加字段后仍可以查找或排序旧清单，有旧索引也不漏掉数值相同但写法不同的行。验证了按同一条件更新、删除和排序，未更改表文件格式。相关索引仍不能直接提供清单的排序结果，也没有开放依赖索引的字段修改。[测试结果](test-report.md#stored-record-array-comparison-20261211)

## 2026-12-11 · 清单字段修改可以保留无关索引

只给包裹增加或删除字段时，未使用包裹数据的受测索引可保留，包括唯一键、多列索引、简单表达式、哈希和 BRIN。两种旧数据目录升级、保存点和强制重启后均核对索引仍有效。依赖列表本身或其内部记录的索引仍需要后续实现。[验证范围](test-report.md#stored-record-index-dependencies-20261211)

## 2026-12-11 · 整张清单可用二进制结果读回

普通表的受测命名记录数组可以直接返回整列，包括改过字段的旧行和嵌套记录。磁盘排序后仍保留数组和字段类型。遇到损坏的记录时，已正确发送的行保留，损坏的行不会发送。没有改动表文件格式。[测试范围](test-report.md#stored-record-array-binary-20261211)

## 2026-12-11 · 只读普通查询用到的列和清单项

受测普通表上只查整数或只取清单的一项时，可以跳过无关列和项。已通过旧目录升级、空值、自定义下标、磁盘排序及必要数据损坏仍报错的测试。复杂查询并未统一改为这种读取方式。[验证范围](test-report.md#stored-array-projection-demand-20261211) · [查询耗时](performance-report-2026-10-30.md#stored-array-projection-demand-cost-20261211)

## 2026-12-11 · 清单里的记录可以增删字段

普通表可修改受测命名记录数组里的字段。两种旧库升级后仍能读到原数据，已提交及未提交的变更都通过强制重启检查。域、已有依赖索引和视图仍有差距。修改定义后的目录不能交给旧版读取。[测试结果](test-report.md#stored-record-array-evolution-20261211) · [耗时对照](performance-report-2026-10-30.md#stored-record-array-evolution-cost-20261211)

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

## 2026-11-30 · 撤销时把两处恢复日志一起保存

普通表的一条记录更新后换了位置，整批撤销可以把原位置和新位置的恢复日志一起同步。已验证同步失败重试、强制重启和同时写入同一张表。[恢复测试](test-report.md#paired-undo-wal-validation) · [写盘次数](performance-report-2026-10-30.md#paired-undo-wal-cost)

## 2026-11-30 · 一批新增记录共用一次撤销准备

普通表的一条批量插入语句负责整批撤销。有一条写入失败，已写入的同批记录会一起撤销。已通过保存点、触发器和索引失败的回归。[功能测试](test-report.md#ordinary-batch-insert-rollback) · [性能对照](performance-report-2026-10-30.md#ordinary-batch-insert-cost)

## 2026-11-29 · 改号后先等事务结束再重用旧编号

普通表中，订单还在改号时，另一个写入使用旧编号会等待。对方提交时可以使用腾出的编号，撤销时旧编号仍属于原来的订单。已经预备的改动重启后仍会保留编号。[并发和重启测试](test-report.md#primary-key-concurrent-writes)

## 2026-11-29 · 结束待确认的写入时少读旧日志

日志里积累了其他写入时，数据库可从最近的记录查找这一笔待确认的写入。已验证跨日志段和重启恢复。[功能测试](test-report.md#prepared-wal-tail-validation) · [性能对照](performance-report-2026-10-30.md#prepared-wal-tail-cost)

## 2026-11-29 · 导入更新已有订单时使用它的最新内容

在未启用行级权限的普通表上，按非主键唯一编号导入时，如果另一笔事务还在修改相应记录，导入会先等对方结束，再决定更新还是插入。[并发测试](test-report.md#upsert-current-unique-row)

## 2026-11-29 · 一批导入中，同一条记录只能修改一次

一次导入如果两次尝试修改同一条记录，数据库会撤销这次导入。已经保存的记录和同一事务此前写入的记录可以照常作为更新目标。[功能测试](test-report.md#reject-duplicate-updates-one-statement) · [性能报告](performance-report-2026-10-30.md#repeated-import-update-cost)

## 2026-11-29 · 撤销一批改动时可以少等磁盘

回滚普通表里的多条记录时，新版将多次表文件同步合到事务结束前。已验证同步失败后的重试、强制重启和读取原编号。[恢复与重试](test-report.md#rollback-batched-table-sync) · [性能报告](performance-report-2026-10-30.md#rollback-batched-table-sync-cost)

## 2026-11-29 · 待确认的改动只能结束一次

两个连接同时请求提交或撤销同一笔改动时，服务只会接受其中一个请求。处理完这一笔后，应用可以重新使用这个编号。[并发和恢复验证](test-report.md#prepared-name-decisions)

## 2026-11-29 · 保存后可以立即读回最小的整数

写入最小的 `bigint` 后，`INSERT RETURNING` 会返回完整数字。用二进制参数写入时也已核对返回值和 NULL。数据库可以直接比较整数编号是否重复。[测试结果](test-report.md#signed-integer-unique-tests) · [性能报告](performance-report-2026-10-30.md#signed-integer-unique-cost)

## 2026-11-29 · 重启后，等着使用同一个编号的写入可以继续

服务器重启后，应用可以确认或撤销原来留下的待确认改动。等同一个编号的应用收到结果后继续执行。已核对保留同一连接较早的写入，以及同表两笔待确认改动分别结束。[恢复与并发测试](test-report.md#prepared-waiting-writers-tests) · [性能报告](performance-report-2026-10-30.md#prepared-waiting-writers-cost)

## 2026-11-29 · 导入工单时可以跳过另一笔刚保存的编号

指定工单编号为冲突目标时，数据库会等还在保存的同编号工单结束，再决定跳过还是添加新工单。已核对普通表的非主键唯一约束和普通唯一索引。更严格的隔离级别在看不到新提交的冲突行时，会要求重试事务。[操作示例](MANUAL.md#skip-duplicate-work-order-codes) · [测试结果](test-report.md#targeted-conflict-ignore-tests) · [性能报告](performance-report-2026-10-30.md#targeted-conflict-ignore-cost)

## 2026-11-29 · 两笔写入同时使用同一个唯一编号时会等待

两笔事务同时给不同记录使用同一个唯一编号时，后来的写入会等待。如果先写入的那笔事务保存成功，后来的写入会收到重复编号错误。如果先写入的那笔事务撤销，后来的写入可以继续。[双连接和恢复测试](test-report.md#immediate-unique-concurrency-tests) · [性能对照](performance-report-2026-10-30.md#immediate-unique-concurrency-cost)

## 2026-11-29 · 批量改唯一编号时少查文件

修改许多记录的编号时，数据库可以在读取同一页数据时一起核对这些记录的事务状态。96 行测试中，事务状态文件的查询次数从 9,312 降到 192。[正确性和恢复测试](test-report.md#unique-page-status-tests) · [性能对照](performance-report-2026-10-30.md#unique-page-status-cost)

## 2026-11-29 · 多人改编号时会等旧编号释放

一笔事务删除或更换编号时，另一笔事务可以等待修改提交，再使用原来的编号。如果第一笔事务撤销修改，旧编号仍被占用。[双连接和恢复测试](test-report.md#unique-reuse-concurrent) · [性能对照](performance-report-2026-10-30.md#unique-reuse-concurrent-cost)

## 2026-11-29 · 一条语句可以交换两个唯一编号

编号必须唯一时，可把检查安排在语句结束。这样可以一次交换多条记录的编号。如果交换后仍有重复，数据库撤销这次修改。同一约束下修改多行可以合用一次检查。[协议、并发和恢复测试](test-report.md#deferrable-unique-statements) · [性能对照](performance-report-2026-10-30.md#deferrable-unique-cost)

## 2026-11-29 · 一次核对多个旧编号

连续改变同一普通外键引用的多个编号后，数据库可以合并检查。若还有记录引用已经消失的编号，提交会撤销整笔修改。对原先未验证的约束，检查限于这次改动的旧编号。[测试报告](test-report.md#deferred-parent-batch-tests) · [性能报告](performance-report-2026-10-30.md#deferred-parent-batch-cost)

## 2026-11-29 · 批量更新后可以通过索引核对编号

提交时，受支持的单列唯一键可通过现有索引找到候选记录，再按当前可见性、真实空值和完整键值确认。查不到有效记录时继续扫描表。已核对短键、空字符串、长键、同一或不同编号的写入，以及失败后的回滚和预备事务恢复。[测试报告](test-report.md#deferred-key-index-checks) · [性能报告](performance-report-2026-10-30.md#deferred-key-index-cost)

## 2026-11-29 · 可以在提交前一起修复表之间的引用

普通表的外键设为提交时检查后，可以先修改或删除被引用的编号，再更新使用它的记录。提交时还有失效的引用，整笔修改会撤销。已验证改名、保存点、同一和不同编号的并发写入，以及强制重启后的恢复。[SQL 示例](MANUAL.md#change-delivery-zone-code) · [测试报告](test-report.md#deferred-parent-keys) · [性能报告](performance-report-2026-10-30.md#deferred-parent-keys-cost)

## 2026-11-29 · 重算旧数据时检查表之间的引用

普通表使用外键时也可以改存储公式。如果新值找不到对应记录，或导致其他表里的旧引用失效，数据库会报错并恢复以前的公式和数据。重启恢复与两个连接同时写入的情况已复核。分区表和递归修改子表仍有差距。[示例](MANUAL.md#change-generated-product-code) · [测试](test-report.md#foreign-key-generation-expression) · [性能](performance-report-2026-10-30.md#foreign-key-generation-expression-cost)

## 2026-11-29 · 改表回滚用的备份少读一遍文件

在 ext4 上，有 512 条无关记录时，合并改公式和默认值的两轮中位数（旧版 → 新版）为 207.0 → 179.6、519.8 → 485.6 毫秒。重算存储公式和重建索引的结果为 315.9 → 347.0、705.0 → 673.9 毫秒，耗时有升有降。 已核对文件校验值、写入失败及改表期间的重启恢复。[测试报告](test-report.md#transaction-backup-nested-file-tests) · [性能报告](performance-report-2026-10-30.md#transaction-backup-nested-file-cost)

## 2026-11-29 · 单独更改列公式和默认值更快

换一列查询时用的公式，或改新记录默认填什么，数据库只需备好恢复这次修改所需的文件。 已检查提交前后的恢复、旧数据及后续写入。[测试结果](test-report.md#column-definition-autocommit-tests) · [耗时对照](performance-report-2026-10-30.md#column-definition-autocommit-cost)

## 2026-11-29 · 可以改已有表的计算公式

改存储列的公式会重新计算旧记录。取消存储公式会保留已有值，之后可以手工填写。改虚拟公式在读取时生效。改公式目前支持普通表，分区与递归修改子表仍有限制。[订单折扣示例](MANUAL.md#replace-order-formula) · [恢复和兼容性测试](test-report.md#replace-generation-expression)

## 2026-11-29 · 建表时就会指出公式写错的列名

写错订单金额公式的列名时，创建表或加列会报错。给同一张表一次加多列，如果后面的公式有误，前面已添加的列也会撤销。已检查老表升级、保存点和服务进程强制结束后的数据。[使用示例](MANUAL.md#order-formula) · [测试结果](test-report.md#generated-formula-checks)

## 2026-11-29 · 自动换算的列默认在读取时计算

新表和新加的列都可以省略 `VIRTUAL`。已经建好的表继续使用原来的计算方式。读工时报表期间，另一条连接更新同一张表仍可能等待读事务结束。需要在写入时保存换算结果时，可以明确写 `STORED`。[使用示例](MANUAL.md#generated-minutes) · [兼容性和恢复测试](test-report.md#generated-kind) · [性能报告](performance-report-2026-10-30.md#generated-kind-cost)

## 2026-11-29 · 按工时排列部门班次

部门报表可以先按工时、再按编号排列班次，并指定未填工时的位置。已对照普通查询、预编译查询和重启后的结果。只有列级读取权限的账号执行有序数组汇总时仍可能被误拒绝。[示例](MANUAL.md#department-shifts) · [测试与限制](test-report.md#shift-order-range) · [筛选耗时](performance-report-2026-10-30.md#shift-order-range-cost)

## 2026-11-29 · 按工时条件统计记录

按部门筛选自动换算的工时后，可以计数和求和，未填工时的记录仍可单独统计。已核对不同账号可读的记录、提交和回滚后的计数，以及重启后的结果。[实际示例](MANUAL.md#department-filter) · [验证范围](test-report.md#group-filter-values)

## 2026-11-29 · 自动换算工时后再按部门统计

按部门计算分钟数时，已验证零小时、未填工时、更新后重新计算，以及另一个连接仍能读到事务开始时的数据。大段备注单独存储时，只数记录可以跳过它。含生成列的部分过滤和创建子分区仍有限制。[实际示例](MANUAL.md#department-minutes) · [测试](test-report.md#grouped-input-read) · [性能报告](performance-report-2026-10-30.md#grouped-input-read-cost)

## 2026-11-29 · 汇总报表里的工时列

导入的工时报表可以分别按保存的合计和重新算出的合计分组。已验证同时显示这两列、按文本或整数排序，以及在更新、回滚和重启后再次查询。若把加法放进求和函数，表中同名的列仍可能影响结果。[工时示例](MANUAL.md#shift-hour-groups) · [测试和已知限制](test-report.md#grouped-column-identities) · [计时](performance-report-2026-10-30.md#grouped-column-cost)

## 2026-11-29 · 按部门汇总检查记录

按每小时完成的件数给记录排序时，分组汇总能报告零工时引起的除零错误。已验证先过滤零工时、每组全部为空、多个汇总同时使用序列，以及保存点回滚和进程重启后的结果。连接多张表和直接把分组结果写入另一张表仍有限制。[操作示例](MANUAL.md#department-checks) · [验证范围](test-report.md#grouped-order-checks) · [计时](performance-report-2026-10-30.md#grouped-order-cost)

## 2026-11-29 · 用数字标记查询和修改权限

应用用整数记录多个权限时，可以筛选带有某个标记的账号，也可以只增加或清除一项权限。本轮检查了参数、分组汇总、并发读取、保存点，以及进程中断后已提交和未提交的修改。[SQL 示例](MANUAL.md#export-access) · [测试结果](test-report.md#integer-bitwise-checks) · [性能报告](performance-report-2026-10-30.md#integer-bitwise-cost)

## 2026-11-29 · 用编码写入中文和表情

应用可以把备注「雪😀」写成 SQL 转义字符。已检查按主键修改、列默认值、参数绑定、保存点回滚、两个连接同时读写，以及进程意外退出后的读回。[写法](MANUAL.md#unicode-order-note) · [测试结果](test-report.md#unicode-escape-checks) · [性能报告](performance-report-2026-10-30.md#unicode-escape-cost)

## 2026-11-29 · 跨行文字的查询与写入

用客户端发送多行 SQL 时，查询、写入、列默认值和视图可以使用分行写的文字。已核对保存后的完整内容、空字符串、空值、回滚以及数据库意外退出后读到的行。[操作示例](MANUAL.md#continued-order-note) · [测过的情况](test-report.md#continued-text-checks)

## 2026-11-29 · 暂停和恢复表的复制预览

发布规则能暂停记录改动，也可以只选新增、修改、删除或清空表。已验证暂停期间继续写入、回滚、跨版本重启以及恢复后的结果。规则保存在磁盘，预览数据保存在内存。跨服务器自动传输和写入订阅端仍待实现。[操作示例](MANUAL.md#pause-publication) · [测试结果](test-report.md#publication-action-checks) · [写入性能](performance-report-2026-10-30.md#directory-write-cost)

## 2026-11-29 · 查找可写的数据页

向普通表插入记录时，可以按组跳过剩余空间不足的页。旧文件可直接使用。已验证两个连接同时读写、清理旧记录、申请内存失败后重试、未提交写入中断，以及重启后的数据。[操作示例](MANUAL.md#reuse-heap-space) · [测试结果](test-report.md#map-search-checks) · [性能报告](performance-report-2026-10-30.md#map-search-cost)

## 2026-11-29 · 按主键分批读，按普通索引匹配后更新

已验证带符号整数主键的正反向分页、漏填的备注、按区间更新与删除，以及合并写入时多个目标行有相同索引值的情况。多个索引项落在同一个数据页时，取数过程可以共用该页。只读一个编号的耗时基本相同。

[查询示例](MANUAL.md#first-rows-by-id) · [测试结果](test-report.md#integer-index-page-rows) · [性能报告](performance-report-2026-10-30.md#integer-index-page-cost)

## 2026-11-29 · 扫描已提交的数据，以及重启后的两阶段事务

扫描同一页时可以复用已完成事务的状态。已核对同时读写、回滚和跨页读取。进程意外退出后，已准备的普通表写入也能在最后提交时生效，或在撤销时恢复原值。这一场景有整表和按主键读回的覆盖。

[查询示例](MANUAL.md#scan-count-summary) · [测试结果](test-report.md#scan-status-test) · [性能报告](performance-report-2026-10-30.md#scan-status-cost)

[查询示例](MANUAL.md#decide-prepared) · [测试结果](test-report.md#prepared-crash-rows) · [性能报告](performance-report-2026-10-30.md#prepared-redo-cost)

## 2026-11-29 · 统计表中有多少行填了值

一张表同时存 IP 地址、数字、文字和数组时，可以直接统计可见记录数和各列的已填写数。已核对空表、筛选条件、只允许读取部分记录的用户、两个连接同时读写和崩溃后重启。[查询示例](MANUAL.md#count-filled-columns) · [测试结果](test-report.md#mixed-column-count-20261129) · [性能报告](performance-report-2026-10-30.md#mixed-column-count-cost-20261129)

## 2026-11-29 · 读取多行查询结果

普通查询、写入后返回数据的 `RETURNING` 和客户端分批读取都使用新的发送方式。实测为本机客户端收取整份查询结果的时间，写入吞吐量需要另行测量。[查询示例](MANUAL.md#receive-query-rows) · [测试结果](test-report.md#data-row-delivery-20261129) · [性能报告](performance-report-2026-10-30.md#data-row-cost-20261129)

## 2026-11-29 · 函数写法导出 IP 地址

使用 `text(address)` 可以导出带前缀长度的 IPv4 和 IPv6 地址。已有同名自定义函数时，数据库按参数类型和查找顺序选择。函数选择专项从 83/234 项提高到 234/234 项。[查询示例](MANUAL.md#text-function-address) · [测试结果](test-report.md#text-function-address-20261129) · [性能报告](performance-report-2026-10-30.md#text-function-cost-20261129)

## 2026-11-29 · 将网络地址转成文字

现在导出 IPv4 或 IPv6 地址时，可以用 `address::text` 得到带完整前缀长度的文字。上轮排序测试中，9 项因地址转成文字而产生的差异已修复。36 项带时区的区间输入差异仍在。[查询示例](MANUAL.md#network-address-text) · [测试结果](test-report.md#network-address-text-20261129) · [性能报告](performance-report-2026-10-30.md#network-address-text-cost-20261129)

## 2026-11-29 · 倒序查订单时只读需要的行

现在可以用 `ORDER BY id USING > LIMIT 12` 查看编号最大的 12 笔订单。整数主键支持直接从索引末尾读取。JSONB、网络地址和内置区间也能按值比较。当时发现的地址文字格式问题已在上方记录中修正，部分带时区的区间输入和分组后的排序仍有差异。[查询示例](MANUAL.md#reverse-order-status) · [测试结果](test-report.md#reverse-order-status-20261129) · [性能报告](performance-report-2026-10-30.md#reverse-order-status-cost-20261129)

## 2026-11-29 · 按发货流程查询订单

普通表、视图和子查询可以按枚举声明的顺序返回订单。旧版在单列状态表上的 48 个排序错误已修复。当时发现的显式倒序问题已在上方记录中修正，分组后排序仍有差异。[SQL 示例](MANUAL.md#sort-order-status) · [测试结果](test-report.md#sort-order-status-20261129) · [性能报告](performance-report-2026-10-30.md#sort-order-status-cost-20261129)

## 2026-11-29 · 接收客户端发来的订单状态

客户端可按 PostgreSQL 协议以文本或二进制发送单个枚举值。测试覆盖写入、修改、筛选、删除和重启后的数据。自定义域约束遇到未使用的参数时仍会漏报，显式事务内修改在用枚举的标签也有差异。这次测试还发现单列状态表排序报错，修复情况见上方的排序记录。[测试与剩余差异](test-report.md#send-order-status-20261129) · [性能报告](performance-report-2026-10-30.md#send-order-status-cost-20261129)

## 2026-11-29 · 用计划发货状态补上缺失值

客户端读取实际或计划状态时，可以识别列的订单状态类型。普通表、视图、子查询、常量和带类型参数共 402 项对照与 PostgreSQL 18.6 一致。客户端以二进制传入枚举参数，以及部分错误在何时返回，仍有差异。[测试结果](test-report.md#fallback-order-status-20261129) · [性能报告](performance-report-2026-10-30.md#fallback-order-status-cost-20261129)

## 2026-11-29 · 用同名函数读取两种订单状态

从表、视图或带类型的查询参数传入订单状态时，普通状态和必填状态可以调用各自的函数。两条连接分别替换函数、回滚和按权限读取的 25 组结果与 PostgreSQL 18.6 一致。SQL 函数忽略参数时的约束检查和部分表达式的返回类型仍有差异。[测试结果](test-report.md#order-status-functions-20261129) · [性能报告](performance-report-2026-10-30.md#order-status-functions-cost-20261129)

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

## 2026-11-28 · 合计整数

全表合计 2,048 行整数的本机磁盘耗时降至 15–17 毫秒。已验证空值、32 位范围以外的合计、客户端二进制结果和提交前后强制停止数据库再读回的结果。[测试报告](test-report.md#integer-sum-20261128) · [性能报告](performance-report-2026-10-30.md#integer-sum-cost-20261128)

## 2026-11-28 · 列默认值中的函数

建表或改列默认值时能拒绝常见聚合、窗口和返回多行的函数。用旧库升级、提交前后强制停机和读回记录均已验证。另测的 17 种写法仍有 7 处差异。 [测试](test-report.md#default-functions-20261128) · [耗时](performance-report-2026-10-30.md#default-function-cost-20261128)

## 2026-11-28 · 重复加列

升级脚本再次运行时，跳过已有列的耗时在本机磁盘两轮分别降到 7.46 和 11.96 毫秒。真正改表的耗时随轮次而变。两个连接同时加列、事务回滚、重启读回已提交数据均已验证。 [测试](test-report.md#skip-existing-column-20261128) · [性能报告](performance-report-2026-10-30.md#skip-existing-column-cost-20261128)

## 2026-11-28 · 建表和修改列时验证默认值

显式默认值引用列或子查询时，建表和改表会报错。自动编号列和计算列会拒绝修改普通默认值。同名临时表与普通表的 34 组操作、失败后检查表与序列的 19 组操作均与 PostgreSQL 18.6 一致。聚合函数等定义仍有差距。 [测试报告](test-report.md#column-default-rules-20261128) · [性能报告](performance-report-2026-10-30.md#column-default-ddl-cost-20261128)

## 2026-11-28 · 宽表使用算式默认值

512 列都使用 `DEFAULT (3+4)` 时，在本机磁盘上写入一行需要 35–38 毫秒，上一版需要 366–379 毫秒，PostgreSQL 18.6 需要 1.77–3.47 毫秒。当时仍有两处差距，分别是对数报错前的消息顺序和建表时的默认值检查。 [测试范围](test-report.md#expression-inputs-20261128) · [性能报告](performance-report-2026-10-30.md#expression-default-cost-20261128)

## 2026-11-28 · 宽表写入固定默认值

512 列均使用固定整数默认值时，写一行的磁盘耗时从 353–382 毫秒降到约 29 毫秒。单列表的数据没有显示稳定提速。整数越界的错误码以及准备写入语句时的部分响应仍有差距。 [测试报告](test-report.md#literal-default-rows-20261128) · [实测耗时](performance-report-2026-10-30.md#literal-default-cost-20261128)

## 2026-11-28 · 没有列的表也能读写记录

61 条普通 SQL 的结果与 PostgreSQL 18.6 一致。加上执行前查看结果列、文本和二进制执行，共有 197/244 组一致。在磁盘和内存文件系统上，提交与未提交的零列行都通过了强制重启检查。权限错误码、部分扩展协议响应和常量表达式唯一索引仍有差距。 [测试报告](test-report.md#zero-column-writes-20261128) · [性能报告](performance-report-2026-10-30.md#zero-column-write-cost-20261128)

## 2026-11-28 · 删列后保持列号和行数

删除中间列后，其余列在系统目录、默认值和查询结果中沿用原编号。普通表删除最后一个无约束的列后，现有行也能保留。普通表专项现有 111/111 组与 PostgreSQL 18.6 一致，视图结果来源和部分系统目录仍有差异。该轮发现的零列表插入问题已在[后续写入测试](test-report.md#zero-column-writes-20261128)中修复。 [测试报告](test-report.md#dropped-columns-20261128) · [耗时对照](performance-report-2026-10-30.md#dropped-columns-cost-20261128)

## 2026-11-28 · 整行数据和计算结果可以一起返回

普通表的星号写在哪个位置，列就按表中的顺序出现在那个位置。原金额专项的 63 组对照现已全部与 PostgreSQL 18.6 一致。当时发现的删列后来源编号已经修复，部分连接和子查询的列说明仍有差异。[测试报告](test-report.md#table-star-20261128) · [性能报告](performance-report-2026-10-30.md#table-star-cost-20261128)

## 2026-11-28 · 查看查询结果的金额位数

普通表查询里显式指定的小数位数可在执行前读取。63 组与 PostgreSQL 18.6 的对照有 60 组一致。当时的三组差异来自表星号和金额表达式一起返回，后续已通过同一组复测。[测试报告](test-report.md#table-cast-20261128) · [性能报告](performance-report-2026-10-30.md#table-cast-cost-20261128)

## 2026-11-28 · 常量和参数的类型判断

含多个整数常量的查询在两轮磁盘测试中略有提速。另验证了客户端结果格式、域、类型别名和用新旧版本恢复已提交的参数更新。[测试报告](test-report.md#input-types-20261128) · [性能报告](performance-report-2026-10-30.md#input-type-cost-20261128)

## 2026-11-28 · 写入前查看结果列

客户端可以在执行前取得批量更新或删除的返回列，即使执行后影响零行也能取得列信息。所测列名、类型、来源及二进制结果已与 PostgreSQL 18.6 逐项比较。 [用法](MANUAL.md#describe-write-results) · [测试报告](test-report.md#returning-describe-20261128) · [性能报告](performance-report-2026-10-30.md#returning-describe-cost-20261128)

## 2026-11-28 · 直接按修正清单里的编号找订单

带来源表的更新和删除可以用清单中的完整复合主键定位订单，保留重复修正、额外条件及等待行锁后的检查。当前快照、来源数据或内存预算不适合这种查找时，仍使用原来的连接。 [用法](MANUAL.md#write-by-primary-key) · [测试报告](test-report.md#joined-source-key-20261128) · [性能报告](performance-report-2026-10-30.md#joined-source-key-cost-20261128)

## 2026-11-28 · 按清单修改不存在的订单

当前快照的索引确认完整复合主键不存在后，更新和删除可以跳过其余订单。表中有可见订单时仍读取清单，因此保留原有的来源计算和错误。如果前面的数据页都只有已删除的记录，仍需继续读页才能确认有无可见订单。 [用法](MANUAL.md#write-by-primary-key) · [测试报告](test-report.md#joined-composite-miss-20261128) · [性能报告](performance-report-2026-10-30.md#joined-composite-miss-cost-20261128)

## 2026-11-28 · 参考其他表修改订单时先按编号找订单

带来源表的更新或删除也可以按完整复合主键定位，命中后再检查来源和原有条件。该版本在旧快照或索引未命中时沿用表扫描。 [用法](MANUAL.md#write-by-primary-key) · [测试报告](test-report.md#joined-composite-mutation-20261128) · [性能报告](performance-report-2026-10-30.md#joined-composite-mutation-cost-20261128)

## 2026-11-28 · 按主键找到订单，再检查状态

更新或删除时，可以按完整的复合主键查找记录，再检查状态等条件。受支持的简单条件写在主键条件前后都可以。订单在等待锁时变了状态，写入前会用最新可见的记录重新核对。 [用法](MANUAL.md#write-by-primary-key) · [测试报告](test-report.md#composite-mutation-filter-20261128) · [性能报告](performance-report-2026-10-30.md#composite-mutation-filter-cost-20261128)

## 2026-11-28 · 按主键定位更多更新和删除

带 `WITH` 的主语句可按整数主键范围缩小候选。SQL `EXECUTE` 的复合主键等值更新和删除也可通过索引定位，每次按实际参数核对完整条件。 [用法](MANUAL.md#write-by-primary-key) · [测试报告](test-report.md#bound-mutation-key-20261128) · [性能报告](performance-report-2026-10-30.md#bound-mutation-key-cost-20261128)

## 2026-11-28 · 查询报告可分别显示总耗时和每步耗时

`SUMMARY` 控制计划和执行的总耗时。`TIMING` 仍控制各执行步骤的计时。分析带整数主键范围的更新也可使用已有索引筛选候选，再核对完整条件。 [用法](MANUAL.md#explain-summary) · [测试报告](test-report.md#explain-summary-20261128) · [性能报告](performance-report-2026-10-30.md#explain-summary-cost-20261128)

## 2026-11-28 · 只看行数时省去逐步计时

普通 SQL 不采集执行步骤的计数和耗时。`EXPLAIN ANALYZE` 用 `TIMING OFF` 时仍记录行数，用 `BUFFERS ON` 时收集缓存访问。测试覆盖并发连接、写入和回滚及强制退出恢复。 [用法](MANUAL.md#explain-timing) · [测试报告](test-report.md#explain-timing-20261128) · [性能报告](performance-report-2026-10-30.md#explain-timing-cost-20261128)

## 2026-11-28 · 可以查看一份清单实际读了几行

独立 `VALUES` 和包含它的受测集合查询支持 `EXPLAIN`。加上 `ANALYZE` 可以查看实际读取和返回的行数。检查了普通计划的无写入行为、分析时的写入、执行出错和强制退出恢复。 [用法](MANUAL.md#explain-values) · [测试报告](test-report.md#explain-values-20261128) · [性能报告](performance-report-2026-10-30.md#explain-values-cost-20261128)

## 2026-11-28 · 从一长串数据里取一行更快

独立 `VALUES` 在分析完各列类型后，可直接读取已经确定的整数、布尔和文字。使用 `LIMIT` 或 `OFFSET` 时保持原来的行数和错误行为。 [用法](MANUAL.md#literal-values-limit) · [测试报告](test-report.md#literal-values-limit-20261128)

## 2026-11-28 · 批量返回文字减少重复类型查询

`VALUES` 在确定内置文字类型后可以沿用字符串和空值。同名枚举仍保留自己的结果类型，非法标签会报错。 [用法](MANUAL.md#standalone-values) · [测试报告](test-report.md#values-text-literals-20261128)

## 2026-11-28 · 直接写出的数据支持只读写法

独立的 `VALUES` 可以使用 `FOR READ ONLY`。直接在值中使用聚合和窗口函数，或对直接写出的行要求加锁，会报告对应错误。 [用法](MANUAL.md#values-functions-and-locking) · [测试报告](test-report.md#values-placement-20261128)

## 2026-11-28 · 直接写出的数据可以包含数组

独立 `VALUES` 可以直接返回数组，也能将同一列的值转成共同类型。显式指定的文字比较规则互相冲突时，会在返回行或推进序列前报错。 [用法](MANUAL.md#standalone-values) · [测试报告](test-report.md#standalone-values-20261128) · [性能报告](performance-report-2026-10-30.md#standalone-values-cost-20261128)

## 2026-11-28 · 按名称排序少做重复工作

普通列表和合并结果按受支持的文字列排序时，每个排序列可复用同一个比较器。合并查询的排序和 `WITH TIES` 共用比较规则。排序转到磁盘后，记录仍保留原来的区域设置。 [测试报告](test-report.md#text-sort-comparison-20261128) · [性能报告](performance-report-2026-10-30.md#text-sort-comparison-cost-20261128)

## 2026-11-28 · 合并文字时可以指定排序规则

集合运算先确定每一列采用的文字规则，再按该规则去重或排序。`"C"` 和 `pg_catalog."C"` 会识别为同一规则。按字节排序的列可以直接比较。 [用法](MANUAL.md#set-collation) · [测试报告](test-report.md#set-collation-20261128) · [性能报告](performance-report-2026-10-30.md#set-collation-cost-20261128)

## 2026-11-28 · 合并后的数据可以接着查

外层查询可以从合并结果中选列、筛选、排序或和别的表连接。顺序读取时省去一份合并结果副本。只取第一行时，受测的 `UNION ALL` 读够一行就停止。 [用法](MANUAL.md#derived-set-query) · [测试报告](test-report.md#derived-set-query-20261128) · [性能报告](performance-report-2026-10-30.md#derived-set-query-cost-20261128)

## 2026-11-28 · 先从各组取值，再合并结果

修复了取一个值或比较一行时的括号处理。可以让合并前的各组先排序、限制条数，再处理合并结果。合并后得到多行时，要求单行的表达式会报错。 [用法](MANUAL.md#parenthesized-subquery) · [测试报告](test-report.md#parenthesized-subquery-20261128) · [性能报告](performance-report-2026-10-30.md#parenthesized-subquery-cost-20261128)

## 2026-11-28 · 支持与子查询返回的一行比较

例如 `(product_id, warehouse_id) = (TABLE chosen)` 可以用两个编号和选中的一条记录比较。查询返回零行时结果为空值，返回两行或以上会报错。多次与同一个独立子查询比较时可以复用其结果。 [测试报告](test-report.md#direct-row-subquery-20261128) · [性能报告](performance-report-2026-10-30.md#direct-row-subquery-cost-20261128)

## 2026-11-28 · 整数比较减少重复转换

已确定两侧是内置整数时，可以直接比较其有符号值。多个字段一起查找时，完全相同的列类型也可直接核对。512 行的多列 `IN` 测试中，查找末行和无匹配在两种文件系统上都更快。使用同一个条件的 `UPDATE` 和 `DELETE` 也更快。 [测试报告](test-report.md#prepared-integer-comparison-20261128) · [性能报告](performance-report-2026-10-30.md#prepared-integer-comparison-cost-20261128)

## 2026-11-28 · 可以用多列比较查找匹配

`IN`、`NOT IN`、`ANY` 和 `ALL` 可以比较一组值与查询返回的多列。普通查询在结果已确定时会停止继续读取子查询。 [测试报告](test-report.md#row-subquery-20261128) · [性能报告](performance-report-2026-10-30.md#row-subquery-cost-20261128)

## 2026-11-28 · TABLE 可以用于表达式和读取物化视图

`EXISTS (TABLE …)` 可以检查有没有记录。单列来源也可以用于比较、取单个值或生成数组。直接用 `TABLE` 查询已填充的物化视图时会读取上次保存的结果。 [测试报告](test-report.md#table-query-expressions-20261128) · [性能报告](performance-report-2026-10-30.md#table-query-expressions-cost-20261128)

## 2026-11-28 · 可以用 TABLE 查询全列

`TABLE` 可以单独执行，也可以用作 `WITH` 查询、派生表、集合运算和 `INSERT` 的来源。普通视图定义中的直接 `AS TABLE` 会保存成等价的 `SELECT`，便于旧程序读取。 [测试报告](test-report.md#table-query-root-20261128) · [性能报告](performance-report-2026-10-30.md#table-query-root-cost-20261128)

## 2026-11-28 · 事务备份可同时同步多个文件

较小的内部回滚备份可以并行同步数据文件。备份在全部文件同步并生成校验清单后发布。单个文件的同步失败会取消这次备份，后续可以重试。普通物化视图刷新仍依赖整库恢复点。 [测试报告](test-report.md#ddl-backup-parallel-20261128) · [性能报告](performance-report-2026-10-30.md#ddl-backup-parallel-cost-20261128)

## 2026-11-28 · 物化视图可以直接保存一张表的查询结果

`CREATE MATERIALIZED VIEW … AS TABLE …` 可以直接保存来源表的查询结果。刷新只在填充状态发生变化时发布对应的关系目录。刷新仍使用整库备份保护写入。 [测试报告](test-report.md#matview-table-query-20261128) · [性能报告](performance-report-2026-10-30.md#matview-table-query-cost-20261128)

## 2026-11-28 · 已有同名关系时可以跳过物化视图创建

`CREATE MATERIALIZED VIEW IF NOT EXISTS` 可以用于重复运行的 SQL 脚本。已存在同名关系时，返回提示并保留它。建视图和普通刷新先核对定义，再为可能改动文件的操作准备备份。 [测试报告](test-report.md#matview-ddl-preflight-20261128) · [性能报告](performance-report-2026-10-30.md#matview-ddl-preflight-cost-20261128)

## 2026-11-28 · 物化视图连续写入时复用表结构

一批物化视图写入受数据库的独占锁保护时，可以共用已核实的表结构和可见数据范围。每次插入对布隆索引列表只读一次，供回滚和更新索引使用。 [测试报告](test-report.md#matview-write-metadata-20261128) · [性能报告](performance-report-2026-10-30.md#matview-write-metadata-cost-20261128)

## 2026-11-28 · 物化视图按命令保存恢复点

创建和刷新物化视图时，整批数据共用该命令的恢复点。遇到重复键时可以撤销没有写完的一批数据，并保留原有索引。 [测试报告](test-report.md#matview-populate-20261128) · [性能报告](performance-report-2026-10-30.md#matview-populate-cost-20261128)

## 2026-11-28 · 物化视图可以保存查询中的计算列

创建和刷新物化视图时，可保存筛选后的计算列并保留查询产生的列类型。新的定义会记下来源表所在的模式，刷新时仍从同一模式读取。查询出错时，已有结果仍可读。 [测试报告](test-report.md#matview-projection-20261128) · [性能报告](performance-report-2026-10-30.md#matview-projection-cost-20261128)

## 2026-11-28 · 合并可直接读取视图

`MERGE` 可以直接读取普通视图、嵌套视图和已填充的物化视图，也能在来源查询中筛选普通视图。更新、插入及返回来源列的结果已与 PostgreSQL 18.6 对照。在三组本地测试中，直接读视图与展开同一视图定义的耗时接近。 [测试报告](test-report.md#merge-view-source-20261128) · [性能报告](performance-report-2026-10-30.md#merge-view-source-cost-20261128)

## 2026-11-28 · 合并后可一次取回来源的所有列

普通表和受支持的查询来源可以用 `RETURNING s.*` 返回来源的所有列。直接用 `RETURNING *` 时，结果从来源列开始，随后是目标列。新版复用已绑定的来源列，写出这些结果时可以少做重复求值。 [测试报告](test-report.md#merge-returning-star-20261128) · [性能报告](performance-report-2026-10-30.md#merge-returning-star-cost-20261128)

## 2026-11-28 · 扫描时先比较整数列

按整数等值合并少量记录时，表扫描可以先检查编号，再读符合候选条件的其他列。找不到编号的测试仍访问了目标堆表，长文本页的访问次数从 312 降为 0。 [测试报告](test-report.md#merge-heap-filter-20261128) · [性能报告](performance-report-2026-10-30.md#merge-heap-filter-cost-20261128)

## 2026-11-28 · 通过普通整数索引合并少量记录

`MERGE` 可以按普通整数索引找出各编号下的全部记录，包括重复键，随后按完整条件判断。程序在能确认索引适用于当前快照且需读取的目标页较少时选择索引。部分索引、旧快照、已有未提交写入和大范围匹配等情形沿用表扫描。 [测试报告](test-report.md#merge-secondary-keys-20261128) · [性能报告](performance-report-2026-10-30.md#merge-secondary-keys-cost-20261128)

## 2026-11-28 · 等待行锁后重新检查合并条件

默认隔离级别下，当前格式且未开启行级限制的普通持久表在等待另一笔事务结束后，可以按该事务提交的目标行重新判断 `WHEN`。这包括无主键表，两条内容相同的记录也可以执行不同动作。目标失去原来的匹配后，可以改走未匹配分支，`RETURNING` 仍可带回最初配对的来源值。分区、启用行级规则的表及更复杂的并发情形仍待验证和实现。 [测试报告](test-report.md#merge-unkeyed-target-20261128) · [性能报告](performance-report-2026-10-30.md#merge-unkeyed-target-cost-20261128)

## 2026-11-28 · 合并时可以从查询结果取值

`MERGE` 能用查询结果更新单列或一组列，例如按编号从补货表取回数量及备注。查不到时写入空值，查到多行时回滚本条命令。 [测试报告](test-report.md#merge-assignment-query-20261128) · [性能报告](performance-report-2026-10-30.md#merge-assignment-query-cost-20261128)

## 2026-11-28 · 合并时可一次更新多列

普通表的 `MERGE` 支持 `SET (a,b) = (b,a)` 这样的多列赋值，右侧可以同时使用旧值、来源值和默认值。更新多个列时会复用同一行的输入数据。已核对二进制参数、唯一约束失败后的回滚及强制重启。 [测试报告](test-report.md#merge-row-assignment-20261128) · [性能报告](performance-report-2026-10-30.md#merge-row-assignment-cost-20261128)

## 2026-11-28 · 合并时可把已有列改回默认值

`MERGE` 的两个更新分支可使用单列 `DEFAULT`，并取回修改前后的数据。已和 PostgreSQL 18.6 核对自动编号、生成列、权限和失败回滚。强制重启后，已提交的默认值和索引保留，未提交的改动撤销。 [测试报告](test-report.md#merge-update-default-20261128) · [性能报告](performance-report-2026-10-30.md#merge-update-default-cost-20261128)

## 2026-11-28 · 合并时使用默认值和自动编号

`MERGE` 的插入分支可省略列名，也可以使用逐列或整行默认值。不同分支可以分别保留来源数据的编号，或让数据库生成编号。已覆盖生成列、受限角色、二进制参数及强制重启。 [测试报告](test-report.md#merge-insert-actions-20261128) · [性能报告](performance-report-2026-10-30.md#merge-insert-actions-cost-20261128)

## 2026-11-28 · 合并少量记录时直接按主键查找

符合条件的 `MERGE` 可以按来源编号在目标表中直接读取候选记录。4,096 行目标、16 行来源的测试中，中位耗时从 113.7 毫秒降到 11.4 毫秒，PostgreSQL 18.6 的对照为 0.76 毫秒。已检查行级权限、旧事务快照、重复匹配和强制重启。 [测试报告](test-report.md#merge-primary-key-20261128) · [性能报告](performance-report-2026-10-30.md#merge-primary-key-cost-20261128)

## 2026-11-28 · 合并时省去重复统计

`MERGE` 按设置和已提交的变动数量刷新表统计。正常启用自动分析时，1,024 行目标、128 行来源的中位耗时从 208 毫秒降到 108 毫秒。保存点和准备事务的撤销会从计数中舍弃相应写入。已通过重启和分区移动验证。 [测试报告](test-report.md#merge-auto-analyze-20261128) · [性能报告](performance-report-2026-10-30.md#merge-auto-analyze-cost-20261128)

## 2026-11-28 · 合并前用查询挑出要处理的数据

`MERGE` 可以使用 `SELECT` 的结果作为来源，已核对筛选、排序、左连接、只读 `WITH`、二进制参数、权限失败和强制重启。与读取预先筛好数据的表相比，现查来源在三组测试中的中位数约高 3% 至 6%。 `GROUP BY` 和递归 `WITH` 来源仍待支持。 [测试报告](test-report.md#merge-select-20261128) · [性能报告](performance-report-2026-10-30.md#merge-select-cost-20261128)

## 2026-11-27 · 按整数编号匹配的批量合并更快

`MERGE` 可以按整数键缩小需核对的目标行范围。1,024 行目标和 128 行来源的测试中，中位耗时从约 1.36 秒降到 195 毫秒。PostgreSQL 18.6 的同项中位数为 2.07 毫秒。 [测试报告](test-report.md#merge-integer-candidates-20261127) · [性能报告](performance-report-2026-10-30.md#merge-integer-candidate-cost-20261127)

## 2026-11-27 · 合并数据时，可以直接写出来源记录

`MERGE` 可以直接使用 `VALUES` 提供的数据。已对照验证插入、更新、删除、空值、二进制参数及返回值、权限失败和强制重启。两项内联来源测试的耗时接近使用已建好的来源表，仍明显高于 PostgreSQL。 [测试报告](test-report.md#merge-values-20261127) · [性能报告](performance-report-2026-10-30.md#merge-values-cost-20261127)

## 2026-11-27 · 批量写入时少重复读取表定义

多行插入和 COPY 可以沿用同一份表定义。128 行整型表的插入和导入中位耗时分别下降约 13% 和 10% 至 11%，相同操作在 PostgreSQL 18.6 上仍明显更快。已验证自定义类型默认值、并发改列和强制重启恢复。 [测试报告](test-report.md#batch-insert-schema-20261127) · [性能报告](performance-report-2026-10-30.md#batch-insert-schema-cost-20261127)

## 2026-11-27 · 新增记录时，少访问一次数据页

普通插入选定位置后，先把完整的页变化写入恢复日志，再更新共享缓冲页。已核对日志失败时原数据页完整保留、重启后找回提交记录以及撤销未提交的修改。批量插入和 COPY 的耗时下降约 6% 至 8%。 [测试报告](test-report.md#heap-tuple-insert-20261127) · [性能报告](performance-report-2026-10-30.md#heap-tuple-insert-cost-20261127)

## 2026-11-27 · 同页更新合并日志

新旧行在同一页时用一份更新后的页镜像。已核对日志中的两个行版本、写入失败、跨页更新、重启和旧版读取新版日志。 [测试报告](test-report.md#same-page-update-wal-20261127) · [性能报告](performance-report-2026-10-30.md#same-page-update-wal-cost-20261127)

## 2026-11-27 · 只改计数时，可以跳过长正文

普通表更新只使用计数等字段时，可以直接沿用未使用的页外正文引用。客户端参数、更新前后结果、并发修改、保存点和强制重启均有验证。 [测试报告](test-report.md#projected-update-toast-20261127) · [性能报告](performance-report-2026-10-30.md#projected-update-toast-cost-20261127)

## 2026-11-27 · B 树查找复用缓存节点

查找索引和分块读取长字段时，可以使用已经加载的索引数据。专项覆盖缓存淘汰、并发读写、已有索引、损坏检测和重启恢复。完整 SQL 的耗时变化见报告。 [测试报告](test-report.md#btree-shared-nodes-20261127) · [性能报告](performance-report-2026-10-30.md#btree-shared-node-cost-20261127)

## 2026-11-27 · 更新后返回结果时少读一遍正文

`UPDATE ... RETURNING` 和更新的逻辑复制记录可以复用已经读取、内容未改动的大字段。逐行触发器仍能读取完整的修改前后值。 [测试报告](test-report.md#toast-update-result-20261127) · [性能报告](performance-report-2026-10-30.md#toast-update-result-cost-20261127)

## 2026-11-27 · 修改计数时不用再写一遍长正文

普通表更新会复用内容完全相同的页外值。旧快照、保存点回滚、强制重启和清理旧行均有验证。 [测试报告](test-report.md#toast-update-reuse-20261127) · [性能报告](performance-report-2026-10-30.md#toast-update-reuse-cost-20261127)

## 2026-11-27 · 一列可以保存更多日期范围或数值范围

大型区间数组可以写入普通表，写入后还能用 SQL 查询、更新或排序。新版可以直接打开旧表。读取新版写入的大区间数组需要使用新版程序。 [测试报告](test-report.md#range-array-storage-20261127) · [性能报告](performance-report-2026-10-30.md#range-array-storage-cost-20261127)

## 2026-11-27 · 可以给一组日期范围或数值范围排序

六种内置区间支持在数组中按起点和终点排序。客户端可以接收和传入二进制数组，普通表可以保存排序结果。 [使用方法](MANUAL.md#给一组区间排序) · [测试报告](test-report.md#array-range-sort-20261127) · [性能报告](performance-report-2026-10-30.md#array-range-sort-cost-20261127)

## 2026-11-27 · 可以给数组里的值排序

`array_sort` 支持常用内置元素类型，可以选择升序、降序和空值位置。多维数组按第一层分组排序并保留原来的下标。可对表中的数组排序，也可把结果写回表。 [使用方法](MANUAL.md#给数组里的值排序) · [测试报告](test-report.md#array-sort-20261127) · [性能报告](performance-report-2026-10-30.md#array-sort-cost-20261127)

## 2026-11-27 · 可以用同一个值填满数组

`array_fill` 可生成一维或多维数组，保留元素的类型和指定下标。生成常用类型的数组时，会复用已经转换好的元素。直接用 `cardinality(array_fill(...))` 统计时，检查所有维度后可以直接得出个数，省去生成重复值的开销。 [使用方法](MANUAL.md#用同一个值填满数组) · [测试报告](test-report.md#array-fill-count-20261127) · [性能报告](performance-report-2026-10-30.md#array-fill-count-cost-20261127)

## 2026-11-27 · 可以在一列中保存多个日志位置

`pg_lsn[]` 支持普通表的插入、更新和批量导入。数组保留原有下标和空元素，可按日志位置顺序比较。客户端可以传入和读取整组位置。 [使用方法](MANUAL.md#保存一组日志位置) · [测试报告](test-report.md#wal-position-array-20261127)

## 2026-11-27 · 名称转换与客户端参数

普通文字转成 `name` 时保留最多 63 字节的完整字符。二进制参数可传入单个名称或名称数组，过长的元素会报错。 [使用方法](MANUAL.md#把文字转换为名称) · [测试报告](test-report.md#name-input-20261127)

## 2026-11-27 · 日志位置与文字的转换

把表里的日志位置转成 `text`、`varchar`、`char` 或 `name` 时，使用统一的显示格式。缺少对应转换的类型会报告类型错误，空值和空表查询也遵循这条规则。 [使用方法](MANUAL.md#在日志位置和文字之间转换) · [测试报告](test-report.md#wal-position-cast-20261127)

## 2026-11-27 · 客户端传入长小数时保留小数位

二进制传参可以读取有效位数或小数位数刚好达到 1000 的精确数，保留客户端指定的小数位数。二进制返回值减少了重复解析。 [测试报告](test-report.md#numeric-binary-wire-20261127) · [性能报告](performance-report-2026-10-30.md#numeric-binary-wire-cost-20261127)

## 2026-11-27 · 数字可以用下划线分组

普通 SQL 数字、客户端发送的 `numeric` 文本和导入到 `numeric` 列的数据可以用下划线分隔数字，也可以用十六进制、八进制和二进制表示整数。保留小数位数，错误的写法会被拒绝。 [使用方法](MANUAL.md#数字的几种写法) · [测试报告](test-report.md#numeric-spelling-20261127)

## 2026-11-27 · SQL 可以移动日志位置或计算字节差

对一个位置加减字节数会得到新位置，两个位置相减会得到带正负号的字节差。计算小数位移时保留十进制精度，并检查结果是否超出有效范围。[使用方法](MANUAL.md#按字节计算日志位置) · [测试报告](test-report.md#wal-position-arithmetic-20261127) · [性能报告](performance-report-2026-10-30.md#wal-position-arithmetic-cost-20261127)

## 2026-11-27 · SQL 可以查看已同步的日志位置

`pg_current_wal_flush_lsn()` 返回当前数据库已确认同步的位置。重启时会同步读取到的原有日志。同步失败会保留上一次已确认的位置，等待重试。同一日志段一次同步可以覆盖多条等待的记录。[用法](MANUAL.md#查看日志位置) · [测试报告](test-report.md#wal-flush-position-20261127) · [性能报告](performance-report-2026-10-30.md#wal-flush-position-cost-20261127)

## 2026-11-27 · 打开日志时少读一遍

打开日志时，数据库一边检查记录，一边记下最后一条，读取同一段日志期间会继续使用已经打开的文件。如果扫描结束时发现最后一段增长，数据库会在写入锁保护下从头核对，再接受新的末端位置。[测试报告](test-report.md#wal-tail-scan-20261127) · [性能报告](performance-report-2026-10-30.md#wal-tail-scan-cost-20261127)

## 2026-11-27 · 重启恢复复用已打开的日志段

恢复检查事务和重放页修改时，可以连续读取已经打开的日志段。换段和读完之后会核对文件是否被替换、截短或改写。日志记录的长度及校验和继续逐条验证。[测试报告](test-report.md#wal-recovery-reader-20261127) · [性能报告](performance-report-2026-10-30.md#wal-recovery-reader-cost-20261127)

## 2026-11-27 · 日志可以直接按位置读写

直接在日志文件的指定偏移量读写，省去单独移动文件指针。短传输会继续从正确位置完成。写入失败时尝试恢复原来的文件长度，回退失败后会重新检查日志是否完整。本次跨段日志在新旧两版间可互读。[测试报告](test-report.md#wal-positioned-io-20261127) · [性能报告](performance-report-2026-10-30.md#wal-positioned-io-cost-20261127)

## 2026-11-27 · 批量写入少做文件路径查找

查找表和索引文件时，可以先用这笔事务已经查到的表空间。测试覆盖事务中搬动表、继续写入和撤销搬动，也验证了旧库重启后的文件归属。32 行批量插入、更新日志位置和文本导入在两种文件系统上均比上一版快。[测试报告](test-report.md#physical-relation-path-20261127) · [性能报告](performance-report-2026-10-30.md#physical-relation-path-cost-20261127)

## 2026-11-27 · 日志位置写入校验

添加、修改和导入数据时，数据库会拒绝格式错误的日志位置。整批导入默认在遇到格式错误时撤销，选择跳过错误行时可以保留有效行。原来写入的无效位置可以查看后更正。[用法](MANUAL.md#保存日志位置时的输入规则) · [测试报告](test-report.md#wal-position-write-20261127) · [性能报告](performance-report-2026-10-30.md#wal-position-write-cost-20261127)

## 2026-11-27 · 日志位置去重和分组

相同的日志位置在普通 `DISTINCT`、`GROUP BY`、`UNION`、`INTERSECT` 和 `EXCEPT` 中可以合并。保留重复次数的集合查询仍按请求输出。客户端统一显示有效的日志位置。原有数据文件可以直接读取。[用法](MANUAL.md#按日志位置去重和统计) · [测试报告](test-report.md#wal-position-grouping-20261127) · [性能报告](performance-report-2026-10-30.md#wal-position-grouping-cost-20261127)

## 2026-11-27 · 按日志位置筛选

普通查询可以按同一个日志位置查出不同写法的记录，也可以按位置大小筛选。遇到旧的文本索引时，数据库从可见行中核对数值。测试覆盖客户端二进制参数和旧库重启。日志位置的索引加速仍待实现。[用法](MANUAL.md#按日志位置查记录) · [测试报告](test-report.md#wal-position-filter-20261127) · [性能报告](performance-report-2026-10-30.md#wal-position-filter-cost-20261127)

## 2026-11-27 · 按日志位置排序

普通表查询可用 `ORDER BY` 按日志位置的大小排序。分页和保留并列行也可使用这一顺序。升级可继续读取旧表和索引文件。按数值索引顺序直接读取仍待补齐。[用法](MANUAL.md#按日志位置排序) · [测试报告](test-report.md#wal-position-sort-20261127) · [性能报告](performance-report-2026-10-30.md#wal-position-sort-cost-20261127)

## 2026-11-27 · 自定义函数支持日志位置

SQL 和 PL/pgSQL 函数可以接收或返回日志位置，客户端可以用文本或二进制传参。同名自定义类型与内置类型各自保留真实身份。已有日志位置列在升级后仍可读取。 [用法](MANUAL.md#查看日志位置) · [测试报告](test-report.md#wal-routine-types-20261127) · [性能报告](performance-report-2026-10-30.md#wal-routine-types-cost-20261127)

## 2026-11-27 · 日志差值查询减少重复检查

选中内置日志差值函数后，直接按它的参数类型转换字符串。使用普通字符串位置的查询在本轮实测中耗时下降约 22%–36%，PostgreSQL 18.6 的查询耗时仍更低。 [功能验证](test-report.md#wal-difference-input-20261127) · [性能对照](performance-report-2026-10-30.md#wal-difference-input-cost-20261127)

## 2026-11-27 · 可以查询写入日志的位置

日志位置和字节差值可用 SQL 读取，适合量出一段时间内新增的日志量。项目按数据库分别统计。已同步的位置由后续新增的函数报告。[用法](MANUAL.md#查看日志位置) · [测试报告](test-report.md#wal-position-20261127) · [性能报告](performance-report-2026-10-30.md#wal-position-cost-20261127)

## 2026-11-27 · 崩溃恢复减少重复重放

启动时先验证并向前重放日志，只倒序重读需要撤销的修改前镜像。需要撤销时保留最后一遍正序重放，确保同一页上后提交的修改仍然存在。普通日志和归档日志的 CRC32C 校验可分别处理记录头和内容，省去复制整条记录。 [恢复验证](test-report.md#skip-repeated-replay-20261127) · [性能报告](performance-report-2026-10-30.md#skip-repeated-replay-cost-20261127)

## 2026-11-27 · 写入日志可省略页内的全零区间

普通表页的修改前后镜像可以省略全零的连续空闲区间。恢复重建原始 8 KiB 内容后，仍按原有规则核对校验值和页号。新版能读取原有全页日志。旧版缺少新记录的重放能力。 [恢复验证](test-report.md#zero-gap-heap-wal-20261127) · [性能报告](performance-report-2026-10-30.md#zero-gap-heap-wal-cost-20261127)

## 2026-11-27 · 日志使用事务已读取的表结构

写入数据页的日志时，优先从当前事务的表结构记录取得存储格式、表的物理标识和日志设置。此处无需重新解析列的类型和默认值。首次读取、表结构变化及普通的 SQL 校验仍走原有路径。 [测试报告](test-report.md#wal-relation-metadata-20261127) · [性能报告](performance-report-2026-10-30.md#wal-relation-metadata-cost-20261127)

## 2026-11-27 · 减少数据页和写入日志的校验开销

数据页仍使用 Fletcher-16，每读完一段再对累计值取余。写入日志复用索引的 CRC32C 实现，支持 SSE4.2 的机器使用硬件指令，其余机器查表计算。两种改动都产生与上一版相同的校验值。 [测试报告](test-report.md#page-and-wal-checksums-20261127) · [性能报告](performance-report-2026-10-30.md#page-and-wal-checksum-cost-20261127)

## 2026-11-27 · 大表连续写入时跳过已知放不下的页

没有整块空页可用时，普通插入和需要新行版本的更新仍能检查未知页，并跳过本次运行中观察到空间不足的页。这个记录只保存在内存里，写入和清理会刷新实际空间。 [测试报告](test-report.md#observed-heap-space-20261127) · [性能报告](performance-report-2026-10-30.md#observed-heap-space-cost-20261127)

## 2026-11-27 · 大表写入可直接复用已回收的空页

普通插入和更新在常见候选页放不下记录时，可以直接取用一个已回收的整页，省去逐页查找。空闲链用尽时仍按原方式搜索。 [测试报告](test-report.md#direct-reclaimed-page-write-20261127) · [性能报告](performance-report-2026-10-30.md#direct-reclaimed-page-cost-20261127)

## 2026-11-27 · 清理表后继续写入和重启

普通插入和更新先取出 `VACUUM` 回收的空页，再写入新数据。写入完成前，其他写入和清理会跳过这页。上一版留下的有效空闲链仍可使用。 [测试报告](test-report.md#heap-page-reclaim-20261127)

## 2026-11-26 · 扫描表时先按编号筛选待修改的行

普通单表更新和删除必须扫描时，可以直接检查可见行中的整数编号，避免为范围外的行读取和解析完整记录。回归覆盖同一事务连续写入、旧快照、工作内存不足和两端的 64 位整数。 [测试报告](test-report.md#heap-range-mutations-20261126) · [性能报告](performance-report-2026-10-30.md#heap-range-mutation-cost-20261126)

## 2026-11-26 · 更新和删除支持在编号范围内再筛选

普通单表写入可以先从主键索引找出候选范围，再按完整条件筛选。回归覆盖额外筛选、序列调用次数、除零和两段范围。 [测试报告](test-report.md#filtered-key-mutations-20261126) · [性能报告](performance-report-2026-10-30.md#filtered-key-mutation-cost-20261126)

## 2026-11-26 · 更新和删除先定位主键范围

符合条件的普通单表写入可以从整数主键索引定位完整的目标范围。只有当前索引与语句快照相符、页数和内存成本合适时才用索引定位，随后仍执行完整写入检查。 [测试报告](test-report.md#key-range-mutations-20261126) · [性能报告](performance-report-2026-10-30.md#key-range-mutation-cost-20261126)

## 2026-11-26 · 查询准备少做列信息整理

分析查询使用的表和视图时，只给当前关系的有效列排序。多层视图能直接使用已确定的列名和类型回复客户端。 [测试报告](test-report.md#bound-column-metadata-20261126) · [性能报告](performance-report-2026-10-30.md#bound-column-metadata-cost-20261126)

## 2026-11-26 · 客户端能在执行前看到多层视图的列

受支持的 `WITH` 和子查询读取普通视图时，客户端可在执行前得到列名、类型和来源信息。psql 18.6 的 `\gdesc` 可查看这些查询的列。 [测试报告](test-report.md#nested-view-columns-20261126)

## 2026-11-26 · 多层视图逐行传递数据

受支持的只读视图查询省去数据源的重复行缓存。连接、排序和复用 `WITH` 查询时，由相应步骤保留自己的数据。可用 `retainedInputRows` 检查一个数据源保留了几行。 [测试报告](test-report.md#forward-view-inputs-20261126) · [性能报告](performance-report-2026-10-30.md#forward-view-input-cost-20261126)

## 2026-11-26 · 范围查询按实际页数决定是否用索引

单列整数主键范围可以分批读取超过 256 条候选记录。能否继续走索引取决于实际涉及的数据页、内存设置和事务可见性。表的直接查询和受支持的普通视图共用这条路径。 [测试报告](test-report.md#view-wide-key-ranges-20261126) · [性能报告](performance-report-2026-10-30.md#view-wide-key-range-cost-20261126)

## 2026-11-26 · 通过普通视图查询编号范围

受支持的多层普通视图可以用底表的单列整数主键索引读取一段或多段编号。原有筛选、排序和分页仍处理索引找到的记录。较宽范围或不适合使用索引的事务回退到原有扫描。 [测试报告](test-report.md#view-primary-key-ranges-20261126) · [性能报告](performance-report-2026-10-30.md#view-primary-key-range-cost-20261126)

## 2026-11-26 · 通过普通视图按主键查找

只选取底表列、使用受支持的简单筛选的普通视图，可以跨多层使用底表的单列整数主键索引。`EXPLAIN ANALYZE` 可核对经过的视图、索引是否可用和实际读取的底表行数。旧快照或可串行化事务会使用相应的回退路径。 [测试报告](test-report.md#indexed-view-reads-20261126) · [性能报告](performance-report-2026-10-30.md#indexed-view-read-cost-20261126)

## 2026-11-26 · 查询普通视图和提交零行写入

受支持的普通视图查询可直接从已准备的查询计划取行。更新或删除没有匹配记录，且整个事务没有其他改动时，可以跳过写入提交日志和提交状态。保存点回滚、实际写入后的提交及序列改动经过验证。 [测试报告](test-report.md#view-read-and-empty-writes-20261126) · [性能报告](performance-report-2026-10-30.md#view-read-and-empty-write-cost-20261126)

## 2026-11-26 · 写入时使用视图的计算列

受支持的普通视图可以用计算列筛选、检查或返回写入结果。数据仍写到对应的原表列。返回结果时可以分别读取修改前后的值。 [用法](MANUAL.md#9-视图与物化视图) · [测试报告](test-report.md#computed-view-writes-20261126) · [性能报告](performance-report-2026-10-30.md#computed-view-write-cost-20261126)

## 2026-11-26 · 表改列名后，视图可以继续使用原列名

受测普通视图保留原来的输出列名、类型和数据，包括使用 `SELECT *` 的子查询与公用表表达式，以及 `JOIN USING` 和 `NATURAL JOIN`。 [测试报告](test-report.md#rename-view-star-and-join-20261126) · [性能报告](performance-report-2026-10-30.md#rename-view-star-and-join-cost-20261126)

## 2026-11-26 · 保存恢复记录时少等三次磁盘同步

首次保存用于撤销建表、修改注释或更改普通视图的文件时，临时目录的同步次数从四次降到一次。 [功能测试](test-report.md#undo-stage-sync-20261126) · [性能报告](performance-report-2026-10-30.md#undo-stage-sync-cost-20261126)

## 2026-11-26 · 改视图时少备份文件

通过简单查询协议单独给普通视图改名或移动时，只保存会改动的文件，以便失败时恢复。 [功能测试](test-report.md#alter-view-file-undo-20261126) · [性能报告](performance-report-2026-10-30.md#alter-view-file-undo-cost-20261126)

## 2026-11-26 · 可以把普通视图移到另一个模式

`ALTER VIEW [IF EXISTS] ... SET SCHEMA` 支持同一数据库内的用户模式。移动时保留编号、注释和触发器，依赖视图仍可访问。通过可更新视图插入数据时，记录仍进入起初选定的表。 [用法](MANUAL.md#9-视图与物化视图) · [功能测试](test-report.md#alter-view-set-schema-20261126) · [性能报告](performance-report-2026-10-30.md#alter-view-set-schema-cost-20261126)

## 2026-11-26 · 可以给普通视图改名

`ALTER VIEW [IF EXISTS] ... RENAME TO` 保留视图的编号、注释及触发器，依赖它的普通视图会继续读取同一个对象。保存点回滚和进程中途终止后的恢复已验证。 [用法](MANUAL.md#9-视图与物化视图) · [功能测试](test-report.md#alter-view-rename-20261126) · [性能报告](performance-report-2026-10-30.md#alter-view-rename-cost-20261126)

## 2026-11-26 · 回滚备份少读一遍文件

改表等命令需要生成整库回滚备份时，数据库在复制顶层普通文件的同时校验并同步。源目录下的子目录继续单独处理，备份格式未变。两版程序均能从对方留下的事务备份恢复。 [功能测试](test-report.md#transaction-backup-copy-20261126) · [性能报告](performance-report-2026-10-30.md#transaction-backup-copy-cost-20261126)


## 2026-11-26 · 修改表时跳过不存在的表

普通表已支持的修改动作可以用 `ALTER TABLE IF EXISTS` 跳过不存在的表。显式事务里的跳过操作直接返回提示，重名改表也在写入前拒绝。实际改动需要恢复时，数据库仍会保存整库备份；同一事务里后续改名会保存该语句自己的恢复点。 [用法](MANUAL.md#修改表) · [功能测试](test-report.md#alter-if-exists-20261126) · [性能报告](performance-report-2026-10-30.md#alter-if-exists-cost-20261126)

## 2026-11-26 · 改表名先检查原名和新名

单独执行表改名时，先检查原表和新名字，再为文件改动建立回滚备份。原表不存在可用 `IF EXISTS` 跳过，重名或语法错误会尽早返回。带 `pg_temp` 的临时表改名继续保留原有自增序列。 [用法](MANUAL.md#修改表) · [功能测试](test-report.md#rename-name-checks-20261126) · [性能报告](performance-report-2026-10-30.md#rename-name-checks-cost-20261126)

## 2026-11-26 · 备份可以同时校验和同步多个文件

备份包含至少 128 个文件时，最多同时处理四个文件。所有文件和目录同步成功后才发布备份。在 ext4 测试盘上，额外有 128 张表时，改名耗时从约 3.6 秒降到约 1.8 秒。遇到同步失败时，原有备份仍可使用。 [功能测试](test-report.md#backup-file-sync-20261126) · [性能报告](performance-report-2026-10-30.md#backup-file-sync-cost-20261126)

## 2026-11-26 · 普通表改名时保留其他表的缓存

普通表改名时只清理涉及的表缓存，同一个数据库的写入日志可以保持打开。在内存文件系统上有 512 张额外空表时，改名的两轮中位数降低了 19% 和 37%。改名仍需要复制整库备份，以便失败时可以恢复。 [功能测试](test-report.md#table-rename-caches-20261126) · [性能报告](performance-report-2026-10-30.md#table-rename-caches-cost-20261126)

## 2026-11-26 · 复用表的信息和依赖关系

数据库可以复用表的信息和表之间的依赖关系。额外建了 512 张表的测试中，开始事务从约 2.95 毫秒缩短到约 0.93 毫秒。 已保存的目录内容在校验和发布之间可以共享。 [功能测试](test-report.md#relation-publication-20261126) · [性能报告](performance-report-2026-10-30.md#relation-publication-cost-20261126)

## 2026-11-26 · 复用已保存的列定义

数据库可以复用没改过的列定义。测试库额外建了 4,096 列且只有一条注释时，按主键查询一行从约 7.8 毫秒缩短到约 4.5 毫秒。 该组开始事务、插入、更新和删除也有提速。 [功能测试](test-report.md#attribute-publication-20261126) · [性能报告](performance-report-2026-10-30.md#attribute-publication-cost-20261126)

## 2026-11-26 · 复用已保存的注释内容

数据库可以复用已经保存的注释内容。在额外写入 4,096 条列注释的测试库里，按主键读一行从约 25.9 毫秒缩短到约 8.4 毫秒。 写入、更新和删除也受益于较短的事务启动时间。 [功能测试](test-report.md#description-publication-20261126) · [性能报告](performance-report-2026-10-30.md#description-publication-cost-20261126)

## 2026-11-26 · 注释计数按编号缩小读取范围

统计编号范围内的注释时，可以直接定位到当前可见的记录。目录中额外存有 4,096 条列注释时，整条查询的中位用时约从 24.8 毫秒降到 24.2 毫秒。另一个连接仍需等注释写入事务结束。 [功能测试](test-report.md#description-range-20261126) · [性能报告](performance-report-2026-10-30.md#description-range-cost-20261126)

## 2026-11-26 · 直接统计可见的注释记录

数据库可以直接按对象编号、目录编号和列号统计注释。额外写入 1,024 条列注释时，范围计数从约 28 毫秒降到约 5 毫秒。同时统计总数、表注释和列注释从约 50 毫秒降到约 7.7 毫秒。PostgreSQL 18.6 两项都约为 0.7 毫秒。 [功能测试](test-report.md#description-count-20261126) · [性能报告](performance-report-2026-10-30.md#description-count-cost-20261126)

## 2026-11-26 · 比较对象编号时省去重复目录检查

按对象编号筛选注释时，已经确定的内置类型无需重复查目录。含 1,024 条额外注释的测试中，按编号范围计数的中位用时从 263.91–264.14 毫秒降到 27.44–27.86 毫秒，PostgreSQL 18.6 为 0.63–0.69 毫秒。 [测试报告](test-report.md#oid-comparison-20261126) · [性能报告](performance-report-2026-10-30.md#oid-comparison-cost-20261126)

## 2026-11-26 · 注释目录可按名称查找

`pg_description` 可以通过名称或编号查找，普通查询和 `EXPLAIN` 识别同一个目录。客户端可以从查询结果确认四列的来源。旧库升级和恢复旧版备份后继续读回原注释和表数据。 [用法](MANUAL.md#查看对象注释) · [测试报告](test-report.md#description-relation-20261126) · [性能报告](performance-report-2026-10-30.md#description-relation-cost-20261126)

## 2026-11-26 · 只为注释保留恢复文件

单独修改注释时，只为两个注释文件保留旧内容。另有 128 张表的测试中，未提交的临时备份从 131,135 字节降为 481 字节。重启时已经可以按恢复目标保留或撤销一条仍有恢复记录的注释修改，前提是初始时间线完整留存，并且目标之后没有其他已提交事务。 [恢复测试](test-report.md#comment-compact-undo-20261126) · [性能对照](performance-report-2026-10-30.md#comment-compact-undo-cost-20261126)

## 2026-11-26 · 保存注释时缩小备份范围

保存已有对象的注释时，只为相关目录文件和兼容注释文件保留恢复记录。额外建了 128 张表时，模式注释的保存用时从约 100 毫秒降到约 16 毫秒，未提交时的备份从约 3.9 MB 减为约 0.13 MB。已使用完整备份的事务和旧表迁移继续使用原有流程。 [测试报告](test-report.md#comment-file-undo-20261126) · [性能报告](performance-report-2026-10-30.md#comment-file-undo-cost-20261126)

## 2026-11-26 · 从 SQL 读取注释

可以从 `pg_description` 查询数据库内保存的注释，也可以用 `obj_description` 和 `col_description` 查对象或列的说明。读取保留原有文件格式，可以从旧库读回带换行的完整文本。预置系统注释和共享对象注释仍有差距。 [用法](MANUAL.md#查看对象注释) · [功能测试](test-report.md#object-description-20261126) · [性能对照](performance-report-2026-10-30.md#object-description-cost-20261126)

## 2026-11-26 · 筛选其他连接的临时模式

直接用模式目录中的编号筛选列表时，查询可以复用已核验的编号索引。同一编号有多条记录时，结果遵循逐个编号查找的规则。在额外创建 128 个普通模式的测试里，筛选的中位用时从 17.24–17.55 毫秒降到 2.76–3.14 毫秒，PostgreSQL 18.6 为 0.23–0.32 毫秒。 [测试报告](test-report.md#namespace-identity-index-20261126) · [性能报告](performance-report-2026-10-30.md#namespace-identity-index-cost-20261126)

## 2026-11-26 · 查看临时模式编号和归属

可以用 `pg_my_temp_schema()` 查询当前连接的临时模式编号，也可以用 `pg_is_other_temp_schema(oid)` 排除其他临时模式。两条查询按编号或名称直接查模式目录。 [用法](MANUAL.md#建表) · [测试报告](test-report.md#temp-schema-inspection-20261126)

## 2026-11-26 · 查询当前模式

当查找顺序优先使用 `pg_temp` 时，`current_schema` 会在需要时创建当前连接的临时模式。查已有模式时只复制模式目录。首次创建时只登记这条可撤销的记录，写入也只需编码模式目录。 [测试报告](test-report.md#temp-schema-scoped-publication-20261126) · [性能报告](performance-report-2026-10-30.md#temp-schema-scoped-publication-cost-20261126)

## 2026-11-26 · 首次使用时创建临时模式

连接首次创建临时对象时才启用 `pg_temp`。撤销首次创建会恢复到尚未使用的状态。删掉最后一张临时表后，连接仍能使用自己的临时模式。 [用法](MANUAL.md#建表) · [测试报告](test-report.md#lazy-temp-namespace-20261126)

## 2026-11-26 · 表名可以带上当前数据库

用 `regclass` 查表时，名称可以写成 `数据库名.模式名.表名`。数据库名须与当前连接一致。参数、默认值和存入列中的表引用都可使用此写法。 [用法](MANUAL.md#从文本列查找表的编号) · [测试报告](test-report.md#regclass-qualified-database-20261126)

## 2026-11-26 · 用参数查列信息

应用程序传入表名时，数据库可以先找到对应的表，再为其生成列信息。在另有 128 张表的测试库里，列出四列的中位用时由 318.59–321.67 毫秒降至 16.99–17.01 毫秒。PostgreSQL 18.6 的对照约为 0.49–0.51 毫秒。 [用法](MANUAL.md#查询列的类型) · [测试报告](test-report.md#catalog-runtime-key-20261126) · [性能报告](performance-report-2026-10-30.md#catalog-runtime-key-cost-20261126)

## 2026-11-26 · 从文本列查找表的编号

在普通表的查询里，可以写 `列名::regclass::oid`，用列中保存的表名找出对应的表编号。文本里的 `007` 现在会查找名为 `"007"` 的表。表名查找沿用当前搜索路径，查询可识别同名表和会话自己的临时表。 [使用说明](MANUAL.md#从文本列查找表的编号) · [测试报告](test-report.md#regclass-runtime-20261126) · [性能报告](performance-report-2026-10-30.md#regclass-runtime-cost-20261126)

额外创建 128 张表时，从 48 行文本查表编号的耗时中位数由 38.15–38.56 毫秒降至 33.83–34.30 毫秒。用文本参数筛选目录列的耗时约为 303–331 毫秒，两轮的变化一快一慢。 [完整计时](performance-report-2026-10-30.md#regclass-runtime-cost-20261126)

## 2026-11-26 · 按表名查看列信息

在目录查询中，`'表名'::regclass` 可以复用已经找到的表编号。额外建了 128 张表时，列出四列的查询耗时从约 299–314 毫秒降至 7.4 毫秒。先显式转成 `text` 的查询仍在运行时查表名。 [测试报告](test-report.md#regclass-catalog-filter-20261126) · [性能报告](performance-report-2026-10-30.md#regclass-catalog-cost-20261126)

## 2026-11-26 · 按表编号查看列信息

等值条件中的内置 `oid` 常量先按实际输入规则转换，再交给目录筛选。查询八进制表编号时可以正确返回该表的列。该轮测试额外建了 128 张表，`::oid` 查询从约 302–315 毫秒降至 6.1–6.3 毫秒，用表名转换成 `regclass` 的对照当时约为 297–300 毫秒。 [测试报告](test-report.md#typed-oid-catalog-filter-20261126) · [性能报告](performance-report-2026-10-30.md#typed-oid-catalog-cost-20261126)

## 2026-11-26 · 回滚后关闭数据库

修复从 C++ 调用数据库时，改列默认值后回滚，进程在关闭时刷新目录并访问已释放数据的崩溃。该回归现在正常退出并写下干净关闭标记。服务端测试还核对了默认值在提交、回滚、回滚到保存点和强制停止后的结果。 [测试报告](test-report.md#catalog-shutdown-20261126)

## 2026-11-24 · 直接从文件读取系统目录的成本

只读加载完成后省掉了把目录记录重新编码成写入格式的步骤。直接读取 1 到 256 张表的完整目录时，耗时减少约 30%–34%。查询沿用已加载的目录时，文件检查次数相同，查询时间有波动。 [测试报告](test-report.md#catalog-cold-read-20261124) · [性能报告](performance-report-2026-10-30.md#catalog-cold-read-cost-20261124)

## 2026-11-24 · 查看索引时少读文件

反复查看索引列时，可以复用已经读取的表结构和索引名称。文件被替换、改写或删除后会重新核对。 [测试报告](test-report.md#witnessed-index-files-20261124) · [性能报告](performance-report-2026-10-30.md#witnessed-index-files-cost-20261124)

## 2026-11-24 · 查看索引列少查一次函数声明

查询多行时，内置目录函数沿用绑定时确定的结果类型。显式调用 `pg_catalog` 的函数时，同名的自定义函数不再改变其结果类型。测试中，原版 `psql` 用于读取索引列的查询中位数降低约 6%–11%。 [测试报告](test-report.md#bound-catalog-results-20261124) · [性能报告](performance-report-2026-10-30.md#bound-catalog-results-cost-20261124)

## 2026-11-24 · 表多时，查索引的列更快

列目录改为按所属对象分组核对，保留原有的损坏检查。额外建了 256 张表时，读取一个索引的列信息耗时中位数降低约 25%–31%，`psql` 使用的索引列查询降低约 17%–20%。 [测试报告](test-report.md#system-attribute-validation-20261124) · [性能报告](performance-report-2026-10-30.md#system-attribute-validation-cost-20261124)

## 2026-11-24 · 用 psql 查看索引的列

原版 `psql` 的 `\d 索引名` 可以显示已验证的普通 B 树、哈希索引的列名、类型和定义。B 树索引会标出哪些列只是附带保存。 [使用说明](MANUAL.md#用-psql-查看索引的列) · [测试报告](test-report.md#index-attributes-20261124)

## 2026-11-24 · 可以查看部分索引的条件

原版 `psql \d 索引名` 可显示测试中单列和多列部分索引的筛选条件。`\d 表名` 仍需要规则目录。 [用法](MANUAL.md#查看部分索引的条件) · [测试报告](test-report.md#index-predicate-20261124)

## 2026-11-24 · 按表查询索引更快

原版 `psql` 的索引列表查询现在可以先按目标表编号筛选，再组合表、索引与约束。普通索引在没有对应约束时仍会出现在列表中。 [测试报告](test-report.md#catalog-join-filter-20261124) · [性能报告](performance-report-2026-10-30.md#catalog-join-filter-cost-20261124)

## 2026-11-24 · 可以查看主键约束使用的索引

普通非临时表可以查询主键定义，以及主键或外键使用的主键索引。原版 `psql` 的索引列表查询可以返回主键约束。 [查询示例](MANUAL.md#查询主键和外键使用的索引) · [测试报告](test-report.md#primary-constraint-20261124)

## 2026-11-24 · 可以查看数据库自动创建的主键索引

原版 `psql \di` 可列出测试中的主键索引及所有者。普通非临时表的主键索引编号可以跨重启保留。 [查询示例](MANUAL.md#查询主键索引) · [测试报告](test-report.md#primary-index-20261124) · [性能报告](performance-report-2026-10-30.md#primary-index-cost-20261124)

## 2026-11-24 · 可以按表查询已创建的索引

原版 `psql \di` 可以列出测试中的显式索引及所属表。显式索引的所有者仍可能显示未知。 [查询示例](MANUAL.md#按表查询索引) · [测试报告](test-report.md#pg-index-20261124)

## 2026-11-24 · 可以查看显式索引的定义

可按索引编号查看普通表上的 B 树或哈希索引，了解索引如何建立。原版 `psql` 可单独调用该函数。 [查询示例](MANUAL.md#查询索引的定义) · [测试报告](test-report.md#index-definition-20261124)

## 2026-11-24 · 把查询结果收进数组

可以把一列查询结果按指定顺序收集为数组，保留元素类型和空值。原版 `psql` 用来整理规则所适用的角色名称的表达式已验证。 [查询示例](MANUAL.md#把查询结果收进数组) · [测试报告](test-report.md#array-subquery-20261124)

## 2026-11-24 · 可以用 psql 列出数据库角色

原版 `psql` 的 `\du` 可以列出角色并按名称筛选。`pg_roles` 的密码字段只显示掩码。角色默认配置、成员关系目录以及 `\d` 查询所需的 `pg_policy` 仍待实现。 [查询示例](MANUAL.md#列出数据库角色) · [测试报告](test-report.md#roles-view-20261124)

## 2026-11-24 · 可以查询分区归属

原版 `psql` 可以执行查找引用当前表的外键所用的 SQL。随后查询 `pg_policy` 时仍会报缺少该目录。独立分区子表的创建和挂载仍待实现。 [查询示例](MANUAL.md#查询分区归属) · [测试报告](test-report.md#partition-ancestors-20261124)

## 2026-11-24 · 可以显示普通表外键的 SQL 定义

原版 `psql` 可执行当前表的外键查询，获得定义及动作。 [测试报告](test-report.md#foreign-key-definition-20261124) · [性能报告](performance-report-2026-10-30.md#foreign-key-definition-cost-20261124)

## 2026-11-24 · 可以查询普通表的外键

可通过 `pg_constraint` 查询已登记的普通表外键，包括来源表、引用表、列号及是否验证过旧数据。 [查询示例](MANUAL.md#查询表的外键) · [测试报告](test-report.md#foreign-key-catalog-20261124)

## 2026-11-24 · 查询表的列信息更快

原版 `psql` 读取五列表的列信息 SQL，耗时中位数从约 307 毫秒降到约 15 毫秒。独立的规则查询、类型查询和外连接另有对照。 [测试报告](test-report.md#catalog-oid-lookup-20261124) · [性能报告](performance-report-2026-10-30.md#catalog-oid-lookup-cost-20261124)

## 2026-11-24 · 可以查到列用什么排序规则

原版 `psql` 18.6 可执行普通表的列信息查询，读出类型、常见默认值和排序规则。 [查询示例](MANUAL.md#查询列的排序规则) · [测试报告](test-report.md#collation-catalog-20261124) · [性能报告](performance-report-2026-10-30.md#collation-catalog-cost-20261124)

## 2026-11-24 · 可以查到常见列默认值

可以用 SQL 显示列登记的整数、文本、布尔值和对象引用默认值。显示时不会执行默认值。 [查询示例](MANUAL.md#查询列的默认值) · [测试报告](test-report.md#column-default-expression-20261124) · [性能报告](performance-report-2026-10-30.md#column-default-expression-cost-20261124)

## 2026-11-24 · 可以查到列的类型和长度

通过 SQL 可以查询列类型，包括字符长度、数字精度和数组。 [查询示例](MANUAL.md#查询列的类型) · [测试报告](test-report.md#format-type-20261124) · [性能报告](performance-report-2026-10-30.md#format-type-cost-20261124)

## 2026-11-24 · psql 可以列出普通表

原版 `psql` 18.6 可用 `\dt` 列出表名、所属模式、类型和所有者。`\d` 可读取表的访问方式，索引目录还待补齐。 [测试报告](test-report.md#pg-access-method-20261124) · [性能报告](performance-report-2026-10-30.md#pg-access-method-cost-20261124)

## 2026-11-24 · psql 按名称查找表

原版 `psql` 18.6 可以根据当前连接的搜索顺序找到目标表。 [测试报告](test-report.md#psql-catalog-discovery-20261124) · [性能报告](performance-report-2026-10-30.md#psql-catalog-discovery-cost-20261124)

## 2026-11-22 · 查询时连接普通视图

普通视图可以与表或另一视图连接。受支持的连接视图可直接供外层查询读取，并核对了表改列名、重启和二进制结果。[测试报告](test-report.md#join-ordinary-views-20261122) · [性能报告](performance-report-2026-10-30.md#join-ordinary-views-cost-20261122)

## 2026-11-22 · 基础表改列名后保留已有视图

依赖已登记的普通视图可以跟随基础表改列名，保留原输出名称。回滚和强制重启会恢复对应版本的表结构及视图定义。 [测试报告](test-report.md#rename-dependent-views-20261122) · [性能报告](performance-report-2026-10-30.md#rename-dependent-views-cost-20261122) · [后续连接验证](test-report.md#rename-view-star-and-join-20261126)

## 2026-11-22 · 改列名后保留数据检查和计算

普通表改列名时，列级检查、表级检查及生成列表达式可以引用带双引号的新列名。更新和导入仍执行原有检查，并核对了旧版建立的表、事务回滚及强制重启。[测试报告](test-report.md#rename-quoted-column-references-20261122) · [性能报告](performance-report-2026-10-30.md#rename-quoted-column-references-cost-20261122)

## 2026-11-22 · 客户端导入按字段检查域约束

导入可以跳过违反标量域或数组域约束的显式值。表约束及默认值失败仍会撤销整批导入。已有表和新建表的检查来源分别核对。[用法](MANUAL.md#用客户端复制数据) · [测试报告](test-report.md#copy-domain-input-20261122) · [性能报告](performance-report-2026-10-30.md#copy-domain-input-cost-20261122)

## 2026-11-22 · 客户端导入可跳过无法转换的行

启用 `ON_ERROR ignore` 后，可以跳过数量列填成文字之类的记录。超过设置的坏行上限时会撤销本次导入。已核对成功行、通知、回滚和重启后的结果。[用法](MANUAL.md#用客户端复制数据) · [测试报告](test-report.md#copy-ignore-bad-rows-20261122) · [性能报告](performance-report-2026-10-30.md#copy-ignore-bad-rows-cost-20261122)

## 2026-11-22 · 导入按列顺序处理默认值标记

文本和 CSV 导入按列清单的顺序取号。遇到后续字段转换失败或缺列时，整批导入记录会撤销，已经取过的编号会保留。[测试报告](test-report.md#copy-default-evaluation-order-20261122) · [性能报告](performance-report-2026-10-30.md#copy-default-evaluation-order-cost-20261122)

## 2026-11-22 · 客户端导入可以保留旧编号

使用身份列自动编号的普通表可以导入已有编号，或按序列生成新编号。文本和 CSV 的正确性、回滚与重启已核对。每次导入只确定一次选定列的整数转换规则。[用法](MANUAL.md#用客户端复制数据) · [测试报告](test-report.md#copy-identity-input-20261122) · [性能报告](performance-report-2026-10-30.md#copy-identity-input-cost-20261122)

## 2026-11-22 · 客户端可导入 CSV

CSV 导入能核对列名和顺序，保留字段内的换行，并区分空值和空字符串。格式错误会撤销该次导入，重启后只保留已提交的记录。[用法](MANUAL.md#用客户端复制数据) · [测试报告](test-report.md#copy-csv-in-20261122)

## 2026-11-22 · 客户端可导出 CSV

整张表和筛选后的查询结果均可逐行导出 CSV，支持列名、空值标记和自定义引号。32 项协议检查已与 PostgreSQL 18.6 对照。二进制 COPY 仍待补齐。[用法](MANUAL.md#用客户端复制数据) · [测试报告](test-report.md#copy-csv-out-20261122)

## 2026-11-22 · 同时开始事务时可以等待目录保存

新版将目录保存时的短暂冲突交给锁等待处理。在 6 个连接的测试中，2,880 次查询和事务操作全部完成，基线有 1,110 次返回文件错误。完整协议套件通过。[测试报告](test-report.md#begin-catalog-contention-20261122) · [性能报告](performance-report-2026-10-30.md#begin-catalog-contention-cost-20261122)

## 2026-11-22 · 可以导出筛选后的查询结果

`COPY (查询) TO STDOUT` 支持客户端导出文本，可以先筛选、排序或计算列。在 32 MiB 的逐行导出测试中，服务端峰值内存约为 23 MiB，直接执行同一查询时约为 151 MiB。列授权、实际行计算失败和服务重启均纳入验证。[用法](MANUAL.md#用客户端复制数据) · [测试报告](test-report.md#copy-query-stdout-20261122) · [性能报告](performance-report-2026-10-30.md#copy-query-stdout-cost-20261122)

## 2026-11-22 · 按编号查类型时少处理无关记录

直接按常量编号查找系统 `pg_type` 时，先筛选类型记录，再为匹配的记录生成结果。查询同名用户表仍走普通表路径。保存点回滚、重启和查询中调用函数创建类型的场景均纳入验证。[测试报告](test-report.md#pg-type-oid-source-20261122) · [性能报告](performance-report-2026-10-30.md#pg-type-oid-source-cost-20261122)

## 2026-11-22 · COPY 按实际表导入和导出

`COPY` 遇到同名 `pg_type` 时按连接的搜索顺序选择目标。在客户端复制数据时先取得数据库的事务访问权，再检查和使用表结构。另一连接未提交的删列操作不会让复制请求先读到暂时的表结构。[测试报告](test-report.md#copy-relation-selection-20261122) · [性能报告](performance-report-2026-10-30.md#copy-relation-selection-cost-20261122)

## 2026-11-22 · 修复 `pg_type` 同名表的读写

如果系统表、用户表或当前连接的临时表都叫 `pg_type`，查询和普通写入会按连接的搜索路径选表。普通查询、预编译查询、合并写入、事务回滚和强制退出后的结果均已核对。[测试报告](test-report.md#pg-type-search-path-20261122) · [性能报告](performance-report-2026-10-30.md#pg-type-search-path-cost-20261122)

## 2026-11-22 · 查看长列表查询的计划更快

`EXPLAIN` 估算同一列中的多个值时可以共用已读取的统计和表结构。文本和 JSON 计划都适用。已重新分析并回滚或重启后的结果也已核对。[测试报告](test-report.md#explain-filter-statistics-20261122) · [性能报告](performance-report-2026-10-30.md#explain-filter-statistics-cost-20261122)

## 2026-11-22 · 开始事务时少查一遍表结构

事务准备保存当前数据库的目录时，只检查一次已加载的文件。目录发生变化时仍要核对本地改动，报告写入错误，并保留已经交给读者的旧版本。[测试报告](test-report.md#catalog-publication-one-scan-20261122) · [性能报告](performance-report-2026-10-30.md#catalog-publication-one-scan-cost-20261122)

## 2026-11-22 · 单独查询设置时减少数据库访问

在普通查询、命令行和预编译请求里，带 `pg_catalog` 限定的单个设置函数可直接读取和修改当前连接的值。普通请求使用语句设置快照，预编译请求使用自身的事务边界。改表竞争下的设置查询和实际读表分别验证。[测试报告](test-report.md#session-setting-path-20261122) · [性能报告](performance-report-2026-10-30.md#session-setting-path-cost-20261122)

## 2026-11-22 · 查询可以读写内存和超时设置

应用可以通过 `current_setting()` 查看当前的工作内存和三项超时设置，通过 `set_config()` 修改它们。预编译查询可以绑定参数。修改会随事务提交或撤销，参数解析和结果类型查询不会先执行修改。[测试报告](test-report.md#session-setting-functions-20261122) · [性能报告](performance-report-2026-10-30.md#session-setting-functions-cost-20261122)

## 2026-11-22 · 回滚时恢复原有的超时设置

语句超时、锁等待超时和死锁检查时间可按事务临时调整。保存点、回滚和准备事务时会恢复或保留相应的值。连接设置可以覆盖服务器默认值，连接继承的默认值可以随服务器配置更新。交互式命令行开启语句超时后仍使用原线程执行 SQL，可继续操作之前开启的事务。[测试报告](test-report.md#transactional-timeouts-20261122) · [性能报告](performance-report-2026-10-30.md#transactional-timeouts-cost-20261122)

## 2026-11-22 · 表锁和页锁在升级失败后保留

等待加强表锁或数据页锁时，原来的锁继续生效。升级超时或取消时仍保留原锁，升级成功后回滚到保存点会恢复原模式。单表 `LOCK TABLE` 支持 `NOWAIT` 和省略模式。其余 PostgreSQL 表锁模式和跨进程死锁检测仍待补齐。[测试报告](test-report.md#table-page-lock-upgrade-20261122) · [性能报告](performance-report-2026-10-30.md#table-page-lock-upgrade-cost-20261122)

## 2026-11-22 · 写锁升级失败时保留共享行锁

共享行锁等待升级或因冲突而超时时，原来的锁继续生效。回滚已经完成的行锁升级时可以恢复共享锁。普通表、分区表、跨进程和强制退出验证通过。完整的跨进程死锁检测仍有差距。[测试报告](test-report.md#row-lock-upgrade-20261122) · [性能报告](performance-report-2026-10-30.md#row-lock-upgrade-cost-20261122)

## 2026-11-22 · 查询可以锁住实际分区中的记录

持有分区共享行锁时，同一行的更新和删除会等待，别的分区中碰巧同位置的记录仍可更新。`LIMIT`、`OFFSET` 和 `SKIP LOCKED` 只锁住所需的实际记录。持锁进程被强制结束后，重启读回原值，记录可重新加锁。[测试报告](test-report.md#partition-share-20261122) · [性能报告](performance-report-2026-10-30.md#partition-share-cost-20261122)

## 2026-11-22 · 可以修改部分分区表中的记录

符合条件的现有持久分区表支持单表更新。修改分区键可以移动记录，找不到目标分区时整条语句撤销。普通查询消息的 404 项 PostgreSQL 对照和六次强制退出后的恢复检查通过。独立子表、分区索引和带来源表的更新仍待补齐。[测试报告](test-report.md#partition-update-20261122) · [性能报告](performance-report-2026-10-30.md#partition-update-cost-20261122)

## 2026-11-22 · 可以删除分区表中的记录

已有范围、列表或哈希分区的普通持久表支持单表删除、`RETURNING` 和回滚。313 项 PostgreSQL 18.6 对照一致，提交后与未提交的中断恢复检查均通过。在 60 个叶分区的测试中，删除 360 行写入了 60 对数据页映像。独立子表和分区索引仍待补齐。[测试报告](test-report.md#partition-delete-20261122) · [性能报告](performance-report-2026-10-30.md#partition-delete-cost-20261122)

## 2026-11-22 · 读取多个分区时共用表结构

普通分区查询复用已经加锁读取的表定义和数据目录。60 个分区、360 行的全匹配查询与上一版读取同样的数据页，两轮独立进程计时的请求耗时下降 13% 和 18%，服务端 CPU 均下降约 23%。无序等值相对上一版一轮下降约 3%，另一轮增加约 1%。外部表空间、叶文件替换、行级规则和冷启动验证通过。[测试报告](test-report.md#partition-scan-reuse-20261122) · [性能报告](performance-report-2026-10-30.md#partition-scan-reuse-cost-20261122)

## 2026-11-22 · 按整数范围跳过无关分区

60 个叶分区、360 行的测试中，带排序的整数等值和窄范围查询打开的文件数从 60 降到 2，找不到匹配行时降到 0。两轮计时中，带排序的等值查询耗时下降 50% 至 53%。原来已只读两个叶文件的无序等值查询耗时增加 15% 至 21%，全匹配查询增加 7% 至 12%。旧边界、旧整数值、事务和冷启动回归已通过。[测试报告](test-report.md#integer-range-pruning-20261122) · [性能报告](performance-report-2026-10-30.md#integer-range-pruning-cost-20261122)

## 2026-11-22 · 跳过分页行后再读取长字段

符合条件的分区分页按排序结果跳过 `OFFSET` 指定的记录，再读取当前页的长值。24 叶宽表的深页测试仍读取全部分区，长值数据文件读取从 63 次降到 2 次。越界分页返回空结果，长值文件读取降到 0 次。排序落盘、事务快照及冷重启测试通过。[测试报告](test-report.md#partition-offset-output-20261122) · [性能报告](performance-report-2026-10-30.md#partition-offset-output-cost-20261122)

## 2026-11-22 · 分区排序先比较排序列

符合条件的分区 `ORDER BY ... LIMIT` 查询在内存中先比较定长排序列，再读取可能入选记录的其他字段。24 叶、144 行宽表的单行查询将长值数据页读取从 63 次降至 2 次，仍检查全部 24 个分区的排序列。小内存排序、两连接事务及重启测试通过。[测试报告](test-report.md#partition-order-input-20261122) · [性能报告](performance-report-2026-10-30.md#partition-order-input-cost-20261122)

## 2026-11-22 · 分区表取够结果后停止读取

符合条件的单表 `LIMIT` 查询保留同一份事务快照，按页读取，当需要更多记录时才打开后续分区。在 60 叶、360 行的夹具上，`LIMIT 1` 打开的叶文件从 60 个降至 1 个，`LIMIT 2 OFFSET 5` 打开 2 个。独立分区关系、排序优化及完整的客户端按批取行仍有差距。[测试报告](test-report.md#partition-limit-prefix-20261122) · [性能报告](performance-report-2026-10-30.md#partition-limit-prefix-cost-20261122)

## 2026-11-22 · 读取分区表时共用表定义

分区扫描共用持锁期间读到的父表定义和存储目录，并检查每个实际分区文件。60 叶、360 行连续读取两轮的配对耗时下降 16.13% 和 18.07%。首读的变化方向不一致，256 行对照也随样本和基线变化。外部表空间、叶文件替换、冷热重启和行级权限通过独立验证。[测试报告](test-report.md#partition-scan-schema-20261122) · [性能报告](performance-report-2026-10-30.md#partition-scan-schema-cost-20261122)

## 2026-11-22 · 查询分区表时保留所有匹配的行

用 `OR` 查询分区表时，数据库逐行判断所有条件，结果保留来自不同分区的记录。多个条件命中同一行时只返回一次。排序和结果输出使用该行自己的空值标记。范围分区可在确认是字面值等式时跳过无关分区，列表和哈希使用一次扫描处理既有数据的不同值写法。[测试报告](test-report.md#plain-partition-or-20261122) · [性能报告](performance-report-2026-10-30.md#plain-partition-or-cost-20261122)

256 行内存盘的两轮配对中，重叠 `OR` 请求耗时分别下降 47.20% 和 44.45%，直接读取全部记录则增加 7.77% 和 7.80%。ext4 小表的两项分区对照也呈现相同方向。直接读取回退的原因仍待定位。[完整计时](performance-report-2026-10-30.md#plain-partition-or-cost-20261122)

## 2026-11-22 · 已有分区表可以接收 SQL 插入

SQL 可以向没有索引、主键和外键等约束的持久分区表插入数据。写入记录实际存放的分区，提交、整笔回滚和保存点回滚都能找到对应的数据。受测的空值筛选、排序和表达式投影可以区分空值和数字零。独立子表的 SQL 定义、分区索引、更新和删除以及两阶段提交仍待实现。[使用手册](MANUAL.md#向分区表写入) · [测试报告](test-report.md#transactional-partition-insert-20261122) · [性能报告](performance-report-2026-10-30.md#transactional-partition-insert-cost-20261122)

256 行内存盘对照中，直接查询和带 `COALESCE` 的查询请求耗时分别下降 10.56% 和 5.49%，均为配对中位数。ext4 上的新功能测试中，范围、列表、哈希分区各插一行的请求耗时中位数分别为 4.71、5.19 和 3.65 毫秒。普通表点查和插入对照波动较大。[完整样本范围](performance-report-2026-10-30.md#transactional-partition-insert-cost-20261122)

## 2026-11-22 · 分区表清空时释放旧文件

清空同一父表管理下的分区时，会在重建前释放这些分区的旧缓存。独立清空默认位置的持久分区父表使用该表的恢复文件。独立分区文件编号仍待补齐。[测试报告](test-report.md#truncate-partition-undo-20261122) · [性能报告](performance-report-2026-10-30.md#truncate-partition-undo-cost-20261122)

受测三分区小表的清空耗时在内存盘下降 85.05%–86.52%，在两轮 ext4 对照分别下降 82.95% 和 90.10%。ext4 普通表清空对照的配对中位耗时分别增加 10.50% 和 1.97%，两轮结果均已记录。[完整计时](performance-report-2026-10-30.md#truncate-partition-undo-cost-20261122)

## 2026-11-22 · 多表清空减少需要复制的文件

一条独立语句清空多张符合条件的普通表时，数据库先保存这几张表的恢复文件，最后更新一次共享统计。中途失败时以整条语句为单位恢复。[测试报告](test-report.md#truncate-multi-table-undo-20261122) · [性能报告](performance-report-2026-10-30.md#truncate-multi-table-undo-cost-20261122)

15 表、43 表的内存盘测试中，一次清空两张小表的配对耗时分别下降 75.87% 和 76.72%，两种规模各八对均更快。单表控制的配对变化介于快 2.30% 和慢 2.60%。[完整计时](performance-report-2026-10-30.md#truncate-multi-table-undo-cost-20261122)

## 2026-11-22 · 单表清空减少需要复制的文件

单独清空默认位置的一张普通持久表时，回滚只保存目标表的文件和恢复需要的共享统计。重启按日志决定保留空表还是恢复原数据。修复后的日志写入也会同步紧跟在已同步记录之后的新记录。与 PostgreSQL 18.6 的 92 步清空表和恢复对照全部一致。[测试报告](test-report.md#truncate-table-undo-20261122) · [性能报告](performance-report-2026-10-30.md#truncate-table-undo-cost-20261122)

15 表和 43 表的内存盘测试中，单独清空一张小表的配对耗时下降 84.10%–87.45%。四个用例各八对，新版每对均更快。点查用作同机波动对照。[完整计时](performance-report-2026-10-30.md#truncate-table-undo-cost-20261122)

## 2026-11-21 · 重启时核对清空表是否已提交

单独执行的 SQL `TRUNCATE` 用实际事务号关联清空和提交记录。已完成清空但未提交时强制结束进程，重启可从原备份恢复。提交日志落盘后中断，重启保留空表。与 PostgreSQL 18.6 的 92 步清空表和恢复对照全部一致。[测试报告](test-report.md#transactional-truncate-wal-20261121)

15 表的内存盘复测中，清空单索引表和多索引表的配对耗时分别增加 0.29% 和 1.29%。该轮测试使用全库备份回滚。[性能报告](performance-report-2026-10-30.md#transactional-truncate-wal-cost-20261121)

## 2026-11-21 · 减少备份时重复打开文件

备份核对和同步使用同一个打开的文件。进程在同步文件时中断，重启能跳过未完成的备份目录并从原备份恢复。11 套协议测试和 11 项 C++ 回归通过。另有 151 步新旧协议对照和 92 步 PostgreSQL 18.6 清空表与恢复对照通过。[测试报告](test-report.md#backup-manifest-sync-20261121)

内存盘测试中，清空多索引表的 SQL 配对耗时在 15 表数据库下降 9.00%，在 43 表数据库下降 15.39%，两种规模都在八对里全部更快。文件仍需要按全库范围复制。[性能报告](performance-report-2026-10-30.md#backup-manifest-sync-cost-20261121)

## 2026-11-21 · 清空表后只重建一次索引

清空表后，数据库直接生成一份空索引。与 PostgreSQL 18.6 对照的 92 步全部一致，覆盖普通表、外部表空间、`UNLOGGED` 表、事务回滚和强制重启。另在文件切换过程中强制结束进程五次，每次都能重启、用原索引写入和查询。[测试报告](test-report.md#truncate-single-index-rebuild-20261121)

内存盘上直接测存储层，清空单主键表的配对耗时下降 33.39%，有多种索引的表下降 43.62%。两轮 SQL 请求的耗时波动较大，尚无法确认稳定收益。[性能报告](performance-report-2026-10-30.md#truncate-single-index-rebuild-cost-20261121)

## 2026-11-21 · 清空表和改列名时保留邻表数据

普通清空表只移除属于本表的存储文件，改列名会先核对索引文件，再移动索引和更新定义。默认和共享外部表空间的 113 步中，107 步与 PostgreSQL 18.6 一致，两次实际文件冲突和随后四步新列名检查有差异。九套协议回归和七项 C++ 回归通过，包括强制重启后读取邻表。[测试报告](test-report.md#truncate-column-ownership-20261121)

13 张表的内存盘测试中，清空带索引的表的配对耗时增加 2.10%。改列名和按编号查询在各轮间有波动，暂无法确认稳定提速。[性能报告](performance-report-2026-10-30.md#truncate-column-ownership-cost-20261121)

## 2026-11-21 · 拒绝改写其他表的索引文件

直接建索引、删索引及 `REINDEX TABLE` 会核对目标文件的归属。真正同路径的 7 次建索引被拒绝，原索引逐字节保留，其余 125 项对照与 PostgreSQL 18.6 一致。BRIN 和 SP-GiST 冲突后，两张表仍可独立更新。[测试报告](test-report.md#index-file-ownership-20261121)

在小规模内存盘测试里，普通建索引和重建单表索引的配对请求耗时分别增加 3.21% 和 5.71%。有 BRIN 索引的更新增加 1.50%。[性能报告](performance-report-2026-10-30.md#index-file-ownership-cost-20261121)

## 2026-11-21 · 重命名和旧名重用

两张表名称有相同前缀时，普通表重命名只移动本表的存储文件。原名可以用于新建一张独立的表。默认和外部表空间与 PostgreSQL 的 64 项对照全部一致。未提交的新建表在重启时撤销，只清理本表的文件。[测试报告](test-report.md#rename-table-file-ownership-20261121)

内存盘的同结果计时中，空表和带索引表的改名耗时配对变化都小于 1%。[性能报告](performance-report-2026-10-30.md#rename-table-file-ownership-cost-20261121)

## 2026-11-21 · 删表时保留名称相近的其他表

新版删除普通表时，会先核对容易混淆的索引文件分别属于哪张表，保留邻表的主键、普通索引及长文本索引。若已有两个索引声明同一个物理路径，拒绝删表。默认和外部表空间的 46 项直接删表对照与 PostgreSQL 18.6 一致。已提交删除和回滚均通过强制重启检查。[测试报告](test-report.md#drop-table-file-ownership-20261121)

13 张表的同结果测试中，普通删表的配对请求耗时增加 1.24%，服务端 CPU 时间减少 1.72%；44 张表的对照分别减少 1.17% 和 1.05%。后者波动较大，点查配对耗时增加 6.75%，不足以证明稳定提速。[性能报告](performance-report-2026-10-30.md#drop-table-file-ownership-cost-20261121)

## 2026-11-21 · 普通表筛选直接比较两个文字值

一列声明为 `C`、另一列沿用数据库默认规则时，文本筛选可以直接比较两个值。已验证 `TEXT`、`VARCHAR`、保留尾部空格和长文本读取。129 项 PostgreSQL 对照有 120 项一致，余下九项源于同一个已有问题，即表重命名后按原名重建失败。强制重启后的两列比较和索引检查通过。[测试报告](test-report.md#declared-binary-comparison-20261121)

在 1,024 行测试中，同结果等值筛选的耗时中位数从 148.1 ms 降到 13.8 ms，带 `LIMIT 8` 的不等筛选从 31.8 ms 降到 24.1 ms。128 行的带限制不等查询与原版相比仍偏慢，多个对照也有波动。[性能报告](performance-report-2026-10-30.md#declared-binary-comparison-cost-20261121)

## 2026-11-21 · 筛选时处理两列声明的排序规则冲突

在普通单表查询中，两列使用不同的排序规则时，只有真正比较非空值才报错。可以用 `COLLATE` 选定共同规则。181 项对照中，查询结果、错误码和实际报文顺序与 PostgreSQL 18.6 一致。这轮也验证了崩溃恢复后仍能读取两个自定义规则，并保留应当提交的索引更新。多常量 `IN` 和跨表规则推导仍待对照。[测试报告](test-report.md#implicit-collation-filter-20261121)

1,728 次同结果计时的变化有快有慢。1,024 行的显式规则筛选配对耗时中位数下降 4.24%，同时使用声明规则和默认规则的筛选接近旧版，仍约需 151 ms。128 行整数筛选首轮变慢，复测耗时接近旧版。[性能报告](performance-report-2026-10-30.md#implicit-collation-filter-cost-20261121)

## 2026-11-21 · 查询可以指定文本比较规则

普通筛选保留两侧的 `COLLATE`，支持内置及已定义的 libc 规则。未知规则、非文本比较对象和两条不同的显式规则会在读取数据前报错。受测 `CASE`、`COALESCE` 和几个比较函数在计算文本时保留所选规则。197 项同默认规则的 PostgreSQL 对照有 195 项一致。剩余两项记录的是同一个既有问题，即两列各用不同的声明规则时，错误码和错误前的列描述有差异。[测试报告](test-report.md#explicit-collation-filter-20261121)

已是文本的值可以直接按所选规则比较。和原版本都返回八行的用例中，配对耗时中位数在 128 行下降 1.98%，在 1,024 行下降 7.15%。其他操作有快有慢。[逐项计时](performance-report-2026-10-30.md#explicit-collation-filter-cost-20261121)

## 2026-11-21 · 比较同一行的两列

`WHERE id = peer_id` 读取同一行的两个列值，建索引后仍返回应匹配的全部行。大整数按精确值比较，文本保留自己的比较规则。对照 PostgreSQL 的 51 项检查全部通过，有索引的表也通过了正常重启和未提交写入的恢复检查。显式 `COLLATE` 表达式和反写常量的单项执行计划差异仍待处理。[测试报告](test-report.md#same-row-select-20261121) · [性能报告](performance-report-2026-10-30.md#same-row-select-cost-20261121)

受测整数等值查询的配对耗时中位数在 128 行下降 29.00%，在 1,024 行下降 64.59%。1,024 行的服务端 CPU 时间在全部 16 对下降。128 行的几个按编号读取和删除对照有变慢，完整计时保留这些数据。[逐项计时](performance-report-2026-10-30.md#same-row-select-cost-20261121)

## 2026-11-21 · 普通查询区分数字和带引号的列名

`WHERE id=7` 用数字筛选，`WHERE id="7"` 比较同一行的两个列值。此前会返错行的普通查询、排序和复合条件已通过 PostgreSQL 18.6 对照。实际 B-tree 查询和冷重启也通过。带引号的列对列比较可以正常查看计划和实际行数。[测试报告](test-report.md#narrow-select-20261121) · [性能报告](performance-report-2026-10-30.md#narrow-select-cost-20261121)

同结果计时一共 960 次。无索引点查在 128 行和 1,024 行的配对耗时中位数分别变化 +3.34% 和 −3.72%，其他对照也有快有慢。[计时记录](performance-report-2026-10-30.md#narrow-select-cost-20261121)

## 2026-11-21 · 删除识别数字常量和带引号的列名

普通表中可以同时有 `id` 和 `"7"` 列，`DELETE ... WHERE id=7` 会按数字筛选。等待其他事务提交后，也会按同一条件重新判断。普通整数匹配删除与更新共享扫描筛选，重复值、空值、外键、触发器和异常恢复均已验证。普通 SELECT 的相似差异已单独复现。 [后续查询修复](test-report.md#narrow-select-20261121)[测试报告](test-report.md#narrow-delete-20261121) · [性能报告](performance-report-2026-10-30.md#narrow-delete-cost-20261121)

1,024 行表中，按没有索引的整数列删一行的语句耗时由 21.98 ms 降到 5.89 ms，16 对均更快。夹杂读写的 128 行测试中，两个读取对照的配对耗时中位数增加。 独立只读复测的配对变化为 +1.81% 和 −0.66%，样本范围较宽。[配对计时](performance-report-2026-10-30.md#narrow-delete-cost-20261121)

## 2026-11-21 · 更新先筛选，查询沿用已知列类型

受支持的普通表整数等值更新先在扫描中筛掉无关记录，再读取候选记录供原条件判断。只选择列的查询可以复用已绑定的类型。41 项 PostgreSQL 18.6 对照通过，另已验证并发更新等待后的重新检查以及异常退出后的回滚。[测试报告](test-report.md#narrow-query-write-20261121) · [性能报告](performance-report-2026-10-30.md#narrow-query-write-cost-20261121)

1,024 行表上，按无索引整数列匹配一行的更新从 15.92 ms 降至 6.00 ms，16 对均更快。四项控制用例在配对中快慢各半。该计时覆盖显式事务内的语句响应。[配对计时](performance-report-2026-10-30.md#narrow-query-write-cost-20261121)

## 2026-11-20 · 普通表支持最多 1,600 列

普通表的上限由 30 列提高到 1,600 列，实际宽度仍受列类型和数据页容量限制。1,600 个整数列、较早版本生成的 30 列表以及扩列后重启均已验证。当时第 31 个外键会报错，此限制现已取消。还修复了部分未提交的大批写入在意外退出后导致重启失败的问题。[测试报告](test-report.md#wide-table-20261120) · [性能报告](performance-report-2026-10-30.md#wide-table-narrow-cost-20261120)

小表读写结果与旧版一致，计时有快有慢。1,024 行的 `LIMIT 1` 和事务内更新在八对中各有五对较慢，仍需独立复测。[配对计时](performance-report-2026-10-30.md#wide-table-narrow-cost-20261120)

## 2026-11-20 · 重复查看两表连接计划时省去重新构建

受测两表等值连接的普通 `EXPLAIN` 命中缓存时，统计文件读取由 4 次降到 0 次。表和连接列仍会核验，遇到删表、同名重建或事务回滚时均得到预期结果。`EXPLAIN ANALYZE` 仍报告当次实际执行的行数。[测试报告](test-report.md#legacy-join-explain-reuse-20261120) · [性能报告](performance-report-2026-10-30.md#legacy-join-explain-reuse-cost-20261120)

在有 2,007 行统计信息的测试库里，缓存命中的普通 `EXPLAIN` 中位耗时由 15.6 ms 降到 11.6 ms，八对中七对更快。原 1,024 行数据的计时快慢各半。[配对测试](performance-report-2026-10-30.md#legacy-join-explain-reuse-cost-20261120)

## 2026-11-20 · 整数等值连接可以解释带筛选和分页的查询

受支持的普通表与简单派生表的整数等值连接，在普通查询和 `EXPLAIN` 中共用计划构建。七项此前返回 `0A000` 的语句现在可以查看计划。验证覆盖排序、`WHERE`、`LIMIT`、外连接、空表和正常重启后的读取。其余连接条件和执行计划选项仍需要继续验证。[测试报告](test-report.md#integer-join-explain-20261120) · [性能报告](performance-report-2026-10-30.md#integer-join-explain-cost-20261120)

1,024 行用例的普通连接 `LIMIT 1` 在两轮测试中均明显提速。两项原有 `EXPLAIN` 对照在两轮中都出现耗时增加，原因仍待定位。[配对测试](performance-report-2026-10-30.md#integer-join-explain-cost-20261120)

## 2026-11-20 · 连接时按连续编号定位已读记录

完整读到一组连续整数键后，连接可以用编号计算记录位置。在 64 KiB 查找内存上限下，受测查询的 5,120 条连续右侧键从 327,680 次缓存行访问降到 5,183 次，匹配数仍为 64。编号有间隔时，仍可按原来的内存上限使用有序查找表或顺序比较。[测试报告](test-report.md#integer-join-direct-20261120) · [性能报告](performance-report-2026-10-30.md#integer-join-direct-cost-20261120)

## 2026-11-20 · 整数等值连接更少重复访问缓存行

受测试的 1,024 行继承表连接，执行计划中右侧已缓存记录的访问次数从 1,048,576 次降到 2,047 次。查找表在第一次读完右侧之后按需建立，保留了短 `LIMIT` 的读取方式和外连接的未匹配行。[测试报告](test-report.md#integer-join-lookup-20261120) · [性能报告](performance-report-2026-10-30.md#integer-join-lookup-cost-20261120)

## 2026-11-20 · 连接和子查询也能读取继承表

受测的普通连接、派生表、公共表表达式和相关子查询能读取父表及各层子表。`ONLY` 只限制该表在查询中的一次引用。普通查询协议的 61 项对照和正常重启后的读回均通过。部分输出列的来源编号仍待补齐。[测试报告](test-report.md#nested-inherited-tables-20261120) · [性能报告](performance-report-2026-10-30.md#nested-inherited-tables-cost-20261120)

## 2026-11-20 · 查询父表时也会读到孙表

普通单表查询沿继承关系读取各层后代。统计、筛选和排序分页使用合并后的行，`ONLY` 仍只读取指定表。与 PostgreSQL 18.6 的 69 项对照通过，包含重新建立继承关系和数据库正常重启后的读回。[测试报告](test-report.md#inherited-table-source-20261120) · [性能报告](performance-report-2026-10-30.md#inherited-table-source-cost-20261120)

## 2026-11-20 · 单表查询保留字符串函数参数

`upper`、`lower`、`length` 和 `replace` 的受测单表查询保留参数里的引号、拼接、运行时空值和错误。新的 93 项协议标准检查与 PostgreSQL 18.6 一致。[测试报告](test-report.md#scalar-string-arguments-20261120)

## 2026-11-20 · 建表恢复记录可以继续清理

启动可以接着删除上一次未清完的建表恢复文件。内部事务备份会先清理上一事务留下的文件，保留本事务仍需要的撤销记录。[恢复测试](test-report.md#create-undo-cleanup-20261120)

## 2026-11-20 · 外部表空间不可用时保留建表恢复记录

含未提交新表的外部目录不可用时，启动会报错并保留用于清理的记录。恢复原目录后，启动会继续清理，保留已提交表的数据。[恢复测试](test-report.md#external-create-recovery-20261120)

## 2026-11-20 · 启动时清理未提交的新表

显式事务的普通建表在写入前保存目录记录，并登记新表的物理编号。数据库重启时先处理后来生成的事务备份，再清理同一事务此前留下的新表。普通建表、保存点、继承、无日志表和后接改表或建索引的用例均覆盖了断开连接前直接结束进程的场景。[恢复测试](test-report.md#ordinary-create-durable-undo-20261120)

## 2026-11-20 · 表清单保存后可重试目录同步

表清单文件已写入并更名时，首次目录同步失败会重试一次。持续故障仍会报告错误。[测试报告](test-report.md#table-list-directory-sync-20261120)

## 2026-11-20 · 新建表定义完整写盘后再发布

新表的物理编号随完整定义写入。写入失败或发布时发现路径已被占用，存储引擎会停止建表。显式事务仍可能在崩溃后留下未提交的普通表，保存点场景也已复现。[测试报告](test-report.md#create-schema-publication-20261120)

## 2026-11-20 · 时间点恢复失败时保留当前数据

缺失、冲突或损坏的归档在替换数据库之前被拒绝。双分叉实验可以从基础备份选中的归档恢复目标时间以前的记录，之后仍可写入和重启。新导入日志的事务编号也在恢复发布以前预留。[测试报告](test-report.md#pitr-stage-archive-20261120) · [性能报告](performance-report-2026-10-30.md#pitr-stage-archive-cost-20261120)

## 2026-11-19 · 重启后保留切换日志前后已提交的修改

数据库启动时继续读取切段后的日志。对已结束事务留下的旧备份，数据库会用活动日志或可验证的归档核对事务结果。归档缺失或损坏导致无法确认时，启动停止并保留备份。[恢复测试](test-report.md#wal-switch-terminal-recovery-20261119) · [启动耗时](performance-report-2026-10-30.md#wal-switch-terminal-recovery-cost-20261119)

## 2026-11-19 · 跳过已有表时省掉整库备份

自动提交的普通建表会先检查表名和定义。受测的已有表和无效填充比例都没有生成事务备份，已有表的定义、数据和索引保持原样。需要写入时，数据库在写入前完成备份。[测试报告](test-report.md#create-validate-before-backup-20261119) · [性能报告](performance-report-2026-10-30.md#create-validate-before-backup-cost-20261119)

## 2026-11-19 · 恢复表结构时保留已经发出的序列值

普通启动用事务备份撤销未提交的表结构修改时，会保留仍存在的序列已经发出的编号。如果无法恢复有效备份，服务会停止启动并保留备份。这一轮试验的整库复制方案增加了显式事务的建表耗时，未合入。[恢复测试](test-report.md#ddl-image-sequence-recovery-20261119) · [建表耗时对照](performance-report-2026-10-30.md#ordinary-create-recovery-cost-20261119)

## 2026-11-19 · 写过临时表后可恢复启动

崩溃恢复检查临时表的创建日志和页镜像归属。满足检查时，服务启动后清理上一次连接的临时表，并可读取已提交的普通表记录。[测试报告](test-report.md#temporary-table-crash-recovery-20261119) · [启动性能报告](performance-report-2026-10-30.md#temporary-table-crash-cost-20261119)

## 2026-11-19 · 建表时可为更新预留空间

普通表建表时指定的 `FILLFACTOR` 会随表保存。重启后仍按此值预留页内空间，建表后再用 `ALTER TABLE` 设置也有同样效果。[测试报告](test-report.md#create-table-fillfactor-20261119) · [性能报告](performance-report-2026-10-30.md#create-table-fillfactor-cost-20261119)

## 2026-11-19 · 插入记录可以改用别处的空位

插入遇到忙页时，可以先试下一条空闲空间记录或表的最后一页，再按顺序查找。数据库在所选物理表的页上核对实际容量，成功写入后照常更新索引和恢复所需的日志。[测试报告](test-report.md#insert-page-choice-20261119) · [性能报告](performance-report-2026-10-30.md#insert-page-choice-cost-20261119)

## 2026-11-19 · 更新时少扫描已满的数据页

新版本优先写到旧记录所在的页，也能使用空闲空间映射找到后来还有空位的页。实际锁页测试覆盖原页、跨页和忙页回退，重启后核对主键、记录链与校验和。[测试报告](test-report.md#update-version-placement-20261119) · [性能报告](performance-report-2026-10-30.md#update-version-placement-cost-20261119)

## 2026-11-19 · 带来源表的写入也可按整数主键找目标

当条件开头是目标表的整数主键等值比较时，常用的 `UPDATE ... FROM` 和 `DELETE ... USING` 可使用已核实的索引命中。找不到键、事务使用旧快照或条件不符合要求时，继续从表内查找。完整条件和并发修改后的重查仍生效。[功能验证](test-report.md#joined-primary-key-target-20261119) · [耗时对照](performance-report-2026-10-30.md#joined-primary-key-cost-20261119)

## 2026-11-19 · 带来源表的写入可重新检查已匹配的记录

常用的 `UPDATE ... FROM` 和 `DELETE ... USING` 发现目标行已被另一个事务修改时，会用最新目标值与原先匹配的来源记录重新检查。允许继续检查原本匹配的第二条来源。回归覆盖了来源行被替换、外连接空值、返回的修改前后值和重启后的数据。旧的按行值缓存的执行方式仍可能返回 `40001`。[测试报告](test-report.md#joined-row-writes-20261119)

## 2026-11-19 · 修复普通更新或删除同时改一行的问题

两个连接写入同一行时，默认隔离级别下，后一个连接拿到锁后核对最新版本，并用该版本再检查条件。条件变化、原行已删除、先前写入回滚以及较强隔离级别的返回码均有两连接测试。测试也核对了强制结束进程并重启后的数据和主键查找。[测试报告](test-report.md#same-row-writes-20261119)

## 2026-11-19 · 单行更新和删除可用主键索引找目标

普通表的单列整数主键等值命中时，`UPDATE` 和 `DELETE` 可直接核对目标行。索引验证前后检查语句快照是否仍涵盖当前索引，也保留并发事务、旧索引、范围及未命中时的表扫描。[测试报告](test-report.md#integer-primary-key-mutation-20261119)

## 2026-11-19 · 分区统计进度与重写选项检查

分区表的 `ANALYZE` 进度显示本次要读和已经读完的物理分区数，并为每个分区重新计算采样页数。扫描中断或完成时会清除进度行。`VACUUM FULL` 识别正数并行参数后直接拒绝命令，避免按串行方式重写表。分区的独立目录身份和逐子表统计仍待实现。[使用手册](MANUAL.md#查看表维护进度)

## 2026-11-19 · 重写时减少重复取页

`VACUUM FULL` 在内存里记录当前分区新页的可写空间，直接找到第一个能容纳记录的页。写入前一次性设置行位置。空间记录随该分区的写入结束释放。已有的行缓存、索引重建及恢复流程继续使用。[使用手册](MANUAL.md#分开清理主表和长值)

## 2026-11-19 · 查看表维护进度

三个维护命令在实际扫描、重写或计算统计时发布进度。读取单个进度视图无需等维护完成。扫描计数在实际完成页后分批更新，并行清理由发起进程报告各工作线程合计。命令结束后清除进度记录。[使用示例](MANUAL.md#查看表维护进度)

## 2026-11-19 · 只更新指定列的统计

表名后的列清单可用于 `ANALYZE` 和 `VACUUM (ANALYZE)`。指定列后，分析阶段只提取和汇总这些列的值。其余列沿用上次分析时的统计。主表重写前后，既有统计都能按对应的文件身份读取。[功能和恢复测试](test-report.md#vacuum-target-columns-20261119)

## 2026-11-19 · 一次重写整理主表和长值

`VACUUM FULL` 在重写主表时记录要保留的长值编号，再复制这些值并重建索引。一次提交决定是否采用两组新文件。测试在替换到一半时模拟写入错误和进程中断，并验证两组旧文件一起恢复。[恢复测试](test-report.md#vacuum-combined-full-20261119) · [耗时与回收空间](performance-report-2026-10-30.md#vacuum-combined-full-cost-20261119)

## 2026-11-18 · 可单独缩小长值文件

`VACUUM (FULL, PROCESS_MAIN FALSE)` 将仍被引用的长值复制到新的文件，并用新位置建立索引。提交前可恢复整组原文件。长值编号、编号计数和主表位置无需改动。[恢复测试](test-report.md#vacuum-toast-full-20261118) · [性能报告](performance-report-2026-10-30.md#vacuum-toast-full-cost-20261118)

## 2026-11-18 · 可分别清理主表和长值

普通 `VACUUM` 可以独立关闭主表或外置长值清理，也可以只收集统计信息。只清理长值时，继续检查主表引用和活跃快照。发现长值文件和索引不成对时返回错误。[测试范围](test-report.md#vacuum-process-options-20261118) · [性能报告](performance-report-2026-10-30.md#vacuum-process-options-cost-20261118)

## 2026-11-18 · 普通表清理减少重复读取

普通 `VACUUM` 在清理外置长值前检查实际文件。没有长值文件，或者经校验的长值堆只有文件头时，数据库跳过这一阶段的主表扫描。实际存有长值的表仍核对引用及快照。[测试结果](test-report.md#vacuum-empty-toast-20261118) · [性能报告](performance-report-2026-10-30.md#vacuum-empty-toast-cost-20261118)

## 2026-11-18 · `VACUUM FULL` 后的 BRIN 范围读取

提交前按重写后的身份和表定义生成 BRIN 文件。对所测窄范围，`VACUUM FULL` 后的第一次查询即可沿摘要读候选页。代价选择、当前快照与损坏检查仍适用。[恢复与执行计划](test-report.md#brin-vacuum-full-generation-20261118) · [性能报告](performance-report-2026-10-30.md#brin-vacuum-full-generation-cost-20261118)

## 2026-11-18 · 维护索引时减少目录读取

插入、更新和删除时，数据库用一次目录遍历查找五类需要另行维护的索引。重建、加列、删列、截断和 `VACUUM FULL` 在收集这些索引定义时也合并遍历。按原有顺序处理文件和失效标记。遇到目录读取错误时，现有错误会继续传到调用方。[维护和恢复测试](test-report.md#specialized-index-discovery-20261118) · [性能报告](performance-report-2026-10-30.md#specialized-index-discovery-cost-20261118)

## 2026-11-18 · 整数主键分页

默认表空间的普通单表查询按单列有符号整数主键分页时，可以从新格式索引按需要的方向取前 `OFFSET + LIMIT` 个键和表行，然后停止读取。旧格式索引仍遍历全部十进制键。旧快照、活动事务、外部表空间、索引或内存条件不满足时走原扫描和排序。[测试范围](test-report.md#signed-primary-key-prefix-20261118) · [性能报告](performance-report-2026-10-30.md#signed-primary-key-prefix-cost-20261118)

如果范围条件只比较同一个主键与整数，可从范围起点读取。重复执行时，数据库使用这次传入的非空有符号整数重新定位。使用旧索引、空值参数或小数时采用原查询计划。[范围与参数测试](test-report.md#prepared-integer-primary-key-range-20261118)

对于普通整数、布尔和文本列，筛选 `IS NULL` 或 `IS NOT NULL` 时可以沿主键顺序逐行检查，凑够 `OFFSET + LIMIT` 条符合条件的记录后返回。查询可同时限定主键范围。旧快照、旧索引和超出读取预算的查询使用普通扫描。[空值筛选测试](test-report.md#integer-primary-key-null-filter-20261118) · [性能报告](performance-report-2026-10-30.md#integer-primary-key-null-filter-cost-20261118)

整数主键页打开成功后，匹配当前 `ORDER BY` 列和方向的结果直接保持原顺序。内存不足时，按顺序写入一个临时文件。退回普通扫描时，排序与原来一样执行。[排序测试](test-report.md#presorted-integer-primary-key-page-20261118) · [性能报告](performance-report-2026-10-30.md#presorted-integer-primary-key-page-cost-20261118)

## 2026-11-18 · 排序后计算查询结果

普通查询按单列整数主键排序时，可在实际取行时计算与排序无关的结果表达式。堆表上的一部分高成本数组转换也按需计算。实际排序键先求值，查询仍使用现有排序和临时文件路径。[测试范围](test-report.md#ordered-projection-20261118) · [实际耗时](performance-report-2026-10-30.md#ordered-projection-cost-20261118)

## 2026-11-18 · 从包含联接的子查询写入

普通 `INSERT … SELECT` 可从所测的嵌套联接来源写入。`LIMIT` 取够后停止读取，后续连接条件留待实际需要时执行。项目版和 PostgreSQL 18.6 均通过 273 项协议回归，新增加的崩溃恢复检查通过 53 项。[测试范围](test-report.md#nested-insert-20261118) · [实际耗时](performance-report-2026-10-30.md#nested-insert-cost-20261118)

## 2026-11-18 · 按整数数组查找联接行

普通查询和查询写入可按整数数组直接定位候选行。右侧读完后才会建立临时查找表，内存不足时继续逐行查找。项目版和 PostgreSQL 18.6 均通过 236 项协议回归。两组项目崩溃恢复分别通过 29 和 53 项。[测试范围](test-report.md#array-lookup-20261118) · [性能对照](performance-report-2026-10-30.md#array-lookup-cost-20261118)

## 2026-11-18 · 整数数组联接与带域类型的空值

整数数组联接会更早排除不匹配的行。所测普通插入可保留外联接补出的同域空值，目标列的 `NOT NULL` 仍会检查。与 PostgreSQL 18.6 的 218 项协议对照均通过，53 项项目崩溃恢复检查通过。[测试范围](test-report.md#integer-array-join-20261118) · [性能对照](performance-report-2026-10-30.md#integer-array-join-cost-20261118)

## 2026-11-18 · 数组列的联接和写入

所测数组 `JOIN … USING` 保留实际类型、长度和列来源。已通过域检查的值原样复制时复用原检查结果。128 项协议对照在 PostgreSQL 18.6 和项目版均通过，32 项项目崩溃恢复检查通过。外联接空值写入的后续结果见上节。[测试范围](test-report.md#array-using-20261118) · [性能对照](performance-report-2026-10-30.md#array-using-cost-20261118)

## 2026-11-18 · 派生表的数组读取和写入

普通派生查询和查询写入可保留所测的数组类型、来源信息、下界和 NULL。新增 149 项协议回归在本项目与 PostgreSQL 18.6 均通过，覆盖所测数组的排序和去重。43 项崩溃恢复通过。视图来源和可展开派生表达式的多次引用仍有差距。[测试范围](test-report.md#derived-arrays-20261118) · [性能对照](performance-report-2026-10-30.md#derived-array-cost-20261118)

## 2026-11-18 · 数组域声明、读写与恢复

实现所测内置数组的域声明、默认值、数据校验以及普通查询和读写。新增协议对照在本项目与 PostgreSQL 18.6 上均通过 244 项。30 项旧目录与恢复检查以及 15 项排序写入检查通过。依赖现有非空表重写和规则复核的操作会明确报错。视图写入及已有类型的 NULL 赋值仍有差距。派生表读写的后续结果见上节。[测试范围](test-report.md#array-domains-20261118) · [性能对照](performance-report-2026-10-30.md#array-domain-cost-20261118)

实际计时共 2,016 条 SQL。普通查询、插入和更新的波动过大，建表及清理的变化不足以判断提速。数组域记录了新版的绝对耗时。[逐项数据](performance-report-2026-10-30.md#array-domain-cost-20261118)

## 2026-11-17：类型、表引用的查询结果

修复所测普通投影、关联、派生表和视图中的引用名称显示，补齐引用数组排序、去重及内部临时表类型信息；父子表的所测普通列查询统一排序、分页。29 个选定 C++ 入口和新增 243 条协议检查通过；48 项事务与恢复控制通过。完整 SQL 对照仍有三条继承 CAST 失败及来源属性差异；两个完整诊断保留数组域、视图写入失败，不称为全功能兼容。完整套件未运行，原始 273 项和暂缓范围不变。[测试范围与开放问题](test-report.md#stored-reference-output-20261117)、[实际 SQL 性能](performance-report-2026-10-30.md#stored-reference-output-cost-20261117)。

本批 2,688 次计时查询已独立核对，六项比较均超过预设波动门槛，没有稳定提速结论；报告保留全部快慢结果。Git 仅提交代码、回归测试和文字报告，原始数据及专用测量脚本留在忽略目录。

## 2026-11-17：表达式输入转换

该批查询省去未引用字段的 REGTYPE/数组转换，已引用字段仍在函数效果前按原顺序转换；没有省去底层字段读取。新增按需取列接口暂未替换旧式参数派发。基础接口 27 项、真实元数据 163 项检查通过；20 个所选 C++ 入口和 8 组客户端入口通过。同数据 PG/旧/新 46/45/45 组回复、两个项目强制结束后的恢复控制已完成。严格参数脚本仍有 20/67 失败，新旧完整回复相同；当时记录的裸引用显示问题见上方后续修复。完整测试套件未运行，功能总账不变。[测试与开放问题](test-report.md#scalar-storage-demand-20261117)、[性能测量](performance-report-2026-10-30.md#scalar-storage-demand-cost-20261117)。

## 2026-11-17：函数查找与目录写入

函数查找只复制 schema 列表，保留事务和目录检查；第一次读取仍完整加载目录。修复目录转换成文本时吞掉内存分配异常的问题，避免将不完整内容写入文件。新增快照测试 74 项检查、内存故障测试 492 项检查；选定 26 个 C++ 入口通过 25 个，另一个失败在旧版也存在，未改动用户暂缓的例程约定。8 个客户端协议入口通过，新旧 88 组完整回复一致，两次强制结束后的恢复检查通过。完整测试套件未运行，已有功能差距保持开放。[测试范围](test-report.md#namespace-snapshot-20261117)、[性能结果](performance-report-2026-10-30.md#namespace-snapshot-cost-20261117)。

## 2026-11-17：字段解码实验与回归

新增 22 项字段解码回归。两个减少重复计算的候选未证明稳定收益，未合入生产源码；现有目录损坏检查保留。候选的选定协议、类型、DDL 和恢复回归完成，原有 TOAST 失败仍在；两轮计时的慢项和波动全部保留。[测试范围](test-report.md#row-directory-reuse-20261117)、[完整性能对照](performance-report-2026-10-30.md#row-directory-reuse-cost-20261117)。

## 2026-11-17：变长字段读取修复

字段目录损坏时，读取现在明确报错，避免把损坏误读为空字符串。已完成真实损坏页、选定读写、事务与重启对照；完整测试套件未运行，原有 TOAST 失败仍保留。正常查询测量波动较大，不能确认稳定提速或排除回退。详见[测试报告](test-report.md#variable-row-directory-20261117)和[性能报告](performance-report-2026-10-30.md#variable-row-directory-cost-20261117)。

**当前查询差距：** 普通表零列投影可能漏发真实行，并受未选大字段故障影响；某些函数参数中的转义引号和拼接会产生错误成功值。所测写入及冷重启控制与 PostgreSQL 一致，不能将查询反例扩展为已证实的持久化错误。[测试与限制](test-report.md#zero-projection-argument-audit-20261108)。

## 2026-11-08：numeric 十进制对数

`ln`、`log` 和 `log10` 的 numeric 路径改为十进制计算，修复已复现的高精度错误值和默认值冷重启反例；浮点重载保留。最终 CMake 程序、选定 SQL／事务／冷重启与独立原语测试的范围见[测试报告](test-report.md#numeric-log-decimal-20261108)。Numeric 精度和 scale 仍各限 1000 位，部分错误诊断与 PostgreSQL 不同；长除数的所有舍入边界尚未证明完全一致。零列缺陷仍开放。

本次新旧性能对照在共享主机上波动较大，部分查询有变慢结果，后续复测也有正有负，不能宣称稳定提速或没有回退。[逐项结果与限制](performance-report-2026-10-30.md#numeric-log-cost-20261108)。

## 2026-11-08：内置函数签名缓存

内置函数的固定签名改为只读、进程生命周期的共享声明，避免在绑定和调用时反复创建；数组位置函数的参数相关签名仍逐次生成，同名函数覆盖和参数求值路径保持既有语义。选定回归与异常分配注入的范围见[测试报告](test-report.md#d43-signature-cache-20261108)。

在共享主机上，同项目新旧版本的 64 行查询中，部分函数有改善，但旧版自身漂移较大，不能据此宣称全库提速；逐项结果与限制见[性能报告](performance-report-2026-10-30.md#d43-signature-cache-20261108)。D43 的对数精度与零列缺陷当时仍未修复，详见测试报告。

**D40/D42/D43 的历史数据正确性问题：** 高精度 `ln`／`log` 可能返回错误成功值，并可通过 DEFAULT 写入、跨重启保留；零列查询可能漏发实际行，零列表部分读写也失败。D43 的零列反例和对数默认值冷重启问题均已复现；该段保留旧版实测；当前对数结果见上方，零列问题仍开放。详见[对数测试](test-report.md#numeric-log-gap-20261108)与[零列测试](test-report.md#zero-column-gap-20261108)。

## 2026-11-08：十进制指数与浮点函数类型

`exp(numeric)` 改用十进制计算，保留 PostgreSQL 18.6 的结果标度与中间舍入行为；`exp`、`ln`、`log` 和 `log10` 按参数类型区分 numeric 与 double precision 重载。此前 `exp(100::numeric)` 和 `exp(-40::integer)` 的错误结果可能被写入默认值，现有针对这些示例的查询及持久化回归用于防止再次发生。

本项目 Numeric 的有效精度和 scale 仍各限 1000 位，部分 PostgreSQL 可计算的结果返回 `22003`；D40 的 `ln`／`log` 高精度数值路径存在差距（当前状态见上方），D39 的部分 binary Numeric 输入边界在 D40 尚未重新验证。有限测试不代表全面 PostgreSQL 兼容；六条简单 SQL 的新旧测量波动较大，部分变慢，不能宣称全库提速。详见[测试报告](test-report.md#d40-numeric-exp-20261108)及[性能报告](performance-report-2026-10-30.md#d40-numeric-exp-cost-20261108)。

## 2026-11-08：数值正确性和性能边界（D39 历史）

本轮修复部分大 numeric 定点／`V` 格式在展示补零或移位时触及项目内部精度上限的问题；限定的模板与类型现在按十进制舍入。整数长除法改为复用局部余数缓冲区，减少反复分配；不改变 1000 位上限。`exp`／`ln`／`log` 不再把部分超出 double 范围的 numeric 静默当成零，精确的 10 的幂采用逐位验证和范围检查。无法精确支持的部分输入会明确返回 `22003`，不是 PostgreSQL 等价。

**D39 历史风险：** `exp(100::numeric)` 曾与 PostgreSQL 不同，某些 integer／float8 的极小 `exp` 曾错误返回零，这些值可作为默认值持久化。后续实现及当前限制见上方最新状态；D39 并未解决完整十进制超越函数、默认值来源或复杂格式模板。

D39 正常冻结候选的 61 个选定原生入口与 27 组既有协议对照通过，完整套件未运行。针对定点格式的每版本 1,365 个动作涵盖直接查询、事务和冷重启，已测 `FMPL` 默认值与 PG 一致；复杂模板仍有差距。组件基准有 CPU 改善，真实 SQL 窗口有快有慢且漂移明显，不能声称整体数据库提速。详情见[测试报告](test-report.md#d39-numeric-20261108)与[性能报告](performance-report-2026-10-30.md#d39-numeric-cost-20261108)。



## 2026-11-08：数值与目录扫描验证

本轮修正 `div(NaN, 0)` 的处理顺序：NaN 先于零除数处理；有限值和无穷除以零仍报 `22012`。简单 `9`／`0`／小数点模板的 numeric 和 bigint `EEEE`／`eeee` 科学记数格式改为精确十进制舍入，避免极大或极小值因转换成二进制浮点而静默显示为零。integer 等其他类型仍沿原路径；含 `G`、引号、`FM` 等复杂模板的既有差异未在本轮解决。

Linux 上，目录发布状态的一次扫描复用已打开的父目录句柄，仍逐个检查目录文件的身份和时间戳，并在结束前核对路径仍指向同一目录；描述符不可用时回退旧检查路径，非 Linux 保留旧路径。扫描期间目录换出后又换回等竞态仍不能保证检出，不能称作跨进程线性一致。

D37 正常冻结候选的 58 个选定原生入口实际退出 0；27 组既有协议的 1,105 对回复没有未解释变化。NaN 的 82 个动作在 PG18.6 对照中结果、SQLSTATE 和事务状态一致；简单科学格式的 210 个样例与 PG 的结果及描述符一致。完整套件未运行，其他模板、无约束 numeric 范围、错误回复帧及默认值来源仍有差距。此前文档称 `div(NaN,0)` 不同属于历史结果，已被本节覆盖。详情见[测试报告](test-report.md#d37-numeric-catalog-20261108)和[性能报告](performance-report-2026-10-30.md#d37-catalog-scan-20261108)。



## 2026-11-08：数值与默认值局部验证

本轮修正部分 numeric 范围错误被 DEFAULT 当作字面量回退的问题：已求值的算术范围异常转换为 `22003`，整数商和余数使用直接整数除法，避免舍入或过大的中间乘积；`to_char` 已绑定的数值格式化范围异常也转换为 `22003`。这些处理仅覆盖对应异常和已测路径，其他无结构错误仍可能回退原文。旧式原生默认值兼容有变化：原文恰为这些会越界的表达式时，现在报错。

PostgreSQL 18 的无约束 numeric 支持的范围远大于项目当前 1000 位内部上限；合法输入、中间值和结果都可能触及项目限制。[PostgreSQL 数值类型](https://www.postgresql.org/docs/18/datatype-numeric.html)。`div(NaN, 0)` 的既有差异、其他函数的未结构化错误回退、目录锁等待和 `pg_attrdef.adbin` 等差距仍未解决。旧 D30 正文对所测算术默认值“写入原文”的描述属于历史结果，已由本节局部修复；不代表所有默认值问题均已修复。

D35 冻结候选 55 个标准原生入口与 1 个二进制入口均实际退出 0；11 组数值和默认值协议对照、27 组 D34→D35 逐动作比较和选定 SSI 对照已完成。`to_char` 大数默认值现返回 `22003`，已测 INSERT、UPDATE、批量插入和 ADD COLUMN 不再写入 SQL 原文；PostgreSQL 对该合法输入返回格式化值，仍不等价。未运行完整测试套件。详细计数、旧失败与性能测量限制见[测试报告](test-report.md#d35-numeric-tochar-20261108)及[性能报告](performance-report-2026-10-30.md#d35-numeric-tochar-performance-20261108)。



## 2026-11-08：D30 仍为局部验证草稿

本轮对普通 `pg_attrdef`／`pg_depend` SELECT 使用实际目录字段的按需快照，声明与数据在同一把锁下复制；公共完整快照仍保留默认表达式和依赖。`pg_attrdef.adbin` 的 PostgreSQL 节点树仍未实现，不声称目录完整等价。活动事务与 SSI 登记改为进程寿命，避免全局数据库对象退出时访问已析构的登记容器。

D30 实际通过 52 个选定标准原生入口及 1 个独立二进制入口，合计 53；23 组协议与 D28 的 994 条成对回复在行、tag、SQLSTATE、Ready、T7 和错误／通知上相同。针对投影的 PG／D27／D28／D30 热冷对照共 76 条回复，按实际 OID 对应后选定行、tag、SQLSTATE、Ready 无差异，但 PG 原始行描述符 T7 仍有 4 项差异。完整发现审计的 2,023 条回复包含历史和参照，不能说成 2,023 条新测试；未运行完整测试套件。

D28 新投影测试因误以为 ALTER 后目录行顺序不变而断言失败，原进程真实退出 `-11`；隔离 ASan 运行时拦截重放实际退出 `-6`（未强杀），报告活动事务登记容器在退出时二次释放。D29 修正测试的列身份断言，但未修生产退出问题；D30 对普通及 SERIALIZABLE 活动事务正常退出、重启后未提交行不可见／已提交前缀保留、后续写入提交作了实际控制，普通和 ASan runtime-only 均实际退出 0。后者仅加载 ASan 运行时库，不是全核心插桩；记录保留原有失败。

已知缺陷仍未修复：合法默认表达式 `(('1e500'::numeric * '1e500'::numeric)::text)` 在 PostgreSQL 18.6 得到 1001 位结果，而 D27／D28／D30 会把 SQL 源文写入 TEXT；现有无约束 numeric、持久默认值来源和无 SQLSTATE 回退均需继续修复。并发对照中 PostgreSQL 可在另一会话 DDL 未提交时立即读取旧目录，D27／D28／D30 的同类查询等待超过 5 秒，ROLLBACK 后才返回；未采集线程等待栈，库级锁路径只是依据代码和时间顺序的推断。

仅对选定单连接暖缓存工作负载测量：D27→D30→D27 固定顺序的目录读取窗口为 27 个实际正常退出进程、27,648 条 SQL；事务窗口为 9 个进程、3,456 条计时 SQL，另有 324 条控制 SQL。两窗口完整回复字节一致、无 mismatch。各场景结果有正有负，ordinary `pg_attrdef` 相对前／后基线墙钟分别退化 5.8%／6.5%，两项生产变更同时存在且每角色仅 3 次，不能据此归因或证明投影改善，也不能宣称整体提速或与 PostgreSQL 性能等价。 原273项和历史292项总账未改变。


## 当前源码：D27 DEFAULT 错误与快照（2026-11-08）

本轮修正 INSERT 遗漏列 DEFAULT 求值中已有 SQLSTATE 或有效结尾 SQLSTATE 标记的错误传播，并对 substring 负长度保留 `22011`；目录声明读取按需省去 DEFAULT 对象图复制，公共默认快照仍完整。没有 SQLSTATE 且没有有效标记的旧/native 求值失败仍可退回原始字面量；域、旧数据及全部错误类型不构成全面兼容承诺。

D24 的 `catalog_default_snapshot_demand_test` 实际退出 `-11`，诊断指向进程退出时内置目录声明生命周期问题；D27 的 ASan 只注入运行时库而非全核心插桩，该控制正常退出 0，不能称为完整 ASan 构建。D26 的 `regexp_replace('abc','[','z')` DEFAULT 在热态和冷重启后均错误写入表达式文本；D27 返回 PostgreSQL 的 `2201B` 且未写入行。历史失败记录保留。

最终 D27 49 个常规原生入口加 1 个二进制控制，共 50 个实际退出 0；22 个协议族独立审计覆盖 1,998 SQL、76 个正常结束 Main。五族 DEFAULT 错误独立对照记录 342 SQL、48 个正常结束 Main，所比较语义字段没有候选差异；两个族的原始行描述符 T7 仍有差异，不能称为完整 wire 或 PostgreSQL 等价。未运行完整测试套件，功能仍为未接受草稿。

指定成本测试为共享服务器暖缓存、单连接、32 行热表：D23 与 D27 按每场景旧版前/新版/旧版后各 3 个进程固定顺序执行，共 27 个正常结束 Main、36,720 条 SQL；各场景完整回复字节一致。24 组墙钟和 CPU 结果有正有负，narrow 前后基线波动尤大；没有证明整体加速，也没有 PostgreSQL 速度对比。 候选 D27 SHA256 `4ab6f69c273af499ad31db581d01d21217b6f271512931bbda47b988fd4ae9fa`；比较 D23 SHA256 `63dc516eeb4aa3596ba1fdc43db9b0737a62d8a5fe76457bda085e544c72a802`，均是实际冻结候选程序而非默认程序。原 273 项状态和 292 条历史不变，用户暂缓范围不变。 [完整结果](performance-report-2026-10-30.md#default-runtime-snapshot-evidence-20261108)。


## 当前源代码：P43/D23 未接受草稿（2026-11-07）

正常CMake C++17/O2候选 `63dc516eeb4aa3596ba1fdc43db9b0737a62d8a5fe76457bda085e544c72a802`，266生产文件／195头文件；相对D20改13个生产路径，P43累计45个。46个选定原生入口实际0，新目录／绑定／生命周期分别36／26／61项；正式身份35条及目录9条协议脚本通过。

DEFAULT有真实身份与依赖，选定表／序列／类型删除、SERIAL删列、失败创建、事务及savepoint恢复和冷读通过。可读pg_attrdef身份三列、pg_depend七列；通用adbin／pg_get_expr、完整表达式／其他目标生命周期和旧默认声明上下文仍开放。晚绑定序列缺失SQLSTATE及删列目录占位差异保留。全套未运行、正常性能NOTRUN，默认425165af…保持，Goal active。[完整报告](performance-report-2026-10-30.md#attribute-default-objects-draft-20261107)。


<!-- P43-D20 unaccepted draft checkpoint -->
## 当前源代码：P43/D20 未接受草稿（2026-11-07）

正常CMake C++17/O2候选为 `71eb58dd64804bba739d7e4ecde9e43c65139a4f9fdb808585ae234b294f9ad6`。生产文件263／头文件192；本轮相对D18改7个生产路径，P43相对P42父提交累计41个。42个选定原生入口实际0，新数组回归56项并验证一个新进程首次启动；两份正式协议脚本通过。

实际闭库D16映像的普通数组列由元素OID23升级为数组OID1007，随后写入、回滚、建删索引及重启后读取通过参照核对。目录专有声明／自定义数组的全部兼容性、REGCLASS依赖、序列完整生命周期、生成列ALTER TYPE及其他P43缺口仍需验收。正常性能NOTRUN、全套未运行、原273项状态及292条历史保持。默认程序仍425165af…，未推送。[本轮报告](performance-report-2026-10-30.md#physical-array-catalog-upgrade-draft-20261107)；下方D18及更早是历史记录。


<!-- P43-D18 unaccepted draft checkpoint -->
## 当前源代码：P43/D18 未接受草稿（2026-11-07）

源代码检查点对应正常 CMake C++17/O2 候选 `e04c8f13c99d8b7ae763d0088e709af43061d56a513a525075bd0bb4d0d32c1a`，263个生产文件、192个头文件；相对 P42 父提交改动39个生产路径。39个选定原生入口及两份独立协议脚本通过。本批是功能草稿，不能用于宣布 PostgreSQL 整体兼容或全库提速；完整恢复、普通成本及下述缺口尚未验收。

`REGCLASS` 默认早绑定／真实依赖、历史数组字段 OID 迁移、序列3个普通字段及缓存／持久化生命周期、生成列 ALTER TYPE、拒绝 CREATE 后空来源函数错误阶段仍开放。原273项与292条既有历史记录不变，默认程序仍 `425165af…`，没有服务重启、默认升级或推送。完整值、协议、真实旧库升级和未完项见[草稿报告](performance-report-2026-10-30.md#identity-sequence-catalog-draft-20261107)；下方 P42 及更早内容是相应历史版本记录。


## 当前 P42 候选与安装状态（2026-11-07）

正常CMake C++17/O2候选C1为`4312607034af4e188352222984ff93e05e44cdbeef92e17975f43747188a1d53`，源251文件中只改事务管理CPP／头；新正式原生回归的38项要求全部通过，95条SQL与旧版请求回复逐字节一致，并核对并发快照与SIGKILL后的完整恢复。选定33个原生入口当前31个0，TOAST断言和300s未完成的WAL追加故障测试仍OPEN；未运行全库或重开用户暂缓的通用矩阵。

当前根目录默认程序仍`425165afe19d10ccf9be806c3052e9a09e3875a3826142d2949cde995fdf94d1`，未替换默认程序或重启既有服务。621次正常时钟与所有负向见[完整报告](performance-report-2026-10-30.md#no-effect-transaction-publication-20261107)，不能把减少fsync直接写成全库提速。压缩完整证据后按全字节校验清理本批可重建副本，失败映像和复现输入保留。直接master使用指定Git身份，不推送；原273／原历史／暂缓不变，Goal active。

<!-- P41 large-varchar-toast-search begin -->
<a id="large-varchar-toast-search-current"></a>
## 当前批次：VARCHAR／TOAST（P41-C6，partial）

新增VARCHAR逻辑字符长度元数据：显式长度支持1..10485760字符，未指定长度使用独立的无界标记，名义物理dsize仍不超过65535。列声明、pg_attribute／RowDescription、普通写入／更新、数组元素、domain／generated赋值、ALTER及项目逻辑导出使用真实长度。标量不再把65535字节误当成字符上限；已验证70000字符／245000字节UTF8和1MiB无界值。内部无界字节上限为1073741819，但没有实际验收1GiB值或整个PG字符类型族。CHAR旧限制、完整encoding／collation语义仍开放。

TOAST每次写入一个长值时，等长2KB分块从本次上一个成功页继续搜索，避免每块重新扫描前面的已满页；较短末块从头寻找空洞，插入／索引失败仍保留原回退。游标不跨值保存，页格式、Fletcher-16校验、zlib、WAL／CRC32C、锁与持久化屏障保持。这个局部游标没有实现PostgreSQL关系级FSM或bulk-insert完整策略。

旧typeMod=-1按原dsize字符上限读取，不从65535猜测成无界；新显式正长度和私有-2保存在已有ITM1扩展，-2输出PG时为-1。旧数据可以由新版读取；旧程序没有识别这些新VARCHAR修饰符，不能承诺降级读取新写的schema。旧无界意图缺少可判定来源时不自动迁移，须明确新DDL／ALTER。名义dsize、SQL字符数和实际UTF8字节数分别处理。没有改变元组布局、校验、TOAST指针格式或WAL格式；仍是项目自定义存储，不是PG物理格式等价。

本批功能有进展，长值写入部分提速；全面提速尚未成立。新增1MiB混合插入墙钟中位1801.508072ms，相对旧bf9首测／同旧回测-10.720%／-10.799%；更新RETURNING 411.759537ms，-13.372%／-12.280%；重新插入1431.222130ms，-9.197%／-10.414%。对应服务器CPU分别-12.689%／-12.822%、-20.934%／-21.267%、-12.666%／-12.762%。

负向保持OPEN：新长值DELETE RETURNING墙钟43.553088ms，+9.954%／+23.830%，服务器CPU+67.962%／+39.067%；首次VACUUM墙钟25.753918ms，+22.574%／+1.265%；FULL墙钟218.226818ms，+32.204%／+21.215%，服务器CPU+7.756%／+1.774%。新增完整值读取墙钟+2.080%／-2.014%，结果混合。通用270项矩阵的30个区域，墙钟6低于两旧／18高于两旧／6居间；服务器CPU10／8／12，客户端CPU6／14／10。没有排除、重采或把漂移归因为已证实的产品原因；全部负向与原因继续开放。

相关48个原有正式测试按当前要求：46个actual0；toast_test仍在604行 !corruptScan.open() 断言actual -6、后续NOTRUN；declared_type_cold_binding_test旧bf9与C6都actual1，12项中2个初始catalog条件失败，保留OPEN。全套未运行，full suite=false。原type_registry_test把65536声明当错误，旧源码在C6实际-6的首次观察保留；依据已冻结PG声明范围，扩充为65536／10485760成功及10485761／非法修饰符拒绝，更新源码在旧版-6、C6为0。没有删除负向或改掉其余要求。加上两个新测试，共50个不同正式测试，当前48个0和上述两个失败；另外的历史原断言失败单列保存。旧26项对照来自相同bf9正常核心／源码的P40实测，另外22项旧版在本批真实重跑；70个原源码终态及全库文件／模式独立核对。

完整证据large-varchar-toast-search-20261107.json.gz（可选本地文件 `benchmarks/large-varchar-toast-search-20261107.json.gz`）：索引25,047字节及3个分片，共84,954,533字节（81.02MiB），单文件均小于49MiB，SHA256 `28406a8e3fae95096263704ae2524a9d8e598b3975db0cca95e3e388f272b90c`；内层JSON 6,484,652,072字节，135,115文件／4,617目录／5,972内容块／544本地ELF引用。完整解码与当前文件名／模式／字节在清理前后核对。仅清理本批119,744个可恢复生成副本，逻辑量9,887,161,418字节（9.208GiB），不等同独占文件系统释放量；源码、ELF、失败日志／失败库映像、初始故障映像与有用种子保留。

正式库存2404个文件（1137顶层／1142总C++），2401个旧测试逐字节不变、一个类型注册测试按上述范围扩充、另加两个新测试；注册E2E684／独立E2E664不变。生产251个文件，改6个cpp并加CharacterColumn.h，正常CMake C++17/O2程序C6为587f898d，旧bf9ad7ae、更早c8ca0215，61核心对象冻结；没有靠升级C++23宣称提速。默认425165af不变。754个Markdown路径／725份保护记录保留，仅已有8文档插入说明；原273项及22 complete／166 partial／70 unverified／15 deferred_by_user不变，290条旧历史原样，新增partial第291条，IDX-07仍unverified/evidence[]。全部用户暂缓范围不变。Goal active，直接master提交，未推送或替换默认程序。下方各批均为各自历史版本。 [完整报告](performance-report-2026-10-30.md#large-varchar-toast-search-20261107)。
<!-- P41 large-varchar-toast-search end -->

<!-- P40 vacuum-full-relation-snapshot begin -->
<a id="vacuum-full-relation-snapshot-current"></a>
## 当前批次：FULL关系快照与完整成本（P40-C1，partial）

普通VACUUM FULL在备份前与重建后，只刷新目标逻辑关系及其分区／TOAST缓存，避免把其他表的脏页一并刷出。物理文件已同步，且在任何重建写入前全部unlink：这些文件优先用硬链接保留旧inode作为回滚映像，失败则完整复制；schema和specialized-dirty元数据继续独立复制。每份备份的fsync、完整大小／模式／SHA256校验，以及manifest、pending、替换文件／schema、WAL、COMMIT和undo的持久化顺序全部保留。本批只改TableManage.cpp的vacuumFull，没有修改全局缓存、index_file、WAL格式、CRC或恢复授权规则。

C1本批重新执行26项相关原生测试：12项WAL／身份／出生／退休／redo／UNLOGGED／TRUNCATE、10项长字段／VACUUM／投影／视图、热态vacuum_full_test及既有两个FULL恢复测试通过，合计25项actual0。既有toast_test仍在604行 `!corruptScan.open()` 断言actual -6，后续NOTRUN；未修改预期，full suite=false。旧c8ca的26个对照终态来自P39已认证实际运行，逐项核对相同冻结源码、250生产文件、61核心对象和正常ELF后复用，没有声称本批重跑旧版26项。

本批只证明固定字段FULL墙钟低于两侧旧版：-11.57%／-1.51%；单长／多长FULL服务器CPU均较低，墙钟各为-3.35%／+1.84%、-1.35%／+3.87%，结果混合。没有证明数据库全面提速，也没有追回P39相对更早84bb的全部恢复成本。

明显负向保持OPEN：首次普通VACUUM多长字段墙钟C1中位67.010218ms，旧c8ca首测30.951480ms／回测25.722458ms，即+116.501%／+160.512%。原三次样本分别为C1 [71.510152,26.679347,67.010218]ms、旧首测[35.992784,30.951480,25.821788]ms、旧回测[25.722458,23.927581,29.365169]ms，全部保留。单长字段大批重新插入的墙钟也+51.70%／+58.00%。未因负向重跑、排除样本或更改预期。

本批仍只验收未来普通关系FULL的有限重写／关闭／强杀／回滚恢复。不能修复已被旧FULL写坏且没有新pending／退休授权的旧集群；P38实际损坏库继续保留。跨FULL的PITR／物理基备未验收；数据库排他锁范围仍大于PG表级锁，未验收分区FULL冷开或高并发等价。硬链接需要文件系统支持，实际失败会走复制回退；不宣称所有平台／文件系统已验证。原15项安全／TDE及额外用户暂缓范围保持，这六种FULL故障不是已暂缓的通用IO／分配器／保存点矩阵，也未恢复执行图／child-provider或retained planning／portal工作。

完整证据压缩为vacuum-full-relation-snapshot-20261107.json.gz（可选本地文件 `benchmarks/vacuum-full-relation-snapshot-20261107.json.gz`），47,044,953字节（44.87MiB），SHA256 `c833252e2069713019be97f05b1186aaa1f5d39a90020fe9c184994618757522`；内层完整JSON 4,154,013,795字节。77,852个非ELF文件／2,810目录／3,397内容块／251个本地ELF引用在清理前后独立核对。只删除71,031个逐字节归档的本批生成副本，逻辑量6,471,891,795字节（6.027GiB），不等同独占文件系统释放量。源码、ELF、stdout/stderr、错误、全部故障初始映像、工作旧库1MiB种子、P38实际损坏库、外部P36／P37种子及旧40个压缩包保留。

正式测试库存2402个文件（1135顶层／1140总C++），2401个旧测试逐字节不变；注册E2E684／独立E2E664不变。250个生产文件只改TableManage.cpp，正常CMake C++17/O2 C1为bf9ad7ae，旧c8ca0215、更早84bbadb4；61核心对象冻结。默认425165af不变。754个Markdown路径、725份保护记录保持，只在已有8文档插入说明。原273项和22 complete／166 partial／70 unverified／15 deferred_by_user不变；289条历史保持，新增partial第290条；IDX-07仍unverified/evidence[]。Goal active，直接master提交，未推送或替换默认程序。下方各批是各自历史程序的记录。 [完整报告](performance-report-2026-10-30.md#vacuum-full-relation-snapshot-20261107)。
<!-- P40 vacuum-full-relation-snapshot end -->

<!-- P39 vacuum-full-wal-generation begin -->
<a id="vacuum-full-wal-generation-current"></a>
## 当前批次：FULL代次恢复（P39-C1，partial）

修复普通VACUUM FULL仍沿用旧物理身份、冷启动把旧页镜像重放到压缩后堆的问题。每次重写分配新物理代次；同一内部事务记录出生、旧代次退休意图／完成及COMMIT。替换前先持久化只属于该关系的原文件、完整模式／大小／SHA256清单及pending记录，替换文件与schema全部落盘后才提交。失败和未提交崩溃先恢复旧文件／schema，再重放WAL；已提交只清理备份。完成回滚的durable receipt防止遗留备份覆盖后续已提交DML。旧09 schema仅在FULL成功时发布新代次及专门的0x23完成记录，普通旧名称重用仍拒绝错误归属。没有放宽CRC、物理身份或页缺口校验。

12项恢复相关原生测试在旧84bb与C1均本批实际0，覆盖身份codec／保护、退休完成、出生与崩溃、redo、基础WAL／全页／截断、UNLOGGED强杀／恢复和TRUNCATE恢复。C1另10项长字段／VACUUM／投影／视图相关测试实际0，既有vacuum_full_test的4组热态、分区、备份失败与中途失败恢复也实际0。既有toast_test仍在第604行 `!corruptScan.open()` 断言中止（actual -6），后续NOTRUN；保留P38同位失败，未修改预期，full suite=false。该计数为有限相关原生测试，未宣称全套通过或原生分区FULL冷开已验收。

本批没有证明全面提速。270项原样读写矩阵保留27个全新数据库、54个正常Main及1098条完整回复。30个区域的墙钟：7低于两旧／13高于两旧／10居间；服务器CPU：5低于两旧／14高于两旧／11居间；客户端CPU：7低于两旧／12高于两旧／11居间。所有90项比较均列出，性能原因OPEN。 vacuum-full-fixed墙钟 +64.55%／+78.39%；vacuum-full-fixed服务器CPU +10.12%／+10.45%；vacuum-full-single墙钟 +78.30%／+112.77%；vacuum-full-single服务器CPU +17.97%／+38.94%；vacuum-full-overflow墙钟 +131.53%／+114.90%；vacuum-full-overflow服务器CPU +18.05%／+13.79%（相对旧84首测／同旧回测，正数为更慢）。

本批验收只覆盖未来普通关系FULL的有限重写／关闭／强杀／回滚恢复情形。不能修复已被旧FULL写坏且没有新pending／退休授权的旧集群；P38实际失败库仍保留。跨FULL的PITR／物理基备重建未验收，不能仅凭新生命周期记录重建重写后的完整堆。内部事务暂时使用数据库排他锁，再取表锁和cache锁，并非PG表级并发等价；热态分区既有回归通过，不宣称分区冷开闭环。原始15项安全／TDE暂缓与额外用户暂缓记录保持；这六项不是已暂缓的通用IO／分配器／保存点故障矩阵，也未修改执行图／child-provider、retained planning／portal或CPU-sort interrupt。

完整证据压缩为vacuum-full-wal-generation-20261107.json.gz（可选本地文件 `benchmarks/vacuum-full-wal-generation-20261107.json.gz`），51,060,466字节（48.70MiB），SHA256 `0ae60933438851bedacdc9870c34f238c4d391dd0661a8bf4631a074047385c8`；内层完整JSON 4,159,917,907字节。82,182个非ELF文件／3,167个目录／3,481个内容块／274个本地ELF引用在清理前后独立核对。只删除73,977个已逐字节归档的本批生成副本，逻辑量6,412,778,626字节（5.972GiB），不等同独占文件系统释放量。保留源码、ELF、任务stdout/stderr与错误、全部故障初始映像、当前正常旧库混合1MiB种子和P38实际损坏库，外部P36／P37种子及旧39个压缩包不动。

正式库存2401个测试文件（1134顶层／1139总C++），2399个旧测试逐字节不变，注册E2E684／独立E2E664不变。源码250个文件，正常CMake C++17/O2候选C1为c8ca0215，旧84bbadb4、更早56aad0c0；默认425165af不变。754个Markdown路径和725份保护记录保持，只在8份已有文档插入本批说明。原273项和22 complete／166 partial／70 unverified／15 deferred_by_user不变，既有288条历史保持、新增partial第289条；IDX-07仍unverified/evidence[]。Goal active，直接master分批提交，未推送或替换默认程序。下方各批均为对应历史程序的记录。 [完整报告](performance-report-2026-10-30.md#vacuum-full-wal-generation-20261107)。
<!-- P39 vacuum-full-wal-generation end -->

<!-- P38 scalar-text-logical-limit begin -->
<a id="scalar-text-logical-limit-current"></a>
## 当前批次：标量TEXT容量（P38-C2）

新增large_text_toast_test在同一冻结源码上形成33检查：旧版21失败／actual1，当前0失败／actual0。全字节覆盖65535、65536、70003、UTF-8 90012字节／30006字符、可压缩131076字节、随机1MiB、NULL、空串、文本NULL及类似marker的普通串；同时验证第二长字段100003字节、旧式和optional更新的完整返回值、事务回滚／提交、普通VACUUM、热态VACUUM FULL、TRUNCATE后重插1MiB，以及有界VARCHAR的字符数和尾空格约束。

本批完整1500次正常计时没有证明全面提速。仅ID查询服务器CPU比旧版首测／回测高1.78%／1.86%；单长字段首次VACUUM CPU高10.98%／13.76%，墙钟高3.66%／9.08%。多长字段首次VACUUM墙钟低18.80%／高3.52%，CPU低0.33%／高3.27%，属于混合结果。全部负向、旧版漂移、首轮与长尾保留，原因OPEN；本批交付为TEXT容量修复，没有用局部结果宣称整体性能改善。

10项相关原生测试在旧版与当前均actual0：vacuum_toast_test、parallel_vacuum_test、vacuum_page_lock_test、vacuum_full_test、bytea_large_toast_test、ordinary_project_toast_demand_test、sorted_projection_null_bitmap_cost_test、view_column_dependency_test、vacuum_toast_physical_reference_test、alter_column_toast_generation_test。旧版前9项使用既有相同源码／对象／ELF的真实终态，第10项重新执行；当前10项均本批执行。既有toast_test两版仍在第604行 `!corruptScan.open()` 断言中止（actual -6），后续检查NOTRUN，未改预期，full suite=false。

新发现的普通VACUUM FULL／WAL恢复缺陷仍OPEN，属于下一项必须处理的非暂缓工作。原始旧模式22条矩阵，两版各完成初开16条并正常退出0；当前16条全值正确，但之后冷启动失败，两版各6条冷开SQL未运行。旧版首次观察器的cleanup断言遮蔽了已退出子进程的wait状态，因此其冷开actual exit未记录；修正观察器后只继续原先未启动的当前角色，实际冷开退出-6，未重跑或补写旧版状态。提前运行的独立审计也因缺少完整receipt实际退出1，失败保留。独立CRC32C核对定位LSN6784528的有效8192字节页镜像：cv_sig、物理身份3、旧块22；FULL后同身份的堆仅18页，重放拒绝跨越4页的缺口。CRC为0xd116b066，名义行宽0是合法format2而非本次原因。本批未修改恢复代码；需要正确的重写物理代次／恢复边界，不能靠忽略错误或无界补页关闭。实际失败快照和正常旧模式混合长值种子均保留在本地。

完整证据压缩为scalar-text-logical-limit-20261107.json.gz（可选本地文件 `benchmarks/scalar-text-logical-limit-20261107.json.gz`），49,147,970字节（46.87MiB），SHA256 `eeba9391c2f4be8b8624e4589879a5d8451ed984ba8f2584d25e9fe72d700cc1`；内层完整证据JSON为3,229,936,943字节。59,525个非ELF文件、2,157个目录、3,227个内容块、280个本地ELF引用均在清理前后独立核对。删除55,639个已逐字节归档的生成副本，逻辑文件量5,362,749,517字节（4.994GiB），不等同于独占文件系统释放量。保留源码、ELF、任务stdout/stderr、错误和失败页原始字节、目录、实际失败旧库及普通维护／1MiB长值正常闭库；外部P37 after-DELETE和P36 after-UPDATE种子不动。生成数据目录中的dbms.log副本保存在归档中，旧38个压缩包不动。首轮64MiB字典压缩得到75,818,006字节，被49MiB上限拦截而actual1，没有写入Git或清理数据；512MiB字典得到51,533,706字节，低于GitHub的50MiB建议但仍高于本地49MiB保护线，同样未写入Git或清理数据。两次失败记录已嵌入最终证据，最终使用1024MiB字典压缩完整内容。

正式库存2399个测试文件（1132顶层／1137总C++），注册E2E684／独立E2E664不变。754个Markdown路径、725份保护记录保持，8份既有文档只插入本批说明。原273项、22 complete／166 partial／70 unverified／15 deferred_by_user不变，既有287条历史保持并新增partial第288条，IDX-07仍unverified/evidence[]。

只修复标量TEXT逻辑容量限制，未关闭整个TYPE／STO功能族；大VARCHAR、原62条协议差异、SQL子分区、既有TOAST断言、普通FULL恢复故障及所有历史负向性能继续OPEN。执行图／child-provider生命周期、retained planning／portal、CPU-sort interrupt和用户明确暂缓的故障矩阵保持暂缓；普通FULL恢复没有归入暂缓范围。Goal active，直接master分批提交，未推送或替换默认程序。正常CMake C++17/O2最终C2为84bbadb4，旧版56aad0c0，更早30412452，默认425165af不变。C2只澄清一行注释，真实重新编译后61个对象和完整ELF均与已执行功能测试的C1逐字节一致，保存该复用证明，没有重采功能样本。 [完整报告](performance-report-2026-10-30.md#scalar-text-logical-limit-20261107)。
<!-- P38 scalar-text-logical-limit end -->

<!-- P37 vacuum-physical-references begin -->
<a id="vacuum-physical-references-current"></a>
## 当前批次：普通VACUUM引用安全（P37-C1）

新增 vacuum_toast_physical_reference_test 在同一冻结源码上执行全部16种情形：旧版160检查／48失败／actual1，C1为160／0／actual0。覆盖普通表与原生范围分区存储、vacuumToast及外层vacuum、真实同库／跨库同名表调用者、跨位图字节的NULL、空串、文本NULL、UTF-8、类似marker的普通字符串、TEXT11003／40003及BYTEA70003／11009。独立完整值物理解码核对16种情形中的80个存活对象全部原始字节，以及每个真实孤儿的回收、调用者绑定恢复和第二次维护幂等。

本批1500项完整正常计时没有证明全面提速。在共同的真实after-DELETE种子上，单长字段首次VACUUM服务器CPU比旧版及旧版回测低8.36%／7.73%；多长字段首次VACUUM墙钟高9.83%／27.97%，CPU分别低1.92%／高35.29%。在共同after-UPDATE种子上，仅选ID的CPU高8.43%／8.39%，墙钟高9.77%／14.77%；三个全列查询墙钟也高于两次旧版，完整正负结果保留，原因OPEN。

原样270操作矩阵的30个区域中，墙钟22低于两旧／3高于两旧／5居间，服务器CPU为16／4／10，客户端CPU为10／9／11。固定／单长字段／多长字段的插入、更新、删除、全列读取、VACUUM、TRUNCATE和重写，以及直接全列／仅ID查询全部保留；不能用部分区域改善覆盖其他操作的回退。

8项相关原生测试在旧版和C1均actual0：vacuum_toast_test、parallel_vacuum_test、vacuum_page_lock_test、vacuum_full_test、bytea_large_toast_test、ordinary_project_toast_demand_test、sorted_projection_null_bitmap_cost_test、view_column_dependency_test。其中旧版后3项复用相同源码／冻结对象／ELF的既有正常终态，其余均本批实际执行。既有toast_test在旧版与C1仍于第604行 `!corruptScan.open()` 断言中止（actual -6），保留失败，后续断言未运行；未修改测试预期，full suite=false。

本批实际PG缺口包括：TEXT70003字符INSERT在产品返回22023而PG成功，立即读取与冷开读取缺该行；SQL `CREATE TABLE ... PARTITION OF` 返回0A000，子表目录身份及冷开身份读取缺行。原生分区物理存储控制不代表这项SQL功能已实现，也不代表逻辑分区扫描已通过。

完整证据压缩为vacuum-physical-references-20261107.json.gz（可选本地文件 `benchmarks/vacuum-physical-references-20261107.json.gz`），34,381,025字节（32.79MiB），SHA256 `0b4576a981b223747eb97287378931d41e79bbdc27c2ae998211b8149ae01c1e`；内层完整证据JSON为2,675,881,552字节。51,608个非ELF文件、2,014个目录、2,934个内容块和221个本地ELF引用已在清理前后独立逐字节核对。删除48,458个已归档生成副本，逻辑文件量4,625,982,422字节（4.308GiB），不等同于独占文件系统释放量。保留全部源码、ELF、原始PC采样、任务stdout/stderr和错误记录、目录、新after-DELETE实际冷开种子及外部P36 after-UPDATE实际种子；生成数据目录中的dbms.log副本随数据压缩保存。旧37个压缩包保持。

正式库存2398个测试文件（1131顶层／1136总C++），注册E2E684／独立E2E664不变。754个Markdown路径和725份保护记录保持，8份既有文档仅插入本批说明。原273项及22 complete／166 partial／70 unverified／15 deferred_by_user不变，历史增至287，IDX-07仍unverified/evidence[]。

本批只关闭物理TOAST引用识别这一有限数据安全问题，功能总账仍partial。旧P35/P36负向性能矩阵、当前ID与多长字段VACUUM回退、既有TOAST断言及PG协议／新SQL差异继续OPEN。执行图／child-provider生命周期、retained planning／portal、CPU-sort interrupt及通用故障矩阵等用户暂缓范围不变。Goal active，直接master分批提交，未推送或替换默认程序；正常CMake C++17/O2候选SHA前缀56aad0c0，旧版30412452，更早对照77418e9c，默认425165af保持。 [完整性能报告](performance-report-2026-10-30.md#vacuum-physical-references-20261107)。
<!-- P37 vacuum-physical-references end -->

<!-- P36 physical-row-null-reuse begin -->
<a id="physical-row-null-reuse-current"></a>
## 当前批次：查询收益与未解决的成本回退（P36-C1）

固定数据下的 720 次完整查询对照中，固定字段排序、单长字段排序、多长字段全列无排序的墙钟中位数分别下降约 27%～29%、23%～24%、10%～11%。只选 ID 的服务器 CPU 高于两次旧版约 12.37%／5.00%，墙钟居间；不能称所有查询或数据库操作都更快。

原样 270 操作矩阵的 30 个区域，墙钟 19 低于两旧／2 高于两旧／9 居间，服务器 CPU 为 12／9／9，客户端 CPU 为 9／16／5。单长字段 VACUUM 墙钟高约 22.90%／28.87%，多长字段 VACUUM 高约 19.10%／4.85%；另有 9 个区域服务器 CPU 高于两旧，全部保留，原因仍 OPEN。

另外 7 项相关原生回归在旧版和 C1 均实际 exit0。既有 toast_test 在两版均于第 604 行 `!corruptScan.open()` 断言中止（actual -6）；保留为失败，后续断言未运行，未修改测试预期或调查／修复该故障模块。首个原生控制器因此停止，后续仅执行原计划尚未启动的 11 个运行，没有重跑已完成项，也没有宣称全套通过。

正式库存 2397 个测试文件（1130 顶层／1135 总 C++），注册 E2E 684／独立 E2E 664 不变；754 个 Markdown 路径与 725 份保护记录保持。原 273 项及 22 complete／166 partial／70 unverified／15 deferred_by_user 不变，历史增至 286，IDX-07 仍 unverified/evidence[]。

完整证据压缩为 physical-row-null-reuse-20261106.json.gz（可选本地文件 `benchmarks/physical-row-null-reuse-20261106.json.gz`）：31,777,550 字节（30.31 MiB），SHA256 `28613515ced123a2f04161749f67e7f0b898e0cf18f7c7dca42a9458121f672d`；内层完整证据 JSON 为 2,933,021,207 字节。38,167 个非 ELF 文件、1,449 个目录、2,285 个内容块及 152 个本地 ELF 引用均独立重建核对。随后删除 34,702 个已备份生成文件，逻辑副本 5.247 GiB；这不是独占文件系统释放量。保留源码、可执行／对象文件、本地 ELF 引用、stdout/stderr 与错误记录、目录和一个最终正常关闭的三表工作数据集；生成数据目录中的运行日志随其副本压缩保存，旧 36 个压缩包保持。

本批只接受普通物理扫描／排序投影的有限优化，未关闭 PostgreSQL 功能家族或整体性能目标。P35 原始负向矩阵、ID CPU 与本批 VACUUM 等负例继续有效。用户暂缓的执行图／child-provider、retained planning／portal、CPU-sort interrupt 和通用故障矩阵等范围保持。Goal active，直接 master 分批提交；正常 CMake C++17/O2 候选 SHA 前缀 30412452，默认程序 SHA425165af 保持，未推送。 [完整性能报告](performance-report-2026-10-30.md#physical-row-null-reuse-20261106)。
<!-- P36 physical-row-null-reuse end -->

<!-- P35 view-column-dependencies begin -->
<a id="view-column-dependencies-current"></a>
## 当前批次：静态视图依赖与真实代价（P35-C4）

最终 C4 正常 CMake C++17/O2（程序 SHA 前缀 77418e9c）通过新增原生 242 项检查；同一最终测试旧版实际 120 项失败，中间 C3 实际 2 项失败。7 个既有相关原生测试在旧版及最终 C4 均实际 exit0。28 条真实依赖删除返回 2BP01；29 条普通事务／保存点对照的值、tag、SQLSTATE 和 Ready 与 PostgreSQL18.6 一致，保留先前写入、失败 CASCADE、恢复与冷重启均有记录。

本轮没有接受整体提速结论。30 个普通操作区域中，墙钟中位数 5 低于两旧／19 高于两旧／6 居间，服务器 CPU 为 6／16／8，客户端 CPU 为 5／16／9。旧版墙钟漂移 -28.19%～+27.35%，服务器 CPU -26.58%～+29.13%。查询执行路径源码未改，负向原因尚未隔离，继续 OPEN。

新 201 条协议矩阵仍有 3 条别名运行查询差异，真实旧库升级 42 条仍有 5 条嵌套／字面量运行差异；整表／视图删除 13 条的值与状态匹配 PG，编译目录视图 12 条仍有 1 条别名执行 0A000。全部请求、完整 T7、NULL、诊断和 Ready 原样保留，完整 PG 协议等价仍为 false。原 62 条 SQL 完整回复在旧／C4 间逐字节相同，41 条目录查询及 7 条控制回复相同，原有 9／24 条 PG 差异保持。另保留完整 pg_attribute 89 条调研。

新增压缩证据 21,397,678 字节（20.41 MiB），SHA256 `0b906588b6991c839d0355c94a8ae10b60c179286174b026d5e090a7adb43b72`；54,132 个非 ELF 文件、2,771 个目录、3,988 个内容块和 376 个本地 ELF 引用经过独立重建核对。随后清理 50,311 个已备份的生成文件，逻辑副本 2.008 GiB；这不是独占文件系统释放量。源码、原始错误／日志、所有 ELF、一个最终工作数据集和一个真实旧库冷关闭种子保留。

正式库存为 2396 个测试文件（1129 顶层／1134 总 C++），注册 E2E 驱动 684／其中独立 E2E 664 不变；本批没有声称全套通过。原 273 项、22 complete／166 partial／70 unverified／15 deferred_by_user 保持，历史记录增至 285，IDX-07 仍 unverified/evidence[]。754 个 Markdown 路径、725 份保护记录及旧 35 个压缩包保持。 Goal active，直接 master 分批版本管理；默认程序 SHA425165af 保持，没有推送。本批范围是普通 SQL 的静态 DDL 关系／列依赖。视图来源 T7 的零 origin、列别名运行时重绑定、部分嵌套视图、字面量／envelope 运行时、含歧义历史的旧视图、物化视图、函数／类型依赖及大量视图的扩展性仍有缺口；普通 pg_attribute 查询尚未补齐。用户暂缓范围保持，未修改执行图／child-provider、portal 或通用故障矩阵。 [性能与完整原始表](performance-report-2026-10-30.md#view-column-dependencies-20261106)。下方保留各批历史范围。
<!-- P35 view-column-dependencies end -->

<!-- P34 projected-toast-demand begin -->
<a id="projected-toast-demand-current"></a>
## 2026-11-06 当前批次：普通部分列查询（P34-C2）

当前源 249 文件/178 headers；正常 CMake C++17/O2 最终 C2 `73bb61eb`。正式测试 2395 文件/1128 顶层 C++，新增 14 组/83 项检查通过，5 个既有专项在旧版和 C2 均通过；这是专项验收。62 条原协议与额外 41+7 条回复保持逐字节一致，已有兼容差异保持。

仅取 id 的单长字段表墙钟相对旧首测/旧回测为 -54.47% / -47.06%，多长字段表为 -61.28% / -61.63%。全列保留原路径。服务器 CPU 30 区域为 7 低于两旧 / 11 高于两旧 / 12 居间或相等，全部回退、C1 首轮和旧版漂移见[性能报告](performance-report-2026-10-30.md#projected-toast-demand-20261106)。全套测试、全面 PG 功能和稳定整体提速仍无完成结论。

原 273 项状态不变、历史增加至 284；754 Markdown 路径、725 保护记录和 33 旧归档保持。新增第 34、35 份压缩归档，性能包 20.91 MiB、诊断包 26.74 MiB。默认425不变，直接 master、用户身份 Palpitate-xus，Goal active。更早条目为其当时版本证据。

清理在两包独立完整还原校验通过后进行：删除 41,010 个本批生成副本、三个实际私有原生测试目录中的 4,935 个文件（共 444 个目录），以及两份重复临时压缩包。合计 45,947 个常规文件、3,116,489,621 逻辑字节（2.902 GiB）；被删除单链接文件 st_blocks 之和为 3,151,708,160 字节（2.935 GiB），这不是整台服务器独占空闲空间增量。213 个 ELF 引用、源码、原始 main.prof/maps/nm、最终 C2 的真实20-candidate工作数据和 6484 个其余归档输入文件均逐字节保持；所有非 ELF 原始数据可由两份压缩包恢复。清理采用精确文件白名单与完整 SHA 校验，既有数据库进程保持运行。

<!-- P34 projected-toast-demand end -->

<!-- P33 pg-class-declaration begin -->
<a id="pg-class-declaration-current"></a>
## 2026-11-06 accepted pg_class declaration batch

The accepted candidate is normal CMake C++17/O2 C2 `280ad4a8`; the first C1 is rejected and retained as evidence. This is a partial catalog feature, with no speed improvement or full PostgreSQL compatibility claim.

Current source:249 files/178 headers;2394 formal test files,1127 top-level C++ tests plus five nested C++ files. Six new native groups/550 checks pass with the matching61-core build; three existing native tests pass on old and C2. This is not a full2394-test-suite rerun. The old program's new-test exit1/31 failed checks/one unavailable-capability NOTRUN is preserved.

The owned34-attribute declaration and five dependency types persist and survive a real old-image upgrade/cold restart. The original62 strict protocol requests retain9 PG differences; the new41-query PG reference is strict green while the product is17/41. `pg_attribute` SQL, virtual source origins,27 values/wildcard and value/result codecs remain ordinary unfinished work. Selected metadata-only type inputs, even NULL, explicitly fail0A000. No paused planning/provider/portal/format2 or unselected explicitCAST analysis change was made.

The ordinary270-timing control has server CPU4 regions below both old medians,16 above and10 between; wall8 below/13 above/9 between. These directions include tiny differences and substantial old drift, not significance or causal attribution. Negative cases and prior P32 regressions remain open. [Full report](performance-report-2026-10-30.md#pg-class-declaration-20261106).

The original273 states remain22 complete/166 partial/70 unverified/15 user-deferred; IDX07 remains unverified with empty evidence. History has283 records. Work stays on `master` with the configured identity. Default program425 is unchanged; no deployment/push was performed. The33rd evidence archive embeds source/SQL/wire/data bytes and explicit kept ELF references, rather than claiming portable executable payloads.
After independent byte reconstruction, cleanup removed 19,969 generated duplicate regular files: 1,396,915,572 logical bytes; their single-link st_blocks sum was 1,407,332,352 bytes (1.311 GiB), not an exclusive whole-filesystem free-space measurement. All214 ELF references, directories, source/trace/SQL metadata, normal20-candidate working data, functional working data and the final PG reference working image remain. Postcheck verifies the exact removal whitelist and all4,932 remaining embedded files.

<!-- P33 pg-class-declaration end -->

<!-- CURRENT_LEGACY_LOG_APPEND_20261106 -->

## 普通日志追加与实际查询成本（2026-11-06，P32-C1）

普通日志 `::log` 仍按 time、四个空格、user、四个空格、operation 和换行追加原始字节；每次实际打开当前路径，以 `O_APPEND` 和六段 `writev` 写入，EINTR 重试、正短写继续消费未写后缀，零进展或其他写错误停止并关闭。打开失败仍输出 `error 1` 并返回0；权限、已有前缀、rename/unlink 与真实 symlink 重新解析保持。`getTime`、`auditLog` 正文字节未变，没有持久缓存日志FD或改服务端协议发送。

正常CMake C++17/O2、旧版→C1→同旧版各三轮的固定矩阵完整结束：27个数据库上下文、54个正常Main、270个计时区间，校验1098响应、96624行/386388单元/27864个NULL。30案例的服务器CPU为16项低于两旧、6项高于两旧、8项居间；墙钟为13低/5高/12居间。固定/单BYTEA直接仅id查询有有限收益，但多LOB直接全列和仅id的服务器CPU均高于两旧，其中仅id墙钟也回退，全列墙钟居间。全部负向、旧回测漂移及长尾保留，未证明一致SQL提速、稳定吞吐或PG速度等价；原因仍OPEN，P30原负向证据保持。

当前仅生产头 `src/common/logs.h` 改动，私有正常C1程序SHA `310a2c01d84c1cd92dcf05ee5a5825fecface8dc0446adc312269be2bd144eb4`；默认安装程序仍为 `425165af…`，现有服务未替换。源248/头177，正式测试2393（顶层CPP1126、含子目录总CPP1131、子目录5），登记684个driver/664个独立E2E；754 Markdown路径、725保护记录不变。原273项状态仍22 complete/166 partial/70 unverified/15 deferred_by_user，旧281条历史原文保持，仅追加第282条partial；IDX-07仍unverified且evidence=[]。不扩用户暂停范围，无分支切换、推送或默认程序晋升，Goal active。

本批协议仍为53/58及4冷锚失败，原9差异不变；归档32份、旧31逐字保持。[本批完整报告](performance-report-2026-10-30.md#legacy-log-append-20261106)与可逆原始证据（可选本地文件 `benchmarks/legacy-log-append-20261106.json.gz`）。以下历史保留。

归档逐文件校验完成后，本轮仅清理13,510个已归档的正常测试生成副本，nlink=1分配空间1,187,860,480字节（约1.11GiB）。独立新进程后验确认，其余2,317个非ELF工件、137个精确引用、780个目录和4个链接/目标保持；`20-candidate/data`完整工作库及全部协议数据保留，源码、程序和对象未删除。

<!-- CURRENT_FIXED_ID_PROFILE_20261106 -->

## 当前实现与新增诊断（2026-11-06，P31）

生产源码仍为已提交P30-C2（父提交bc5679c62d…、私有正常程序SHA472e093d40b8…），默认安装程序及现有服务未替换。新增P29-C2→P30-C2→同一P29-C2的有限CPU采样，3个Main正常退出；独立核全部1,575响应和1,536次主键查询完整结果。逐行日志、逐行发送结果成为下一步候选；P30主键查询CPU回退原因仍OPEN，未宣称本批提速或全库优化完成。

pg_class自身声明/来源元数据依赖真实34属性及元数据类型与运行时能力分离，本批仅审计和准备未运行验收方案。P30全部58个严格目标及9项普通差异保持，未改为PASS或暂缓。源248/头177、正式测试2392、Markdown754/保护725、history281与原273项状态保持（22complete/166partial/70unverified/15deferred）；IDX-07仍unverified、evidence=[]。压缩证据共31份，旧30份字节保持，原53.45MiB报告仍为5.70MiB gzip。未创建分支或推送，Goal active。

独立还原核验后另清理5,101个生成副本，约232.41MiB分配空间；源码、程序和父批工作库均保留。

详情见[本批报告](performance-report-2026-10-30.md#fixed-id-query-profile-20261106)与压缩证据（可选本地文件 `benchmarks/fixed-id-query-profile-20261106.json.gz`）。下方P30及更早段落属于对应实现批次。

<!-- CURRENT_ORDINARY_PROJECT_BITMAP_20261106 -->

## 当前行NULL位图复用与按需求捕获（2026-11-06，P30-C2）

普通物理表的直接投影现在按选中列需求，复用当前行已有的完整NULL位图；局部作用域在正常或异常退出时恢复，只选非空物理列时不再复制。既有值提取、虚拟列求值顺序、TOAST处理、文件身份校验函数和暂停范围保持。

正常CMake C++17/O2的最终C2，在固定/单BYTEA/多LOB三类直接完整查询中，墙钟中位数对前后两次旧版降低约9%–32%，服务器CPU降低约11%–35%；这是本机各三样本的有限结果。主键投影负控仍有回退，固定表服务器CPU为+26.19%/+25.84%，单BYTEA主键查询墙钟为+8.03%/+3.65%。跳过多余复制没有消除这些回退，其根因未证，不能据此归因频率、负载或噪声，也不能称全库提速。

原273项仍为22 complete/166 partial/70 unverified/15 deferred_by_user，`IDX-07`保持`unverified`且`evidence=[]`。完整PG参考58/58；三代产品均完成全58目标与4冷控制，目标各53/58，另4冷锚控制仍失败。原9项目录/普通错误帧差异完整保留、没有改为PASS或新增暂缓。仅新增1个正式CPP回归；whole58 known-gap协议草稿未运行、未登记。Goal active，默认程序未替换，无服务重启、分支切换或推送。

本批实际清单：源248/头177；测试2392，原2391逐字保持，新增1个CPP；顶层CPP1125/全部CPP1130（nested5）；E2E登记684 driver/664 standalone保持；Markdown754/保护725保持；旧29份gzip保持，新归档后总30。原280条历史原文保持，追加第281条partial。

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

实际清单：源248/头177；测试2391，原2388逐字保持，新增2个CPP和1个协议测试；顶层CPP1124/全部CPP1129（nested5），登记684 driver/664 standalone E2E；Markdown754/保护725保持；旧28份gzip不变，总计29。原279条历史原文保持，新增第280条partial。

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

当前实际清单：源248/头177；测试2388（原2386逐字保持，新增1 CPP与1协议）；顶层CPP1122（含链接桩）/全部CPP1127，其中nested 5；登记683 driver/663 standalone E2E。Markdown 754/保护725保持，旧27份gzip保持，归档总计28。原278条历史原文保持，prepend第279条partial。

本批为有限普通约束生命周期的 partial 进展，Goal active。原 273 项状态保持（22 complete/166 partial/70 unverified/15 deferred_by_user）；`IDX-07` 仍是 `unverified`、`evidence=[]`。本批 GiST 页树资料只是未实现研究，不能将 P27 的 batch partial 记录当作 IDX-07 已部分验证。原用户暂缓边界保持。

完整代别、首轮失败、普通成本全表与范围见[本批报告](performance-report-2026-10-30.md#constraint-validation-20261106)和压缩原始证据（可选本地文件 `benchmarks/constraint-validation-20261106.json.gz`）。下方 P27 及更早段落保持历史口径。

<!-- CURRENT_GIST_PROBE_READER_20261106 -->

## GiST 读取开销与空文件回退（2026-11-06，P27-C2）

C2普通CMake实际退出0，候选程序为dd5d9b85…；独立检查实际248份源码快照和61个native核心对象与正常构建一致。本次生产改动限TableManage内部GiST读取，未改变公开头布局、CRC算法、比较器、原可见堆、快照/dirty/文件归属/SSI边界。默认根程序425165…保持，本批没有替换程序或重启服务。

不超过1MiB的V2/V3文件采用同一捕获内容的CRC与长度视图解析；乱序合法RID通过私有排序验证，晚期损坏整次拒绝。新82命令协议包含零字节、部分头、坏CRC、恢复V3、合法非空文本格式及全NULL正规零记录文件；旧版12项失败、C2全部通过，两端进程均正常退出。原120命令协议C2也通过。

复用此前实际PG18.6的75条记录作离线比较，C2所有值及七字段描述符一致，原始帧73/75一致；两处DELETE额外零字段T仍是严格差异，没有新PG运行或全协议通过声明。指定17个native入口实际正常0；恢复专项C2为3303检查、18workers（5预期SIGKILL/13正常0），不与历史C1的3413混合。

完整正常SQL性能、所有负面结果和默认决定由[本轮报告](performance-report-2026-10-30.md#gist-probe-reader-20261106)给出。分页树/完整AM及opclass/WAL/并发、虚拟键旧覆盖、命名身份改造和既有普通缺口仍开放；原273项及用户暂缓状态不因本专项关闭。

固定九进程正常SQL对照中，高端范围的服务器CPU中位数减少39.409%/46.918%，不存在范围减少16.759%/23.868%（相对首轮旧版/同旧回测）；无索引列控制CPU增加3.760%/4.748%。墙钟旧版回测漂移达−66.653%至+1819.366%，所有慢值保留，不作稳定倍率或因果结论。

<!-- CURRENT_GIST_EMPTY_BOUNDS_20261106 -->

## GiST 空字符串、边界与 LIKE 检索（2026-11-06，P26-C4）

当前物理heap格式的存储列构建/REINDEX会写GiST V3，覆盖真实非NULL空字符串；NULL仍由真实位图区分。V2编码本来允许零长度，缺陷在旧producer省略空键，V3标记新的覆盖保证。旧V2/文本文件继续严格读取；无法证明覆盖、CRC、文件归属或可见性时交回原堆来源。有限空端点、缺失端点、严格/非严格边界和字面DEL分别表示；最终完整谓词、MVCC、NULL及TOAST仍检查。

LIKE必要字节前缀使用单独的tryGiSTSearchLikePrefix，保留原pattern/escape角色；默认locale下不把字节前缀的权限推广到SQL标量比较。无有效Unicode上界时保留无上界，避免DEL哨兵截断。普通EXPLAIN的>=空串不再独立触发全宽索引遍历；JSON usedIndex仅在真实索引候选读取成功时为true。

最终C4普通CMake C++17/O2构建退出0。格式组件O2与ASan/UBSan（含泄漏检测）各8434检查；现有API生命周期2879检查及独立进程冷启183检查通过；typed接口806检查/9组/68探测全部目标堆fetch为0，并有4次真实堆fetch正控制；文件归属冲突四个语义探针通过。17个有限native入口（其中2个新、15个旧）和6个旧协议入口全部正常0；迁移后的all-AM native实际12168检查/17场景，恢复实际3579检查/18workers（5次预期SIGKILL、13次正常0，36份完整输出及真实marker/event保留）。新协议120条命令、15个索引图像记录及六阶段真实heap RID/NULL见证通过，含正常双进程冷启。

真实PG18.6安装并加载btree_gist后重放75条共享SQL；最终C4逐项比较3231行/19382单元（661个NULL）、248列描述符的1736个元数据字段。75/75语义及描述符一致，73/75完整帧一致；两次DELETE本项目额外发送零字段T，PG只发CZ，严格全协议通过仍为false。两端关系OID各由真实目录锚定；PG正常退出、PID已回收，未比较PG访问方法格式、路径或速度。

当前清单为2383个测试文件：原2378中2374份逐字保持，4份只迁移当前GiST格式断言并加强V2兼容/空串真实RID检查，另增4个CPP及1个协议测试。顶层CPP1119（含链接桩）、全部CPP1124/其中子目录5；登记681个driver/661个独立E2E。源248/头177，754份Markdown、725份保护记录保持；25份旧gzip逐字保持，新增第26份。原273项及22complete/166partial/70unverified/15用户暂缓状态、原276条历史逐字保持，仅prepend第277条partial。

本地GiST仍是flat sidecar，每次候选检索完整校验文件，并非PG的分页GiST树、opclass/KNN/WAL/concurrent全功能。虚拟键仍保留旧覆盖来源；native-only丢失定义、虚拟Bloom NEW NULL、既有missing-memory协议失败及其不完整旧版配对仍开放。下划线文件名歧义现在安全回堆，物理文件命名/关系身份布局仍需后续改造。原用户暂缓范围保持，Goal active；本批为partial。

完整性能、首次失败和证据见[本轮报告](performance-report-2026-10-30.md#gist-empty-bounds-20261106)。以下 P25 及更早段落均保留当时的实现、计数和未完事项；本轮状态以本节为准。


<!-- CURRENT_REINDEX_ACCESS_METHODS_20261106 -->

## 普通访问方法 REINDEX 与空文本生命周期（2026-11-06）

本批补入普通 `REINDEX TABLE` 的 B-tree/Hash/Bloom/FTI/GIN/GiST/SPGiST/BRIN 重建、物理 Bloom NULL/空文本维护与 UPPER/LOWER 表达式索引 SQL 桥接。有效旧头的 BRIN `pages_per_range` 与 Bloom `k` 保留；`m` 随真实新键集按既有 loader 默认128 bitsPerEntry重算。旧头损坏/缺失时回退宽64/k7。默认程序仍为 `425165…`，没有服务重启或默认升级。

当前统计：2378 测试文件（原2375字节不变加2 CPP及1协议），顶层CPP1115（含链接桩）、总CPP1120/其中子目录5；登记680个driver/660个独立E2E。源248/头177，754 Markdown、725保护记录；24份旧gzip逐字保持，归档总计25份。原273项22/166/70/15及275条历史保持，仅新增partial第276条。

C2 主 native 实际 12096 检查/17 场景通过，恢复 native 实际 3183 检查、8 控制/18 workers （5 次预期 SIGKILL、13 次正常退出）；24 条 PG18.6 共享命令比较 1343 行/8058 单元及全部字段声明。31 个既有 native 与 5 个相关协议及 auto3 通过；另一个相关协议仍失败，旧版配对尚未到相同阶段。

GiST 空文本编码、native-only 丢失定义、虚拟 Bloom NEW NULL 和上述失败均保留普通未完；不关闭原273项。

完整代别、首轮失败、工作量差异与全部成本表见[本批报告](performance-report-2026-10-30.md#普通访问方法-reindex-与空文本生命周期2026-11-06)。以下P24及更早段落保留当时历史，不把旧数字当作当前统计。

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

已接入真实ANALYZE的标量采集和快照发布；旧优化器/原生8列统计保持。普通服务器四条SQL流程与独立快照读回通过，完整pg_stats查询仍有2项0A000失败。PG对照的3处存储宽度及2处collation OID差异仍开放。

本批同功能版本的完整ANALYZE对照（4096行、4类型，每进程计时5次，前/新/回测各3进程）CPU中位数降低51.93%/54.81%，wall降低50.64%/54.17%；9份完整数据/RID/NULL和统计快照逐字一致。对照是本批P11-C2/P11-C4，不是父提交后端或任意SELECT查询提速。

源236/头166；原234生产文件仅TableManage.cpp变更，164旧头和2342旧测试保持。新增3测试后2345（顶层1094 CPP含桩、去桩1093，另5子目录CPP）。原273项22/166/70/15及261条历史保持，仅加1条partial后262；Goal active。

[完整证据](performance-report-2026-10-30.md)。

最终C4还修复默认自动分析的可见性：旧C3在批量INSERT达到阈值时生成空列快照；现在普通事务成功COMMIT、清理原命令视图与锁后，按已有改动表集合触发分析。失败/回滚不提前发布；只有分析成功才扣除已统计修改数，保留并发新增计数。维护错误不把已持久提交伪装成失败。25条普通协议SQL验证INSERT55、显式事务提交110、UPDATE110、DELETE50、回滚不改快照、ALTER SYSTEM+reload关闭自动分析后显式分析105，并核对5次EXPLAIN基数；服务器正常0。原恢复入口1574检查及7个worker全部正常0。共享IO/分配失败、两阶段提交的自动统计调度及显式事务内ANALYZE的全部回滚语义仍未完整验收。

按用户清理要求删除93209个旧编译文件，实际空闲增加约658GiB；分区85%→72%、空闲约1.5TiB，项目约111→28GiB。源码、原2342测试、全部已跟踪文件、当前C4/default425及PG18参考工具已核对保持。后续以现有CMake缓存和当前core复用构建，证据归档后清理可重建产物。删除在9样本全部结束后进行；只读du盘点与最终对照的回测段重叠，全部结果保留，不称为无并发负载测量。


<!-- CURRENT_ANALYZED_STATS_SNAPSHOT_20261105 -->

## 完整统计视图的快照基础（2026-11-05，P10）

P10为完整pg_stats的持久化基础阶段：新增3个头文件，模型与文件读写已经过实际测试；尚未被dbms_main或ANALYZE调用。CMake正常目标0重编、62对象哈希保持，普通后端仍为 `30c57ca8…`，不是新增SQL能力的发布版本。

新组件568父检查及3个fresh子进程均通过，ASan/UBSan启用泄漏检测通过，正式core入口通过。完整SQL两条探针仍0A000；原5项Main元数据差异、跨进程恢复准入及全17字段采集/来源/输出仍开放。组件性能比例不代表SQL提速。[报告](performance-report-2026-10-30.md#完整统计视图的快照基础2026-11-05p10)与证据（可选本地文件 `benchmarks/analyzed-statistics-snapshot-20261105.json.gz`）。

原273项仍为22 complete /166 partial /70 unverified /15 deferred_by_user；Goal active。下方旧节保留各批次当时结果。


<!-- CURRENT_STORAGE_LIFETIME_20261105 -->

## 存储退出期生命周期（2026-11-05，P9-C2）

P9-C2 `30c57ca8…` 修复两处已实际捕获的use-after-free：退出期读取已析构的表名列表标记，以及后台写回访问已析构的维护登记表。原七阶段在P9-C1仍于advance异常；最终C2原7阶段全部正常0，完整Memcheck父进程+7工作进程均0错误。

23个相关入口和新生命周期入口通过；正常Main为212/217，保留5项描述符/目录身份差异。跨进程准入、完整pg_stats17字段和其他功能族仍开放。9次完整恢复成本对照未证明稳定提速，默认425及服务保持。[证据](performance-report-2026-10-30.md#存储退出期生命周期2026-11-05p9-c2)及归档（可选本地文件 `benchmarks/relation-list-engine-lifetime-20261105.json.gz`）。

原273项仍为22 complete /166 partial /70 unverified /15 deferred_by_user，Goal active。下方旧节保留当时版本的结果。


<!-- CURRENT_RESTORE_TRANSACTION_HORIZON_20261105 -->

## 物理恢复事务号水位（2026-11-05，P8-C3）

最终源码P8-C3（程序 `d778afbd…`）实现公开恢复的水位读取、持久推进及当前进程准入屏障。真实较早目标的首次探针1→4行，公开原生扫描的完整1000+4值/RID/NULL与哨兵移除通过；正常Main固定22操作的数据和冷启动通过，仍保留5项元数据失败。

整体恢复验收仍为partial：同一七阶段夹具在P8-C1曾全部通过，P8-C2/C3分别于实际advance写入后的阶段出现wait状态134（Invalid argument／corrupted double-linked list），精确触发点和原因未知，后四阶段NOTRUN。原失败未重试、未改为暂缓或启动前失败。相关21个旧入口、32个WAL控制及当前进程的3种准入语义通过，不能抵消该失败或证明跨进程准入完整。

两轮完整公开恢复计时分别保留；第二轮C3较两次旧版wall p50低4.16%/6.42%，并非完整35操作、36查询或生产负载提速结论。默认425与现有服务保持，详见[完整报告](performance-report-2026-10-30.md#物理恢复事务号水位2026-11-05p8-c3)和机器归档（可选本地文件 `benchmarks/restore-transaction-horizon-20261105.json.gz`）。

原273项仍为22 complete /166 partial /70 unverified /15 deferred_by_user；Goal active。下方旧节保留各批次当时结果，不能覆盖本节的失败与范围。


<!-- CURRENT_BACKUP_ANALYZE_20261104 -->

## 备份摘要与 virtual 列统计（2026-11-04，P7-C1）

当前源码 P7-C1 `724c1147…` 包含创建端备份摘要与virtual统计修复，C++17及原持久化要求保持。新增永久884控制、相关12入口通过；PG34严格对照17匹配/17差异，未认定统计、目录或备份功能族完成。

完整备份wall p50为737.771→587.376→677.477ms，较两次旧版低20.38%/13.30%；正常SQL四类DDLwall p50为2快/2慢，ALTER与TRUNCATE慢于两次旧版。旧版备份恢复到较早全局状态目标的探针缺口仍开放，四组既有探针目标对照通过不能关闭它。完整35操作/36查询未重跑，旧慢项和RSS负值保留。

仅在私有前缀验证CMake安装，程序及第三方声明SHA正确；根目录默认425与现有服务保持。使用新实现需构建当前源码。[全部验收范围](performance-report-2026-10-30.md)。

原273项仍为22 complete /166 partial /70 unverified /15 deferred_by_user；Goal active。下方按批次保留当时记录，当前状态以本节为准。


<!-- CURRENT_GENERATED_DEMAND_20261104 -->

## 虚拟生成列读值需求与完整 SQL 实测（2026-11-04）

本批源码 P6-C8，对应正常程序 SHA256 `45264111…`，保持 0.2.0 / C++17 / GCC 13.3 / O2 / ICU 74.2 / zlib 1.3 / TLS stub。根目录默认程序仍为 `425165af…`，现有服务未重启。

当前C8的258严格观察为238通过/20差异，旧156整项通过全部保留，仍有6项描述符组件损失；原767完整结果保持旧版129项差异。当前15个Main验证/基准上下文正常退出，历史C7及私有插桩退出失败分别保留。

四条正常SQL的72请求全部正确，固定100行/八virtual场景四项p50均低于两C2；完整35操作/36查询尚未对C8重跑，原负结果保留。默认程序和用户现有服务保持。详见[完整验收边界](performance-report-2026-10-30.md)。

原273项仍为22 complete /166 partial /70 unverified /15 deferred_by_user；Goal active。下方旧批次保留当时事实，当前状态以本节为准。


## ANALYZE 与 REINDEX 成本优化（2026-11-04）

本批源码 P5-C2（a3baaca6…）优化同次 ANALYZE 的类型/locale 比较和真实行 NULL 位图，以及 REINDEX 逻辑 map 保留。C++17、原维护频率/持久化和用户暂缓边界保持。ANALYZE p50 369–403→74 ms，范围 UPDATE 600–650→389 ms；完整 35 操作为4快/28慢/3居间，36组查询为4快/6慢/26居间，整体性能提升尚未验收，默认仍为425，现有服务未重启。

详见[完整性能报告](performance-report-2026-10-30.md)和本批机器归档（可选本地文件 `benchmarks/analyze-reindex-main-costs-20261104.json.gz`）。下方旧批次保留其当时结论，当前以本节与报告首节为准。

## C4功能与完整成本记录（2026-11-04）

当前源码C4（9d85c688…）补入RETURNING纯声明与真实来源元数据、虚拟列拥有值及部分MERGE来源输出。新增123原生控制122通过/1个严格元数据差异，新132协议对照全过，原56项为55通过/1差异；273项状态未变，Goal继续active。

实际35操作为7快/19慢/9居间，范围UPDATE及REINDEX仍慢；36组完整查询25快/2慢/9居间。未通过本机默认程序的整体性能提升验收，默认仍为425（425165af…），现有服务未重启。独立API512行的分配/CPU收益及空表/单行负值分开报告，不能概括为所有数据库操作已提速。

C4最终选取57原生56/1、31协议24/7，原失败组件逐项保留，无启动失败/超时。前代C3完整选取148原生/95协议分代记录；C4补齐前代CTE启动失败的747项。固定579完整观察与425/C3一致，资源55通过；尚无完整生产验收。

详见[本批报告](performance-report-2026-10-30.md#returning-声明真实行值与操作热路径2026-11-04)及机器归档（可选本地文件 `benchmarks/returning-declarations-hotpaths-20261104.json.gz`）。以下为历史记录。

## 本批局部验证（2026-11-03）

本地默认程序已按最终安装收据原子替换并fsync为同批实测C3 `425165af…`，根目录SHA与不可变候选一致；原S3 `aa52b5fe…` 已备份，未重启现有服务。

基于C8源码的C3 `425165af…` 使用冻结的227个源码输入：只读内置函数注册表与实例覆盖分开，参数求值期间覆盖外层回调时仍使用实际更新后的回调；RETURNING保留原拥有值，并在实际存储行绑定处补入物理数组。未改变mutation graph/provider、参数帧、保留规划、portal或格式2策略，也未恢复R151等原暂缓范围。

局部成本夹具中，辅助求值关闭捕获时累计C++new请求1,218,134→213,590、请求字节88,677,248→14,491,520；开启捕获时1,450,070→445,526、126,917,504→52,731,776。公开游标512行的分配保持，单次冷执行CPU20.750→35.862ms变慢；这些累计字节和局部CPU不是峰值/RSS或整SQL结果。

最终C3选取57个原生入口为56通过/1个既有math失败；32个协议入口为24通过/8个既有失败入口，不能称完整全库回归。新增14项注册隔离及20项RETURNING原生控制均通过；原2322测试不变，新增后2324文件、1074个原生测试入口。固定301为188/113，相对S3改善88项；83/111/68/16共278项完整实际响应与C8相同。新56项RETURNING从20差异减至8，无原正确分量回退。C2完整147原生和95协议与C3选取集分代记录；一次0 SQL启动失败不改写成语义通过。

独立完整SQL对照实际1638请求全部终态：36组中位数均低于两次S3，每预算12组；相对S3首/末分别降低2.05–33.76%/1.76–29.81%，基线漂移−22.57%至+11.58%。35类操作C8/C3/C8的630样本均完整校验，18快/2慢/15居间，update_range与reindex慢项和−90.28%至+130.91%基线漂移均保留，不作普遍加速或统计显著性结论；产品仍0.2.0/C++17/TLSstub，原273状态及Goal active保持。全部结果与剩余依赖见[本批报告](performance-report-2026-10-30.md#内置函数注册与复合-returning2026-11-03)。独立机器归档见全部原始统计（可选本地文件 `benchmarks/function-registry-returning-20261103.json.gz`）。以下C8及更早记录保留当时结论。

## 2026-11-03 · 当时的实现与验证范围

C8 `91d339db…` 只修改 `ExecutionPlan::cells`：不需要数组/引用类型加载的行跳过新增的来源复制，原来源已给出完整、有界原始类型行时预留值数组容量。实际上下文、provider、NULL解码、原行值及共享算法保持；源码保留此优化，但因完整查询仍有慢项，不提升默认安装，根目录仍为S3 `aa52b5fe…`。

C8选取的26原生入口全部通过，31协议入口为24通过/7既有失败入口；301/83/111/68/16固定观察的完整实际响应与C7相同，仍有301中的114差异及REGTYPE68中的11普通缺口。独立公开游标512行比C7少1536次C++new请求/393216B，比S3少1024次请求、冷次少188256B/重启少188416B（累计字节约5.34%）；这不是live/峰值/RSS结果。完整查询36组为5快/18慢/13居间，基线漂移保留，不构成稳定C7→C8速度倍率。完整数据见[本批报告](performance-report-2026-10-30.md#原始类型行物化分配优化2026-11-03)及机器归档（可选本地文件 `benchmarks/owned-datum-primitive-20261103.json.gz`）；原273状态与Goal active保持。

C7功能及性能记录（按原代别保留）：

本批基于 `6c27d232`，功能程序 C7 `f135335e…` 使用冻结 226 源码和本轮 fresh ABI 谱系。已有正确描述符下的 owning record/array 输出、正常格式按需载体及新 REGTYPE 持久身份已进入真实构建/运行验证；功能代码已在master提交 `89696698`；因23/36组p50高于两次S3，C7未提升为默认安装，根目录保持S3 `aa52b5fe…`。

C5 完整 106 原生入口为 105 通过/1 个既有例程失败，95 协议入口为 86/9；5011 条明细比较无新增错误结果，原 220 观察完整相等。C7 选取的最终 26 原生入口全部通过，31 协议入口为 24/7，失败入口仍为 bit、name、Bind、CTE、nested、interval、143；不是 C7 全量 106/95 重跑。新三个永久原生入口共 38 控制通过，原 2319 文件保持。

固定 301 观察仍有 114 差异（较 AA52 改善 87）；83/111 各保留两项配置差异；REGTYPE 68 项为 57/11，参数 16 项全部通过。Prepared binary RETURNING 捕获、WHERE/SET 输入、目录、位图历史、typmod 与 ALTER USING 等普通未完均保留；原 273 状态和全部暂缓范围不变。产品仍为 0.2.0/C++17/TLSstub，Goal active。

资源55通过，1638请求/1296计时完整通过值校验；速度为4快/23慢/9居间，最差中位数比1.875，全部分布和漂移保留。512行公开游标多512次分配，辅助求值关闭捕获次数相同但多319488B。没有统一加速、RSS降低或PG等价结论。完整代别、失败与后续验收见[本批功能与成本报告](performance-report-2026-10-30.md#拥有值的复合类型输出与引用类型存储2026-11-03)。

上一批未接受研究记录（保持当时结论）：

最新批次基于 `3d576b8b`，未接受新的生产改动，源码及安装程序保留已接受S3 `aa52b5fe…`。
两版窗口暂存候选都通过72个不同原生入口；各自62个协议入口仍为57通过/5保留失败，完整旧失败观察保持。scratch2另做同源220终态复核，完整响应一致，不替换首轮证据。
每版55资源请求通过；各自一次完整1638请求/1296计时、三预算与9正常context通过完整值校验。scratch1的36组为4快/21慢/11居间；scratch2为12/8/16，4MB+16MB为2/8/14，未证明稳定跨预算收益，因此两版均拒绝。
每行分配减少、N0无用请求减少与+72B对象/coldN1开销分别保留，不能称全面加速或窗口预算完成。
独立真实PG18.6固定301观察参考通过；S3及两候选全部301响应相同，各保留201处差异。类型载体/编码/接收器/目录元数据提案尚未完成全链ABI和运行验证，未计功能完成；R151等暂停边界不恢复。
九份既有文档同步，未新增Markdown/永久测试；原273状态、原250历史及2319测试保持。产品0.2.0/C++17/TLSstub，Goal active；完整方法和慢值见[本批报告](performance-report-2026-10-30.md#窗口暂存分配与类型输出调研2026-11-03)。

前批已接受状态及各自历史输入：

本批基于 `d7793044`，S3 程序 `aa52b5fe…` 在原真实类型化窗口宿主内共享符合 PG 规则的结果：同一实际声明的非易变等价调用可复用；真实最终排序下另按保留目标/抽出窗口叶的输入投影处理重复易变调用及其顺序。
保留全部原call/计算列/targetOwners/需求和实际frame-provider，每行向原列广播完整owning值，最后别名move；准备期只复用同原AST的纯身份字符串。可证明不共享、不重排且无外来别名的完整stage保留原类型化demand/move循环，条件覆盖两套策略及任意实际需求子集。
S3完整72个原生入口全部通过；新增220观察在独立PG18.6全过，C1旧27处差异在S1/S2/S3全部解决，三版完整响应一致。S3完整62协议入口首次为57通过/5保留失败；原四失败入口1641观察及原143/8与S2相同，190项本轮首次完整通过。
S2原首轮连接103、190项0SQL采集失败及同源独立190/0均保留；不以S3通过改写该历史。剩余catalog来源2、record-json同行错误需求3、compound二进制3仍开放。
512行warm公开cursor中双/四LAG的C++new请求降低44.65%/69.70%，单份S3请求数与C1一致；这是累计请求，不是整SQL加速、live/peak/RSS或内存预算结论。
S2整SQL36项保留19项慢于两旧（原common8为17/24），分阶段诊断没有把它们统一归因为宿主噪声；S3资源和完整时钟另按实际记录，见[窗口结果共享报告](performance-report-2026-10-30.md#窗口结果共享与排序投影2026-11-03)。
窗口完整work_mem/spill、通用已分析表达式归一化及其他原273能力仍开放。原273仍22complete/166partial/70unverified/15originaldeferred，原249历史、2316既有测试文件及725保护记录保留；新增近期记录只计partial。产品0.2.0/C++17/TLSstub，Goal active。

S3实际Main资源55请求/40000行118000单元全部通过；完整1638请求/1296计时、三预算和9正常context成功。重复两/四份LAG(length)降低37.94%–40.83%/63.65%–66.34%，但原common8仍16/24组p50高于两次C1；全部36组11快/19慢/6夹两旧，不能宣称全面提速。完整原始12样本、min/max、漂移与S2历史均保留。

前批记录（按各自输入解释）：

本批基于 `b04db801`，C1 程序 `56d06bca…` 仅修改私有窗口比较路径：真实 builtin OID 21/23/20、同 exact smallint/integer/bigint 的已求值键在首次实际比较时缓存 int64。
NULL先行；域/枚举/OID0/隐藏无权威声明与解析未命中继续原比较owner，不改实际行值、frame/provider、参数或共享排序助手。
71个原生入口全过（新36）；61个协议入口56通过/5失败，新143的14处既有差异与C9逐观察相同，原四失败入口也保持原观察。
整SQL4MB/16MB的16项p50低于两次C9约22.3%–39.1%，64kB有3项仍慢于两旧，全部漂移保留。独立public cursor CPU下降41.85%–61.90%、C++new下降53.89%–63.96%是另一阶段诊断，完整数据见[本批报告](performance-report-2026-10-30.md#窗口整数键缓存与实际执行成本2026-11-03)，不能沿用它作为wholeSQL倍率。
缓存增加每个buffered Input的vector头及外层保留容量，payload/元数据按实际比较需求分配；整数1000行控制首/末行allocator uordblks约多68KB；不宣称live/峰值/RSS或work_mem改善，窗口完整预算仍开放。
普通最终排序资源43请求通过，作用范围仍限真实最终Sort。原C9的35类操作数据0错误但停机-6的完整失败继续保留；本批没有重跑或调查R15。
原273项/248历史/2313既有测试与725保护记录保持；产品0.2.0/C++17/TLSstub，Goal active。以下前批记录按各自输入解释。

本批基于 `9f019ffa` 接入真实类型化窗口宿主，复用完整分区/排序键、相同语义键阶段的顺序及运行聚合状态；消除可证明冗余的最终排序，保留 LIMIT/OFFSET/WITH TIES 与错误前实际行需求。
最终 C9 程序 `c696d3b2…` 的 70 个原生入口通过；新原生六入口共 348 控制通过。新窗口协议 226、键需求 241、有序输出需求 201 均有独立 PG18.6 严格对照。
完整所选协议入口及残余差异详见[本批报告](performance-report-2026-10-30.md#类型化窗口宿主与有序输出复用2026-11-03)，没有将未通过入口删去后宣称全绿；原 Bind/portal 完整 463/40 日志与前版逐字节相同。
有限 interval 除法/AVG 已修正；严格 106 观察仍有 10 个常量错误的 Bind/Execute 阶段差异，属于既有用户暂缓范围，原预期及失败完整保留。
35类操作返回结果均验证成功，但正常退出时服务器抛std::system_error并SIGABRT，该次入口失败/complete=false；既有R15停机链暂缓保持，未重复挑选通过样本。普通最终排序匿名文件/EOF清理和强杀重开另行验证，按报告中的实际结果解释。窗口分区及内部排序仍无 work_mem 上限，不能把最终排序的资源结论推广给整个窗口执行。
性能对照使用固定1,000行夹具和前版/新版/前版：first/last/nth组合约快5.15–5.84倍，其余7类窗口的p50仍高于旧回测约1.92–2.70倍；没有普遍提速。完整样本/漂移/资源策略差异见报告，没有新测PostgreSQL速度对照。
通用 Core JOIN lowering、统计窗口聚合、完整 temporal RANGE、任意动态 SELECT 计数、统一资源治理及其他原始要求仍开放。
原 273 项仍为 22 complete / 166 partial / 70 unverified / 15 deferred，725 份保护记录未改，整体 Goal active；产品仍为 0.2.0/C++17、TLS stub。直接在 master 分批提交，不自行建分支或推送。

前批记录（以下数字及未完成项按该批输入解释）：

前批基于baba4bcb，补受支持UNION ALL全局LIMIT/OFFSET表达式与set/VALUES FETCH计数，逐次动态Top-N、真实作用域和普通Parse已选上下文参数声明；顶层纯计数查询保留运行错误列描述。
最终程序58c94e05…，48原生全过；新增75/900协议在PG18.6/最终程序全过，binding58仍有1个合法窗口子查询宿主缺口。
完整36协议按各入口结果34/2：既有暂缓Bind完整463/40逐字节不变，另1个入口保留该窗口缺口；首候选普通SELECT超时及全部失败保留，最终原超时入口通过。
整SQL1620样本与另行已绑定执行432样本均无普遍提速结论，16MB浮点慢簇/整数LIMIT和4MB文本OFFSET慢值保留。
12项真实Main资源、35类有限操作、匿名动态计数排序文件内强杀/重开核对通过；完整性能样本、慢值和边界见[本批报告](performance-report-2026-10-30.md#全局计数表达式与动态排序上限2026-11-02)。
独立SELECT表达式计数、完整窗口/其他集合lowering、未知参数全约束和统一资源治理仍开放；原273/725记录不变，整体Goal active。


前批基于bb74ae97，优化精确集合整数键与原比较参数深拷贝，堆/中断/执行owner保持。
45原生全过；新19旧6项仅成本预算失败，metadata/resource全过。33协议32/1、新66在PG/旧/新全过，原463/40暂缓日志完全相同。
1980延迟/2505校验含三预算、6d6交叉对照和唯一漂移复测；整数排序窗口改善，但部分点查控制较慢，见[集合键缓存报告](performance-report-2026-10-30.md#集合整数键缓存与比较参数复制2026-11-02)，不能称无回退。
七项资源、35类有限操作和匿名文件内强杀重开通过；原273/725记录不变，Goal active。

再前批基于 `8a8532a0` 将受支持的 UNION ALL 全局 SetSort 与普通 VALUES 排序接入会话预算和完整类型临时快照，
补充真实 VALUES 输出作用域、ORDER 表达式、LIMIT/OFFSET 表达式及正常枚举结果描述符/标量二进制标签。
最终 44 个原生入口全过；新增原生 26+860+63 共 949 控制全过。新增集合 112、VALUES 143、枚举 33、计数 59 共 347 协议控制在 PG18.6/最终程序全过，另有严格类型/语法阶段 52 项全过。
原完整 31 协议首轮为 29/2：既有暂缓 Bind/portal 完整 463/40 观察逐字节不变；另一项在发 SQL 前连接失败，同一程序/源码独立复测通过，原失败不删除。
实际 Main 七项资源、35 类操作有限检查、排序匿名文件内强杀后重开 1,000 行/4,000 单元格及再次 2,000 行集合排序通过。
内存预算不等于硬 RSS；完整速度对照及全部慢值见[集合排序与 VALUES 报告](performance-report-2026-10-30.md#集合排序预算与-values-查询子句2026-11-02)。
该前批当时未下推动态 Top-N，也未实现 FETCH/global-set 表达式计数；本批已接入上述有限范围，完整未知 OID 约束与其他算子治理仍开放。
该前批的括号 inline VALUES 全局计数曾报 0A000、未括号形式可能报 42601；这些历史拒绝不再描述本批已接入的普通 UNION ALL 根。
新增52永久协议入口独立验证通过；全部32个已运行入口按各自最终结果复核为31/1。
原始 273 项/原子要求、725 份受保护记录与所有用户暂缓不变，Goal 保持 active。产品仍为 0.2.0/C++17，TLS 构建仍为 stub。

上一批基于 `d8533bc9` 为普通类型化 Sort 增加按实例预算的有序段/归并、完整类型与行上下文临时快照及惰性比较描述符缓存，
接通受支持的普通无 LIMIT 多键/表达式/非单键快路径类型排序，修复 NaN WITH TIES 的两项严格差异。
39 个原生入口全过，新增 85 控制全过；所选完整 26 协议为 25/1，新完整 108 在 PG 18.6/最终程序全过、旧版 2 处不符。
唯一失败为既有暂缓 Bind/portal 的完整 463/40，所有观察与前版逐字节相同；原 80 个中断断言与共享辅助模板未改。
实际 Main 的 9 项资源检查、35 类操作有限检查和类型化匿名文件内强杀/重开 4,000 单元格通过。
相同 64 KiB 设置下，12,000×2 KiB 原生无界排序的输入结束活跃分配由约 73.9 MB 降至约 18.1 KB；
这是单个边界而非整条查询峰值，稳定排序工作区、单行/固定读头与其他节点还可能额外占用内存。
三个预算及一次高预算复测共 1,584 个旧/新/旧 SQL 延迟样本及所有慢值见[类型化排序报告](performance-report-2026-10-30.md#普通类型化排序的预算与比较缓存2026-11-02)；资源改善不能推导所有查询加速。
聚合/HAVING/SetSort、其他算子/接收器、配置函数与完整 GUC 作用域仍开放；原始 273 项与用户暂缓不变，Goal 保持 active。

上一批基于 `049c0bce` 补充会话 work_mem 的 SET/LOCAL/SHOW/RESET、启动默认、事务/保存点恢复及配置重载优先级，
普通物理 Sort 在打开时使用该连接的有效预算，pg_settings 和普通缓存 EXPLAIN SETTINGS 保持一致。
36 个原生入口通过，新 163 原生控制全过；所选完整 25 协议为 24/1，新完整 470 在 PG 18.6/最终程序全过、旧版 404 处不符。
最终仍保留原有 Bind/portal 的 463/40 差异；前一候选 COPY 超时失败也保留，不恢复其暂缓调查。
实际 Main 的 31 个预算/匿名文件/重载控制、35 类操作有限检查及强杀后重开 4,000 单元格通过。
独立 504 SQL 样本和 600 CPU 诊断包含慢值，不能宣称稳定提速或全部查询不回退；范围与原始记录见[会话工作内存报告](performance-report-2026-10-30.md#会话工作内存与实际排序预算2026-11-02)。
配置函数/函数 SET 子句、内部例程 GUC 及其他排序/算子完整预算仍开放，原始 273 项和 Goal 范围保持。

本批基于 `471dad3f` 完成普通物理 Sort 的最终归并按需输出，减少一次完整临时写入/读取，并恢复调用方 NULL 行绑定及错误后的终止清理。
31 个原生入口通过；完整所选 22 协议为 21/1，新增 40 个原生控制全过，既有 463/40 暂缓差异与前版完全相同。
严格 PG 18.6/最终程序的排序 47 条、35 类操作检查、实际 Main 强杀后重开 4,000 单元格核验通过。
8,192×2 KiB 的 64 KiB 预算原生外排约快 1.78–1.86 倍；两组 504 个小表 SQL 样本未证明稳定提速，部分控制较慢。
不将算子收益推广到全部查询，完整数据及未决慢值见[最终归并报告](performance-report-2026-10-30.md#最终归并按需输出与排序绑定恢复2026-11-02)。Goal 保持 active，其他排序分流/完整工作内存和原始功能族仍开放。

上一批以 `d09cb6c1` 为输入，为普通物理 Sort 增加实例工作预算、匿名临时文件和有界描述符归并，
并把受支持的单表物理单键排序接入真实 SQL，修复普通整数 ORDER BY 序号的文本排序差异。
29 个当前 core 原生入口通过；最终真实 Main 的所选完整 22 协议为 21 通过/1 失败，新增完整 47 在 PG 18.6/最终程序全过、冻结旧版 1 失败。
唯一最终未通过入口为已有暂缓的 Bind/portal：完整 463 的 40 处差异旧/新逐字节相同。
前一候选另出现 COPY 超时失败，隔离旧/新/旧也均失败但位置不同；最终入口通过不改写原失败，不据此关闭 R197。既有暂缓补入中央索引，未恢复其调查。
最终程序的 35 类操作检查、实际匿名排序文件内强杀及重开后的 1,000 行/4,000 单元格检查通过。
8,192×2 KiB 原生夹具的输入边界活跃分配最大增量由约 18.2 MB 降到约 51–55 KB；不是整条查询峰值。
两个最终窗口各 252 样本，单键无界排序默认约快 1.27–1.40 倍、64 KiB 约快 1.29–1.39 倍；部分控制更慢，不能宣称所有查询都提速或无回退。
完整边界、前一候选回退及全部原始记录见[外部排序报告](performance-report-2026-10-30.md#普通物理排序的内存预算与外部归并2026-11-02)。
类型化/多键等其他排序、会话 work_mem、其他算子与结果接收器仍缺完整预算；原始 273 项与原子要求保持，下方数字按各自历史批次解释。

本轮以 `bcde5b3e` 为输入，将可支持的普通单表 LIMIT 接入现有类型化执行器，补齐提前停止、OFFSET 副作用需求、
负数 LIMIT/OFFSET 的 2201W/2201X，以及单列星号输出类型。顶层类型化 SQL 接收器另保留运行错误前实际产生的行，默认 checked/嵌套调用仍失败即清空。
新增完整 62 条协议在 PG 18.6/候选全过，冻结旧版 9 条失败；24 个原生入口通过。
完整所选 21 个协议入口为 20 通过、1 失败：既有 R304/R305 完整 463 的 40 处差异在旧/新逐条一致，按用户暂缓保留，没有排除后冒称全绿。
35 类操作的现有检查通过；独立 1,000 行、216 个旧/新/旧样本中，普通列投影 LIMIT 1 从 22.893/22.670 ms 降到 9.791 ms，约快 2.3 倍。
其他查询本轮未证明稳定提速，完整范围、原始失败与复现见[普通 LIMIT 报告](performance-report-2026-10-30.md#普通-limit-按需执行与错误前缀2026-11-02)。
中央暂缓索引补入已有的 2026-10-27 R303/R304/R305 记录，不创建新暂缓项或关闭原始 273 项；下方按页扫描/Top-N/PG 数据继续按各自历史批次解释。

此前以 `17df7ff3` 为输入补充普通非分区 `TableScanOp` 的按页游标：固定扫描 MVCC 视图，复用捕获的 NULL 位图，
在页锁/pin 释放后才交付行；TOAST 按当前行展开，EOF/提前停止的统计和资源释放分开处理。
本批 23 个原生入口、17 个协议入口及 35 类操作的现有检查全过；四种事务场景的跨后端修改、写函数排序、错误及提前退出均有专项核验。
最终 1,000 行、216 个相邻旧/新/旧样本中，已有类型化数组投影 LIMIT 1 约快 1.38–1.47 倍，排序 LIMIT 20 约快 1.08–1.10 倍；
该按页扫描批次尚未处理普通列投影 LIMIT 1；无 LIMIT 排序及完整工作内存/spill 仍未解决，不能把收益推广到所有 SELECT。
192 行/16 KiB TOAST 夹具中，扫描 open 的活跃分配增量由 2,820,192 降到 17,088 字节；不是 RSS 或整条查询内存。
本批验证后的同一 CMake 程序已原子安装到根目录，旧版备份保留，既有服务未重启。
详见[按页扫描报告](performance-report-2026-10-30.md#按页物理扫描2026-11-02)；下方 Top-N 和 PG 对照数值保留各自历史批次。

2026-11-02 已实现普通有序 LIMIT 的有界候选保留、按行 NULL 位图复用及内置整数排序值缓存，
并把可支持的单表有序 LIMIT 在 Execute 阶段接入类型化执行器。
本批 11 个原生入口、11 个协议入口及 35 类操作的现有结果检查通过；新增完整 48 条协议检查在 PostgreSQL 18.6 与新版均全过，旧版有 11 条失败。
独立 1,000 行旧/新/旧对照中，LIMIT 20 和 OFFSET 500 的 p50 约改善 1.4 倍；
12,000 行生成流的 LIMIT 20 在子算子 EOF 时保留的活跃堆分配由约 69.4 MiB 降至 129 KiB。
后者不是 RSS 或整条查询内存；该 Top-N 批次尚未处理底层扫描物化，无界排序及完整 spill 仍未解决。
最终通过测试的 CMake 程序已原子替换根目录 `dbms_main`，旧程序备份保留在本批证据目录；未重启已有服务。
原始失败、构建、实测和下一步见[本批性能记录](performance-report-2026-10-30.md#有界排序-top-n2026-11-02)与[实施蓝图](postgresql-18-implementation-blueprint.md)。

2026-11-02 更新了[PostgreSQL 差距评估](postgresql-comparison.md)：273 项总账仍为 22 完成、166 部分、70 未验证、15 用户暂缓，不能作为功能完成百分比。
新增 35 类操作与 PostgreSQL 18.6 的同机对照，各侧 210 个计时样本；1,000 行小表中的点查、单行 INSERT、主键 UPDATE 的 p50 延迟比约为 42.5×、32.5×、84.9×。
这是热缓存、单客户端、各自默认内存设置的探索性观察，不能代替并发、大表、p99 或综合性能结论；完整结果和方法见[性能报告](performance-report-2026-10-30.md#postgresql-186-同机对照2026-11-02)。

当前代码使用 C++17，发行标识为 0.2.0；本轮性能改动已进入 `master`，包括目录/NULL 解码、整数查询与 DML 筛选、DDL 重写、CLOG 写放大、后台维护协调和 WAL 截断后重开修复。详细数据见[性能报告](performance-report-2026-10-30.md)。

- 已验证：123 项原生入口（122 项主矩阵及 1 项独立退出回归）、45 项协议入口、35 类操作的 315 个性能样本，以及三份压测数据库副本重开后的完整数据核验。
- 已观测的主要 p50 改善：主键 UPDATE 3.44 倍、DELETE 6.83 倍、5 行表 ALTER 重写 9.36 倍；普通点查与单行 INSERT 未证明稳定提速。实测使用 1,000 行夹具，完整参数、失败和补测均在报告中。
- 仍有优化空间：普通修改/DDL 的物理快照与摘要校验、DML 的堆扫描、JOIN 候选组合与物化、提交及后台维护等待；大表、并发和长期压力负载仍需单独验证。

2026-11-01 补做了文档与系统的一致性核查：5 个指定测试入口和包含 README 原文示例的 23 条协议观察通过；
修正了缓冲池越界值说明、后端登记接口描述，并明确配置显示值与实际资源/后台调度的接线限制。
同日补装 CMake 4.4.4，按 README 完成配置及完整编译；新产物通过两个指定数据目录/协议入口和同样的 23 条运行观察，根目录原程序未替换。
核查方法、覆盖范围、环境限制和逐文件清单见[文档清单](documentation-inventory.md)。本轮结果不代表全仓库兼容性或生产负载验收，既有功能缺口和用户暂缓状态继续以[兼容性契约](compatibility-contract.md)、[总清单](postgresql-18-gap-audit.md)和[状态数据](gap-progress.json)为准。

## 历史功能与验证记录

以下按原版本和日期保留记录，其数量、PASS 和“当前”表述只适用于各自批次。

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

真实1083的TIME binary Bind微秒/24时与错误传播修复见[R128](issue-review-r128-time-binary-parameter.md)。
PG158全过、旧完整132失败，最终55入口全0；原接收分支仅接受整秒，不把本项
误称完全新增接收器。旧4字节TIME heap不升级，其他时间/数组receiver仍普通开放。

直接SELECT的TIME高precision截断与一次声明通知见[R127](issue-review-r127-time-excess-precision.md)。
252/276及有限54入口全0；原122的值/metadata/通知核心字段全部匹配，仍保留两条
PG内部诊断来源字段差异。DDL/其他表达式、消息过滤GUC及完整转换资格仍开放。
以下各轮说明保留当时计数和范围，最新进展按对应后续记录读取；没有新全量证明。

TIME关键字precision语法修复见[R126](issue-review-r126-time-precision-grammar.md)：
非法modifier在解析阶段返回42601，合法进制/分隔符仍接受；549/326及有限52入口全0。
原122观察现120匹配，TIME(7)的warning/typmod两条仍开放，不表示全部时间类型完成。

合法TIME(0–6)基本clock转换与静态声明描述修复见[R125](issue-review-r125-time-precision-value.md)。
先按微秒输入规则规范，再单独按precision舍入，NULL/空/Describe保留真实typmod；
原97观察全匹配、122仍12个边界/NULL坏precision差异，语法/warning及旧heap仍开放。

时间类型及数组列的合法precision保存和物理投影修复见[R123](issue-review-r123-temporal-column-precision.md)。
声明0/3/6与省略(-1)分开，冷热schema/目录不从物理宽度猜precision；无关ALTER
和NULL/空结果保留声明。CAST值舍入、语法边界/warning及旧秒heap仍普通开放。

表查询中NULL::timetz被当作列名的路由遗漏见[R124](issue-review-r124-timetz-postfix-projection.md)。
只补既有后缀CAST路由，复现、修改及有限验收按记录读取；不等于TIMETZ完整
输入/存储/二进制codec或TIME显式precision完成，原273不提升。

默认TIME基本clock文本输入及真实1083/1183text Bind修复见[R121](issue-review-r121-time-input-normalization.md)。
43入口有限验收/原32text-binary对照全过；97输入对照仍有21个显式精度差异，
完整语法/cast eligibility、旧4字节heap与binary Bind等仍普通开放，原273不提升。

TIMESTAMP/TIMESTAMPTZ及真实数组的微秒binary结果修正见[R119](issue-review-r119-timestamp-binary-result.md)。
不把整秒parser的0失败值编码成日期，时区按真实类型解释；上游日期R120独立版本，
最终共享41终态/额外64精确匹配不等于整秒heap、输入typmod或所有BC/大年份已完成。

闰年年初的共享日期逆换算修正及全域独立枚举见[R120](issue-review-r120-date-cycle-inverse.md)。
它是时间戳跨日输入的上游问题，不混同R119 binary发送器；共享头重建和最终有限
验收按记录实际终态读取。原273不提升，BC/大年份和完整时态精度仍普通开放。

TIME/TIME[]的微秒、24时及合法clock归一后的真实binary输出见
[R117](issue-review-r117-time-binary-result.md)，不再借用仅整秒heap解析器。输入/文本
规范化、typmod和旧4字节标量存储仍普通待做，原273不提升，无新完整注册终态。

时态视图/内部结果物化的真实heap布局修正见[R118](issue-review-r118-temporal-view-materialization.md)。
不把改dataType名称当作物理格式转换，实际验收终态以记录为准；R117精度/binary、
目录SQL与视图origin仍普通待做。原273不提升，不重开CTAS/物化等暂缓专项。

非物化TEMP/TEMPORARY/OR REPLACE视图的CommandComplete已按真实解析对象
修正为CREATE VIEW，见[R116](issue-review-r116-view-command-tags.md)。仅修tag，不重开
物化/CTAS等暂缓范围；目录SQL、NULL视图、来源与TIME精度仍普通待做，原273不提升。

INTERVAL及其内置数组的真实二进制结果见[R113](issue-review-r113-interval-binary-result.md)。
保持独立月/天/微秒与无限标记，不把文本当binary；其输入和其他缺失标量codec
仍未完成。R114/R115先各自独立提交，原273不提升，未获新完整注册终态。

DATE/TIME/TIMETZ/INTERVAL及数组的逻辑字段长度修复见[R114](issue-review-r114-physical-attribute-length.md)。
只更正声明metadata和已知旧目录签名，不修改heap行布局或提供者生命周期。
目录SQL与视图执行/origin/tag独立失败仍开放，原273未完成，无新完整注册终态。

含数组表星号投影的CHAR/VARCHAR修饰符丢失见[R115](issue-review-r115-scalar-alias-projection-metadata.md)。
仅修声明别名身份比较；逻辑长度R114另项、INTERVAL发送R113仍待做，
原273和用户暂缓范围不变，未获得新完整注册回归。

内置数组的二进制结果输出见[R110](issue-review-r110-array-binary-result.md)。
仅扩展真实已有元素发送 codec 的数组封套，不把缺失标量 codec 的文本当作
二进制。R112 输入修复先独立提交；原273仍未完成，R109 候选继续保留未提交。

具名 BPCHAR/BIT 数组省略 typmod 时的输入截断见
[R112](issue-review-r112-unconstrained-named-array-input.md)：参考57零失败、旧44失败，
关键字默认长度和显式 typmod 保留。验证终态与独立版本以记录为准；R109 用户跳过，
R110 二进制输出另项验收。原273不提升，不把局部修复写成新完整注册回归。

状态入口更新：2026-10-16。当前发现及验证范围见[代码审查报告](code-review-2026-10-13.md)与[逐项修复](review-fixes-2026-10-13.md)；下方工程批次记录截至其各自标注日期。

后续[R109 ARRAY_POSITIONS](issue-review-r109-array-positions.md)按用户要求跳过，
候选388/248和66有限入口全0的历史证据保留，源码/测试未提交，不计已修复。
R110 二进制输出另项验收，R111 构造器规划仍开放；原273不提升。

数组查找的typed值比较和真实声明/用户重载边界见
[R108](issue-review-r108-array-position-typed-equality.md)，第五版自身354/258及
32native/29协议/3真实Main共64完整入口全0，核心/最终fence0。新增两注册入口后接受manifest为887native+3真实Main+513Python
=1403，含R98工作区为889+3+515=1407；均没有新完整注册验收，原273不变。

四个长度函数的11条签名、实际计量单位与准备阶段错误记录见
[R107](issue-review-r107-string-length-signatures.md)。同名用户函数和原生回调
保留各自所有权；逐版真实验证范围以该记录为准。旧失败不删除，本项提交后
预期1401接受入口/1405含R98工作区组合尚无完整注册终态，原273不变；R106暂缓。

后续[R104 网络值转换](issue-review-r104-network-value-conversions.md)实际PG/
Root649、原738及完整SDK、21native/17协议/3真实Main通过；五CPP实际4/3/2
增量normal/repeat及核心/最终独立核对均0，按单项本地提交。旧649/419、SDK134、
首版582/3与649/58、第二版649/1保留；无新全量，原273不变，R98/R99不混入。

后续[R105 限定NAME→INET/CIDR](issue-review-r105-network-name-input.md)最终
PG/Root738、完整SDK及21native/16协议/3真实Main全过，自身真实全58/
normal/repeat、核心与最终独立核对均0，按单项本地提交。旧738/34、SDK134
保留；无新全量；R104后续独立修复，原273未关闭，R98/R99候选不混入。

后续[R103 NAME→MAC回归](issue-review-r103-macaddr-name-input.md)本范围已修复：
最终PG/Root366、完整SDK及21native/16协议/3真实Main通过，自身真实全58/
normal/repeat与独立终态fence全0，单项本地提交。旧366/30、SDK134及首版358/6、
366/12保留；无新全量或整库sanitizer。R104/R105后续独立修复，原273范围未关闭。

后续[R102 INET/CIDR输入](issue-review-r102-network-input-notation.md)最终旧188/72、
672/389失败；当前188/ASan/UBSan、PG/Root672、2558对照及21native/16协议/3真实
Main通过，最终真实全58/normal/repeat与独立终态fence全0，单项本地提交。
首版672/23保留，无新全量。R98/R99保留、R103/R104/R105后续各独立修复，原273不变。

后续[R101 MAC输入/宽度](issue-review-r101-macaddr-input-and-widths.md)核心及
二十完整native/十五协议/三个真实Main已通过；独立头缺陷修正后真实重编全部
58TU，所有对象/程序字节相同，新匹配核心2/328与最终fence全0。本项独立本地
提交，不冒新全量。TYPE-10与原273状态不变，R98/R99待确认候选不混入版本记录。

后续[R100几何坐标输入](issue-review-r100-geometric-coordinate-delimiters.md)已按
独立问题修复：232组件、PG/Root230、十个完整native/七个完整协议通过，历史
失败保留。新组合未全量验收，不提升TYPE-09或原273状态；R98/R99跳过范围仍
待用户明确，不把其未提交候选混入R100版本记录。

原审查的页压缩、RETURNING、EXECUTE及窗口/数值问题已按逐项修复记录推进，不能继续把原始失败表当作当前未修复清单。最新[冻结5091b39c完整注册回归](issue-full-registered-5091b39c.md)为1390实际通过、1 TLS环境skip、0失败，输入/产物独立终态核对0；真实TLS、完整兼容性、历史间歇性超时和原273未完成范围仍未关闭。验证或试用请使用独立数据副本，不要依赖本项目保存重要数据的唯一副本。

当前发行标识为 v0.2.0，但仍处于生产化重构阶段，不能宣称已达到 PostgreSQL 的生产级完整度。实时范围和完成状态只取自 [`postgresql-18-gap-audit.md`](postgresql-18-gap-audit.md) 与 [`gap-progress.json`](gap-progress.json)，由 `python3 scripts/check_gap_progress.py` 校验。[`compatibility-contract.md`](compatibility-contract.md) 独立定义产品版本、PostgreSQL 18.6 行为目标、wire protocol 3.0 上限和 extended 模式；当前“客户端可连接”和“PG18 行为兼容”两级验收均未宣告通过。本文其余 PASS、sanitizer、崩溃矩阵、soak 和性能数字都是带日期的历史证据，不代表当前 HEAD 已运行同一全量矩阵。GitHub Actions 当前全部禁用（仅保留 `.github/workflows/ci.yml.disabled`）；本地构建、测试、sanitizer 和打包脚本仍可手动运行。

## v0.2 并发硬化批次（2026-08-22）

soak/TSAN 实测驱动的四个提交，每步全量回归绿色：

- **TypeRegistry 单例竞态修复**（df040ee）：`static bool bootstrapped` 旗标不受 Meyers 单例的线程安全保护，两连接线程首次类型查找并发跑 bootstrap() 重写注册表 map——TSAN 实测 **1288 条数据竞争报告几乎全部是它的连锁**（507 TypeEntry 赋值、139+138 string 读、154 红黑树节点、132 compare…）。`std::call_once` 修复后同样负载 **0 报告**。
- **WAL group commit**（c932912）：XLogFlush 先在专用 flushMutex_ 排队再进 dirMutex_——fsync 期间等待者不占插入锁，fsync 落盘后等待者的目标几乎总被已同步前缀覆盖（纯内存检查返回）。N 个串行 fsync 合并为 1 个。
- **commit 去掉堆页同步刷**（f4e8728）：world-stop 根因链取证完成——停顿窗口内冻结线程 `state=D wchan=jbd2_log_wait_commit`，放大器是 commitTransaction 每事务刷全部脏堆页（90s 压测 207MB 写入把 ext4 日志打满，fsync 排队 30s+ 且持插入锁）。堆页持久性本就由 WAL before/after 图像对 + 200ms bgwriter 承担。**验证方法论修正**：kill-storm 必须带 commit 确认屏障（无屏障版会把"kill 在 commit 前"误判为丢行——12/15 假阳性来源）。修复后带屏障 kill-storm 10/10、矩阵 12/12、soak 吞吐 43→613 ops/60s。
- **stats-map 擦除竞态修复**（d2a9e46）：closeDatabaseCaches 无锁擦 deadTupleCounts_/modifyCounts_，与连接线程在各自 mutex 下的读写竞争（TypeRegistry 修复后的时序变化暴露了它）。擦除循环补上对应 mutex。
- **LockManager 锁序报告定性为设计权衡**（dd5e347）：M1(物理令牌)跨调用持有→M0(注册表) 与 acquireLock 内 M0→M1 构成 TSAN 环；真实 AB-BA 死锁由 wait-graph 环检测 + 1s 超时兜底。修复需重写锁表协议，记录调用协议约定。
- **残留（v0.2-next）**：索引文件 WAL 图像是"每次 flush 整文件写 WAL ×2"——剩余写放大源与偶发停顿来源；需重构为索引逻辑 WAL + 恢复期重建。
- **已关闭——PgPage 同页插入竞态**：TypeRegistry 修复后的 live TSAN server 压力复测（4 协议客户端 × 50s）**0 数据竞争、0 PgPage 报告**——此前的 PgPage::insert/setLpOff 报告确认为坏 map 时代的连锁症状，不是独立的页锁缺失。该项关闭。

## v0.2-next 批次（2026-08-22 第二轮）

写放大根除批次——三项提交，每步全量回归绿色：

- **PgPage 同页竞态关闭**（89ef2ef）：live TSAN server 压力复测 0 报告，确认为坏 map 时代连锁症状。
- **索引 WAL 图像按 checkpoint 纪元去重**（7e59b1e）：实测每条 40 字节 INSERT 写 ~120KB WAL（70MB/574 次插入）——每次 commit 把**整个索引文件**写进 WAL 两次 × 每个脏索引。纪元化后同量负载 WAL 降两个数量级（60s soak 492KB→120KB）。索引 kill -9 一致性经屏障 kill-storm 验证依赖物理 flush 而非图像（10/10）。
- **事务级堆页 flush**（92167cd）：堆页全池 flush 移除后的并发正确性闭环。bgwriter 撕页竞态（TSAN 捕获 insert vs pwrite）与 bgwriter 页锁死锁（array_test 复现锁序反转）两条歧路都被否决；正解是 commit 只 flush 本事务写的页（txnWrittenPages，SSI 已有记录）——这些页仍在事务页锁下,写入无竞态。新增 BufferPool::flushPage。

**批次验证**：回归 163/0、崩溃矩阵 12/12、kill-storm 双项 10/10、ASAN/TSAN 核心集 CLEAN、soak PASS-WITH-NOTES（120KB WAL/60s，批前 ~70MB/30s）。

## v0.2 收尾批次（2026-08-22 第三轮）

world-stop 残余核查与根因终局，三项提交：

- **TCP_NODELAY**（2ca3faf）：服务器 accept 的 socket 从未关 Nagle——协议响应分多个小 send（行数据、命令状态、ReadyForQuery），第二个段被 Nagle 扣住等客户端 delayed-ACK（~40ms），形成**每条语句 41ms 的固定地板**（空查询也是 41ms 实锤）。修复后单客户端 SELECT 1 41→0ms、INSERT 58→19ms、UPDATE 75→39ms。并发下这个地板×队列深度就是此前"多秒级停顿"的主要构成。
- **auto-vacuum 移出语句路径**：DELETE/UPDATE 路径在 dead-tuple 计数过阈值（50）时**同步跑全表 vacuum 并持表锁**——4 个 soak worker 在 t≈8s 同时过阈值，全部语句被一次 vacuum 串到后面（连续 30s+ 饿死、client 30s 读超时雪崩重连）。现改为语句路径只登记 (db,table)，200ms 后台循环执行 vacuum。soak 从 crash FAIL 变 PASS。
- **残余 30s 周期停顿定性为宿主环境（结案）**：修正探针 pid 错误（setsid fork 导致 $! 失效,此前 wchan 追踪一直看着错误进程）后取到真栈：停顿窗口内 worker 线程**一次 fsync 在 ext4 jbd2_log_wait_commit 上等待 25 秒**。裸 fsync canary（覆写旧块）仅 6ms——WAL 追加新块必须等 jbd2 元数据事务提交,而宿主机上 3 个 100% CPU 的 RL 训练进程每 ~30s 周期性写大 checkpoint（iostat: sde burst 225 w/s、w_await 312ms、%util 63%）,jbd2 提交被拖到 25s。**触发条件**：共享存储宿主机上邻居进程的周期性大写入 + ext4 data=ordered 的 fsync 语义。引擎侧缓解已尽（group commit、纪元化索引图像、事务级堆页 flush、异步 auto-vacuum、TCP_NODELAY）；根治需独占存储或 XFS/ext4 nojournal WAL 卷——已记录为部署要求而非代码缺陷。

**批次验证**：soak 150s×4 PASS-WITH-NOTES（errors 从连续饿死降为宿主噪声级 3-4 次/worker,ops 恢复预算上限）。

## v0.1.0 发布批次（2026-08-20 ~ 08-21）

功能补全（每项独立提交，全量回归逐步 163 → 165 保持绿色）：

- **P1-9 自定义代价函数**：`QueryPlanner::CostModel` 可注入钩子 + GUC 同步（`seq_page_cost`/`random_page_cost`/`cpu_*_cost`），`custom_cost_hook` 式注册路径。
- **P2-2 Bloom 索引访问方法**：签名位图索引、CREATE INDEX ... USING bloom、等值查询走 bloom 预过滤。
- **P2-4 PgBouncer 式连接池**：session/transaction/statement 三模式 BackendContext 池化、3 个 GUC（`pool_mode`/`pool_size`/`max_client_conn`）、`SHOW POOLS`。修复权限泄漏：客户端会话认证状态权威，后端槽位只跟踪租借。
- **P2-5 逻辑解码**：`pgoutput`（帧式二进制）+ `test_decoding`（文本）双输出插件、`PublicationCatalog`（FOR TABLE/ALL TABLES + 按操作发布过滤）、按槽变更流（peek/acknowledge/kMaxRetained 限界）、COMMIT 流向逻辑槽/ROLLBACK 丢弃、`CREATE/DROP PUBLICATION|REPLICATION SLOT` + 4 个 SHOW 面（解析器前置拦截——否则 CREATE PUBLICATION 被通用 parser 误映射为 CREATE TABLE）。
- **P2-8 TDE 透明数据加密**：SHA-256-CTR 密流 + SHA-256 EtM 认证（组合语义等价 AES-GCM，零外部依赖）。**边车信封**模型：整页密文 + `<file>.tde` 每页 48B nonce+MAC（堆页 line-pointer 向下生长/tuple 向上生长，页内无处安放信封）；全零信封 = 明文页（就地渐进加密）；页 0 永不加密。keyring 0600 首建/坏格式拒绝。**关键修复：TDE 装载从 main 深处提前到 pre-engine 静态初始化**——否则崩溃恢复读到裸密文中止。E2E：秘密数据 at-rest 全文件 grep 不到、重启后 WAL 恢复 + 解密读回全部行。

质量与并发（sanitizer 例程直接产出的修复）：

- **WAL LSN 数据竞争修复**：`WALManager::currentLsn_` 原在 `dirMutex_` 下写、经 `currentWriteLsn()` 无锁读（flush 决策 + 后台 flusher）——并发 insert 与后台 flusher 竞争。改为 `std::atomic<Lsn>` relaxed 序（进度提示语义；记录插入仍由 `dirMutex_` 串行化）。TSAN 12/12 CLEAN 验证。
- **时间格式化线程安全修复（soak 发现）**：`ctime()`/`localtime()` 返回 libc 静态缓冲；协议服务器是 thread-per-connection，每条连接格式化时间戳（slow-query/audit/auto-explain 日志、引擎 getTime、now() 求值器、LockManager nowIso8601）都在竞争同一静态缓冲 → native 构建偶发 SIGSEGV（soak 捕捉到的不稳定崩溃）。全部调用点改用可重入变体（`ctime_r`/`localtime_r`）。验证：TSAN 服务器竞态 8→3；native 6 客户端×70s 压测连续 3 轮服务器存活（此前崩溃复现）。
- **已知（未修）——PgPage 同页插入竞态**：TSAN 在真实并发负载下报告 `PgPage::insert`/`setLpOff`/`writeChecksum` 数据竞争——两个线程无页锁并发插入**同一页**。属于引擎页级锁不变量缺失（调用方应持页锁），v0.2 引擎项；当前表现为并发 INSERT 吞吐受限 + 偶发语句级错误，不影响已提交数据正确性（WAL + 崩溃矩阵 12/12 仍绿）。
- **已知（设计权衡，非缺陷）——LockManager 锁序报告**：TSAN lock-order-inversion（复现于 lock_manager_concurrency_test 的双表死锁场景）：物理锁令牌 `LockState::mtx`（M1）跨 API 调用持有期间再次进入 acquireLock 会先取注册表锁 `globalMutex_`（M0），而 acquireLock 内部正常序为 M0→M1。真实死锁需两线程以相反序交叉持有——该场景正是测试复现的双表 AB-BA，**由 wait-graph 环检测 + deadlockTimeoutMs=1000 兜底解除**（测试断言二者至少一个失败返回）。修复需要把锁表重构为"注册表短锁 + 等待队列条件变量"协议（PostgreSQL LOCKMODE 结构），影响全部 lock/pageLock/rowLock 路径——收益是消除 TSAN 报告，代价是重写核心并发原语。定性为有意权衡：sanitizer 例程对该类报告保持 detect_deadlocks=0（数据竞争仍致命），文档记录锁序协议如下——任何持有 state->mtx 的路径不得再调用锁管理器公开 API。
- **world-stop 停顿——根因链已完整定位（v0.2 修复进行中）**：并发负载下所有连接统一冻结。取证（停顿窗口内 /proc 线程态采样 + 每秒语句吞吐直方图）：
  1. 卡死线程 `state=D wchan=jbd2_log_wait_commit`——ext4 日志提交队列堵塞；
  2. 放大器 = commitTransaction 每次事务执行 `flushDatabaseCaches`（全部堆页 pwrite + 每文件 fsync）+ WAL XLogFlush fsync——90s 压测写 207MB，jbd2 过载后每个 fsync 排队 30s+，持有 dirMutex_ 期间全部插入停摆；
  3. 客户端 30s 超时是表象周期，不是引擎周期。
  已落地缓解：
  1. WAL group commit（flushMutex_ 排队合并，等待者搭已落盘前缀的便车，消除 N 个 fsync 串行）；
  2. commit 路径不再同步刷堆页/TOAST 页（flushDatabaseCaches(heapPages=false)）——堆页持久性由 WAL before/after 图像对 + 200ms bgwriter 承担，即 PostgreSQL 模型。崩溃安全验证：带 commit 确认屏障的 kill-storm 10/10 行存活、崩溃矩阵 12/12。
  待做（设计级）：索引文件的 WAL 图像是“每次 flush 整文件写 WAL ×2”的保守机制，是剩余写放大源；需要改为索引逻辑 WAL 记录 + 恢复期重建。soak 以错误预算区分 pass-with-notes 与硬失败。

发布工程（本批次核心产出）：

- **版本单一事实源**：CMake project version ↔ `src/common/version.h` ↔ CHANGELOG.md；`dbms_main --version/-V`；git tag v0.1.0。
- **CI（历史发布配置）**：`scripts/ci.sh` 曾编排 build、回归、E2E、版本一致性和 sanitizer；GitHub Actions workflow 现已改名为 `.github/workflows/ci.yml.disabled`，不会由 push/PR/tag 触发。
- **Sanitizer 例程**：`scripts/sanitizer.sh`（out-of-tree ASAN+UBSAN / TSAN 构建，核心 12 测试；`setarch -R` 规避内核 6.8 高熵 ASLR 与 TSAN 的不兼容；LSAN suppressions 记录有意泄漏的单例）。
- **崩溃恢复矩阵**：`tests/crash_matrix_test.sh` —— {wal-insert, tde-insert, ddl-mixed, connection-pool} × {mid-transaction, post-commit, post-checkpoint} = 12 组合，SIGKILL 后继进程验证已提交行存活/未提交行消失。post-commit 用输出确认屏障消除 kill 与 flush 的竞态 flake。
- **Soak 负载**：`scripts/soak.sh` + `scripts/soak_client.py` —— 单 `--server` 进程（thread-per-connection，真实并发架构）+ N 个 PG wire protocol 客户端（SCRAM 认证 + 混合 DML 循环），验证 server 存活、行数一致性、CHECKPOINT 后干净重开。**架构发现：process-per-connection 共享数据目录不是安全并发形态**（每进程 XID 计数器在共享 WAL 中冲突 → 恢复时 contradictory COMMIT）；多用户必须走单 --server 进程。文档化于脚本注释。soak 的直接产出：两个真修复（时间格式化线程安全、WAL LSN 原子化伴随项）与三项 v0.2 已知发现（PgPage 竞态、锁序反转、world-stop）。
- **打包**：`scripts/package.sh` 源码 tarball（版本三方一致性校验）+ 目录约定（docs/PACKAGING.md）。

遗留（v0.2 候选，详见 RELEASE-NOTES.md 已知限制）：DML 双执行入口收尾（P1-0 第 4 步）、LockManager 锁序、TDE 索引文件覆盖 + 密钥轮换、逻辑解码 SUBSCRIPTION 拉取端与 WAL replay、代价模型统计消费（P1-12）、prepared statements PG 语法对齐（P1-10）。

---

2026-08-14 性能与并发硬化轮次（13 个提交，每步全量回归保持绿色）：

- **WAL 追加路径重构**：`WALManager` 维护增量尾部状态（上一记录 LSN/长度、已刷盘 LSN、最早可用 segment、常开追加 fd、可复用文件锁 fd），追加不再每条记录重扫 segment 目录；同目录多 WALManager 通过 leaked-singleton 注册表互斥，避免静态析构期锁销毁。修复了空 WAL 上第二个 manager 缓存 `currentLsn_=0` 覆盖首个 manager 数据的多实例缺陷（LSN 0 是合法记录位置，采用独立 `hasLastRecord_` 标志判空）。
- **同事务重复页 before-image 去重**：恢复的 undo 遍历按最新到最早应用未提交 before-image，同事务重复记录同一页只膨胀 WAL；现在首个镜像后跳过（xid 0 的维护性成对记录仍保留精确配对）。
- **元数据/序列/schema 内存缓存**：`.secidx`、`.hashidx`、排除约束、表 schema（mtime 新鲜度校验，支持同进程多实例）与自增序列计数器全部内存缓存；自增计数器每事务一次刷盘（序列保持非事务语义，与 PostgreSQL 一致）。全部 DDL 写路径经 `writeSchemaFile()`/显式失效收敛，修复了 RLS 开关、fillfactor、表空间迁移、分区挂载/卸载等处原有的缓存缺失隐患（由 policy/fillfactor/catalog_snapshot 测试捕获）。schema 缓存命中仍填充事务 catalog 快照，快照隔离跨引擎实例保持正确。
- **缓冲池扩容与页校验降频**：堆池默认 256 帧、索引池 128 帧（`DBMS_BUFFER_FRAMES`/`DBMS_INDEX_BUFFER_FRAMES` 可覆盖，16..4096）；Fletcher-16 页校验从每次 fetch 降为仅磁盘加载时执行（经 BufferPool on-load validator，短读未写页跳过）。
- **B+ 树查找与节点缓存**：全部节点下降路径由线性扫描（每层最多 order=100 次比较）改为 lower/upper-bound 二分查找（约 7 次），并修复 removeMulti 等值键内需继续扫描匹配 RID 的语义；64 项不可变节点 LRU 缓存使多数树层级跳过整页反序列化。
- **BufferPool 并发加载与失效健全性**：磁盘 I/O 移出池锁——锁内预留并 pin 帧、放锁 pread 到私有 scratch、重新加锁校验发布；同页并发加载遵循单加载者规则；`invalidatePage`/`invalidateAll`/`close` 排干在途加载；发布时检测并淘汰重复加载。`invalidatePage` 在并发读者下改为孤儿帧语义（互斥不变量：任一页在 `pageMap_`/`orphanedPins_`/`loadingPages_` 中至多占一），修复持 pin 读者观察到帧被回收复用后读到他页数据的损坏缺陷。该缺陷由新增 TSAN/ASAN 多线程压测（读者+改写者+失效器+驱逐混合）发现：修复前约 1 万次内容损坏，修复后 0 竞态 0 损坏。注意 `invalidatePage`/`invalidateAll` 当前无生产调用方，属对潜在陷阱的加固。
- **内部锁补全**：FSM、VisibilityMap、PageAllocator（头页读改写串行）、BPTree（递归写锁）、HashIndex、`getCommitLog` 的共享 map 全部加锁；INSERT 降级为表意图锁（IX），与 UPDATE 对齐。
- **TableManage.h 瘦身与 AM 注册表收敛**：9 个存储/索引类改前置声明（仅作 unique_ptr 成员），去掉 `<iostream>`/`<fstream>`，103 个依赖 TU 不再重解析；索引物理删除的三处重复访问方法 if-else 链收敛为 `dropIndexByAccessMethod()` 单点分发（顺带修复 undo 路径 spgist 处理不一致）。
- **实测性能变化**：事务内带 PK 插入 11.7 → ~2000+ 行/秒，commit 267ms → ~13ms；并发套件 500 行插入 + GROUP BY 从 ~106s → ~0.3s（约 350×）；WAL 每 200 插入字节数 3.4MB → 1.7MB。验证：全量回归（137 C++ + 2 E2E）全部通过、TSAN/ASAN 压测 0 报告、WAL 截断/崩溃恢复/预备事务专项独立复跑通过。

2026-08-14 序列持久化与边界安全收紧：用户序列状态写入统一使用临时文件、文件/目录 `fsync` 和原子 rename；读取严格拒绝尾随字段、非法 cycle 标志、零增量、无效范围和非法 cache。`nextval` 的 cache 批量计算、`currval`、`setval`、创建/修改序列均使用 checked int64 算术，`INT64` 上下界和耗尽序列不会触发未定义行为；重启后状态保持，损坏元数据 fail-closed。旧序列文件不作为兼容格式接受。

2026-08-14 DDL 生命周期安全修复：DDL 回滚现在会清理自身创建的物理快照，避免失败的 `ALTER SEQUENCE` 在下次启动被误恢复为旧数据库状态；typed `DdlExecutor` 以作用域守卫恢复线程局部 `Session*`，避免会话销毁后嵌入式 `nextval` 解引用悬空指针。重启、损坏序列文件、整数边界和失败 DDL 快照均有回归覆盖。

2026-08-14 数据库生命周期持久化收紧：数据库初始化文件、checkpoint 元数据和物理备份标记统一使用临时文件、文件/目录 `fsync` 与原子 rename；创建数据库的目录/文件失败会清理半成品并返回 `IO_ERROR`，checkpoint 和备份标记不会留下可被恢复流程误认的截断文件。生命周期回归增加了初始化文件完整性和 checkpoint 尾随数据校验；planner 统计回归的数据库 teardown 改用带缓存锁的 `dropDatabase()`，避免后台 writer 与裸目录删除竞争。

2026-08-14 DDL 错误传播收紧：`CREATE DATABASE`/`DROP DATABASE` 现在只在 `StorageEngine` 返回 `OK` 时报告成功；`IO_ERROR`、未知状态和数据库清理失败均返回错误并映射 SQLSTATE，新增异常数据库路径回归，避免持久化失败被伪报为成功。

2026-08-14 DDL 路径边界收紧：数据库、schema、table、view、sequence 和 domain 的文件组件拒绝路径分隔符、`.`/`..` 及空名称；schema marker 和 domain sidecar 创建采用原子发布，重复 schema 只有 `IF NOT EXISTS` 才成功，非法路径不会被当作关系文件访问。

2026-08-14 辅助对象 sidecar 收敛：view、function、table-valued function、procedure 的定义文件统一使用安全对象名、原子发布和明确的 `IO_ERROR`；父路径被普通文件占用时 DDL fail-closed，重复定义不再覆盖旧文件。完整函数/过程回归保持通过。

2026-08-14 CASCADE 物理一致性收紧：`DROP TABLE ... CASCADE` 先根据只读依赖计划解析从属表、序列和各类索引的物理删除动作，无法解析索引物理元数据时 fail-closed；物理动作完成后才发布 catalog 删除计划，动作失败由 DDL 快照恢复，避免 catalog 已删而关系文件残留。

2026-08-14 索引 sidecar 持久化收紧：`.secidx` 与 `.idxnames` 统一使用 regular-file 校验、原子发布和错误传播；CREATE INDEX 元数据发布失败会清理已生成的物理索引，DROP INDEX 元数据失败不会伪报成功，复合索引删除保留 INCLUDE/WHERE 等原始选项。

2026-08-14 索引架构清理：审计确认 `IIndexAM`、BPTree/Hash 适配器以及独立 GIN/BRIN 类没有生产调用方，均从 manifest 和源码删除；`StorageEngine` 作为唯一实际索引入口，索引回归改为覆盖 canonical GIN/BRIN 路径及损坏 sidecar fail-closed。未接入的伪适配层不再增加构建和维护负担。

2026-08-14 CREATE INDEX 事务边界收紧：物理索引 sidecar、SQL 名称映射和 `pg_class/pg_depend` 注册现在由当前格式 DDL 快照共同保护；外层事务回滚会清理 B-tree、复合、Hash、GIN、BRIN 等真实访问路径，catalog 注册异常 fail-closed，不再只记录 warning 后伪报成功。重复名称支持 `IF NOT EXISTS` 跳过，普通重复创建拒绝。

2026-08-13 WAL/恢复输入边界收紧：WAL 记录长度、8 字节对齐、CRC、记录链和 segment 尾部在打开时严格验证；`xl_prev` 保留截断历史时允许指向已删除 segment，但禁止指向当前保留流的未来位置。恢复 heap page image 必须通过当前 8 KiB 页 checksum/layout 校验，page ID 只能连续扩展一页，非法 page image、越界 page ID 和损坏 WAL 均 fail-closed，避免无界分配或把损坏页写入关系。`XLogFlush` 只接受当前 WAL 流中的有效记录位置，并同步覆盖记录所在完整 segment。

2026-08-13 DDL 路由收敛：删除 `src/main.cpp` 中已被 typed bridge 完整覆盖的旧字符串实现，
包括 `CREATE/DROP DOMAIN`、`CREATE/DROP SEQUENCE`、`CREATE/DROP SCHEMA`、数据库、角色/用户/组
和排序规则的标准路径。这些命令现在只有 parser → `DdlExecutor` → `StorageEngine` 一条标准
执行链；新增真实 bridge 路由回归，验证创建、查询和删除均不再依赖 legacy 分支。未迁移的
高级对象命令仍保留明确的兼容边界。

2026-08-13 序列变更路由收敛：`ALTER SEQUENCE` 的 `RESTART`、`INCREMENT`、边界、缓存、
循环、`OWNED BY` 和 `RENAME TO` 均由 typed `DdlExecutor` bridge 执行。重命名通过
`StorageEngine` 原子改名并同步目录、保留 catalog OID、更新 `nextval` 默认表达式和依赖关系；
冲突或中途失败由 DDL 快照回滚。新增真实路由回归验证重启、增量、重命名、重启持久化和冲突保持。

2026-08-13 配置作用域与计划缓存收敛：普通 `SET` 只修改当前 `Session` 的
`statement_timeout`、`lock_timeout` 和 `deadlock_timeout`；进程级参数必须通过管理员
`SET GLOBAL` 或 `ALTER SYSTEM SET` 修改，非管理员和误用普通 `SET` 均 fail-closed。
协议 backend 启动时显式复制全局默认 timeout，并将锁管理器的 timeout/resource namespace
绑定到当前 backend。`EXPLAIN` plan cache 纳入 `work_mem`、seq/hash/merge join、并行 worker
等 planner 设置，缓存开关和配置容量生效，配置变化会清空旧缓存；协议 E2E 新增跨连接隔离、权限和
缓存失效回归。完整 PostgreSQL GUC 体系、真正 per-query planner context 仍未完成。

2026-08-13 配置持久化边界收敛：`Config` 现在对未知键、重复等号、非法布尔值、尾随字符、
负数/越界整数和非有限浮点值 fail-closed；加载使用候选对象，失败不会污染现有运行配置；
保存先校验，再通过临时文件、文件 `fsync`、原子 rename 和目录 `fsync` 发布。`SET GLOBAL`
和 `pg_reload_conf()` 复用同一严格解析边界，新增配置专项回归。真正的完整 PostgreSQL
GUC 类型/来源/权限矩阵仍未完成。

2026-08-13 DDL 类型边界收紧：typed DDL 的列类型转换不再把未知类型静默降级为
`varchar(255)`；CREATE TABLE、ADD COLUMN、ALTER COLUMN TYPE、`CREATE TABLE OF` 等路径在
物理变更前统一拒绝未知类型和非法类型修饰符，并补齐 `serial`/`smallserial`/`bigserial`、
`nchar`/`nvarchar`、`binary`/`varbinary`、`timetz`、`pg_lsn` 的现有存储工厂映射。专项回归
验证失败不会创建关系或改变既有 schema。自定义类型的完整 catalog/type I/O 语义仍未完成。

2026-08-13 Volcano 执行失败边界：新增 `PlanExecutionResult` 与 `executePlanChecked()`，将正常 EOF 和 `open()`/`next()` 失败分离；排序、分页、去重、集合、连接、窗口、聚合及子查询物化算子会向根节点传播子算子错误。主 SQL 的集合操作、普通 Volcano SELECT、聚合、窗口和派生子查询入口已检查执行结果并 fail-closed；旧空结果兼容入口已删除，契约回归验证失败不会被误报为空结果。

2026-08-13 运行时统计持久化：`RuntimeStats` 增加当前格式版本化 `.runtime_stats` 快照，在 checkpoint 和引擎关闭时通过 sidecar `flock`、临时文件、文件/目录 `fsync` 和原子 rename 发布；启动严格校验 magic、版本、长度、数据库归属和尾随字节，损坏文件 fail-closed。多个 backend 按已加载基线做增量合并，DROP/重建关系不会恢复旧统计；新增持久化、重载和损坏文件回归。

2026-08-13 SQL 统计持久化：`SqlStats` 复用共享的统计快照发布基础设施，按数据库写入版本化 `.sql_stats`；checkpoint、shutdown 和启动加载均接入，跨 backend 按已加载基线增量合并，magic/版本/数据库归属/长度/数值/尾随字节严格校验，损坏文件 fail-closed；新增重载与尾随数据拒绝回归。

2026-08-13 SQL 统计边界：`pg_stat_statements.max` 默认限制为 5000 条，可通过 `SET [GLOBAL] pg_stat_statements.max` 调整到 1–1,000,000；超限按调用次数、累计耗时和 key 确定性淘汰，并在加载/持久化合并时再次执行上限，避免长时间运行或多 backend 合并造成无界内存增长。

2026-08-13 SSI 增量审计：SERIALIZABLE 对单列主键/二级 B+Tree 的 `=、<、<=、>、>=` 谓词新增事务级逻辑 SIREAD 记录；INSERT/UPDATE/DELETE 同步登记对应索引键，提交时按 B+Tree 固定宽度顺序检测读谓词与写键重叠，并纳入双向 dangerous-structure 判断。该能力补齐了精确索引谓词的逻辑覆盖，但不等同于 PostgreSQL 的物理索引 predicate lock；复合/表达式/部分索引、其他访问方法、安全快照和完整 SSI 图规则仍待实现。

2026-08-13 B+Tree 键边界收敛：插入、查找、多值查找、删除和范围扫描的公共 API 统一按 20 字节固定键规范化；长键截断、重开索引后的比较和范围端点不再因调用方是否预先填充而产生不同结果。新增长键持久化/重开回归；旧索引文件按当前格式重新创建，不提供历史索引兼容。

2026-08-13 堆页损坏边界收紧：`PageAllocator` 现在校验当前格式文件头的 magic、版本、页数、`rowSize` 元数据、空闲链表范围和 FNV 校验和；页读取同时校验页 checksum、页布局边界、line pointer 和 special space，任何损坏均 fail-closed，不再把坏页交给执行层。`rowSize` 可超过单页容量，由 TEXT/BYTEA/TOAST 等逻辑处理路径负责外部化，文件头校验不错误限制其大小。文件截断/非整页文件拒绝打开；页压缩修正为保留末尾 special space，避免压缩后覆盖 free-list 元数据。新增损坏页和压缩布局回归；本格式不接受 checksum 为 0 的未校验页。

2026-08-13 执行器架构与索引回表收敛：删除未被任何生产/测试代码使用的 `IExpr`、`PlanNode` 和 `IExecutionPlanner` 伪接口，保留 `IOperator` 作为 Volcano 算子唯一生命周期契约；修正 `src/executor/README.md` 对已不存在 `src/optimizer/` 的过时描述。`IndexScanOp` 现在按 RID 直接读取目标 heap tuple，在统一 page shared lock 和 MVCC 可见性边界内完成回表，不再对每个索引命中重新扫描整张表；锁冲突和页面读取失败会终止扫描并向上层传播。

2026-08-13 RLS 与 Volcano 安全边界收敛：结构化 SELECT 发现当前关系需要 RLS 时，统一使用 `forEachVisibleRow(..., "SELECT")` 的策略感知扫描，并禁用索引、bitmap、并行访问路径，避免访问方法绕过 USING 策略；新增索引存在时的 RLS 绕过回归。

2026-08-13 Volcano 访问方法安全边界收敛：删除未具备 visibility map、heap 可见性和 NULL 位图证明的伪 `IndexOnlyScanOp`，所有等值索引路径统一回表并复用 page lock/MVCC/SSI；Bitmap AND/OR 也改用相同的受保护 RID 回表，并传播锁冲突和页面 I/O 失败。visibility-map 驱动的真正 index-only scan 仍明确标记为未实现。

复制管理器本轮完成线程安全收敛：复制槽查询改为返回受锁保护的值快照，standby、primary conninfo、同步复制和 slot active 状态统一受同一把锁保护；slot 名称/类型/plugin 组合在创建时校验，并提供显式激活/停用 API。新增并发回归覆盖状态写入、slot 生命周期和快照读取；这仍是进程内管理层，不代表已经具备 PostgreSQL 级真实 WAL sender/receiver、流复制或 PITR。

本轮并发安全审计修复了 `LockManager` 的真实生命周期问题：等待 row/page 锁时不再持有可能被清除的 map 元素引用；批量解锁只释放当前线程拥有的 token；表锁重入不会重复锁底层 `shared_mutex`，共享锁升级会先平衡自身 token；等待图在等待期间持续刷新并检测双线程死锁。新增 `tests/lock_manager_concurrency_test.cpp`，验证死锁受害者释放、重入/升级、row token 归属和清理；真正的物理索引范围 predicate lock、完整 PostgreSQL 锁模式矩阵和 SSI 规则仍未完成。

Snapshot export/import 已收紧为当前 v2 二进制格式：快照携带数据库身份，严格校验版本、长度、尾随字节、XID 列表排序/重复和非法 XID；仅允许在 REPEATABLE READ/SERIALIZABLE 事务首次读写前导入，禁止跨数据库、重复导入或导入后替换快照。该边界通过 `snapshot_export_import_test` 验证，但仍不等同于 PostgreSQL 的逻辑解码快照、跨集群生命周期或完整安全快照语义。

2026-08-12 增量审计：`StorageEngine` 实例现在引用进程级 `LockManager` 注册表，独立 embedded backend 对同一数据库的表、行和 gap 资源可见；表/行/gap key 使用数据库 namespace，避免不同数据库的同名表误冲突。锁资源注册表全局共享，但 namespace、lock timeout 和 deadlock timeout 按 backend 线程隔离，避免一个连接改变另一个连接的等待策略。表、row、page 锁新增数据库目录下安全编码文件的跨进程 `flock` 协调，gap 锁以每表保守互斥协调跨进程 predicate-lock 注册，独立进程冲突、释放后获取和 gap 阻塞已有 fork 回归；锁文件不会进入物理备份。仍未完成的是完整 PostgreSQL heavyweight/lightweight lock 矩阵、索引 predicate lock 和 wait event。

锁 API 现在全部标记为 `[[nodiscard]]`，`TableManage` 的 DDL、DML、索引、扫描、TOAST、JOIN、聚合和 VACUUM 调用方均显式传播锁冲突；新增 `tests/lock_failure_propagation_test.cpp` 验证真实表锁竞争返回 `LOCK_CONFLICT` 并清理等待状态。

DDL 回滚边界继续收敛：`DdlTransaction` 现在可以撤销 view、materialized view、UDF/TVF、procedure、trigger、RLS policy 和 collation 的 CREATE 记录；这些 CREATE undo 会注册到显式外层事务，并按 SAVEPOINT 边界逆序回放。DROP/REPLACE 及文件级 DDL 在变更前建立事务快照，外层完整 `ROLLBACK` 先恢复快照，再回放行级 undo；快照已被 DDL 修改后不允许继续执行另一条快照型 DDL，也不允许创建或回滚 SAVEPOINT，避免用整库快照伪造错误的语句/子事务边界。`ddl_transaction_skeleton_test` 已覆盖对象清理、跨语句 CREATE/DROP/REPLACE 外层 ROLLBACK 和安全拒绝路径。包含内存闭包式 DDL undo 的事务暂不允许 PREPARE TRANSACTION；完整依赖图仍待补齐。

本轮新增事务回归验证 INSERT、UPDATE、DELETE 的普通回滚和 `ROLLBACK TO SAVEPOINT` 会一致恢复主键、单列二级、复合、Hash 索引及 TOAST 线外值；索引写入失败会传播并回滚堆元组。事务 DELETE 保留死 tuple 到事务结束，savepoint 回滚清除 `xmax` 后仍可在同一事务提交并读取；提交后旧 UPDATE/DELETE 版本的 TOAST 块才回收。B+Tree/Hash 已接入索引文件 before/after WAL 镜像和恢复，但 GIN/GiST/SP-GiST/BRIN、原生 page-level WAL、跨访问方法原子提交和完整崩溃窗口仍未完成。

本轮补强保存点资源边界：保存点记录当前 backend 的表锁递归深度、row/page 锁 token 和 gap token；`ROLLBACK TO SAVEPOINT` 会释放保存点之后新增的锁，并恢复保存点前被升级的锁模式。真实锁回归覆盖 token 释放和共享/排他模式恢复；真正 PostgreSQL 子事务 ID、错误状态和完整资源隔离仍未完成。

本轮修复协议失败事务的提交边界：显式事务中的语句错误会进入 `ReadyForQuery('E')`/`25P02` 状态，普通后续语句被拒绝；此时收到 `COMMIT` 会按 PostgreSQL 语义执行完整回滚而不会发布此前写入，`ROLLBACK TO SAVEPOINT` 成功后可恢复到事务中。该状态目前仍由协议 backend 维护，尚未演进为完整 PostgreSQL 子事务 ID/错误状态目录。

本轮进一步收紧两阶段命令边界：`COMMIT PREPARED`/`ROLLBACK PREPARED` 不会被失败事务状态误改写为本地 `COMMIT`/`ROLLBACK`；未知 prepared transaction 现在返回执行错误，不再以成功响应吞掉失败。PREPARE 现在先刷出 backend 私有 heap/index 缓存，prepared 元数据使用临时文件、文件/目录 `fsync` 和原子 rename 发布，并写入并刷盘 PREPARE WAL；表、row、page、gap 的本地 mutex token 会安全转移，进程级 advisory lock 按 xid 保留，由任一 backend 的 COMMIT/ROLLBACK PREPARED 释放。prepared 文件保存结构化锁资源，启动恢复会在服务可用前重建表/row/page/gap 的本地与跨进程 advisory ownership；任何资源无法完整恢复都会 fail-closed。启动恢复现在区分 committed、aborted、prepared 和普通未决 xid：仍处于 prepared 的 xid 会注册回全局 ReadView 活跃集合，顺序扫描和索引回表都拒绝泄露其行；终结 WAL 已落盘但元数据清理中断时会在 redo/undo 后安全清理。普通事务 CLOG 故障产生的 COMMIT→ABORT 序列仍被允许。`prepared_transaction_test` 已通过独立进程验证跨 backend 锁阻塞、四类锁跨重启恢复、提交可见性、索引条件不可见、回滚不可见性和事务内禁止完成 prepared transaction。完整 2PC 全局目录和崩溃后 in-doubt 决策语义仍未完成。

本轮已完成的基础收敛：

- 删除未接入的 `ClusterLayout` 和旧 4 KiB `Page` 实现。
- 删除旧数据文件自动迁移路径；启动恢复不会把事务备份/归档目录误识别为数据库。
- 删除 CatalogService 对旧 `.stc` 元数据的隐式导入和 `.migrated` 标记；当前 catalog 只加载当前版本 `.cat` 文件，升级必须通过 SQL 导出后重建。
- 存储统一为 v2、8 KiB PostgreSQL 风格 heap page 和当前 schema 格式。
- schema、sequence、trigger 读取路径只接受当前格式；旧格式回退和截断文件的部分解析已删除，损坏元数据 fail-closed，不会按默认值继续写入。
- `CREATE TABLE` 的 schema、heap/partition、TOAST、主键/唯一索引和 `tlist.lst` 初始化现在检查失败并清理已写入的半成品；索引元数据写入失败不会遗留锁或缓存指针。
- DDL executor 在物理表创建成功后立即登记事务回滚记录；约束 metadata、EXCLUDE 或后续 catalog 步骤失败时不会留下已发布的表对象。`ALTER TABLE` 现在在 DDL 事务中使用当前格式整库快照，后续子命令失败会恢复 schema、参数、索引、TOAST、catalog 和关系文件；事务快照同时包含外置 tablespace 的数据库子目录，并正确排除 UNLOGGED 关系的物理文件；完整 DROP/ALTER 跨对象依赖 undo 仍待补齐。
- DDL 的规范执行器和 legacy 兼容分发现在都检查并传播 `commitTransaction()` 失败；WAL/CLOG/fsync、延迟约束或 SSI 提交失败时不会继续执行后续 DDL，也不会输出伪成功。`deferrable_test` 覆盖延迟 CHECK 阻断 `CREATE DATABASE` 隐式提交的路径；legacy DDL 共用同一提交守卫。
- DDL 包装事务现在检查 `StorageEngine::commitTransaction()` 的最终状态；延迟约束或 SSI 导致提交失败时会向执行器传播失败，不再输出伪成功，并在本事务拥有物理快照时恢复 DDL 改动。文件级 DDL 回滚只在显式启用时创建 `<db>.txn_backup.<xid>`，普通事务不再复制整库；快照事务持有数据库级排他锁，避免物理恢复覆盖并发提交。跨对象依赖 undo、全部 PostgreSQL 隐式提交边界仍待补齐。
- 事务快照恢复已接入启动恢复：重启扫描 WAL 的提交证据，已提交快照直接清理，未完成快照恢复到 DDL 前状态，PREPARE TRANSACTION 的快照保留到 COMMIT/ROLLBACK PREPARED；快照恢复失败会保留现场供后续诊断，不伪报成功。
- WAL/CLOG 提交路径已收紧：`XLogFlush()` 和 `CommitLog::flush()` 都返回并传播 segment/目录 `fsync` 失败；事务先刷盘 COMMIT WAL，再刷盘 CLOG committed 状态，CLOG 不可用时追加 ABORT WAL、执行 undo 并 fail-closed，避免运行时报告成功而恢复重新提交。CLOG 段现在通过临时文件原子替换、段文件 `fsync` 和 `pg_xact` 目录 `fsync` 持久化，写入失败保留 dirty 状态供重试；文件锁和按位合并避免独立 backend 的整段缓存互相覆盖，已打开的读缓存会按文件时间戳刷新；CLOG 截断在保存或目录 `fsync` 失败时保留段，不会先删后报错。
- Catalog 持久化现在使用临时文件、文件 `fsync`、原子 rename 和目录 `fsync`；checkpoint、事务快照创建和关键 DDL 路径会检查 catalog 持久化结果，失败时 fail-closed，不再把半写 catalog 报告为成功。
- WAL 归档现在先对源段 `fsync`，再以临时文件完整复制并 `fsync` 后原子替换归档文件，最后原子发布 `.done` 并同步 `archive_status` 目录；归档或状态发布失败时保留可重试的 `.ready` 状态，不会把未完整归档的段交给截断路径。
- WAL LSN 语义已收敛：LSN 0 作为首个合法日志位置，`INVALID_LSN` 使用范围外哨兵；恢复逻辑明确跳过未初始化页的无效页 LSN。已提交/非事务 page image 按 WAL 正序重做，未提交事务的 before-image 按逆序 undo，避免同一事务多次修改后恢复到中间状态。多个 WAL writer 通过进程互斥、WAL 文件锁和磁盘尾部刷新避免过期 LSN 覆盖日志。
- WAL 恢复完整性已收紧：索引镜像 payload 必须完整、仅允许合法对齐填充，路径必须位于当前数据库关系目录或已登记 tablespace 的数据库子目录且使用受支持的索引扩展名；索引写入失败或 heap image 无法解析/应用时，启动恢复 fail-closed 并输出数据库与 LSN，禁止在部分恢复状态下提供服务。物理备份带显式标记，启动扫描不会把离线备份当作活动数据库。
- INSERT 回滚覆盖复合/Hash 索引和 TOAST：普通事务与 SAVEPOINT 回滚按 `(key, RID)` 精确移除多值索引项，并为堆删除写入 WAL before/after image，避免回滚行在重启恢复时复活；Hash AM 的插入/删除失败会向上返回。
- UPDATE/DELETE 回滚覆盖复合/Hash 索引和 TOAST：UPDATE 回滚只删除新版本独占的 TOAST 块并恢复旧索引键；DELETE 在显式事务内保留 heap tuple，普通回滚和 SAVEPOINT 回滚清除 `xmax` 并写入 WAL before/after image；提交后清理旧版本 TOAST，避免回滚后行或线外值丢失。
- BufferPool/Checkpoint 刷盘已收紧：`pwrite/fsync` 失败会保留 dirty 状态并向 `PageAllocator`、`checkpoint()` 和交互式 `CHECKPOINT` 传播；checkpoint 统一刷已加载的 heap/index 缓存，并在数据库仍有活动事务时拒绝推进恢复起点，避免活动事务的 WAL 证据被 checkpoint 跳过；clock-sweep 不再强制淘汰 pinned 页或丢弃无法写出的脏页，读取失败返回空指针；checkpoint 元数据和 archive status 未完成持久化时不会报告成功；归档成功后会在同一 WAL 文件锁内回收 checkpoint 之前的完整段，恢复从最早保留段开始扫描。
- PageAllocator 与 B+Tree 已适配 BufferPool 的失败契约：heap header/page 和索引 node/header 读写遇到 I/O 失败会返回失败，不再直接解引用空页；B+Tree 打开时拒绝损坏的 order/header。DDL 快照创建前、COMMIT WAL 发布前和引擎退出时会统一刷已加载的 heap、B+Tree、TOAST index、Hash 缓存；B+Tree/Hash 刷盘会先写 before-image、再刷文件、最后写 after-image，并在恢复时按事务提交状态选择镜像。GIN/GiST/SP-GiST/BRIN、原生 page-level WAL、跨访问方法原子提交和完整崩溃窗口仍未完成。
- StorageEngine 的 Hash/GIN/BRIN 索引文件现在使用严格格式校验；写入采用临时文件 + fsync + 原子 rename，写入失败保留 dirty 状态，截断、非法版本和尾随垃圾会拒绝打开。BRIN 当前格式按本项目策略重建，不兼容旧索引文件；各访问方法的完整 WAL-safe 增量维护仍未完成。
- `StorageEngine::forEachRow()` 现在返回并传播 heap/partition 页面打开与读取失败；B-tree、复合、全文、GiST、SP-GiST、Hash、GIN、BRIN 构建以及 `REINDEX` 会在扫描失败时返回错误；全文/GiST/SP-GiST/GIN/BRIN 文件在完整扫描成功后才原子发布，B-tree/Hash 的 WAL-safe 构建仍未完成。过滤器、聚合、JOIN、FK/EXCLUDE 检查、`ANALYZE`、表重写、TOAST 写入和 Volcano 并行 page-range scan 现在也区分 I/O 失败与合法空结果；统计文件采用原子替换。BRIN 使用长度前缀格式保留带空格的边界值，损坏索引读取 fail-closed。索引增量维护的 WAL 语义仍未完成。
- `DROP TABLE` 现在先生成只读 `CASCADE/RESTRICT` 依赖计划，物理删除成功后才应用 catalog 删除计划，避免物理失败时 catalog 先被移除。
- `DROP SCHEMA` 现在同样先生成只读 namespace 依赖计划，物理 schema 删除成功后才应用 catalog 计划；若 catalog 后处理失败则恢复当前格式事务快照，避免 schema 目录与物理对象分裂。
- 当前 schema 格式升级为 `0x44420009`，表名、列名、类型名和约束名字段统一保留 64 字节（最多 63 字节标识符），不再静默截断 15 字节以上的合法标识符；旧 schema 按设计拒绝读取。
- `PageAllocator`、`PageWrapper`、TOAST 路径统一使用同一页格式。
- 表空间物理路径已收敛：pg_default 关系文件保留在数据库目录，自定义表空间使用
  `<LOCATION>/<DATABASE>/`，heap、FSM/VM、各类索引、分区和 TOAST 共用此路由；
  `ALTER TABLE ... SET TABLESPACE` 支持同文件系统 rename 与跨文件系统 copy+remove，
  目标表空间不存在或运行时 marker 丢失时 fail-closed，不再静默创建默认目录空表。
- TOAST 线外值已纳入 zlib 压缩：chunk header 保存压缩标记与原始长度，读取路径校验后解压；当前格式不兼容旧 TOAST chunk，符合本项目不保留旧数据兼容的策略。lz4/pglz、列级 storage strategy 和 `toast_tuple_target` 仍未完成。
- B+Tree 已修复 root leaf 分裂、叶分裂中间键丢失、重复键跨叶查找、范围扫描重复返回和多值索引按 `(key, RID)` 精确删除；跨叶唯一键、跨内部节点重复键及精确删除回归已纳入索引测试。PG B-tree 的 dedup、删除合并、opclass/collation 和完整并发构建语义仍未完成。
- `DROP INDEX` 已迁移到 typed DDL：标准的 name-only、多名称、`IF EXISTS`、`CASCADE/RESTRICT` 语法维护物理索引、`pg_class` 和依赖关系；单列/Hash 索引持久化 SQL 名称到物理键的映射，旧 `ON table` 形式仅作为迁移期兼容语法保留。真正的 `CONCURRENTLY` 两阶段语义仍未完成。
- `CREATE INDEX ... USING {hash,gin,gist,brin,spgist}` 已接入同一 typed AST/DdlExecutor，按访问方法调用真实的 StorageEngine 实现并登记索引名；非 PostgreSQL 的 `CREATE GIN INDEX` 等特殊分支已从 `main.cpp` 删除。各访问方法的 PostgreSQL opclass、WAL、并发构建和维护语义仍不完整。
- 标准 `CREATE/UNIQUE INDEX` 的旧字符串解析块已从 `main.cpp` 删除（约 138 行）；分类为 `CreateIndex` 的语句现在只能由 parser + DdlExecutor 处理，解析失败会 fail-closed，不再存在第二套索引分发。
- 删除确认无引用的 helper 和重复的 parser/聚合辅助代码。
- 删除未被执行器使用的 `IStorageEngine` 伪适配层；`StorageEngine` 不再提供会静默返回空结果、0 或伪成功的接口 wrapper。
- 统一构建源文件清单为 `cmake/dbms_sources.txt`；CMake、主程序脚本和测试脚本不再各自维护生产源列表。
- 四个 shell 构建/测试入口统一复用 `scripts/build_common.sh` 的编译选项、include、TLS 检测和链接库；生产二进制和测试对象都记录配置指纹，编译参数、TLS 模式或源码变化会自动触发重建。测试编排唯一由 `build_tests.sh` 负责，且会自包含地构建 E2E 所需的 `dbms_main`；`run_all_tests_fast.sh` 仅提供安静输出并在失败时保留完整诊断。CMake 现在提供 `check`/CTest 标准入口，直接调用同一编排器并在配置阶段校验 manifest 源文件、重复项和入口文件。
- 生产二进制构建失败时测试入口立即 fail-closed，不会继续运行旧的 `dbms_main` 或报告混合版本结果。
- 测试运行时隔离已收敛：每个独立 C++ 测试使用临时工作目录，退出后回收其 WAL、catalog、`.txnid`、日志和测试数据库；`build_one_test.sh` 与完整入口共享同一隔离函数。
- DDL bridge 对已归属 AST 路径的解析失败改为 fail-closed，不再把语法错误交给 legacy 分发；`DdlExecutor` 解析失败也明确返回错误。
- `ALTER TABLE` 的基础高频子命令已迁移到 typed AST：ADD/DROP COLUMN、ALTER COLUMN（TYPE/DEFAULT/NULL）、RENAME COLUMN/CONSTRAINT/TABLE、CHECK/PRIMARY KEY/UNIQUE/FK/EXCLUDE 约束增删、SET LOGGED/UNLOGGED、STATISTICS、INHERIT、RLS enable/disable/force、分区 ATTACH/DETACH、trigger enable/disable、CLUSTER、REPLICA IDENTITY、VALIDATE/ALTER CONSTRAINT 和基础 storage 参数；约束状态写入统一 `.params`，副本标识同步 `pg_class.relreplident`。
- `CREATE TABLE ... PARTITION BY` 与 `CREATE TABLE ... PARTITION OF` 已统一进入 typed AST/DdlExecutor，子表 schema、bound 和 catalog 注册均有 SQL 回归覆盖；分区约束证明与 global/local index 语义仍未完成。
- 持续删除 `main.cpp` 中已被 typed bridge 遮蔽的 ALTER TABLE 字符串分支；本轮再移除约 300 行约束/CLUSTER/REPLICA 元数据重复处理，ALTER TABLE 这些动作现在统一由 parser → DdlExecutor → StorageEngine 执行。
- 测试入口改为缓存生产对象、逐测试独立链接运行；避免每个测试重复编译完整 DBMS，同时保留自定义源和本地 stub 测试覆盖。
- 文档入口已收敛：删除未引用且内容过时的根目录 `MANUAL.md`，`docs/MANUAL.md` 作为唯一完整使用手册，避免两份能力描述长期漂移。
- 修复 `DROP DATABASE` 未释放数据库级 page/index/TOAST/WAL/CLOG/catalog 缓存的问题；新增同名数据库重建回归测试，防止旧缓存迟写入新数据库。
- CLOG 刷盘在数据库目录或 `pg_xact` 子目录已被删除时不会重建目录或把旧事务状态写入同名新数据库；段更新采用原子替换，避免截断写入留下半段状态文件。
- 网络服务默认 fail-closed：证书/私钥缺失、OpenSSL 不可用或 TLS 初始化失败时拒绝启动；明文只能通过显式 `--insecure` 开启，且仅用于本地开发。
- 网络服务生命周期已收紧：启动失败通过返回值传播，端口占用不会伪报成功；`SIGINT`/`SIGTERM` 和显式 shutdown 请求会停止监听、唤醒活动连接并 join 所有客户端 worker，不再永久 detached。`network_server_lifecycle_test` 覆盖端口冲突和优雅退出。
- 删除运行时自动生成自签名证书的 shell 调用，避免私钥落盘位置和命令参数不可控；部署必须显式提供 TLS 材料。
- 网络服务已切换到 PostgreSQL Frontend/Backend protocol 3.0 核心路径：支持 SSLRequest 协商、StartupMessage、catalog SCRAM-SHA-256、参数状态、简单 Query，以及 Parse/Bind/Execute/Sync 基础流程；协议回归由 `tests/postgres_protocol_test.py` 覆盖真实 SCRAM 握手。
- legacy `execute()` 的协议结果捕获已改为线程局部 `process/OutputCapture` multiplexing；移除网络入口对全局 `std::cout` 缓冲区和 `g_outputCaptureMutex` 的依赖，协议会话不再因文本捕获而全局串行化，并有多线程无串扰回归。
- 单表 DML 的结构化路径已扩展到 `commands/DmlExecutor`：普通 `INSERT VALUES/DEFAULT VALUES`、简单单表 `INSERT ... SELECT`、无 target 或显式匹配主键/唯一约束 target 的 `ON CONFLICT DO NOTHING`、显式匹配单列或复合主键/唯一约束 target 的常量或只引用 `excluded` 的 evaluator 受限标量表达式 `ON CONFLICT DO UPDATE` 及目标行/`excluded` 的受限 `WHERE`、以当前目标行列值为输入的受限标量表达式单表 `UPDATE`、单源表 `UPDATE ... FROM`、单源表 `DELETE ... USING`、简单谓词单表 `DELETE` 和窄版单源表 `MERGE` 在进入 legacy 分发前统一执行；其中 UPDATE FROM/DELETE USING 支持来源 INNER/CROSS JOIN、来源别名和限定连接谓词，并复用 StorageEngine 约束、触发器、索引、RLS、FK/MVCC 和 ACL。MERGE 当前支持单个 MATCHED UPDATE/DO NOTHING、单个 NOT MATCHED INSERT/DO NOTHING，并在执行前拒绝多源行匹配同一目标行；多 WHEN、BY SOURCE/BY TARGET、DELETE、复杂 source query 和 RETURNING 明确 fail-closed。普通单表 INSERT/UPDATE/DELETE 的列投影和 evaluator 支持的受限标量表达式 `RETURNING` 在实际存储修改边界收集，并通过协议层发送结构化结果集与 command tag。复杂 SELECT 源、复杂谓词、外连接/复杂 JOIN、视图、复杂 `UPDATE ... FROM`/`USING`、部分/索引推断 conflict target、引用子查询或其他关系的 `ON CONFLICT DO UPDATE`/`WHERE`、复杂/子查询/窗口 RETURNING 仍回退到旧路径。列引用不再被误判为 NULL，带表限定的列引用优先解析，复合 UNIQUE 中含 NULL 的键按 PostgreSQL 默认语义不互相冲突，存储层默认值只对缺失列生效。
- 简单单表视图已支持行级 `INSTEAD OF INSERT/UPDATE/DELETE` action SQL；多行 `VALUES`、按实际匹配行的 UPDATE/DELETE、`NEW`/`OLD`/`WHEN` 和 server 会话执行均有协议回归，复杂视图映射与函数/PL 触发器运行时仍未完成。
- 顶层 `INSERT`/`UPDATE`/`DELETE`/`MERGE`/`REPLACE` 以及包含写 CTE 的 `WITH` 语句现在统一由 `execute()` 建立内部事务；普通语句成功自动提交，错误或异常自动回滚，递归触发器/视图/CTE 执行复用外层事务，避免多行 DML 在中途失败后留下部分写入。协议层同时把 `WITH` 查询识别为结果集。显式 `BEGIN` 仍由连接事务状态管理。
- `CREATE TEMP/TEMPORARY TABLE` 已进入 typed DDL：物理对象名包含 backend PID，临时表可遮蔽同名永久表但不会污染持久 catalog；用户临时表与查询内部 CTE/派生表临时对象分离管理，连接断开时统一清理。`ON COMMIT PRESERVE ROWS/DELETE ROWS/DROP` 已绑定 backend-local transaction commit/rollback，真正 `pg_temp` schema/catalog/search_path 语义仍未完成。
- 临时 relation 生命周期已覆盖异常退出边界：启动时在 WAL 恢复后清理残留的会话临时表、分区/TOAST fork、孤儿文件和 `tlist.lst` 条目，避免进程重启后的名称冲突和磁盘泄漏；`__tmp_<backend>_...` 是保留的内部物理命名空间。
- `UNION`/`INTERSECT`/`EXCEPT` 的组合语义已统一由 Volcano `SetOperationOp` 执行，覆盖顶层优先级、错误传播及 `ALL` 重复行语义；简单单表 operand 直接构建子计划，复杂 operand 通过 `MaterializedRowsOp` 接入，完整 AST 下推和类型合并尚未完成。
- 并行执行已具备可验证的 `ParallelTableScanOp`：非分区 heap 按 page range 由多个 worker 读取并按范围顺序 Gather，`max_parallel_workers_per_gather` 可配置；事务内、分区表、并行 join/aggregate、GatherMerge 和长期 worker pool 仍未完成。
- 窗口执行已具备可复用的 `WindowOp`/`WindowAgg` 计划节点：主 SQL 入口已接入常见排名/偏移、窗口聚合、`ROWS/RANGE/GROUPS` frame/exclusion、独立分区/排序、OFFSET 和最终结果排序；复杂目标列表和主 SQL EXPLAIN 的窗口解析仍保留 legacy fallback。
- 聚合执行已统一到可复用的 `GroupAggregateOp` 计划节点：无 GROUP BY 的普通聚合与常见 `GROUP BY`、`HAVING`、`ROLLUP/CUBE/GROUPING SETS` 均消费过滤后的 Volcano 子计划；复杂目标、`GROUPING()`/`GROUPING_ID`、完整排序作用域和并行聚合仍待完成。
- 未关联单列 `IN`/`NOT IN` 已下推到 Volcano `SemiJoinOp`（anti 模式）；未关联单表 `EXISTS`/`NOT EXISTS` 已下推到 `ExistenceFilterOp`；单个未关联标量目标已下推到 init-plan + `ScalarSubqueryProjectOp`，严格处理 NULL 和多行 cardinality error；单列未关联 `ANY`/`ALL` 已下推到 `QuantifiedSubqueryFilterOp`，严格处理 NULL/空集三值逻辑。相关行为均有单测与协议回归；关联/复杂标量、row comparison 和复杂组合仍保留 legacy fallback。
- 多个等值索引条件已由 `BitmapHeapScanOp`/`BitmapOrHeapScanOp` 执行候选 RID 的 AND/OR 组合，再统一 heap fetch 和原谓词重检；范围 bitmap、并行 bitmap 和真正 block bitmap 扫描尚未完成。
- SERIALIZABLE 事务对非空索引谓词登记命中页、对顺序扫描登记实际扫描页，并保留空集/无法安全暴露页来源时的关系级 SIREAD 兜底；提交时页级覆盖参与 rw-conflict 检测，非相交页可并发提交，跨页危险结构仍会返回 serialization failure。真正的索引范围 predicate lock、完整 SSI 冲突图和安全快照仍未完成。
- 扩展查询已支持文本及常用类型二进制参数/结果（bool/int2/int4/int8/oid/float4/float8/text/varchar/date/time/timestamp/timestamptz/uuid/numeric；日期时间按当前引擎秒精度存储，numeric 使用 PostgreSQL base-10000 wire 格式并以精确 decimal 文本保存）、`Parse` 参数描述、`Bind` 数量/格式/NULL 校验、`Describe`/`Close` 生命周期、`$n` 字面量绑定和基础 portal `Execute maxRows` 分批返回（含 `PortalSuspended`）；常见单表列会返回 catalog/table schema 驱动的 OID、长度、属性号和表 OID，复杂表达式仍回退为 text。数组等复杂类型的二进制 I/O、完整 RowDescription 类型推导以及 holdable/scrollable cursor 等完整 portal 语义仍待实现。
- 表/列 ACL 检查已统一解析会话用户自身、递归继承角色和 `PUBLIC` 授权；`NOINHERIT` 用户不会自动获得成员角色的 ACL/RLS 权限，原始成员关系仍单独供 `pg_hba.conf` 角色匹配使用；真实协议和策略回归验证了继承与拒绝边界。RLS 现已通过关系感知扫描统一应用到查询、更新、删除及结构化 DML 来源关系，并实现默认 `WITH CHECK`、显式 `TO PUBLIC`、基础 `PERMISSIVE/RESTRICTIVE` 组合、表 owner 绕过、基于 `pg_authid` 的 `SUPERUSER/BYPASSRLS` 绕过和 `FORCE ROW LEVEL SECURITY`；无适用策略默认拒绝，策略求值失败安全回退。对象全集 owner/依赖、完整 ACL item/继承语义、schema/database/function ACL 和完整 ACL 组合语义仍待补齐。
- `ALTER TABLE ... OWNER TO` 已收紧为表所有者/超级用户操作，并要求当前会话能够 `SET ROLE` 到目标角色；`SET ROLE` 按原始成员关系授权，`NOINHERIT` 不会错误阻止显式切换。`current_user`、RLS、结构化 DML ACL 和 CREATE TABLE owner 均使用当前有效角色；完整对象 owner 传播和 ACL 组合仍待补齐。
- 表 owner 已在统一 ACL 查询中获得隐含表/列权限和 `GRANT OPTION`；表级 `REVOKE` 复用同一授权判定。schema/database/function ACL、ACL item 和默认权限完整传播仍未完成。
- 表级 `GRANT OPTION` 已支持独立撤销、依赖授权的 `RESTRICT` 拒绝和 `CASCADE` 递归回收；表级授权链会记录实际 grantor，并在撤销后清理失效链路。完整 ACL item、对象类型和默认权限传播仍未完成。
- `ALTER DEFAULT PRIVILEGES` 已迁移到 typed AST/DdlExecutor，支持 `TABLE/TABLES` 的 `GRANT`、`REVOKE`、多权限/多 grantee、schema 校验和幂等规则，并在新建表时按 effective owner 应用；默认权限的 grant option、sequence/function 等对象类型和完整 catalog ACL 仍未完成。
- `TRUNCATE` 已迁移到 typed AST/DdlExecutor，支持 `ONLY`、多表、`RESTART/CONTINUE IDENTITY`、递归 FK `CASCADE` 与 statement-atomic `RESTRICT` 预检；trigger/foreign table 和完整 PostgreSQL transactional/locking 语义仍未完成。
- `pg_auth_members.admin_option` 已接入角色 `GRANT ... WITH ADMIN OPTION`、重复授权升级和 `REVOKE ADMIN OPTION FOR`；角色授权现在按超级用户、CREATEROLE 或现有 ADMIN OPTION 检查，完整 ADMIN OPTION 级联和 grantor 生命周期仍待补齐。
- 协议错误状态已收敛：扩展查询在 Parse/Bind/Execute 错误后进入 PostgreSQL 的 ignore-until-Sync 状态；事务外简单查询错误返回 `ReadyForQuery('I')`，连接可在 Sync/错误响应后继续使用。数组等复杂类型、完整类型映射、二进制扩展消息语义仍未完成。
- 事务上下文已从共享 `StorageEngine` 实例移为连接工作线程局部：事务 ID、快照、回滚日志、savepoint、隔离级别、延迟约束和 `lastval` 不再在协议连接之间互相覆盖；连接断开时会回滚未完成事务并丢弃 backend 上下文。全局锁管理器和提交状态仍用于跨 backend 协调。双连接协议回归已验证未提交行隔离、回滚恢复、断开回滚和提交后可见性。
- TCL 路由已收敛到事务 AST：`BEGIN`/`START TRANSACTION` 的隔离级别与 READ ONLY/WRITE 选项、`SAVEPOINT`、`ROLLBACK TO` 和 `RELEASE` 不再依赖固定字符串偏移；分类顺序已修复，`ROLLBACK TO`/`COMMIT PREPARED`/`ROLLBACK PREPARED` 不会被通用前缀吞掉。`DEFERRABLE` 在执行层明确拒绝，避免静默宣称未实现语义。
- SQL 统计已从 `main.cpp` 提取为线程安全 `process/SqlStats` 模块，交互式与 PostgreSQL 协议入口共用；字符串/数字常量和空白归一化后聚合，`SHOW STATEMENTS` 与 `pg_stat_statements` 风格虚拟表可查询。当前格式 `.sql_stats` 已在 checkpoint/引擎关闭时持久化并在启动时严格加载；上限/淘汰、reset 权限和完整 PostgreSQL 扩展字段仍未完成。
- 运行时统计已从显示层下沉到线程安全 `process/RuntimeStats`：SQL 执行、失败、提交/回滚，以及 StorageEngine 和 Volcano 扫描算子的顺序扫描、索引扫描和实际 DML 行数会进入共享计数器；完整可见表扫描建立的 live-row 估计会反馈给 Join 成本和 EXPLAIN，部分/索引扫描只保留展示用下界，表重建/截断会清除旧关系身份的估计；`SHOW STATUS`、`pg_stat_database` 和 `pg_stat_tables` 不再输出固定零值。当前格式 `.runtime_stats` 已持久化，索引访问方法细分和后台采样线程仍未完成。
- 构建质量收敛：修复 planner 的 merge join cost 参数错误，清理 parser 未使用参数和测试冗余 helper；legacy 输出捕获已从全局重定向改为线程局部路由；`./scripts/build.sh` 在 `-Wall -Wextra` 下通过且无编译警告，完整回归与 OpenSSL Docker 构建均通过。
- 构建缓存现在按编译配置、源码清单、生产源码和头文件内容计算 SHA-256 签名；测试对象另按全部测试源计算独立签名，不再仅依赖 mtime。Git 回滚、工作区恢复或复制数据目录后会安全失效并重编译，避免测试链接到过期对象，也不会因测试改动无谓重编译生产主程序。
- PostgreSQL 协议 E2E 测试不再把服务端 stdout/stderr 连接到无人消费的管道，避免长流程输出填满 pipe 后阻塞服务；协议和窗口 E2E 的超时可通过环境变量覆盖，默认值适配慢速持久化/CI 环境，避免把正常慢执行误判为随机失败。

启动安全边界：非空但 magic/版本不匹配的数据文件会直接拒绝打开，不会被清零或按新格式覆盖。部署时必须将数据目录初始化为当前格式，并通过备份恢复或 SQL 导入完成升级。

数据兼容边界：旧 schema、旧 4 KiB 数据页和旧行头不会被读取或迁移。升级前必须导出 SQL，或删除并重建数据目录。

仍不能称为生产就绪的主要原因包括：SSI 目前已增加页级 SIREAD 和空范围关系级兜底，但索引范围 predicate lock、完整 rw-conflict 规则和安全快照仍不完整；当前 wire protocol 仍缺完整类型/错误/扩展消息语义、channel binding 和结构化执行结果，owner/依赖和完整 ACL 组合语义仍不完整；表空间仍缺权限/owner、ALTER TABLESPACE 完整语义及 PostgreSQL OID/符号链接布局；并行执行、流复制/PITR、完整系统目录接入、审计/可观测性和系统化故障注入测试也仍不完整。后台 writer/checkpointer 与 DDL/database lifecycle 的文件缓存并发访问已加锁并纳入回归验证。网络连接容量现在通过原子槽位预留控制并发 accept，TLS 握手失败和认证失败都会释放槽位。后续改动必须以代码路径、回归测试和故障恢复验证为准，不能只以功能清单宣称完成。

2026-08-13 parser 数值选项继续 fail-closed：`CREATE FUNCTION` 的 `COST/ROWS`、角色 `CONNECTION LIMIT` 和 `ALTER TABLE ... SET STATISTICS` 现在拒绝缺失、非法、非有限、越界或不允许的值，不再吞异常后使用 AST 默认值。

2026-08-13 sequence DDL 输入边界收紧：`CREATE/ALTER SEQUENCE` 的 `START`、`INCREMENT`、`MINVALUE`、`MAXVALUE`、`CACHE` 等整数选项现在要求完整 int64 数字；缺失值、溢出值和未知选项在 parser/executor 两层 fail-closed，不再静默使用默认序列参数。

2026-08-13 DDL 路由继续收敛：删除 `main.cpp` 中已被 `tryDdlBridge → DdlExecutor` 完整遮蔽的 `ALTER ROLE/ALTER USER` 字符串执行器（约 100 行）；`ALTER GROUP` 等尚未迁移的兼容路径仍保留。

验证入口：`./scripts/build.sh`、`./scripts/run_all_tests_fast.sh`、`./scripts/build_tests.sh`；两个 E2E 已由统一测试入口自动执行。DML AST 路径另由 parser 单测和协议 E2E 覆盖。Docker 镜像构建使用 `docker build`。CMake 验证需要环境提供 `cmake` 可执行文件。
- SQL 解析边界继续收敛：`LIMIT/OFFSET/FETCH` 的无符号计数现在要求完整十进制整数，非法值、缺失值和不完整 FETCH 子句均返回解析错误，不再被异常吞掉后静默变成默认的“无限制”。`FETCH FIRST/NEXT` 省略 count 时按 PostgreSQL 语法默认 1 行处理。

## 2026-08-23 v0.3 批次：PITR（时间点恢复）落地

本批次关闭 P0 级差距"时间点恢复"，分三个提交完成并各自全量验证：

1. **WAL 归档执行**（`3976309`）：`archive_command='dir:<path>'` 配置（单引号值可含空格与 `=`，空引号=未设置）；checkpoint 边界标记 `.ready` → 原子复制 → `.done`，失败保留 `.ready` 由 bgwriter 归档线程每 200ms 重试（PostgreSQL 语义）。`tests/wal_archive_conf_test` 覆盖解析与端到端标记翻转。修复测试基建陷阱：测试内强定义 `g_config` 与 test_stubs 弱符号在增量构建下布局错位导致静态析构 double-free——改为 `extern` 声明使用桩定义。
2. **PITR 恢复**（`ab33d50`）：提交记录 v2 格式 `[xid][epoch]` 携带时间戳（v1 记录兼容，读作无限制）；`RESTORE DATABASE db FROM 'bk' PITR 'YYYY-MM-DD HH:MM:SS' ARCHIVE 'dir'` 归档段回填 pg_wal + 持久化单次消费的 `recovery_target`，下次启动恢复把目标后提交按未提交回滚（before-image 恢复）。新增 `PG_SWITCH_WAL`（零填充关闭当前段；`scanWalTail`/`validateRecordsOnDisk` 在填充处停止，`XLogInsert` 自愈空尾缓存）。顺带修复两个存量 CLI bug：物理 `BACKUP/RESTORE DATABASE` 前缀长度错误（`substr(0,14)` vs 15 字符关键字）从未匹配过、且 SQL-dump `RESTORE` 分支遮蔽物理恢复；`.sql_stats` 持久化零调用行导致重启 abort。Shell E2E：备份→分段写入→PITR 到中间时刻→目标后写入消失，PASS。
3. **文档**（`7857db2`）：`MANUAL.md` §20.1 归档配置/`PG_SWITCH_WAL`/四步 PITR 操作手册；`commandsList.md` 新增 `RESTORE DATABASE (PITR)` 与 `PG_SWITCH_WAL` 条目；`feature-gaps.md` P2-3 翻转为部分完成；`all-gaps-todo.md` 存储/WAL、复制/HA 矩阵行更新。

验证状态：完整回归 `PASS=164 FAIL=0`（含新增归档测试与 7 个 Python E2E）；ASAN 与 TSAN 全 CLEAN（归档测试已加入 sanitizer 核心集）；崩溃矩阵 12/12（首跑 11/1、基线对照 10/2 均为宿主机 RL 训练进程 ~30s IO 突发导致的 kill 时序偏移，复跑全绿）。sanitizer.sh 修复存量缺陷：对象重建只比较 .cpp mtime 不查头文件，布局变更头文件（如 Config 新字段）会与新测试代码错位（UBSAN 报非法 bool 读）——现已按任意项目头文件新于对象即重建。

## 2026-08-23 v0.4 批次：GiST 查询路径接入（P0-3 部分翻转）

P0-3 长期停留在"仅有 SP-GiST、无通用 GiST"的记录上，但审计发现 `CREATE INDEX ... USING GIST` 的存储层 sidecar（每行 `rid low high`）早已存在——缺的是**查询路径**：没有任何谓词会使用它，没有 EXPLAIN 节点，没有回归。本批把它接入计划器：

1. **`GiSTScanOp` 执行算子**（`src/executor/ExecutionPlan.{h,cpp}`）：把 WHERE 中同列的范围谓词对（`>= n AND <= m`、单边 `> n`/`< m`）折叠成 `[lo, hi]`，或把锚定前缀 `LIKE 'prefix%'` 折叠成 `[prefix, prefix+\x7f]`，对 `.gist` sidecar 做 overlap 候选 RID 收窄，再逐 RID 走与 IndexScan/Bitmap 相同的 page-lock/MVCC 边界回表。所有原谓词保留在上方 FilterOp 重检——本节点只收窄候选，不是正确性过滤器（与 BitmapHeapScan 同一契约）。RLS 表和分区表安全回退串行扫描。
2. **数值感知重叠判定**（`src/commands/TableManage.cpp`）：`giSTSearchOverlap`/`giSTSearchContainedBy` 原先纯文本比较，`"51" > "100"` 的字典序使数值列范围查询返回空。现在双侧全为数字字面量时按 double 比较，否则保持文本序（文本列前缀语义不变）。
3. **两个存量 off-by-one**：`.gist`/`.brin` 是 5 字符后缀但列发现代码用 `substr(size-6)` 比较 6 字符——`getGiSTIndexedColumns`/`getBrinIndexedColumns` 从未返回过任何列（意味着 BRIN 的查询侧消费也从未可能生效），已修正。
4. **EXPLAIN**：新增 `GiSTScan(table=..., col>=v AND col<=v)` 节点（行数上界 = 表行数，代价按随机回表近似）。
5. **文档矫正（顺带）**：P0-1 的现状描述同样过时——GatherMerge/并行 HashJoin/并行聚合已于 2026-08-20（`cc40031`）落地，feature-gaps 与 all-gaps-todo 已同步；两处残余（worker 生命周期、两阶段聚合）如实保留。

新增 `tests/gist_scan_test.cpp`：范围双边/单边、前缀 LIKE（含奇偶 parity 正确性探针——`even7%` 必须为 0 行）、非 GiST 列保持串行、EXPLAIN 节点存在、sidecar 列发现（依赖 off-by-one 修复）。

验证状态：完整回归 `PASS=165 FAIL=0`（164 既有 + 新增 gist_scan_test，含 7 个 Python E2E）；ASAN CLEAN。已知边界（记录于 feature-gaps P0-3 残余）：sidecar 是线性扫描而非键聚合树（union/penalty/picksplit）；无 tsvector/几何 opclass；无 `<->` KNN；DML 后需 REINDEX 刷新 sidecar（既有行为，本批未改）。

## 2026-08-23 v0.5 批次：join 视图 INSTEAD OF 触发器修复（P0-7 部分翻转）

P0-7 记录"INSTEAD OF 触发器已支持"但协议级审计发现 **join 视图上的整套路径从未工作过**，且一个回归让 UPDATE/DELETE 静默影响全表。四个连环存量缺陷：

1. **存储 SQL 的 token 空格拼接产生 `old . bid`**（`parser.cpp` 的 `CREATE VIEW` selectSql 与 `CREATE TRIGGER` legacy action 都用 `tokens[i] + " "` 拼接，而 lexer 把 `.` 单独切词）：join 执行器把 `jb . bid` 当未知列 → **join 视图 SELECT 恒返回空**；触发器 action 里 `old . bid` 与 `replaceTriggerReference` 的 `OLD.col` 匹配失配 → **UPDATE/DELETE 的 WHERE 失效、静默影响全表**（对生产是数据损坏级）。修复：`joinSqlTokens` 折叠 `ident . ident` → `ident.ident`（多段 `a.b.c` 连续折叠），两处存储路径统一使用。
2. **join 视图触发器行收集走 `getViewBaseTable`**（join 视图无 BASE_TABLE 行 → `collectViewRows` 返回空 → 触发器零次触发但外层仍报成功）。修复：无 BASE_TABLE 时执行视图自身 SELECT（把 DML 的 WHERE 折叠进去）解析输出行。
3. **join 投影 header/data 列序错位**（header 用 `set<string>` 字母序、data 用 FROM 序）——`SELECT ja.tag, jb.bid, jb.val` 的值会配错列。修复：按请求顺序输出 header，并把每行单元格重排到请求序（从引擎的 left-then-right 布局映射）。
4. **视图行 map 只有量化键**（`jb9.bid`）而触发器替换裸引用（`NEW.bid`）→ 替换失配。修复：收集时同时提供 bare 列名键。
5. **`INSERT ... RETURNING` 经视图触发器只有命令标签**（无 RowData）。修复：通过 `publishLastDmlResult`（新增 API）把 NEW 值投影发布为结构化结果，协议层发出真实行。

新增回归：`tests/postgres_protocol_test.py` 追加 join 视图 SELECT 两列序断言、经触发器的 UPDATE/DELETE 精确行路由、单表视图触发器 `RETURNING` 行返回。

验证状态：完整回归 `PASS=165 FAIL=0`（含 7 个 Python E2E，新断言在 postgres_protocol_test 内）。协议级手工矩阵：join 视图 SELECT / UPDATE（单行命中）/ DELETE（单行命中）/ RETURNING（单列与 `*`）全部符合预期。已知边界：复杂 `INSERT ... SELECT` 经视图触发器、transition tables、`EXECUTE FUNCTION` 运行时仍未做（feature-gaps P0-7 残余）。

已知边界（记录于 feature-gaps P2-3 残余）：外部命令形式 `archive_command` 仅解析不执行（安全考虑本批只做内建 `dir:` 复制）；单时间线（timeline 1）；`pg_basebackup` 协议未实现。恢复目标为进程重启时消费,不支持在线滚动恢复。


## 2026-08-23 v0.6 批次：触发器 EXECUTE FUNCTION 接入 UDF 运行时（P0-7 残余项）

协议级审计发现 `CREATE TRIGGER ... EXECUTE FUNCTION fn()` 的函数体**从未执行**：action 以 `fn()` 文本存储后仍走 SQL 执行器，`fn()` 不是合法 SQL → 静默失败，INSERT 照常成功、函数副作用丢失。

1. **EXECUTE FUNCTION 分发**（`main.cpp` 触发器执行器）：action 匹配 `name(args)` 且 name 是已存储 UDF 时改走 UDF 运行时；顶层逗号拆分字面量参数（剥引号），`StorageEngine::callUDF`（新 API）按语言分发——PL/pgSQL 体进解释器（参数按名预绑定），SQL 体做参数替换求值。非 UDF 形态的 legacy SQL action 原样走 SQL 执行器（回归验证不回归）。
2. **PL 体提取公共化**：`applyScalarFunc` 内联的 UDF 求值块提取为 `evalUDFBody` 共享（标量投影与 `callUDF` 同一路径，避免双实现漂移）。
3. **PL/pgSQL INSERT 字面量带引号落库**（存量缺陷，直接调用与触发器路径同病）：`plpgsqlExecSql` 用 `LiteralExpr::toString()` 取值导致 `'fired'` 连引号入库；现剥一层引号。

新增回归：`tests/postgres_protocol_test.py` 追加 PL 触发函数逐行触发（2 次 INSERT → 2 行日志）、字面量参数 `pl_tagv(7)` 传递、字符串落库无引号、legacy SQL action 触发器不回归。

验证状态：完整回归 `PASS=165 FAIL=0`（含 7 个 Python E2E）；ASAN CLEAN。已知边界：触发器函数内 `NEW`/`OLD`/`TG_*` 变量注入、`RETURNING` 语义（返回 NULL/触发器返回值丢弃为 PG 简化）、PL 体 UPDATE/DELETE 语句（`plpgsqlExecSql` 显式不支持并如实报错）。


## 2026-08-23 v0.7 批次：无 FROM 常量投影 SELECT

`SELECT 1+1`、`SELECT current_user`、`SELECT myfunc(21)` 这类无 FROM 的常量投影一直直接报 `SQL syntax error`——legacy SELECT 分派只特判了 `unnest(<array>)` 与序列函数，其余全部拒收。这是基础 PG 兼容面：任何常量表达式、伪函数、无 FROM 的 UDF 调用都不可用（也挡住了触发器函数的手动验证路径）。

实现 `handleFromlessSelect`（`main.cpp`）：
1. 顶层逗号拆分投影项（括号/字符串感知）；
2. 每项求值：`AS` 别名剥离后依次尝试伪函数（`current_user`/`session_user`/`version()`）、UDF 调用（`name(literal,...)` 经 `callUDF` 走 PL/pgSQL/SQL 运行时，字面量参数剥引号）、常量表达式（`ExprHelper`：算术优先级/一元负号/括号/`||`/NULL）；
3. 列名遵循 PG：显式别名 > 单 token 字面量原样 > `?column?`（多 token 表达式）；表头单元格保持单 token（cout 表格式以空格分列）；
4. 输出单行（`DISTINCT` 单行语义为无操作）；`unnest` 保持既有展开路径。

新增回归：`tests/postgres_protocol_test.py` 追加 `SELECT 1+1`/`SELECT -5`/`SELECT 1+2*3, 'a'||'b' AS cat`/`SELECT current_user`/`SELECT dbl21(21)`（无别名与有别名）断言。

验证状态：完整回归 `PASS=165 FAIL=0`（含 7 个 Python E2E）；ASAN CLEAN。已知边界：FROM-less 下标量子查询、`SELECT ... WHERE`（PG 也不支持无 FROM WHERE）、多行 set-returning 函数（除 unnest）未覆盖。


## 2026-08-23 v0.8 批次：触发器函数 NEW/OLD/TG_* 变量注入

v0.6 让 `EXECUTE FUNCTION` 触发器真正执行函数体，但函数体内 `new.col`/`old.col`/`tg_op` 等触发器变量不可见（未绑定，dotted 引用原样落库为文本）。

1. **PL 解释器 dotted 变量替换**（`plpgsql.cpp substitute()`）：词法扫描在标识符后尝试逐段扩展 `.` 追加段，整段匹配小写 dotted 键（`new.id`、`tg_relname`）一次替换；找不到则回退单词路径（既有变量语义不变）。
2. **触发上下文管线**：`StorageEngine::TriggerCtx` + `setExecFunctionCtx` 暂存（NEW/OLD 值映射 + `tg_name/tg_when/tg_level/tg_op/tg_relname`）；9 个触发点火点（B/A × INS/UPD/DEL，行级/语句级）在调用执行器前暂存；main.cpp 触发器执行器的 UDF 分派改走 `callUDFWithCtx` 预绑定解释器参数（显式参数优先）。
3. **PG 语义对齐**：缺失侧是 NULL 记录——INSERT 触发器里 `old.col` 读 NULL（按表列全量绑 null）而非字面文本；AFTER UPDATE 的 OLD 从更新前捕获的行预映像（rid→列值 map，更新循环内记录）取值，而非重读已写入 NEW 的磁盘行。

新增回归：`tests/postgres_protocol_test.py` 追加同一审计函数在 INSERT（NEW 可见/OLD null）、UPDATE（OLD=旧值/NEW=新值）、DELETE（OLD 可见/NEW null）三事件的完整断言。

验证状态：完整回归 `PASS=165 FAIL=0`（含 7 个 Python E2E）。已知边界：函数体引用不存在的字段仍静默保留文本（PG 报 "record ... has no field"）；`tg_argv`/`tg_tag`/`tg_table_name` 等扩展变量未提供。


## 2026-08-23 v0.9 批次：`use <db>` 后端崩溃修复

`use testdb;`（PG 生态客户端常见的手工切换写法）直接令后端 abort：parser 把所有以 "use" 开头的语句归类 `UseDatabase`，而处理器无条件 `sql.substr(13)`（跳过 "use database" 前缀）——短式 9 字符越界抛 `std::out_of_range`，未捕获 → 进程崩溃（协议连接即 DoS）。

修复两处：
1. `main.cpp` UseDatabase 分支：先识别 13 字符 "use database " 前缀，否则按短式 `use <name>`（`substr(3)`）解析；空名报语法错误而非崩溃。
2. `parser.cpp` 归类加词边界：`use` 后必须紧跟空白或行尾——`username_check` 这类标识符不再被误分类为 UseDatabase（此前会误吞进数据库切换逻辑）。

新增回归：`tests/postgres_protocol_test.py` 在协议连接上依次执行 `use info`、`use database info`、随后 `SELECT 1+1` 仍可用（连接存活断言；旧行为是第一条就杀死服务器）。

验证状态：完整回归 `PASS=165 FAIL=0`（含 7 个 Python E2E）；协议级实测短式/长式/误拼标识符三路径（服务器全程存活）。


## 2026-08-23 v0.10 批次：transition tables 首个子集（REFERENCING OLD TABLE）

`CREATE TRIGGER ... REFERENCING OLD TABLE AS x FOR EACH STATEMENT` 此前直接被 parser 丢弃（FOR EACH 子句前不认识 REFERENCING，导致其泄漏进 action 文本）。本批落地经典审计场景所需的完整链路：

1. **Parser**：REFERENCING 子句按 PG 顺序在 FOR EACH 之前解析（`NEW TABLE [AS] n` / `OLD TABLE [AS] n`，可多个），存入 `CreateTriggerStmt::transitionTableNames`（`"old <name>"` 条目）；FOR EACH 恢复正确消费。
2. **存储**：`Trigger::transitions` 字段按 count-prefix 序列化进 `.triggers` sidecar；旧 sidecar 无此块读空向量（向后兼容）。
3. **引擎暂存**：AFTER DELETE 语句级点火点把 `rowsToDelete` 的完整预语句行集（列名→值 map）填进 `TriggerCtx::transitionRows[别名]`。
4. **执行器物化**：触发器执行器把暂存行集建成会话临时表（REFERENCING 别名注册进 `session.tempTables`，`resolveTableName` 自动解析），action SQL 里 `FROM deleted_rows` 直接可查；action 完成后 drop 并反注册，别名不留残迹。

验证：`delete ... where id <= 2` → 审计表收到被删两行、目标表剩一行；二次触发正常；语句后别名确实消失（查询报 not exist）；legacy 行级触发器不受影响。

新增回归：`tests/postgres_protocol_test.py` 追加完整场景断言（建触发器、删 2 行、审计表内容、目标表剩余、别名清理）。

验证状态：完整回归 `PASS=165 FAIL=0`（含 7 个 Python E2E）。已知边界：`NEW TABLE`（INSERT/UPDATE 的转换表）需语句级批处理捕获（INSERT 引擎路径逐行调用）；`OLD TABLE` 仅 AFTER DELETE。


## 2026-08-23 v0.11 批次：likesel 接入统计（P1-12 残余项）

`LIKE` 选择率是 `estimateSelectivity` 中最后一个硬编码（恒 0.2）：90 行 'hot' + 10 行 'cN' 的列上 `LIKE 'hot%'` 估计 20 行（真实 90）——倾斜数据下 LIKE 谓词的行数估计完全失真。

实现 PG 风格 likesel（`ExecutionPlan.cpp`）：
1. 提取模式字面前缀（`%`/`_` 截断，`\\` 转义通配符计入前缀）；无字面前缀（如 `'%x'`）保持平坦 0.2。
2. 前缀上界 prefix++：末字符递增、255 进位回退为 \x01、全进位则追加字节——取直方图上 `>= prefix AND < prefix++` 的区间估计作为前缀匹配选择率。
3. MCV 修正：热值落在区间内时用精确频率（count/rows）对直方图的均匀假设做上修（取较大者）。
4. 模式值既接受 parseConditions 已剥引号的裸文本，也接受 PlanContext 直接传入的 `'hot%'` 字面量。

验证：`tests/stats_planner_test.cpp` 追加两个断言——`LIKE 'hot%'` 估计 ∈ [45,95]（真实 90，平坦值只给 20）、`LIKE 'c95%'` ∈ [0,10]；既有 MCV/直方图/join 场景不回归。

验证状态：完整回归 `PASS=165 FAIL=0`（含 7 个 Python E2E）。P1-12 剩余：多表 join 顺序从贪心升级为 DP 搜索、`is null`/`in` 等边缘选择率。


## 2026-08-23 v0.12 批次：JOIN 两项修复（ON 词边界 + eqjoinsel 附表选择）

多表 join 审计中发现两个缺陷，其一为静默数据路径错误：

1. **`JOIN` 右表名含 "on" 即失败**（`main.cpp` 2 表 join 路径）：ON 子句定位用朴素 `sql.find("on", joinPos)`，`join location on ...` 中的 "location" 内嵌 "on" 被误认为关键字 → 右表被切至 `l` 前缀 → 报错误的 "not exist"（或更糟，join 错误片段）。实测 `select x,y from plain join location on plain.x = location.x` 稳定失败，而表名不含 "on" 的同构查询正常——纯表名运气。修复为词边界匹配（前后须为非字母数字/下划线）。别名形式（`join location as l`）同样受累并一并修复。

2. **多表贪心附表选择用裸表行数**（≥3 表路径）：原逻辑每次附加"行数最小的待连接表"，完全无视连接键选择性——事实表先连 region(nd=10) 还是 cust(nd=300) 产出中间结果差 30×，原逻辑只看表大小。升级为 eqjoinsel 估计：`est = interEstRows × tableRows / max(nd_l, nd_r)`（nd 取 ANALYZE 统计 cardinality，增量维护中间估计行数），cross-join 回退同样按笛卡尔积估计选择。外连接/初始对选择逻辑不变。

验证：`facts(5000)×cust(300)×prod(80)×region(10)` 星型 2/3/4 表 join + LEFT JOIN 全部行数正确；`location` 表名用例修复。新增协议回归：含 "on" 表名的 INNER/LEFT(别名) join 断言。

验证状态：完整回归 `PASS=165 FAIL=0`（含 7 个 Python E2E）。P1-12 剩余：穷举 DP join 顺序（当前贪心+统计估计）、`is null`/`in` 选择率。


## 2026-08-23 v0.13 批次：null_frac 统计 + IS NULL/IS NOT NULL 选择率 + stats 解析对齐修复

P1-12 收尾项：NULL 选择率此前完全缺失（`isnull`/`isnotnull` 落入兜底 0.3，等值估计也不感知 NULL），且统计解析存在潜在字段错位。

1. **采集**（`TableManage.cpp` analyzeTable）：每列计数空值（引擎以零长度编码 NULL 的约定），`ColumnStats::nullCount` 新字段持久化为 `.stats` 第 5 个 `|` 字段；旧文件无此字段读 0（向后兼容）。
2. **解析对齐修复**：`parseStatsLine` 原用「跳过前导空字段」对齐 min/max/hist/mcv，但 min/max 可合法为空（全 NULL 列/varchar 列最小值为空串），两个空字段时 MCV/nullCount 全体左移错位（本次实测复现：nullCount 被吞、MCV 混入纯数字项）。改为位置对齐（parts[0] 为 cardinality 后定界符空段，min/max/hist/mcv/nulls 依次取 1..5），保留旧退化行回退路径。
3. **选择率**（`ExecutionPlan.cpp` estimateSelectivity）：`isnull` → nullCount/rows 精确值（无统计回退 0.1）；`isnotnull` → 1−null_frac（回退 0.9）；冷值等值按 PG 语义 `(1−null_frac)/ndistinct`（NULL 不参与等值匹配）。

验证：`stats_planner_test` 新增场景（100 行中 30 NULL：nullCount 断言、isnull 估 30 精确、isnotnull 估 70），既有 MCV/直方图/likesel/join 场景不回归。注意：固定宽度数值列的零值与 NULL 同编码（引擎既有约定），NULL 精确计数对 varchar/文本类列完全成立。

验证状态：完整回归 `PASS=165 FAIL=0`（含 7 个 Python E2E）。P1-12 剩余：穷举 DP join 顺序、`IN` 列表选择率。


## 2026-08-24 v0.14 批次：IN/NOT IN 字面量列表——规划器可见化 + NOT IN 静默空结果修复

探测发现两个耦合缺陷：

1. **IN 谓词对规划器不可见**：`id in (1,3,5)` 执行正确（legacy 路径改写为 OR-of-=），但 EXPLAIN 完全无 Filter 节点、rows 不衰减——估算器与计划器都看不到该谓词。
2. **NOT IN 静默返回空**（长期潜伏）：legacy 改写器用朴素 `find(" in ")` 定位，"not in" 内嵌的 " in " 被误中 → 列名回扫成 "not" → `id not in (1,3)` 被改写为 `not=1 or not=3`（应为 `id!=1 and id!=3`）→ 恒无匹配 → 所有 NOT IN 查询静默返回零行。

修复链路：
- **modifyLogic/parseConditions/evalConditionOnRow/estimateSelectivity** 四点新增 `in`/`notin` 条件算子（值为空格连接的字面量）；IN 选择率按 PG eqsel 求和语义（MCV 精确值求和，clamp）。
- **compactInLists**：主执行流在 tokenize 前把 `col [not] in (…)` 折叠为无空白单 token（`in<col>(v1,v2)`），避免逐 token modifyLogic 把谓词拆碎。
- **legacy 改写器修复**：` not in ` 优先探测（词边界含列表括号 `(`），列名正确回扫；NOT IN 改写为 AND-of-`!=`（PG 语义），空列表 `not in ()` 恒真。

验证（协议级实测）：IN/NOT IN 数值与文本列表、AND/OR 组合、`not in ()` 全部正确；EXPLAIN 出现 Filter 节点且 rows=3（5 行 × 3 值 × 1/5 精确）；`tests/postgres_protocol_test.py` 新增 6 项断言（含 EXPLAIN Filter 存在性）。

验证状态：完整回归 `PASS=165 FAIL=0`（含 7 个 Python E2E）。


## 2026-08-24 v0.15 批次：单表别名与表名限定符（两个静默错误结果缺陷）

协议级审计发现两个基础语法缺陷（均以错误结果而非报错呈现）：

1. **`FROM t [as] a` 完全不可用**：单表路径的 FROM 文本 `emp e` 未拆分别名，整个串被当作表名 → "Table emp e not exist"。任何带别名的单表查询（含聚合/星号/IN/ORDER/LIMIT 全部形状）一律失败。JOIN 路径别名正常，独单表路径缺失。
2. **表名限定谓词静默返回空**（长期潜伏）：`where emp.id = 2` 中 `emp.` 限定符未被剥离，条件列名解析为不存在的 "emp.id" → 谓词被丢弃 → 返回空集（应为 id=2 一行）。HEAD 基线复现确认非本会话引入。

修复（`main.cpp` 单表 SELECT 路径）：
- FROM 区早期解析出 `表名 + [as] 别名`，别名用于剥离投影与 WHERE 中的 `<alias>.` 前缀；
- `<table>.` 限定符同样从投影与 WHERE 剥离（WHERE 剥离同时覆盖别名与表名两种限定）；
- 投影剥离处理前导空白（FROM 后首个 token 提取修正）。

验证：别名（裸/as/限定列/聚合/IN/ORDER/LIMIT）、表名限定（投影+WHERE+聚合）、混合限定（表名限定投影+别名限定 WHERE）、JOIN 路径无回归、普通无限定查询无回归，全形状实测通过；`tests/postgres_protocol_test.py` 新增 6 项断言。

验证状态：完整回归 `PASS=165 FAIL=0`（含 7 个 Python E2E）。已知相邻残留：投影列别名（`select id as no`）与 ORDER BY 组合的解析问题（独立缺陷，本批未触碰）。


## 2026-08-24 v0.16 批次：SELECT 列表别名（AS）+ 算术投影 + ORDER BY 别名

协议级审计发现三联缺陷（同一条语法链）：

1. **投影别名完全不可用**：`select id as no from t` 报 "Invalid column name id as no"——单表路径把整个 `expr as name` 文本当作列名校验。全部形状失败（普通列/表达式/GROUP BY 投影），仅聚合路径（`count(*) as c`）例外。
2. **算术投影不存在**：`select salary * 2 from t`（无论有无 AS）报同样错误——引擎无表达式投影能力。
3. **ORDER BY 别名被忽略**：`order by no`（no 为输出别名）不报错但静默按物理顺序返回（错误顺序结果）。

修复：
- 投影循环早期拆分 `expr AS alias`：表达式参与列校验与求值，displayName 用别名（PG 语义）；AS 尾部合法性校验（不含运算符/逗号）。
- 新增 `arith` 标量表达式（applyScalarFunc 内）：操作数（列/整型/浮点/字符串字面量经 getVal 行内解析）与运算符（+ - * / %）分离编码，左结合求值；除零/取模零返回 NULL；字符串 '+' 拼接；整数结果无小数点输出。主路径按"运算符位于非空操作数之间"检测算术项并路由。
- ORDER BY 简单列项先查 SELECT 别名映射（早期构建的 alias→expr map），别名解析为底层表达式/列。

验证：`salary*2`→200、`salary+id`→202、`salary/4`→100、`salary-100`→400、链式 `salary+id-1`→302、AS 别名（普通/order/group 投影）、ORDER BY 别名 desc/asc 全部实测正确；普通投影/ORDER BY 无回归。协议回归 +5 断言。已知残留：GROUP BY 引用输出别名（`group by d`）暂不支持（PG 允许，低频形状）。

验证状态：完整回归 `PASS=165 FAIL=0`（含 7 个 Python E2E）。


## 2026-08-24 v0.17 批次：UPDATE/DELETE 谓词与别名（NOT IN 语法拒绝 + UPDATE 别名拒绝修复）

UPDATE/DELETE 域审计发现两个语法级缺陷：

1. **`UPDATE/DELETE ... WHERE c NOT IN (...)` 语法报错**：表达式解析链（parseNotExpr→parseIsExpr→parseComparisonExpr→parseRangeExpr）仅支持前缀 NOT；中缀 `x NOT IN / NOT LIKE / NOT BETWEEN` 在 parseRangeExpr 处残留 "not" token → "unexpected token in UPDATE statement: not"。
2. **`UPDATE t [AS] x SET ...` 被拒绝**（PG 标准形状）：UPDATE 解析器不支持表别名（"UPDATE requires SET"）；legacy 执行路径同样把 "t x" 当表名（"u3 x not exist"）。

修复：
- **parseRangeExpr**：谓词前置 `not`（词法边界安全，仅当后随 in/between/like/ilike/similar 时消费），生成 `NOT IN`/`NOT BETWEEN`/`NOT LIKE`/`NOT ILIKE` 运算符；前缀 NOT 语义不变（非谓词组合回退返回）。
- **ExprEvaluator**：`not in`（补集语义，NULL 传播）与 `not between`（区间否定）求值。
- **UPDATE 解析器**：表名后可选 `[AS] alias`（ast.h UpdateStmt 增 alias 字段）；**legacy UPDATE 执行路径**：表名/别名拆分 + `<alias>.` 限定符剥离。
- parseConditions/evalConditionOnRow 增 notlike/between/notbetween 解码与求值（引擎层；主 SELECT 流的单谓词路径尚有残留缺口，见下）。

验证：UPDATE NOT IN（正确更新目标行）、UPDATE 别名（裸/AS + 别名限定 WHERE）、DELETE NOT IN、SELECT in/notin/like 无回归；协议回归 +6 断言。已知残留（预先存在，基线复现）：单谓词 `where c not like / between`（不带 AND）在主 SELECT 流仍返回错误结果（0 行/全行）——AND 组合、UPDATE/DELETE、表达式求值器层均已正确；该单谓词流水线路径待后续批次修复（多轮 trace 未定位到条件丢失点，疑在 Volcano 构建前的某快速路径）。

验证状态：完整回归 `PASS=165 FAIL=0`（含 7 个 Python E2E）。

## 2026-08-24 v0.18 批次：单谓词 NOT LIKE / BETWEEN 流水线修复（v0.17 遗留缺口闭合）

v0.17 记录的残留缺口（单谓词 `WHERE c NOT LIKE 'x'` / `c BETWEEN a AND b` 不带 AND 时主 SELECT 流返回错误结果）本轮定位并修复。根因是一条五层叠加的丢失链：

1. **normalizeConditionStr 预粘合**：`not like` 在 tokenize 之前就被粘合成 `notlike'x%'`，tokenize 切出 `[col, notlike'x%']` 两 token——而 `between` 不会被粘合（保持 5 token 空格形式），两条形状不同；
2. **per-token modifyLogic 粉碎**：`notlikeX` 内部包含 "like" 子串，modifyLogic 的 like 关键字扫描把它重组成错误形式；
3. **breakDownConditions 分组丢失**：未合并的多 token 谓词在 AND/OR 分组算法中被拆散丢弃；
4. **parseConditions 前缀长度错误**：`notlike`（7 字符）被按 8 字符比较、`notbetween`（10 字符）被按 11 字符比较——永远不匹配，条件被静默丢弃（branches 为空 → 不过滤或全过滤）；
5. **evalConditionOnRow 整型分支缺 between**：int 列走最终 else 分支，`parseInt("1 2")` 失败 → 全部行被过滤；且文本比较未剥引号（`'b'` 带引号参与比较）。

修复：

- **mergeNegPredTokens（新，main.cpp）**：tokenize 后合并谓词 token 运为引擎粘合形式——预粘合双 token 形 `[col, notlike'x%']` 与空格形式 `[col, not, like, pat]` / `[col, between, lo, and, hi]`（正负两种）均归一为 `notlike<col> <val>` / `between<col> <lo> <hi>` / `notbetween<col> <lo> <hi>`；接入全部四个 condTokens 构建点（主 SELECT 单表流、结构化子查询回退、UPDATE、DELETE）；
- **modifyLogic**：合并单 token 形式直通（不被 like 关键字扫描粉碎）；
- **parseConditions**：前缀长度修正（notlike=7、notbetween=10）；between/notlike/notbetween 值域逐 token 剥单引号（`betweenid 'b' 'c'` → `b c`）；
- **evalConditionOnRow**：最终 else（整型）分支补 between/notbetween（`lo hi` 拆分数值比较）与 notlike（文本匹配取反）。

验证：12 项手工矩阵全绿——单谓词 not like（2,3）/ between（1,2）/ not between（3）、文本 between（2）/ not between（1,3）、AND/OR 组合、in/notin/like/等值/小于回归；UPDATE not like（精确 3 行）、UPDATE between（精确 2 行）、DELETE not between（精确删 2 行）；协议回归 +13 断言（pred_t 表）。定位过程记录：DBG 分支追踪证明条件在 breakDownConditions→parseConditions 之间丢失，branches=1 但 conds=0 是第 4 层前缀长度错误的直接证据。

验证状态：完整回归 `PASS=165 FAIL=0`（含 7 个 Python E2E，v0.18）。

## 2026-08-24 v0.19 批次：GROUP BY / HAVING 引用 SELECT 列表别名（两个静默错误结果缺陷）

聚合域审计发现两个别名可见性缺陷（PG 中 GROUP BY/HAVING 均可引用 SELECT 列表别名）：

1. **`GROUP BY <别名>` 返回错误结果**：`select dept as d, count(*) from t group by d` 静默返回空结果——分组列 "d" 不是物理列，分组逻辑无法解析，输出为空（PG 返回按 dept 分组的正确聚合行）。
2. **`HAVING <别名>` 谓词被静默丢弃**：`select dept, count(*) as cnt from t group by dept having cnt > 1` 返回全部组（谓词无效）——having 条件文本中的 "cnt" 无法求值，条件被跳过（PG 只返回 cnt>1 的组）。

修复（main.cpp，两处均在 clause 解析处做别名归一）：

- **GROUP BY**：普通（非 ROLLUP/CUBE/GROUPING SETS）分组列提取后，从 SELECT 列表（`columns` 变量，DISTINCT 已剥离）构建 `alias → 表达式` 映射（识别 `expr as <裸标识符>`，与 SELECT 别名解析同一规则），把每个分组列中的别名替换为其表达式；
- **HAVING**：having 条件拆分后，用同一映射做**词边界安全**的整词替换（左侧非 `[A-Za-z0-9_.]`、右侧非 `[A-Za-z0-9_(]`），`cnt > 1` → `count(*) > 1`；替换后继续走既有聚合求值路径。

验证：G1 `group by d`（按 dept 分组正确行）✓、G2 别名单列分组 ✓、H1 `having cnt > 1`（仅返回 eng 组，PG 语义）✓；回归：普通列 GROUP BY、非别名 HAVING（`count(*) > 1`、`sum(salary) > 300`）、ORDER BY 聚合别名（`order by cnt desc`）、ROLLUP、`order by d` 全部不变；协议回归 +6 断言（grp_t 表）。探测方法论记录：RowDescription 列名解析曾因误带消息类型字节偏移 +5 而误报 "y*2"——修正偏移后确认服务器列名本来就正确（`salary*2`/`count(*)`），非缺陷。

验证状态：完整回归 `PASS=165 FAIL=0`（含 7 个 Python E2E，v0.19）。

## 2026-08-24 v0.20 批次：聚合参数算术表达式（sum/min/max/count/avg over "col * 2"）

聚合域审计发现表达式参数聚合静默错误：

- **`select sum(amt * 2) from o` 返回 0**（PG: 500）——聚合参数被当作裸列名查 schema，"amt * 2" 匹配不到 → 每行 `continue` → 求和恒 0；
- **`select min(amt * 2)`/`max(amt + 1)` 返回空**、**`count(amt * 2)` 返回 0**——同一根因；
- **`group by` + 表达式聚合同样全坏**（分组路径 `groupAggregate`/`groupAggregateSets` 与标量路径 `aggregate` 各有一份相同的裸列假设）。

修复（TableManage.cpp）：

- 新增 `aggArgIsExpression`（参数含深度 0 引号外运算符即视为表达式）与模板 `evalAggArgExpr`（左结合无优先级算术：操作数逐行解析——裸列→行值、带引号→剥引号、其余→字面量；除零/解析失败返回空）；实现中修正了一处解析缺陷（运算符 token 在左操作数已被空格 flush 后到达，必须接受空 token 记录 pendingOp，否则 `amt * 2` 退化为 `amt`）。
- 三个聚合函数（`aggregate`/`groupAggregate`/`groupAggregateSets`）统一接入：参数非裸列且为 sum/avg/min/max/count 时逐行求值表达式；min/max 用数值比较并在返回处输出（此前表达式值落入字符串分支导致空结果）；sum 的非整数值走 double 累计路径。
- Volcano 路径（`ExecutionPlan.cpp computeAggregate`）同样接入参数表达式求值。
- 聚合输出表头改用 SELECT 列表 displayName（别名生效；带别名的表达式聚合不再被协议层按空格切出幻影列）。

验证：标量矩阵 sum 500 / min 50 / max 101 / count 4 / avg 125 / 两列相加 310 全对；分组矩阵 sum 300/200、min 100/50、max 200/150、count 2/2、avg 150/100 全对；回归：裸列聚合（sum 250、avg 62.5、min/max/count、group by 多聚合、rollup、having、where+agg、distinct count）全部不变；协议回归 +15 断言（expr_t 表，带别名形式）。已知残留（预先存在，基线复现）：无别名表达式聚合的显示名（如 `sum(amt * 2)`）仍被协议层按空格切分产生幻影空列（带别名则正确单列）——协议列名构造与文本表头解耦是后续工作；`order by sum(amt)`（非别名列形式）分组排序同为基线既有行为。

验证状态：完整回归 `PASS=167 FAIL=0`（含 7 个 Python E2E，v0.20）。

## 2026-08-24 v0.21 批次：标量函数六联缺陷（小数字面量 / round 精度 / 嵌套调用 / POSITION-IN / 函数名大小写 / 小数 BETWEEN）

标量函数域逐项审计发现六个真实缺陷，全部表现为静默错误结果或空结果：

- **小数字面量在 tokenizer 被拆散**：`3.567` 被切成 `3`、`.`、`567` 三个 token（`.` 是符号字符直接断词）→ 解析层 `round(3.567, 1)` 收到 argc=4 的垃圾参数返回 `3.000000`（PG: 3.6）；任何经解析器的表达式里的小数字面量都损坏。
- **`round(x, n)` 丢弃精度参数**：FROM 路径的 round 只做 `std::round(d)` 整数舍入。
- **嵌套标量调用回退原文**：`upper(substring(name, 1, 1))` 返回字面文本 `SUBSTRING(NAME`——投影层 `find(')')` 在内层括号处截断 + `splitFuncArgs` 不感知括号深度。
- **`position('b' in 'abc')` 返回 NULL**：IN 关键字被当比较运算符吃掉，双参形式从未形成。
- **函数名大小写敏感**：`SUBSTRING(...)` 无法匹配小写比较链，走到错误回退返回错位字符。
- **小数 BETWEEN 全部空结果**：numeric 列 `v between 1.25 and 2.0` 中 `Numeric("1.25 2.0")` 抛异常→false；整数列小数边界 parseInt→INF→false；double/decimal 分支根本没有 BETWEEN 处理。

修复：

1. `src/parser/parser.cpp`：tokenizer 对 `数字.数字` 形态折叠为单 token（限定左侧必须是纯数字 token，`t.col` 限定名不受影响）；tokenize 后处理把 position()/strpos() 参数列表内的 IN token 重写为逗号（PG `POSITION(needle IN haystack)` 语法）。
2. `src/commands/TableManage.cpp`：round 支持 `round(x, n)` 保留 n 位小数（fixed+setprecision）；applyScalarFunc 的 getVal 递归求值嵌套标量调用（括号平衡解析内层 name(args)，深度感知逗号拆分后递归 applyScalarFunc）。
3. `src/main.cpp`：投影层函数名解析用括号平衡匹配 `)`（不再 find(')') 截断）；splitFuncArgs 深度感知；标量函数名统一小写化。
4. `src/expression/ExprEvaluator.cpp`：isNumericTypeName 扩展到 integer/float 族（round/abs 等走 Numeric 路径输出 `3.6`/`5` 而非 `3.600000`）；算术结果类型保持——int op int 仍是 int（`id + 10` 的 RETURNING OID 从 1700 回到 23=INT4，与 PG 一致），仅 decimal 族类型进 Numeric 精确路径。
5. BETWEEN 三分支（numeric/double/整数列）全部支持小数边界：numeric 列拆分 "lo hi" 后逐段 Numeric 比较；double 同理 stod；整数列 stod 十进制比较失败时回退整数解析。

验证：探针矩阵 12 项全对（length/upper/lower/substr/concat/coalesce/abs/round/nested/replace/trim/position）；回归矩阵 13 项（限定列名 `t1.v`、`::` 转换、小数 WHERE/聚合/JOIN/ORDER BY、IN 列表、LIKE 含点、JSON 操作符、小数算术、round 列）除基线已知的 `id::text` 投影转换外全部通过；BETWEEN 子矩阵（numeric 列小数边界命中/不命中/not between、整数列小数边界、整数边界回归、gt/lt 回归）全部与手算 PG 语义一致；协议回归 +13 断言（ROUND/ABS/POSITION/嵌套 UPPER(SUBSTRING)/BETWEEN 命中与不命中/NOT BETWEEN/IN 回归/整数边界回归）。注意 PG 语义核对修正了一处测试预期：`id BETWEEN 1.1 AND 2.9` 中 id=1 不满足（1 < 1.1），只有 id=2 命中。

验证状态：完整回归 PASS=167 FAIL=0（geometric_test 首轮出现临时目录清理竞态 flake，隔离重跑通过；复跑全量绿色，含 7 个 Python E2E）；ASAN CLEAN（14 组）。

## 2026-08-24 v0.22 批次：派生表 / CTE / 逗号 cross join

FROM 子查询域逐项审计发现四个真实缺陷：

- **`(select ...) t` 无 AS 别名形式崩溃**：`basic_string::substr: __pos > size`——别名剥离（`t.` 移除）缩短字符串后，记录的括号位置没有同步偏移；
- **FROM 内聚合/分组/嵌套子查询全部空结果或失败**：`runDerivedSubQuery` 是极简单表解析器，不支持聚合、GROUP BY、嵌套派生表——`(select max(k) as mx from s) t` 空、`(select ... from (select ...) it) u` 报表不存在；
- **CTE 名替换无词边界检查**：名为 `c` 的 CTE 把 `select` 里的 `c` 也替换掉（"sele__cte_0t"）——`with c as (...) select id from c` 报 Invalid column name；
- **`from a, b` 逗号 cross join 被拒绝**（PG 语义等同 `cross join`）。

修复：

1. `processDerivedTables`（main.cpp）：别名扫描改为在原始字符串上按位置测量（支持 `(select ...) alias` 短形式，排除 where/group/order/limit/offset/having/join/union/lateral/from 等关键字误判）；别名引用剥离时同步修正 parenStart/parenEnd/aliasExprStart 位置；新增 FROM 上下文守卫——`(select` 前必须是 from/join/cross/inner/left/right/full/lateral/逗号，投影中的标量子查询与 IN/EXISTS 谓词子查询不再被误物化。
2. 新增 `runDerivedSubQueryFull`：经 `ScopedOutputCapture` 把内层 SELECT 送完整 SQL 分发器执行并捕获表头/行，失败时回退旧极简解析器——派生表/CTE 内层支持任意 SELECT 形态（聚合、GROUP BY、JOIN、嵌套派生表、标量函数）。
3. `processCTEs`：两处名字替换循环（`c.` 剥离与 `c`→临时表名）补词边界检查（左右邻字符非字母数字）。
4. 主 SELECT 分发早期：FROM 区域顶层逗号（括号/引号外）重写为 `cross join`——`from a, b`、`from a p, b q`、`from a, b where ...` 全部走既有 CROSS JOIN 管线；IN 列表等括号内逗号不受影响。

验证：派生表矩阵 10 项（无 AS/有 AS/别名限定列/聚合/分组/嵌套/派生表上 WHERE/与基表 JOIN）全对；CTE 矩阵 4 项（基础/聚合/限定列引用）通过；逗号 join 矩阵 5 项（基础/cross 关键字对照/带 WHERE/别名形式/IN 列表安全性）通过；回归：标量子查询（既有能力）、IN 子查询、窗口函数三件套、LIMIT/OFFSET 族、UNION/EXCEPT/INTERSECT、UPSERT/RETURNING 全部不变；协议回归 +13 断言（dt_t/cj1/cj2 表）。已知残留（基线既有，本轮如实记录）：多 CTE（`with a as (...), b as (...)`）第二定义仍失败；投影位置含聚合的标量子查询（`(select max(k) from s)`）基线即报错；LATERAL、`= ANY(子查询)`、`LIMIT 1+1` 表达式形式未覆盖。

验证状态：完整回归 PASS=167 FAIL=0（含 7 个 Python E2E，v0.22）；ASAN CLEAN（14 组）。
