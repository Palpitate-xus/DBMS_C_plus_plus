# 历史更新日志

[查看最近更新](../../CHANGELOG.md)

## 2026-12-28 · 查找少量记录时减少数据复制

从 12,000 行中按编号筛出 4 行，耗时从 11.2 毫秒降至 5.5 毫秒。现在还能在查询计划里看到读取的页数，以及有多少行在复制前就被排除了。

[查询示例](../MANUAL.md#page-filter-20261228) · [测试结果](../test-report.md#page-filter-20261228) · [耗时对比](../performance-report-2026-10-30.md#page-filter-20261228)

## 2026-12-28 · 加快按多个条件筛选后再排序的查询

在 12,000 行中同时按名称和编号筛选，再按两列排序，耗时从 178.8 毫秒降到 12.8 毫秒。如果能确认每组条件都无法成立，数据库可以直接返回空结果。

[查询示例](../MANUAL.md#boolean-filter-20261228) · [测试结果](../test-report.md#boolean-filter-20261228) · [耗时对比](../performance-report-2026-10-30.md#boolean-filter-20261228)

## 2026-12-28 · 加快带排序的 OR 查询和文本查找

修复了按第二列排序时可能把 -1 排在 -2 前面的问题。在 12,000 行中查找最前面两个编号和最后一个编号，按编号排序，扫描次数从 3 次降到 1 次，用时从 272.1 毫秒降到 10.4 毫秒。查找一个不存在的文本值，用时从 148.3 毫秒降到 10.0 毫秒。

[查询示例](../MANUAL.md#or-text-20261228) · [测试结果](../test-report.md#or-text-20261228) · [耗时对比](../performance-report-2026-10-30.md#or-text-20261228)

## 2026-12-28 · 加快没有索引的整数查询

从 12,000 行中查找 4 个编号，用 <code>IN</code> 查询的耗时从 1620.3 毫秒降到 10.4 毫秒。遇到整数大于 1 又小于 2 这样的条件，数据库可以直接返回空结果。

[查询示例](../MANUAL.md#heap-ranges-20261228) · [测试结果](../test-report.md#heap-ranges-20261228) · [耗时对比](../performance-report-2026-10-30.md#heap-ranges-20261228)

## 2026-12-28 · 查询内置类型之间的转换规则

现在可以通过 <code>pg_cast</code> 查看 235 条内置规则，例如整数转成大整数是否需要显式转换。旧数据库首次打开时会自动补上这张系统表。用 <code>EXPLAIN ANALYZE</code> 可以查看查询读取了多少条规则，最后返回了多少行。

[查询示例](../MANUAL.md#cast-catalog-20261228) · [查看执行计划](../MANUAL.md#cast-plan-20261228) · [测试结果](../test-report.md#cast-plan-20261228) · [耗时对比](../performance-report-2026-10-30.md#cast-plan-20261228)

## 2026-12-28 · 加快把整数转成文本的查询

把 2,400 行库存数量转成文本并按编号返回，查询时间从 249.7 毫秒降到 90.9 毫秒。每次执行先确定转换目标，仍逐行检查数据是否符合约束。

[查看示例](../MANUAL.md#cast-input-20261228) · [测试结果](../test-report.md#cast-input-20261228) · [耗时对比](../performance-report-2026-10-30.md#cast-input-20261228)

## 2026-12-27 · 修复自定义排序规则下的文本顺序

列指定了英文排序规则时，按列排序曾把大写字母都放在小写字母前面。现在会按列的规则排序。显式指定同一规则的 1,800 行查询，耗时减少 93.3%。

[查看示例](../MANUAL.md#text-order-20261227) · [测试结果](../test-report.md#text-order-20261227) · [耗时对比](../performance-report-2026-10-30.md#text-order-20261227)

## 2026-12-27 · 按多列排序时减少重复存储

按数量和编号排序时，数据库能直接用结果里的值排序。本机查询 9,000 行并返回这两列，耗时减少 28.9%。跳过 20 行、只取 50 行时，耗时减少 21.3%。

[试一下](../MANUAL.md#sort-slots-20261227) · [测试结果](../test-report.md#sort-slots-20261227) · [耗时对比](../performance-report-2026-10-30.md#sort-slots-20261227)

## 2026-12-27 · 只查一列并按它排序时更快

查询只返回编号并按编号排序时，数据库只需保存一份编号。本机取 9,000 行，升序耗时减少 15.5%，降序减少 20.9%。按两列排序的对照查询慢了 3.7%。

[查看示例](../MANUAL.md#datum-sort-20261227) · [测试结果](../test-report.md#datum-sort-20261227) · [耗时对比](../performance-report-2026-10-30.md#datum-sort-20261227)

## 2026-12-27 · 只查编号时，排序可以省去正文

从含长文本的表里取 1,900 个编号，新版在 4 MiB 内存里就能完成排序，省去了临时文件。另一次测试中，按主键升序取 9,000 行的耗时减少了 12.2%。

[查看示例](../MANUAL.md#forward-rows-20261227) · [测试结果](../test-report.md#forward-rows-20261227) · [耗时对比](../performance-report-2026-10-30.md#forward-rows-20261227)

## 2026-12-27 · 减少大批量查询的重复排序

数据已经有序时，数据库会省去重复排序。在一万行表里按主键升序取 9,000 行，本机耗时从 275 降到 258 毫秒。把排序可用内存调低到 64 KiB 后，同一查询比上版少用 30% 的时间。

[用法](../MANUAL.md#ordered-batches-20261227) · [测试结果](../test-report.md#ordered-batches-20261227) · [耗时对比](../performance-report-2026-10-30.md#ordered-batches-20261227)

## 2026-12-27 · 按主键范围查询时少读数据

在一万行表中按整数主键取连续十行，不写 LIMIT 也能使用索引。本机复测耗时从 37.58 降到 7.35 毫秒。一次返回 9,000 行时慢了 6.6%。

[用法](../MANUAL.md#plain-key-ranges-20261227) · [测试结果](../test-report.md#plain-key-ranges-20261227) · [耗时对比](../performance-report-2026-10-30.md#plain-key-ranges-20261227)

## 2026-12-27 · 减少查询和分配角色时的重复工作

表和列的定义没有变化时，数据库可以直接复用读过的定义。实测在一万行表里按主键查一行，耗时从 4.30 降到 3.28 毫秒。给一人分配角色从 11.49 降到 6.11 毫秒。

[耗时对比](../performance-report-2026-10-30.md#catalog-reuse-20261227) · [正确性测试](../test-report.md#catalog-reuse-20261227)

## 2026-12-27 · 一次给多人分配或撤销角色

现在可以用一条命令给多位同事分配多个角色。如果名单里有不存在的用户，整条命令都不会生效。还修复了回滚后仍保留新角色的问题。

[用法](../MANUAL.md#role-batches-20261227) · [测试结果](../test-report.md#role-batches-20261227) · [耗时对比](../performance-report-2026-10-30.md#role-batches-20261227)

## 2026-12-27 · 修复间接继承导致的越权访问

如果团队禁止自动继承上级角色的权限，成员就不能再通过这个团队查看或修改受限数据，也不能把上级的权限转授给别人。多人共用一张表时，数据库会减少重复的权限检查。

[用法](../MANUAL.md#role-access-20261227) · [测试结果](../test-report.md#role-access-20261227) · [耗时对比](../performance-report-2026-10-30.md#role-access-20261227)

## 2026-12-26 · 一条命令分配整表和指定列的权限

现在可以让同事往表里写入数据，同时只允许他们查看指定的列。一次给多张表授权时，如果其中一张表缺少指定的列，其他表的权限也会保持原样。

[用法](../MANUAL.md#mixed-grants-20261226) · [测试结果](../test-report.md#mixed-grants-20261226) · [耗时对比](../performance-report-2026-10-30.md#mixed-grants-20261226)

## 2026-12-26 · 提交和回滚时少读空白数据

数据库用文件记录哪些事务已经提交。文件末尾还没用到时，数据库现在可以跳过这部分。一次小表更新实测只需读取 4 KiB 的事务状态，上版要读 256 KiB。

[工作原理](../MANUAL.md#xact-tail-20261226) · [测试结果](../test-report.md#xact-tail-20261226) · [性能对照](../performance-report-2026-10-30.md#xact-tail-20261226)

## 2026-12-26 · 更新或导入时能查到哪个键重复了

修改订单号或批量导入时，应用现在能从报错中读出冲突的表和约束。即使提交时才发现重复，数据库也会按写入时的角色检查是否可以显示键值。

[使用示例](../MANUAL.md#write-errors-20261226) · [测试结果](../test-report.md#write-errors-20261226) · [性能对照](../performance-report-2026-10-30.md#write-errors-20261226)

## 2026-12-26 · 插入失败时能看出哪个编号重复了

如果商品编号和条码都要求唯一，应用现在可以从插入错误中读出哪条规则发生了冲突。没有权限查看相关列的用户看不到具体的重复值。

[使用示例](../MANUAL.md#insert-errors-20261226) · [测试结果](../test-report.md#insert-errors-20261226) · [性能对照](../performance-report-2026-10-30.md#insert-errors-20261226)

## 2026-12-26 · 插入时更快发现重复编号

商品编号、条码等多列都要求唯一时，数据库可以一起检查。若前几个编号已被占用，数据库可以提前报错，减少为其他列加锁的次数。

[使用示例](../MANUAL.md#unique-insert-20261226) · [并发和恢复测试](../test-report.md#early-unique-20261226) · [性能对照](../performance-report-2026-10-30.md#early-unique-20261226)

## 2026-12-26 · 查看查询排序时是否用了磁盘

运行 `EXPLAIN ANALYZE` 后，可以在更多排序步骤中看出数据是在内存中排好，还是写入了临时文件。查询约束列表时，数据库也减少了重复复制记录的次数。

[查询示例](../MANUAL.md#catalog-sort-20261226) · [测试结果](../test-report.md#catalog-sort-20261226) · [性能对照](../performance-report-2026-10-30.md#catalog-sort-20261226)

## 2026-12-26 · 可以查询表上的唯一约束

查询 `pg_constraint` 可以看到普通表上的唯一约束、列顺序和检查时间。用 `pg_get_constraintdef` 可以读出定义，例如 `UNIQUE (region, store)`。

[查询示例](../MANUAL.md#unique-catalog-20261226) · [测试结果](../test-report.md#unique-catalog-20261226) · [读写耗时](../performance-report-2026-10-30.md#unique-catalog-20261226)

## 2026-12-26 · 可以按名称管理更多唯一约束

给商品编号加上 `CONSTRAINT sku_code UNIQUE` 后，数据库会记住 `sku_code`，重启后也能按这个名字修改或删除约束。如果在同一笔事务里反复切换约束的检查时间，数据库会复用已经读取的表结构。

[使用示例](../MANUAL.md#constraint-names-20261226) · [测试结果](../test-report.md#constraint-names-20261226) · [读写耗时](../performance-report-2026-10-30.md#constraint-names-20261226)

## 2026-12-26 · 一张表可以有超过 30 个外键

导入有很多关联关系的表时，第 31 个外键和第 31 个唯一约束都可以正常创建。复合主键、唯一键和外键最多可以包含 32 列。不同模式有同名外键时，指定模式就能单独改变它的检查时间。

[使用示例](../MANUAL.md#fk-count-20261226) · [升级与恢复测试](../test-report.md#fk-count-20261226) · [读写耗时](../performance-report-2026-10-30.md#fk-count-20261226)

## 2026-12-26 · 查看外键如何比较两张表的列

现在可以查询外键每一对列使用的比较运算符。如果父表用 `regclass` 或 `regtype` 保存表或类型的编号，子表也能用整数引用它。另修复了恢复备份时管理员偶尔无法查看任务状态的问题。

[使用示例](../MANUAL.md#fk-operators-20261226) · [测试结果](../test-report.md#fk-operators-20261226) · [查询耗时](../performance-report-2026-10-30.md#fk-operators-20261226)

## 2026-12-26 · 整数外键可以引用对象编号

导入 PostgreSQL 表时，如果父表用 `oid` 保存对象编号，子表可以用三种整数类型引用它。手册说明了负数的含义，以及父表编号改变时子表会怎样更新。

[使用示例](../MANUAL.md#fk-oid-20261226) · [测试结果](../test-report.md#fk-oid-20261226) · [检查耗时](../performance-report-2026-10-30.md#fk-oid-20261226)

## 2026-12-26 · 建表时检查外键类型，写入时更快查找关联记录

商品编号是整数时，订单明细可以用另一种整数类型引用它。把小数列用作这个外键，数据库会在建表时提示类型不匹配。写入或修改订单明细时，数据库也能更快检查商品编号是否存在。

[使用示例](../MANUAL.md#fk-parent-20261226) · [测试结果](../test-report.md#fk-parent-20261226) · [检查耗时](../performance-report-2026-10-30.md#fk-parent-20261226)

## 2026-12-26 · 更快检查要删除的记录是否还在使用

删除团队或修改团队编号时，数据库会检查是否还有任务属于这个团队。现在可以利用任务表上已有的复合索引。找到一条有效引用，就能拒绝这次操作。

[使用示例](../MANUAL.md#fk-probes-20261226) · [测试结果](../test-report.md#fk-probes-20261226) · [检查耗时](../performance-report-2026-10-30.md#fk-probes-20261226)

## 2026-12-26 · 查询时减少重复读取表结构

一条查询在准备和执行时，可能多次用到同一张表的列信息。现在数据库可以省去一部分重复检查。也可以查出普通表的主键和外键会不会被子表继承。

[查询示例](../MANUAL.md#catalog-lookup-20261226) · [测试结果](../test-report.md#catalog-lookup-20261226) · [查询耗时](../performance-report-2026-10-30.md#catalog-lookup-20261226)

## 2026-12-26 · 复合外键可以要求一组编号同时填写或同时留空

任务可以暂时不分配。如果要分配，可以用 `MATCH FULL` 要求团队编号和成员编号一起填写。添加或修改关联时，数据库也会利用已有的复合主键索引查找目标行。

[使用示例](../MANUAL.md#fk-match-20261226) · [测试结果](../test-report.md#fk-match-20261226) · [操作耗时](../performance-report-2026-10-30.md#fk-match-20261226)

## 2026-12-26 · 删除成员时，可以只清空任务负责人，保留所属团队

如果团队编号和负责人编号一起组成外键，现在可以用 `ON DELETE SET NULL (assignee)` 只清空负责人。也可以给指定列填入默认值。

[完整例子](../MANUAL.md#fk-delete-columns-20261226) · [测试结果](../test-report.md#fk-delete-columns-20261226) · [操作耗时](../performance-report-2026-10-30.md#fk-delete-columns-20261226)

## 2026-12-26 · 删除商品分类后，商品可以自动归入默认分类

外键现在支持 `SET DEFAULT`。删除分类或修改分类编号时，关联商品可以自动改用默认编号。如果默认分类不存在，数据库会撤销这次操作。

[使用示例](../MANUAL.md#fk-default-20261226) · [测试结果](../test-report.md#fk-default-20261226) · [操作耗时](../performance-report-2026-10-30.md#fk-default-20261226)

## 2026-12-26 · 修复两个连接同时写入时可能丢失外键关联的问题

过去，一个连接正在添加订单时，另一个连接可能把对应的客户删掉。现在删除会等订单提交或回滚，再按外键规则处理。给订单的客户编号建索引，还能加快部分检查。

[两个连接的示例](../MANUAL.md#incoming-keys-20261226) · [并发和重启测试](../test-report.md#incoming-keys-20261226) · [操作耗时](../performance-report-2026-10-30.md#incoming-keys-20261226)

## 2026-12-26 · 修复相似表名导致的索引日志遗漏，减少单行写入耗时

如果普通表名是 `a_b`，另有一张不记日志的表 `a`，过去可能漏记 `a_b` 的索引变化。现在按索引所属的表判断。只修改一张表时，提交也不再为此检查整个库。

[使用示例](../MANUAL.md#index-writeback-20261226) · [恢复测试](../test-report.md#index-writeback-20261226) · [写入耗时](../performance-report-2026-10-30.md#index-writeback-20261226)

## 2026-12-26 · 取消导入后可以继续查询，改名和删除会避开备份目录

修复了取消导入后连接可能一直等待的问题。数据库也能识别失效的备份标记，避免误删备份。按主键查一行的中位耗时在本轮测试中缩短了约 4%～10%。

[使用说明](../MANUAL.md#database-locks-20261226) · [测试结果](../test-report.md#database-locks-20261226) · [读写耗时](../performance-report-2026-10-30.md#database-locks-20261226)

## 2026-12-26 · 按一组编号查询、更新和删除记录更快了

按整数主键查几条记录时，数据库可以用索引直接找到这些编号。用 `BETWEEN` 指定范围，按编号倒序取前几行，也可以提前停止读取。这次改动曾让部分短查询变慢，后续修复的结果见[最新复测](../performance-report-2026-10-30.md#database-locks-20261226)。

[运行示例](../MANUAL.md#integer-ranges-20261226) · [测试结果](../test-report.md#integer-ranges-20261226) · [耗时对照](../performance-report-2026-10-30.md#integer-ranges-20261226)

## 2026-12-26 · 带类型转换的主键查询也能用索引了

按整数主键查一条记录时，写成 `id = $1::integer` 也能直接查索引。应用稍后取数据时，普通单表查询仍能读到绑定参数时的值。回滚到保存点也会关闭此后绑定的查询。

[运行示例](../MANUAL.md#bound-query-20261226) · [测试结果](../test-report.md#bound-query-20261226) · [耗时对照](../performance-report-2026-10-30.md#bound-query-20261226)

## 2026-12-26 · 临时视图可以和普通视图同名了

不同连接可以各自创建同名的临时视图，不会覆盖原来的视图。还修复了分页查询在最后一页刚好取满时提前结束的问题。存储函数现在也可以用 `CASE` 选择要执行的语句。

[运行示例](../MANUAL.md#query-fixes-20261226) · [测试结果](../test-report.md#query-fixes-20261226) · [耗时对照](../performance-report-2026-10-30.md#query-fixes-20261226)

## 2026-12-26 · 存储函数可以跳出多层循环了

现在可以给循环起名，直接跳到下一组任务，或一次结束多层循环。循环变量与参数同名时，也能读到原参数。匿名块中有查询结果却没指定接收变量时，会报错并撤销写入。

[运行示例](../MANUAL.md#routine-loop-20261226) · [测试结果](../test-report.md#routine-loop-20261226) · [耗时对照](../performance-report-2026-10-30.md#routine-loop-20261226)

## 2026-12-26 · 可以锁定任务编号，避免两个连接同时处理同一任务

现在可以在函数里尝试锁定一个任务编号。如果另一个连接正在处理它，可以跳过，也可以设置最长等待时间。还修复了清空表时突然停机，导致数据库无法重启的问题。

[运行示例](../MANUAL.md#advisory-functions-20261226) · [测试结果](../test-report.md#advisory-functions-20261226) · [耗时对照](../performance-report-2026-10-30.md#advisory-functions-20261226)

## 2026-12-25 · 清空表时可以自动记录操作了

现在可以在清空表之前统计行数，或在清空后写一条操作记录。如果触发函数报错，清空和记录都会撤销。

[运行示例](../MANUAL.md#truncate-trigger-20261225) · [测试结果](../test-report.md#truncate-trigger-20261225) · [耗时对照](../performance-report-2026-10-30.md#truncate-trigger-20261225)

## 2026-12-25 · 有很多列设置了默认值时，改表更快了

修改一列的默认值时，数据库减少了重复检查其他列的次数。还修复了内存不足时可能把没读完的表结构当成完整结果的问题。

[运行示例](../MANUAL.md#catalog-defaults-20261225) · [测试结果](../test-report.md#catalog-defaults-20261225) · [耗时对照](../performance-report-2026-10-30.md#catalog-defaults-20261225)

## 2026-12-25 · 修复了回滚后自增列取号错误的问题

如果一次预留 5 个号码，取到 1 后修改自增列设置再回滚，下次会取到 6。以前会错误地取到 2。还修复了改变序列类型并把递增改成递减时可能报错的问题。

[运行示例](../MANUAL.md#sequence-change-20261225) · [测试结果](../test-report.md#sequence-change-20261225) · [耗时对照](../performance-report-2026-10-30.md#sequence-change-20261225)

## 2026-12-25 · 可以用序列编号取号了

从系统表查到订单号序列的编号后，可以直接用它取号。序列改名后编号仍然有效。按名称取号时，数据库也减少了查找同名函数的次数。

[操作示例](../MANUAL.md#sequence-oid-20261225) · [测试结果](../test-report.md#sequence-cost-20261225) · [查询耗时](../performance-report-2026-10-30.md#sequence-cost-20261225)

## 2026-12-25 · 多个连接取号时，各自使用预留的号码

订单号每次预留 4 个时，第一个连接取到 1，第二个连接从 5 开始，第一个连接还能接着用 2。现在可以查到预留范围。还修复了部分查询只要一行却取走多个号码的问题。

[取号示例](../MANUAL.md#sequence-cache-20261225) · [测试结果](../test-report.md#sequence-cache-20261225) · [查询耗时](../performance-report-2026-10-30.md#sequence-cache-20261225)

## 2026-12-25 · 可以查序列从几号开始、每次加多少了

要检查订单号的起始值、步长和取值范围，可以直接查询 `information_schema.sequences`。查询不会占用号码。知道序列编号时，查它的设置也不用再逐个打开其他序列的文件。

[查询示例](../MANUAL.md#sequence-view-20261225) · [测试结果](../test-report.md#sequence-view-20261225) · [耗时对照](../performance-report-2026-10-30.md#sequence-view-20261225)

## 2026-12-25 · 可以查询自定义复合类型的字段了

用 `CREATE TYPE` 定义书名和价格后，可以查到书名最多有多少个字符、价格能保留几位小数。给字段改名后，查询会显示新名字。回滚后仍显示原名。

[查询示例](../MANUAL.md#info-attributes-20261225) · [测试结果](../test-report.md#info-attributes-20261225) · [查询耗时](../performance-report-2026-10-30.md#info-attributes-20261225)

## 2026-12-25 · 一次查多张表的编号更快了

可以用 `IN` 一次查多个表名。列表里重复写同一个名字，结果只列一次。不同模式下的同名表仍会各列一行。还修复了混用 `varchar` 和 `name` 时可能漏掉长名称的问题。

[查询示例](../MANUAL.md#class-text-20261225) · [性能对照](../performance-report-2026-10-30.md#class-text-20261225) · [测试结果](../test-report.md#class-text-20261225)

## 2026-12-25 · 重复查询时可以共用表结构信息

以前，查一行数据也可能复制整个库的表和列定义。现在只要定义没变，就能重复使用。改列名后提交，其他连接能查到新列名。回滚后，原列名仍然可用。

[性能对照](../performance-report-2026-10-30.md#catalog-sharing-20261225) · [测试结果](../test-report.md#catalog-sharing-20261225)

## 2026-12-25 · 可以查到索引用了哪些列、怎么排序

现在能查到复合索引里每一列的排序方向、空值排在前面还是后面，以及哪些列只用来保存附带数据。重启后仍能读到新建索引的这些设置。

[查询示例](../MANUAL.md#index-vectors-20261225) · [升级说明](../PACKAGING.md#index-vectors-20261225) · [测试结果](../test-report.md#index-vectors-20261225)

## 2026-12-25 · 可以查到长文本存在哪张表里了

一行数据太大时，数据库可以把长文本分块存放。现在通过系统目录就能查到存放这些数据的表和索引。普通表改名后，仍能通过原来的编号找到它们。

[查询示例](../MANUAL.md#toast-catalog-20261225) · [测试结果](../test-report.md#toast-catalog-20261225) · [性能对照](../performance-report-2026-10-30.md#toast-catalog-20261225)

## 2026-12-25 · 建表时会检查外键引用的每一列

以前，一个外键列引用了父表的两列时，数据库可能只检查第一列就允许建表。现在会拒绝这样的定义，并区分表不存在、列不存在和类型不匹配等错误。

[外键示例](../MANUAL.md#foreign-key-columns-20261225) · [测试结果](../test-report.md#table-types-20261225)

## 2026-12-25 · 可以按表名查到一整行的数据类型了

创建普通表时，数据库会同时登记这张表的行类型和对应的数组类型。改表名时它们会一起改名。建表还没提交就意外停机，重启后也能重新使用这个表名。

[使用示例](../MANUAL.md#table-types-20261225) · [升级说明](../PACKAGING.md#table-types-20261225) · [性能对照](../performance-report-2026-10-30.md#table-types-20261225)

## 2026-12-25 · 修复恢复数据库后两张表可能共用一个编号的问题

如果备份里的计数文件过旧，恢复后新建的表可能拿到已有表的编号。现在数据库会先检查已经使用的编号，再给新表分配编号。旧表的编号保持不变。

[查看表的编号](../MANUAL.md#normal-oid-20261225) · [恢复测试](../test-report.md#normal-oid-20261225)

## 2026-12-25 · 取号和写入更快了，工具也能查到序列的列名

以前每次提交都要逐字节检查事务状态文件里的空白区域。现在按块检查，减少了取号和单行写入的耗时。查询系统目录也能看到序列的三列了。

[查询示例](../MANUAL.md#sequence-read-20261225) · [测试结果](../test-report.md#sequence-columns-20261225) · [性能对照](../performance-report-2026-10-30.md#sequence-columns-20261225)

## 2026-12-25 · 可以查看序列预留到了哪个号码

以前查询序列会报找不到表。现在可以读取预留到的号码，查询本身不会消耗号码。也修复了更改步长后提前报号码用尽的问题。

**升级提醒**　旧版按名称保存的序列授权需要由管理员核对后重新授予。这样删除序列再创建同名序列时，旧权限就不会跟过去。

[使用示例](../MANUAL.md#sequence-read-20261225) · [测试结果](../test-report.md#sequence-read-20261225) · [查询耗时](../performance-report-2026-10-30.md#sequence-read-20261225)

## 2026-12-25 · 部分联表查询只需读取一次右表

在这次测试中，左表有 64 行，右边的子查询只读取一列文字。以前要读 64 次右表，现在读一次就够了。

也修复了两处查询错误。复制订单日期时会保留原日期。没有订单时，依赖订单编号的子查询不会再白白用掉一个序列号。

[查询示例](../MANUAL.md#lateral-columns-20261225) · [测试结果](../test-report.md#lateral-20261225) · [查询耗时](../performance-report-2026-10-30.md#lateral-20261225)

## 2026-12-25 · 可以一次查出连续几个货架的库存了

`stock[2:3]` 会取出第二、第三个货架的库存。也可以把起点和终点存在表里，每行按自己的范围查询。

修复了排序列写错后仍会写入数据的问题。内外两张表使用同一个别名时，子查询现在会读[内层的表](../MANUAL.md#lateral-columns-20261225)。

[查询示例](../MANUAL.md#array-slices-20261225) · [测试结果](../test-report.md#array-slices-20261225) · [查询耗时](../performance-report-2026-10-30.md#array-slices-20261225)

## 2026-12-25 · 现在可以只改数组里的一项了

第二个货架的库存变成了 9 件，可以直接写 `SET stock[2] = 9`。盘点多个货架时，也能一次改连续几项。

**升级提醒**　修复了部分新表写不进大数组的问题。旧表如果遇到 `58030`，请先看[旧表处理说明](../test-report.md#array-update-20261225)。

[库存示例](../MANUAL.md#array-update-20261225) · [更新耗时](../performance-report-2026-10-30.md#array-update-20261225)

## 2026-12-25 · 保存订单时可以逐项检查件数了

现在能把一笔订单里各商品的件数存进同一列。设置件数必须大于零后，写入 `{4,0}` 会报错，原来的数据保持不变。用二进制文件导入时也会检查每一项。

**升级提醒**　如果旧版触发器调用了 `inventory.change_qty()` 这类带模式名的函数，请核对它是否生效。旧版可能没有保存这次调用，受影响的触发器需要重建。

[订单示例](../MANUAL.md#stored-domain-elements-20261225) · [测试结果](../test-report.md#stored-domain-elements-20261225) · [读写耗时](../performance-report-2026-10-30.md#stored-domain-elements-20261225)

## 2026-12-25 · 查询时可以逐个检查数组里的件数了

给件数加上大于零的限制后，查询会检查数组里的每一项。比如 `{1,2}` 可以通过，`{1,0}` 会报错。还修复了数据库退出时可能崩溃的问题。

[使用示例](../MANUAL.md#domain-arrays-20261225) · [测试结果](../test-report.md#domain-arrays-20261225) · [查询耗时](../performance-report-2026-10-30.md#domain-arrays-20261225)

## 2026-12-25 · 客户端能正确读取自定义类型的数字了

用整数或定点数定义新类型后，客户端曾把查询结果当成文本。现在即使查询没有返回数据行，客户端也能读到正确的数字类型和小数位数。

[件数示例](../MANUAL.md#domain-output-20261225) · [测试结果](../test-report.md#domain-output-20261225) · [查询耗时](../performance-report-2026-10-30.md#domain-output-20261225)

## 2026-12-25 · 同时处理多段短文本的查询更快了

把重复、反转、替换和拆分写在一条查询里，两轮耗时都从约 17.5 毫秒降到约 9 毫秒。还修复了部分函数忽略错误参数的问题。测试使用本机单连接，未开启编译优化。

[使用示例](../MANUAL.md#scalar-lookup-20261225) · [测试结果](../test-report.md#scalar-lookup-20261225) · [查询耗时](../performance-report-2026-10-30.md#scalar-lookup-20261225)

## 2026-12-25 · 在长文本里替换字符、提取末尾字段更快了

从约 288 KiB 的文本中取出倒数第二段，两轮复测的耗时都减少了约 30%。在短文本上同时调用四个函数则慢了约 3% 至 4%。测试使用本机单连接，未开启编译优化。

[从路径里提取订单号](../MANUAL.md#string-transforms-20261225) · [测试结果](../test-report.md#string-transforms-20261225) · [查询耗时](../performance-report-2026-10-30.md#string-transforms-20261225)

## 2026-12-25 · 把多个字符串函数写在一起，查询更快了

数据库现在可以直接使用内层函数已经确定的结果类型。用 `length(lower(upper('dbms')))` 连续调用三个函数，两轮测试的耗时分别降低了 86.3% 和 86.0%。测试使用本机单连接，未开启编译优化。

[截取订单号示例](../MANUAL.md#nested-functions-20261225) · [测试结果](../test-report.md#nested-functions-20261225) · [查询耗时](../performance-report-2026-10-30.md#nested-functions-20261225)

## 2026-12-25 · 同一笔事务里，now() 现在保持不变

分几次写入同一批订单时，用 `now()` 就能给它们记下相同的入库时间。要记录每条命令到达的时间，可以用 `statement_timestamp()`。要看执行到这一行时的时间，用 `clock_timestamp()`。

[运行示例](../MANUAL.md#transaction-clock-20261225) · [测试结果](../test-report.md#transaction-clock-20261225) · [查询耗时](../performance-report-2026-10-30.md#transaction-clock-20261225)

## 2026-12-25 · 查询计划现在能看出索引预计读取多少行

查一个区域内的配送单时，数据库预计按票号取回 381 行，实际也取回了 381 行。其中有 190 行属于指定区域，最后返回一行计数。现在用 `EXPLAIN` 就能看出预计读取的行数和计数结果的行数。

[运行示例](../MANUAL.md#scan-estimates-20261225) · [测试结果](../test-report.md#scan-estimates-20261225) · [查询耗时](../performance-report-2026-10-30.md#scan-estimates-20261225)

## 2026-12-25 · 按编号和票号查询时，数据库会选用更合适的索引

同时按配送单编号和票号查找时，数据库会比较两个索引。一次测试中，先查票号只需取回 1 行，原来要取回 1,301 行。两轮查询的耗时分别降低了 41% 和 35%。测试使用 16,384 行数据，未开启编译优化。

[查看示例](../MANUAL.md#index-choice-20261225) · [测试结果](../test-report.md#index-choice-20261225) · [性能报告](../performance-report-2026-10-30.md#index-choice-20261225)

## 2026-12-25 · 按商品编号统计数量更快了

按整数主键统计少量记录时，数据库可以直接查找需要的行。在 16,384 行的商品表里统计 424 至 450 号商品，两轮都只取回 27 行，耗时分别从 45 毫秒降到 13 毫秒、从 47 毫秒降到 15 毫秒。测试使用未开启编译优化的版本。

[库存示例](../MANUAL.md#range-count-20261225) · [测试结果](../test-report.md#range-count-20261225) · [性能报告](../performance-report-2026-10-30.md#range-count-20261225)

## 2026-12-24 · 统计行数和汇总整数更快了

统计整张表有多少行时，数据库可以逐页计数，省去逐行复制商品名称等内容的开销。测试表有 16,384 行，两轮统计用时都从约 97 毫秒降到约 26 毫秒。还修复了通过扩展协议单独执行 `CHECKPOINT` 时的报错。

[查看示例](../MANUAL.md#heap-batches-20261224) · [测试结果](../test-report.md#heap-batches-20261224) · [计时方法](../performance-report-2026-10-30.md#heap-batches-20261224)

## 2026-12-24 · 按主键查一行更快了

查商品编号时，数据库可以让多个检查步骤共用同一次 SQL 解析结果。在 2,048 行的商品表上，两轮测试的查询耗时都减少了约 20%。测试使用未开启编译优化的版本。

[如何复测](../performance-report-2026-10-30.md#select-syntax-20261224) · [测试结果](../test-report.md#select-syntax-20261224)

## 2026-12-24 · 异常停机后，数据库可以更快地重新接受连接

恢复同一张表的多条记录时，数据库可以复用已读过的表结构。在一次批量导入后强制停机，用相同的数据做了四轮对照，重连耗时中位数从 27.62 秒降到 1.83 秒。

[适用范围](../MANUAL.md#redo-schema-20261224) · [数据核对](../test-report.md#redo-schema-20261224) · [复测方法](../performance-report-2026-10-30.md#redo-schema-20261224)

## 2026-12-24 · 带整数主键的表也能批量导入了

商品编号是整数主键时，`COPY FROM` 可以把多行一起写入数据页。遇到重复编号，整次导入都会撤销，已有的商品保持原样。

[示例和适用条件](../MANUAL.md#copy-keys-20261224) · [回滚和恢复测试](../test-report.md#copy-keys-20261224) · [导入耗时](../performance-report-2026-10-30.md#copy-keys-20261224)

## 2026-12-24 · 导入普通表时，多行可以一起写入

例如，向没有索引的商品表导入 512 行短文本时，日志从约 198 万字节减少到约 2.3 万字节。已有的 `COPY FROM` 命令可以直接使用这项改进。

[适用范围](../MANUAL.md#copy-pages-20261224) · [回滚和恢复测试](../test-report.md#copy-pages-20261224) · [导入耗时](../performance-report-2026-10-30.md#copy-pages-20261224)

## 2026-12-24 · 批量写入重复内容时，可以减少日志占用的空间

管理员可以在导入前执行 `SET wal_compression = pglz`。在最新的 512 行重复文本测试中，开启压缩后日志又减少约 93%。随机文本没有节省空间，导入还可能变慢。这个选项默认关闭。

[使用和回退说明](../MANUAL.md#wal-pglz-20261224) · [恢复测试](../test-report.md#wal-pglz-20261224) · [性能对照](../performance-report-2026-10-30.md#copy-pages-20261224)

## 2026-12-24 · 导入文件时可以只保留需要的行

例如，导入库存表时，在 `COPY FROM` 末尾加上 `WHERE units > 0`，就能跳过库存为零或数量为空的商品。

[使用示例](../MANUAL.md#copy-where-20261224) · [测试结果](../test-report.md#copy-where-20261224) · [导入耗时](../performance-report-2026-10-30.md#copy-where-20261224)

## 2026-12-24 · 把一列文本转成数组的查询更快了

例如，表里有一列商品编号 `{101,102,103}`，现在可以直接写 `SELECT codes::integer[] FROM orders`。在每行包含 64 个位置的测试中，转成整数数组的查询用时减少了 66% 到 71%。

[使用示例](../MANUAL.md#array-cast-20261224) · [测试结果](../test-report.md#array-cast-20261224) · [查询耗时](../performance-report-2026-10-30.md#array-cast-20261224)

## 2026-12-24 · 查询时可以直接传入更多种类的数组

例如，客户端可以把一批商品编号或预约时间作为一个二进制参数发送。数组中的空值和原来的下标都会保留。

[客户端示例](../MANUAL.md#binary-array-params-20261224) · [测试结果](../test-report.md#binary-array-params-20261224) · [查询耗时](../performance-report-2026-10-30.md#binary-array-params-20261224)

## 2026-12-24 · 批量导入商品时，可以自动记录这一批写入了多少行

现在可以给普通表设置触发器，在每次导入结束时写一条记录。即使客户端分多次发送数据，也只记一次。导入失败时，商品和记录会一起撤销。

[使用示例](../MANUAL.md#copy-triggers-20261224) · [测试结果](../test-report.md#copy-triggers-20261224) · [导入耗时](../performance-report-2026-10-30.md#copy-triggers-20261224)

## 2026-12-24 · 可以直接读写 Shift JIS、Big5 和韩文 CSV 文件了

例如，收到用 Shift JIS 保存的日文商品表时，在导入语句中加上 `ENCODING 'SJIS'` 就能读取。也可以把它另存为 UTF-8。

[使用示例](../MANUAL.md#copy-east-asia-20261224) · [测试结果](../test-report.md#copy-east-asia-20261224) · [导入导出耗时](../performance-report-2026-10-30.md#copy-east-asia-20261224)

## 2026-12-24 · 向客户端导出很多短行时，数据库会把多行一起发送

本机测试中，导出 4,096 行商品代码（每行两个字母）时，服务器只需写入 4 次就能发完这些行，原来需要 4,096 次。原来的导出语句和逐行读取方式都可以继续用。

[用法](../MANUAL.md#copy-batch) · [测试结果](../test-report.md#copy-send-20261224) · [导出耗时](../performance-report-2026-10-30.md#copy-send-20261224)

## 2026-12-24 · 可以直接读写 GBK、GB18030 和 Windows-1252 等编码的 CSV 文件了

从旧系统导出的中文商品表如果使用 GBK 编码，导入时加上 `ENCODING 'GBK'` 即可。需要保存生僻字或表情时，可以导出为 GB18030 或 UTF-8。

[使用示例](../MANUAL.md#copy-gb-20261224) · [测试结果](../test-report.md#copy-gb-20261224) · [导入导出耗时](../performance-report-2026-10-30.md#copy-gb-20261224)

## 2026-12-24 · 分页查询减少了临时文件写入，时间列的统计更新更快了

例如，查询销量前十的商品时，即使某条记录太大，排序需要写入磁盘，后续每批也只保留前十名。更新统计信息时，数据库会复用已经转换好的时间值。

[测试结果](../test-report.md#regression-20261224) · [性能对照](../performance-report-2026-10-30.md#sort-stats-20261224)

## 2026-12-24 · 多列共用同一条规则时，批量导入更快了

用 `COPY` 导入带自定义域的表时，同一条检查规则只需解析一次。每个值仍会单独检查。

[性能测试](../performance-report-2026-10-30.md#domain-syntax-20261224) · [约束和回滚测试](../test-report.md#domain-syntax-20261224)

## 2026-12-15 · 二进制导入也会检查自定义域的规则了

例如，库存数量必须大于零。把这条规则定义成域后，用二进制 `COPY` 导入负数时，系统会撤销整批写入。

[使用示例](../MANUAL.md#copy-binary-domain) · [约束与恢复测试](../test-report.md#copy-domain-20261215) · [写入耗时](../performance-report-2026-10-30.md#copy-domain-20261215)

## 2026-12-13 · 可以和 PostgreSQL 交换 IP 和 MAC 地址了

二进制 `COPY` 支持 IPv4、IPv6、网段和 MAC 地址。导入地址数组时会保留下标和空值。

[使用示例](../MANUAL.md#copy-binary-network) · [文件互换测试](../test-report.md#copy-network-20261213) · [导入导出耗时](../performance-report-2026-10-30.md#copy-network-20261213)

## 2026-12-13 · 可以和 PostgreSQL 交换坐标和路径了

二进制 `COPY` 支持点、线段、多边形等七种几何数据及其数组。导入路径时会保留点的顺序和路径是否闭合。

[使用示例](../MANUAL.md#copy-binary-geometry) · [文件互换测试](../test-report.md#copy-geometry-20261213) · [导入导出耗时](../performance-report-2026-10-30.md#copy-geometry-20261213)

## 2026-12-13 · 整表导出会按当前时区显示时间了

导出文本或 CSV 时，带时区的时间会按当前连接的时区显示，坐标也会保留括号。本机测试中，导出约 1 MB 的纯文本查询结果，耗时减少了 25.5% 到 31.0%。

[使用示例](../MANUAL.md#copy-output) · [导出与读回测试](../test-report.md#copy-output-20261213) · [导出耗时](../performance-report-2026-10-30.md#copy-output-20261213)

## 2026-12-13 · 查询结果可以直接保存到服务器了

管理员可以先筛选、计算或排序，再把结果保存为文本、CSV 或二进制文件。导出前请确认路径，已有文件会被覆盖。

[导出示例](../MANUAL.md#copy-query-file) · [测试结果](../test-report.md#copy-query-file-20261213) · [导出耗时](../performance-report-2026-10-30.md#copy-query-file-20261213)

## 2026-12-13 · 查询表里的多维数组更快了

读取 64 行 16×16 整数数组并返回二进制结果，客户端等待时间从 113 毫秒降到 58 毫秒。测试也核对了空值、负下标和重启后的数据。

[查询耗时](../performance-report-2026-10-30.md#stored-array-query-20261213) · [正确性和恢复测试](../test-report.md#stored-array-query-20261213)

## 2026-12-13 · 和 PostgreSQL 交换数据时可以保留数组下标了

二进制 `COPY` 现在支持 18 种数组，包括整数、文本和时间。导入多维数组时会保留下标、空元素和带换行的文本。

[支持的类型和示例](../MANUAL.md#copy-binary-arrays) · [互相导入测试](../test-report.md#copy-binary-arrays-20261213) · [查询和导入耗时](../performance-report-2026-10-30.md#copy-binary-array-cost-20261213)

## 2026-12-12 · 可以用二进制文件和 PostgreSQL 交换数据了

`COPY` 可以直接传输整数、时间和原始字节等数据。导入前请检查两边的列类型和顺序。文件里没有列名。

[支持的类型和示例](../MANUAL.md#copy-binary) · [互相导入测试](../test-report.md#copy-binary-20261212) · [传输量和耗时](../performance-report-2026-10-30.md#copy-binary-cost-20261212)

## 2026-12-12 · 导入文本和 CSV 文件时可以核对列名了

用 `HEADER MATCH` 导入数据，列名或顺序不对时，数据库会报错并撤销这次导入。通过客户端传输或读取服务器文件都能使用。

[文本示例](../MANUAL.md#copy-text-input) · [CSV 示例](../MANUAL.md#copy-csv-files) · [测试结果](../test-report.md#copy-text-input-20261212) · [导入耗时](../performance-report-2026-10-30.md#copy-text-cost-20261212) · [导出耗时](../performance-report-2026-10-30.md#copy-csv-files-cost-20261212)

## 2026-12-12 · 向有主键的表批量导入数据更快了

用 `COPY` 导入数据时，如果最后一行的主键重复，整批记录仍会撤销。服务器文件导入遇到非法时间时也会结束自动开启的事务，下一条查询可以正常执行。

[使用说明](../MANUAL.md#copy-batch) · [测试结果](../test-report.md#copy-batch-20261212) · [耗时对照](../performance-report-2026-10-30.md#copy-batch-cost-20261212)

## 2026-12-12 · 输入日期和时区后，数据库能识别夏令时

同样是纽约早上 8 点半，数据库会根据日期判断是否采用夏令时。写入后，即使切换时区，仍能读回原来的时间和偏移。

[查看示例](../MANUAL.md#timetz-zones) · [测试结果](../test-report.md#timetz-zones-20261212) · [查询耗时](../performance-report-2026-10-30.md#timetz-zones-cost-20261212)

## 2026-12-12 · 修复了数组写入和联表查询中的错误

联表查询现在能返回 `ARRAY[a.id, b.id]`，没有匹配行时会保留空值。插入或更新定长字符数组、位串数组时，数据库会按列定义检查每个元素。旧数据不会自动改写。

[测试结果和已知问题](../test-report.md#regression-20261212)

## 2026-12-12 · 编号不连续时，查找下一条记录更快了

按编号从小到大或从大到小找订单时，新索引可以直接找到下一个有订单的批次。旧索引仍可用，重建后也能跳过空缺的编号。

[如何重建索引](../MANUAL.md#batch-gaps) · [测试结果](../test-report.md#signed-secondary-range-20261212) · [耗时对照](../performance-report-2026-10-30.md#signed-secondary-range-cost-20261212)

## 2026-12-12 · 按编号翻页时，可以少读后面的数据

数据库会先筛选订单。凑够一页后，还会读完这一批再排序，避免漏掉件数更多或并列的订单。

[查询示例](../MANUAL.md#batch-ordered-page) · [测试结果](../test-report.md#ordered-secondary-page-20261212) · [耗时对照](../performance-report-2026-10-30.md#ordered-secondary-page-cost-20261212)

## 2026-12-12 · 按几个指定编号查询时，可以跳过其他记录

查询几个批次或一段连续批次时，有合适的索引就可以跳过其他批次。即使查询条件重复列出同一批次，每笔订单也只返回一次。

[查询示例](../MANUAL.md#batch-orders-page) · [测试结果](../test-report.md#select-secondary-keys-20261212) · [耗时对照](../performance-report-2026-10-30.md#select-secondary-keys-cost-20261212)

## 2026-12-12 · 一次做多项统计时，同一条记录只读一次

可以用批次索引查找需要统计的订单。两项统计各自选择批次时，重叠的批次只需读取一次，每项统计仍按自己的条件计算。

[示例](../MANUAL.md#batch-totals) · [测试结果](../test-report.md#aggregate-secondary-keys-20261212) · [耗时对照](../performance-report-2026-10-30.md#aggregate-secondary-keys-cost-20261212)

## 2026-12-12 · 只统计指定分组时，可以少读数据

按有索引的整数批次编号汇总时，可以直接查找指定的几个编号，也可以查找一小段连续编号。同一批次里的多条记录都会计入合计。

[测试结果](../test-report.md#grouped-secondary-keys-20261212) · [耗时对照](../performance-report-2026-10-30.md#grouped-secondary-keys-cost-20261212)

## 2026-12-12 · 汇总指定批次时，可以跳过其他批次的长备注

按整数编号分组时，可以在扫描中先排除其他批次，再读取符合条件的长备注。编号可以重复，也可以为空。

[测试结果](../test-report.md#grouped-heap-filter-20261212) · [耗时对照](../performance-report-2026-10-30.md#grouped-heap-filter-cost-20261212)

## 2026-12-12 · 按编号范围汇总时，可以少读数据

按唯一编号汇总时，可以先读取指定编号范围内的记录，再判断每组金额是否达标。查询可以返回所有匹配结果，也可以按金额排序后只取前几条。

按合计取排名靠前的分组时，可以把最后一名的并列结果一并返回。

[查询示例](../MANUAL.md#group-range-with-ties) · [测试结果](../test-report.md#grouped-index-range-20261212) · [耗时对照](../performance-report-2026-10-30.md#grouped-index-range-cost-20261212)

## 2026-12-12 · 按编号查前几条汇总结果更快了

按唯一编号汇总并排序时，即使在汇总后限定编号范围，数据库也可以从范围起点读够所需的结果就停。若还要求总金额达到某个数，数据库可以先跳过编号不符合的行，再核算金额。

[测试结果](../test-report.md#grouped-integer-having-20261212) · [耗时对照](../performance-report-2026-10-30.md#grouped-integer-having-cost-20261212)

## 2026-12-12 · 汇总后可以按是否付款筛选

例如，按订单是否已付款分组后，可以只统计已付款的订单。直接用付款状态作条件时，数据库可以先排除其他订单，再计算合计。

[测试结果](../test-report.md#grouped-boolean-having-20261212) · [耗时对照](../performance-report-2026-10-30.md#grouped-boolean-having-cost-20261212)

## 2026-12-12 · 汇总后可以用算式筛选编号

例如，按编号分组后，`HAVING id % 3 = 0` 可以只保留编号是 3 的倍数的组。数据库会按表里声明的整数类型来算。

[测试结果](../test-report.md#grouped-arithmetic-20261212) · [耗时对照](../performance-report-2026-10-30.md#grouped-arithmetic-cost-20261212)

## 2026-12-12 · 按编号统计时，可以读够前几组就停

例如，按唯一的整数商品编号汇总，只查看编号最大的 20 组时，可以从这些编号开始读。查询要求先跳过几组时，数据库也会把这几组算进去。

[测试结果](../test-report.md#grouped-primary-page-20261212) · [耗时对照](../performance-report-2026-10-30.md#grouped-primary-page-cost-20261212)

## 2026-12-12 · 按商品编号分组后，可以按名称筛选

按商品的主键分组时，可以用商品名称筛选统计结果。如果整数编号已经能确定分组，就可以跳过查询用不到的长说明。

[测试结果](../test-report.md#grouped-primary-key-20261212) · [耗时对照](../performance-report-2026-10-30.md#grouped-primary-key-cost-20261212)

## 2026-12-12 · 抽查订单时，可以跳过无关备注

抽取一批订单后，如果只按订单编号筛选、计数或排序，数据库可以跳过长备注。

[测试结果](../test-report.md#sampled-filter-20261212) · [耗时对照](../performance-report-2026-10-30.md#sampled-filter-cost-20261212)

## 2026-12-12 · 可以只抽查一部分数据

例如，可以抽取约 5% 的订单做初步分析。表没变时，填入同一个数字可以再抽到同一批记录。

[用法](../MANUAL.md#table-sample) · [测试结果](../test-report.md#table-sample-20261212) · [耗时对照](../performance-report-2026-10-30.md#table-sample-cost-20261212)

## 2026-12-12 · 从列很多的表里查几列更快了

测试中，从一张有 48 个文本列的表里查询 4 列，查询耗时的中位数下降了约 35% 至 45%。

[测试结果](../test-report.md#bound-row-projection-20261212) · [耗时对照](../performance-report-2026-10-30.md#bound-row-projection-cost-20261212)

## 2026-12-12 · 修复了按商品统计销售额时可能算成零的问题

查询可以先算出每笔订单的「数量 × 单价」，再分别汇总每种商品的销售额。只使用整数列做统计时，可以跳过同一行里用不到的长备注。

[测试结果](../test-report.md#stored-group-projection-20261212) · [耗时对照](../performance-report-2026-10-30.md#stored-group-projection-cost-20261212)

## 2026-12-12 · 把整张订单表的金额加起来更快了

在一张表上汇总整数算式时，可以边读边计算，再把结果计入总和、平均值等统计。用 4,096 行数据测试「数量 × 单价」的总和，耗时中位数下降了约 83% 至 87%。

[测试结果](../test-report.md#stored-integer-expression-20261212) · [耗时对照](../performance-report-2026-10-30.md#stored-integer-expression-cost-20261212)

## 2026-12-12 · 统计文本长度时，少处理无关内容

统计一张表中某列的总字符数和总字节数时，数据库可以共用读到的文本，跳过同一行里其他用不到的长文本。

[测试结果](../test-report.md#stored-text-length-20261212) · [耗时对照](../performance-report-2026-10-30.md#stored-text-length-cost-20261212)

## 2026-12-12 · 统计整数时，可以边读边算

对一张普通表做简单统计时，记录数、整数总和、平均值、最小值和最大值可以在同一次读表中算出。

[测试结果](../test-report.md#stored-integer-aggregate-20261212) · [耗时对照](../performance-report-2026-10-30.md#stored-integer-aggregate-cost-20261212)

## 2026-12-12 · 读写数据时，完整性检查更快

数据库在支持加速的机器上可以一次处理更多字节，缩短完整性检查的时间。升级后可以直接使用现有数据文件。

[测试结果](../test-report.md#heap-page-fletcher-20261212) · [耗时对照](../performance-report-2026-10-30.md#heap-page-fletcher-cost-20261212)

## 2026-12-12 · 批量更新时，维护索引更快

B 树索引会使用处理器提供的指令加速校验。没有这些指令的机器可以用软件快速计算。已有索引可以继续使用，无需重建。

[测试结果](../test-report.md#btree-page-checksum-20261212) · [耗时对照](../performance-report-2026-10-30.md#btree-page-checksum-cost-20261212)

## 2026-12-12 · 合并返回结果时，按编号查表更快

返回结果需要从另一张表取值时，可以按整数主键直查。数据库会先确认找到的记录是这条语句能读到的版本。一次返回 64 条结果的测试中，查询表读取量从 4,096 行降到 64 行。

[测试结果](../test-report.md#merge-returning-index-20261212) · [耗时对照](../performance-report-2026-10-30.md#merge-returning-index-cost-20261212)

## 2026-12-12 · 合并可以在返回结果时查询另一张表

返回列表中的子查询可使用当前行的旧值、新值、来源值和操作名称。查不到记录时返回空值，查到多行时撤销本次合并。

[测试结果](../test-report.md#merge-returning-subquery-20261212) · [耗时对照](../performance-report-2026-10-30.md#merge-returning-subquery-cost-20261212)

## 2026-12-12 · 合并结果可以把操作名称和数据拼在一起

合并返回的插入、更新和删除名称可以参与拼接、条件判断和数组构造。数据库会为每条语句准备一次返回表达式，供该语句的结果行复用。

[测试结果](../test-report.md#merge-action-expression-20261212) · [耗时对照](../performance-report-2026-10-30.md#merge-action-expression-cost-20261212)

## 2026-12-12 · 处理找不到来源的记录时，合并也能提前停止读取

数据库检查完来源后，可以逐条处理没有匹配来源的目标记录。函数只接收一条结果时，数据库发现第二条就停止读取并撤销改动。

[测试结果](../test-report.md#merge-by-source-demand-20261212) · [耗时对照](../performance-report-2026-10-30.md#merge-by-source-demand-cost-20261212)

## 2026-12-12 · 按编号合并时，父表和子表都可以用索引

函数只接收一条合并结果时，数据库可以用父表和子表各自的索引查找匹配记录。某张表需要逐行查找时，其余表仍可使用索引。

[测试结果](../test-report.md#merge-inherited-index-20261212) · [耗时对照](../performance-report-2026-10-30.md#merge-inherited-index-cost-20261212)

## 2026-12-12 · 合并记录时，可以提前停止读取子表

函数只接收一条合并结果时，数据库可以边读父表和子表边处理，发现第二条结果就停止并撤销本次合并。

[测试结果](../test-report.md#merge-inherited-demand-20261212) · [耗时对照](../performance-report-2026-10-30.md#merge-inherited-demand-cost-20261212)

## 2026-12-12 · 合并匹配很多行时，也能提前停止扫描

函数只接收一条合并结果时，可以逐条扫描目标表。收到第二条结果即停止扫描，撤销本次合并。

[测试结果](../test-report.md#merge-heap-demand-20261212) · [耗时对照](../performance-report-2026-10-30.md#merge-heap-demand-cost-20261212)

## 2026-12-12 · 同一个值匹配多条记录时，合并也能用索引

函数可以通过整数列上的普通索引查找一组目标记录。数据库会逐条检查这些记录是否符合本次合并的条件。

[测试结果](../test-report.md#merge-secondary-demand-20261212) · [耗时对照](../performance-report-2026-10-30.md#merge-secondary-demand-cost-20261212)

## 2026-12-12 · 合并遇到缺失的编号时，也可以少读目标表

合并按主键查找时，可以用索引确认缺失的编号。事务开始时仍存在的旧记录会按当时的数据判断。

[测试结果](../test-report.md#merge-missing-key-20261212) · [耗时对照](../performance-report-2026-10-30.md#merge-missing-key-cost-20261212)

## 2026-12-12 · 按编号合并少量记录时，可以少读目标表

函数只接收一条合并结果时，可以按整数主键查找目标。索引找到符合本次查询的记录后，合并就能直接处理这一行。

[测试结果](../test-report.md#merge-target-demand-20261212) · [耗时对照](../performance-report-2026-10-30.md#merge-target-demand-cost-20261212)

## 2026-12-12 · 从多张表取数据时，合并也能提前停止

函数把合并结果存进变量时，可以边连接来源表边合并。发现第二条合并结果就停止读取，撤销本次改动。

[测试结果](../test-report.md#merge-join-demand-20261212) · [耗时对照](../performance-report-2026-10-30.md#merge-join-demand-cost-20261212)

## 2026-12-12 · 从单张表取数据时，合并能提前停止

函数直接从一张普通表读取用来合并的数据时，可以逐条读取。收到第二条合并结果后停止并报错。

[测试结果](../test-report.md#merge-table-demand-20261212) · [耗时对照](../performance-report-2026-10-30.md#merge-table-demand-cost-20261212)

## 2026-12-12 · 查询结果用来合并时，可以边查边合并

函数可以边读来源查询的结果边处理合并，收到第二条合并结果就停止并报错。

[测试结果](../test-report.md#merge-source-demand-20261212) · [耗时对照](../performance-report-2026-10-30.md#merge-source-demand-cost-20261212)

## 2026-12-12 · 合并结果超过一条时，函数更早报错

函数把合并结果存进一个变量时，收到第二条就会停止并撤销改动。

[测试结果](../test-report.md#merge-returning-demand-20261212) · [耗时对照](../performance-report-2026-10-30.md#merge-returning-demand-cost-20261212)

## 2026-12-12 · 触发器里的查询可以读完所需记录

函数只接收一条写入结果时，查询也会按触发器里的写法执行。触发器可以读完所有匹配记录，也可以用 `LIMIT` 指定条数。

[测试结果](../test-report.md#nested-trigger-read-demand-20261212) · [耗时对照](../performance-report-2026-10-30.md#nested-trigger-read-demand-cost-20261212)

## 2026-12-12 · 插入或更新提前报错时，按处理进度执行触发器

函数收到第二条写入结果就会报错。已处理记录的触发器仍会运行，整条语句的 `AFTER` 触发器会等到读完结果才运行。

[测试结果](../test-report.md#returning-trigger-end-20261212) · [耗时对照](../performance-report-2026-10-30.md#returning-trigger-end-cost-20261212)

## 2026-12-12 · 删除结果超过一条时，函数更早报错

函数用 `DELETE ... RETURNING ... INTO` 接收单条结果时，普通单表删除收到第二条结果就停止并恢复已经删除的记录。被触发器跳过的记录不算返回结果。

[测试结果](../test-report.md#delete-returning-demand-20261212) · [耗时对照](../performance-report-2026-10-30.md#delete-returning-demand-cost-20261212)

## 2026-12-12 · 更新结果超过一条时，函数更早报错

函数把单表更新的结果存进一个变量时，收到第二条结果就会报错并撤销更新。被触发器跳过的记录不算返回结果。

[测试结果](../test-report.md#update-returning-demand-20261212) · [耗时对照](../performance-report-2026-10-30.md#update-returning-demand-cost-20261212)

## 2026-12-12 · 插入结果超过一条时，函数更早报错

函数用 `INSERT ... RETURNING ... INTO` 接收单条结果时，普通插入最多读到第二条返回记录。收到两条结果时，函数报错并撤销写入。遇到冲突而跳过的输入不计入这两条。

[测试结果](../test-report.md#insert-returning-demand-20261212) · [耗时对照](../performance-report-2026-10-30.md#insert-returning-demand-cost-20261212)

## 2026-12-12 · 按编号和状态查询补货记录更快

查询时可以先按商品编号找记录，再检查数量和状态。实测一次查 32 个编号，补货表只需取回 24 条记录交给筛选条件判断。

[测试结果](../test-report.md#correlated-filter-20261212) · [耗时对照](../performance-report-2026-10-30.md#correlated-filter-cost-20261212)

## 2026-12-12 · 缺少商品编号时，查询会跳过查表

按商品编号查补货量时，符合条件的空编号直接得到空值。填了编号的记录仍按编号查找，省去一部分重复的查表准备。

[测试结果](../test-report.md#correlated-null-key-20261212) · [耗时对照](../performance-report-2026-10-30.md#correlated-null-key-cost-20261212)

## 2026-12-12 · 批量查询商品的补货量更快

例如，在一条查询里按 24 个商品编号查补货量，数据库可以省去重复的查表准备。实测普通查询的耗时中位数从约 107 毫秒降到 52 毫秒。

[测试结果](../test-report.md#correlated-reuse-20261212) · [耗时对照](../performance-report-2026-10-30.md#correlated-reuse-cost-20261212)

## 2026-12-12 · 升级后可以删除旧版留下的部分函数

旧版意外重启后，有些函数还能调用，删除时却会报错。升级后可以用 `DROP FUNCTION` 指定参数类型删除对应的函数，同名函数仍然可用。

[测试结果](../test-report.md#routine-old-catalog-20261212) · [耗时对照](../performance-report-2026-10-30.md#routine-old-catalog-cost-20261212)

## 2026-12-12 · 意外重启后，已保存的函数改动仍然生效

创建、替换、改名、移动或删除函数后，只要改动已提交，服务意外重启后也会保留。用 `DROP FUNCTION IF EXISTS` 跳过不存在的函数也更快了。

[测试结果](../test-report.md#routine-catalog-recovery-20261212) · [耗时对照](../performance-report-2026-10-30.md#routine-drop-cost-20261212)

## 2026-12-12 · 创建函数时会检查重复的参数名

创建或替换函数时，写重复的参数名会收到明确错误。修改一组参数类型对应的函数时，可以直接读取该函数的定义。

[测试结果](../test-report.md#routine-parameter-names-20261212) · [耗时对照](../performance-report-2026-10-30.md#routine-replace-cost-20261212)

## 2026-12-12 · 客户端能正确识别子查询返回的整数

例如，程序从补货单查到数量后，可以直接把结果当整数读取。

[测试结果](../test-report.md#scalar-subquery-descriptor-20261212) · [耗时对照](../performance-report-2026-10-30.md#scalar-subquery-descriptor-cost-20261212)

## 2026-12-12 · 查一批商品的补货量时少做重复准备

按编号查找时，符合条件的查询可以直接读补货表。

[测试结果](../test-report.md#correlated-select-setup-20261212) · [耗时对照](../performance-report-2026-10-30.md#correlated-select-setup-cost-20261212)

## 2026-12-12 · 批量查补货量时可以按编号直接找到记录

查一批商品的补货量时，可以按编号找到每笔记录，省去反复读整张补货单。

[测试结果](../test-report.md#correlated-select-lookup-20261212) · [耗时对照](../performance-report-2026-10-30.md#correlated-select-lookup-cost-20261212)

## 2026-12-12 · 批量更新库存时查补货量更快

补货单较大时，按商品编号更新库存会少做许多重复计算。

[测试结果](../test-report.md#correlated-primary-lookup-20261212) · [耗时对照](../performance-report-2026-10-30.md#correlated-primary-lookup-cost-20261212)

## 2026-12-12 · 更新库存时可以从补货单查数量

按商品编号查到补货数量后，可以在同一条命令里加到现有库存上。

[用法示例](../MANUAL.md#merge-with-lookup) · [测试结果](../test-report.md#with-merge-assignment-20261212) · [耗时对照](../performance-report-2026-10-30.md#with-merge-assignment-cost-20261212)

## 2026-12-12 · 批量入库时可以只处理已确认的商品

一条命令就能选出已确认的商品，再更新已有商品的库存或登记新商品。

[用法示例](../MANUAL.md#merge-with-source) · [测试结果](../test-report.md#with-merge-20261212) · [耗时对照](../performance-report-2026-10-30.md#with-merge-cost-20261212)

## 2026-12-12 · 库存函数可以返回更新后的数量

把商品编号和数量传给函数，就能登记或更新库存，并取回写入后的数量。

[用法示例](../MANUAL.md#merge-function-parameters) · [测试结果](../test-report.md#plpgsql-merge-variables-20261212) · [耗时对照](../performance-report-2026-10-30.md#plpgsql-merge-variables-cost-20261212)

## 2026-12-12 · 函数能判断这次有没有改动数据

例如，更新库存时，函数可以判断是否真的更新了一条记录。商品不存在，或这次更新被跳过时，函数就能知道没有改动。一次只改动一条记录时，函数还可以取到改动返回的值，例如更新后的库存数量。

[测试结果](../test-report.md#plpgsql-mutation-found-20261212) · [耗时对照](../performance-report-2026-10-30.md#plpgsql-mutation-found-cost-20261212)

## 2026-12-12 · 函数无法把文字转成整数时，会明确报错

例如，函数尝试把 `bad` 转成整数时，调用它的程序会收到具体的报错。这次调用已经写入的记录也会撤销。

[测试结果](../test-report.md#plpgsql-literal-assignment-20261212) · [耗时对照](../performance-report-2026-10-30.md#plpgsql-literal-assignment-cost-20261212)

## 2026-12-12 · 事务结束后，恢复原来的查表顺序

例如，函数临时改去另一个仓库查同名的库存表。事务结束后，下次查询会照常先找原来仓库的表。

[测试结果](../test-report.md#routine-search-path-scope-20261212) · [耗时对照](../performance-report-2026-10-30.md#routine-search-path-scope-cost-20261212)

## 2026-12-12 · 函数反复查表时，减少重复工作

例如，算一批商品的总价时，数据库只需准备一次查价语句，就能按不同的商品编号查价格。

[测试结果](../test-report.md#plpgsql-repeated-read-20261212) · [耗时对照](../performance-report-2026-10-30.md#plpgsql-repeated-read-cost-20261212)

## 2026-12-11 · 批量删除订单时，可以共用检查规则

一条删除命令处理几十笔订单时，可以反复使用已读入的规则，逐笔判断是否该删。

[用法示例](../MANUAL.md#keep-protected-orders) · [测试结果](../test-report.md#plpgsql-body-reuse-20261211) · [耗时对照](../performance-report-2026-10-30.md#plpgsql-body-reuse-cost-20261211)

## 2026-12-11 · 清理旧订单时，可以保留仍在处理的订单

给仍在处理的订单加上保护标记即可保留它们。删除结果和归档记录只列出实际删掉的订单。

[用法示例](../MANUAL.md#keep-protected-orders) · [测试结果](../test-report.md#before-delete-trigger-result-20261211) · [耗时对照](../performance-report-2026-10-30.md#before-delete-trigger-cost-20261211)

## 2026-12-11 · 合并库存时，跳过一条更新后还能继续处理

例如，可以跳过数量为负数的记录，再用同一商品的下一条记录更新库存。如果两条记录都要修改同一笔库存，整次合并会报错并撤销本次改动。

[用法示例](../MANUAL.md#merge-skip-first-stock-change) · [测试结果](../test-report.md#merge-repeated-trigger-target-20261211) · [耗时对照](../performance-report-2026-10-30.md#merge-repeated-trigger-cost-20261211)

## 2026-12-11 · 更新库存前可以补齐数量或保留原记录

例如，收到的更新缺少数量时，可以沿用原来的数量。按规则跳过的记录不会算作已更新。

[用法示例](../MANUAL.md#before-update-stock-rules) · [测试结果](../test-report.md#before-update-trigger-result-20261211) · [耗时对照](../performance-report-2026-10-30.md#before-update-trigger-cost-20261211)

## 2026-12-11 · 写入库存前可以先修改或跳过记录

可以在新增库存前补齐缺少的数量，也可以按规则跳过某条记录。合并和批量导入时也可以这样处理。

[用法示例](../MANUAL.md#before-insert-stock-rules) · [测试结果](../test-report.md#before-insert-trigger-result-20261211) · [耗时对照](../performance-report-2026-10-30.md#before-insert-trigger-cost-20261211)

## 2026-12-11 · 库存合并可以自动记下每笔改动

开启记录后，可以查到每次合并增加、修改或删除了哪些库存记录，也能看到各仓库的改动。

[用法示例](../MANUAL.md#merge-audit-stock-changes) · [测试结果](../test-report.md#merge-trigger-events-20261211) · [耗时对照](../performance-report-2026-10-30.md#merge-trigger-cost-20261211)

## 2026-12-11 · 合并库存时直接修改各仓库的库存表

已有商品在原来的仓库表里修改或删除，新商品写进总表。也可以选择只合并总表中的记录。

[用法示例](../MANUAL.md#merge-update-warehouse-tables) · [测试结果](../test-report.md#merge-inherited-target-20261211) · [耗时对照](../performance-report-2026-10-30.md#merge-inherited-target-cost-20261211)

## 2026-12-11 · 各仓库的库存可以一起读入

合并时填一次总库存表的名字，就能读入它下面各仓库的库存。按仓库编号和商品编号一起查找时，数据库也能更快找到对应记录。

[用法示例](../MANUAL.md#merge-inherited-inventory) · [测试结果](../test-report.md#merge-inherited-source-20261211) · [耗时对照](../performance-report-2026-10-30.md#merge-inherited-source-cost-20261211)

## 2026-12-11 · 一次导入多笔新订单更快

给未发货订单建好查重索引后，一次导入多笔新订单时，数据库可以用这份索引检查每个新编号。用 SQL 一次写入多笔，或从客户端批量导入，都能受益。

[用法示例](../MANUAL.md#partial-unique-batch-inserts) · [测试结果](../test-report.md#partial-unique-batch-inserts-20261211) · [耗时对照](../performance-report-2026-10-30.md#partial-unique-batch-inserts-cost-20261211)

## 2026-12-11 · 导入新订单时更快确认编号是否已用过

如果只要求未发货订单的编号不能重复，给这些订单新建或重建索引后，数据库就能更快确认新编号是否可用。

[用法示例](../MANUAL.md#partial-unique-integer-probe) · [测试结果](../test-report.md#partial-unique-integer-probe-20261211) · [耗时对照](../performance-report-2026-10-30.md#partial-unique-integer-probe-cost-20261211)

## 2026-12-11 · 再次导入同一笔未发货订单时可以更新原订单

导入时可以按编号更新已有的未发货订单。同一编号的已发货订单会保留原样。

[用法示例](../MANUAL.md#partial-conflict-target) · [测试结果](../test-report.md#partial-conflict-target-20261211) · [耗时对照](../performance-report-2026-10-30.md#partial-conflict-target-cost-20261211)

## 2026-12-11 · 同一编号只允许一笔未发货订单

可以要求未发货订单的编号不能重复。订单改回未发货时，如果已有同编号的未发货订单，数据库就会拒绝这次修改。

[用法示例](../MANUAL.md#unique-partial-index) · [测试结果](../test-report.md#unique-partial-index-20261211) · [耗时对照](../performance-report-2026-10-30.md#unique-partial-index-cost-20261211)

## 2026-12-11 · 可以按编号快速查找未发货订单

如果经常按编号找未发货的订单，可以给这部分订单建索引。查询写明只找未发货的订单时，数据库可以只在这些记录里查找。

[用法示例](../MANUAL.md#query-with-partial-index) · [测试结果](../test-report.md#partial-btree-scan-20261211) · [耗时对照](../performance-report-2026-10-30.md#partial-btree-scan-cost-20261211)

## 2026-12-11 · 可以按当地日期快速查找日志

可以给日志建立按纽约日期查找的索引。查询某一天时，数据库会按纽约的零点划分日期，夏令时切换的那天也一样。

[用法示例](../MANUAL.md#date-trunc-expression-index) · [测试结果](../test-report.md#date-trunc-expression-index-20261211) · [耗时对照](../performance-report-2026-10-30.md#date-trunc-expression-index-cost-20261211)

## 2026-12-11 · 用具体时间查订单日期，也能用索引

UTC 的 6 月 30 日 16:00 是北京时间的 7 月 1 日零点。按北京时间用这个时刻查订单日期，数据库可以用索引找到 7 月 1 日的订单。

新建或重建的日期索引会把 `2000-1-1` 和 `2000-01-01` 当成同一天。

[用法示例](../MANUAL.md#date-column-index) · [测试结果](../test-report.md#date-column-index-20261211) · [耗时对照](../performance-report-2026-10-30.md#date-column-index-cost-20261211)

## 2026-12-11 · 按当地时间查日志，可以用已有索引

日志按 UTC 保存时，可以直接用纽约时间查某一刻的记录。数据库会换算时间，再用日志的时间索引查找。遇到夏令时切换，也会检查所有可能匹配的时间。

[用法示例](../MANUAL.md#mixed-timestamp-index) · [测试结果](../test-report.md#mixed-timestamp-index-20261211) · [耗时对照](../performance-report-2026-10-30.md#mixed-timestamp-index-cost-20261211)

## 2026-12-11 · 当地时间可以和 UTC 时间直接比较

把数据库连接的时区设为纽约后，查询会把冬天的当地零点和 UTC 的早上 5 点当成同一时刻。

[用法示例](../MANUAL.md#compare-local-and-zoned-time) · [测试结果](../test-report.md#mixed-timestamp-comparison-20261211) · [耗时对照](../performance-report-2026-10-30.md#mixed-timestamp-comparison-cost-20261211)

## 2026-12-11 · 按时间段找记录可以用已有索引

查找某分钟或某个日期内的少量记录时，数据库可以用时间列已有的索引，直接跳到对应的时间范围。

[用法示例](../MANUAL.md#date-trunc-index-range) · [测试结果](../test-report.md#date-trunc-index-range-20261211) · [耗时对照](../performance-report-2026-10-30.md#date-trunc-index-range-cost-20261211)

## 2026-12-11 · 固定的时间换算只算一次

如果查询里写明了时间和划分方式，且结果与连接时区无关，数据库会在读表前算好时间段的起点。也可以让一列按指定时区自动填入当天的起点。

[用法示例](../MANUAL.md#date-trunc) · [测试结果](../test-report.md#date-trunc-fold-20261211) · [耗时对照](../performance-report-2026-10-30.md#date-trunc-fold-cost-20261211)

## 2026-12-11 · 日志可以按当地日期统计

用 `date_trunc()` 可以按分钟、小时或日期统计日志。带时区的日志可以按指定地点的当地时间统计，例如按纽约的零点划分每天的记录。

[用法示例](../MANUAL.md#date-trunc) · [测试结果](../test-report.md#date-trunc-20261211) · [耗时对照](../performance-report-2026-10-30.md#date-trunc-cost-20261211)

## 2026-12-11 · 可以按固定时长汇总记录

用 `date_bin()` 可以把记录按 15 分钟、90 秒等时长分组，也可以自己指定从几点开始划分。

[用法示例](../MANUAL.md#date-bin) · [测试结果](../test-report.md#date-bin-20261211) · [耗时对照](../performance-report-2026-10-30.md#date-bin-cost-20261211)

## 2026-12-11 · 查询时可以临时给表的列改名

用 `FROM orders AS o(order_number)` 可以在这条查询里用 `order_number` 称呼表的第一列，不会改动表本身。

[用法示例](../MANUAL.md#table-column-alias-list) · [测试结果](../test-report.md#table-column-alias-list-20261211) · [耗时对照](../performance-report-2026-10-30.md#wide-table-description-cost-20261211)

## 2026-12-11 · 查询视图时，客户端能认出列的来源

客户端可以认出结果里的字段来自哪个视图。给字段换个显示名，也不会认错来源。

[用法示例](../MANUAL.md#ordinary-view-column-origin) · [测试结果](../test-report.md#ordinary-view-column-origin-20261211) · [耗时对照](../performance-report-2026-10-30.md#ordinary-view-column-origin-cost-20261211)

## 2026-12-11 · 三角函数可以直接用角度

不用先把角度换成弧度。用 `sind(30)` 得到 0.5，用 `cosd(90)` 得到 0。

[用法示例](../MANUAL.md#degree-trigonometry) · [测试结果](../test-report.md#degree-trigonometry-20261211) · [耗时对照](../performance-report-2026-10-30.md#degree-trigonometry-cost-20261211)

## 2026-12-11 · 固定数字的对数，不必每行重算

如果查询每一行都用同一个固定数字算对数，数据库只算一次。输入不对时，会在返回结果表头前报错。用每行自己的数字时，仍按行计算。

[用法示例](../MANUAL.md#constant-logarithms) · [测试结果](../test-report.md#numeric-log-planning-20261211) · [耗时对照](../performance-report-2026-10-30.md#numeric-log-planning-cost-20261211)

## 2026-12-11 · 去掉小数末尾多余的零

用 `trim_scale()` 就能把 `8.4100` 变成 `8.41`。结果还是数字，可以继续算，原数值不变。

[用法示例](../MANUAL.md#trim-decimal-zeros) · [测试结果](../test-report.md#numeric-trim-scale-20261211) · [耗时对照](../performance-report-2026-10-30.md#numeric-trim-scale-cost-20261211)

## 2026-12-11 · 日志字段多，翻页少做重复检查

读取一条日志时，顺便记下哪些字段没填，不用为每一列再去查一次。没填的值仍然和 0、空文字分开。

[测试结果](../test-report.md#ordered-page-null-bitmap-20261211) · [耗时对照](../performance-report-2026-10-30.md#ordered-page-null-bitmap-cost-20261211)

## 2026-12-11 · 查日志列表，不必读大段正文

按时间查最新几条日志时，如果只看编号和时间，数据库可以跳过长正文。点开某条日志时，再查正文就行。

[用法示例](../MANUAL.md#list-events-without-body) · [测试结果](../test-report.md#ordered-page-projection-20261211) · [耗时对照](../performance-report-2026-10-30.md#ordered-page-projection-cost-20261211)

## 2026-12-11 · 翻日志可以只看一台设备

查最新几条日志时，数据库会跳过其他设备的记录，继续找够这一页。不匹配的日志不会占掉名额。

[用法示例](../MANUAL.md#filtered-event-pages) · [测试结果](../test-report.md#filtered-btree-page-20261211) · [耗时对照](../performance-report-2026-10-30.md#filtered-btree-page-cost-20261211)

## 2026-12-11 · 从上一页的最后一条接着查

记住上一页最后一条的时间和编号，就能继续往后查。时间相同的日志也不会漏掉。

[用法示例](../MANUAL.md#seek-page-after-cursor) · [测试结果](../test-report.md#row-cursor-page-20261211) · [耗时对照](../performance-report-2026-10-30.md#row-cursor-page-cost-20261211)

## 2026-12-11 · 同一时间的日志，也能按编号翻页

多条日志时间相同时，先按时间、再按编号取一页。数据库可以先缩小范围，不必把全部日志重新排一遍。

[用法示例](../MANUAL.md#page-events-with-ties) · [测试结果](../test-report.md#ordered-prefix-page-20261211) · [耗时对照](../performance-report-2026-10-30.md#ordered-prefix-page-cost-20261211)

## 2026-12-11 · 查最新几条日志，可以直接用时间索引

按时间查最近几条记录时，如果已有合适的索引，就不用把整张表读一遍。

[用法示例](../MANUAL.md#latest-events-with-index) · [测试结果](../test-report.md#temporal-index-page-20261211) · [耗时对照](../performance-report-2026-10-30.md#temporal-index-page-cost-20261211)

## 2026-12-11 · 只差一微秒，也能按时间排对

订单、日志的时间即使只差一微秒，也会按先后顺序排列。带时区的时间戳按实际发生的时刻比较。

[用法示例](../MANUAL.md#sort-by-event-time) · [测试结果](../test-report.md#temporal-order-20261211) · [耗时对照](../performance-report-2026-10-30.md#temporal-order-cost-20261211)

## 2026-12-11 · 跨夏令时，也能按当地的一天统计

换钟那天，当地的一天可能只有 23 小时。现在可以选择按当地的一天统计，或者固定往前数 24 小时。

[用法示例](../MANUAL.md#zoned-window-range) · [测试结果](../test-report.md#zoned-window-range-20261211) · [耗时对照](../performance-report-2026-10-30.md#zoned-window-range-cost-20261211)

## 2026-12-11 · 一条查询就能算最近七天的销量

可以按日期或时间划范围。比如每看一笔订单，就计算它当天和前六天的销量，不用先补出没卖货的日期。

[用法示例](../MANUAL.md#calendar-window-range) · [测试结果](../test-report.md#temporal-window-range-20261211) · [耗时对照](../performance-report-2026-10-30.md#temporal-window-range-cost-20261211)

## 2026-12-11 · 数附近有几笔订单，不必逐笔再数

算每笔订单前后的记录数时，可以直接得出数量。取附近的第几笔时，也不用从第一笔开始找。

[用法示例](../MANUAL.md#nearby-window-rows) · [测试结果](../test-report.md#window-indexed-frames-20261211) · [耗时对照](../performance-report-2026-10-30.md#window-indexed-frames-cost-20261211)

## 2026-12-11 · 拼好的文字也能排对顺序

比如把姓和名拼在一起再排序。不论写这列的名字，还是写它是第几列，都会按同一套规则排。

[用法示例](../MANUAL.md#order-by-computed-text) · [测试结果](../test-report.md#projected-text-order-20261211) · [耗时对照](../performance-report-2026-10-30.md#projected-text-order-cost-20261211)

## 2026-12-11 · 每组只取第一条

比如按客户分组、按下单时间从新到旧排，就能查到每位客户的最新订单。

[用法示例](../MANUAL.md#first-row-per-group) · [测试结果](../test-report.md#ordered-distinct-on-20261211) · [耗时对照](../performance-report-2026-10-30.md#ordered-distinct-on-cost-20261211)

## 2026-12-11 · 金额写成 1.0 或 1.00，都算同一个数

两份清单的其他内容都一样、只有金额写法不同时，合并结果只留一份。按清单分组时，即使只查询各组数量也会返回结果。

[使用说明](../MANUAL.md#deduplicate-inline-record-arrays) · [测试结果](../test-report.md#anonymous-compound-equality-20261211) · [性能报告](../performance-report-2026-10-30.md#anonymous-compound-equality-cost-20261211)

## 2026-12-11 · 清单里的数字按大小排序

把重量和编号放进一份清单后，可以按重量排。重量是 2 的会排在重量是 10 的前面。

[使用说明](../MANUAL.md#order-inline-record-arrays) · [测试结果](../test-report.md#anonymous-record-array-sort-20261211) · [性能报告](../performance-report-2026-10-30.md#anonymous-record-array-sort-cost-20261211)

## 2026-12-11 · 强制退出后，查询临时文件不会一直堆着

大查询有时会把中间结果暂存到磁盘。新版会自动释放这些文件，也会在重启时清理旧版可能留下的空临时文件。

[部署说明](../PACKAGING.md#query-scratch-cleanup) · [测试结果](../test-report.md#query-scratch-crash-20261211) · [性能报告](../performance-report-2026-10-30.md#query-scratch-cost-20261211)

## 2026-12-11 · 大报表算排名时少占内存

算排名或累计销量时，报表太大就把一部分记录暂存在磁盘，用到时再读回来。

[使用说明](../MANUAL.md#window-row-work-mem) · [测试结果](../test-report.md#window-row-spill-20261211) · [性能报告](../performance-report-2026-10-30.md#window-row-spill-cost-20261211)

## 2026-12-11 · 算完分类小计就能排名

一条查询就能先算出每类商品的总销量，再按销量给各类商品排名。被筛掉的类别不参与排名。

[使用说明](../MANUAL.md#window-after-grouping) · [测试结果](../test-report.md#grouped-window-20261211) · [性能报告](../performance-report-2026-10-30.md#grouped-window-cost-20261211)

## 2026-12-11 · 金额可以边读边算

如果订单金额用小数保存，报表可以边读边算总额和平均值，不必把每笔金额都留在内存里。把订单和商品连起来查询时也能这样做。要先去掉重复金额时，数据多了可以分批处理。

也修正了零与负小数相加的错误，例如 `0 + (-0.01)` 现在正确得到 `-0.01`。

[使用说明](../MANUAL.md#joined-group-numeric-reductions) · [测试结果](../test-report.md#prepared-numeric-reductions-20261211) · [性能报告](../performance-report-2026-10-30.md#prepared-numeric-reductions-cost-20261211)

## 2026-12-11 · 算整数总和和平均值，不必把每行留到最后

把几张表连起来做统计时，可以边读边算总和与平均值。要先去掉重复的整数时，如果不同的值太多，也可以分批处理。

[使用说明](../MANUAL.md#joined-group-integer-reductions) · [测试结果](../test-report.md#prepared-integer-reductions-20261211) · [性能报告](../performance-report-2026-10-30.md#prepared-integer-reductions-cost-20261211)

## 2026-12-11 · 报表要算的组太多时，可以分批算

把两张表连起来做报表时，如果类别太多，数据库可以把暂时算不下的组放进临时文件，分批读回来算。小报表仍可以直接在内存里算。

[使用说明](../MANUAL.md#joined-group-work-mem) · [测试结果](../test-report.md#composed-group-spill-20261211) · [性能报告](../performance-report-2026-10-30.md#composed-group-spill-cost-20261211)

## 2026-12-11 · 两张表连起来，也能直接算小计

把订单和商品连起来，就能在同一条查询里按商品类别算小计和总计。以前需要先把连接结果单独整理出来再统计。

[使用说明](../MANUAL.md#group-joined-rows) · [测试结果](../test-report.md#composed-grouping-20261211) · [耗时对照](../performance-report-2026-10-30.md#composed-grouping-cost-20261211)

## 2026-12-11 · 可以让重复的小计规则只算一次

一条查询可以组合多套小计规则。要求去掉重复规则时，数据库会在统计之前合并它们。不同规则算出一样的结果，仍各自保留一行。

[使用说明](../MANUAL.md#distinct-grouping-sets) · [测试结果](../test-report.md#distinct-grouping-sets-20261211) · [耗时对照](../performance-report-2026-10-30.md#distinct-grouping-sets-cost-20261211)

## 2026-12-11 · 查一张表，不必反复翻整份父子表关系

数据库会记住未变化的父子表关系，按表查找用得上的子表。增删子表、改名或撤销改动后，会使用新的关系，不继续用旧清单。

[使用说明](../MANUAL.md#inherited-table-lookups) · [测试结果](../test-report.md#inheritance-adjacency-20261211) · [耗时对照](../performance-report-2026-10-30.md#inheritance-adjacency-cost-20261211)

## 2026-12-11 · 查总表时，不再读到别人的临时表

读写一张有子表的共享表时，数据库只纳入当前连接创建的临时子表。异常重启后也会清掉已消失临时表的继承关系，不影响永久表。

[使用说明](../MANUAL.md#session-local-inheritance) · [测试结果](../test-report.md#inherited-session-visibility-20261211) · [耗时对照](../performance-report-2026-10-30.md#inherited-session-visibility-cost-20261211)

## 2026-12-11 · 可以只授予清空指定表的权限

可以只给某人清空整张表的权限，不用同时允许查看、逐行删除或重置自动编号。检查哪些表引用了目标表时，也不再重复查无关表的字段类型。

[使用示例](../MANUAL.md#grant-table-truncate-privilege) · [测试结果](../test-report.md#truncate-privilege-20261211) · [耗时对照](../performance-report-2026-10-30.md#truncate-privilege-cost-20261211)

## 2026-12-11 · 只能给一部分权限时，不必重来

给别人加减权限时，数据库会处理你能改的部分，并提示没有改到的部分。你在某张表上什么权限都没有时，操作仍会被拒绝。

[使用示例](../MANUAL.md#partly-available-table-privileges) · [测试结果](../test-report.md#table-grant-authority-20261211) · [耗时对照](../performance-report-2026-10-30.md#table-grant-authority-cost-20261211)

## 2026-12-11 · 一条命令就能给多人设置多张表的权限

可以一次给多个人设置多张表的查看、修改等权限，也可以一次撤销。数据库会先检查整批设置，遇到不存在的表或角色就不会改动任何权限。

[使用示例](../MANUAL.md#manage-table-privilege-lists) · [测试结果](../test-report.md#table-privilege-lists-20261211) · [耗时对照](../performance-report-2026-10-30.md#table-privilege-lists-cost-20261211)

## 2026-12-11 · 改订单或删订单，也能按包裹清单快速找到目标

用少量清单筛选要改或要删的订单时，可以用新版索引减少读取。没有合适的索引时，仍按原来的方式查找。同时修复了重启时重建清单索引可能导致数据库启动失败的问题。

[使用示例](../MANUAL.md#change-orders-by-record-array) · [测试结果](../test-report.md#record-array-mutation-20261211) · [写入耗时](../performance-report-2026-10-30.md#record-array-mutation-cost-20261211)

## 2026-12-11 · 用多张包裹清单一次查到对应订单

给出几张清单时，数据库按实际内容比较，不再漏掉写法不同、重量相同的订单。新版索引可以把这些查找合在一起做。

[使用说明](../MANUAL.md#find-orders-by-record-array-list) · [测试结果](../test-report.md#record-array-list-20261211) · [查询耗时](../performance-report-2026-10-30.md#record-array-list-cost-20261211)

## 2026-12-11 · 查找并锁定订单，不会因重量写法不同而漏掉

锁定订单时按清单的实际值查找。默认设置下，如果另一笔事务先改了订单，数据库会在等到锁后重新核对。已经删除或不再符合条件的订单不会返回。

[使用说明](../MANUAL.md#lock-order-by-record-array) · [测试结果](../test-report.md#record-array-lock-20261211) · [查询耗时](../performance-report-2026-10-30.md#record-array-lock-cost-20261211)

## 2026-12-11 · 按一张包裹清单查订单，不用逐行找

表里不允许清单重复时，普通查询可以用新版索引定位订单。重量写成 `1.0` 或 `1.00` 都能查到同一张清单。旧索引照常可用，重建后就能用上这项改进。

[查询示例](../MANUAL.md#find-order-by-record-array) · [测试结果](../test-report.md#record-array-point-20261211) · [查询耗时](../performance-report-2026-10-30.md#record-array-point-cost-20261211)

## 2026-12-11 · 保存新清单，不必每次都查整张表

对于符合条件的清单，数据库可以按内容查找重复。在没有其他写入影响结果时，找不到就不用再查整张表。已有的索引可以继续使用，重建对应的索引后就能用上这项改进。

[使用说明](../MANUAL.md#record-array-disk-keys) · [测试结果](../test-report.md#record-array-disk-keys-20261211) · [写入耗时](../performance-report-2026-10-30.md#record-array-disk-keys-cost-20261211)

## 2026-12-11 · 发现重复清单更快

找到可能重复的清单时，数据库先核对那一条。确认内容相同，就直接拒绝写入。这个改动也适用于旧索引。

[使用说明](../MANUAL.md#unique-record-arrays) · [测试结果](../test-report.md#record-array-key-probe-20261211) · [写入耗时](../performance-report-2026-10-30.md#record-array-key-probe-cost-20261211)

## 2026-12-11 · 清单不能重复时，1.0 和 1.00 算同一个重量

两张包裹清单如果只差重量的写法，数据库会拒绝存入重复清单。重建用于防止重复的索引时，也会检查旧数据。

[使用说明](../MANUAL.md#unique-record-arrays) · [测试结果](../test-report.md#stored-record-array-unique-20261211) · [耗时](../performance-report-2026-10-30.md#stored-record-array-unique-cost-20261211)

## 2026-12-11 · 内存较小时，给清单排序比以前快

数据库借用磁盘给清单排序时，不再为每个包裹重复写下重量、备注这些字段的说明。结果顺序不变。

[测试结果](../test-report.md#typed-sort-type-sharing-20261211) · [排序耗时](../performance-report-2026-10-30.md#typed-sort-type-sharing-cost-20261211)

## 2026-12-11 · 给包裹清单排序时，2 公斤排在 10 公斤前面

查询按数字比较重量，不按写法比较。所以两张清单如果只差 `1.0` 和 `1.00` 这两种写法，也会被视为相同。

[使用说明](../MANUAL.md#compare-whole-record-arrays) · [测试结果](../test-report.md#stored-record-array-comparison-20261211) · [查询耗时](../performance-report-2026-10-30.md#stored-record-array-comparison-cost-20261211)

## 2026-12-11 · 给包裹加上重量，照样能按订单编号快速查找

包裹清单里多了一个重量字段，原来用于按订单编号快速查找的索引不用删掉重建。

[使用说明](../MANUAL.md#change-record-fields-with-indexes) · [测试结果](../test-report.md#stored-record-index-dependencies-20261211) · [修改耗时](../performance-report-2026-10-30.md#stored-record-index-dependencies-cost-20261211)

## 2026-12-11 · 程序可以直接读取包裹清单里的数字和空项

如果客户端以二进制格式读取清单，收到的编号还是整数，空项也不会丢，不用再自己从一段文字里拆出来。

[使用说明](../MANUAL.md#read-whole-record-array) · [测试结果](../test-report.md#stored-record-array-binary-20261211) · [查询耗时](../performance-report-2026-10-30.md#stored-record-array-binary-cost-20261211)

## 2026-12-11 · 只用订单编号计算，不必读包裹清单

同一行里既有编号也有清单时，只算 `订单编号 + 1` 不必读清单。给包裹加上重量后，只查第一个包裹，也不必逐个处理其他包裹。

[测试结果](../test-report.md#stored-array-projection-demand-20261211) · [查询耗时](../performance-report-2026-10-30.md#stored-array-projection-demand-cost-20261211)

## 2026-12-11 · 可以给清单里的每一项增删字段

比如给每个包裹加一个重量。旧包裹的重量留空，其他内容不变。删掉备注后再加一个同名备注，也不会带回旧值。

[使用示例](../MANUAL.md#change-record-array-fields) · [测试结果](../test-report.md#stored-record-array-evolution-20261211) · [实际耗时](../performance-report-2026-10-30.md#stored-record-array-evolution-cost-20261211)

## 2026-12-11 · 只查清单里的一项，不再整理其他项

如果清单各项的字段定义没有改过，只取第一个包裹时，数据库会检查清单格式，但不会逐项整理其他包裹的信息。

[使用示例](../MANUAL.md#read-record-array-item) · [测试结果](../test-report.md#array-item-scan-20261211) · [查询耗时](../performance-report-2026-10-30.md#array-item-scan-cost-20261211)

## 2026-12-11 · 整数清单可以改成存更大的数

改完后，原来的数字、顺序和空项都保留。如果改回去时有数字放不下，这次修改会被拒绝，原数据不变。

[使用示例](../MANUAL.md#alter-indexed-array-type) · [测试结果](../test-report.md#indexed-array-rewrite-20261211) · [实际耗时](../performance-report-2026-10-30.md#indexed-array-rewrite-cost-20261211)

## 2026-12-11 · 可以直接查清单里某个包裹的备注

比如只查第一个包裹的备注，不用取回整张清单。如果没有第一个包裹，查询会返回空值。

[使用示例](../MANUAL.md#read-record-array-item) · [测试结果](../test-report.md#stored-record-array-subscript-20261211) · [读取耗时](../performance-report-2026-10-30.md#stored-record-array-subscript-cost-20261211)

## 2026-12-11 · 一列里的细项也能增删

如果一列同时保存包裹和收件人信息，现在可以单独在收件人信息里增删字段。旧记录会保留没删掉的内容，新加的字段则留空。

[使用示例](../MANUAL.md#change-nested-composite) · [测试结果](../test-report.md#stored-composite-nested-20261211) · [读取耗时](../performance-report-2026-10-30.md#stored-composite-nested-cost-20261211)

## 2026-12-10 · 删掉的字段不会带回旧值

比如删掉地址里的「备注」，再加一个同名的「备注」。旧记录里的新备注会留空，其他内容不变。

[使用示例](../MANUAL.md#drop-stored-composite) · [测试结果](../test-report.md#stored-composite-drop-20261210) · [读取耗时](../performance-report-2026-10-30.md#stored-composite-drop-cost-20261210)

## 2026-12-10 · 加字段不用重填旧数据

给订单信息加上「发货时间」时，已有订单不用重填。新字段在旧记录里留空。

[使用示例](../MANUAL.md#append-stored-composite) · [测试结果](../test-report.md#stored-composite-append-20261210) · [读取耗时](../performance-report-2026-10-30.md#stored-composite-append-cost-20261210)

## 2026-12-10 · 可以一次改好多个字段

还没被表使用的一组字段，可以在同一条命令里添加金额、删掉旧备注，并把编号改成能存更大数字的类型。有一项出错，原来的定义不变。

[使用示例](../MANUAL.md#batch-composite-attributes) · [测试结果](../test-report.md#composite-attribute-batch-20261210) · [变更耗时](../performance-report-2026-10-30.md#composite-attribute-batch-cost-20261210)

## 2026-12-10 · 已存入表的数据可以改字段名

给表中一组数据里的字段改名时，已有内容会保留。例如把「备注」改叫「留言」，不需要重填数据。引用它的视图仍可以保留原来的输出列名。

[使用示例](../MANUAL.md#rename-composite-attribute) · [测试结果](../test-report.md#composite-layout-ddl-20261210) · [变更耗时](../performance-report-2026-10-30.md#composite-layout-ddl-cost-20261210)

## 2026-12-10 · 多项信息可以一起从文本读入

可以把商品编号和备注写成 `(7,待发货)` 后一起读入。编号会按数字检查，备注里的空格会保留，没填备注和填空字符串也不会混在一起。

[使用示例](../MANUAL.md#input-composite-text) · [测试结果](../test-report.md#named-record-input-20261210) · [查询耗时](../performance-report-2026-10-30.md#named-record-input-cost-20261210)

## 2026-12-10 · 可以只改备注，不必重写编号

用 `UPDATE … SET info.note = …` 就能只改备注，编号不会变。如果原来整组没填，可以先填备注，其他字段继续留空。

[使用示例](../MANUAL.md#update-composite-field) · [测试结果](../test-report.md#composite-field-update-20261210) · [更新耗时](../performance-report-2026-10-30.md#composite-field-update-cost-20261210)

## 2026-12-10 · 存进一列的编号和备注可以分别读回

把编号和备注写进同一列后，查询还能单独取出编号、比较大小或按整组排序。备注里的空格和反斜杠会保留，没填备注也不会和空字符串混在一起。

[使用示例](../MANUAL.md#store-composite-fields) · [测试结果](../test-report.md#stored-composite-values-20261210) · [查询耗时](../performance-report-2026-10-30.md#stored-composite-read-cost-20261210)

## 2026-12-10 · 成组的数据也能按数字大小排序

把商品编号和备注一起排序时，先比较编号，例如 `2` 排在 `10` 前面。编号相同才比较备注，没填的备注排在已填的后面。

[使用示例](../MANUAL.md#compare-composite-fields) · [测试结果](../test-report.md#composite-comparison-20261210) · [查询耗时](../performance-report-2026-10-30.md#composite-comparison-cost-20261210)

## 2026-12-10 · 查询可以把一组值拆成多列

如果商品编号和备注已经放在一起，可以用 `.*` 把它们拆成两列，也可以加上发货状态组成新的一组，不用逐项重写。

[使用示例](../MANUAL.md#expand-fields-in-values-and-row) · [测试结果](../test-report.md#composite-list-expansion-20261210) · [查询耗时](../performance-report-2026-10-30.md#composite-list-expansion-cost-20261210)

## 2026-12-10 · 把函数返回的一组值显示成多列

把函数调用括起来，再写 `.*`，商品编号和备注就能各占一列。直接用 `ROW(...)` 组合的数据也可以这样展开。

[使用示例](../MANUAL.md#expand-composite-fields) · [测试结果](../test-report.md#composite-expansion-20261210) · [查询耗时](../performance-report-2026-10-30.md#composite-expansion-cost-20261210)

## 2026-12-10 · 直接读取函数返回的一个字段

如果函数同时返回商品编号和备注，把函数调用括起来，再写 `.item_id` 就能只取编号。带空格的字段名可以用双引号括起来。

[使用示例](../MANUAL.md#read-composite-field) · [测试结果](../test-report.md#composite-field-read-20261210) · [查询耗时](../performance-report-2026-10-30.md#composite-field-cost-20261210)

## 2026-12-10 · 把几个值一起传给 SQL 函数

例如，把商品编号 `7` 和备注「已发货」放在一起。用 `ROW(...)` 组合这两项，再转成自己定义的类型。SQL 函数可以一起接收或返回它们。备注没填和备注是空字符串，仍然是两回事。

[使用方法](../MANUAL.md#composite-function-declaration) · [测试结果](../test-report.md#named-row-values-20261210) · [耗时对照](../performance-report-2026-10-30.md#named-row-value-cost-20261210)

## 2026-12-10 · 给一组字段起名，供函数重复使用

用 `CREATE TYPE` 给「商品编号和备注」起名叫「商品信息」。以后写函数时，可以直接声明要接收或返回商品信息，不必再列一遍字段。重启后这些定义仍然有效。

[使用方法](../MANUAL.md#composite-function-declaration) · [测试结果](../test-report.md#composite-type-catalog-20261210) · [耗时对照](../performance-report-2026-10-30.md#composite-type-catalog-cost-20261210)

## 2026-12-10 · 保存时跳过没改过的类型和函数定义

数据库会沿用上次整理好的内容，省去重复工作。另一个连接修改了定义，或文件需要恢复时，数据库仍会检查并处理变化。

[测试结果](../test-report.md#type-routine-images-20261210) · [耗时对照](../performance-report-2026-10-30.md#type-routine-image-cost-20261210)

## 2026-12-10 · 编号没变，就不用重复保存

建表时数据库会分配编号。查询或修改现有数据时，如果编号和文件都没变，就不再重写。建表需要新编号，或恢复时发现文件变了，仍会按原规则保存。

[测试结果](../test-report.md#oid-counter-receipt-20261210) · [文件访问次数与耗时](../performance-report-2026-10-30.md#oid-counter-receipt-cost-20261210)

## 2026-12-10 · 可以只重建指定的索引

指定索引名字即可重建它，其他索引不动。单独重建普通索引时，不用先备份整个数据库。生成新索引期间，其他表可以继续写入。如果是在一笔事务里重建，撤销这笔事务也会撤销重建。

[使用方法](../MANUAL.md#rebuild-one-index) · [换文件时的写入测试](../test-report.md#reindex-publication-writes-20261210) · [故障恢复测试](../test-report.md#standalone-reindex-recovery-20261210) · [性能对照](../performance-report-2026-10-30.md#standalone-reindex-cost-20261210)

## 2026-12-10 · 发现恢复日志损坏，就停止往里写

数据库会保留原来的记录，并报告写入失败。这些记录是意外关机后恢复数据用的。正常写入同一个日志文件时，也少做了一次重复检查。

[故障测试](../test-report.md#wal-tail-stat-checks-20261202) · [文件访问次数和耗时](../performance-report-2026-10-30.md#wal-tail-stat-cost-20261202)

## 2026-12-02 · 一次写入多条记录，少做重复检查

例如一次导入一批订单，如果表没有全文搜索等需要额外维护的索引，就不用每写一笔都检查一遍。用于恢复数据的检查照常进行。

[测试结果](../test-report.md#specialized-index-directory-20261202) · [目录读取次数](../performance-report-2026-10-30.md#specialized-index-directory-cost-20261202)

## 2026-12-02 · 未设置数据同步时，批量新增少做重复检查

比如一次新增一批订单，没有设置数据同步时，不用为每笔订单重复确认这一点。如果另一条连接在写入期间开启同步，数据库仍会重新检查。

[测试结果](../test-report.md#empty-publication-insert-20261202) · [文件访问次数](../performance-report-2026-10-30.md#empty-publication-insert-cost-20261202)

## 2026-12-01 · 批量修改时，减少重复读取索引设置

一次修改多条记录时，可以共用已读取的 Bloom 索引设置。修复了在修改途中创建索引时，旧值可能留在索引里的问题。

[测试结果](../test-report.md#update-bloom-definition-batch-20261201) · [文件访问次数和耗时](../performance-report-2026-10-30.md#update-bloom-definition-cost-20261201)

## 2026-12-01 · 批量删除时，少读几次数据

删除多条存放在一起的记录时，数据库可以把它们一起读出来。如果其他表还引用这些记录，数据库照常检查。

[恢复和外键测试](../test-report.md#delete-shared-page-recovery-20261201) · [读取次数](../performance-report-2026-10-30.md#delete-shared-page-reads-20261201)

## 2026-12-01 · 批量新增或修改后，可一次记录整批变化

可以设定数据库在批量新增或修改后，把整批变化写到记录表。比如一次修改多笔订单时，记录修改前后的数量。

如果删除后又把旧订单写入归档表，归档表也能一次记录整批新增。归档失败时，这次删除和已经写入的归档记录都会撤销。

[使用示例](../MANUAL.md#record-stock-adjustments) · [插入和更新测试](../test-report.md#insert-update-trigger-change-sets-20261201) · [自动归档测试](../test-report.md#nested-insert-trigger-change-set-20261201)

## 2026-12-01 · 批量删除后，可一次保存被删记录

可以设定数据库在批量删除后，把被删记录一起写到归档表。比如归档旧订单时，没填的备注仍是空值，实际填了 `NULL` 字样的备注也会原样保留。

[使用示例](../MANUAL.md#archive-deleted-orders) · [测试结果](../test-report.md#trigger-change-sets-20261201) · [耗时对照](../performance-report-2026-10-30.md#delete-trigger-change-set-cost-20261201)

## 2026-12-01 · 删订单或改订单编号，不再检查无关的表

删除订单或更改它的编号时，数据库会跳过无关的表。订单明细等引用了原编号的表，仍按你设定的规则处理。

[测试结果](../test-report.md#incoming-foreign-key-tables-20261201) · [速度对比](../performance-report-2026-10-30.md#incoming-foreign-key-tables-cost-20261201)

## 2026-12-01 · 删除订单时，能分清没填备注和写了「NULL」

如果你设置了从订单总表删除时只记下没填备注的订单，那么备注里写了 `NULL` 四个字母的订单不会被记下来。

[操作示例](../MANUAL.md#log-deleted-orders-without-notes) · [测试结果](../test-report.md#inherited-delete-trigger-when-20261201) · [耗时对照](../performance-report-2026-10-30.md#inherited-delete-trigger-when-cost-20261201)

## 2026-12-01 · 批量清理旧记录时，可以少写日志

例如，清理一批旧订单时，如果这些订单存放在一起，数据库可以把多次删除合在一笔日志里记。没提交的删除可以撤销，已提交的删除在重启后仍然有效。

[故障和重启测试](../test-report.md#heap-delete-page-batch-20261201) · [日志量和耗时](../performance-report-2026-10-30.md#heap-delete-page-batch-cost-20261201)

## 2026-12-01 · 从总表也能修改或删除子表里的记录

例如，从订单总表发出修改或删除命令，也会处理地区子表中符合条件的订单。只想改总表时，加上 `ONLY`。

[操作示例](../MANUAL.md#update-and-delete-inherited-records) · [测试结果](../test-report.md#inherited-table-writes-20261201) · [耗时对照](../performance-report-2026-10-30.md#inherited-table-write-cost-20261201)

## 2026-12-01 · 只查前几条时，排序少写磁盘

例如，按价格找最便宜的 20 件商品。如果排序需要用磁盘，数据库可以少写一些排在后面的商品。查到的商品和顺序不变。

[查询示例](../MANUAL.md#disk-sort-pages) · [测试结果](../test-report.md#disk-sort-page-prefix) · [读取和写入量](../performance-report-2026-10-30.md#disk-sort-page-prefix-cost)

## 2026-12-01 · 内存不够时，也能对分组统计结果排序

例如，把订单总表和各地区的子表放在一起统计，再给各地区的结果排序。如果内存放不下，数据库会把部分结果暂存到磁盘，再继续排序。

[查询示例](../MANUAL.md#inherited-group-sort-work-mem) · [测试结果](../test-report.md#inherited-group-spill-dec01) · [内存和耗时](../performance-report-2026-10-30.md#inherited-group-spill-cost)

## 2026-12-01 · 可以把各组小计排在总计前面

例如，先列出各地区的订单数，再列一行总计。没填地区的订单也可以单独列出，仍会计入总数。

[查询示例](../MANUAL.md#inherited-order-rollups) · [测试结果](../test-report.md#inherited-rollup-order-dec01) · [排序测试](../performance-report-2026-10-30.md#inherited-rollup-page-cost)

## 2026-12-01 · 每个地区可以用不同的最低订单数

查询可以从另一张表读取各地区的要求。比如两个地区各有两笔订单，要求至少两笔的会显示，要求至少三笔的不会显示。

[查询示例](../MANUAL.md#inherited-group-thresholds) · [测试结果](../test-report.md#inherited-having-subqueries-dec01) · [查询耗时](../performance-report-2026-10-30.md#inherited-having-subquery-cost)

## 2026-12-01 · 查看统计查询实际返回了几个分组

总表和地区表一共存了五笔订单，按地区统计后得到三组。现在可以看到这次查询读了哪些表、用了多少时间、最后返回了几组。

[查询示例](../MANUAL.md#explain-inherited-groups) · [测试结果](../test-report.md#explain-inherited-groups-dec01) · [查询耗时](../performance-report-2026-10-30.md#explain-inherited-groups-cost)

## 2026-12-01 · 统计订单时，也会算上地区表和门店表里的订单

总表、地区表和门店表一共存了五笔订单。按地区统计，两个地区各有两笔，没填地区的一笔单独算。同一张门店表即使归两个地区管理，每笔订单也只算一次。

[查询示例](../MANUAL.md#group-inherited-orders) · [筛选测试](../test-report.md#inherited-having-dec01) · [查询耗时](../performance-report-2026-10-30.md#inherited-having-cost)

## 2026-12-01 · 查同一笔订单时，总表和地区表可以按各自的规则算金额

例如，地区表按当地价格算出 22 元，总表按统一价格算出 12 元。如果写入订单时就把金额存下来，从两张表查到的都是 22 元。

[订单示例](../MANUAL.md#inherited-order-formulas) · [测试结果](../test-report.md#inherited-generation-dec01) · [查询耗时](../performance-report-2026-10-30.md#inherited-generation-cost)

## 2026-12-01 · 把订单总表加入同步名单时，已有的地区表也会加入

如果一张日报表同时属于两个地区，它在名单里只出现一次。以后新建的地区表可以单独加入。[用法示例](../MANUAL.md#publication-inherited-orders) · [复制测试](../test-report.md#publication-inherited-members-dec01) · [性能对照](../performance-report-2026-10-30.md#publication-ordinary-inheritance-cost)

## 2026-11-30 · 查看哪些表、哪些列会同步

查询 `pg_publication_tables` 可以看到哪些表在同步名单里、每张表选了哪些列。把退款表加进名单后，其他连接从事务提交时就能看到它。[查询示例](../MANUAL.md#22-复制与高可用) · [测试结果](../test-report.md#publication-membership-session-visibility)

## 2026-11-30 · 回到保存点时，后来锁住的表会解锁

先查订单，设下保存点，然后写入退款表。用 `ROLLBACK TO` 回到保存点后，其他连接就可以独占退款表。订单表上的锁会保留到事务结束。[表锁测试](../test-report.md#relation-lock-modes-and-savepoints)

## 2026-11-30 · 一条命令就能同时删除父表和子表

如果 `east_orders` 继承了 `orders`，执行 `DROP TABLE orders, east_orders` 就能一起删除这两张表。两个表名也可以交换顺序。[删除测试](../test-report.md#drop-inherited-group)

## 2026-11-30 · 清空多张表时，可以逐张选择是否清空子表

例如，`TRUNCATE ONLY orders, shipments *` 会清空订单表、发货表和发货表的所有子表。订单表的子表会保留原来的记录。 [清空范围测试](../test-report.md#truncate-target-order)

## 2026-11-30 · 直接删除父表时，错误消息会指出哪张子表依赖它

例如，只写 `DROP TABLE orders` 时，如果地区订单表仍然继承订单表，命令会停下来，并在错误消息中给出地区订单表的名字。两张表的数据都还在。 [功能测试](../test-report.md#inheritance-parent-ddl) · [性能测试](../performance-report-2026-10-30.md#inheritance-parent-ddl-cost)

## 2026-11-30 · 清空表前发现重复的父子关系，会保留原数据

如果数据库文件把同一张子表登记了两次，以前清空父表仍可能报告成功。现在会先提示文件损坏，父表和子表里的记录都会保留。[恢复测试](../test-report.md#truncate-inheritance-graph-recovery) · [性能测试](../performance-report-2026-10-30.md#truncate-inheritance-graph-cost)

## 2026-11-30 · 清空 64 行数据的表，两轮测试都更快

清空表前，数据库要备份原数据，以便出错时恢复。现在几个备份文件可以同时写入。在本机磁盘上清空一张 64 行的表，两轮测试分别快了约 23% 和 15%。其他大小的表有快有慢。[查看性能报告](../performance-report-2026-10-30.md#truncate-backup-overlap)

[性能报告](../performance-report-2026-10-30.md#truncate-backup-overlap) · [恢复测试](../test-report.md#truncate-backup-overlap-recovery)

## 2026-11-30 · 清空表时误选了汇总视图，整条命令会停下来

假设订单明细存在表里，每日汇总存在物化视图里。如果在同一条 `TRUNCATE` 命令中写上这两个名字，数据库会指出哪个对象不能清空。订单明细和每日汇总都会保留。

[测试结果](../test-report.md#truncate-table-kinds) · [性能对照](../performance-report-2026-10-30.md#truncate-table-kind-cost)

## 2026-11-30 · 清空订单时，不再误删归档记录

如果订单明细引用了订单，执行 `TRUNCATE orders CASCADE` 也会清空明细。过去，归档表只要继承了明细表的列，就可能被一起清空。现在，没有引用订单的这类归档表会保留原有记录。

[测试结果](../test-report.md#truncate-cascade-inheritance) · [性能对照](../performance-report-2026-10-30.md#truncate-cascade-chain-cost)

## 2026-11-30 · 清空多张表超时，会提示哪张表被锁住

比如同时清空书目表和订单表时，另一个连接锁住了订单表。等待超时后，错误消息会指出订单表，两张表里的数据都还在。

[测试结果](../test-report.md#truncate-locked-group) · [性能对照](../performance-report-2026-10-30.md#truncate-locked-group-cost)

## 2026-11-30 · 同时添加要同步的表，两人的修改都能保留

一人把退款表加入同步名单，另一人同时加入费用表。以前两人都看到成功提示，名单里却可能少一张表。修复后测试了 100 次，每次两张表都在。

[并发与重启测试](../test-report.md#publication-name-writers) · [设置规则的耗时](../performance-report-2026-10-30.md#publication-name-lock-timing)

## 2026-11-30 · 同时修改不同的行，一人撤销不影响另一人保存

两人各改 12 行，一人撤销，另一人保存。旧版偶尔会在撤销时报错。修复后测试了 400 次，撤销的 12 行都恢复了原值，保存的 12 行都保留了新值。

[测试结果](../test-report.md#concurrent-rollback-repair) · [性能对照](../performance-report-2026-10-30.md#concurrent-rollback-timing)

## 2026-11-30 · 一次选 32 张表来同步，设置用时约减半

在内存盘上一次选好东区的 32 张表，两轮测试中，保存这份名单分别用了 4.9 和 5.3 毫秒。旧版分别用了 11.5 和 11.7 毫秒。

[测试结果](../test-report.md#publication-storage-names) · [性能对照](../performance-report-2026-10-30.md#publication-storage-lookup-cost)

## 2026-11-30 · 两张表同名时，可以指定同步哪一张

如果东区和西区都有一张叫 `orders` 的表，可以写 `east.orders` 来同步东区的订单。只写 `orders` 时，数据库会按当前连接的搜索顺序选表。

[测试结果](../test-report.md#publication-qualified-membership) · [设置同步表的耗时](../performance-report-2026-10-30.md#publication-qualified-membership-cost)

## 2026-11-30 · 事务结束后，可以再次使用同一个名字

用 `PREPARE TRANSACTION` 给一笔事务起名后，这个名字会一直保留到提交或撤销。以前，清理旧文件失败会让名字一直被占用。现在下一笔事务可以继续用它。

[测试结果](../test-report.md#prepared-terminal-name-reuse) · [性能对照](../performance-report-2026-10-30.md#prepared-terminal-name-reuse-cost)

## 2026-11-30 · 按订单编号批量更新更快了

订单编号是整数并且有唯一索引时，数据库能更快地找到已有订单。在磁盘上的 1,024 条订单中更新 16 条，两轮用时分别从 63.7 毫秒降到 38.1 毫秒、从 58.5 毫秒降到 47.0 毫秒。

[测试结果](../test-report.md#secondary-index-conflict-hit) · [性能对照](../performance-report-2026-10-30.md#secondary-index-conflict-hit-cost)

## 2026-11-30 · 一次导入多笔新订单更快了

导入订单时可以选择“编号重复就更新”。在内存盘上用这个选项导入 192 笔全新订单，两轮测试分别从 134 毫秒降到 115 毫秒、从 236 毫秒降到 146 毫秒。

[测试结果](../test-report.md#targeted-insert-statement-rollback) · [性能对照](../performance-report-2026-10-30.md#targeted-insert-statement-cost)

## 2026-11-30 · 同步规则多时，写入数据少复制表名

比如只同步订单表，往商品表写入时也要查看同步规则。现在可以直接读取规则里的表名，省去反复复制。

[测试结果](../test-report.md#publication-rule-read) · [性能对照](../performance-report-2026-10-30.md#publication-rule-read-cost)

## 2026-11-30 · 一批记录遇到重复编号时，更新更省时

例如导入一批订单时，可以选择更新已有编号的订单。某一笔需要重试时，数据库只处理这次用到的编号和记录。

[测试结果](../test-report.md#conflict-retry-locks) · [性能对照](../performance-report-2026-10-30.md#conflict-retry-lock-cost)

## 2026-11-30 · 撤销修改时，减少日志写盘次数

如果一次修改把记录挪到了新位置，撤销时可以把两处恢复记录一起写到磁盘。

[测试结果](../test-report.md#paired-undo-wal-validation) · [性能对照](../performance-report-2026-10-30.md#paired-undo-wal-cost)

## 2026-11-30 · 批量添加记录时，减少重复工作

数据库为整批记录统一准备撤销。如果添加到一半出错，已经添加的记录会一起撤销。

[测试结果](../test-report.md#ordinary-batch-insert-rollback) · [性能对照](../performance-report-2026-10-30.md#ordinary-batch-insert-cost)

## 2026-11-29 · 有人在改编号时，想用旧编号要先等

比如订单正从 10 改为 11，另一笔写入想用 10 时会先等。改号保存后可以使用 10，改号撤销后 10 仍归原来的订单。

[测试结果](../test-report.md#primary-key-concurrent-writes) · [性能对照](../performance-report-2026-10-30.md#primary-key-write-scaling-cost)

## 2026-11-29 · 结束待确认的写入时，少读旧日志

日志里积累了很多其他写入时，确认或撤销一笔改动可以从最近的日志查起。

[测试结果](../test-report.md#prepared-wal-tail-validation) · [性能报告](../performance-report-2026-10-30.md#prepared-wal-tail-cost)

## 2026-11-29 · 导入遇到正在修改的工单时，会先等待

按唯一工单编号导入时，如果有人正在修改这张工单，导入会等对方完成，再用最新内容决定是否更新。

[测试结果](../test-report.md#upsert-current-unique-row) · [性能报告](../performance-report-2026-10-30.md#upsert-current-unique-row-cost)

## 2026-11-29 · 一批导入可以发现重复修改的订单

如果一批数据里两条记录都想修改同一张订单，数据库会指出这次冲突，并撤销整批修改。

[测试结果](../test-report.md#reject-duplicate-updates-one-statement) · [性能报告](../performance-report-2026-10-30.md#repeated-import-update-cost)

## 2026-11-29 · 撤销一批改动时，减少重复写盘

一起撤销多笔订单的修改时，数据库会集中写盘。重启后仍能读到修改前的订单。

[测试结果](../test-report.md#rollback-batched-table-sync) · [性能报告](../performance-report-2026-10-30.md#rollback-batched-table-sync-cost)

## 2026-11-29 · 同时提交和撤销同一笔改动时，只会成功一次

一个连接要求提交，另一个同时要求撤销。数据库只处理其中一个请求，避免双方都收到成功提示。

[测试结果](../test-report.md#prepared-name-decisions) · [性能报告](../performance-report-2026-10-30.md#prepared-name-decision-cost)

## 2026-11-29 · 修复保存后读回最小整数时的错误

现在保存编号 `-9223372036854775808` 并立即读回时，返回值与写入值一致。

[测试结果](../test-report.md#signed-integer-unique-tests) · [性能报告](../performance-report-2026-10-30.md#signed-integer-unique-cost)

## 2026-11-29 · 重启后，导入仍会等待尚未确认的编号

一条记录还在等待确认时，即使服务器重启，导入也会等这个编号有结果。对方确认保存，导入就跳过这条。对方撤销，导入就能使用这个编号。

[测试结果](../test-report.md#prepared-waiting-writers-tests) · [性能报告](../performance-report-2026-10-30.md#prepared-waiting-writers-cost)

## 2026-11-29 · 导入时可以跳过重复编号

选择跳过重复编号后，如果有人正在保存同一编号，导入会先等对方完成。对方保存成功就跳过这条，对方撤销就照常导入。

[使用例子](../MANUAL.md#skip-duplicate-work-order-codes) · [测试结果](../test-report.md#targeted-conflict-ignore-tests) · [性能报告](../performance-report-2026-10-30.md#targeted-conflict-ignore-cost)

## 2026-11-29 · 两张工单同时填同一个编号，只能保存一张

如果工单编号不能重复，甲给一张工单填了 30，还没确认保存，乙也给另一张工单填了 30，数据库会让乙先等。甲确认保存，乙就会收到重复编号提示。甲撤销，乙就能用 30。

[测试结果](../test-report.md#immediate-unique-concurrency-tests) · [性能报告](../performance-report-2026-10-30.md#immediate-unique-concurrency-cost)

## 2026-11-29 · 一次改多张工单的编号，少做重复检查

一次修改多张工单的编号时，数据库会记住已经查过的信息。一项修改 96 张工单编号的本机测试中，用时少了约七成。

[测试结果](../test-report.md#unique-page-status-tests) · [性能报告](../performance-report-2026-10-30.md#unique-page-status-cost)

## 2026-11-29 · 工单改号后，原来的编号可以接着用

一张工单正从 10 改成 11，另一张想用 10，数据库会先等改号完成。改号保存后，另一张就能用 10。改号撤销时，10 仍归原来的工单。

[测试结果](../test-report.md#unique-reuse-concurrent) · [性能报告](../performance-report-2026-10-30.md#unique-reuse-concurrent-cost)

## 2026-11-29 · 两张工单可以直接对调编号

修改时可以把工单 1 和工单 2 的编号一次对调。把编号检查设在这次修改结束时，数据库就会根据对调后的结果判断有没有重复。

[SQL 示例](../MANUAL.md#swap-work-order-codes) · [测试结果](../test-report.md#deferrable-unique-statements) · [性能报告](../performance-report-2026-10-30.md#deferrable-unique-cost)

## 2026-11-29 · 同时改多个配送区编号，保存更快了

一次更改多个配送区的编号并更新对应订单时，数据库可以一起核对旧编号，省去逐个查表的时间。

[测试结果](../test-report.md#deferred-parent-batch-tests) · [性能报告](../performance-report-2026-10-30.md#deferred-parent-batch-cost)

## 2026-11-29 · 批量更改订单的配送区，保存更快了

多笔订单换到已有的配送区时，数据库能直接找到对应的记录，省去反复查整张表的时间。

[测试结果](../test-report.md#deferred-key-index-checks) · [性能报告](../performance-report-2026-10-30.md#deferred-key-index-cost)

## 2026-11-29 · 可以一起改配送区编号和使用它的订单

把检查设为保存时进行，就能先改配送区编号，再改订单。如果保存时还有订单用了旧编号，这次修改会全部撤销。

[SQL 示例](../MANUAL.md#change-delivery-zone-code) · [测试结果](../test-report.md#deferred-parent-keys) · [性能报告](../performance-report-2026-10-30.md#deferred-parent-keys-cost)

## 2026-11-29 · 改公式后，订单里的商品编号仍要有效

如果修改商品编号的公式，数据库会检查算出的编号是否存在于商品表中。编号找不到时会报错，并保留原来的公式和数据。

[SQL 示例](../MANUAL.md#change-generated-product-code) · [测试结果](../test-report.md#foreign-key-generation-expression) · [性能报告](../performance-report-2026-10-30.md#foreign-key-generation-expression-cost)

## 2026-11-29 · 重算旧数据前，备份可以少读一遍文件

改公式需要重算旧数据时，数据库先备份。有些文件现在可以边复制边检查，省去再读一遍。

[测试结果](../test-report.md#transaction-backup-nested-file-tests) · [性能报告](../performance-report-2026-10-30.md#transaction-backup-nested-file-cost)

## 2026-11-29 · 单独改查询时用的公式或默认值更快了

例如，单独改一列在查询时用的折扣公式，或改新订单默认填的数量，只需备份这次修改涉及的文件。

[测试结果](../test-report.md#column-definition-autocommit-tests) · [性能报告](../performance-report-2026-10-30.md#column-definition-autocommit-cost)

## 2026-11-29 · 可以修改已有表里的计算公式

例如，把金额公式改成打九折，已保存的金额也会重新计算。取消公式后，已有金额会保留，以后可以手工填写。

[SQL 示例](../MANUAL.md#replace-order-formula) · [测试结果](../test-report.md#replace-generation-expression) · [性能报告](../performance-report-2026-10-30.md#replace-generation-expression-cost)

## 2026-11-29 · 公式里的列名拼错，建表时就会报错

例如，用单价乘数量算金额时，如果拼错了数量这一列的名字，建表或加列时就会指出来。

[SQL 示例](../MANUAL.md#order-formula) · [测试结果](../test-report.md#generated-formula-checks) · [性能报告](../performance-report-2026-10-30.md#generated-formula-cost)

## 2026-11-29 · 填小时数，查工时会自动换算成分钟

新建工时表时，可以设一列用公式换算。填 2 小时，数据库默认在查询时算出 120 分钟。如果希望在写入时就算好并保存分钟数，可以在列定义末尾加上 `STORED`。

[SQL 示例](../MANUAL.md#generated-minutes) · [测试结果](../test-report.md#generated-kind) · [性能报告](../performance-report-2026-10-30.md#generated-kind-cost)

## 2026-11-29 · 没填工时的班次可以排在最后

列出每个部门的班次时，现在可以把没填工时的放在最后。两个班次工时相同，还可以按编号排序。

[SQL 示例](../MANUAL.md#department-shifts) · [测试结果](../test-report.md#shift-order-range) · [性能报告](../performance-report-2026-10-30.md#shift-order-range-cost)

## 2026-11-29 · 修复工时报表漏算班次的问题

一个班次填了 2 小时，换算成分钟就是 120。以前统计超过 60 分钟的班次时可能漏掉这一班，现在会计入所在部门。

[SQL 示例](../MANUAL.md#department-filter) · [测试结果](../test-report.md#group-filter-values) · [性能报告](../performance-report-2026-10-30.md#group-filter-cost)

## 2026-11-29 · 按部门合计工时，能区分零工时和未填工时

一个部门填了 0 小时，合计就是 0 分钟。如果整个部门都没填，合计结果会留空。

[SQL 示例](../MANUAL.md#department-minutes) · [测试结果](../test-report.md#grouped-input-read) · [性能报告](../performance-report-2026-10-30.md#grouped-input-read-cost)

## 2026-11-29 · 列名里有加号，也能正确分组

如果工时表有一列叫“早班+晚班”，现在可以按这列的值统计班次数。以前数据库有时会把列名里的加号当成加法。

[SQL 示例](../MANUAL.md#shift-hour-groups) · [测试结果](../test-report.md#grouped-column-identities) · [性能报告](../performance-report-2026-10-30.md#grouped-column-cost)

## 2026-11-29 · 按部门汇总时，除以零会提示错误

按每小时完成的件数给记录排序时，如果工时为零，查询会报错。以前分组汇总时可能漏报。先排除零工时记录，就能算出各部门的结果。

[SQL 示例](../MANUAL.md#department-checks) · [测试结果](../test-report.md#grouped-order-checks) · [性能报告](../performance-report-2026-10-30.md#grouped-order-cost)

## 2026-11-29 · 可以只查出有导出权限的账号

如果应用用数字记录权限，过去查“谁可以导出”可能会列出整张表。现在只返回带有导出标记的账号。

[SQL 示例](../MANUAL.md#export-access) · [测试结果](../test-report.md#integer-bitwise-checks) · [性能报告](../performance-report-2026-10-30.md#integer-bitwise-cost)

## 2026-11-29 · 用字符编码写入的表情能原样读回

应用把表情写成字符编码时，数据库能还原原文。例如，保存「雪😀」后，查出来的仍是「雪😀」。编码写错时会收到错误提示。

[SQL 示例](../MANUAL.md#unicode-order-note) · [测试结果](../test-report.md#unicode-escape-checks) · [性能报告](../performance-report-2026-10-30.md#unicode-escape-cost)

## 2026-11-29 · 分两行写的文字会完整保存

在 SQL 里把单引号括起来的“待”和“发货”分两行写，现在能保存为“待发货”。以前查询可能只读到“待”。

[操作示例](../MANUAL.md#continued-order-note) · [测试结果](../test-report.md#continued-text-checks) · [性能报告](../performance-report-2026-10-30.md#continued-text-cost)

## 2026-11-29 · 可以暂停记录订单表的改动

暂停后，新订单仍会保存。恢复记录时可以选择只看新增订单，暂停期间的订单不会出现在这份记录里。

[操作示例](../MANUAL.md#pause-publication) · [测试结果](../test-report.md#publication-action-checks) · [性能报告](../performance-report-2026-10-30.md#directory-write-cost)

## 2026-11-29 · 把一批日志编号复制到另一张表更快了

在有 52 张表的测试库中，一次复制 512 条日志的编号。两轮测试分别从 329 毫秒缩短到 218 毫秒、从 331 毫秒缩短到 235 毫秒。

[操作示例](../MANUAL.md#copy-log-rows) · [测试结果](../test-report.md#publication-action-checks) · [性能报告](../performance-report-2026-10-30.md#directory-write-cost)

## 2026-11-29 · 往大表里插入新记录时，找空位更快了

模拟一张只有末尾附近能放下新记录的大表时，找到空位从约 52 微秒缩短到 2 微秒。把整批数据写完的时间还取决于写法，有的测试更快，有的更慢。

[操作示例](../MANUAL.md#reuse-heap-space) · [测试结果](../test-report.md#map-search-checks) · [性能报告](../performance-report-2026-10-30.md#map-search-cost)

## 2026-11-29 · 按编号查前 512 条记录更快了

在有 1,120 条日志的表上，按编号取前 512 条，两轮本机磁盘测试都少用了约一成的时间。只取第一条时，用时基本相同。

[查询示例](../MANUAL.md#first-rows-by-id) · [测试结果](../test-report.md#integer-index-page-rows) · [性能报告](../performance-report-2026-10-30.md#integer-index-page-cost)

## 2026-11-29 · 修复了重启后显示“提交成功”却丢失修改的问题

有些应用会先让数据库准备好一笔修改，稍后再确认提交。过去，服务器如果在中途重启，最后可能显示提交成功，数据却还是原样。现在重连后确认提交，就能查到新记录，已删除的记录也会消失。

[查询示例](../MANUAL.md#decide-prepared) · [测试结果](../test-report.md#prepared-crash-rows) · [性能报告](../performance-report-2026-10-30.md#prepared-redo-cost)

## 2026-11-29 · 把日志条数写进汇总表更快了

统计 1,120 条访问记录，再把总数写进另一张表，两轮本机测试都少用了约三分之一的时间。

[查询示例](../MANUAL.md#scan-count-summary) · [测试结果](../test-report.md#scan-status-test) · [性能报告](../performance-report-2026-10-30.md#scan-status-cost)

## 2026-11-29 · 统计总记录数和填了 IP 地址的记录数更快了

一张访问日志表有 1,120 条记录。两轮本机测试中，查总数的时间都缩短了约四成。只统计填了 IP 地址的记录也更快。

[查询示例](../MANUAL.md#count-filled-columns) · [测试结果](../test-report.md#mixed-column-count-20261129) · [性能报告](../performance-report-2026-10-30.md#mixed-column-count-cost-20261129)

## 2026-11-29 · 一次导出上千条 IP 地址记录更快了

在本机按编号导出 1,120 条地址记录，两轮测试中，客户端收齐结果的时间都从约 29 毫秒缩短到约 18 毫秒。

[查询示例](../MANUAL.md#receive-query-rows) · [测试结果](../test-report.md#data-row-delivery-20261129) · [性能报告](../performance-report-2026-10-30.md#data-row-cost-20261129)

## 2026-11-29 · 导出 IP 地址时，可以指定用数据库自带的转换函数

现在写 `text(address)` 就能把地址导出为 `192.0.2.7/32` 这样的文字。如果项目里也有自己写的 `text` 函数，写 `pg_catalog.text(address)` 就能明确选用数据库自带的版本。

[查询示例](../MANUAL.md#text-function-address) · [测试结果](../test-report.md#text-function-address-20261129) · [性能报告](../performance-report-2026-10-30.md#text-function-cost-20261129)

## 2026-11-29 · IP 地址转成文字后，末尾的 /32 和 /128 也会显示

例如，直接查询会看到 `192.0.2.7`，用 `address::text` 导出会得到 `192.0.2.7/32`。IPv6 主机地址会带上 `/128`。如果保存的是 `192.0.2.7/24`，导出时也会保留 `/24`。

[查询示例](../MANUAL.md#network-address-text) · [测试结果](../test-report.md#network-address-text-20261129) · [性能报告](../performance-report-2026-10-30.md#network-address-text-cost-20261129)

## 2026-11-29 · 用大于号给订单排序时，编号最大的排在前面

用 `ORDER BY id USING >` 查询时，现在会从最大的订单号往回读。在有 1,536 笔订单的测试表里，取编号最大的 12 笔只读了 12 笔。

[查询示例](../MANUAL.md#reverse-order-status) · [测试结果](../test-report.md#reverse-order-status-20261129) · [性能报告](../performance-report-2026-10-30.md#reverse-order-status-cost-20261129)

## 2026-11-29 · 订单可以按「待发货 → 已发货 → 已签收」排序

建表前按发货顺序定义这三个状态，查询时就能用 `ORDER BY stage` 先列出待发货的订单，再列出已发货和已签收的订单。

[查询示例](../MANUAL.md#sort-order-status) · [测试结果](../test-report.md#sort-order-status-20261129) · [性能报告](../performance-report-2026-10-30.md#sort-order-status-cost-20261129)

## 2026-11-29 · 修好了部分客户端写不进订单状态的问题

有些客户端以前保存“已发货”会提示“不支持参数类型”。现在用这些客户端也能保存，拼错状态时仍会收到错误提示。

[客户端示例](../MANUAL.md#send-order-status) · [测试结果](../test-report.md#send-order-status-20261129) · [性能报告](../performance-report-2026-10-30.md#send-order-status-cost-20261129)

## 2026-11-29 · 订单没填发货状态时，可以显示计划状态

例如，一笔订单只填了计划状态“待发货”，另一笔填了实际状态“已发货”。现在一条查询就能分别显示这两个状态。

[查询示例](../MANUAL.md#fallback-order-status) · [测试结果](../test-report.md#fallback-order-status-20261129) · [性能报告](../performance-report-2026-10-30.md#fallback-order-status-cost-20261129)

## 2026-11-29 · 把订单状态传给同名函数时，不再误报“找不到函数”

两个函数都叫 `label`，一个处理必填状态，另一个处理普通状态。现在即使两列都填了“完成”，数据库也会按列的类型调用对应的函数。

[查询示例](../MANUAL.md#order-status-functions) · [测试结果](../test-report.md#order-status-functions-20261129) · [性能报告](../performance-report-2026-10-30.md#order-status-functions-cost-20261129)

## 2026-11-29 · 汇总订单状态时，查最早和最晚的环节更快了

状态按“排队、处理中、完成”这样的先后顺序排列。在 512 笔订单、48 种状态的本机测试中，一次查出排在最前和最后的状态，耗时从约 80 毫秒降到约 12 毫秒。

[查询示例](../MANUAL.md#delivery-stage-order) · [测试结果](../test-report.md#delivery-stage-order-20261129) · [性能报告](../performance-report-2026-10-30.md#delivery-stage-order-cost-20261129)

## 2026-11-28 · 查最小和最大的订单号，只需读两笔订单

在 4,096 笔订单的测试中，旧版要读完全部订单。新版沿着按订单号排列的索引，各读一端就能找到两个号码。

[查询示例](../MANUAL.md#order-number-range) · [测试结果](../test-report.md#order-number-range-20261128) · [性能报告](../performance-report-2026-10-30.md#order-number-range-cost-20261128)

## 2026-11-28 · 修正了平均价被算成 0 元的问题

三笔订单分别是 2 元、2 元和 10 元。按价格从高到低排列，每种价格只算一次，平均价应是 6 元。旧版在这种查询里会返回 0 元。

[查询示例](../MANUAL.md#ordered-prices) · [测试结果](../test-report.md#ordered-prices-20261128) · [性能报告](../performance-report-2026-10-30.md#ordered-prices-cost-20261128)

## 2026-11-28 · 统计订单里有多少种商品更快了

数完 1,000 条订单明细里的 500 种商品，两次本机磁盘测试都从半秒以上缩短到 0.15 秒以内。

[查询示例](../MANUAL.md#distinct-products) · [测试结果](../test-report.md#distinct-products-20261128) · [性能报告](../performance-report-2026-10-30.md#distinct-products-cost-20261128)

## 2026-11-28 · 用订单号查一笔订单更快了

给订单号建好索引后，用 `item-0017` 这样的编号查订单，只需读取匹配的那一行。在有 2,048 笔订单的表里，两轮本机磁盘测试从 28–29 毫秒缩短到约 7 毫秒。

[查询示例](../MANUAL.md#text-order-code) · [测试结果](../test-report.md#text-order-code-20261128) · [性能报告](../performance-report-2026-10-30.md#text-order-code-cost-20261128)

## 2026-11-28 · 合计前 17 笔订单时，只读这 17 笔

测试表有 2,048 笔订单，按整数订单号建了主键。按编号选出前 17 笔并合计数量，两轮本机磁盘测试从 21–22 毫秒缩短到约 5 毫秒。

[SQL 示例](../MANUAL.md#aggregate-key-filter) · [测试结果](../test-report.md#aggregate-key-filter-20261128) · [性能报告](../performance-report-2026-10-30.md#aggregate-key-cost-20261128)

## 2026-11-28 · 把一列整数加起来，耗时约减半

用 `SUM` 把一列整数加起来，本机两轮磁盘测试中，合计 2,048 行从 29–37 毫秒缩短到 15–17 毫秒。

[用 SQL 合计订单数量](../MANUAL.md#sum-integer-quantities) · [测试结果](../test-report.md#integer-sum-20261128) · [性能报告](../performance-report-2026-10-30.md#integer-sum-cost-20261128)

## 2026-11-28 · 把订单总数设为默认值，建表时会报错

订单数量可以默认填 1。要统计一共有多少笔订单，建表后用 `SELECT COUNT(*) FROM orders`。

[SQL 示例](../MANUAL.md#default-function-scope) · [测试结果](../test-report.md#default-functions-20261128) · [实际耗时](../performance-report-2026-10-30.md#default-function-cost-20261128)

## 2026-11-28 · 给表加列时，跳过已有的列更快了

用 `ADD COLUMN IF NOT EXISTS` 添加已有的列，会保留它原来的默认值。本机两轮磁盘测试中，跳过这一列从 61–93 毫秒缩短到 7–12 毫秒。

[SQL 示例](../MANUAL.md#skip-existing-column) · [性能报告](../performance-report-2026-10-30.md#skip-existing-column-cost-20261128)

## 2026-11-28 · 建表时会提示默认值不能引用同一行的其他列

要让订单金额自动等于数量乘以单价，可以把金额设为计算列。这样插入 3 件、单价 7 元的订单时，金额会自动填入 21 元。

[订单示例](../MANUAL.md#column-default-inputs) · [测试报告](../test-report.md#column-default-rules-20261128) · [建表耗时](../performance-report-2026-10-30.md#column-default-ddl-cost-20261128)

## 2026-11-28 · 在有几百列的表里，用默认值插入一行更快了

在一张有 512 列的表里，每列都用算式 3 + 4 填入默认值。本机磁盘测试中，插入一行从 366–379 毫秒降到了 35–38 毫秒。

[使用示例](../MANUAL.md#expression-defaults) · [算式默认值耗时](../performance-report-2026-10-30.md#expression-default-cost-20261128) · [固定默认值耗时](../performance-report-2026-10-30.md#literal-default-cost-20261128)

## 2026-11-28 · 名为“*”的列也能用来计算和检查数据

如果一列的名字就是星号，现在可以给它加上双引号，写 `"*"+1`。这一列填 7，计算列就会存入 8。也可以写 `CHECK ("*" > 0)`，阻止写入零或负数。

[使用示例](../MANUAL.md#expression-defaults) · [测试报告](../test-report.md#expression-inputs-20261128)

## 2026-11-28 · 删掉最后一列，表里的行还在

一张表原来有两行，删掉最后一列后，再插入一行，`COUNT(*)` 就会数出三行。这些行也可以删除，或在提交前用 `ROLLBACK` 撤销删除。

[使用示例](../MANUAL.md#zero-column-writes) · [测试报告](../test-report.md#zero-column-writes-20261128) · [性能报告](../performance-report-2026-10-30.md#zero-column-write-cost-20261128)

## 2026-11-28 · 许多列都用默认值时，插入一行更快了

在一张有 512 列、每列默认值都是 7 的表里插入一行，本机两轮测试中，旧版用了 353 到 382 毫秒，新版约 29 毫秒。只有一列时，两版耗时接近。

[使用示例](../MANUAL.md#literal-column-defaults) · [测试报告](../test-report.md#literal-default-rows-20261128) · [性能报告](../performance-report-2026-10-30.md#literal-default-cost-20261128)

## 2026-11-28 · 删掉一列，其他列保留原来的编号

订单表的第 2 列是“备注”，第 3 列是“金额”。删掉“备注”，“金额”仍是第 3 列。以后再添加“备注”，它会排在第 4 列。

[SQL 示例](../MANUAL.md#dropped-column-numbers) · [测试报告](../test-report.md#dropped-columns-20261128) · [性能报告](../performance-report-2026-10-30.md#dropped-columns-cost-20261128)

## 2026-11-28 · 查询订单时，可以在所有列后面加上计算结果

用 `o.*` 取出订单的全部列，再附上一列保留两位小数的金额。结果会按你写的顺序显示。

[查询示例](../MANUAL.md#table-star-results) · [测试报告](../test-report.md#table-star-20261128) · [性能报告](../performance-report-2026-10-30.md#table-star-cost-20261128)

## 2026-11-28 · 执行查询前，可以查看金额会保留几位小数

在 `psql` 里写好查询，先别加分号，另起一行输入 `\gdesc`。如果金额列显示 `numeric(5,2)`，就表示它保留两位小数。

[使用方法](../MANUAL.md#numeric-result-digits) · [测试报告](../test-report.md#table-cast-20261128) · [性能报告](../performance-report-2026-10-30.md#table-cast-cost-20261128)

## 2026-11-28 · 一条查询里算 24 次绝对值，快了约 1 毫秒

这条查询把整数 `-7` 写了 24 次，分别求绝对值。在本机磁盘上测了两轮，新版耗时分别为 22.7 和 23.2 毫秒。

[测试报告](../test-report.md#input-types-20261128) · [性能报告](../performance-report-2026-10-30.md#input-type-cost-20261128)

## 2026-11-28 · 更新数据前，可以先查看结果有哪些列

例如，一条更新语句会返回订单号和新数量。现在，客户端在执行前就能读到这两列的名称和类型，即使没有订单符合条件也一样。

[使用方法](../MANUAL.md#describe-write-results) · [测试报告](../test-report.md#returning-describe-20261128) · [性能报告](../performance-report-2026-10-30.md#returning-describe-cost-20261128)

## 2026-11-28 · 按清单批量更新或删除数据更快了

按店铺和订单号，从 2,048 笔订单中更新清单指定的 32 笔。两轮本机磁盘测试中，旧版需要约 0.4 秒，新版只需 23 到 34 毫秒。

[使用方法](../MANUAL.md#write-by-primary-key) · [测试报告](../test-report.md#joined-source-key-20261128) · [性能报告](../performance-report-2026-10-30.md#joined-source-key-cost-20261128)

## 2026-11-28 · 删除时，能更快确认订单不存在

用一张 8 条记录的清单核对 2,048 笔订单。按店铺和订单号删除时，如果找不到指定订单，数据库约 2.9 毫秒就能返回，旧版需要约 127 毫秒。

[使用方法](../MANUAL.md#write-by-primary-key) · [测试报告](../test-report.md#joined-composite-miss-20261128) · [性能报告](../performance-report-2026-10-30.md#joined-composite-miss-cost-20261128)

## 2026-11-28 · 用修正清单改一笔订单的数量更快了

给出店铺和订单号，就能按清单里的修正值调整这笔订单的数量。在有 2,048 笔订单的测试中，耗时从约 0.2 秒降到 3.6 毫秒。

[使用方法](../MANUAL.md#write-by-primary-key) · [测试报告](../test-report.md#joined-composite-mutation-20261128) · [性能报告](../performance-report-2026-10-30.md#joined-composite-mutation-cost-20261128)

## 2026-11-28 · 只修改仍待处理的订单更快了

按店铺和订单号修改数量时，可以要求订单仍处于待处理状态。在有 2,048 笔订单的测试中，这次更新从约 27 至 29 毫秒缩短到 3.1 毫秒。

[使用方法](../MANUAL.md#write-by-primary-key) · [测试报告](../test-report.md#composite-mutation-filter-20261128) · [性能报告](../performance-report-2026-10-30.md#composite-mutation-filter-cost-20261128)

## 2026-11-28 · 一次修改一段连续编号的订单

一条语句可以先准备数据，再批量修改订单。测试表里有 2,048 笔订单，修改其中第 21 到 28 号的耗时从约 70 至 75 毫秒降到 14 毫秒。

[使用方法](../MANUAL.md#write-by-primary-key) · [测试报告](../test-report.md#bound-mutation-key-20261128) · [性能报告](../performance-report-2026-10-30.md#bound-mutation-key-cost-20261128)

## 2026-11-28 · 可以单独查看查询总耗时

查订单时，可以只看整条查询花了多久，并保留各步骤的行数。

[使用方法](../MANUAL.md#explain-summary) · [测试报告](../test-report.md#explain-summary-20261128) · [性能报告](../performance-report-2026-10-30.md#explain-summary-cost-20261128)

## 2026-11-28 · 关掉计时也能查看查询行数

例如，查未发货的订单时，关掉计时后仍能看到每一步处理了多少行。

[使用方法](../MANUAL.md#explain-timing) · [测试报告](../test-report.md#explain-timing-20261128) · [性能报告](../performance-report-2026-10-30.md#explain-timing-cost-20261128)

## 2026-11-28 · 可以查看一份清单实际读了几行

例如，跳过清单的第一行再取一行，报告会显示读了两行、返回一行。

[使用方法](../MANUAL.md#explain-values) · [测试报告](../test-report.md#explain-values-20261128) · [性能报告](../performance-report-2026-10-30.md#explain-values-cost-20261128)

## 2026-11-28 · 从长清单里取第一行更快了

在一次 2,048 行的测试中，只取第一行的典型耗时从约 0.30 秒降到 0.19 秒。

[使用方法](../MANUAL.md#literal-values-limit) · [测试报告](../test-report.md#literal-values-limit-20261128) · [性能报告](../performance-report-2026-10-30.md#literal-values-limit-cost-20261128)

## 2026-11-28 · 直接列出一大批名称更快了

例如，把许多商品名直接写在一条 `VALUES` 语句里，返回整份清单所需的时间更短了。

[使用方法](../MANUAL.md#standalone-values) · [测试报告](../test-report.md#values-text-literals-20261128) · [性能报告](../performance-report-2026-10-30.md#values-text-literals-cost-20261128)

## 2026-11-28 · 可以把直接列出的数据标为只读

例如，用 `VALUES` 列出几项库存数量时，可以在句尾加 `FOR READ ONLY`，说明这条语句只用于读取。

[使用方法](../MANUAL.md#values-functions-and-locking) · [测试报告](../test-report.md#values-placement-20261128) · [性能报告](../performance-report-2026-10-30.md#values-placement-cost-20261128)

## 2026-11-28 · 直接写出的数据可以包含数组

例如，用一条 `VALUES` 语句返回商品编号和各仓库的库存数量。

[使用方法](../MANUAL.md#standalone-values) · [测试报告](../test-report.md#standalone-values-20261128) · [性能报告](../performance-report-2026-10-30.md#standalone-values-cost-20261128)

## 2026-11-28 · 按名称排序更快了

在一组测试中，把 2,048 行文字排好序，耗时从约 0.52 秒降到 0.05 秒。

[测试报告](../test-report.md#text-sort-comparison-20261128) · [性能报告](../performance-report-2026-10-30.md#text-sort-comparison-cost-20261128)

## 2026-11-28 · 合并清单时，可以指定名称的排列方式

例如，合并两份商品清单时，可以让大写字母开头的名称排在前面，先显示 `Zebra`，再显示 `apple`。

[使用方法](../MANUAL.md#set-collation) · [测试报告](../test-report.md#set-collation-20261128) · [性能报告](../performance-report-2026-10-30.md#set-collation-cost-20261128)

## 2026-11-28 · 可以从合并后的清单里找记录

例如，先合并两个仓库的库存，再按商品编号查它在各仓库的库存。

[使用方法](../MANUAL.md#derived-set-query) · [测试报告](../test-report.md#derived-set-query-20261128) · [性能报告](../performance-report-2026-10-30.md#derived-set-query-cost-20261128)

## 2026-11-28 · 可以先从两组里各挑一条记录，再合并

例如，先从两个仓库各找出库存最多的一件商品，再合并结果。

[使用方法](../MANUAL.md#parenthesized-subquery) · [测试报告](../test-report.md#parenthesized-subquery-20261128) · [性能报告](../performance-report-2026-10-30.md#parenthesized-subquery-cost-20261128)

## 2026-11-28 · 可以同时比较一条记录里的两个编号

例如，把商品编号和仓库编号一起与查出来的一条记录比较。查到多条记录时会报错。

[使用方法](../MANUAL.md#row-subquery) · [测试报告](../test-report.md#direct-row-subquery-20261128) · [性能报告](../performance-report-2026-10-30.md#direct-row-subquery-cost-20261128)

## 2026-11-28 · 按多个编号一起查找更快

测试中，按商品编号和仓库编号一起查找时，如果匹配项在表的最后一行，或者没有匹配项，查询都更快了。

[测试报告](../test-report.md#prepared-integer-comparison-20261128) · [性能报告](../performance-report-2026-10-30.md#prepared-integer-comparison-cost-20261128)

## 2026-11-28 · 可以用多个字段一起查找

例如，用商品编号和仓库编号一起查，只有两个编号都对得上才算匹配。

[使用方法](../MANUAL.md#row-subquery) · [测试报告](../test-report.md#row-subquery-20261128) · [性能报告](../performance-report-2026-10-30.md#row-subquery-cost-20261128)

## 2026-11-28 · 可以用 TABLE 检查表里有没有记录

用 `EXISTS (TABLE stock)` 可以判断库存表里有没有数据。也能用 `TABLE` 查看之前保存的查询结果。

[使用方法](../MANUAL.md#table-query) · [测试报告](../test-report.md#table-query-expressions-20261128) · [性能报告](../performance-report-2026-10-30.md#table-query-expressions-cost-20261128)

## 2026-11-28 · 一条命令查看整张表

输入 `TABLE stock;` 就能查看库存表里的数据。

[使用方法](../MANUAL.md#table-query) · [测试报告](../test-report.md#table-query-root-20261128) · [性能报告](../performance-report-2026-10-30.md#table-query-root-cost-20261128)

## 2026-11-28 · 给表加列时，备份可以更快

给订单表加一列前，数据库可以同时备份多个文件。操作失败时，备份可用来恢复数据。

[测试报告](../test-report.md#ddl-backup-parallel-20261128) · [性能报告](../performance-report-2026-10-30.md#ddl-backup-parallel-cost-20261128)

## 2026-11-28 · 可以保存一份当时的库存

可以把库存表里的数据另存一份，留着以后查。库存变动后，可以手动刷新这份副本。

[使用方法](../MANUAL.md#materialized-view) · [测试报告](../test-report.md#matview-table-query-20261128) · [性能报告](../performance-report-2026-10-30.md#matview-table-query-cost-20261128)

## 2026-11-28 · 重复运行统计脚本时，可以保留已有结果

用 `CREATE MATERIALIZED VIEW IF NOT EXISTS` 保存一份销售统计。如果这份统计已经存在，再运行脚本时会保留已有数据。

[使用方法](../MANUAL.md#materialized-view) · [测试报告](../test-report.md#matview-ddl-preflight-20261128) · [性能报告](../performance-report-2026-10-30.md#matview-ddl-preflight-cost-20261128)

## 2026-11-28 · 重新生成统计时，省去逐行读取表结构

例如重新生成一份库存统计时，数据库可以在写入整批数据时沿用已读取的列信息，省去逐行重复读取。

[使用方法](../MANUAL.md#materialized-view) · [测试报告](../test-report.md#matview-write-metadata-20261128) · [性能报告](../performance-report-2026-10-30.md#matview-write-metadata-cost-20261128)

## 2026-11-28 · 重新保存查询结果时，整批写入共用一份备份

例如重新汇总订单金额时，数据库会备份更新前的数据。如果写入失败，可以用这份备份恢复原来的结果。

[使用方法](../MANUAL.md#materialized-view) · [测试报告](../test-report.md#matview-populate-20261128) · [性能报告](../performance-report-2026-10-30.md#matview-populate-cost-20261128)

## 2026-11-28 · 可以保存查询算出的金额

比如每天保存一份订单金额，等底表更新后再刷新这份结果。

[使用方法](../MANUAL.md#materialized-view) · [测试报告](../test-report.md#matview-projection-20261128) · [性能报告](../performance-report-2026-10-30.md#matview-projection-cost-20261128)

## 2026-11-28 · 同步库存时，可以直接读取补货视图

比如先建一个只显示已确认补货单的视图，以后每次同步都可以直接使用它。

[使用方法](../MANUAL.md#merge) · [测试报告](../test-report.md#merge-view-source-20261128) · [性能报告](../performance-report-2026-10-30.md#merge-view-source-cost-20261128)

## 2026-11-28 · 合并后，可以一次取回来源的所有列

例如同步库存时，可以在结果里同时看到补货单的编号、数量和备注。

`RETURNING *` 现在会先列出来源，再列出目标。如果只需要目标列，可以写 `RETURNING t.*`，其中 `t` 是目标表的别名。

[使用方法](../MANUAL.md#merge) · [测试报告](../test-report.md#merge-returning-star-20261128) · [性能报告](../performance-report-2026-10-30.md#merge-returning-star-cost-20261128)

## 2026-11-28 · 按编号合并时，可以跳过无关记录的正文

即使没有编号索引，数据库也能先读编号，只展开可能匹配的记录里的长文本。

[使用方法](../MANUAL.md#merge) · [测试报告](../test-report.md#merge-heap-filter-20261128) · [性能报告](../performance-report-2026-10-30.md#merge-heap-filter-cost-20261128)

## 2026-11-28 · 按编号合并少量记录时，可以用普通索引查找

例如给仓库表里几件商品补库存，有编号索引时，可以直接找出这几件商品的记录。

[使用方法](../MANUAL.md#merge) · [测试报告](../test-report.md#merge-secondary-keys-20261128) · [性能报告](../performance-report-2026-10-30.md#merge-secondary-keys-cost-20261128)

## 2026-11-28 · 内容相同的两条记录可以分别更新

批量更新时，即使两条记录的商品、数量和备注都相同，也能给它们各自分配编号。

[使用方法](../MANUAL.md#merge) · [测试报告](../test-report.md#merge-unkeyed-target-20261128) · [性能报告](../performance-report-2026-10-30.md#merge-unkeyed-target-cost-20261128)

## 2026-11-28 · 同时修改同一件商品时，会核对最新库存

如果一次库存同步要等另一笔修改提交，就会按提交后的库存决定是更新、删除还是跳过这条记录。

[使用方法](../MANUAL.md#merge) · [测试报告](../test-report.md#merge-lock-recheck-20261128) · [性能报告](../performance-report-2026-10-30.md#merge-lock-recheck-cost-20261128)

## 2026-11-28 · 可以从另一张表取值，一次更新多列

例如从补货单查到商品的数量和备注，就能一起写进库存表。

[使用方法](../MANUAL.md#merge) · [测试报告](../test-report.md#merge-assignment-query-20261128) · [性能报告](../performance-report-2026-10-30.md#merge-assignment-query-cost-20261128)

## 2026-11-28 · 交换两列的值只需写一次更新

例如把可用库存和预留库存的数量互换，两列都会使用对方原来的数量。

[使用方法](../MANUAL.md#merge) · [测试报告](../test-report.md#merge-row-assignment-20261128) · [性能报告](../performance-report-2026-10-30.md#merge-row-assignment-cost-20261128)

## 2026-11-28 · 同步库存时，可以恢复默认数量

可以把已有商品的库存数量改回表里设好的默认值，省去在同步命令里再写一遍数量。

[使用方法](../MANUAL.md#merge) · [测试报告](../test-report.md#merge-update-default-20261128) · [性能报告](../performance-report-2026-10-30.md#merge-update-default-cost-20261128)

## 2026-11-28 · 同步库存时，可以自动给新商品编号

用一条 `MERGE` 命令同步库存时，数据库可以给新增商品自动编号，也可以按表的设置填上默认数量。

[使用方法](../MANUAL.md#merge) · [测试报告](../test-report.md#merge-insert-actions-20261128) · [性能报告](../performance-report-2026-10-30.md#merge-insert-actions-cost-20261128)

## 2026-11-28 · 按编号同步库存，少改几件更快

如果表用商品编号来唯一识别每件商品（也就是主键），数据库可以直接找到要改的商品，省去扫描整张表的时间。

[使用方法](../MANUAL.md#merge) · [测试报告](../test-report.md#merge-primary-key-20261128) · [性能报告](../performance-report-2026-10-30.md#merge-primary-key-cost-20261128)

## 2026-11-28 · 零星更新库存时，少做几次整表统计

连续同步几笔库存变动时，数据库会累计已经保存的改动，达到设定数量后才自动更新用来选择查询方式的统计信息。

[使用方法](../MANUAL.md#merge) · [测试报告](../test-report.md#merge-auto-analyze-20261128) · [性能报告](../performance-report-2026-10-30.md#merge-auto-analyze-cost-20261128)

## 2026-11-28 · 合并前，可以先挑出要处理的数据

比如只想把已确认的入库单合并到库存表，可以在同一条命令里先筛出这些单据，再更新或新增库存记录。

[使用方法](../MANUAL.md#merge) · [测试报告](../test-report.md#merge-select-20261128) · [性能报告](../performance-report-2026-10-30.md#merge-select-cost-20261128)

## 2026-11-27 · 按编号合并数据更快

比如批量更新库存时，数据库可以先找出整数编号相同的商品，再检查其他条件，减少逐条比较的次数。

[使用方法](../MANUAL.md#merge) · [测试报告](../test-report.md#merge-integer-candidates-20261127) · [性能报告](../performance-report-2026-10-30.md#merge-integer-candidate-cost-20261127)

## 2026-11-27 · 几笔库存变动可以直接写进一条命令

把商品编号和新数量直接写进 `MERGE` 命令，就能更新已有商品，也能添加新商品。

[使用方法](../MANUAL.md#merge) · [测试报告](../test-report.md#merge-values-20261127) · [性能报告](../performance-report-2026-10-30.md#merge-values-cost-20261127)

## 2026-11-27 · 一次写入多行数据更快

比如一次导入多笔订单时，数据库可以共用已经读到的表结构，同时照常检查每笔订单并补上默认值。

[使用方法](../MANUAL.md#插入) · [测试报告](../test-report.md#batch-insert-schema-20261127) · [性能报告](../performance-report-2026-10-30.md#batch-insert-schema-cost-20261127)

## 2026-11-27 · 新增记录时，少访问一次数据页

例如新增一笔订单，数据库选好存放位置后，先把完整记录写进恢复日志，再更新数据页。日志写入失败时，原数据页保留原样。

[使用方法](../MANUAL.md#插入时如何找空位) · [测试报告](../test-report.md#heap-tuple-insert-20261127) · [性能报告](../performance-report-2026-10-30.md#heap-tuple-insert-cost-20261127)

## 2026-11-27 · 修改一条记录时，可以少写一份日志

比如修改订单金额。如果修改前后的记录存放在同一个数据页，数据库只需在日志里记一次这页的变化。

[测试报告](../test-report.md#same-page-update-wal-20261127) · [性能报告](../performance-report-2026-10-30.md#same-page-update-wal-cost-20261127)

## 2026-11-27 · 给文章加阅读量时，可以跳过正文

如果只给阅读量加一，并且只取回新的阅读量，数据库可以跳过读取和重写长正文。

[使用方法](../MANUAL.md#更新) · [测试报告](../test-report.md#projected-update-toast-20261127) · [性能报告](../performance-report-2026-10-30.md#projected-update-toast-cost-20261127)

## 2026-11-27 · 读取长正文时，减少重复查找

长正文会分成小块保存。读回正文时，数据库可以复用已经读到的索引信息。

[测试报告](../test-report.md#btree-shared-nodes-20261127) · [性能报告](../performance-report-2026-10-30.md#btree-shared-node-cost-20261127)

## 2026-11-27 · 取回更新结果时，少读一次长正文

例如，增加文章阅读量并同时取回新计数时，数据库可以直接使用已经读过的正文。

[使用方法](../MANUAL.md#更新) · [测试报告](../test-report.md#toast-update-result-20261127) · [性能报告](../performance-report-2026-10-30.md#toast-update-result-cost-20261127)

## 2026-11-27 · 只改阅读量时，长正文不用重写

例如，给文章的阅读量加一时，数据库可以保留原来的正文，减少写入的数据量。

[使用方法](../MANUAL.md#更新) · [测试报告](../test-report.md#toast-update-reuse-20261127) · [性能报告](../performance-report-2026-10-30.md#toast-update-reuse-cost-20261127)

## 2026-11-27 · 一列可以存下更多日期或数值区间

例如，可以把更多活动的起止日期存到同一列，再按日期查询或排序。

[使用方法](../MANUAL.md#给一组区间排序) · [测试报告](../test-report.md#range-array-storage-20261127) · [性能报告](../performance-report-2026-10-30.md#range-array-storage-cost-20261127)

## 2026-11-27 · 可以给一组日期范围或数值范围排序

先按起点排，起点相同时再按终点排。比如一组活动日期，可以按各自的开始日期排好。

[使用方法](../MANUAL.md#给一组区间排序) · [测试报告](../test-report.md#array-range-sort-20261127) · [性能报告](../performance-report-2026-10-30.md#array-range-sort-cost-20261127)

## 2026-11-27 · 可以给数组里的值排序

一组数字或文字可以从小到大排，也可以倒着排。空值可以放在最前面或最后面。

[使用方法](../MANUAL.md#给数组里的值排序) · [测试报告](../test-report.md#array-sort-20261127) · [性能报告](../performance-report-2026-10-30.md#array-sort-cost-20261127)

## 2026-11-27 · 可以用同一个值填满数组

指定数组的长度，就能一次生成一组相同的数值、文字或空值。只想知道有多少个位置时，数据库可以直接计算个数。

[使用方法](../MANUAL.md#用同一个值填满数组) · [测试报告](../test-report.md#array-fill-count-20261127) · [性能报告](../performance-report-2026-10-30.md#array-fill-count-cost-20261127)

## 2026-11-27 · 可以一次保存多个日志位置

一列就能存下一组日志位置。可以留下空位，也可以指定从哪个下标开始编号。

[使用方法](../MANUAL.md#保存一组日志位置) · [测试报告](../test-report.md#wal-position-array-20261127) · [性能报告](../performance-report-2026-10-30.md#wal-position-array-cost-20261127)

## 2026-11-27 · 名称太长时，不会截断半个汉字

把文字转成名称时，如果超过长度限制，数据库会在完整字符处截断。应用程序也可以一次传入多个名称。

[使用方法](../MANUAL.md#把文字转换为名称) · [测试报告](../test-report.md#name-input-20261127) · [性能报告](../performance-report-2026-10-30.md#name-input-cost-20261127)

## 2026-11-27 · 同一个日志位置会显示成同一种写法

日志位置用来标记日志写到了哪里。把它转成文字显示时，`00/f` 和 `0/F` 都会显示为 `0/F`。

[使用方法](../MANUAL.md#在日志位置和文字之间转换) · [测试报告](../test-report.md#wal-position-cast-20261127) · [性能报告](../performance-report-2026-10-30.md#wal-position-cast-cost-20261127)

## 2026-11-27 · 接收长小数时会保留末尾的零

应用程序现在可以传入以前会报错的长小数。比如传入 `12345678901234567890.4500`，末尾的两个零也会保留。

[使用方法](../MANUAL.md#数字的几种写法) · [测试报告](../test-report.md#numeric-binary-wire-20261127) · [性能报告](../performance-report-2026-10-30.md#numeric-binary-wire-cost-20261127)

## 2026-11-27 · 可以用下划线分隔数字

写 SQL 或导入数值时，`1_000` 会按 1000 读取。也可以用十六进制写法，例如 `0x20` 等于 32。

[使用方法](../MANUAL.md#数字的几种写法) · [测试报告](../test-report.md#numeric-spelling-20261127) · [性能报告](../performance-report-2026-10-30.md#numeric-input-cost-20261127)

## 2026-11-27 · 可以按字节计算日志位置

用 SQL 可以算出两个日志位置相差多少字节，也可以从一个位置向前或向后移动指定字节数。

[使用方法](../MANUAL.md#按字节计算日志位置) · [测试报告](../test-report.md#wal-position-arithmetic-20261127) · [性能报告](../performance-report-2026-10-30.md#wal-position-arithmetic-cost-20261127)

## 2026-11-27 · 可以查看日志已保存到磁盘的位置

用 SQL 就能分别查看日志写到了哪里，以及哪部分已经确认保存到磁盘。

[使用方法](../MANUAL.md#查看日志位置) · [测试报告](../test-report.md#wal-flush-position-20261127) · [性能报告](../performance-report-2026-10-30.md#wal-flush-position-cost-20261127)

## 2026-11-27 · 启动时少读一遍日志

数据库启动时会检查日志是否完整，并记下最后一条记录，方便接着写入。现在读一遍就能完成这两件事。

[测试报告](../test-report.md#wal-tail-scan-20261127) · [性能报告](../performance-report-2026-10-30.md#wal-tail-scan-cost-20261127)

## 2026-11-27 · 意外退出后，重启更快了

重启恢复数据时，数据库会接着读已经打开的日志文件，减少反复打开文件的时间。

[测试报告](../test-report.md#wal-recovery-reader-20261127) · [性能报告](../performance-report-2026-10-30.md#wal-recovery-reader-cost-20261127)

## 2026-11-27 · 保存和读取修改记录时少一步

数据库读写日志时可以直接指定位置，把原来分两步做的事合成一步。

[测试报告](../test-report.md#wal-positioned-io-20261127) · [性能报告](../performance-report-2026-10-30.md#wal-positioned-io-cost-20261127)

## 2026-11-27 · 批量导入数据更快了

例如一次导入多笔订单时，数据库会记住数据要写到哪里，省去反复查找的时间。

[测试报告](../test-report.md#physical-relation-path-20261127) · [性能报告](../performance-report-2026-10-30.md#physical-relation-path-cost-20261127)

## 2026-11-27 · 写错的日志位置会被拒绝

把日志位置填成 `bad` 时，数据库会报错。批量导入时也会检查每一行，可以选择跳过格式写错的行。

[使用方法](../MANUAL.md#保存日志位置时的输入规则) · [测试报告](../test-report.md#wal-position-write-20261127) · [性能报告](../performance-report-2026-10-30.md#wal-position-write-cost-20261127)

## 2026-11-27 · 同一个日志位置可以合并统计

两条记录的日志位置即使分别写成 `0/F` 和 `0/f`，也可以归到一组。只想列出不同的位置时，这两种写法只会显示一次。

[使用方法](../MANUAL.md#按日志位置去重和统计) · [测试报告](../test-report.md#wal-position-grouping-20261127) · [性能报告](../performance-report-2026-10-30.md#wal-position-grouping-cost-20261127)

## 2026-11-27 · 可以查找某个日志位置前后的记录

例如，想看某次导入结束后保存的记录，可以按当时记下的日志位置筛查。查找 `0/F` 时，写成 `0/f` 或 `0000/F` 的记录也能找到。

[使用方法](../MANUAL.md#按日志位置查记录) · [测试报告](../test-report.md#wal-position-filter-20261127) · [性能报告](../performance-report-2026-10-30.md#wal-position-filter-cost-20261127)

## 2026-11-27 · 可以按日志的写入顺序排列记录

按日志位置从早到晚排列时，`0/F` 会排在 `0/10` 前面。同一位置有几种写法时，也会排在一起。

[使用方法](../MANUAL.md#按日志位置排序) · [测试报告](../test-report.md#wal-position-sort-20261127) · [性能报告](../performance-report-2026-10-30.md#wal-position-sort-cost-20261127)

## 2026-11-27 · 自己写的 SQL 函数也能处理日志位置

例如，可以写个函数，传入上次记下的位置，算出这段时间写了多少日志。函数也可以把当前的位置返回，供下次比较。

[使用方法](../MANUAL.md#查看日志位置) · [测试报告](../test-report.md#wal-routine-types-20261127) · [性能报告](../performance-report-2026-10-30.md#wal-routine-types-cost-20261127)

## 2026-11-27 · 计算日志写入量更快了

根据两个位置计算写入量时，数据库现在会少做一些重复检查。

[测试报告](../test-report.md#wal-difference-input-20261127) · [性能报告](../performance-report-2026-10-30.md#wal-difference-input-cost-20261127)

## 2026-11-27 · 可以用 SQL 查看日志写到了哪里

比如在批量导入前后各查一次，就能算出这次导入写了多少字节的日志。

[使用方法](../MANUAL.md#查看日志位置) · [测试报告](../test-report.md#wal-position-20261127) · [性能报告](../performance-report-2026-10-30.md#wal-position-cost-20261127)

## 2026-11-27 · 意外退出后，数据库重启得更快了

如果退出前的写入都已提交，重启时会少读两遍日志。

[测试报告](../test-report.md#skip-repeated-replay-20261127) · [性能报告](../performance-report-2026-10-30.md#skip-repeated-replay-cost-20261127)

## 2026-11-27 · 批量写入占用的日志空间更少了

例如，批量添加订单时，数据库可以跳过数据文件里的空白，少写一些恢复时用的日志。

[测试报告](../test-report.md#zero-gap-heap-wal-20261127) · [性能报告](../performance-report-2026-10-30.md#zero-gap-heap-wal-cost-20261127)

## 2026-11-27 · 批量添加或修改记录时少做重复检查

例如，批量添加订单时，数据库会复用已经读过的表结构。

[测试报告](../test-report.md#wal-relation-metadata-20261127) · [性能报告](../performance-report-2026-10-30.md#wal-relation-metadata-cost-20261127)

## 2026-11-27 · 读写数据时，检查数据是否损坏更快了

数据库读取表里的数据、写入修改记录时，检查数据是否损坏所花的时间更少。原有数据库可以直接打开。

[测试报告](../test-report.md#page-and-wal-checksums-20261127) · [性能报告](../performance-report-2026-10-30.md#page-and-wal-checksum-cost-20261127)

## 2026-11-27 · 连续写入大表更快了

例如批量添加订单时，数据库会记住哪里已经放不下新记录，下一笔订单可以直接跳过这些位置。

[测试报告](../test-report.md#observed-heap-space-20261127) · [性能报告](../performance-report-2026-10-30.md#observed-heap-space-cost-20261127)

## 2026-11-27 · 大表清理后，插入和更新更快了

清理订单表腾出空间后，添加或修改订单时可以优先使用这些空位，少花时间寻找写入位置。

[测试报告](../test-report.md#direct-reclaimed-page-write-20261127) · [性能报告](../performance-report-2026-10-30.md#direct-reclaimed-page-cost-20261127)

## 2026-11-27 · 清理表后，重启也能读到新写入的数据

插入或更新复用 `VACUUM` 腾出的空间时，数据库会先把这块空间从空闲清单里取出，避免新数据写进去后，重启却打不开这张表。

[测试报告](../test-report.md#heap-page-reclaim-20261127) · [性能报告](../performance-report-2026-10-30.md#heap-page-reclaim-cost-20261127)

## 2026-11-26 · 一笔事务里连续修改订单更快了

例如，先改一笔订单，再按编号批量更新或删除时，即使要扫描整张表，数据库也能先检查编号，只对符合范围的订单检查其余条件。

[用法](../MANUAL.md#按整数主键更新或删除) · [测试报告](../test-report.md#heap-range-mutations-20261126) · [性能报告](../performance-report-2026-10-30.md#heap-range-mutation-cost-20261126)

## 2026-11-26 · 按编号和状态批量处理订单更快了

例如，要更新编号 300 到 308 中待处理的订单，数据库可以先找到这段订单，再检查哪些尚未处理。删除时也可以这样筛选。

[用法](../MANUAL.md#按整数主键更新或删除) · [测试报告](../test-report.md#filtered-key-mutations-20261126) · [性能报告](../performance-report-2026-10-30.md#filtered-key-mutation-cost-20261126)

## 2026-11-26 · 按一段编号批量更新或删除更快了

例如，要删除编号 42 到 49 的订单，数据库可以直接找到这几笔。

[用法](../MANUAL.md#按整数主键更新或删除) · [测试报告](../test-report.md#key-range-mutations-20261126) · [性能报告](../performance-report-2026-10-30.md#key-range-mutation-cost-20261126)

## 2026-11-26 · 表多时，查询可以更快返回列名

例如，查订单报表时，数据库只准备这次查询用到的表的列名和数据类型。

[测试报告](../test-report.md#bound-column-metadata-20261126) · [性能报告](../performance-report-2026-10-30.md#bound-column-metadata-cost-20261126)

## 2026-11-26 · 客户端能显示报表的列名了

用 psql 查看多层报表时，可以看到每列的名称和数据类型。即使没有符合条件的记录，也能查看列说明。

[测试报告](../test-report.md#nested-view-columns-20261126) · [性能报告](../performance-report-2026-10-30.md#nested-view-column-cost-20261126)

## 2026-11-26 · 查多层报表时少占内存

例如，一份订单报表来自另一份报表时，数据库可以逐条传递记录，省去在每一步留一份副本的开销。排序或多次使用同一批记录时，仍会保留需要的数据。

[用法](../MANUAL.md#9-视图与物化视图) · [测试报告](../test-report.md#forward-view-inputs-20261126) · [性能报告](../performance-report-2026-10-30.md#forward-view-input-cost-20261126)

## 2026-11-26 · 查上千个订单号也能少读数据

例如，要查 1,000 个连续的订单号，如果这些订单集中存放，数据库可以只读取表里相关的记录。

如果订单散落在表的大部分位置，或内存设置容不下这次读取，数据库会按原来的方式扫描表。

[用法](../MANUAL.md#9-视图与物化视图) · [测试报告](../test-report.md#view-wide-key-ranges-20261126) · [性能报告](../performance-report-2026-10-30.md#view-wide-key-range-cost-20261126)

## 2026-11-26 · 按一小段订单号查报表更快了

例如，查订单号 100 到 115 时，数据库可以先找到这批订单，再按报表上的条件筛选。

也可以一次查两段分开的编号。查询涉及大量记录时，数据库仍可选择顺序读取原表。

[用法](../MANUAL.md#9-视图与物化视图) · [测试报告](../test-report.md#view-primary-key-ranges-20261126) · [性能报告](../performance-report-2026-10-30.md#view-primary-key-range-cost-20261126)

## 2026-11-26 · 从多层报表按编号找记录更快了

例如，按订单号查一笔订单时，数据库可以用原表的索引找到它，再确认它是否该出现在报表里。

即使报表给订单号换了名字，也可以用这个方法查找。查询计划会显示经过的报表和实际读取的记录数。

[用法](../MANUAL.md#9-视图与物化视图) · [测试报告](../test-report.md#indexed-view-reads-20261126) · [性能报告](../performance-report-2026-10-30.md#indexed-view-read-cost-20261126)

## 2026-11-26 · 部分报表打开得更快了

例如，查看按条件筛出的订单时，数据库可以直接返回结果，省去先把结果另外存一遍的步骤。

如果要修改或删除的数据一条都没找到，而且这次提交也没有其他改动，数据库可以少写一次日志。

[测试报告](../test-report.md#view-read-and-empty-writes-20261126) · [性能报告](../performance-report-2026-10-30.md#view-read-and-empty-write-cost-20261126)

## 2026-11-26 · 可以按报表算出的金额修改订单

例如，可以找出总价超过 100 元的订单，修改数量后立即看到新的总价。

删除订单时也可以按总价筛选。修改订单时，可以用 SQL 的 `RETURNING` 查看修改前后的总价。

[用法](../MANUAL.md#9-视图与物化视图) · [测试报告](../test-report.md#computed-view-writes-20261126) · [性能报告](../performance-report-2026-10-30.md#computed-view-write-cost-20261126)

## 2026-11-26 · 汇总报表只能查看

例如，按月统计销量的报表只供查询。试图在报表里添加、修改或删除记录时，数据库会拒绝操作，保留原始数据。

只显示前几条记录、去掉重复项或计算排名的视图也只供查询。部分普通视图仍然可以用来改数据，数据库会按视图里的条件挑出要修改的记录。

[测试报告](../test-report.md#read-only-view-writes-20261126) · [性能报告](../performance-report-2026-10-30.md#read-only-view-write-cost-20261126)

## 2026-11-26 · 已有视图可以拒绝不符合条件的数据

例如，一个视图只显示有库存的商品。开启检查后，通过这个视图把库存改成零就会报错。这项检查也可以关闭。

视图的列名和注释会保留，依赖它的查询也可以继续使用。

[用法](../MANUAL.md#9-视图与物化视图) · [测试报告](../test-report.md#alter-view-check-option-20261126) · [性能报告](../performance-report-2026-10-30.md#alter-view-check-option-cost-20261126)

## 2026-11-26 · 撤销部分数据修改时少写一次磁盘

修改前后的数据存放在磁盘同一页时，撤销修改只需写回这页一次。

这也适用于被视图拒绝的更新，以及用 `ROLLBACK TO SAVEPOINT` 撤销的更新。

[测试报告](../test-report.md#same-page-update-undo-20261126) · [性能报告](../performance-report-2026-10-30.md#same-page-update-undo-cost-20261126)

## 2026-11-26 · 通过视图写入时可以检查新数据

例如，只显示正数的视图开启检查后，会拒绝把零或负数写进去。

一次插入或修改多行时，只要有一行检查失败，这条命令写入的行就会全部撤销。

[用法](../MANUAL.md#9-视图与物化视图) · [测试报告](../test-report.md#view-check-option-20261126) · [性能报告](../performance-report-2026-10-30.md#view-check-option-cost-20261126)

## 2026-11-26 · 可以给视图的列改名了

例如，可以把报表视图里的 `qty` 改成 `quantity`。原表和引用它的其他视图保留各自的列名。

通过受支持的单表视图，仍然可以用新列名修改原来的数据。

[用法](../MANUAL.md#9-视图与物化视图) · [测试报告](../test-report.md#alter-view-rename-column-20261126) · [性能报告](../performance-report-2026-10-30.md#alter-view-rename-column-cost-20261126)

## 2026-11-26 · 表的列改名后，还能通过视图改数据

例如，订单表的 `qty` 改名后，通过原有的单表视图写入 `qty`，值仍会存到原来对应的那一列。

修改和删除也会遵守视图原来筛选数据的条件。

[用法](../MANUAL.md#9-视图与物化视图) · [测试报告](../test-report.md#writable-view-projection-20261126) · [性能报告](../performance-report-2026-10-30.md#writable-view-projection-cost-20261126)

## 2026-11-26 · 表的列改名后，已有报表还能查

例如，把订单表的 `qty` 改成 `quantity` 后，通过已有视图做的报表仍可用 `qty` 查询。

这次修复也覆盖视图中按同名列连接的常见写法，以及在子查询或 `WITH` 中用 `SELECT *` 读取所有列的写法。

[用法](../MANUAL.md#9-视图与物化视图) · [测试报告](../test-report.md#rename-view-star-and-join-20261126) · [性能报告](../performance-report-2026-10-30.md#rename-view-star-and-join-cost-20261126)

## 2026-11-26 · 保存视图的说明更快了

在测试中，给视图保存一条说明比上一版快了约 7 到 12 毫秒。

这个范围来自同一磁盘测试的三轮中位耗时，测试库里另外建了 64 张空表。

[测试报告](../test-report.md#undo-stage-sync-20261126) · [性能报告](../performance-report-2026-10-30.md#undo-stage-sync-cost-20261126)

## 2026-11-26 · 给视图改名、换位置更快了

例如，单独把视图从 `sales.monthly` 移到 `archive.monthly` 时，只需要备份这次改动涉及的文件。

在额外建了 64 张空表的磁盘测试中，单独移动视图的中位耗时从 532–644 毫秒降到 67–90 毫秒。

[测试报告](../test-report.md#alter-view-file-undo-20261126) · [性能报告](../performance-report-2026-10-30.md#alter-view-file-undo-cost-20261126)

## 2026-11-26 · 可以给视图换个位置

可以把 `sales.monthly` 移到 `archive.monthly`。视图仍然使用原来的数据表，依赖它的查询也能继续运行。

[用法](../MANUAL.md#9-视图与物化视图) · [测试报告](../test-report.md#alter-view-set-schema-20261126) · [性能报告](../performance-report-2026-10-30.md#alter-view-set-schema-cost-20261126)

## 2026-11-26 · 可以给视图改名

用 `ALTER VIEW` 改名后，依赖这个视图的查询仍能运行，原有注释也会保留。

[用法](../MANUAL.md#9-视图与物化视图) · [测试报告](../test-report.md#alter-view-rename-20261126) · [性能报告](../performance-report-2026-10-30.md#alter-view-rename-cost-20261126)

## 2026-11-26 · 改表时少读一遍备份文件

在额外建了 128 张表的磁盘测试中，改表名的时间从约 1.8 秒缩短到约 1.1 秒。

[测试报告](../test-report.md#transaction-backup-copy-20261126) · [性能报告](../performance-report-2026-10-30.md#transaction-backup-copy-cost-20261126)

## 2026-11-26 · 修改表时可以跳过不存在的表

用 `ALTER TABLE IF EXISTS` 给表加列、删列或改名时，如果表不存在，数据库会提示并跳过。

在已经开始的事务里，跳过这条命令也省去了一次全库备份。

[用法](../MANUAL.md#修改表) · [测试报告](../test-report.md#alter-if-exists-20261126) · [性能报告](../performance-report-2026-10-30.md#alter-if-exists-cost-20261126)

## 2026-11-26 · 改表名时更快发现重名

在额外建了 32 张表的磁盘测试中，发现表名已被占用的时间从约 2 秒缩短到约 40 毫秒。

[用法](../MANUAL.md#修改表) · [测试报告](../test-report.md#rename-name-checks-20261126) · [性能报告](../performance-report-2026-10-30.md#rename-name-checks-cost-20261126)

## 2026-11-26 · 磁盘上的表改名更快

在额外建了 128 张表的磁盘测试中，改一张表名的时间从约 3.6 秒缩短到约 1.8 秒。

[测试报告](../test-report.md#backup-file-sync-20261126) · [性能报告](../performance-report-2026-10-30.md#backup-file-sync-cost-20261126)

## 2026-11-26 · 库里表多时，改表名更快

在内存文件系统上，测试库多了 512 张表后，改一张表名的耗时从约 360–530 毫秒降到约 290–330 毫秒。

[测试报告](../test-report.md#table-rename-caches-20261126) · [性能报告](../performance-report-2026-10-30.md#table-rename-caches-cost-20261126)

## 2026-11-26 · 库里表多时，开始事务更快

在额外建了 512 张表的测试库里，开始事务从约 3 毫秒降到不到 1 毫秒。

[测试报告](../test-report.md#relation-publication-20261126) · [性能报告](../performance-report-2026-10-30.md#relation-publication-cost-20261126)

## 2026-11-26 · 库里列多时，按主键查一行更快

在额外建了 4,096 列、只给目标表写了一条注释的测试库里，按主键查一行从约 8 毫秒降到约 4.5 毫秒。

[测试报告](../test-report.md#attribute-publication-20261126) · [性能报告](../performance-report-2026-10-30.md#attribute-publication-cost-20261126)

## 2026-11-26 · 列注释多时，按主键查一行更快

在额外写了 4,096 条列注释的测试库里，按主键查一行从约 26 毫秒降到约 8.4 毫秒。

[测试报告](../test-report.md#description-publication-20261126) · [性能报告](../performance-report-2026-10-30.md#description-publication-cost-20261126)

## 2026-11-26 · 按编号统计注释时少读数据

统计一段编号内的注释时，数据库可以直接找到这一段记录。额外写入 4,096 条列注释的测试中，整条查询从约 24.8 毫秒缩短到约 24.2 毫秒。

[测试报告](../test-report.md#description-range-20261126) · [性能报告](../performance-report-2026-10-30.md#description-range-cost-20261126)

## 2026-11-26 · 同时统计表和列的注释更快

在额外写入 1,024 条列注释的测试库里，一次查询分别统计表注释、列注释和总数，用时从约 50 毫秒缩短到约 7.7 毫秒。

[测试报告](../test-report.md#description-count-20261126) · [性能报告](../performance-report-2026-10-30.md#description-count-cost-20261126)

## 2026-11-26 · 按编号统计表注释更快

在额外写入 1,024 条列注释的测试库里，按编号范围统计表注释，从约 264 毫秒缩短到约 28 毫秒。

[测试报告](../test-report.md#oid-comparison-20261126) · [性能报告](../performance-report-2026-10-30.md#oid-comparison-cost-20261126)

## 2026-11-26 · 可以查看数据库怎样查找注释

想知道数据库怎样查找表或列的注释，可以在查询前加上 `EXPLAIN` 查看步骤。

[使用说明](../MANUAL.md#查看对象注释) · [测试报告](../test-report.md#description-relation-20261126) · [性能报告](../performance-report-2026-10-30.md#description-relation-cost-20261126)

## 2026-11-26 · 修改注释所需的临时备份更小

在额外建了 128 张表的测试库里，修改一条注释时，为了能撤销修改而保留的临时备份，从约 131 KB 缩小到不到 1 KB。

[测试报告](../test-report.md#comment-compact-undo-20261126) · [性能报告](../performance-report-2026-10-30.md#comment-compact-undo-cost-20261126)

## 2026-11-26 · 给表和列保存注释更快

给表或列加注释时，省去了备份整个数据库的步骤。在另有 128 张表的测试库里，给一张表加注释从约 100 毫秒降到约 16–17 毫秒。

[使用说明](../MANUAL.md#查看对象注释) · [回滚测试](../test-report.md#comment-file-undo-20261126) · [性能报告](../performance-report-2026-10-30.md#comment-file-undo-cost-20261126)

## 2026-11-26 · 可以查到给表和列写的注释

用 SQL 就能查看之前写下的说明，例如订单表的用途或金额列用的货币。注释里的引号和换行也会原样保留。

[使用说明](../MANUAL.md#查看对象注释) · [测试报告](../test-report.md#object-description-20261126) · [性能报告](../performance-report-2026-10-30.md#object-description-cost-20261126)

## 2026-11-26 · 查找其他连接的临时表分组更快

数据库会把每个连接的临时表单独放在一组。在额外建了 128 个普通分组的测试库里，查找其他连接的临时分组从约 17 毫秒降到约 3 毫秒。

[使用说明](../MANUAL.md#建表) · [测试报告](../test-report.md#namespace-identity-index-20261126) · [性能报告](../performance-report-2026-10-30.md#namespace-identity-index-cost-20261126)

## 2026-11-26 · 可以查出临时表放在哪个分组

每个连接的临时表放在自己的分组里。现在可以查到这个分组的编号，也可以在列表里隐藏其他连接的临时分组。

[使用说明](../MANUAL.md#建表) · [测试报告](../test-report.md#temp-schema-inspection-20261126) · [性能报告](../performance-report-2026-10-30.md#temp-schema-inspection-cost-20261126)

## 2026-11-26 · 第一次建立临时表分组更快

数据库建立临时表分组时，省去了整理其他表信息的步骤。在预先建了 128 张表的测试库里，这一步从约 16–18 毫秒降到约 14–15 毫秒。

[使用说明](../MANUAL.md#建表) · [测试报告](../test-report.md#temp-schema-scoped-publication-20261126) · [性能报告](../performance-report-2026-10-30.md#temp-schema-scoped-publication-cost-20261126)

## 2026-11-26 · 列出临时表分组时少查一次名称

在额外建了 128 个普通分组的测试里，上一轮优化将筛选用时从约 20 毫秒降到约 15–16 毫秒。

[测试报告](../test-report.md#temp-schema-source-reuse-20261126) · [性能报告](../performance-report-2026-10-30.md#temp-schema-source-reuse-cost-20261126)

## 2026-11-26 · 第一次查询临时表分组的名称更快

如果查询时需要先建立临时表分组，数据库省去了一次整库备份。在预先建了 128 张表的测试库里，这一步从约 108 毫秒降到约 17 毫秒。

[使用说明](../MANUAL.md#建表) · [测试报告](../test-report.md#temp-namespace-row-undo-20261126) · [性能报告](../performance-report-2026-10-30.md#temp-namespace-row-undo-cost-20261126)

## 2026-11-26 · 可以查到当前连接的临时模式名

把 `pg_temp` 放在查找顺序的最前面后，运行 `SELECT current_schema` 会返回这个连接自己的临时模式名。

[使用说明](../MANUAL.md#建表) · [测试报告](../test-report.md#current-schema-temp-20261126) · [性能报告](../performance-report-2026-10-30.md#current-schema-temp-cost-20261126)

## 2026-11-26 · 查找不存在的临时表时，错误提示更准确

查临时表的编号时，报错会区分当前连接还没创建过临时表或序列，还是已经创建过但找不到指定的表。

[使用说明](../MANUAL.md#建表) · [测试报告](../test-report.md#lazy-temp-namespace-20261126) · [性能报告](../performance-report-2026-10-30.md#lazy-temp-namespace-cost-20261126)

## 2026-11-26 · 查表编号时可以带上当前数据库名

连接到 `shop` 数据库后，可以用 `shop.public.orders` 查订单表的编号。

[使用说明](../MANUAL.md#从文本列查找表的编号) · [测试报告](../test-report.md#regclass-qualified-database-20261126) · [性能报告](../performance-report-2026-10-30.md#regclass-qualified-database-cost-20261126)

## 2026-11-26 · 应用传入表名时，查看列信息更快

应用把表名作为参数传给查询时，可以更快拿到列名和类型。在另外建了 128 张表的测试库里，列出目标表的四列用时从约 320 毫秒降到约 17 毫秒。

[使用说明](../MANUAL.md#查询列的类型) · [测试报告](../test-report.md#catalog-runtime-key-20261126) · [性能报告](../performance-report-2026-10-30.md#catalog-runtime-key-cost-20261126)

## 2026-11-26 · 可以用保存的表名查表编号

如果一列保存的是表名，可以在查询里把它转换成数据库给这张表分配的编号。像 `007` 这样只含数字的表名也能查到。

[使用说明](../MANUAL.md#从文本列查找表的编号) · [测试报告](../test-report.md#regclass-runtime-20261126) · [性能报告](../performance-report-2026-10-30.md#regclass-runtime-cost-20261126)

## 2026-11-26 · 直接在 SQL 里写表名，查看列信息更快

查询只需要一张表的列名和类型时，数据库可以跳过其他表。在另外建了 32 张表的测试库里，列出目标表的四列用时从约 95 毫秒降到约 6 毫秒。

[测试报告](../test-report.md#regclass-catalog-filter-20261126) · [性能报告](../performance-report-2026-10-30.md#regclass-catalog-cost-20261126)

## 2026-11-26 · 按表编号查看列信息更快

用表的数字编号查列名和类型时，更多写法可以直接找到这张表。在另有 32 张表的测试库里，列出四列的用时从约 97 毫秒降到约 5 毫秒。

[测试报告](../test-report.md#typed-oid-catalog-filter-20261126) · [性能报告](../performance-report-2026-10-30.md#typed-oid-catalog-cost-20261126)

## 2026-11-26 · 修复撤销表结构改动后关闭数据库时的崩溃

通过 C++ 使用数据库时，撤销对表结构的修改后，可以正常关闭数据库。

[测试报告](../test-report.md#catalog-shutdown-20261126) · [性能报告](../performance-report-2026-10-30.md#catalog-shutdown-cost-20261126)

## 2026-11-24 · 读取表和列的信息时少做重复工作

数据库读取表名、列名等信息时，省掉了准备写回文件的步骤。单独测试这项读取时，耗时减少约三成。

[测试报告](../test-report.md#catalog-cold-read-20261124) · [性能报告](../performance-report-2026-10-30.md#catalog-cold-read-cost-20261124)

## 2026-11-24 · 反复查看同一张表的索引更快

反复查看索引时，数据库需要读的文件更少。在一张有 512 列的测试表上，`psql` 用来显示索引列的查询从约 10 毫秒降到约 8.5 毫秒。

[测试报告](../test-report.md#witnessed-index-files-20261124) · [性能报告](../performance-report-2026-10-30.md#witnessed-index-files-cost-20261124)

## 2026-11-24 · 用 psql 查看索引列更快

在本地测试中，用 `psql` 列出一个五列索引的列名和类型，这条查询比上一版快约 6%–11%。

[测试报告](../test-report.md#bound-catalog-results-20261124) · [性能报告](../performance-report-2026-10-30.md#bound-catalog-results-cost-20261124)

## 2026-11-24 · 库里的表很多时，查看索引更快

在多建了 256 张表的测试库里，查看一个索引的列名和类型，查询耗时减少约 25%–31%。

[测试报告](../test-report.md#system-attribute-validation-20261124) · [性能报告](../performance-report-2026-10-30.md#system-attribute-validation-cost-20261124)

## 2026-11-24 · 用 psql 查看索引用了哪些列

输入 `\d 索引名`，可以看到普通索引中各列的类型，以及哪些列用来查找、哪些列随索引一起保存。

[使用说明](../MANUAL.md#用-psql-查看索引的列) · [测试报告](../test-report.md#index-attributes-20261124) · [性能报告](../performance-report-2026-10-30.md#index-attributes-cost-20261124)

## 2026-11-24 · 查看索引按什么条件收录记录

在 `psql` 里用 `\d 索引名` 可以查看部分索引的筛选条件。例如，商品索引只收录库存大于 0 的商品。

[查询示例](../MANUAL.md#查看部分索引的条件) · [测试报告](../test-report.md#index-predicate-20261124) · [性能报告](../performance-report-2026-10-30.md#index-predicate-cost-20261124)

## 2026-11-24 · 查一张表有哪些索引更快

例如，列出订单表的索引时，数据库可以少检查其他表的索引记录。

[测试报告](../test-report.md#catalog-join-filter-20261124) · [性能报告](../performance-report-2026-10-30.md#catalog-join-filter-cost-20261124)

## 2026-11-24 · 查看主键用了哪些列

例如，可以查到订单表用订单编号作为主键、对应的索引叫什么，以及哪些表引用了它。

[查询示例](../MANUAL.md#查询主键和外键使用的索引) · [测试报告](../test-report.md#primary-constraint-20261124) · [性能报告](../performance-report-2026-10-30.md#primary-constraint-cost-20261124)

## 2026-11-24 · 可以查看数据库自动创建的主键索引

例如，在 `psql` 中可以列出订单表的主键索引，也可以查询这个索引用了哪几列。

[查询示例](../MANUAL.md#查询主键索引) · [测试报告](../test-report.md#primary-index-20261124) · [性能报告](../performance-report-2026-10-30.md#primary-index-cost-20261124)

## 2026-11-24 · 列出一张表上手动创建的索引

例如，可以列出订单表上的索引，看看哪些索引要求值不能重复。

[查询示例](../MANUAL.md#按表查询索引) · [测试报告](../test-report.md#pg-index-20261124) · [性能报告](../performance-report-2026-10-30.md#pg-index-cost-20261124)

## 2026-11-24 · 查看某个索引用了哪些列

例如，可以查到订单表的一个索引按客户编号查找，同时保存了订单日期。可以查看整个索引的定义，也可以只查其中一列。

[查询示例](../MANUAL.md#查询索引的定义) · [测试报告](../test-report.md#index-definition-20261124) · [性能报告](../performance-report-2026-10-30.md#index-definition-cost-20261124)

## 2026-11-24 · 把多行查询结果放进一个数组

例如，可以把某位客户的所有订单编号放在同一个数组里。没有订单时会得到空数组。

[查询示例](../MANUAL.md#把查询结果收进数组) · [测试报告](../test-report.md#array-subquery-20261124) · [性能报告](../performance-report-2026-10-30.md#array-subquery-cost-20261124)

## 2026-11-24 · 在 psql 中查看数据库账号

输入 `\du` 就能查看哪些账号可以登录、同时连接的数量上限，以及密码何时过期。直接查询角色信息时，密码字段只显示星号。

[查询示例](../MANUAL.md#列出数据库角色) · [测试报告](../test-report.md#roles-view-20261124) · [性能报告](../performance-report-2026-10-30.md#roles-view-cost-20261124)

## 2026-11-24 · 查出一个分区属于哪张表

例如，订单按月份分开存放时，现在可以从某个月的分区查到订单总表。旧数据库中已记录归属关系的分区也可以查。

[查询示例](../MANUAL.md#查询分区归属) · [测试报告](../test-report.md#partition-ancestors-20261124) · [性能报告](../performance-report-2026-10-30.md#partition-ancestors-cost-20261124)

## 2026-11-24 · 查看删除或修改记录时会怎样影响关联数据

例如，可以查到删除客户时，数据库会一起删除该客户的订单，还是拒绝删除这位客户。表或列改名后会显示新名称。

[查询示例](../MANUAL.md#查询表的外键) · [测试报告](../test-report.md#foreign-key-definition-20261124) · [性能报告](../performance-report-2026-10-30.md#foreign-key-definition-cost-20261124)

## 2026-11-24 · 查看外键引用了哪张表、哪一列

例如，可以查到订单表的客户编号对应客户表的哪一列，也能看到旧订单是否已经通过外键检查。

[查询示例](../MANUAL.md#查询表的外键) · [测试报告](../test-report.md#foreign-key-catalog-20261124) · [性能报告](../performance-report-2026-10-30.md#foreign-key-catalog-cost-20261124)

## 2026-11-24 · 查看表的列信息更快

在本机测试中，查询一张有五列的表，显示列名、类型、默认值和排序规则，耗时中位数从约 307 毫秒降到约 15 毫秒。

[测试报告](../test-report.md#catalog-oid-lookup-20261124) · [性能报告](../performance-report-2026-10-30.md#catalog-oid-lookup-cost-20261124)

## 2026-11-24 · 查看文本列怎么排序

如果建表时选了按字节顺序排序（`C`），查询列信息时就会显示这个设置。

[查询示例](../MANUAL.md#查询列的排序规则) · [测试报告](../test-report.md#collation-catalog-20261124) · [性能报告](../performance-report-2026-10-30.md#collation-catalog-cost-20261124)

## 2026-11-24 · 查看一列没填时用什么默认值

例如，可以查到订单数量默认是 `1`，备注默认是空字符串。

[查询示例](../MANUAL.md#查询列的默认值) · [测试报告](../test-report.md#column-default-expression-20261124) · [性能报告](../performance-report-2026-10-30.md#column-default-expression-cost-20261124)

## 2026-11-24 · 查看列的类型和建表时指定的长度

可以查到一列存的是整数、日期还是文本。例如，查询 `varchar(12)` 的列会显示长度 12。

[查询示例](../MANUAL.md#查询列的类型) · [测试报告](../test-report.md#format-type-20261124) · [性能报告](../performance-report-2026-10-30.md#format-type-cost-20261124)

## 2026-11-24 · 可以用 psql 列出表

在 `psql` 中输入 `\dt` 就能看到表名和所有者。可以按表名筛选，也可以只看某个模式里的表。

[使用说明](../MANUAL.md#按名称查找表) · [测试报告](../test-report.md#pg-access-method-20261124) · [性能报告](../performance-report-2026-10-30.md#pg-access-method-cost-20261124)

## 2026-11-24 · 可以查出同名表会用到哪一张

如果 `sales.orders` 和 `archive.orders` 同时存在，现在可以查出直接写 `orders` 会找到哪一张。`psql` 的 `\d` 还无法显示完整的表结构。

[使用说明](../MANUAL.md#按名称查找表) · [测试报告](../test-report.md#psql-catalog-discovery-20261124) · [性能报告](../performance-report-2026-10-30.md#psql-catalog-discovery-cost-20261124)

## 2026-11-24 · 修复 psql 密码登录

用原版 `psql` 18.6 在本机连接数据库时，可以用密码登录并执行查询。密码输错时会提示登录失败。

[连接说明](../MANUAL.md#18-网络服务) · [测试报告](../test-report.md#scram-libpq-20261124) · [性能报告](../performance-report-2026-10-30.md#scram-libpq-cost-20261124)

## 2026-11-24 · 在 psql 里重复执行分页查询更快

用 `PREPARE` 保存一条按表编号查记录的查询，再用 `EXECUTE` 指定取几条、跳过几条。给编号建好索引后，数据库可以读够就停。

[使用说明](../MANUAL.md#对象编号) · [测试报告](../test-report.md#sql-bound-page-20261124) · [性能报告](../performance-report-2026-10-30.md#sql-bound-page-cost-20261124)

## 2026-11-24 · 应用按编号查一小页数据更快

应用可以每次传入要取几条、跳过几条。在 2,048 行的内存盘测试中，沿编号索引取最小的 3 条，耗时中位数从 33–38 毫秒降到约 4 毫秒。

[使用说明](../MANUAL.md#对象编号) · [测试报告](../test-report.md#bound-row-count-20261124) · [性能报告](../performance-report-2026-10-30.md#bound-row-count-cost-20261124)

## 2026-11-24 · 按对象编号排序，取前几条更快

给原表编号建好索引后，查询编号最小或最大的几条迁移记录时，数据库可以读够就停。在 2,050 行的测试中，取最小的 3 条从约 16 毫秒降到约 3 毫秒。

[使用说明](../MANUAL.md#对象编号) · [测试报告](../test-report.md#oid-page-20261124) · [性能报告](../performance-report-2026-10-30.md#oid-page-cost-20261124)

## 2026-11-24 · 按一段对象编号查记录更快

例如，给原表编号建好索引后，可以直接找到编号在指定范围内的迁移记录。

[使用说明](../MANUAL.md#对象编号) · [测试报告](../test-report.md#oid-range-20261124) · [性能报告](../performance-report-2026-10-30.md#oid-range-cost-20261124)

## 2026-11-24 · 可以在表里保存对象编号

例如，迁移记录可以保存原表的编号，最大可到 4,294,967,295。没有编号的记录可以留空，和编号 0 区分开。

[使用说明](../MANUAL.md#对象编号) · [测试报告](../test-report.md#oid-column-20261124) · [性能报告](../performance-report-2026-10-30.md#oid-column-cost-20261124)

## 2026-11-23 · 两张表按编号匹配时，取第一条更快

在一组测试中，先把两张表的编号转成同一种类型，再查找相同的编号。取第一条结果的时间从约 310 毫秒降到了约 6 毫秒。

[测试报告](../test-report.md#integer-cast-join-limit-20261123) · [性能报告](../performance-report-2026-10-30.md#integer-cast-join-limit-cost-20261123)

## 2026-11-23 · 查一张子表的父表名称更快

在包含 128 条表继承关系的一组测试中，这项查询的时间从约 170 毫秒降到了约 15 毫秒。

[使用说明](../MANUAL.md#查询继承表) · [测试报告](../test-report.md#oid-join-20261123) · [性能报告](../performance-report-2026-10-30.md#oid-join-cost-20261123)

## 2026-11-23 · 可以查到一张表直接继承了哪些表

例如，迁移工具可以查到订单子表直接继承了哪些表，以及这些父表的顺序。

[使用说明](../MANUAL.md#查询继承表) · [测试报告](../test-report.md#pg-inherits-20261123) · [性能报告](../performance-report-2026-10-30.md#pg-inherits-cost-20261123)

## 2026-11-23 · 建子表时可以指明父表的位置

例如，`live.orders` 和 `archive.orders` 同名。创建订单子表时，写 `INHERITS (live.orders)` 就会选中 `live` 里的父表。

[使用说明](../MANUAL.md#查询继承表) · [测试报告](../test-report.md#qualified-inheritance-20261123) · [性能报告](../performance-report-2026-10-30.md#qualified-inheritance-cost-20261123)

## 2026-11-23 · 分页带上并列记录时也可以用索引

例如，查最早的 3 条预约并带上与第 3 条时间相同的预约。给时间建好索引后，数据库可以读到下一个不同的时间就停。

[使用说明](../MANUAL.md#日期时间类型) · [测试报告](../test-report.md#timetz-ties-20261123) · [性能报告](../performance-report-2026-10-30.md#timetz-ties-cost-20261123)

## 2026-11-23 · 按时间排序，只取前几条更快

例如，给预约时间建好索引后，查询最早的 4 条预约时，数据库读够 4 条就可以停。预约时间可以带时区偏移，例如 `09:00:00+08:00`。

[使用说明](../MANUAL.md#日期时间类型) · [测试报告](../test-report.md#timetz-page-20261123) · [性能报告](../performance-report-2026-10-30.md#timetz-page-cost-20261123)

## 2026-11-23 · 可以用索引查一段时间内的记录

例如，要查上午 9 点到 9 点半之间的预约，如果时间带时区偏移且已有索引，数据库可以跳过这段时间以外的记录。

[使用说明](../MANUAL.md#日期时间类型) · [测试报告](../test-report.md#timetz-range-20261123) · [性能报告](../performance-report-2026-10-30.md#timetz-range-cost-20261123)

## 2026-11-23 · 可以用索引查指定时间的记录

例如，给预约时间建好索引后，查询 `14:30:00+05:30` 的预约时，数据库可以直接找到符合条件的记录。

[使用说明](../MANUAL.md#日期时间类型) · [测试报告](../test-report.md#timetz-index-20261123) · [性能报告](../performance-report-2026-10-30.md#timetz-index-cost-20261123)

## 2026-11-23 · 可以保存带时区的时间

例如，把签到时间存为 `14:30:00+05:30`，查询时仍会显示 `+05:30`。

[使用说明](../MANUAL.md#日期时间类型) · [测试报告](../test-report.md#timetz-storage-20261123) · [性能报告](../performance-report-2026-10-30.md#timetz-storage-cost-20261123)

## 2026-11-23 · 可以指定时间的小数秒保留几位

例如，保留两位小数时，`14:30:00.125+05:30` 会变成 `14:30:00.13+05:30`。

[使用说明](../MANUAL.md#日期时间类型) · [测试报告](../test-report.md#timetz-precision-20261123) · [性能报告](../performance-report-2026-10-30.md#timetz-precision-cost-20261123)

## 2026-11-23 · 修复延后提交时漏查临时表的问题

用 `PREPARE TRANSACTION` 把事务留到稍后提交时，如果应用已准备了一条会用到临时表的查询，即使还没运行，数据库也会拒绝请求并撤销这笔事务的修改。

[使用说明](../MANUAL.md#7-事务控制) · [测试报告](../test-report.md#temp-prepare-subqueries-20261123) · [性能报告](../performance-report-2026-10-30.md#temp-prepare-subqueries-cost-20261123)

## 2026-11-23 · 在 SQL 里直接列出多行数据时，查询准备更快

在一次测试中，直接在 SQL 里列出 128 行数据，准备这条查询的时间从约 13 毫秒降到约 5 毫秒。

[测试报告](../test-report.md#extended-query-syntax-20261123) · [性能报告](../performance-report-2026-10-30.md#extended-query-syntax-cost-20261123)

## 2026-11-23 · 检查数字范围时，可以到执行时再传入数字

例如，查询某个数字是否在 1 到 10 之间。应用可以先写 `SELECT $1 BETWEEN 1 AND 10`，执行时再传入 `5`。数据库会将它当作整数，并返回 `true`。

[使用说明](../MANUAL.md#基础查询) · [测试报告](../test-report.md#between-bind-types-20261123) · [性能报告](../performance-report-2026-10-30.md#between-bind-types-cost-20261123)

## 2026-11-23 · 只查订单号时，可以跳过长备注

例如，按订单号取前 20 笔且只显示编号时，数据库可以跳过另存的长备注。查询要显示备注或用它筛选时，仍会读取所需内容。

[使用说明](../MANUAL.md#基础查询) · [测试报告](../test-report.md#primary-key-projection-20261123) · [性能报告](../performance-report-2026-10-30.md#primary-key-projection-cost-20261123)

## 2026-11-23 · 按订单号翻页时，减少重复读取

例如，查编号最小的 128 笔订单时，数据库可以把存放在一起的订单一次读出来，最后按编号返回。

[测试报告](../test-report.md#ordered-heap-pages-20261123) · [性能报告](../performance-report-2026-10-30.md#ordered-heap-pages-cost-20261123)

## 2026-11-23 · 同时查几段订单号，可以跳过中间的订单

例如，查 1 到 16 号和 8177 到 8192 号时，数据库可以直接找到这两批订单。两段重叠时，同一笔订单只返回一次。

[测试报告](../test-report.md#integer-primary-or-20261123) · [性能报告](../performance-report-2026-10-30.md#integer-primary-or-cost-20261123)

## 2026-11-23 · 查一段订单号时，起止编号可以反着写

用 `BETWEEN SYMMETRIC` 查询时，把 1100 写在 1000 前面，也能查出 1000 到 1100 号的所有订单。

[使用说明](../MANUAL.md#基础查询) · [测试报告](../test-report.md#explicit-between-20261123) · [性能报告](../performance-report-2026-10-30.md#explicit-between-cost-20261123)

## 2026-11-23 · 跳过一段订单号，可以直接查两头

例如，只查最早和最新的几笔订单时，数据库可以按订单号找到这两批记录，省去读取中间的订单。

[测试报告](../test-report.md#disjoint-integer-primary-20261123) · [性能报告](../performance-report-2026-10-30.md#disjoint-integer-primary-cost-20261123)

## 2026-11-23 · 按数字排除一段范围时，筛选更快

例如，筛掉商品件数在 10 到 20 之间的订单时，数据库读到一笔就能直接比较件数。

[测试报告](../test-report.md#integer-not-between-20261123) · [性能报告](../performance-report-2026-10-30.md#integer-not-between-cost-20261123)

## 2026-11-23 · 按起止订单号查订单更快

例如，查 1000 到 1100 号订单时，两头都算在内。记录集中时，数据库可以直接用订单号找到它们。

[测试报告](../test-report.md#integer-between-range-20261123) · [性能报告](../performance-report-2026-10-30.md#integer-between-range-cost-20261123)

## 2026-11-23 · 连续取多笔订单可以减少重复读取

例如，最早的 128 笔订单都存在同一页时，数据库可以只取一次这一页，再逐条读取订单。

[测试报告](../test-report.md#integer-primary-page-reuse-20261123) · [性能报告](../performance-report-2026-10-30.md#integer-primary-page-reuse-cost-20261123)

## 2026-11-23 · 按订单号查一小段记录更快

如果订单号是表的整数主键，查 1000 到 1100 号订单时，数据库可以用索引直接找这些记录。

[测试报告](../test-report.md#complete-integer-range-20261123) · [性能报告](../performance-report-2026-10-30.md#complete-integer-range-cost-20261123)

## 2026-11-23 · 订单号加 0 的筛选可以省一步

例如，查订单号加 0 后小于 100 的记录时，数据库可以直接比较订单号。

[测试报告](../test-report.md#stored-integer-identity-20261123) · [性能报告](../performance-report-2026-10-30.md#stored-integer-identity-cost-20261123)

## 2026-11-23 · 部分查询省去重复筛选

例如，同时按商品编号和库存量筛选时，数据库可以沿用读表时已经比较过的结果。

[测试报告](../test-report.md#stored-where-reuse-20261123) · [性能报告](../performance-report-2026-10-30.md#stored-where-reuse-cost-20261123)

## 2026-11-23 · 部分按编号筛选的查询更快

例如，从 2,048 条记录中找出编号不超过 128 的记录，再合并查询结果。测试中这条查询的用时约减半。

[测试报告](../test-report.md#stored-filter-prefix-20261123) · [性能报告](../performance-report-2026-10-30.md#stored-filter-prefix-cost-20261123)

## 2026-11-23 · 合并查询时可以保留空值

把查出的编号和一行空值合在一起，结果仍是一列整数，其中一行是空值。

[用法](../MANUAL.md#union--intersect--except) · [测试报告](../test-report.md#ordinary-set-20261123) · [性能报告](../performance-report-2026-10-30.md#ordinary-set-cost-20261123)

## 2026-11-23 · 展开一组数字时可以直接加上空值

例如，把 10、20、30 展开成三行，再补一行 `NULL`，结果会有四行。

[用法](../MANUAL.md#把数组展开成行) · [测试报告](../test-report.md#set-input-types-20261123) · [性能报告](../performance-report-2026-10-30.md#set-input-types-cost-20261123)

## 2026-11-23 · 手头的订单号可以与查询结果合并

可以在一条 SQL 里写入一组订单号，与表里查到的订单号合并，并按需去掉重复项。

[用法](../MANUAL.md#把数组展开成行) · [测试报告](../test-report.md#array-set-20261123) · [性能报告](../performance-report-2026-10-30.md#array-set-cost-20261123)

## 2026-11-23 · 从长数组里取几行更快

比如从一组 2,048 个编号里取第一条。数据库少读几遍同样的 SQL，能更早返回结果。

[测试报告](../test-report.md#query-syntax-reuse-20261123) · [性能报告](../performance-report-2026-10-30.md#query-syntax-reuse-cost-20261123)

## 2026-11-23 · SQL 里直接写几千个数字，查询更快

把一长串数字直接写在查询里时，数据库能更快读完这条 SQL。

[测试报告](../test-report.md#array-query-startup-20261123) · [性能报告](../performance-report-2026-10-30.md#array-query-startup-cost-20261123)

## 2026-11-23 · 把一组整数拆成多行更快

比如查询一组订单号，每行显示一个。读完整组数据所需的时间更短。

[用法](../MANUAL.md#把数组展开成行) · [测试报告](../test-report.md#integer-array-cast-20261123) · [性能报告](../performance-report-2026-10-30.md#integer-array-cast-cost-20261123)

## 2026-11-23 · 可以把一个或多个数组展开成行

例如，把 3 个编号和 2 个名字并排展开。结果有 3 行，最后一行的名字为空。还可以给每行编号，再筛选或排序。

[用法](../MANUAL.md#把数组展开成行) · [测试报告](../test-report.md#unnest-from-20261123) · [性能报告](../performance-report-2026-10-30.md#unnest-from-cost-20261123)

## 2026-11-23 · 读取和导出生成的多行数据更快

在一组测试中，读完生成的 4,096 行数据，用时从约 100 毫秒降到约 60 毫秒。导出同样的数据也更快。

[用法](../MANUAL.md#并排读取多组函数结果) · [测试报告](../test-report.md#function-projection-20261123) · [性能报告](../performance-report-2026-10-30.md#function-projection-cost-20261123)

## 2026-11-23 · 可以把多组生成的数据并排显示

例如，把 3 个编号和 2 个名字并排查询，结果会有 3 行，最后一行的名字为空。

[用法](../MANUAL.md#并排读取多组函数结果) · [测试报告](../test-report.md#rows-from-20261123) · [性能报告](../performance-report-2026-10-30.md#rows-from-cost-20261123)

## 2026-11-23 · 只要前几个数字，就只生成这几个

例如，用 SQL 生成从 1 到 10 万的数字，只取开头的 3 个。数据库生成这 3 个就能返回结果。

[用法](../MANUAL.md#用函数生成一组值) · [测试报告](../test-report.md#series-source-20261123) · [性能报告](../performance-report-2026-10-30.md#series-source-cost-20261123)

## 2026-11-23 · 先检查修改结果能否读取，再改数据

例如，一条语句先修改订单，再读取修改结果。如果这次修改没有指定要返回的内容，数据库会在改动订单前报错。

[用法](../MANUAL.md#cte-公用表表达式) · [测试报告](../test-report.md#cte-command-visibility-20261123) · [性能报告](../performance-report-2026-10-30.md#cte-command-visibility-cost-20261123)

## 2026-11-23 · 查询可以返回没有列的结果行

例如，按店铺筛选订单，不选择订单号或金额等列。找到 3 笔订单时，查询会返回 3 行空白记录。

[用法](../MANUAL.md#基础查询) · [测试报告](../test-report.md#zero-width-read-20261123) · [性能报告](../performance-report-2026-10-30.md#zero-width-read-cost-20261123)

## 2026-11-23 · 部分查询找到足够的记录后就会停下

例如，只取前 5 笔订单来计算金额时，部分查询读完这 5 笔就能返回结果，省去继续读表的时间。

[用法](../MANUAL.md#cte-公用表表达式) · [测试报告](../test-report.md#logical-read-demand-20261123) · [性能报告](../performance-report-2026-10-30.md#logical-read-demand-cost-20261123)

## 2026-11-23 · 部分查询会先返回结果，再报告错误

例如，前两条记录算出了结果，第三条遇到除以零。客户端会先收到前两条结果，再收到错误消息。

[测试报告](../test-report.md#simple-query-runtime-result-20261123) · [性能报告](../performance-report-2026-10-30.md#simple-query-runtime-result-cost-20261123)

## 2026-11-23 · 条件互相矛盾时，统计数量可以直接返回 0

例如，统计库存既大于 10 件又小于 5 件的商品。数据库可以跳过读取商品表，直接返回 0。

[用法](../MANUAL.md#聚合) · [测试报告](../test-report.md#ordinary-count-constraints-20261123) · [性能报告](../performance-report-2026-10-30.md#ordinary-count-constraints-cost-20261123)

## 2026-11-23 · 多项统计可以只读一遍表

例如，同时数出有货和缺货的商品各有多少。数据库可以读一遍商品表，算出两个数量。

[用法](../MANUAL.md#聚合) · [测试报告](../test-report.md#ordinary-stored-count-20261123) · [性能报告](../performance-report-2026-10-30.md#ordinary-stored-count-cost-20261123)

## 2026-11-23 · 按文字长度和数字筛选更快

比如找名称超过两个字、库存大于零的商品。数据库在读取时就能筛掉不符合条件的商品。

[测试报告](../test-report.md#ordinary-stored-predicate-20261123) · [性能报告](../performance-report-2026-10-30.md#ordinary-stored-predicate-cost-20261123)

## 2026-11-23 · 符合条件的订单很少时，翻页更快

比如翻看一家店里带详细备注的订单。即使这样的订单很少，数据库也能沿着订单号继续查找，直到填满一页或查完这家店的订单。

[用法](../MANUAL.md#用多列一起区分记录) · [测试报告](../test-report.md#composite-primary-refill-20261123) · [性能报告](../performance-report-2026-10-30.md#composite-primary-refill-cost-20261123)

## 2026-11-23 · 按条件取订单号最大的几笔更快

比如只看备注超过两个字、订单号最大的 5 笔订单。数据库从大到小查找，找到 5 笔就可以停下。

[用法](../MANUAL.md#用多列一起区分记录) · [测试报告](../test-report.md#composite-primary-filtered-order-20261123) · [性能报告](../performance-report-2026-10-30.md#composite-primary-filtered-order-cost-20261123)

## 2026-11-23 · 一家店有很多订单时，翻页也更快

即使一家店有几千笔订单，按订单号查前几笔时，数据库也可以只读这一页需要的记录。

[用法](../MANUAL.md#用多列一起区分记录) · [测试报告](../test-report.md#composite-primary-prefix-20261123) · [性能报告](../performance-report-2026-10-30.md#composite-primary-prefix-cost-20261123)

## 2026-11-23 · 查订单号最大的几笔订单更快

比如查看一家店订单号最大的 5 笔订单，数据库可以按号码从大到小取出这 5 笔，省去另外排序。

[测试报告](../test-report.md#composite-primary-order-20261123) · [性能报告](../performance-report-2026-10-30.md#composite-primary-order-cost-20261123)

## 2026-11-23 · 逐条按名称或数字筛选记录更快

比如在商品表里逐条查找名为「绿茶」的商品，数据库只需在查找前处理一次要比较的名称。

[测试报告](../test-report.md#stored-literal-filter-20261123) · [性能报告](../performance-report-2026-10-30.md#stored-literal-filter-cost-20261123)

## 2026-11-23 · 查一家店指定号码范围内的订单更快

比如查一家店订单号在 100 到 110 之间的订单，数据库可以直接找到这一段。

[用法](../MANUAL.md#用多列一起区分记录) · [测试报告](../test-report.md#composite-primary-range-20261123) · [性能报告](../performance-report-2026-10-30.md#composite-primary-range-cost-20261123)

## 2026-11-23 · 同一家店的订单很多时，按订单号查找更快

同时给出店铺编号和订单号后，数据库可以少检查同一家店的其他订单。按这两个编号修改或删除订单，以及检查新订单是否重号，也能少读记录。

[测试报告](../test-report.md#composite-primary-fingerprint-20261123) · [性能报告](../performance-report-2026-10-30.md#composite-primary-fingerprint-cost-20261123)

## 2026-11-23 · 修改或删除指定店铺的订单更快

同时给出店铺编号和订单号，数据库就能少翻一些记录，再修改或删除找到的订单。

[测试报告](../test-report.md#composite-primary-mutation-20261123) · [性能报告](../performance-report-2026-10-30.md#composite-primary-mutation-cost-20261123)

## 2026-11-23 · 查找指定店铺的订单更快

比如查某家店的第 42 号订单时，数据库会一起用上店铺编号和订单号，少检查一些记录。

[测试报告](../test-report.md#composite-primary-lookup-20261123) · [性能报告](../performance-report-2026-10-30.md#composite-primary-lookup-cost-20261123)

## 2026-11-23 · 不同店铺可以各自使用同一个订单号

两家店可以各自保存一笔 42 号订单，哪怕两家的店铺编号很长，开头也相同。

[测试报告](../test-report.md#composite-primary-keys-20261123) · [性能报告](../performance-report-2026-10-30.md#composite-primary-keys-cost-20261123)

## 2026-11-23 · 开头一样的长编号可以分别保存和查找

如果用一个文本编号来区分订单，即使两个编号开头一样，也能按完整编号找到各自的订单。

[测试报告](../test-report.md#long-text-primary-keys-20261123) · [性能报告](../performance-report-2026-10-30.md#long-text-primary-keys-cost-20261123)

## 2026-11-22 · 按编号查订单时可以少读数据

例如查某个产品的全部订单。数据库查完可能匹配的部分后，可以跳过后面无关的数据。

[测试报告](../test-report.md#bounded-btree-equality-20261122) · [性能报告](../performance-report-2026-10-30.md#bounded-btree-equality-cost-20261122)

## 2026-11-22 · 按完整名称找记录更快了

例如查商品名正好是「绿茶」的记录。给已有数据的表加上「名称不能重复」的规则时，查重也更快了。

[测试报告](../test-report.md#stored-text-equality-20261122) · [性能报告](../performance-report-2026-10-30.md#stored-text-equality-cost-20261122)

## 2026-11-22 · 截取文字再筛选更快了

比如取姓名的第一个字，再找出所有姓张的人。把名称转成小写再比较也更快了。

[测试报告](../test-report.md#ordinary-text-function-filter-20261122) · [性能报告](../performance-report-2026-10-30.md#ordinary-text-function-filter-cost-20261122)

## 2026-11-22 · 查数据库设置更快了

比如按名称查当前的工作内存上限。

[测试报告](../test-report.md#text-equality-deterministic-20261122) · [性能报告](../performance-report-2026-10-30.md#text-equality-deterministic-cost-20261122)

## 2026-11-22 · 可以把几项数据库设置放在一起比较

比如列出两项超时设置，按各自的毫秒数排序。

[用法](../MANUAL.md#查询当前设置) · [测试报告](../test-report.md#pg-settings-expressions-20261122) · [性能报告](../performance-report-2026-10-30.md#pg-settings-expressions-cost-20261122)

## 2026-11-22 · 改了订单表的分组名，订单号仍会接着生成

比如订单号已经发到 42。把订单表所在的「销售」改名为「销售归档」后，下一笔订单仍是 43。

[用法](../MANUAL.md#schema-改名) · [测试报告](../test-report.md#schema-rename-sequences-20261122) · [性能报告](../performance-report-2026-10-30.md#schema-rename-sequences-cost-20261122)

## 2026-11-22 · 可以改一组表共用的名称前缀

例如，把 `sales` 改成 `sales_archive` 后，可以用 `sales_archive.orders` 查原来的订单表，之前建好的报表也能继续使用。

[用法](../MANUAL.md#schema-改名) · [测试报告](../test-report.md#schema-rename-20261122) · [性能报告](../performance-report-2026-10-30.md#schema-rename-cost-20261122)

## 2026-11-22 · 表改名或换位置后，原来的报表还能用

例如，订单表从销售区移到归档区后，原来的报表仍会查询这张表。即使用旧名字新建一张表，报表也会继续读原来的订单。

[用法](../MANUAL.md#9-视图与物化视图) · [测试报告](../test-report.md#view-table-rename-20261122) · [性能报告](../performance-report-2026-10-30.md#view-table-rename-cost-20261122)

## 2026-11-22 · 新建的报表会记住用的是哪张表

例如，报表创建时用的是销售部门的订单表。即使后来有人建了同名的临时表，报表仍会读取原来的订单。

[用法](../MANUAL.md#9-视图与物化视图) · [测试报告](../test-report.md#view-source-identity-20261122) · [性能报告](../performance-report-2026-10-30.md#view-source-identity-cost-20261122)

## 2026-11-22 · 可以把表和视图里的数据合起来查

例如，销售汇总视图里只有产品编号和金额。用产品编号匹配产品表，就能同时查出产品名称和销售总额。

[用法](../MANUAL.md#9-视图与物化视图) · [测试报告](../test-report.md#join-ordinary-views-20261122) · [性能报告](../performance-report-2026-10-30.md#join-ordinary-views-cost-20261122)

## 2026-11-22 · 表里的列改名后，已有视图照常可用

例如，订单表把「数量」改成「订购数量」后，已有视图里的这一列仍叫「数量」。

[用法](../MANUAL.md#9-视图与物化视图) · [测试报告](../test-report.md#rename-dependent-views-20261122) · [性能报告](../performance-report-2026-10-30.md#rename-dependent-views-cost-20261122)

## 2026-11-22 · 列改名后，原来的检查规则仍然生效

例如，订单数量改名后，系统仍会拒绝负数，订单金额也能继续按数量和单价计算。

[用法](../MANUAL.md#修改表) · [测试报告](../test-report.md#rename-quoted-column-references-20261122) · [性能报告](../performance-report-2026-10-30.md#rename-quoted-column-references-cost-20261122)

## 2026-11-22 · 导入时可以跳过数值超出自定义范围的行

例如，给数量定义了「必须为正数」的类型后，可以设置跳过数量为负的行。如果遇到重复的订单号，整批订单仍会撤销。

[用法](../MANUAL.md#用客户端复制数据) · [测试报告](../test-report.md#copy-domain-input-20261122) · [性能报告](../performance-report-2026-10-30.md#copy-domain-input-cost-20261122)

## 2026-11-22 · 数字列误填文字时，导入可以继续

例如，把「三件」填进整数列时，可以只跳过这一行。也可以设定最多跳过多少行，超出上限就撤销整批导入。

[用法](../MANUAL.md#用客户端复制数据) · [测试报告](../test-report.md#copy-ignore-bad-rows-20261122) · [性能报告](../performance-report-2026-10-30.md#copy-ignore-bad-rows-cost-20261122)

## 2026-11-22 · 导入失败后，已取过的编号不会重用

例如，导入订单时先生成了订单号 40，随后因数量填错而撤销这批订单。下次导入会从 41 继续。

[用法](../MANUAL.md#用客户端复制数据) · [测试报告](../test-report.md#copy-default-evaluation-order-20261122) · [性能报告](../performance-report-2026-10-30.md#copy-default-evaluation-order-cost-20261122)

## 2026-11-22 · 导入旧数据时可以保留原来的编号

例如，迁移订单时可以保留旧订单号。文件里省略编号时，数据库可以自动生成。

[用法](../MANUAL.md#用客户端复制数据) · [测试报告](../test-report.md#copy-identity-input-20261122) · [性能报告](../performance-report-2026-10-30.md#copy-identity-input-cost-20261122)

## 2026-11-22 · 导入数据时可以使用列的默认值

例如，导入订单时可以用一个约定的标记，让数据库填上默认状态。

[用法](../MANUAL.md#用客户端复制数据) · [测试报告](../test-report.md#copy-default-marker-20261122) · [性能报告](../performance-report-2026-10-30.md#copy-default-marker-cost-20261122)

## 2026-11-22 · 从 CSV 导入数据

可以把表格软件保存的 CSV 导入数据库，并在导入前核对第一行的列名和顺序。单元格里有换行也可以导入。

[使用说明](../MANUAL.md#用客户端复制数据) · [测试报告](../test-report.md#copy-csv-in-20261122) · [性能报告](../performance-report-2026-10-30.md#copy-csv-in-cost-20261122)

## 2026-11-22 · 把查询结果保存为 CSV

例如，只导出本月的订单，按金额排序，并把列名写在第一行。

[使用说明](../MANUAL.md#用客户端复制数据) · [测试报告](../test-report.md#copy-csv-out-20261122) · [性能报告](../performance-report-2026-10-30.md#copy-csv-out-cost-20261122)

## 2026-11-22 · 查询可以等表结构保存完成

数据库正在保存表结构时，另一个连接发来的查询可以等保存完成再继续。达到设置的等待时间才报超时。

[测试报告](../test-report.md#begin-catalog-contention-20261122) · [性能报告](../performance-report-2026-10-30.md#begin-catalog-contention-cost-20261122)

## 2026-11-22 · 可以导出查询筛选后的数据

例如，只导出本月的订单，并按金额排序。客户端可以用 `COPY (SELECT ...) TO STDOUT` 逐行接收结果。

[使用说明](../MANUAL.md#用客户端复制数据) · [测试报告](../test-report.md#copy-query-stdout-20261122) · [性能报告](../performance-report-2026-10-30.md#copy-query-stdout-cost-20261122)

## 2026-11-22 · 按编号查数据类型更快

例如，查编号 23 对应的类型名时，数据库会先按编号找到对应的类型，再返回名称。

[测试报告](../test-report.md#pg-type-oid-source-20261122) · [性能报告](../performance-report-2026-10-30.md#pg-type-oid-source-cost-20261122)

## 2026-11-22 · 修复导入和导出时选错表的问题

如果你建了一张叫 `pg_type` 的表，用 `COPY` 导入或导出时，数据库会按当前连接的设置在你的表和自带的类型表之间选择。导出自带的类型表时，可以只取类型名等需要的列。

[使用说明](../MANUAL.md#用客户端复制数据) · [测试报告](../test-report.md#copy-relation-selection-20261122)

## 2026-11-22 · 查询和写入时会区分自带的类型表和同名表

如果你在 `public` 下建了一张叫 `pg_type` 的表，可以用 `public.pg_type` 明确指定它。只写表名时，数据库会按当前连接设置的查找顺序选表。

[使用说明](../MANUAL.md#查找与系统表同名的-pg_type) · [测试报告](../test-report.md#pg-type-search-path-20261122)

## 2026-11-22 · 按一长串值筛选时，更快看到查询计划

在一项按 32 个值筛选的测试中，用 `EXPLAIN` 查看查询计划的时间约减半。

[测试报告](../test-report.md#explain-filter-statistics-20261122) · [性能报告](../performance-report-2026-10-30.md#explain-filter-statistics-cost-20261122)

## 2026-11-22 · 开始事务时少做一轮表结构检查

测试中，执行 `BEGIN` 少了 22 次文件或目录状态检查。

[测试报告](../test-report.md#catalog-publication-one-scan-20261122) · [性能报告](../performance-report-2026-10-30.md#catalog-publication-one-scan-cost-20261122)

## 2026-11-22 · 别人改表时，仍可查看和调整自己的连接设置

例如，别人正在改表时，你仍可单独查看或调整遇到锁时最多等多久。

[使用说明](../MANUAL.md#在-sql-表达式里读取和修改设置) · [并发测试](../test-report.md#session-setting-path-20261122) · [性能报告](../performance-report-2026-10-30.md#session-setting-path-cost-20261122)

## 2026-11-22 · 查询里也能查看和修改连接设置

可以在 SQL 查询里查看或调整当前连接的锁等待时间。也可以只为当前事务调整。

[使用示例](../MANUAL.md#在-sql-表达式里读取和修改设置) · [测试报告](../test-report.md#session-setting-functions-20261122) · [性能报告](../performance-report-2026-10-30.md#session-setting-functions-cost-20261122)

## 2026-11-22 · 回滚后会恢复原来的超时设置

例如，事务中临时缩短了锁等待时间，回滚后就会恢复到事务开始前的值。

[使用示例](../MANUAL.md#在事务里临时调整超时) · [测试报告](../test-report.md#transactional-timeouts-20261122) · [性能报告](../performance-report-2026-10-30.md#transactional-timeouts-cost-20261122)

## 2026-11-22 · 等不到更严格的表锁，原来的锁会保留

如果你已锁住一张表，再请求更严格的锁时遇到超时或取消，原来的锁仍然有效。也可以让数据库一遇到冲突就报错。

[使用示例](../MANUAL.md#在事务里锁住一张表) · [测试报告](../test-report.md#table-page-lock-upgrade-20261122) · [性能报告](../performance-report-2026-10-30.md#table-page-lock-upgrade-cost-20261122)

## 2026-11-22 · 改记录时等不到锁，原来的锁会保留

如果你先锁住一条记录来核对，之后尝试修改时等到超时，回到保存点后，其他人仍要等你的事务结束才能修改这条记录。

[使用说明](../MANUAL.md#查询时锁住分区表记录) · [测试报告](../test-report.md#row-lock-upgrade-20261122) · [性能报告](../performance-report-2026-10-30.md#row-lock-upgrade-cost-20261122)

## 2026-11-22 · 多人可以同时核对分区表里的同一条记录

核对时可以锁住记录，让其他人也能查看。要修改这条记录，得等核对的人都结束各自的事务。

[使用示例](../MANUAL.md#查询时锁住分区表记录) · [测试报告](../test-report.md#partition-share-20261122) · [性能报告](../performance-report-2026-10-30.md#partition-share-cost-20261122)

## 2026-11-22 · 改了分区键，记录会移到对应分区

部分分区表现在可以修改记录。比如把一笔订单的编号从 5 改为 15，数据库会按新编号把它放到对应的分区。提交前可以撤销。

[适用范围和示例](../MANUAL.md#修改分区表中的记录) · [测试报告](../test-report.md#partition-update-20261122) · [性能报告](../performance-report-2026-10-30.md#partition-update-cost-20261122)

## 2026-11-22 · 部分分区表现在可以删记录

可以按条件删除记录、查看删掉了哪些行，也可以在提交前撤销。

[适用范围和示例](../MANUAL.md#删除分区表中的记录) · [测试报告](../test-report.md#partition-delete-20261122) · [性能报告](../performance-report-2026-10-30.md#partition-delete-cost-20261122)

## 2026-11-22 · 查整张分区表时，少做重复工作

读取不同分区时，数据库会共用已经查到的表结构。在一张有 60 个分区的测试表上，查询整张表比上一个版本少花了约 13% 到 18% 的时间。

[使用说明](../MANUAL.md#15-分区表) · [测试报告](../test-report.md#partition-scan-reuse-20261122) · [性能报告](../performance-report-2026-10-30.md#partition-scan-reuse-cost-20261122)

## 2026-11-22 · 按编号范围查找时，跳过无关分区

比如订单按编号分段存放。查找 100 到 199 号订单时，数据库可以跳过肯定没有这些订单的分区。

[使用说明](../MANUAL.md#15-分区表) · [测试报告](../test-report.md#integer-range-pruning-20261122) · [性能报告](../performance-report-2026-10-30.md#integer-range-pruning-cost-20261122)

## 2026-11-22 · 翻到后面的页面时，少读长文本

给分区表按编号排序后，比如翻到第 5 页，符合条件的查询只读取这一页的长文本。

[使用说明](../MANUAL.md#15-分区表) · [测试报告](../test-report.md#partition-offset-output-20261122) · [性能报告](../performance-report-2026-10-30.md#partition-offset-output-cost-20261122)

## 2026-11-22 · 按编号取前几条时，少读长文本

比如在分区表里找编号最小的 10 条记录，查询可以先比较编号，只为可能入选的记录读取长文本。

[使用说明](../MANUAL.md#15-分区表) · [测试报告](../test-report.md#partition-order-input-20261122) · [性能报告](../performance-report-2026-10-30.md#partition-order-input-cost-20261122)

## 2026-11-22 · 只取几条记录时，读够就停

查询分区表时，如果只取一条且不要求排序，读到符合条件的记录就可以停。测试中，需要打开的分区文件从 60 个减少到 1 个。

[使用说明](../MANUAL.md#15-分区表) · [测试报告](../test-report.md#partition-limit-prefix-20261122) · [性能报告](../performance-report-2026-10-30.md#partition-limit-prefix-cost-20261122)

## 2026-11-22 · 分区较多的表，重复查询用时缩短

查询多个分区时，可以共用已经查到的表结构。在有 60 个分区的测试表上，连续查询的耗时缩短了约 16% 到 18%。

[测试报告](../test-report.md#partition-scan-schema-20261122) · [性能报告](../performance-report-2026-10-30.md#partition-scan-schema-cost-20261122)

## 2026-11-22 · 修复部分跨分区查询漏掉记录的问题

用 `OR` 连接筛选条件时，符合任一条件的记录都会返回。一条记录同时符合多个条件时，也只返回一次。排序和查询结果仍能区分空值、空字符串和数字零。

[测试报告](../test-report.md#plain-partition-or-20261122) · [性能报告](../performance-report-2026-10-30.md#plain-partition-or-cost-20261122)

## 2026-11-22 · 可以向分区表写入数据

可以对部分已建好分区的表执行 `INSERT`。数据库会把记录放到对应的分区，提交前还能撤销写入。

[写入条件](../MANUAL.md#向分区表写入) · [测试报告](../test-report.md#transactional-partition-insert-20261122) · [性能报告](../performance-report-2026-10-30.md#transactional-partition-insert-cost-20261122)

## 2026-11-22 · 清空分区表后及时腾出磁盘空间

数据库会及时关闭旧分区文件，让操作系统回收这些文件占用的空间。单独清空默认数据目录里的分区表时，可以只保存恢复这张表所需的文件。

[测试报告](../test-report.md#truncate-partition-undo-20261122) · [性能报告](../performance-report-2026-10-30.md#truncate-partition-undo-cost-20261122)

## 2026-11-22 · 同时清空多张表，出错时一起恢复

用一条命令清空默认数据目录里的多张普通表时，数据库可以只保存这些表恢复所需的文件。提交前出错，已清空的表会一起恢复。

[测试报告](../test-report.md#truncate-multi-table-undo-20261122) · [性能报告](../performance-report-2026-10-30.md#truncate-multi-table-undo-cost-20261122)

## 2026-11-22 · 清空一张表时减少备份文件

单独清空默认数据目录里的一张普通表时，数据库可以只备份恢复这张表所需的文件。提交前意外退出，重启后可以找回原来的数据。也修复了部分操作记录可能漏写到磁盘的问题。

[测试报告](../test-report.md#truncate-table-undo-20261122) · [性能报告](../performance-report-2026-10-30.md#truncate-table-undo-cost-20261122)

## 2026-11-21 · 重启时会检查清空表是否已提交

对新建的普通表，单独执行 `TRUNCATE` 时如果数据库意外退出，重启后会根据这次清空是否已提交，保留空表或恢复原来的数据。

[测试报告](../test-report.md#transactional-truncate-wal-20261121) · [性能报告](../performance-report-2026-10-30.md#transactional-truncate-wal-cost-20261121)

## 2026-11-21 · 备份时减少重复打开文件

核对备份文件和把它写到磁盘时，只需打开一次文件。备份做到一半中断后，数据库重启时会跳过那份备份。

[测试报告](../test-report.md#backup-manifest-sync-20261121) · [性能报告](../performance-report-2026-10-30.md#backup-manifest-sync-cost-20261121)

## 2026-11-21 · 清空表时只重建一次索引

清空订单表后，可以照常写入新订单，继续用原来的索引按订单号查询。

[测试报告](../test-report.md#truncate-single-index-rebuild-20261121) · [性能报告](../performance-report-2026-10-30.md#truncate-single-index-rebuild-cost-20261121)

## 2026-11-21 · 清空表或改列名时会保护其他表的数据

例如，清空 `orders` 后，仍能查询 `orders_items`。如果改列名会覆盖另一张表的索引，数据库会拒绝改名。

[测试报告](../test-report.md#truncate-column-ownership-20261121)

## 2026-11-21 · 建索引时会保留其他表已有的索引

如果新索引会覆盖另一张表已有的索引，数据库会拒绝创建，原来的数据仍能查询。

[测试报告](../test-report.md#index-file-ownership-20261121)

## 2026-11-21 · 表改名后可以用原名建一张新表

例如，把 `orders` 改名为 `orders_archive` 后，可以再建一张 `orders`。旧订单和新订单可以分别查询。

[测试报告](../test-report.md#rename-table-file-ownership-20261121)

## 2026-11-21 · 删除一张表时保留名称相近的其他表

例如，删除 `orders` 后，`orders_items` 的索引和长文本仍可以读取。如果两张表已在共用同一个索引文件，数据库会拒绝删除。

[测试报告](../test-report.md#drop-table-file-ownership-20261121)

## 2026-11-21 · 部分查询能更快找出两列文字相同的记录

在测试的单表查询中，如果建表时将一列设为按字符编码比较（`COLLATE "C"`），另一列使用数据库默认规则，筛出两列内容相同的记录用时更短。比较 `TEXT` 和 `VARCHAR` 时，末尾空格仍参与比较。

[测试报告](../test-report.md#declared-binary-comparison-20261121) · [性能报告](../performance-report-2026-10-30.md#declared-binary-comparison-cost-20261121)

## 2026-11-21 · 两列文字的比较规则冲突时会提示错误

可以在查询里用 `COLLATE` 为两列指定同一种规则。空表里没有记录需要比较，查询会正常返回空结果。

[使用手册](../MANUAL.md#基础查询) · [测试报告](../test-report.md#implicit-collation-filter-20261121) · [性能报告](../performance-report-2026-10-30.md#implicit-collation-filter-cost-20261121)

## 2026-11-21 · 筛选文字时可以指定比较规则

例如 `WHERE title COLLATE "C" < 'm'` 会按字符编码比较，找出排在 `m` 前面的标题。也可以使用自己创建的规则。规则名写错时，即使表是空的，也会收到错误提示。

[使用手册](../MANUAL.md#基础查询) · [测试报告](../test-report.md#explicit-collation-filter-20261121) · [性能报告](../performance-report-2026-10-30.md#explicit-collation-filter-cost-20261121)

## 2026-11-21 · 修复比较同一行两列时的漏查

例如 `WHERE id = peer_id` 会查找两列值相等的记录。以前给 `id` 建索引后，这种查询有时会漏掉符合条件的记录。现在也能区分只差 1 的大整数及 `'01'` 和 `'1'` 这样的文本。

[使用手册](../MANUAL.md#基础查询) · [测试报告](../test-report.md#same-row-select-20261121) · [性能报告](../performance-report-2026-10-30.md#same-row-select-cost-20261121)

## 2026-11-21 · 修复把数字误当成列名的问题

`WHERE id = 7` 查找编号为 7 的记录。`WHERE id = "7"` 比较同一条记录里的 `id` 和名为 `"7"` 的列。

[使用手册](../MANUAL.md#基础查询) · [测试报告](../test-report.md#narrow-select-20261121) · [性能报告](../performance-report-2026-10-30.md#narrow-select-cost-20261121)

## 2026-11-21 · 按编号删除时少读数据

按整数编号删除时，即使编号列没有索引，数据库也能减少重复读取。表里有名为 `"7"` 的列时，`DELETE FROM orders WHERE id = 7` 仍按编号 7 删除。

[使用手册](../MANUAL.md#删除) · [测试报告](../test-report.md#narrow-delete-20261121) · [性能报告](../performance-report-2026-10-30.md#narrow-delete-cost-20261121)

## 2026-11-21 · 按编号更新时更早跳过无关记录

例如更新某笔订单时，数据库可以先核对订单号，只对编号符合的记录检查其他条件。

[测试报告](../test-report.md#narrow-query-write-20261121) · [性能报告](../performance-report-2026-10-30.md#narrow-query-write-cost-20261121)

## 2026-11-20 · 普通表最多可以建 1,600 列

列数上限从 30 提高到 1,600。实际能用多少列还取决于列的类型和每行数据的大小。同时修复了某些大批写入尚未提交时意外退出、导致数据库无法重启的问题。

[使用手册](../MANUAL.md#建表) · [测试报告](../test-report.md#wide-table-20261120) · [性能报告](../performance-report-2026-10-30.md#wide-table-narrow-cost-20261120)

## 2026-11-20 · 反复查看查询步骤时，省去重新计算

用 `EXPLAIN` 再次查看同一条简单的两表查询时，数据库可以沿用上次的执行步骤。想看查询这次实际处理了多少行，可以用 `EXPLAIN ANALYZE`。

[使用手册](../MANUAL.md#explain) · [测试报告](../test-report.md#legacy-join-explain-reuse-20261120) · [性能报告](../performance-report-2026-10-30.md#legacy-join-explain-reuse-cost-20261120)

## 2026-11-20 · 两表查询加了筛选或分页，也能查看执行步骤

用整数编号匹配两张表时，即使还要筛选、排序或分批取结果，也可以用 `EXPLAIN` 查看数据库怎样查找和匹配记录。

[使用手册](../MANUAL.md#explain) · [测试报告](../test-report.md#integer-join-explain-20261120) · [性能报告](../performance-report-2026-10-30.md#integer-join-explain-cost-20261120)

## 2026-11-20 · 两表按连续编号匹配时，可以直接找到记录

按整数编号匹配两张表时，如果右表的编号连续且不重复，数据库可以用编号直接找到已读过的记录，省去另建查找表的步骤。

[使用手册](../MANUAL.md#整数等值连接) · [测试报告](../test-report.md#integer-join-direct-20261120) · [性能报告](../performance-report-2026-10-30.md#integer-join-direct-cost-20261120)

## 2026-11-20 · 用整数列连接时减少重复查找

例如用订单编号连接两张表。需要反复查找右表时，数据库会利用已经读过的记录找出相同编号。无需排序时，取够结果就停。

[使用手册](../MANUAL.md#整数等值连接) · [测试报告](../test-report.md#integer-join-lookup-20261120) · [性能报告](../performance-report-2026-10-30.md#integer-join-lookup-cost-20261120)

## 2026-11-20 · 连接和子查询也能读取继承表

在连接或子查询中使用父表时，也能查到多层子表里的记录。同一张表在查询里出现两次时，`ONLY` 只限制写了它的那一次。

[使用手册](../MANUAL.md#查询继承表) · [测试报告](../test-report.md#nested-inherited-tables-20261120) · [性能报告](../performance-report-2026-10-30.md#nested-inherited-tables-cost-20261120)

## 2026-11-20 · 查询父表时也会读到孙表

统计父表的记录时，会算上各层子表里的记录。排序和分页也会处理这些记录。加上 `ONLY` 就可以只查指定的表。

[使用手册](../MANUAL.md#查询继承表) · [测试报告](../test-report.md#inherited-table-source-20261120) · [性能报告](../performance-report-2026-10-30.md#inherited-table-source-cost-20261120)

## 2026-11-20 · 修复查询中的引号和文字拼接

在单表查询中，`upper('we''ird')` 会保留中间的引号，返回 `WE'IRD`。在文字前加上 `prefix:` 再转成大写，`AbA` 会变成 `PREFIX:ABA`。遇到 SQL 空值（`NULL`），结果仍是空值。

[使用手册](../MANUAL.md#基础查询) · [测试报告](../test-report.md#scalar-string-arguments-20261120)

## 2026-11-20 · 重启后会继续清理建表留下的旧文件

如果意外退出打断了清理，下次启动会继续删除已经用完的建表恢复文件，避免它们一直占用磁盘空间。

[测试报告](../test-report.md#create-undo-cleanup-20261120)

## 2026-11-20 · 找回表文件目录后可以继续恢复

意外退出后，如果启动时找不到保存表文件的外部目录，数据库会报错并保留恢复所需的记录。目录重新可用后，再启动就能继续清理还没提交的新表。

[使用手册](../MANUAL.md#建表) · [测试报告](../test-report.md#external-create-recovery-20261120)

## 2026-11-20 · 重启后会清理没有提交的新表

如果在事务里新建了普通表，还没提交数据库就意外退出，重启后之前已提交的数据仍可查询，原来的表名也能再次使用。

[使用手册](../MANUAL.md#建表) · [测试报告](../test-report.md#ordinary-create-durable-undo-20261120) · [性能报告](../performance-report-2026-10-30.md#ordinary-create-durable-undo-cost-20261120)

## 2026-11-20 · 保存表清单时可重试一次

如果新清单已写好，只是没能确认写入磁盘，数据库会再确认一次。重试仍失败时会报错。

[测试报告](../test-report.md#table-list-directory-sync-20261120) · [性能报告](../performance-report-2026-10-30.md#table-list-directory-sync-cost-20261120)

## 2026-11-20 · 建表时先把表定义完整写入磁盘

如果保存表定义时遇到同名文件，建表会报错并保留原文件。

[测试报告](../test-report.md#create-schema-publication-20261120) · [性能报告](../performance-report-2026-10-30.md#create-schema-publication-cost-20261120)

## 2026-11-20 · 归档缺失或损坏时，恢复操作会保留当前数据

例如，备份之后新增了一笔订单。如果找不到恢复所需的日志，数据库会报错，订单仍然可以查询。

[使用手册](../MANUAL.md#时间点恢复) · [测试报告](../test-report.md#pitr-stage-archive-20261120) · [性能报告](../performance-report-2026-10-30.md#pitr-stage-archive-cost-20261120)

## 2026-11-19 · 意外退出后保留已提交的表结构修改

如果数据库切换到新的日志文件后意外退出，重启时会继续读取这个文件，避免用旧备份覆盖已经提交的表结构修改。

[使用手册](../MANUAL.md#201-wal-归档与时间点恢复-pitr) · [测试报告](../test-report.md#wal-switch-terminal-recovery-20261119) · [性能报告](../performance-report-2026-10-30.md#wal-switch-terminal-recovery-cost-20261119)

## 2026-11-19 · 重复运行建表脚本时跳过多余备份

用 `CREATE TABLE IF NOT EXISTS` 再运行脚本，遇到已经存在的表会直接跳过。建表选项填错时，数据库会先报错，省去这次备份。

[使用手册](../MANUAL.md#建表) · [测试报告](../test-report.md#create-validate-before-backup-20261119) · [性能报告](../performance-report-2026-10-30.md#create-validate-before-backup-cost-20261119)

## 2026-11-19 · 恢复表结构时保留序列已经给出的编号

数据库异常退出后，如果需要撤销表结构修改，恢复时会保留仍存在的序列已经给出的编号，避免再次发放同一个值。

[使用手册](../MANUAL.md#7-事务控制) · [测试报告](../test-report.md#ddl-image-sequence-recovery-20261119) · [性能报告](../performance-report-2026-10-30.md#ddl-image-sequence-recovery-cost-20261119)

## 2026-11-19 · 修复临时表导致的重启失败

数据库异常退出后，重启时会清理确认是上次连接留下的临时表。已提交的普通表数据仍可读取。

[使用手册](../MANUAL.md#建表) · [测试报告](../test-report.md#temporary-table-crash-recovery-20261119) · [性能报告](../performance-report-2026-10-30.md#temporary-table-crash-cost-20261119)

## 2026-11-19 · 建表时为以后更新记录留出空间

用 `WITH (fillfactor = 90)` 建表，写入时会尽量留出约一成空间，方便以后更新记录。这个设置重启后仍然有效。

[使用手册](../MANUAL.md#建表) · [测试报告](../test-report.md#create-table-fillfactor-20261119) · [性能报告](../performance-report-2026-10-30.md#create-table-fillfactor-cost-20261119)

## 2026-11-19 · 插入记录遇到占用时，先试别的空位

如果原本要写入的位置正被占用，数据库会先试别的空位。有地方可写时，就不用等原来的位置腾出来。

[使用说明](../MANUAL.md#插入时如何找空位) · [测试报告](../test-report.md#insert-page-choice-20261119) · [性能报告](../performance-report-2026-10-30.md#insert-page-choice-cost-20261119)

## 2026-11-19 · 更新记录时，先在原来的位置附近找空位

如果原来的位置附近放不下更新后的记录，数据库会优先尝试之前记下的空位，减少从头查找的次数。

[使用说明](../MANUAL.md#更新时如何选择写入位置) · [测试报告](../test-report.md#update-version-placement-20261119) · [性能报告](../performance-report-2026-10-30.md#update-version-placement-cost-20261119)

## 2026-11-19 · 用另一张表更新或删除记录时，可以先按编号查找

例如，根据付款表更新或删除某笔订单。如果订单号是整数主键，数据库可以先通过索引找到订单，再检查付款表中的条件。

[使用说明](../MANUAL.md#按整数主键更新或删除) · [测试报告](../test-report.md#joined-primary-key-target-20261119) · [性能报告](../performance-report-2026-10-30.md#joined-primary-key-cost-20261119)

## 2026-11-19 · 同时修改同一条记录时，会按新值再检查

默认设置下，按另一张表更新或删除记录时，如果有人先修改并提交了这条记录，数据库会用新值再次检查条件。条件不再成立时，就跳过这条记录。

[使用说明](../MANUAL.md#同时修改同一行) · [测试报告](../test-report.md#joined-row-writes-20261119) · [性能报告](../performance-report-2026-10-30.md#joined-row-write-cost-20261119)

## 2026-11-19 · 同时改一条记录，后一次按新值处理

默认设置下，如果另一个连接先改了这条记录，等它提交后，更新或删除会用新值再检查条件。记录已被删，或者条件不再成立，就跳过它。

[使用说明](../MANUAL.md#同时修改同一行) · [测试报告](../test-report.md#same-row-writes-20261119) · [性能报告](../performance-report-2026-10-30.md#same-row-write-cost-20261119)

## 2026-11-19 · 按编号修改或删除记录时少读数据

例如按订单号删除一条订单。如果订单号是整数主键，数据库可以用索引找到这条记录，省去逐页查找。

[使用示例](../MANUAL.md#按整数主键更新或删除) · [测试报告](../test-report.md#integer-primary-key-mutation-20261119) · [性能报告](../performance-report-2026-10-30.md#integer-primary-key-mutation-cost-20261119)

## 2026-11-19 · 可以查看分区表的统计更新进度

更新分区表的统计信息时，可以看到已经处理了多少个分区，以及当前分区读到了哪里。

如果要求额外的进程一起整理表，`VACUUM FULL` 会提示此选项不受支持。

[使用示例](../MANUAL.md#查看表维护进度) · [测试报告](../test-report.md#partition-analyze-vacuum-parallel-20261119) · [性能报告](../performance-report-2026-10-30.md#partition-analyze-observation-cost-20261119)

## 2026-11-19 · 整理表时少花时间找空位

用 `VACUUM FULL` 整理表时，数据库会记住哪里还有空位，搬动记录时少找几次。

[使用示例](../MANUAL.md#分开清理主表和长值) · [测试报告](../test-report.md#vacuum-full-placement-20261119) · [性能报告](../performance-report-2026-10-30.md#vacuum-full-placement-cost-20261119)

## 2026-11-19 · 可以查看表清理的进度

清理表或更新查询统计时，可以从另一个连接查看正在处理哪张表、进行到了哪一步。

[使用示例](../MANUAL.md#查看表维护进度) · [测试报告](../test-report.md#maintenance-progress-views-20261119) · [性能报告](../performance-report-2026-10-30.md#maintenance-progress-views-cost-20261119)

## 2026-11-19 · 可以单独更新几列的统计

数据只改了几列时，可以只更新这些列的统计。数据库用这些统计选择怎样查找数据。

[使用示例](../MANUAL.md#只更新指定列的统计) · [测试报告](../test-report.md#vacuum-target-columns-20261119) · [性能报告](../performance-report-2026-10-30.md#vacuum-target-columns-cost-20261119)

## 2026-11-19 · 一次整理就能收回表和长文本的空间

运行 `VACUUM FULL` 可以同时收回两处空闲空间，一处在表文件里，另一处在单独存放长文本等大内容的文件里。

[使用示例](../MANUAL.md#分开清理主表和长值) · [恢复测试](../test-report.md#vacuum-combined-full-20261119) · [性能报告](../performance-report-2026-10-30.md#vacuum-combined-full-cost-20261119)

## 2026-11-18 · 删除长文本后，可以单独腾出磁盘空间

删除大量单独存放的长文本后，可以只缩小存放这些内容的文件，把空出的空间还给磁盘。

[使用示例](../MANUAL.md#分开清理主表和长值) · [恢复测试](../test-report.md#vacuum-toast-full-20261118) · [性能报告](../performance-report-2026-10-30.md#vacuum-toast-full-cost-20261118)

## 2026-11-18 · 清理表时，可以选择清理哪些数据

用 `VACUUM` 时，可以只清理表里的普通数据，也可以只清理单独存放的长文本。还可以单独更新查询用的统计信息。

[使用示例](../MANUAL.md#分开清理主表和长值) · [测试报告](../test-report.md#vacuum-process-options-20261118) · [性能报告](../performance-report-2026-10-30.md#vacuum-process-options-cost-20261118)

## 2026-11-18 · 清理表时可以少读一遍数据

如果表没有单独存放长文本等大内容，`VACUUM` 会省去检查这些内容的一遍读取。

[使用示例](../MANUAL.md#清理表占用的空间) · [测试报告](../test-report.md#vacuum-empty-toast-20261118) · [性能报告](../performance-report-2026-10-30.md#vacuum-empty-toast-cost-20261118)

## 2026-11-18 · 整理表后，范围查询可以少读数据

运行 `VACUUM FULL` 整理表后，符合条件的查询可以马上用 BRIN 索引跳过无关数据。

[使用示例](../MANUAL.md#重写表后的-brin-查询) · [测试报告](../test-report.md#brin-vacuum-full-generation-20261118) · [性能报告](../performance-report-2026-10-30.md#brin-vacuum-full-generation-cost-20261118)

## 2026-11-18 · 写入数据时少找几遍索引文件

新增、修改或删除数据时，数据库会一起查找相关的索引文件，少做几次重复查找。新增列、删除列和清空表时也有同样的改进。

[使用手册](../MANUAL.md#写入后的索引维护) · [测试报告](../test-report.md#specialized-index-discovery-20261118) · [性能报告](../performance-report-2026-10-30.md#specialized-index-discovery-cost-20261118)

## 2026-11-18 · 按编号翻页时少排一次序

用整数主键翻页时，如果索引给出的记录已经排好，数据库就直接按这个顺序返回。

[使用示例](../MANUAL.md#查看分页是否复用索引顺序) · [测试报告](../test-report.md#presorted-integer-primary-key-page-20261118) · [性能报告](../performance-report-2026-10-30.md#presorted-integer-primary-key-page-cost-20261118)

## 2026-11-18 · 翻页时可以跳过空值

例如只看有备注的记录，数据库可以按主键顺序查找，凑够一页就停。

[使用示例](../MANUAL.md#翻页时跳过空值) · [测试报告](../test-report.md#integer-primary-key-null-filter-20261118) · [性能报告](../performance-report-2026-10-30.md#integer-primary-key-null-filter-cost-20261118)

## 2026-11-18 · 同一条分页查询可以反复用

每次传入上一页最后一个整数主键，数据库就从对应的位置继续查找。

[使用示例](../MANUAL.md#重复执行带参数的分页) · [测试报告](../test-report.md#prepared-integer-primary-key-range-20261118) · [性能报告](../performance-report-2026-10-30.md#prepared-integer-primary-key-range-cost-20261118)

## 2026-11-18 · 从上一页最后一个编号接着查

如果主键是整数，把上一页最后一个编号写进 `WHERE`，查询就能从下一条开始。可以从小到大或从大到小，也可以同时指定起点和终点。

[使用示例](../MANUAL.md#从上页主键继续读取) · [测试报告](../test-report.md#integer-primary-key-range-20261118) · [性能报告](../performance-report-2026-10-30.md#integer-primary-key-range-cost-20261118)

## 2026-11-18 · 只查一页，取够就停

按整数主键排序时，新建或重建的索引可以跳过这一页之后的记录。已有索引可以继续用，也可以通过 `REINDEX TABLE` 重建。

修复了添加主键成功后，进程突然中断可能导致重启后无法按主键查找的问题。

[使用示例](../MANUAL.md#按整数主键翻页) · [测试报告](../test-report.md#signed-primary-key-prefix-20261118) · [性能报告](../performance-report-2026-10-30.md#signed-primary-key-prefix-cost-20261118)

## 2026-11-18 · 查一页时少读表记录

按整数主键排序时，可以先找到当前页的编号，再读取对应的表记录。需要读取较早的数据版本，或索引不可用时，数据库会从表中查找并排序。

[使用示例](../MANUAL.md#按整数主键翻页) · [测试报告](../test-report.md#integer-primary-key-page-20261118) · [性能报告](../performance-report-2026-10-30.md#integer-primary-key-page-cost-20261118)

## 2026-11-18 · 排序时少做数组转换

部分查询会先排序，再转换实际需要的数组。比如只取排序后的第一行时，后面行的无效数组不会提前报错。如果排序本身要用到转换结果，仍会先转换。

[使用示例](../MANUAL.md#排序后再转换数组) · [测试报告](../test-report.md#ordered-projection-20261118) · [性能报告](../performance-report-2026-10-30.md#ordered-projection-cost-20261118)

## 2026-11-18 · 能把更多查询结果写入表

部分 `INSERT … SELECT` 语句现在可以先连接多张表，再写入结果，并保留数组的下标、类型和空值。用 `LIMIT` 指定写入几行时，取够就停止。

[使用示例](../MANUAL.md#从包含表连接的子查询写入) · [测试报告](../test-report.md#nested-insert-20261118) · [性能报告](../performance-report-2026-10-30.md#nested-insert-cost-20261118)

## 2026-11-18 · 按整数数组匹配时少检查一些行

用整数数组连接两张表时，数据库可以先找出可能匹配的行，减少逐行比较。多条记录匹配时仍会各自返回。内存不足时会继续逐行比较。

[测试报告](../test-report.md#array-lookup-20261118) · [性能报告](../performance-report-2026-10-30.md#array-lookup-cost-20261118)

## 2026-11-18 · 整数数组连接少做重复工作

用整数数组连接表时，可以更早跳过不匹配的行，省去重复解析数组和复制整行。普通查询写入也可原样复制外联接产生的同域空值，目标列自己的 `NOT NULL` 仍会检查。[测试](../test-report.md#integer-array-join-20261118) · [性能](../performance-report-2026-10-30.md#integer-array-join-cost-20261118)

## 2026-11-18 · 连接表时保留数组类型

用 `JOIN … USING` 连接数组列时，结果保留正确的数组类型、长度限制和列来源。两列使用同一种数组规则时，原样复制已经检查过的值可省掉重复检查。不同的基础数组类型需要先显式转换。[使用示例](../MANUAL.md#用数组列连接表) · [测试](../test-report.md#array-using-20261118) · [性能](../performance-report-2026-10-30.md#array-using-cost-20261118)

## 2026-11-18 · 修复子查询中的数组读写和排序

读取或复制子查询的数组时会保留类型、下界和空值。排序和去重按元素的实际值处理，比如 `{2}` 排在 `{10}` 前面。通过视图复制数组仍有已知问题。[使用示例](../MANUAL.md#从子查询读取和复制数组) · [测试](../test-report.md#derived-arrays-20261118) · [性能](../performance-report-2026-10-30.md#derived-array-cost-20261118)

## 2026-11-18 · 给数组加默认值和检查规则

可以把一套数组默认值和检查规则用在多张表里。非法数组默认值会在设置时报错。原样复制已通过检查的数组时会保留检查结果。对现有非空表添加这种列，以及修改域规则，仍属于待实现的操作。[使用示例](../MANUAL.md#给数组设置默认值和约束) · [测试](../test-report.md#array-domains-20261118) · [性能](../performance-report-2026-10-30.md#array-domain-cost-20261118)

## 2026-11-17：修复查询结果中的名称显示

类型和表引用的查询结果显示对应名称，保留内部排序、去重和临时结果使用的编号。补齐引用数组比较、临时表字段类型和父子表统一排序分页，增加客户端、事务和重启回归。当时的数组域、视图写入、继承 CAST 和来源属性差异见该批记录；本次测量未证明稳定提速。[测试报告](../test-report.md#stored-reference-output-20261117)、[性能报告](../performance-report-2026-10-30.md#stored-reference-output-cost-20261117)。

## 2026-11-17：减少查询中未使用字段的处理

表达式省去未引用字段的 REGTYPE/数组转换，保留已引用字段的转换时机；生成列、输出强制转换和未知语法节点采用原有处理。新增按需取列接口、真实类型/生成列测试，以及保留全部预期的函数参数缺口脚本。原有参数问题仍开放，该次记录的裸引用显示问题见上方后续修复。[测试报告](../test-report.md#scalar-storage-demand-20261117)、[性能报告](../performance-report-2026-10-30.md#scalar-storage-demand-cost-20261117)。

## 2026-11-17：减少函数查询的额外开销，修复目录写入故障

函数查找改为只复制需要的 schema 列表。修复内存不足时可能把不完整目录内容写入文件的问题，新增快照、回滚和内存故障测试。选定查询和重启对照完成；原有函数存储测试失败及与 PostgreSQL 的差异仍保留。[测试报告](../test-report.md#namespace-snapshot-20261117)、[性能测试报告](../performance-report-2026-10-30.md#namespace-snapshot-cost-20261117)。

## 2026-11-17：补充数据读取测试和性能测试结果

新增 22 项数据读取检查，覆盖空值、空字符串和部分字段读取等情况。尝试的两种优化未能带来稳定提速，因此保留原来的实现。报告列出了全部结果，包括变慢的查询，以及此前已有、仍未修复的长文本存储测试失败。[测试报告](../test-report.md#row-directory-reuse-20261117)、[性能报告](../performance-report-2026-10-30.md#row-directory-reuse-cost-20261117)。

## 2026-11-17：修复损坏数据被当成正常值返回的问题

读取字段时，如果记录字段位置的信息已损坏，现在会报错，避免返回空字符串或错误文本。新增损坏数据、空值、事务和重启测试；没有运行完整测试套件。性能测量有快有慢，波动较大，暂不能确认提速。详见[测试报告](../test-report.md#variable-row-directory-20261117)与[性能报告](../performance-report-2026-10-30.md#variable-row-directory-cost-20261117)。

## 2026-11-08：记录并发访问中尚未修复的问题

检查了多个事务争用数据、内存不足，以及准备提交的事务移交锁时的行为。发现的问题尚未修复，测试方法、结果和限制见[测试报告](../test-report.md#native-lock-fault-review-20261108)。

## 2026-11-08：普通表达式和行格式差距复核

扩展 PostgreSQL 对照，记录函数参数副作用、活动查询中的表结构修改及项目私有变长字段损坏的错误成功值；这些缺口均未修复，实测范围和限制见[测试报告](../test-report.md#ordinary-scalar-effects-20261108)。

## 2026-11-08：行读取页帧生命周期

按行号读取时在复制数据结束前保持缓冲页固定，并在普通和可见行读取的异常路径释放 pin。新增针对多页、NULL 和分配失败的原生回归；协议与冷重启对照、尚未解决的并发边界见[测试报告](../test-report.md#row-read-page-pin-20261108)。有限查询性能对照波动较大，不能判断性能变化，详见[性能报告](../performance-report-2026-10-30.md#row-pin-query-cost-20261108)。

## 2026-11-08：零宽查询和函数参数诊断

补充与 PostgreSQL 的零宽结果、TOAST 需求及函数参数反例；所测写入／冷重启控制和未完成范围见[测试报告](../test-report.md#zero-projection-argument-audit-20261108)。投影语法缓存候选未证明收益并未采纳，计时与限制见[性能报告](../performance-report-2026-10-30.md#projection-syntax-rejected-20261108)。

## 2026-11-08：numeric 十进制对数

为 numeric `ln`、`log` 和 `log10` 引入十进制计算，补充协议、默认值、回滚与冷重启回归。已测范围、1000 位限制和诊断差异见[测试报告](../test-report.md#numeric-log-decimal-20261108)；新旧查询性能测量波动及负向结果见[性能报告](../performance-report-2026-10-30.md#numeric-log-cost-20261108)。

## 2026-11-08：PostgreSQL 小表查询对照

补充 PostgreSQL 18.6 与 D43 单连接小表查询的有限性能对照，包括未达计时门槛的查询及共享主机限制；原始记录留在本地。[性能报告](../performance-report-2026-10-30.md#pg18-d43-cross-20261108)。

## 2026-11-08：开源仓库清理

将 benchmark 脚本、原始数据、压缩证据及其生成索引移出 Git 跟踪并加入忽略规则；本机已有文件保留。移除误跟踪的 Python 字节码、日志和测试数据。保留项目代码、测试夹具、构建脚本和文字报告；历史提交中的大对象不会因新提交自动消失。

## 2026-11-08：内置函数签名缓存

内置函数的固定签名改为只读、进程生命周期的共享声明，避免在绑定和调用时反复创建；数组位置函数的参数相关签名仍逐次生成，同名函数覆盖和参数求值路径保持既有语义。选定回归与异常分配注入的范围见[测试报告](../test-report.md#d43-signature-cache-20261108)。

在共享主机上，同项目新旧版本的 64 行查询中，部分函数有改善，但旧版自身漂移较大，不能据此宣称全库提速；逐项结果与限制见[性能报告](../performance-report-2026-10-30.md#d43-signature-cache-20261108)。D43 的对数精度与零列缺陷当时仍未修复，详见测试报告。

## 2026-11-08：十进制指数与浮点函数类型

`exp(numeric)` 改用十进制计算，保留 PostgreSQL 18.6 的结果标度与中间舍入行为；`exp`、`ln`、`log` 和 `log10` 按参数类型区分 numeric 与 double precision 重载。此前 `exp(100::numeric)` 和 `exp(-40::integer)` 的错误结果可能被写入默认值，现有针对这些示例的查询及持久化回归用于防止再次发生。

本项目 Numeric 的有效精度和 scale 仍各限 1000 位，部分 PostgreSQL 可计算的结果返回 `22003`；D40 的 `ln`／`log` 高精度数值路径存在差距（当前状态见上方），D39 的部分 binary Numeric 输入边界在 D40 尚未重新验证。有限测试不代表全面 PostgreSQL 兼容；六条简单 SQL 的新旧测量波动较大，部分变慢，不能宣称全库提速。详见[测试报告](../test-report.md#d40-numeric-exp-20261108)及[性能报告](../performance-report-2026-10-30.md#d40-numeric-exp-cost-20261108)。

## 2026-11-08：大数格式与除法（D39 历史）

本轮修复部分大 numeric 定点／`V` 格式在展示补零或移位时触及项目内部精度上限的问题；限定的模板与类型现在按十进制舍入。整数长除法改为复用局部余数缓冲区，减少反复分配；不改变 1000 位上限。`exp`／`ln`／`log` 不再把部分超出 double 范围的 numeric 静默当成零，精确的 10 的幂采用逐位验证和范围检查。无法精确支持的部分输入会明确返回 `22003`，不是 PostgreSQL 等价。

**D39 历史风险：** `exp(100::numeric)` 曾与 PostgreSQL 不同，某些 integer／float8 的极小 `exp` 曾错误返回零，这些值可作为默认值持久化。后续实现及当前限制见上方最新状态；D39 并未解决完整十进制超越函数、默认值来源或复杂格式模板。

D39 正常冻结候选的 61 个选定原生入口与 27 组既有协议对照通过，完整套件未运行。针对定点格式的每版本 1,365 个动作涵盖直接查询、事务和冷重启，已测 `FMPL` 默认值与 PG 一致；复杂模板仍有差距。组件基准有 CPU 改善，真实 SQL 窗口有快有慢且漂移明显，不能声称整体数据库提速。详情见[测试报告](../test-report.md#d39-numeric-20261108)与[性能报告](../performance-report-2026-10-30.md#d39-numeric-cost-20261108)。



## 2026-11-08：NaN、科学数字格式与目录扫描

本轮修正 `div(NaN, 0)` 的处理顺序：NaN 先于零除数处理；有限值和无穷除以零仍报 `22012`。简单 `9`／`0`／小数点模板的 numeric 和 bigint `EEEE`／`eeee` 科学记数格式改为精确十进制舍入，避免极大或极小值因转换成二进制浮点而静默显示为零。integer 等其他类型仍沿原路径；含 `G`、引号、`FM` 等复杂模板的既有差异未在本轮解决。

Linux 上，目录发布状态的一次扫描复用已打开的父目录句柄，仍逐个检查目录文件的身份和时间戳，并在结束前核对路径仍指向同一目录；描述符不可用时回退旧检查路径，非 Linux 保留旧路径。扫描期间目录换出后又换回等竞态仍不能保证检出，不能称作跨进程线性一致。

D37 正常冻结候选的 58 个选定原生入口实际退出 0；27 组既有协议的 1,105 对回复没有未解释变化。NaN 的 82 个动作在 PG18.6 对照中结果、SQLSTATE 和事务状态一致；简单科学格式的 210 个样例与 PG 的结果及描述符一致。完整套件未运行，其他模板、无约束 numeric 范围、错误回复帧及默认值来源仍有差距。此前文档称 `div(NaN,0)` 不同属于历史结果，已被本节覆盖。详情见[测试报告](../test-report.md#d37-numeric-catalog-20261108)和[性能报告](../performance-report-2026-10-30.md#d37-catalog-scan-20261108)。



## 2026-11-08：数值范围和 to_char 默认值

本轮修正部分 numeric 范围错误被 DEFAULT 当作字面量回退的问题：已求值的算术范围异常转换为 `22003`，整数商和余数使用直接整数除法，避免舍入或过大的中间乘积；`to_char` 已绑定的数值格式化范围异常也转换为 `22003`。这些处理仅覆盖对应异常和已测路径，其他无结构错误仍可能回退原文。旧式原生默认值兼容有变化：原文恰为这些会越界的表达式时，现在报错。

PostgreSQL 18 的无约束 numeric 支持的范围远大于项目当前 1000 位内部上限；合法输入、中间值和结果都可能触及项目限制。[PostgreSQL 数值类型](https://www.postgresql.org/docs/18/datatype-numeric.html)。`div(NaN, 0)` 的既有差异、其他函数的未结构化错误回退、目录锁等待和 `pg_attrdef.adbin` 等差距仍未解决。旧 D30 正文对所测算术默认值“写入原文”的描述属于历史结果，已由本节局部修复；不代表所有默认值问题均已修复。

D35 冻结候选 55 个标准原生入口与 1 个二进制入口均实际退出 0；11 组数值和默认值协议对照、27 组 D34→D35 逐动作比较和选定 SSI 对照已完成。`to_char` 大数默认值现返回 `22003`，已测 INSERT、UPDATE、批量插入和 ADD COLUMN 不再写入 SQL 原文；PostgreSQL 对该合法输入返回格式化值，仍不等价。未运行完整测试套件。详细计数、旧失败与性能测量限制见[测试报告](../test-report.md#d35-numeric-tochar-20261108)及[性能报告](../performance-report-2026-10-30.md#d35-numeric-tochar-performance-20261108)。



## 2026-11-08：D30 目录投影与活动事务退出（草稿）

本轮对普通 `pg_attrdef`／`pg_depend` SELECT 使用实际目录字段的按需快照，声明与数据在同一把锁下复制；公共完整快照仍保留默认表达式和依赖。`pg_attrdef.adbin` 的 PostgreSQL 节点树仍未实现，不声称目录完整等价。活动事务与 SSI 登记改为进程寿命，避免全局数据库对象退出时访问已析构的登记容器。

D28 新投影测试因误以为 ALTER 后目录行顺序不变而断言失败，原进程真实退出 `-11`；隔离 ASan 运行时拦截重放实际退出 `-6`（未强杀），报告活动事务登记容器在退出时二次释放。D29 修正测试的列身份断言，但未修生产退出问题；D30 对普通及 SERIALIZABLE 活动事务正常退出、重启后未提交行不可见／已提交前缀保留、后续写入提交作了实际控制，普通和 ASan runtime-only 均实际退出 0。后者仅加载 ASan 运行时库，不是全核心插桩；记录保留原有失败。

D30 实际通过 52 个选定标准原生入口及 1 个独立二进制入口，合计 53；23 组协议与 D28 的 994 条成对回复在行、tag、SQLSTATE、Ready、T7 和错误／通知上相同。针对投影的 PG／D27／D28／D30 热冷对照共 76 条回复，按实际 OID 对应后选定行、tag、SQLSTATE、Ready 无差异，但 PG 原始行描述符 T7 仍有 4 项差异。完整发现审计的 2,023 条回复包含历史和参照，不能说成 2,023 条新测试；未运行完整测试套件。

已知缺陷仍未修复：合法默认表达式 `(('1e500'::numeric * '1e500'::numeric)::text)` 在 PostgreSQL 18.6 得到 1001 位结果，而 D27／D28／D30 会把 SQL 源文写入 TEXT；现有无约束 numeric、持久默认值来源和无 SQLSTATE 回退均需继续修复。并发对照中 PostgreSQL 可在另一会话 DDL 未提交时立即读取旧目录，D27／D28／D30 的同类查询等待超过 5 秒，ROLLBACK 后才返回；未采集线程等待栈，库级锁路径只是依据代码和时间顺序的推断。

仅对选定单连接暖缓存工作负载测量：D27→D30→D27 固定顺序的目录读取窗口为 27 个实际正常退出进程、27,648 条 SQL；事务窗口为 9 个进程、3,456 条计时 SQL，另有 324 条控制 SQL。两窗口完整回复字节一致、无 mismatch。各场景结果有正有负，ordinary `pg_attrdef` 相对前／后基线墙钟分别退化 5.8%／6.5%，两项生产变更同时存在且每角色仅 3 次，不能据此归因或证明投影改善，也不能宣称整体提速或与 PostgreSQL 性能等价。


## 2026-11-08：DEFAULT 错误与目录快照（D27，未接受草稿）

本轮修正 INSERT 遗漏列 DEFAULT 求值中已有 SQLSTATE 或有效结尾 SQLSTATE 标记的错误传播，并对 substring 负长度保留 `22011`；目录声明读取按需省去 DEFAULT 对象图复制，公共默认快照仍完整。没有 SQLSTATE 且没有有效标记的旧/native 求值失败仍可退回原始字面量；域、旧数据及全部错误类型不构成全面兼容承诺。

D24 的 `catalog_default_snapshot_demand_test` 实际退出 `-11`，诊断指向进程退出时内置目录声明生命周期问题；D27 的 ASan 只注入运行时库而非全核心插桩，该控制正常退出 0，不能称为完整 ASan 构建。D26 的 `regexp_replace('abc','[','z')` DEFAULT 在热态和冷重启后均错误写入表达式文本；D27 返回 PostgreSQL 的 `2201B` 且未写入行。历史失败记录保留。

最终 D27 49 个常规原生入口加 1 个二进制控制，共 50 个实际退出 0；22 个协议族独立审计覆盖 1,998 SQL、76 个正常结束 Main。五族 DEFAULT 错误独立对照记录 342 SQL、48 个正常结束 Main，所比较语义字段没有候选差异；两个族的原始行描述符 T7 仍有差异，不能称为完整 wire 或 PostgreSQL 等价。未运行完整测试套件，功能仍为未接受草稿。 指定成本测试为共享服务器暖缓存、单连接、32 行热表：D23 与 D27 按每场景旧版前/新版/旧版后各 3 个进程固定顺序执行，共 27 个正常结束 Main、36,720 条 SQL；各场景完整回复字节一致。24 组墙钟和 CPU 结果有正有负，narrow 前后基线波动尤大；没有证明整体加速，也没有 PostgreSQL 速度对比。 [完整证据](../performance-report-2026-10-30.md#default-runtime-snapshot-evidence-20261108)。


## 2026-11-07：DEFAULT 对象依赖（P43/D23，未接受草稿）

- 增加独立的持久默认值身份、所属列自动依赖和真实对象常量正常依赖；SET DEFAULT更换身份，DROP DEFAULT／删列／删所属表清理对象，列压缩时重映射所属序号。
- 绑定REGCLASS／REGTYPE常量及实际内建nextval参数，保留显式TEXT的运行期查找；选定RESTRICT／CASCADE、SERIAL、NULL默认值、回滚和冷读通过新回归。
- 46项原生入口actual0、两份正式协议脚本通过，正常性能NOTRUN。原始大JSON仍仅跟踪gzip，另清理build冗余副本。[证据和未完项](../performance-report-2026-10-30.md#attribute-default-objects-draft-20261107)。


<!-- P43-D20 unaccepted draft checkpoint -->
## 2026-11-07：旧物理数组目录与首次启动修复（P43/D20，草稿）

- 直接读取持久schema核实数组元素，完整预检后同步真实数组OID、物理属性和已有类型依赖；保留长度修饰符、统计设置及合法存储／排序规则，用户定义类型保留其目录声明。纯冷读仍显示原始存储值。
- 修复全局引擎早于动态类型映射初始化时查找返回0的问题；新增真实新进程启动回归。发布后的冲突拒绝修复，失败不暴露部分修改。
- 42个选定原生入口、正式35／9条协议回归及真实旧库21条操作链通过。D19原断连失败、初版审计器错误均保留。正常性能NOTRUN，原273项不关闭；[证据与边界](../performance-report-2026-10-30.md#physical-array-catalog-upgrade-draft-20261107)。


<!-- P43-D18 unaccepted draft checkpoint -->
## 2026-11-07：P43/D18 草稿版本检查点（未接受）

- 保存身份列 DEFAULT／序列类型参数／REGCLASS 值和系统目录实现草稿；校正实际目录的6个 `C` 排序规则字段，并从真实绑定来源生成 `pg_type` 的协议来源信息。
- 39个选定原生入口、35条身份冲突与9条目录正式协议回归实际通过；全套未运行，正常性能 `NOTRUN`，不关闭功能项。
- REGCLASS 默认依赖、旧数组元数据迁移、序列完整生命周期、生成列 ALTER TYPE 和其他协议／恢复缺口继续开放。默认程序不变、未推送。证据与边界见[报告](../performance-report-2026-10-30.md#identity-sequence-catalog-draft-20261107)。


## 2026-11-07：无写入事务提交优化（P42，partial）

- 为同一WAL owner记录事务起始位置，严格无变更条件下省去无用COMMIT／CLOG发布；写入、DDL、序列与TEMP终止动作保留保守路径。
- 新正式原生回归验证零WAL、完整数据、并发快照、真实fsync和新进程恢复；95条SQL旧新逐字节相同，33个选定原生入口仍有2项未通过。
- [性能报告](../performance-report-2026-10-30.md#no-effect-transaction-publication-20261107)保留621次新正常时钟、135行比较及全部负向；八份原文只插入新块，新增压缩证据，校验后清理本批副本。原273状态与所有用户暂缓保持，默认程序未提升，Goal active。

<!-- P41 large-varchar-toast-search begin -->
<a id="large-varchar-toast-search-current"></a>
## 2026-11-07：VARCHAR声明／长值与TOAST搜索

TOAST每次写入一个长值时，等长2KB分块从本次上一个成功页继续搜索，避免每块重新扫描前面的已满页；较短末块从头寻找空洞，插入／索引失败仍保留原回退。游标不跨值保存，页格式、Fletcher-16校验、zlib、WAL／CRC32C、锁与持久化屏障保持。这个局部游标没有实现PostgreSQL关系级FSM或bulk-insert完整策略。

本批功能有进展，长值写入部分提速；全面提速尚未成立。新增1MiB混合插入墙钟中位1801.508072ms，相对旧bf9首测／同旧回测-10.720%／-10.799%；更新RETURNING 411.759537ms，-13.372%／-12.280%；重新插入1431.222130ms，-9.197%／-10.414%。对应服务器CPU分别-12.689%／-12.822%、-20.934%／-21.267%、-12.666%／-12.762%。

负向保持OPEN：新长值DELETE RETURNING墙钟43.553088ms，+9.954%／+23.830%，服务器CPU+67.962%／+39.067%；首次VACUUM墙钟25.753918ms，+22.574%／+1.265%；FULL墙钟218.226818ms，+32.204%／+21.215%，服务器CPU+7.756%／+1.774%。新增完整值读取墙钟+2.080%／-2.014%，结果混合。通用270项矩阵的30个区域，墙钟6低于两旧／18高于两旧／6居间；服务器CPU10／8／12，客户端CPU6／14／10。没有排除、重采或把漂移归因为已证实的产品原因；全部负向与原因继续开放。

旧typeMod=-1按原dsize字符上限读取，不从65535猜测成无界；新显式正长度和私有-2保存在已有ITM1扩展，-2输出PG时为-1。旧数据可以由新版读取；旧程序没有识别这些新VARCHAR修饰符，不能承诺降级读取新写的schema。旧无界意图缺少可判定来源时不自动迁移，须明确新DDL／ALTER。名义dsize、SQL字符数和实际UTF8字节数分别处理。没有改变元组布局、校验、TOAST指针格式或WAL格式；仍是项目自定义存储，不是PG物理格式等价。

原273状态不变，新增partial历史291。[完整报告](../performance-report-2026-10-30.md#large-varchar-toast-search-20261107)。Goal active。
<!-- P41 large-varchar-toast-search end -->

<!-- P40 vacuum-full-relation-snapshot begin -->
<a id="vacuum-full-relation-snapshot-current"></a>
## 2026-11-07：FULL限定关系刷盘与可回退硬链接备份

普通VACUUM FULL在备份前与重建后，只刷新目标逻辑关系及其分区／TOAST缓存，避免把其他表的脏页一并刷出。物理文件已同步，且在任何重建写入前全部unlink：这些文件优先用硬链接保留旧inode作为回滚映像，失败则完整复制；schema和specialized-dirty元数据继续独立复制。每份备份的fsync、完整大小／模式／SHA256校验，以及manifest、pending、替换文件／schema、WAL、COMMIT和undo的持久化顺序全部保留。本批只改TableManage.cpp的vacuumFull，没有修改全局缓存、index_file、WAL格式、CRC或恢复授权规则。

本批只证明固定字段FULL墙钟低于两侧旧版：-11.57%／-1.51%；单长／多长FULL服务器CPU均较低，墙钟各为-3.35%／+1.84%、-1.35%／+3.87%，结果混合。没有证明数据库全面提速，也没有追回P39相对更早84bb的全部恢复成本。

明显负向保持OPEN：首次普通VACUUM多长字段墙钟C1中位67.010218ms，旧c8ca首测30.951480ms／回测25.722458ms，即+116.501%／+160.512%。原三次样本分别为C1 [71.510152,26.679347,67.010218]ms、旧首测[35.992784,30.951480,25.821788]ms、旧回测[25.722458,23.927581,29.365169]ms，全部保留。单长字段大批重新插入的墙钟也+51.70%／+58.00%。未因负向重跑、排除样本或更改预期。

新增完整值／冷开／脏页owner／复制回退正式测试，原273状态不变，新增partial历史290，Goal active。[报告](../performance-report-2026-10-30.md#vacuum-full-relation-snapshot-20261107)。
<!-- P40 vacuum-full-relation-snapshot end -->

<!-- P39 vacuum-full-wal-generation begin -->
<a id="vacuum-full-wal-generation-current"></a>
## 2026-11-07：FULL物理代次与持久化回滚

修复普通VACUUM FULL仍沿用旧物理身份、冷启动把旧页镜像重放到压缩后堆的问题。每次重写分配新物理代次；同一内部事务记录出生、旧代次退休意图／完成及COMMIT。替换前先持久化只属于该关系的原文件、完整模式／大小／SHA256清单及pending记录，替换文件与schema全部落盘后才提交。失败和未提交崩溃先恢复旧文件／schema，再重放WAL；已提交只清理备份。完成回滚的durable receipt防止遗留备份覆盖后续已提交DML。旧09 schema仅在FULL成功时发布新代次及专门的0x23完成记录，普通旧名称重用仍拒绝错误归属。没有放宽CRC、物理身份或页缺口校验。

新增vacuum_full_cold_recovery_test使用同一源码对照：旧84bb两种情形均在首次冷开出现重复可见主键（父actual1，4个子阶段已执行／2失败／2后续NOTRUN）；C1为6个子阶段全部符合实际终态，正常关闭或主动SIGKILL -9后连续两次新进程冷开全值／NULL／主键通过。原堆352256字节（43页）压到32768字节（4页），之后真实UPDATE到1MiB TEXT、INSERT、DELETE并提交。两份WAL共1194条独立CRC32C核对，旧代次578个页镜像最大块42、新代次7个镜像，退休完成及提交顺序正确，0个检查点，不能归因于checkpoint绕过。

本批没有证明全面提速。270项原样读写矩阵保留27个全新数据库、54个正常Main及1098条完整回复。30个区域的墙钟：7低于两旧／13高于两旧／10居间；服务器CPU：5低于两旧／14高于两旧／11居间；客户端CPU：7低于两旧／12高于两旧／11居间。所有90项比较均列出，性能原因OPEN。 vacuum-full-fixed墙钟 +64.55%／+78.39%；vacuum-full-fixed服务器CPU +10.12%／+10.45%；vacuum-full-single墙钟 +78.30%／+112.77%；vacuum-full-single服务器CPU +17.97%／+38.94%；vacuum-full-overflow墙钟 +131.53%／+114.90%；vacuum-full-overflow服务器CPU +18.05%／+13.79%（相对旧84首测／同旧回测，正数为更慢）。

原273状态不变，新增partial历史289，Goal active。[报告](../performance-report-2026-10-30.md#vacuum-full-wal-generation-20261107)。
<!-- P39 vacuum-full-wal-generation end -->

<!-- P38 scalar-text-logical-limit begin -->
<a id="scalar-text-logical-limit-current"></a>
## 2026-11-07：解开标量TEXT逻辑值与名义堆宽度

修复标量TEXT把持久化名义宽度65535误当逻辑值上限的问题：统一的字符字节限制函数对非数组TEXT使用1,073,741,819字节上限，并让旧式UPDATE校验也使用该函数。既有TOAST读回、插入和行构造因此一致处理完整长值；表结构dsize仍为65535，内联引用和存储格式不变。实际验证到1MiB，未进行接近1GiB的端到端容量验证。旧数据可由新程序读取；旧程序不能读取新写入的超64KiB TEXT，不能据此承诺降级后的值兼容。

新增large_text_toast_test在同一冻结源码上形成33检查：旧版21失败／actual1，当前0失败／actual0。全字节覆盖65535、65536、70003、UTF-8 90012字节／30006字符、可压缩131076字节、随机1MiB、NULL、空串、文本NULL及类似marker的普通串；同时验证第二长字段100003字节、旧式和optional更新的完整返回值、事务回滚／提交、普通VACUUM、热态VACUUM FULL、TRUNCATE后重插1MiB，以及有界VARCHAR的字符数和尾空格约束。

本批完整1500次正常计时没有证明全面提速。仅ID查询服务器CPU比旧版首测／回测高1.78%／1.86%；单长字段首次VACUUM CPU高10.98%／13.76%，墙钟高3.66%／9.08%。多长字段首次VACUUM墙钟低18.80%／高3.52%，CPU低0.33%／高3.27%，属于混合结果。全部负向、旧版漂移、首轮与长尾保留，原因OPEN；本批交付为TEXT容量修复，没有用局部结果宣称整体性能改善。

另发现旧／新均存在的普通FULL恢复缺陷，未关闭；273项状态不变，新增partial历史288。[完整报告](../performance-report-2026-10-30.md#scalar-text-logical-limit-20261107)。
<!-- P38 scalar-text-logical-limit end -->

<!-- P37 vacuum-physical-references begin -->
<a id="vacuum-physical-references-current"></a>
## 2026-11-07：使用所属物理元组识别TOAST引用

修复普通 VACUUM 的长字段引用收集：在原有页锁和 pin 内，直接读取所属物理元组的 NULL 位图、变长字段目录和有界字节跨度，不再通过可能读取调用者 RID/NULL 状态的执行器取值接口。固定区大小与变长列索引每次维护预先计算，普通内联值无需复制整行或逐值构造字符串。活动快照保护、所有物理存活槽的遍历、锁／pin、索引／分块校验和回收策略保持。

新增 vacuum_toast_physical_reference_test 在同一冻结源码上执行全部16种情形：旧版160检查／48失败／actual1，C1为160／0／actual0。覆盖普通表与原生范围分区存储、vacuumToast及外层vacuum、真实同库／跨库同名表调用者、跨位图字节的NULL、空串、文本NULL、UTF-8、类似marker的普通字符串、TEXT11003／40003及BYTEA70003／11009。独立完整值物理解码核对16种情形中的80个存活对象全部原始字节，以及每个真实孤儿的回收、调用者绑定恢复和第二次维护幂等。

本批1500项完整正常计时没有证明全面提速。在共同的真实after-DELETE种子上，单长字段首次VACUUM服务器CPU比旧版及旧版回测低8.36%／7.73%；多长字段首次VACUUM墙钟高9.83%／27.97%，CPU分别低1.92%／高35.29%。在共同after-UPDATE种子上，仅选ID的CPU高8.43%／8.39%，墙钟高9.77%／14.77%；三个全列查询墙钟也高于两次旧版，完整正负结果保留，原因OPEN。

原273项状态不变，新增partial历史287；既有toast_test失败和PG差异保留。[完整报告](../performance-report-2026-10-30.md#vacuum-physical-references-20261107)。
<!-- P37 vacuum-physical-references end -->

<!-- P36 physical-row-null-reuse begin -->
<a id="physical-row-null-reuse-current"></a>
## 2026-11-06：普通物理扫描／排序投影 NULL 元数据复用

扫描展开长字段时，借用该物理行已捕获的 NULL 位图；排序后的投影在核对真实来源、具体 Sort 类型和全部物理列声明后，借用排序已保存的位图。借用仅存在于一次取行调用内，退出与异常均恢复原绑定；表结构不匹配、Sort 子类及其他来源继续原路径。没有新增页／allocator 缓存或改变文件身份检查本身。

固定数据下的 720 次完整查询对照中，固定字段排序、单长字段排序、多长字段全列无排序的墙钟中位数分别下降约 27%～29%、23%～24%、10%～11%。只选 ID 的服务器 CPU 高于两次旧版约 12.37%／5.00%，墙钟居间；不能称所有查询或数据库操作都更快。

另外 7 项相关原生回归在旧版和 C1 均实际 exit0。既有 toast_test 在两版均于第 604 行 `!corruptScan.open()` 断言中止（actual -6）；保留为失败，后续断言未运行，未修改测试预期或调查／修复该故障模块。首个原生控制器因此停止，后续仅执行原计划尚未启动的 11 个运行，没有重跑已完成项，也没有宣称全套通过。

原273项及暂缓范围保持，新增1156项检查与完整990操作开销证据。[性能报告](../performance-report-2026-10-30.md#physical-row-null-reuse-20261106)。
<!-- P36 physical-row-null-reuse end -->

<!-- P35 view-column-dependencies begin -->
## 2026-11-06 — 视图关系／列依赖与破坏性 DDL 保护

创建／兼容替换视图时，从已绑定的真实来源、具体列及查询子树记录依赖，覆盖投影、谓词、排序、分组、窗口、子查询与 USING/NATURAL 键。删除前先检查依赖；RESTRICT 返回 2BP01，未引用列仍可删除。CASCADE 按依赖顺序删除相关视图，后续子命令失败时由已有 DDL 快照恢复文件和目录记录。列序号压缩后，剩余引用沿用已有重映射。

合法编译目录读来源由完整查询绑定校验，别名保留实际列身份；旧视图依赖只读恢复。新增原生 242 检查、7 既有专项、真实 PG／旧库／保存点对照通过有限范围验证；[报告](../performance-report-2026-10-30.md#view-column-dependencies-20261106)保留 270+27 操作全部开销及退化。本批没有整体性能提升结论，PG 家族仍 partial、Goal active。
<!-- P35 view-column-dependencies end -->

<!-- P34 projected-toast-demand begin -->
## 2026-11-06 — 普通部分列投影按需求读取 TOAST

- 仅为直接物理游标的部分列投影解码所需字段；维持选中长字段错误、NULL 与虚拟列完整输入。全列使用原路径。
- 新增 14 组/83 项回归，并复核 5 项相关原生测试及全部普通协议回复。
- 完整保留 C1 回退及 C2 的各 270 项正常性能对照、漂移和长尾；更新[性能报告](../performance-report-2026-10-30.md#projected-toast-demand-20261106)，证据仅以压缩归档提交。
<!-- P34 projected-toast-demand end -->

<!-- P33 pg-class-declaration begin -->
## 2026-11-06 — owned pg_class declaration (partial)

- Persist the actual `pg_class` identity, all34 attributes, rowtype83/array273 and required metadata-only types through the existing locked startup owner. Validate loaded declarations/dependencies and reject conflicting bootstrap input before edits.
- Use the PostgreSQL18.6 `aclitem` declaration (16 bytes, alignment `d`); keep unavailable value/result codecs explicit, including NULL input `0A000`.
- Add the550-check native regression, full unfiltered41-query PG comparison, real old-image upgrade/cold evidence and one complete270-timing control cohort. Performance regressions, virtual origins and remaining catalog/value functionality stay open. [Report](../performance-report-2026-10-30.md#pg-class-declaration-20261106).
<!-- P33 pg-class-declaration end -->

本项目的所有显著变更记录于此文件。
格式遵循 [Keep a Changelog](https://keepachangelog.com/zh-CN/1.1.0/)，
版本号遵循 [语义化版本](https://semver.org/lang/zh-CN/)。

## [Unreleased]

<!-- CURRENT_LEGACY_LOG_APPEND_20261106 -->

- 普通日志以每次O_APPEND/writev追加，保留原字节、权限、轮转及打开错误行为；新增13组原生回归。正常30案例服务器CPU为16低/6高/8居间，多LOB回退及原9项协议差异保持，未证明一致提速，默认程序未替换。见[完整报告](../performance-report-2026-10-30.md#legacy-log-append-20261106)。

- 补充真实主键查询CPU诊断：同一三表闭库状态、三个正常进程、1,536次完整目标查询及1,575响应独立复核；原始PC/符号与全wire压缩归档，保留P30回退和目录差异。明确pg_class完整声明的类型准入依赖，本批没有生产修复或提速验收。
- 整理文档入口：补齐 754 份 Markdown 的分类清单，近期重复状态段落集中到审查索引；增加本地文件链接、空文档、整份重复与清单覆盖检查工具，明确当前验证与历史记录的边界，并同步手册中的排序取消检查范围。
- 修复检查点截断后首个保留 WAL 段从记录中间开始时无法重启的问题：利用现有已持久化检查点和经过 CRC/链衔接检查的前驱记录确定恢复起点，继续校验保留的完整记录；缺少有效锚点的非对齐截断在删除前拒绝。增加跨段重开及损坏锚点/记录回归。
- 优化数据库写入和维护路径：CLOG 原子发布跳过全零块并合并连续数据块，使用文件身份和时间戳校验缓存；DML、约束校验和 DDL 重写复用已有表结构读取 NULL 位图；在实际持有完整 DDL 回滚快照时消除重写行的重复整库保存点；绑定 UPDATE/DELETE 的同类型整数等值条件先过滤候选，再执行原类型表达式。协调后台刷盘、自动 VACUUM、CHECKPOINT 与 DROP DATABASE，重叠的同一引擎 CHECKPOINT 复用实际结果，保留活动用户事务拒绝及持久化错误传播。增加[性能测试报告](../performance-report-2026-10-30.md)与可复现基准脚本。
- 优化查询热路径：目录文件未变化时跳过全目录序列化，扫描复用已有表结构读取 NULL 位图；同类型 SMALLINT/INTEGER/BIGINT 单列主键参数等值查询可使用物理索引，旧快照、自身写入及重叠事务继续使用堆扫描并提前过滤整数键；整数等值 JOIN 在构造组合行上下文前跳过不匹配键，保留原表达式复核、读取顺序及事务可见性检查。
- 增加全仓库代码审查、可复现 SQL/协议问题及逐项修复方案；文档索引区分当前结论与历史证据，修正文档中的旧测试数量、复制示例和失效链接。审查记录本身不代表产品问题已修复。
- 已合入引号类型名称归一化修复，以及递归 SQL 执行期间 Session 指针的异常安全恢复；具体范围和验证见对应 issue 文档。
- 修复 NUMERIC 声明精度/scale 在存储和赋值中丢失的问题，覆盖标量及数组元素舍入、溢出检查、ALTER 重写和协议类型修饰符；支持负 scale 与大于 precision 的 scale。裸 NUMERIC 与旧无修饰符声明仍保持原语义。
- 带 NUMERIC 修饰符的声明也使用 schema 格式 `0x4442000C`；仅支持 INTERVAL 修饰符的早期 C 格式读取器不能读取这类 NUMERIC 声明。请保留升级前备份，不要直接降级打开已写入新声明的数据目录。
- 修复 INTERVAL 列字段范围和小数秒精度在 INSERT、UPDATE、数组元素及 ALTER TYPE 中丢失的问题，并为实际表列返回对应的协议类型修饰符。
- 带 INTERVAL 修饰符的表声明使用 schema 格式 `0x4442000C` 保存精度；未带修饰符的旧声明仍可读取且保持原格式。写入新格式的声明不能由旧版程序读取，请保留升级前备份，不要直接降级打开这类数据目录。
- PostgreSQL 18 兼容审计仍在逐项执行；完成状态只以 `docs/postgresql-18-gap-audit.md` 与 `docs/gap-progress.json` 为准。
- GitHub Actions workflow 按维护要求保持 `.disabled`；`scripts/build_tests.sh` 是本地完整验证入口。

## [0.2.0] - 2026-08-22

并发硬化与写放大根除（"concurrency hardening"）。
Tag 内容：156 个 `*_test.cpp` 测试源 + 7 个 Python E2E；发布时记录崩溃恢复矩阵 12/12、ASAN/TSAN 核心集 CLEAN。

### 并发正确性
- TypeRegistry 单例 bootstrap 竞态：`static bool` 旗标不受 Meyers 单例保护，两线程并发 bootstrap 重写注册表——TSAN 1288 条报告的单一根因，`call_once` 修复后 0 报告
- stats-map 擦除竞态：closeDatabaseCaches 无锁擦 deadTupleCounts_/modifyCounts_ 与连接线程读写竞争，补对应 mutex
- 事务级堆页 flush：commit 只刷本事务写过的页（仍在事务页锁下，无竞态无死锁）；曾试 bgwriter 逐页加锁（锁序死锁,array_test 复现）已否决
- LockManager 锁序反转定性为设计权衡（调用协议文档化）

### 性能
- TCP_NODELAY：服务器 socket Nagle+delayed-ACK 造成每语句 41ms 固定地板（含空查询），修复后 SELECT 1 0ms / INSERT 19ms
- WAL group commit：fsync 队列与插入锁解耦，N 个串行 fsync 合一
- 索引 WAL 图像按 checkpoint 纪元去重：每 commit 整索引文件×2 写 WAL（实测 40 字节 INSERT 写 120KB WAL）→ 同纪元只写一次；WAL 量降两个数量级（70MB/30s → 120KB/60s）
- auto-vacuum 移出语句路径：阈值(50 dead tuples)触发的同步全表 vacuum 曾把全部并发语句串到 30s+ 饿死；改为后台循环执行
- commit 去掉全池堆页 flush（jbd2 world-stop 主放大器，207MB/90s）

### 运维定性
- 残余 ~30s 周期停顿取证结案：worker 单次 fsync 在 ext4 jbd2 等待 25s,由宿主机邻居进程周期性大写入（iostat 225 w/s burst）拖慢 jbd2 提交所致——部署要求独占 WAL 卷,非引擎缺陷
- kill-storm 验证方法论：必须带 commit 确认屏障（无屏障会把 kill-before-commit 误判为丢行）

## [0.1.0] - 2026-08-21

首个公开发布版本（v0.1.0 "first public cut"）。
Tag 内容：156 个 `*_test.cpp` 测试源 + 7 个 Python E2E；发布时记录全绿。

### 核心引擎
- 堆表存储：8 KiB PostgreSQL 风格页布局（页头 + line pointer + tuple 从页尾生长），Fletcher-16 页校验，Free Space Map
- BufferPool：Clock-Sweep 驱逐、pin/usage 分离、并发加载单加载者规则、孤儿帧语义；堆池 256 帧/索引池 128 帧可配
- WAL：段式 WAL、CRC 校验、记录链验证、增量尾部状态、崩溃恢复页像重放（redo/undo）、XID 事务提交日志
- MVCC：快照隔离、事务级读写集合、页级 SIREAD、单列 B+Tree 逻辑索引谓词（SERIALIZABLE 部分实现，见已知限制）
- TOAST：线外大字段存储，zlib 压缩，chunk header 保留压缩标记与原始长度
- 事务：BEGIN/COMMIT/ROLLBACK、SAVEPOINT、语句级隐式事务、DDL 快照回滚、两阶段边界
- 锁：行级/表级/意图锁、死锁检测、锁超时、简化 gap 锁

### SQL 兼容面
- DDL：CREATE/DROP/ALTER TABLE（含分区、继承、表空间）、VIEW、SEQUENCE、DOMAIN、TYPE、FUNCTION（PL/pgSQL）、TRIGGER、INDEX（B+Tree/Hash/GIN/BRIN/SP-GiST/Bloom）、POLICY（RLS）、PUBLICATION、REPLICATION SLOT、STATISTICS、CAST、CONVERSION、AGGREGATE、EXTENSION 兼容对象
- DML：INSERT（VALUES/SELECT/DEFAULT/ON CONFLICT）、UPDATE（FROM/RETURNING）、DELETE（USING/RETURNING）、MERGE 窄版、RETURNING（受限表达式）
- 查询：SELECT 全语法（WHERE/GROUP BY/HAVING/ORDER BY/LIMIT）、JOIN（INNER/LEFT/RIGHT/FULL/CROSS/SEMI/ANTI）、子查询（IN/EXISTS/ANY/ALL/标量）、窗口函数（排名/偏移/聚合 + ROWS/RANGE/GROUPS frame）、UNION/INTERSECT/EXCEPT、ROLLUP/CUBE/GROUPING SETS、CTE、LATERAL
- 执行器：Volcano 风格结构化算子（SeqScan/IndexScan/BitmapHeapScan/HashJoin/MergeJoin/NestLoop/GroupAggregate/Window/SetOp/SemiJoin 等），复杂路径回退 legacy
- PL/pgSQL 最小运行时：变量、控制流、EXCEPTION 之外的游标
- 协议：PostgreSQL wire protocol v3（SCRAM-SHA-256 认证、Parse/Bind/Execute、扩展查询）

### 近期完成的特性（2026-08 批次）
- P1-7 PL/pgSQL 运行时（最小实现）
- P1-8 并行 Vacuum（leader/workers 分索引回收）
- P1-9 自定义代价函数（CostModel 钩子 + GUC 同步）
- P2-2 Bloom 索引访问方法
- P2-4 PgBouncer 式连接池（session/transaction/statement 三模式 + 3 GUC + SHOW POOLS）
- P2-5 逻辑解码（pgoutput 帧式 + test_decoding 文本双输出插件、PublicationCatalog、按槽变更流、CREATE/DROP PUBLICATION|REPLICATION SLOT + 4 个 SHOW 面）
- P2-8 TDE 透明数据加密（SHA-256-CTR + EtM 页级加密、边车信封 `<file>.tde`、keyring 0600、WAL 崩溃恢复兼容）

### 发布工程（本批次新增）
- 版本号单一事实源：CMakeLists project version ↔ src/common/version.h ↔ CHANGELOG.md（package.sh 打包前校验一致）
- `dbms_main --version/-V`
- CI：scripts/ci.sh（全量构建 + 回归 + E2E）+ GitHub Actions workflow
- Sanitizer 例程：scripts/sanitizer.sh（ASAN/TSAN 编译跑核心并发/存储测试）
- 崩溃恢复矩阵：tests/crash_matrix_test.sh（kill -9 × {WAL, TDE, 连接池} × commit 前/后）
- Soak 负载：scripts/soak.sh（可配置并发/时长的多客户端压测）
- 打包：scripts/package.sh（源码 tarball，含目录约定）

### 已知限制（v0.1 明示）
1. **DML 双执行入口**（P1-0）：复杂 INSERT SELECT、部分/索引推断 conflict target、引用子查询或其他关系的 ON CONFLICT DO UPDATE、复杂/子查询/窗口 RETURNING、外连接/复杂 UPDATE FROM/DELETE USING、多 WHEN MERGE、视图写入仍回退 legacy 字符串路径；错误码与行为一致性受限
2. **SERIALIZABLE 非 PostgreSQL 完整 SSI**：复合/表达式/部分索引及其他访问方法的精确 phantom 推理不完整；空结果关系级兜底牺牲部分串行化并发度
3. **TDE 覆盖范围**：未经 BufferPool 页路径的索引文件（.idx/.hidx/.fti 等）未加密；无密钥轮换、无 per-database 密钥隔离
4. **逻辑解码**：无 CREATE SUBSCRIPTION 拉取端；变更不经 WAL 重放（写路径直采），崩溃恢复后逻辑槽不 replay
5. **代价模型**（P1-12）：直方图/MCV 已采集但 planner 消费不全，范围选择率硬编码 0.3，EXPLAIN 行数估计有误导性
6. **并行执行**：仅并行表扫描（page range 分片 Gather）；并行 join/aggregate、GatherMerge 未实现
7. **prepared statements**（P1-10）：SQL 级语法为自有 `PREPARE name FROM 'sql'` + `?` + `USING`，非 PG 的 `(types) AS` + `$n`；无类型推断与计划复用
8. **统计收集器**：无独立后台采样线程；planner 深度反馈缺失

## [0.1.0 之前]
开发期 874+ commits 不在此列，演进细节见 docs/production-status.md 与 docs/all-gaps-todo.md。

[Unreleased]: https://github.com/Palpitate-xus/DBMS_C_plus_plus/compare/v0.2.0...HEAD
[0.2.0]: https://github.com/Palpitate-xus/DBMS_C_plus_plus/releases/tag/v0.2.0
[0.1.0]: https://github.com/Palpitate-xus/DBMS_C_plus_plus/releases/tag/v0.1.0
