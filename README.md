# DBMS C++

用 C++ 编写的关系数据库。你可以在终端里直接运行 SQL，也可以用 `psql` 连接。

[编译并启动](docs/MANUAL.md#1-快速开始) · [运行第一条查询](docs/MANUAL.md#first-query) · [全部文档](docs/README.md)

## 最近更新

<details>
<summary>提交和回滚时少读空白数据 · 2026-12-26</summary>

数据库用文件记录哪些事务已经提交。文件末尾还没用到时，数据库现在可以跳过这部分。一次小表更新实测只需读取 4 KiB 的事务状态，上版要读 256 KiB。

[工作原理](docs/MANUAL.md#xact-tail-20261226) · [测试结果](docs/test-report.md#xact-tail-20261226) · [性能对照](docs/performance-report-2026-10-30.md#xact-tail-20261226)

</details>

<details>
<summary>更新或导入时能查到哪个键重复了 · 2026-12-26</summary>

修改订单号或批量导入时，应用现在能从报错中读出冲突的表和约束。即使提交时才发现重复，数据库也会按写入时的角色检查是否可以显示键值。

[使用示例](docs/MANUAL.md#write-errors-20261226) · [测试结果](docs/test-report.md#write-errors-20261226) · [性能对照](docs/performance-report-2026-10-30.md#write-errors-20261226)

</details>

<details>
<summary>插入失败时能看出哪个编号重复了 · 2026-12-26</summary>

如果商品编号和条码都要求唯一，应用现在可以从插入错误中读出哪条规则发生了冲突。没有权限查看相关列的用户看不到具体的重复值。

[使用示例](docs/MANUAL.md#insert-errors-20261226) · [测试结果](docs/test-report.md#insert-errors-20261226) · [性能对照](docs/performance-report-2026-10-30.md#insert-errors-20261226)

</details>

[更新详情与历史](CHANGELOG.md)
