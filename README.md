# DBMS C++

用 C++ 编写的关系数据库。你可以在终端里直接运行 SQL，也可以用 `psql` 连接。

[编译并启动](docs/MANUAL.md#1-快速开始) · [运行第一条查询](docs/MANUAL.md#first-query) · [全部文档](docs/README.md)

## 最近更新

<details>
<summary>把多个字符串函数写在一起，查询更快了 · 2026-12-25</summary>

数据库现在可以直接使用内层函数已经确定的结果类型。用 `length(lower(upper('dbms')))` 连续调用三个函数，两轮测试的耗时分别降低了 86.3% 和 86.0%。测试使用本机单连接，未开启编译优化。

[截取订单号示例](docs/MANUAL.md#nested-functions-20261225) · [测试结果](docs/test-report.md#nested-functions-20261225) · [查询耗时](docs/performance-report-2026-10-30.md#nested-functions-20261225)

</details>

<details>
<summary>同一笔事务里，now() 现在保持不变 · 2026-12-25</summary>

分几次写入同一批订单时，用 `now()` 就能给它们记下相同的入库时间。要记录每条命令到达的时间，可以用 `statement_timestamp()`。要看执行到这一行时的时间，用 `clock_timestamp()`。

[运行示例](docs/MANUAL.md#transaction-clock-20261225) · [测试结果](docs/test-report.md#transaction-clock-20261225) · [查询耗时](docs/performance-report-2026-10-30.md#transaction-clock-20261225)

</details>

<details>
<summary>查询计划现在能看出索引预计读取多少行 · 2026-12-25</summary>

查一个区域内的配送单时，数据库预计按票号取回 381 行，实际也取回了 381 行。其中有 190 行属于指定区域，最后返回一行计数。现在用 `EXPLAIN` 就能看出预计读取的行数和计数结果的行数。

[运行示例](docs/MANUAL.md#scan-estimates-20261225) · [测试结果](docs/test-report.md#scan-estimates-20261225) · [查询耗时](docs/performance-report-2026-10-30.md#scan-estimates-20261225)

</details>

[更新详情与历史](CHANGELOG.md)
