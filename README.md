# DBMS C++

用 C++ 编写的关系数据库。你可以在终端里直接运行 SQL，也可以用 `psql` 连接。

[编译并启动](docs/MANUAL.md#1-快速开始) · [运行第一条查询](docs/MANUAL.md#first-query) · [全部文档](docs/README.md)

## 最近更新

<details>
<summary>查询计划现在能看出索引预计读取多少行 · 2026-12-25</summary>

查一个区域内的配送单时，数据库预计按票号取回 381 行，实际也取回了 381 行。其中有 190 行属于指定区域，最后返回一行计数。现在用 `EXPLAIN` 就能看出预计读取的行数和计数结果的行数。

[运行示例](docs/MANUAL.md#scan-estimates-20261225) · [测试结果](docs/test-report.md#scan-estimates-20261225) · [查询耗时](docs/performance-report-2026-10-30.md#scan-estimates-20261225)

</details>

<details>
<summary>按编号和票号查询时，数据库会选用更合适的索引 · 2026-12-25</summary>

同时按配送单编号和票号查找时，数据库会比较两个索引。一次测试中，先查票号只需取回 1 行，原来要取回 1,301 行。两轮查询的耗时分别降低了 41% 和 35%。测试使用 16,384 行数据，未开启编译优化。

[查看示例](docs/MANUAL.md#index-choice-20261225) · [测试结果](docs/test-report.md#index-choice-20261225) · [性能报告](docs/performance-report-2026-10-30.md#index-choice-20261225)

</details>

<details>
<summary>按商品编号统计数量更快了 · 2026-12-25</summary>

按整数主键统计少量记录时，数据库可以直接查找需要的行。在 16,384 行的商品表里统计 424 至 450 号商品，两轮都只取回 27 行，耗时分别从 45 毫秒降到 13 毫秒、从 47 毫秒降到 15 毫秒。测试使用未开启编译优化的版本。

[库存示例](docs/MANUAL.md#range-count-20261225) · [测试结果](docs/test-report.md#range-count-20261225) · [性能报告](docs/performance-report-2026-10-30.md#range-count-20261225)

</details>

[更新详情与历史](CHANGELOG.md)
