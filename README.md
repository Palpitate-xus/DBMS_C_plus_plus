# DBMS C++

用 C++ 编写的关系数据库。你可以在终端里直接运行 SQL，也可以用 `psql` 连接。

[编译并启动](docs/MANUAL.md#1-快速开始) · [运行第一条查询](docs/MANUAL.md#first-query) · [全部文档](docs/README.md)

## 最近更新

<details>
<summary>把一列文本转成数组的查询更快了 · 2026-12-24</summary>

例如，表里有一列商品编号 `{101,102,103}`，现在可以直接写 `SELECT codes::integer[] FROM orders`。在每行包含 64 个位置的测试中，转成整数数组的查询用时减少了 66% 到 71%。

[使用示例](docs/MANUAL.md#array-cast-20261224) · [测试结果](docs/test-report.md#array-cast-20261224) · [查询耗时](docs/performance-report-2026-10-30.md#array-cast-20261224)

</details>

<details>
<summary>查询时可以直接传入更多种类的数组 · 2026-12-24</summary>

例如，客户端可以把一批商品编号或预约时间作为一个二进制参数发送。数组中的空值和原来的下标都会保留。

[客户端示例](docs/MANUAL.md#binary-array-params-20261224) · [测试结果](docs/test-report.md#binary-array-params-20261224) · [查询耗时](docs/performance-report-2026-10-30.md#binary-array-params-20261224)

</details>

<details>
<summary>批量导入商品时，可以自动记录这一批写入了多少行 · 2026-12-24</summary>

现在可以给普通表设置触发器，在每次导入结束时写一条记录。即使客户端分多次发送数据，也只记一次。导入失败时，商品和记录会一起撤销。

[使用示例](docs/MANUAL.md#copy-triggers-20261224) · [测试结果](docs/test-report.md#copy-triggers-20261224) · [导入耗时](docs/performance-report-2026-10-30.md#copy-triggers-20261224)

</details>

[更新详情与历史](CHANGELOG.md)
