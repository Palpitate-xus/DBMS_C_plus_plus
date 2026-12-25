# DBMS C++

用 C++ 编写的关系数据库。你可以在终端里直接运行 SQL，也可以用 `psql` 连接。

[编译并启动](docs/MANUAL.md#1-快速开始) · [运行第一条查询](docs/MANUAL.md#first-query) · [全部文档](docs/README.md)

## 最近更新

<details>
<summary>部分联表查询只需读取一次右表 · 2026-12-25</summary>

在这次测试中，左表有 64 行，右边的子查询只读取一列文字。以前要读 64 次右表，现在读一次就够了。

也修复了两处查询错误。复制订单日期时会保留原日期。没有订单时，依赖订单编号的子查询不会再白白用掉一个序列号。

[查询示例](docs/MANUAL.md#lateral-columns-20261225) · [测试结果](docs/test-report.md#lateral-20261225) · [查询耗时](docs/performance-report-2026-10-30.md#lateral-20261225)

</details>

<details>
<summary>可以一次查出连续几个货架的库存了 · 2026-12-25</summary>

`stock[2:3]` 会取出第二、第三个货架的库存。也可以把起点和终点存在表里，每行按自己的范围查询。

修复了排序列写错后仍会写入数据的问题。内外两张表使用同一个别名时，子查询现在会读[内层的表](docs/MANUAL.md#lateral-columns-20261225)。

[查询示例](docs/MANUAL.md#array-slices-20261225) · [测试结果](docs/test-report.md#array-slices-20261225) · [查询耗时](docs/performance-report-2026-10-30.md#array-slices-20261225)

</details>

<details>
<summary>现在可以只改数组里的一项了 · 2026-12-25</summary>

第二个货架的库存变成了 9 件，可以直接写 `SET stock[2] = 9`。盘点多个货架时，也能一次改连续几项。

**升级提醒**　修复了部分新表写不进大数组的问题。旧表如果遇到 `58030`，请先看[旧表处理说明](docs/test-report.md#array-update-20261225)。

[库存示例](docs/MANUAL.md#array-update-20261225) · [更新耗时](docs/performance-report-2026-10-30.md#array-update-20261225)

</details>

[更新详情与历史](CHANGELOG.md)
