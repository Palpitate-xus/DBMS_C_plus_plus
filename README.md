# DBMS C++

用 C++ 编写的关系数据库。你可以在终端里直接运行 SQL，也可以用 `psql` 连接。

[编译并启动](docs/MANUAL.md#1-快速开始) · [运行第一条查询](docs/MANUAL.md#first-query) · [全部文档](docs/README.md)

## 最近更新

<details>
<summary>可以查看序列预留到了哪个号码 · 2026-12-25</summary>

以前查询序列会报找不到表。现在可以读取预留到的号码，查询本身不会消耗号码。也修复了更改步长后提前报号码用尽的问题。

**升级提醒**　旧版按名称保存的序列授权需要由管理员核对后重新授予。这样删除序列再创建同名序列时，旧权限就不会跟过去。

[使用示例](docs/MANUAL.md#sequence-read-20261225) · [测试结果](docs/test-report.md#sequence-read-20261225) · [查询耗时](docs/performance-report-2026-10-30.md#sequence-read-20261225)

</details>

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

[更新详情与历史](CHANGELOG.md)
