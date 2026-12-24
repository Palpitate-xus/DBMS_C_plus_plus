# DBMS C++

用 C++ 编写的关系数据库。你可以在终端里直接运行 SQL，也可以用 `psql` 连接。

[编译并启动](docs/MANUAL.md#1-快速开始) · [运行第一条查询](docs/MANUAL.md#first-query) · [全部文档](docs/README.md)

## 最近更新

<details>
<summary>批量写入重复内容时，可以减少日志占用的空间 · 2026-12-24</summary>

管理员可以在导入前执行 `SET wal_compression = pglz`。在 512 行重复文本的测试中，日志减少约 92%。随机文本没有节省空间，导入还会变慢。这个选项默认关闭。

[使用和回退说明](docs/MANUAL.md#wal-pglz-20261224) · [恢复测试](docs/test-report.md#wal-pglz-20261224) · [性能对照](docs/performance-report-2026-10-30.md#wal-pglz-20261224)

</details>

<details>
<summary>导入文件时可以只保留需要的行 · 2026-12-24</summary>

例如，导入库存表时，在 `COPY FROM` 末尾加上 `WHERE units > 0`，就能跳过库存为零或数量为空的商品。

[使用示例](docs/MANUAL.md#copy-where-20261224) · [测试结果](docs/test-report.md#copy-where-20261224) · [导入耗时](docs/performance-report-2026-10-30.md#copy-where-20261224)

</details>

<details>
<summary>把一列文本转成数组的查询更快了 · 2026-12-24</summary>

例如，表里有一列商品编号 `{101,102,103}`，现在可以直接写 `SELECT codes::integer[] FROM orders`。在每行包含 64 个位置的测试中，转成整数数组的查询用时减少了 66% 到 71%。

[使用示例](docs/MANUAL.md#array-cast-20261224) · [测试结果](docs/test-report.md#array-cast-20261224) · [查询耗时](docs/performance-report-2026-10-30.md#array-cast-20261224)

</details>

[更新详情与历史](CHANGELOG.md)
