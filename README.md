# DBMS C++

用 C++ 编写的关系数据库。你可以在终端里直接运行 SQL，也可以用 `psql` 连接。

[编译并启动](docs/MANUAL.md#1-快速开始) · [运行第一条查询](docs/MANUAL.md#first-query) · [全部文档](docs/README.md)

## 最近更新

<details>
<summary>清空表时可以自动记录操作了 · 2026-12-25</summary>

现在可以在清空表之前统计行数，或在清空后写一条操作记录。如果触发函数报错，清空和记录都会撤销。

[运行示例](docs/MANUAL.md#truncate-trigger-20261225) · [测试结果](docs/test-report.md#truncate-trigger-20261225) · [耗时对照](docs/performance-report-2026-10-30.md#truncate-trigger-20261225)

</details>

<details>
<summary>有很多列设置了默认值时，改表更快了 · 2026-12-25</summary>

修改一列的默认值时，数据库减少了重复检查其他列的次数。还修复了内存不足时可能把没读完的表结构当成完整结果的问题。

[运行示例](docs/MANUAL.md#catalog-defaults-20261225) · [测试结果](docs/test-report.md#catalog-defaults-20261225) · [耗时对照](docs/performance-report-2026-10-30.md#catalog-defaults-20261225)

</details>

<details>
<summary>修复了回滚后自增列取号错误的问题 · 2026-12-25</summary>

如果一次预留 5 个号码，取到 1 后修改自增列设置再回滚，下次会取到 6。以前会错误地取到 2。还修复了改变序列类型并把递增改成递减时可能报错的问题。

[运行示例](docs/MANUAL.md#sequence-change-20261225) · [测试结果](docs/test-report.md#sequence-change-20261225) · [耗时对照](docs/performance-report-2026-10-30.md#sequence-change-20261225)

</details>

[更新详情与历史](CHANGELOG.md)
