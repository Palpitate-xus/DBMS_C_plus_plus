# DBMS C++

用 C++ 编写的关系数据库。你可以在终端里直接运行 SQL，也可以用 `psql` 连接。

[编译并启动](docs/MANUAL.md#1-快速开始) · [运行第一条查询](docs/MANUAL.md#first-query) · [全部文档](docs/README.md)

## 最近更新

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

<details>
<summary>可以用序列编号取号了 · 2026-12-25</summary>

从系统表查到订单号序列的编号后，可以直接用它取号。序列改名后编号仍然有效。按名称取号时，数据库也减少了查找同名函数的次数。

[操作示例](docs/MANUAL.md#sequence-oid-20261225) · [测试结果](docs/test-report.md#sequence-cost-20261225) · [查询耗时](docs/performance-report-2026-10-30.md#sequence-cost-20261225)

</details>

[更新详情与历史](CHANGELOG.md)
