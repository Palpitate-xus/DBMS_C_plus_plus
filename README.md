# DBMS C++

用 C++ 编写的关系数据库。你可以在终端里直接运行 SQL，也可以用 `psql` 连接。

[编译并启动](docs/MANUAL.md#1-快速开始) · [运行第一条查询](docs/MANUAL.md#first-query) · [全部文档](docs/README.md)

## 最近更新

<details>
<summary>删除商品分类后，商品可以自动归入默认分类 · 2026-12-26</summary>

外键现在支持 `SET DEFAULT`。删除分类或修改分类编号时，关联商品可以自动改用默认编号。如果默认分类不存在，数据库会撤销这次操作。

[使用示例](docs/MANUAL.md#fk-default-20261226) · [测试结果](docs/test-report.md#fk-default-20261226) · [操作耗时](docs/performance-report-2026-10-30.md#fk-default-20261226)

</details>

<details>
<summary>修复两个连接同时写入时可能丢失外键关联的问题 · 2026-12-26</summary>

过去，一个连接正在添加订单时，另一个连接可能把对应的客户删掉。现在删除会等订单提交或回滚，再按外键规则处理。给订单的客户编号建索引，还能加快部分检查。

[两个连接的示例](docs/MANUAL.md#incoming-keys-20261226) · [并发和重启测试](docs/test-report.md#incoming-keys-20261226) · [操作耗时](docs/performance-report-2026-10-30.md#incoming-keys-20261226)

</details>

<details>
<summary>修复相似表名导致的索引日志遗漏，减少单行写入耗时 · 2026-12-26</summary>

如果普通表名是 `a_b`，另有一张不记日志的表 `a`，过去可能漏记 `a_b` 的索引变化。现在按索引所属的表判断。只修改一张表时，提交也不再为此检查整个库。

[使用示例](docs/MANUAL.md#index-writeback-20261226) · [恢复测试](docs/test-report.md#index-writeback-20261226) · [写入耗时](docs/performance-report-2026-10-30.md#index-writeback-20261226)

</details>

[更新详情与历史](CHANGELOG.md)
