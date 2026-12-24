# DBMS C++

用 C++ 编写的关系数据库。你可以在终端里直接运行 SQL，也可以用 `psql` 连接。

[编译并启动](docs/MANUAL.md#1-快速开始) · [运行第一条查询](docs/MANUAL.md#first-query) · [全部文档](docs/README.md)

## 最近更新

<details>
<summary>带整数主键的表也能批量导入了 · 2026-12-24</summary>

商品编号是整数主键时，`COPY FROM` 可以把多行一起写入数据页。遇到重复编号，整次导入都会撤销，已有的商品保持原样。

[示例和适用条件](docs/MANUAL.md#copy-keys-20261224) · [回滚和恢复测试](docs/test-report.md#copy-keys-20261224) · [导入耗时](docs/performance-report-2026-10-30.md#copy-keys-20261224)

</details>

<details>
<summary>导入普通表时，多行可以一起写入 · 2026-12-24</summary>

例如，向没有索引的商品表导入 512 行短文本时，日志从约 198 万字节减少到约 2.3 万字节。已有的 `COPY FROM` 命令可以直接使用这项改进。

[适用范围](docs/MANUAL.md#copy-pages-20261224) · [回滚和恢复测试](docs/test-report.md#copy-pages-20261224) · [导入耗时](docs/performance-report-2026-10-30.md#copy-pages-20261224)

</details>

<details>
<summary>批量写入重复内容时，可以减少日志占用的空间 · 2026-12-24</summary>

管理员可以在导入前执行 `SET wal_compression = pglz`。在最新的 512 行重复文本测试中，开启压缩后日志又减少约 93%。随机文本没有节省空间，导入还可能变慢。这个选项默认关闭。

[使用和回退说明](docs/MANUAL.md#wal-pglz-20261224) · [恢复测试](docs/test-report.md#wal-pglz-20261224) · [性能对照](docs/performance-report-2026-10-30.md#copy-pages-20261224)

</details>

[更新详情与历史](CHANGELOG.md)
