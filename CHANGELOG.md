# 更新日志

<details>
<summary>按表名查编号更快了 · 2026-12-25</summary>

以前查一张表的编号，要先读出整个系统目录里的表信息。现在可以直接按名称查找。如果两个模式下都有同名表，两张表的编号都会返回。

[查询示例](docs/MANUAL.md#class-lookup-20261225) · [性能对照](docs/performance-report-2026-10-30.md#class-lookup-20261225) · [测试结果](docs/test-report.md#class-lookup-20261225)

</details>

<details>
<summary>重复查询时可以共用表结构信息 · 2026-12-25</summary>

以前，查一行数据也可能复制整个库的表和列定义。现在只要定义没变，就能重复使用。改列名后提交，其他连接能查到新列名。回滚后，原列名仍然可用。

[性能对照](docs/performance-report-2026-10-30.md#catalog-sharing-20261225) · [测试结果](docs/test-report.md#catalog-sharing-20261225)

</details>

<details>
<summary>可以查到索引用了哪些列、怎么排序 · 2026-12-25</summary>

现在能查到复合索引里每一列的排序方向、空值排在前面还是后面，以及哪些列只用来保存附带数据。重启后仍能读到新建索引的这些设置。

[查询示例](docs/MANUAL.md#index-vectors-20261225) · [升级说明](docs/PACKAGING.md#index-vectors-20261225) · [测试结果](docs/test-report.md#index-vectors-20261225)

</details>

[查看历史更新](docs/archive/CHANGELOG.md)
