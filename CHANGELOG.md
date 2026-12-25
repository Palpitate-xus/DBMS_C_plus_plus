# 更新日志

<details>
<summary>可以查到索引用了哪些列、怎么排序 · 2026-12-25</summary>

现在能查到复合索引里每一列的排序方向、空值排在前面还是后面，以及哪些列只用来保存附带数据。重启后仍能读到新建索引的这些设置。

[查询示例](docs/MANUAL.md#index-vectors-20261225) · [升级说明](docs/PACKAGING.md#index-vectors-20261225) · [测试结果](docs/test-report.md#index-vectors-20261225)

</details>

<details>
<summary>可以查到长文本存在哪张表里了 · 2026-12-25</summary>

一行数据太大时，数据库可以把长文本分块存放。现在通过系统目录就能查到存放这些数据的表和索引。普通表改名后，仍能通过原来的编号找到它们。

[查询示例](docs/MANUAL.md#toast-catalog-20261225) · [测试结果](docs/test-report.md#toast-catalog-20261225) · [性能对照](docs/performance-report-2026-10-30.md#toast-catalog-20261225)

</details>

<details>
<summary>建表时会检查外键引用的每一列 · 2026-12-25</summary>

以前，一个外键列引用了父表的两列时，数据库可能只检查第一列就允许建表。现在会拒绝这样的定义，并区分表不存在、列不存在和类型不匹配等错误。

[外键示例](docs/MANUAL.md#foreign-key-columns-20261225) · [测试结果](docs/test-report.md#table-types-20261225)

</details>

[查看历史更新](docs/archive/CHANGELOG.md)
