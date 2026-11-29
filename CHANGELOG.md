# 更新日志

<details>
<summary>改表备份时，部分文件只读一遍</summary>

改公式会重新计算旧记录时，数据库先备份以便出错后恢复。有些文件现在边复制边检查内容，省去再读一遍备份文件。

2026-11-29 · [测试结果](docs/test-report.md#transaction-backup-nested-file-tests) · [性能报告](docs/performance-report-2026-10-30.md#transaction-backup-nested-file-cost)

</details>

<details>
<summary>单独改一列的公式或默认值更快了</summary>

换一列查询时用的公式，或改新记录默认填什么，数据库只需备好恢复这次修改所需的文件。

2026-11-29 · [测试结果](docs/test-report.md#column-definition-autocommit-tests) · [性能报告](docs/performance-report-2026-10-30.md#column-definition-autocommit-cost)

</details>

<details>
<summary>可以修改已有表里的计算公式</summary>

例如，把金额公式改成打九折，已保存的金额也会重新计算。取消公式后，已有金额会保留，以后可以手工填写。

2026-11-29 · [SQL 示例](docs/MANUAL.md#replace-order-formula) · [测试结果](docs/test-report.md#replace-generation-expression) · [性能报告](docs/performance-report-2026-10-30.md#replace-generation-expression-cost)

</details>

[查看更早的更新](docs/archive/CHANGELOG.md)
