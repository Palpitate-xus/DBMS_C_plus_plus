# 更新日志

<details>
<summary>导入工单遇到已占用的编号，可以跳过</summary>

例如，甲正在保存编号 30 的工单，乙导入的一批工单也有编号 30。如果导入时选择跳过重复编号，数据库会等甲确认。甲保存成功后跳过这张，甲撤销后就能导入这张。

2026-11-29 · [使用例子](docs/MANUAL.md#skip-duplicate-work-order-codes) · [测试结果](docs/test-report.md#targeted-conflict-ignore-tests) · [性能报告](docs/performance-report-2026-10-30.md#targeted-conflict-ignore-cost)

</details>

<details>
<summary>两张工单同时填同一个编号，只能保存一张</summary>

如果工单编号不能重复，甲给一张工单填了 30，还没确认保存，乙也给另一张工单填了 30，数据库会让乙先等。甲确认保存，乙就会收到重复编号提示。甲撤销，乙就能用 30。

2026-11-29 · [测试结果](docs/test-report.md#immediate-unique-concurrency-tests) · [性能报告](docs/performance-report-2026-10-30.md#immediate-unique-concurrency-cost)

</details>

<details>
<summary>一次改多张工单的编号，少做重复检查</summary>

一次修改多张工单的编号时，数据库会记住已经查过的信息。一项修改 96 张工单编号的本机测试中，用时少了约七成。

2026-11-29 · [测试结果](docs/test-report.md#unique-page-status-tests) · [性能报告](docs/performance-report-2026-10-30.md#unique-page-status-cost)

</details>

[查看更早的更新](docs/archive/CHANGELOG.md)
