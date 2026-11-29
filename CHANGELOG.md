# 更新日志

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

<details>
<summary>工单改号后，原来的编号可以接着用</summary>

一张工单正从 10 改成 11，另一张想用 10，数据库会先等改号完成。改号保存后，另一张就能用 10。改号撤销时，10 仍归原来的工单。

2026-11-29 · [测试结果](docs/test-report.md#unique-reuse-concurrent) · [性能报告](docs/performance-report-2026-10-30.md#unique-reuse-concurrent-cost)

</details>

[查看更早的更新](docs/archive/CHANGELOG.md)
