# 更新日志

<details>
<summary>服务器重启后，等待工单编号的导入可以继续</summary>

甲留下一张待确认的工单后，服务器重启了。乙导入的工单也用了这个编号。乙选择跳过重复编号，数据库就会等甲作决定。甲确认保存，乙会跳过这张工单。甲撤销，乙就能用这个编号。

2026-11-29 · [测试结果](docs/test-report.md#prepared-waiting-writers-tests) · [性能报告](docs/performance-report-2026-10-30.md#prepared-waiting-writers-cost)

</details>

<details>
<summary>导入工单遇到已占用的编号，可以跳过</summary>

甲正在保存编号 30 的工单，乙也要导入一张编号 30 的工单。乙选择跳过重复编号，数据库会先等甲。甲保存成功，乙会跳过这张。甲撤销，乙就能导入这张。

2026-11-29 · [使用例子](docs/MANUAL.md#skip-duplicate-work-order-codes) · [测试结果](docs/test-report.md#targeted-conflict-ignore-tests) · [性能报告](docs/performance-report-2026-10-30.md#targeted-conflict-ignore-cost)

</details>

<details>
<summary>两张工单同时填同一个编号，只能保存一张</summary>

如果工单编号不能重复，甲给一张工单填了 30，还没确认保存，乙也给另一张工单填了 30，数据库会让乙先等。甲确认保存，乙就会收到重复编号提示。甲撤销，乙就能用 30。

2026-11-29 · [测试结果](docs/test-report.md#immediate-unique-concurrency-tests) · [性能报告](docs/performance-report-2026-10-30.md#immediate-unique-concurrency-cost)

</details>

[查看更早的更新](docs/archive/CHANGELOG.md)
