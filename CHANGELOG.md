# 更新日志

<details>
<summary>碰到重复的清单，可以更早发现 · 2026-12-11</summary>

如果能从索引找到可能重复的一行，数据库先核对那一行。找不到还会查表，所以 `1.0` 和 `1.00` 仍算同一个重量。

[使用说明](docs/MANUAL.md#unique-record-arrays) · [测试结果](docs/test-report.md#record-array-key-probe-20261211) · [写入耗时](docs/performance-report-2026-10-30.md#record-array-key-probe-cost-20261211)

</details>

<details>
<summary>清单不能重复时，1.0 和 1.00 算同一个重量 · 2026-12-11</summary>

两张包裹清单如果只差重量的写法，数据库会拒绝存入重复清单。重建用于防止重复的索引时，也会检查旧数据。

[使用说明](docs/MANUAL.md#unique-record-arrays) · [测试结果](docs/test-report.md#stored-record-array-unique-20261211) · [耗时](docs/performance-report-2026-10-30.md#stored-record-array-unique-cost-20261211)

</details>

<details>
<summary>内存较小时，给清单排序比以前快 · 2026-12-11</summary>

数据库借用磁盘给清单排序时，不再为每个包裹重复写下重量、备注这些字段的说明。结果顺序不变。

[测试结果](docs/test-report.md#typed-sort-type-sharing-20261211) · [排序耗时](docs/performance-report-2026-10-30.md#typed-sort-type-sharing-cost-20261211)

</details>

[查看历史更新](docs/archive/CHANGELOG.md)
