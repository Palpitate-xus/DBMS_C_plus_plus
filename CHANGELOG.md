# 更新日志

<details>
<summary>保存新清单，不必每次都查整张表 · 2026-12-11</summary>

对于符合条件的清单，数据库可以按内容查找重复。在没有其他写入影响结果时，找不到就不用再查整张表。已有的索引可以继续使用，重建对应的索引后就能用上这项改进。

[使用说明](docs/MANUAL.md#record-array-disk-keys) · [测试结果](docs/test-report.md#record-array-disk-keys-20261211) · [写入耗时](docs/performance-report-2026-10-30.md#record-array-disk-keys-cost-20261211)

</details>

<details>
<summary>发现重复清单更快 · 2026-12-11</summary>

找到可能重复的清单时，数据库先核对那一条。确认内容相同，就直接拒绝写入。这个改动也适用于旧索引。

[使用说明](docs/MANUAL.md#unique-record-arrays) · [测试结果](docs/test-report.md#record-array-key-probe-20261211) · [写入耗时](docs/performance-report-2026-10-30.md#record-array-key-probe-cost-20261211)

</details>

<details>
<summary>清单不能重复时，1.0 和 1.00 算同一个重量 · 2026-12-11</summary>

两张包裹清单如果只差重量的写法，数据库会拒绝存入重复清单。重建用于防止重复的索引时，也会检查旧数据。

[使用说明](docs/MANUAL.md#unique-record-arrays) · [测试结果](docs/test-report.md#stored-record-array-unique-20261211) · [耗时](docs/performance-report-2026-10-30.md#stored-record-array-unique-cost-20261211)

</details>

[查看历史更新](docs/archive/CHANGELOG.md)
