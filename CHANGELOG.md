# 更新日志

<details>
<summary>每组只取第一条 · 2026-12-11</summary>

比如按客户分组、按下单时间从新到旧排，就能查到每位客户的最新订单。

[用法示例](docs/MANUAL.md#first-row-per-group) · [测试结果](docs/test-report.md#ordered-distinct-on-20261211) · [耗时对照](docs/performance-report-2026-10-30.md#ordered-distinct-on-cost-20261211)

</details>

<details>
<summary>金额写成 1.0 或 1.00，都算同一个数 · 2026-12-11</summary>

两份清单的其他内容都一样、只有金额写法不同时，合并结果只留一份。按清单分组时，即使只查询各组数量也会返回结果。

[使用说明](docs/MANUAL.md#deduplicate-inline-record-arrays) · [测试结果](docs/test-report.md#anonymous-compound-equality-20261211) · [性能报告](docs/performance-report-2026-10-30.md#anonymous-compound-equality-cost-20261211)

</details>

<details>
<summary>清单里的数字按大小排序 · 2026-12-11</summary>

把重量和编号放进一份清单后，可以按重量排。重量是 2 的会排在重量是 10 的前面。

[使用说明](docs/MANUAL.md#order-inline-record-arrays) · [测试结果](docs/test-report.md#anonymous-record-array-sort-20261211) · [性能报告](docs/performance-report-2026-10-30.md#anonymous-record-array-sort-cost-20261211)

</details>

[查看历史更新](docs/archive/CHANGELOG.md)
