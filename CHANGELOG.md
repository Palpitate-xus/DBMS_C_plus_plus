# 更新日志

<details>
<summary>拼好的文字也能排对顺序 · 2026-12-11</summary>

比如把姓和名拼在一起再排序。不论写这列的名字，还是写它是第几列，都会按同一套规则排。

[用法示例](docs/MANUAL.md#order-by-computed-text) · [测试结果](docs/test-report.md#projected-text-order-20261211) · [耗时对照](docs/performance-report-2026-10-30.md#projected-text-order-cost-20261211)

</details>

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

[查看历史更新](docs/archive/CHANGELOG.md)
