# 更新日志

<details>
<summary>合并清单时，按里面的值去重 · 2026-12-11</summary>

清单里写成 1.0 和 1.00 的金额现在算同一个值。合并、找交集和找差异时不用先把清单拆开。按清单分组时，即使只查询各组数量也会返回结果。

[使用说明](docs/MANUAL.md#deduplicate-inline-record-arrays) · [测试结果](docs/test-report.md#anonymous-compound-equality-20261211) · [性能报告](docs/performance-report-2026-10-30.md#anonymous-compound-equality-cost-20261211)

</details>

<details>
<summary>查询里临时拼出的清单也能排序 · 2026-12-11</summary>

把重量、编号等信息装进清单后，可以直接按里面的字段排序。数字 2 会排在 10 前面，空值也按规则处理。

[使用说明](docs/MANUAL.md#order-inline-record-arrays) · [测试结果](docs/test-report.md#anonymous-record-array-sort-20261211) · [性能报告](docs/performance-report-2026-10-30.md#anonymous-record-array-sort-cost-20261211)

</details>

<details>
<summary>强制退出后，查询临时文件不会一直堆着 · 2026-12-11</summary>

大查询有时会把中间结果暂存到磁盘。新版会自动释放这些文件，也会在重启时清理旧版可能留下的空临时文件。

[部署说明](docs/PACKAGING.md#query-scratch-cleanup) · [测试结果](docs/test-report.md#query-scratch-crash-20261211) · [性能报告](docs/performance-report-2026-10-30.md#query-scratch-cost-20261211)

</details>

[查看历史更新](docs/archive/CHANGELOG.md)
