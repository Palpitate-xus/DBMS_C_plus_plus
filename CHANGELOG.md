# 更新日志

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

<details>
<summary>大报表算排名时少占内存 · 2026-12-11</summary>

算排名或累计销量时，报表太大就把一部分记录暂存在磁盘，用到时再读回来。

[使用说明](docs/MANUAL.md#window-row-work-mem) · [测试结果](docs/test-report.md#window-row-spill-20261211) · [性能报告](docs/performance-report-2026-10-30.md#window-row-spill-cost-20261211)

</details>

[查看历史更新](docs/archive/CHANGELOG.md)
