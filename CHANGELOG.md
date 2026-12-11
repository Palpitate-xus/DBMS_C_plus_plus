# 更新日志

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

<details>
<summary>算完分类小计就能排名 · 2026-12-11</summary>

一条查询就能先算出每类商品的总销量，再按销量给各类商品排名。被筛掉的类别不参与排名。

[使用说明](docs/MANUAL.md#window-after-grouping) · [测试结果](docs/test-report.md#grouped-window-20261211) · [性能报告](docs/performance-report-2026-10-30.md#grouped-window-cost-20261211)

</details>

[查看历史更新](docs/archive/CHANGELOG.md)
