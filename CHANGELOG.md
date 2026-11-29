# 更新日志

<details>
<summary>按编号取前几百条记录更快了</summary>

在有 1,120 条日志的表上，按编号取前 512 条，两轮本机磁盘测试都少用了约一成的时间。只取第一条时，用时基本相同。

2026-11-29 · [查询示例](docs/MANUAL.md#first-rows-by-id) · [测试结果](docs/test-report.md#integer-index-page-rows) · [性能报告](docs/performance-report-2026-10-30.md#integer-index-page-cost)

</details>

<details>
<summary>修好了意外重启后提示提交成功、数据却没变的问题</summary>

例如，应用先让数据库准备删除 50 条记录、新增 1 条。如果服务器这时意外重启，重新连接并确认提交后，这 50 条记录会被删除，新记录也能查到。

2026-11-29 · [查询示例](docs/MANUAL.md#decide-prepared) · [测试结果](docs/test-report.md#prepared-crash-rows) · [性能报告](docs/performance-report-2026-10-30.md#prepared-redo-cost)

</details>

<details>
<summary>把日志条数写进汇总表更快了</summary>

统计 1,120 条访问记录，再把总数写进另一张表，两轮本机测试都少用了约三分之一的时间。

2026-11-29 · [查询示例](docs/MANUAL.md#scan-count-summary) · [测试结果](docs/test-report.md#scan-status-test) · [性能报告](docs/performance-report-2026-10-30.md#scan-status-cost)

</details>

[查看更早的更新和发布记录](docs/archive/CHANGELOG.md)
