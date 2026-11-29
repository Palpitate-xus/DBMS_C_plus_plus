# 更新日志

<details>
<summary>可以暂停一张表的复制预览</summary>

暂停期间，订单照常保存。重新开启预览并选择只记录新增订单，就能看到从那一刻起新加的订单。

2026-11-29 · [操作示例](docs/MANUAL.md#pause-publication) · [测试结果](docs/test-report.md#publication-action-checks) · [性能报告](docs/performance-report-2026-10-30.md#directory-write-cost)

</details>

<details>
<summary>把几百条日志写入另一张表更快了</summary>

在有 52 张表的测试库里，把 512 条日志的编号写入另一张表。两轮用时分别从 329 降到 218 毫秒、从 331 降到 235 毫秒。

2026-11-29 · [操作示例](docs/MANUAL.md#copy-log-rows) · [测试结果](docs/test-report.md#publication-action-checks) · [性能报告](docs/performance-report-2026-10-30.md#directory-write-cost)

</details>

<details>
<summary>插入记录时，在大表里找空位更快了</summary>

在一次模拟测试中，一张大表只有靠近末尾的位置能放下新记录。找到这个位置从约 52 微秒缩短到 2 微秒。整批写入有的更快，有的更慢。

2026-11-29 · [操作示例](docs/MANUAL.md#reuse-heap-space) · [测试结果](docs/test-report.md#map-search-checks) · [性能报告](docs/performance-report-2026-10-30.md#map-search-cost)

</details>

[查看更早的更新和发布记录](docs/archive/CHANGELOG.md)
