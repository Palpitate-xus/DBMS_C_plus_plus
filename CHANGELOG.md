# 更新日志

<details>
<summary>只看一台设备的日志，也能用时间索引翻页 · 2026-12-11</summary>

查最新几条日志时，数据库会跳过其他设备的记录，继续找够这一页。不匹配的日志不会占掉名额。

[用法示例](docs/MANUAL.md#filtered-event-pages) · [测试结果](docs/test-report.md#filtered-btree-page-20261211) · [耗时对照](docs/performance-report-2026-10-30.md#filtered-btree-page-cost-20261211)

</details>

<details>
<summary>从上一页的最后一条接着查 · 2026-12-11</summary>

记住上一页最后一条的时间和编号，就能继续往后查。即使后面还有时间相同的日志，也不会整组跳过。

[用法示例](docs/MANUAL.md#seek-page-after-cursor) · [测试结果](docs/test-report.md#row-cursor-page-20261211) · [耗时对照](docs/performance-report-2026-10-30.md#row-cursor-page-cost-20261211)

</details>

<details>
<summary>同一时间的日志，也能按编号翻页 · 2026-12-11</summary>

多条日志时间相同时，先按时间、再按编号取一页。数据库可以用时间索引先缩小范围，不必把全部日志重新排一遍。

[用法示例](docs/MANUAL.md#page-events-with-ties) · [测试结果](docs/test-report.md#ordered-prefix-page-20261211) · [耗时对照](docs/performance-report-2026-10-30.md#ordered-prefix-page-cost-20261211)

</details>

[查看历史更新](docs/archive/CHANGELOG.md)
