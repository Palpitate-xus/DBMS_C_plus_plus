# 更新日志

<details>
<summary>查日志列表，不必读大段正文 · 2026-12-11</summary>

按时间查最新几条日志时，如果只看编号和时间，数据库可以跳过长正文。点开某条日志时，再查正文就行。

[用法示例](docs/MANUAL.md#list-events-without-body) · [测试结果](docs/test-report.md#ordered-page-projection-20261211) · [耗时对照](docs/performance-report-2026-10-30.md#ordered-page-projection-cost-20261211)

</details>

<details>
<summary>翻日志可以只看一台设备 · 2026-12-11</summary>

查最新几条日志时，数据库会跳过其他设备的记录，继续找够这一页。不匹配的日志不会占掉名额。

[用法示例](docs/MANUAL.md#filtered-event-pages) · [测试结果](docs/test-report.md#filtered-btree-page-20261211) · [耗时对照](docs/performance-report-2026-10-30.md#filtered-btree-page-cost-20261211)

</details>

<details>
<summary>从上一页的最后一条接着查 · 2026-12-11</summary>

记住上一页最后一条的时间和编号，就能继续往后查。时间相同的日志也不会漏掉。

[用法示例](docs/MANUAL.md#seek-page-after-cursor) · [测试结果](docs/test-report.md#row-cursor-page-20261211) · [耗时对照](docs/performance-report-2026-10-30.md#row-cursor-page-cost-20261211)

</details>

[查看历史更新](docs/archive/CHANGELOG.md)
