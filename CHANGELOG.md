# 更新日志

<details>
<summary>日志字段多，翻页少做重复检查 · 2026-12-11</summary>

读取一条日志时，顺便记下哪些字段没填，不用为每一列再去查一次。没填的值仍然和 0、空文字分开。

[测试结果](docs/test-report.md#ordered-page-null-bitmap-20261211) · [耗时对照](docs/performance-report-2026-10-30.md#ordered-page-null-bitmap-cost-20261211)

</details>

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

[查看历史更新](docs/archive/CHANGELOG.md)
