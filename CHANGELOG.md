# 更新日志

<details>
<summary>更新库存前可以补齐数量或保留原记录 · 2026-12-11</summary>

例如，收到的更新缺少数量时，可以沿用原来的数量。按规则跳过的记录不会算作已更新。

[用法示例](docs/MANUAL.md#before-update-stock-rules) · [测试结果](docs/test-report.md#before-update-trigger-result-20261211) · [耗时对照](docs/performance-report-2026-10-30.md#before-update-trigger-cost-20261211)

</details>

<details>
<summary>写入库存前可以先修改或跳过记录 · 2026-12-11</summary>

可以在新增库存前补齐缺少的数量，也可以按规则跳过某条记录。合并和批量导入时也可以这样处理。

[用法示例](docs/MANUAL.md#before-insert-stock-rules) · [测试结果](docs/test-report.md#before-insert-trigger-result-20261211) · [耗时对照](docs/performance-report-2026-10-30.md#before-insert-trigger-cost-20261211)

</details>

<details>
<summary>库存合并可以自动记下每笔改动 · 2026-12-11</summary>

开启记录后，可以查到每次合并增加、修改或删除了哪些库存记录，也能看到各仓库的改动。

[用法示例](docs/MANUAL.md#merge-audit-stock-changes) · [测试结果](docs/test-report.md#merge-trigger-events-20261211) · [耗时对照](docs/performance-report-2026-10-30.md#merge-trigger-cost-20261211)

</details>

[查看历史更新](docs/archive/CHANGELOG.md)
