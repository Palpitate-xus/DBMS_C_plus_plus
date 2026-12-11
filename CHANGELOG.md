# 更新日志

<details>
<summary>跳过一条库存更新后，还能处理同一商品的下一条 · 2026-12-11</summary>

例如，合并两条库存更新时，可以跳过数量为负数的第一条，再用第二条更新库存。如果两条都要改同一笔库存，整次合并会报错，本次库存改动会撤销。

[用法示例](docs/MANUAL.md#merge-skip-first-stock-change) · [测试结果](docs/test-report.md#merge-repeated-trigger-target-20261211) · [耗时对照](docs/performance-report-2026-10-30.md#merge-repeated-trigger-cost-20261211)

</details>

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

[查看历史更新](docs/archive/CHANGELOG.md)
