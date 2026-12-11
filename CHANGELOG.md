# 更新日志

<details>
<summary>清理订单时，可以保留标记为受保护的订单 · 2026-12-11</summary>

例如，清理旧订单时，可以给仍在处理的订单加保护标记。删除结果和归档记录只会列出实际删掉的订单。

[用法示例](docs/MANUAL.md#keep-protected-orders) · [测试结果](docs/test-report.md#before-delete-trigger-result-20261211) · [耗时对照](docs/performance-report-2026-10-30.md#before-delete-trigger-cost-20261211)

</details>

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

[查看历史更新](docs/archive/CHANGELOG.md)
