# 更新日志

<details>
<summary>批量清理订单时，减少重复读取保护规则 · 2026-12-11</summary>

例如，同一条保护规则要检查几十笔订单时，数据库可以复用已读取的规则，按每笔订单自己的数据判断是否删除。

[用法示例](docs/MANUAL.md#keep-protected-orders) · [测试结果](docs/test-report.md#plpgsql-body-reuse-20261211) · [耗时对照](docs/performance-report-2026-10-30.md#plpgsql-body-reuse-cost-20261211)

</details>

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

[查看历史更新](docs/archive/CHANGELOG.md)
