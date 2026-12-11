# 更新日志

<details>
<summary>批量删除订单时，可以共用检查规则 · 2026-12-11</summary>

一条删除命令处理几十笔订单时，可以反复使用已读入的规则，逐笔判断是否该删。

[用法示例](docs/MANUAL.md#keep-protected-orders) · [测试结果](docs/test-report.md#plpgsql-body-reuse-20261211) · [耗时对照](docs/performance-report-2026-10-30.md#plpgsql-body-reuse-cost-20261211)

</details>

<details>
<summary>清理旧订单时，可以保留仍在处理的订单 · 2026-12-11</summary>

给仍在处理的订单加上保护标记即可保留它们。删除结果和归档记录只列出实际删掉的订单。

[用法示例](docs/MANUAL.md#keep-protected-orders) · [测试结果](docs/test-report.md#before-delete-trigger-result-20261211) · [耗时对照](docs/performance-report-2026-10-30.md#before-delete-trigger-cost-20261211)

</details>

<details>
<summary>合并库存时，跳过一条更新后还能继续处理 · 2026-12-11</summary>

例如，可以跳过数量为负数的记录，再用同一商品的下一条记录更新库存。如果两条记录都要修改同一笔库存，整次合并会报错并撤销本次改动。

[用法示例](docs/MANUAL.md#merge-skip-first-stock-change) · [测试结果](docs/test-report.md#merge-repeated-trigger-target-20261211) · [耗时对照](docs/performance-report-2026-10-30.md#merge-repeated-trigger-cost-20261211)

</details>

[查看历史更新](docs/archive/CHANGELOG.md)
