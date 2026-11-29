# 更新日志

<details>
<summary>批量更改订单的配送区，保存更快了</summary>

多笔订单换到已有的配送区时，数据库能直接找到对应的记录，省去反复查整张表的时间。

2026-11-29 · [测试结果](docs/test-report.md#deferred-key-index-checks) · [性能报告](docs/performance-report-2026-10-30.md#deferred-key-index-cost)

</details>

<details>
<summary>可以一起改配送区编号和使用它的订单</summary>

把检查设为保存时进行，就能先改配送区编号，再改订单。如果保存时还有订单用了旧编号，这次修改会全部撤销。

2026-11-29 · [SQL 示例](docs/MANUAL.md#change-delivery-zone-code) · [测试结果](docs/test-report.md#deferred-parent-keys) · [性能报告](docs/performance-report-2026-10-30.md#deferred-parent-keys-cost)

</details>

<details>
<summary>改公式后，订单里的商品编号仍要有效</summary>

如果修改商品编号的公式，数据库会检查算出的编号是否存在于商品表中。编号找不到时会报错，并保留原来的公式和数据。

2026-11-29 · [SQL 示例](docs/MANUAL.md#change-generated-product-code) · [测试结果](docs/test-report.md#foreign-key-generation-expression) · [性能报告](docs/performance-report-2026-10-30.md#foreign-key-generation-expression-cost)

</details>

[查看更早的更新](docs/archive/CHANGELOG.md)
