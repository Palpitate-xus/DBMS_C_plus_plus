# 更新日志

<details>
<summary>可以一起改配送区编号和使用它的订单</summary>

启用提交时检查后，可以先改配送区的编号，再改订单。两边都改好就能保存。如果还有订单用了旧编号，提交会失败，原来的数据会保留。

2026-11-29 · [SQL 示例](docs/MANUAL.md#change-delivery-zone-code) · [测试结果](docs/test-report.md#deferred-parent-keys) · [性能报告](docs/performance-report-2026-10-30.md#deferred-parent-keys-cost)

</details>

<details>
<summary>改公式后，订单里的商品编号仍要有效</summary>

如果修改商品编号的公式，数据库会检查算出的编号是否存在于商品表中。编号找不到时会报错，并保留原来的公式和数据。

2026-11-29 · [SQL 示例](docs/MANUAL.md#change-generated-product-code) · [测试结果](docs/test-report.md#foreign-key-generation-expression) · [性能报告](docs/performance-report-2026-10-30.md#foreign-key-generation-expression-cost)

</details>

<details>
<summary>重算旧数据前，备份可以少读一遍文件</summary>

改公式需要重算旧数据时，数据库先备份。有些文件现在可以边复制边检查，省去再读一遍。

2026-11-29 · [测试结果](docs/test-report.md#transaction-backup-nested-file-tests) · [性能报告](docs/performance-report-2026-10-30.md#transaction-backup-nested-file-cost)

</details>

[查看更早的更新](docs/archive/CHANGELOG.md)
