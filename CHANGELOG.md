# 更新日志

<details>
<summary>合并时可以直接使用默认值</summary>

比如新增库存记录时，只需写出手头有的值，数据库可以自动编号并填上默认数量。

2026-11-28 · [使用方法](docs/MANUAL.md#merge) · [测试报告](docs/test-report.md#merge-insert-actions-20261128) · [性能报告](docs/performance-report-2026-10-30.md#merge-insert-actions-cost-20261128)

</details>

<details>
<summary>合并少量记录时，可以按主键直接找</summary>

比如给大商品表里的几件商品更新库存，数据库可以直接找到这几条记录，省去扫描整张表的时间。

2026-11-28 · [使用方法](docs/MANUAL.md#merge) · [测试报告](docs/test-report.md#merge-primary-key-20261128) · [性能报告](docs/performance-report-2026-10-30.md#merge-primary-key-cost-20261128)

</details>

<details>
<summary>合并少量记录时，省去重复统计</summary>

比如只改一件商品的库存，数据库可以按正常规则等修改积累到一定数量，再重算整张表的统计信息。

2026-11-28 · [使用方法](docs/MANUAL.md#merge) · [测试报告](docs/test-report.md#merge-auto-analyze-20261128) · [性能报告](docs/performance-report-2026-10-30.md#merge-auto-analyze-cost-20261128)

</details>

[查看更早的更新和发布记录](docs/archive/CHANGELOG.md)
