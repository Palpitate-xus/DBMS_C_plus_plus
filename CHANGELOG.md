# 更新日志

<details>
<summary>合并少量记录时，省去重复统计</summary>

比如只改一件商品的库存，数据库可以按正常规则等修改积累到一定数量，再重算整张表的统计信息。

2026-11-28 · [使用方法](docs/MANUAL.md#merge) · [测试报告](docs/test-report.md#merge-auto-analyze-20261128) · [性能报告](docs/performance-report-2026-10-30.md#merge-auto-analyze-cost-20261128)

</details>

<details>
<summary>合并前，可以先挑出要处理的数据</summary>

比如只想把已确认的入库单合并到库存表，可以在同一条命令里先筛出这些单据，再更新或新增库存记录。

2026-11-28 · [使用方法](docs/MANUAL.md#merge) · [测试报告](docs/test-report.md#merge-select-20261128) · [性能报告](docs/performance-report-2026-10-30.md#merge-select-cost-20261128)

</details>

<details>
<summary>按编号合并数据更快</summary>

比如批量更新库存时，数据库可以先找出整数编号相同的商品，再检查其他条件，减少逐条比较的次数。

2026-11-27 · [使用方法](docs/MANUAL.md#merge) · [测试报告](docs/test-report.md#merge-integer-candidates-20261127) · [性能报告](docs/performance-report-2026-10-30.md#merge-integer-candidate-cost-20261127)

</details>

[查看更早的更新和发布记录](docs/archive/CHANGELOG.md)
