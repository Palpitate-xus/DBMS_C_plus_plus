# 更新日志

<details>
<summary>按编号合并数据更快</summary>

比如批量更新库存时，数据库可以先找出整数编号相同的商品，再检查其他条件，减少逐条比较的次数。

2026-11-27 · [使用方法](docs/MANUAL.md#merge) · [测试报告](docs/test-report.md#merge-integer-candidates-20261127) · [性能报告](docs/performance-report-2026-10-30.md#merge-integer-candidate-cost-20261127)

</details>

<details>
<summary>几笔库存变动可以直接写进一条命令</summary>

把商品编号和新数量直接写进 `MERGE` 命令，就能更新已有商品，也能添加新商品。

2026-11-27 · [使用方法](docs/MANUAL.md#merge) · [测试报告](docs/test-report.md#merge-values-20261127) · [性能报告](docs/performance-report-2026-10-30.md#merge-values-cost-20261127)

</details>

<details>
<summary>一次写入多行数据更快</summary>

比如一次导入多笔订单时，数据库可以共用已经读到的表结构，同时照常检查每笔订单并补上默认值。

2026-11-27 · [使用方法](docs/MANUAL.md#插入) · [测试报告](docs/test-report.md#batch-insert-schema-20261127) · [性能报告](docs/performance-report-2026-10-30.md#batch-insert-schema-cost-20261127)

</details>

[查看更早的更新和发布记录](docs/archive/CHANGELOG.md)
