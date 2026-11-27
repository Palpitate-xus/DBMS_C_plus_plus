# 更新日志

<details>
<summary>批量合并时，按编号找记录</summary>

例如按商品编号更新库存时，数据库可以先找出编号相同的记录，再检查其他条件，省去逐条比较。

2026-11-27 · [使用方法](docs/MANUAL.md#merge) · [测试报告](docs/test-report.md#merge-integer-candidates-20261127) · [性能报告](docs/performance-report-2026-10-30.md#merge-integer-candidate-cost-20261127)

</details>

<details>
<summary>合并数据时，可以直接写出来源记录</summary>

例如收到两笔库存变动，可以把商品编号和新数量直接写进一条 MERGE 命令，用它更新已有商品并添加新商品。

2026-11-27 · [使用方法](docs/MANUAL.md#merge) · [测试报告](docs/test-report.md#merge-values-20261127) · [性能报告](docs/performance-report-2026-10-30.md#merge-values-cost-20261127)

</details>

<details>
<summary>批量写入时，少重复读取表结构</summary>

一次导入多笔订单时，数据库可以沿用已经读取的列定义。每行仍按表的规则填入默认值并检查数据。

2026-11-27 · [使用方法](docs/MANUAL.md#插入) · [测试报告](docs/test-report.md#batch-insert-schema-20261127) · [性能报告](docs/performance-report-2026-10-30.md#batch-insert-schema-cost-20261127)

</details>

[查看更早的更新和发布记录](docs/archive/CHANGELOG.md)
