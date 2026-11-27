# 更新日志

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

<details>
<summary>新增记录时，少访问一次数据页</summary>

例如新增一笔订单，数据库选好存放位置后，先把完整记录写进恢复日志，再更新数据页。日志写入失败时，原数据页保留原样。

2026-11-27 · [使用方法](docs/MANUAL.md#插入时如何找空位) · [测试报告](docs/test-report.md#heap-tuple-insert-20261127) · [性能报告](docs/performance-report-2026-10-30.md#heap-tuple-insert-cost-20261127)

</details>

[查看更早的更新和发布记录](docs/archive/CHANGELOG.md)
