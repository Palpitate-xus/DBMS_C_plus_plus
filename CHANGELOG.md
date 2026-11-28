# 更新日志

<details>
<summary>同步库存时，可以自动给新商品编号</summary>

用一条 `MERGE` 命令同步库存时，数据库可以给新增商品自动编号，也可以按表的设置填上默认数量。

2026-11-28 · [使用方法](docs/MANUAL.md#merge) · [测试报告](docs/test-report.md#merge-insert-actions-20261128) · [性能报告](docs/performance-report-2026-10-30.md#merge-insert-actions-cost-20261128)

</details>

<details>
<summary>按编号同步库存，少改几件更快</summary>

如果表用商品编号来唯一识别每件商品（也就是主键），数据库可以直接找到要改的商品，省去扫描整张表的时间。

2026-11-28 · [使用方法](docs/MANUAL.md#merge) · [测试报告](docs/test-report.md#merge-primary-key-20261128) · [性能报告](docs/performance-report-2026-10-30.md#merge-primary-key-cost-20261128)

</details>

<details>
<summary>零星更新库存时，少做几次整表统计</summary>

连续同步几笔库存变动时，数据库会累计已经保存的改动，达到设定数量后才自动更新用来选择查询方式的统计信息。

2026-11-28 · [使用方法](docs/MANUAL.md#merge) · [测试报告](docs/test-report.md#merge-auto-analyze-20261128) · [性能报告](docs/performance-report-2026-10-30.md#merge-auto-analyze-cost-20261128)

</details>

[查看更早的更新和发布记录](docs/archive/CHANGELOG.md)
