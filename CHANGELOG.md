# 更新日志

<details>
<summary>大型报表计算排名和累计时，可以少占一些内存 · 2026-12-11</summary>

排名、累计和查上一行都可能用到前后的记录。记录太宽或太多时，数据库可以先放进临时文件，需要哪行再读回来。

[使用说明](docs/MANUAL.md#window-row-work-mem) · [测试结果](docs/test-report.md#window-row-spill-20261211) · [性能报告](docs/performance-report-2026-10-30.md#window-row-spill-cost-20261211)

</details>

<details>
<summary>报表算完小计，可以直接排名 · 2026-12-11</summary>

按商品类别汇总销量后，同一条查询就能给各类别排名，或按日期算累计销量。用来筛掉小计的条件会先执行，被筛掉的类别不会参与排名。

[使用说明](docs/MANUAL.md#window-after-grouping) · [测试结果](docs/test-report.md#grouped-window-20261211) · [性能报告](docs/performance-report-2026-10-30.md#grouped-window-cost-20261211)

</details>

<details>
<summary>统计金额时，可以边读边算 · 2026-12-11</summary>

把订单和商品连起来做报表时，用小数存储的金额可以边读边加，算平均值也不用先保存每笔金额。要先去掉相同金额时，数据多了可以分批处理。

也修正了零与负小数相加的错误，例如 `0 + (-0.01)` 现在正确得到 `-0.01`。

[使用说明](docs/MANUAL.md#joined-group-numeric-reductions) · [测试结果](docs/test-report.md#prepared-numeric-reductions-20261211) · [性能报告](docs/performance-report-2026-10-30.md#prepared-numeric-reductions-cost-20261211)

</details>

[查看历史更新](docs/archive/CHANGELOG.md)
