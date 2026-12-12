# 更新日志

<details>
<summary>从列很多的表里取数据，少做重复检查 · 2026-12-12</summary>

开始读表时就确定所需列的位置，适用于部分查询、排序和分组。每行有多个文本字段要读取时，可以共用一次位置检查。

[测试结果](docs/test-report.md#bound-row-projection-20261212) · [耗时对照](docs/performance-report-2026-10-30.md#bound-row-projection-cost-20261212)

</details>

<details>
<summary>按商品分组时，可以算出每组的订单总额 · 2026-12-12</summary>

修复了先算「数量 × 单价」再分组求和时，结果可能错误地显示为零的问题。只用整数列做统计时，数据库可以略过同一行中用不到的长备注。

[测试结果](docs/test-report.md#stored-group-projection-20261212) · [耗时对照](docs/performance-report-2026-10-30.md#stored-group-projection-cost-20261212)

</details>

<details>
<summary>先算每行金额再求总和，可以一次读完 · 2026-12-12</summary>

在一张表上统计整数时，可以边读边做加减乘除，再把每行的结果计入总和、平均值或其他统计。

[测试结果](docs/test-report.md#stored-integer-expression-20261212) · [耗时对照](docs/performance-report-2026-10-30.md#stored-integer-expression-cost-20261212)

</details>

[查看历史更新](docs/archive/CHANGELOG.md)
