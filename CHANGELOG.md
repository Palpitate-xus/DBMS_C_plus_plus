# 更新日志

<details>
<summary>插入结果超过一条时，函数更早报错 · 2026-12-12</summary>

函数用 `INSERT ... RETURNING ... INTO` 接收单条结果时，普通插入最多读到第二条返回记录。如果有两条，函数报错并撤销写入。遇到冲突而跳过的输入不计入这两条。

[测试结果](docs/test-report.md#insert-returning-demand-20261212) · [耗时对照](docs/performance-report-2026-10-30.md#insert-returning-demand-cost-20261212)

</details>

<details>
<summary>按编号和状态查询补货记录更快 · 2026-12-12</summary>

查询时可以先按商品编号找记录，再检查数量和状态。实测一次查 32 个编号，补货表只需取回 24 条记录交给筛选条件判断。

[测试结果](docs/test-report.md#correlated-filter-20261212) · [耗时对照](docs/performance-report-2026-10-30.md#correlated-filter-cost-20261212)

</details>

<details>
<summary>缺少商品编号时，查询会跳过查表 · 2026-12-12</summary>

按商品编号查补货量时，符合条件的空编号直接得到空值。填了编号的记录仍按编号查找，省去一部分重复的查表准备。

[测试结果](docs/test-report.md#correlated-null-key-20261212) · [耗时对照](docs/performance-report-2026-10-30.md#correlated-null-key-cost-20261212)

</details>

[查看历史更新](docs/archive/CHANGELOG.md)
