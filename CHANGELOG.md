# 更新日志

<details>
<summary>直接调用函数时，能看到准确的转换错误 · 2026-12-12</summary>

例如，函数尝试把 `bad` 写进整数变量时，直接调用它的程序会收到转换错误。这次调用已经写入的记录也会撤销。

[测试结果](docs/test-report.md#plpgsql-literal-assignment-20261212) · [耗时对照](docs/performance-report-2026-10-30.md#plpgsql-literal-assignment-cost-20261212)

</details>

<details>
<summary>事务结束后，查表恢复原来的顺序 · 2026-12-12</summary>

例如，函数临时改去另一个仓库查同名的库存表。事务结束后，查询会恢复原来的查找顺序。

[测试结果](docs/test-report.md#routine-search-path-scope-20261212) · [耗时对照](docs/performance-report-2026-10-30.md#routine-search-path-scope-cost-20261212)

</details>

<details>
<summary>函数反复查表时，减少重复工作 · 2026-12-12</summary>

例如，计算多件商品的总价时，数据库可以沿用同一条查询的准备结果，每次按当前商品编号查价格。

[测试结果](docs/test-report.md#plpgsql-repeated-read-20261212) · [耗时对照](docs/performance-report-2026-10-30.md#plpgsql-repeated-read-cost-20261212)

</details>

[查看历史更新](docs/archive/CHANGELOG.md)
