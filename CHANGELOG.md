# 更新日志

<details>
<summary>更新库存时可以从补货单查数量 · 2026-12-12</summary>

按商品编号查到补货数量后，可以在同一条命令里加到现有库存上。

[用法示例](docs/MANUAL.md#merge-with-lookup) · [测试结果](docs/test-report.md#with-merge-assignment-20261212) · [耗时对照](docs/performance-report-2026-10-30.md#with-merge-assignment-cost-20261212)

</details>

<details>
<summary>批量入库时可以只处理已确认的商品 · 2026-12-12</summary>

一条命令就能选出已确认的商品，再更新已有商品的库存或登记新商品。

[用法示例](docs/MANUAL.md#merge-with-source) · [测试结果](docs/test-report.md#with-merge-20261212) · [耗时对照](docs/performance-report-2026-10-30.md#with-merge-cost-20261212)

</details>

<details>
<summary>库存函数可以返回更新后的数量 · 2026-12-12</summary>

把商品编号和数量传给函数，就能登记或更新库存，并取回写入后的数量。

[用法示例](docs/MANUAL.md#merge-function-parameters) · [测试结果](docs/test-report.md#plpgsql-merge-variables-20261212) · [耗时对照](docs/performance-report-2026-10-30.md#plpgsql-merge-variables-cost-20261212)

</details>

[查看历史更新](docs/archive/CHANGELOG.md)
