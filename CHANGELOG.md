# 更新日志

<details>
<summary>合并库存时可以从另一份清单查到补货数量 · 2026-12-12</summary>

例如，先列出要处理的商品，合并时再按商品编号从补货清单取出数量，加到现有库存上。

[用法示例](docs/MANUAL.md#merge-with-lookup) · [测试结果](docs/test-report.md#with-merge-assignment-20261212) · [耗时对照](docs/performance-report-2026-10-30.md#with-merge-assignment-cost-20261212)

</details>

<details>
<summary>可以先选出记录，再合并库存 · 2026-12-12</summary>

例如，先从入库单里筛出已确认的商品，再更新现有库存或登记新商品。两步可以写在同一条 SQL 里。

[用法示例](docs/MANUAL.md#merge-with-source) · [测试结果](docs/test-report.md#with-merge-20261212) · [耗时对照](docs/performance-report-2026-10-30.md#with-merge-cost-20261212)

</details>

<details>
<summary>函数可以用传入的数量更新库存 · 2026-12-12</summary>

把商品编号和数量传给函数，数据库就能更新已有商品或登记新商品，再把写入后的数量返回给调用方。

[用法示例](docs/MANUAL.md#merge-function-parameters) · [测试结果](docs/test-report.md#plpgsql-merge-variables-20261212) · [耗时对照](docs/performance-report-2026-10-30.md#plpgsql-merge-variables-cost-20261212)

</details>

[查看历史更新](docs/archive/CHANGELOG.md)
