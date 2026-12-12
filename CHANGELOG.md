# 更新日志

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

<details>
<summary>函数能判断这次有没有改动数据 · 2026-12-12</summary>

例如，更新库存时，函数可以判断是否真的更新了一条记录。商品不存在，或这次更新被跳过时，函数就能知道没有改动。一次只改动一条记录时，函数还可以取到改动返回的值，例如更新后的库存数量。

[测试结果](docs/test-report.md#plpgsql-mutation-found-20261212) · [耗时对照](docs/performance-report-2026-10-30.md#plpgsql-mutation-found-cost-20261212)

</details>

[查看历史更新](docs/archive/CHANGELOG.md)
