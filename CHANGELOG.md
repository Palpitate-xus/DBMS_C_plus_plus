# 更新日志

<details>
<summary>函数能判断这次有没有改动数据 · 2026-12-12</summary>

例如，更新库存时，函数可以判断是否真的更新了一条记录。商品不存在，或这次更新被跳过时，函数就能知道没有改动。一次只改动一条记录时，函数还可以取到改动返回的值，例如更新后的库存数量。

[测试结果](docs/test-report.md#plpgsql-mutation-found-20261212) · [耗时对照](docs/performance-report-2026-10-30.md#plpgsql-mutation-found-cost-20261212)

</details>

<details>
<summary>函数无法把文字转成整数时，会明确报错 · 2026-12-12</summary>

例如，函数尝试把 `bad` 转成整数时，调用它的程序会收到具体的报错。这次调用已经写入的记录也会撤销。

[测试结果](docs/test-report.md#plpgsql-literal-assignment-20261212) · [耗时对照](docs/performance-report-2026-10-30.md#plpgsql-literal-assignment-cost-20261212)

</details>

<details>
<summary>事务结束后，恢复原来的查表顺序 · 2026-12-12</summary>

例如，函数临时改去另一个仓库查同名的库存表。事务结束后，下次查询会照常先找原来仓库的表。

[测试结果](docs/test-report.md#routine-search-path-scope-20261212) · [耗时对照](docs/performance-report-2026-10-30.md#routine-search-path-scope-cost-20261212)

</details>

[查看历史更新](docs/archive/CHANGELOG.md)
