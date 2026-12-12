# 更新日志

<details>
<summary>按编号统计时，可以读够前几组就停 · 2026-12-12</summary>

例如，按唯一的整数商品编号汇总，只查看编号最大的 20 组时，可以从这些编号开始读。查询要求先跳过几组时，数据库也会把这几组算进去。

[测试结果](docs/test-report.md#grouped-primary-page-20261212) · [耗时对照](docs/performance-report-2026-10-30.md#grouped-primary-page-cost-20261212)

</details>

<details>
<summary>按商品编号分组后，可以按名称筛选 · 2026-12-12</summary>

按商品的主键分组时，可以用商品名称筛选统计结果。如果整数编号已经能确定分组，就可以跳过查询用不到的长说明。

[测试结果](docs/test-report.md#grouped-primary-key-20261212) · [耗时对照](docs/performance-report-2026-10-30.md#grouped-primary-key-cost-20261212)

</details>

<details>
<summary>抽查订单时，可以跳过无关备注 · 2026-12-12</summary>

抽取一批订单后，如果只按订单编号筛选、计数或排序，数据库可以跳过长备注。

[测试结果](docs/test-report.md#sampled-filter-20261212) · [耗时对照](docs/performance-report-2026-10-30.md#sampled-filter-cost-20261212)

</details>

[查看历史更新](docs/archive/CHANGELOG.md)
