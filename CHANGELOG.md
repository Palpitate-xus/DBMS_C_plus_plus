# 更新日志

<details>
<summary>统计总记录数和填了 IP 地址的记录数更快了</summary>

一张访问日志表有 1,120 条记录。两轮本机测试中，查总数的时间都缩短了约四成。只统计填了 IP 地址的记录也更快。

2026-11-29 · [查询示例](docs/MANUAL.md#count-filled-columns) · [测试结果](docs/test-report.md#mixed-column-count-20261129) · [性能报告](docs/performance-report-2026-10-30.md#mixed-column-count-cost-20261129)

</details>

<details>
<summary>一次导出上千条 IP 地址记录更快了</summary>

在本机按编号导出 1,120 条地址记录，两轮测试中，客户端收齐结果的时间都从约 29 毫秒缩短到约 18 毫秒。

2026-11-29 · [查询示例](docs/MANUAL.md#receive-query-rows) · [测试结果](docs/test-report.md#data-row-delivery-20261129) · [性能报告](docs/performance-report-2026-10-30.md#data-row-cost-20261129)

</details>

<details>
<summary>导出 IP 地址时，可以指定用数据库自带的转换函数</summary>

现在写 `text(address)` 就能把地址导出为 `192.0.2.7/32` 这样的文字。如果项目里也有自己写的 `text` 函数，写 `pg_catalog.text(address)` 就能明确选用数据库自带的版本。

2026-11-29 · [查询示例](docs/MANUAL.md#text-function-address) · [测试结果](docs/test-report.md#text-function-address-20261129) · [性能报告](docs/performance-report-2026-10-30.md#text-function-cost-20261129)

</details>

[查看更早的更新和发布记录](docs/archive/CHANGELOG.md)
