# 更新日志

<details>
<summary>按清单修改订单时，找不到订单也能很快返回</summary>

一张表有 2,048 笔订单，清单里有 8 条修正。按店铺和订单号删除一笔不存在的订单，实测耗时从约 126 至 128 毫秒降到 2.9 毫秒。

2026-11-28 · [使用方法](docs/MANUAL.md#write-by-primary-key) · [测试报告](docs/test-report.md#joined-composite-miss-20261128) · [性能报告](docs/performance-report-2026-10-30.md#joined-composite-miss-cost-20261128)

</details>

<details>
<summary>按修正清单改一笔订单更快了</summary>

给出店铺和订单号，就能按清单里的数量调整订单。在有 2,048 笔订单的测试中，改一笔的耗时从约 193 至 200 毫秒降到 3.6 毫秒。

2026-11-28 · [使用方法](docs/MANUAL.md#write-by-primary-key) · [测试报告](docs/test-report.md#joined-composite-mutation-20261128) · [性能报告](docs/performance-report-2026-10-30.md#joined-composite-mutation-cost-20261128)

</details>

<details>
<summary>只修改仍待处理的订单更快了</summary>

按店铺和订单号修改数量时，可以要求订单仍处于待处理状态。在有 2,048 笔订单的测试中，这次更新从约 27 至 29 毫秒缩短到 3.1 毫秒。

2026-11-28 · [使用方法](docs/MANUAL.md#write-by-primary-key) · [测试报告](docs/test-report.md#composite-mutation-filter-20261128) · [性能报告](docs/performance-report-2026-10-30.md#composite-mutation-filter-cost-20261128)

</details>

[查看更早的更新和发布记录](docs/archive/CHANGELOG.md)
