# 更新日志

<details>
<summary>按清单批量修改或删除订单更快了</summary>

按清单里的店铺和订单号，从 2,048 笔订单中修改指定的 32 笔。本机做了两轮磁盘测试，耗时从 359～469 毫秒降到 23～33 毫秒。

2026-11-28 · [使用方法](docs/MANUAL.md#write-by-primary-key) · [测试报告](docs/test-report.md#joined-source-key-20261128) · [性能报告](docs/performance-report-2026-10-30.md#joined-source-key-cost-20261128)

</details>

<details>
<summary>删除一笔不存在的订单时，等待时间更短了</summary>

一张表里有 2,048 笔订单，修正清单里有 8 条记录。按店铺和订单号删除一笔不存在的订单，耗时从约 127 毫秒降到 2.9 毫秒。

2026-11-28 · [使用方法](docs/MANUAL.md#write-by-primary-key) · [测试报告](docs/test-report.md#joined-composite-miss-20261128) · [性能报告](docs/performance-report-2026-10-30.md#joined-composite-miss-cost-20261128)

</details>

<details>
<summary>用修正清单改一笔订单的数量更快了</summary>

给出店铺和订单号，就能按清单里的修正值调整这笔订单的数量。在有 2,048 笔订单的测试中，耗时从约 0.2 秒降到 3.6 毫秒。

2026-11-28 · [使用方法](docs/MANUAL.md#write-by-primary-key) · [测试报告](docs/test-report.md#joined-composite-mutation-20261128) · [性能报告](docs/performance-report-2026-10-30.md#joined-composite-mutation-cost-20261128)

</details>

[查看更早的更新和发布记录](docs/archive/CHANGELOG.md)
