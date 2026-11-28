# 更新日志

<details>
<summary>更新数据前，可以先查看结果有哪些列</summary>

例如，一条更新语句会返回订单号和新数量。现在，客户端在执行前就能读到这两列的名称和类型，即使没有订单符合条件也一样。

2026-11-28 · [使用方法](docs/MANUAL.md#describe-write-results) · [测试报告](docs/test-report.md#returning-describe-20261128) · [性能报告](docs/performance-report-2026-10-30.md#returning-describe-cost-20261128)

</details>

<details>
<summary>按清单批量更新或删除数据更快了</summary>

按店铺和订单号，从 2,048 笔订单中更新清单指定的 32 笔。两轮本机磁盘测试中，旧版需要约 0.4 秒，新版只需 23 到 34 毫秒。

2026-11-28 · [使用方法](docs/MANUAL.md#write-by-primary-key) · [测试报告](docs/test-report.md#joined-source-key-20261128) · [性能报告](docs/performance-report-2026-10-30.md#joined-source-key-cost-20261128)

</details>

<details>
<summary>删除时，能更快确认订单不存在</summary>

用一张 8 条记录的清单核对 2,048 笔订单。按店铺和订单号删除时，如果找不到指定订单，数据库约 2.9 毫秒就能返回，旧版需要约 127 毫秒。

2026-11-28 · [使用方法](docs/MANUAL.md#write-by-primary-key) · [测试报告](docs/test-report.md#joined-composite-miss-20261128) · [性能报告](docs/performance-report-2026-10-30.md#joined-composite-miss-cost-20261128)

</details>

[查看更早的更新和发布记录](docs/archive/CHANGELOG.md)
