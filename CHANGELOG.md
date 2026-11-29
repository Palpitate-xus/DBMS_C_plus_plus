# 更新日志

<details>
<summary>同时使用同一个唯一编号，只能保存一笔</summary>

例如，两个人同时把不同工单改成编号 30，后来的修改会先等待。前一笔保存成功后，后一笔会收到重复编号提示。前一笔撤销后，编号 30 可以继续使用。

2026-11-29 · [测试结果](docs/test-report.md#immediate-unique-concurrency-tests) · [性能报告](docs/performance-report-2026-10-30.md#immediate-unique-concurrency-cost)

</details>

<details>
<summary>批量改唯一编号时少查文件</summary>

修改多笔订单的唯一编号时，数据库会一起读取这批记录所需的信息，减少重复查文件。

2026-11-29 · [测试结果](docs/test-report.md#unique-page-status-tests) · [性能报告](docs/performance-report-2026-10-30.md#unique-page-status-cost)

</details>

<details>
<summary>多人改编号时，会等旧编号释放</summary>

例如，甲把编号 10 改成 11，乙想用编号 10。甲提交修改后，乙就可以用 10。如果甲撤销修改，编号 10 仍被占用。

2026-11-29 · [测试结果](docs/test-report.md#unique-reuse-concurrent) · [性能报告](docs/performance-report-2026-10-30.md#unique-reuse-concurrent-cost)

</details>

[查看更早的更新](docs/archive/CHANGELOG.md)
