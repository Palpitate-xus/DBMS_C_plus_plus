# 更新日志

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

<details>
<summary>两张工单可以直接对调编号</summary>

修改时可以把工单 1 和工单 2 的编号一次对调。把编号检查设在这次修改结束时，数据库就会根据对调后的结果判断有没有重复。

2026-11-29 · [SQL 示例](docs/MANUAL.md#swap-work-order-codes) · [测试结果](docs/test-report.md#deferrable-unique-statements) · [性能报告](docs/performance-report-2026-10-30.md#deferrable-unique-cost)

</details>

[查看更早的更新](docs/archive/CHANGELOG.md)
