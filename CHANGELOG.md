# 更新日志

<details>
<summary>撤销一批改动时，减少重复写盘</summary>

一起撤销多笔订单的修改时，数据库会集中写盘。重启后仍能读到修改前的订单。

2026-11-29 · [测试结果](docs/test-report.md#rollback-batched-table-sync) · [性能报告](docs/performance-report-2026-10-30.md#rollback-batched-table-sync-cost)

</details>

<details>
<summary>同时提交和撤销同一笔改动时，只会成功一次</summary>

一个连接要求提交，另一个同时要求撤销。数据库只处理其中一个请求，避免双方都收到成功提示。

2026-11-29 · [测试结果](docs/test-report.md#prepared-name-decisions) · [性能报告](docs/performance-report-2026-10-30.md#prepared-name-decision-cost)

</details>

<details>
<summary>修复保存后读回最小整数时的错误</summary>

现在保存编号 `-9223372036854775808` 并立即读回时，返回值与写入值一致。

2026-11-29 · [测试结果](docs/test-report.md#signed-integer-unique-tests) · [性能报告](docs/performance-report-2026-10-30.md#signed-integer-unique-cost)

</details>

[查看历史更新](docs/archive/CHANGELOG.md)
