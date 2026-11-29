# 更新日志

<details>
<summary>分两行写的订单状态，现在能完整保存和读回</summary>

在 `psql` 里把 `'待'` 和 `'发货'` 写在相邻两行，写入后就能读到完整的“待发货”。以前查询可能只返回“待”，插入时还可能报错。

2026-11-29 · [操作示例](docs/MANUAL.md#continued-order-note) · [测试结果](docs/test-report.md#continued-text-checks) · [性能报告](docs/performance-report-2026-10-30.md#continued-text-cost)

</details>

<details>
<summary>可以暂停记录订单表的改动</summary>

暂停后，新订单仍会保存。恢复记录时可以选择只看新增订单，暂停期间的订单不会出现在这份记录里。

2026-11-29 · [操作示例](docs/MANUAL.md#pause-publication) · [测试结果](docs/test-report.md#publication-action-checks) · [性能报告](docs/performance-report-2026-10-30.md#directory-write-cost)

</details>

<details>
<summary>把一批日志编号复制到另一张表更快了</summary>

在有 52 张表的测试库中，一次复制 512 条日志的编号。两轮测试分别从 329 毫秒缩短到 218 毫秒、从 331 毫秒缩短到 235 毫秒。

2026-11-29 · [操作示例](docs/MANUAL.md#copy-log-rows) · [测试结果](docs/test-report.md#publication-action-checks) · [性能报告](docs/performance-report-2026-10-30.md#directory-write-cost)

</details>

[查看更早的更新和发布记录](docs/archive/CHANGELOG.md)
