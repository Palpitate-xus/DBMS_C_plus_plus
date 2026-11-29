# 更新日志

<details>
<summary>修复了订单备注里的表情有时读错的问题</summary>

有些应用会用一串数字和字母来表示文字。现在用这种方式保存「雪😀」，再查询就能原样读回。编码写错时，数据库会提示错误。

2026-11-29 · [SQL 示例](docs/MANUAL.md#unicode-order-note) · [测试结果](docs/test-report.md#unicode-escape-checks) · [性能报告](docs/performance-report-2026-10-30.md#unicode-escape-cost)

</details>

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

[查看更早的更新和发布记录](docs/archive/CHANGELOG.md)
