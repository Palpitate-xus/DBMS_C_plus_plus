# 更新日志

<details>
<summary>按权限筛选账号时，能查到正确的名单</summary>

如果应用用数字记录权限，过去查“谁可以导出”可能会列出整张表。现在只返回带有导出标记的账号。

2026-11-29 · [SQL 示例](docs/MANUAL.md#export-access) · [测试结果](docs/test-report.md#integer-bitwise-checks) · [性能报告](docs/performance-report-2026-10-30.md#integer-bitwise-cost)

</details>

<details>
<summary>用字符编码写入的表情能原样读回</summary>

有些应用会把表情写成字符编码。现在这样保存「雪😀」，查出来仍是「雪😀」。编码写错时会收到错误提示。

2026-11-29 · [SQL 示例](docs/MANUAL.md#unicode-order-note) · [测试结果](docs/test-report.md#unicode-escape-checks) · [性能报告](docs/performance-report-2026-10-30.md#unicode-escape-cost)

</details>

<details>
<summary>分两行写的文字会完整保存</summary>

在 SQL 里把单引号括起来的“待”和“发货”分两行写，现在能保存为“待发货”。以前查询可能只读到“待”。

2026-11-29 · [操作示例](docs/MANUAL.md#continued-order-note) · [测试结果](docs/test-report.md#continued-text-checks) · [性能报告](docs/performance-report-2026-10-30.md#continued-text-cost)

</details>

[查看更早的更新](docs/archive/CHANGELOG.md)
