# 更新日志

<details>
<summary>查询视图时，客户端能认出列的来源 · 2026-12-11</summary>

客户端可以认出结果里的字段来自哪个视图。给字段换个显示名，也不会认错来源。

[用法示例](docs/MANUAL.md#ordinary-view-column-origin) · [测试结果](docs/test-report.md#ordinary-view-column-origin-20261211) · [耗时对照](docs/performance-report-2026-10-30.md#ordinary-view-column-origin-cost-20261211)

</details>

<details>
<summary>三角函数可以直接用角度 · 2026-12-11</summary>

不用先把角度换成弧度。用 `sind(30)` 得到 0.5，用 `cosd(90)` 得到 0。

[用法示例](docs/MANUAL.md#degree-trigonometry) · [测试结果](docs/test-report.md#degree-trigonometry-20261211) · [耗时对照](docs/performance-report-2026-10-30.md#degree-trigonometry-cost-20261211)

</details>

<details>
<summary>固定数字的对数，不必每行重算 · 2026-12-11</summary>

如果查询每一行都用同一个固定数字算对数，数据库只算一次。输入不对时，会在返回结果表头前报错。用每行自己的数字时，仍按行计算。

[用法示例](docs/MANUAL.md#constant-logarithms) · [测试结果](docs/test-report.md#numeric-log-planning-20261211) · [耗时对照](docs/performance-report-2026-10-30.md#numeric-log-planning-cost-20261211)

</details>

[查看历史更新](docs/archive/CHANGELOG.md)
