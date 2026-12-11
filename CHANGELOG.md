# 更新日志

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

<details>
<summary>去掉小数末尾多余的零 · 2026-12-11</summary>

用 `trim_scale()` 就能把 `8.4100` 变成 `8.41`。结果还是数字，可以继续算，原数值不变。

[用法示例](docs/MANUAL.md#trim-decimal-zeros) · [测试结果](docs/test-report.md#numeric-trim-scale-20261211) · [耗时对照](docs/performance-report-2026-10-30.md#numeric-trim-scale-cost-20261211)

</details>

[查看历史更新](docs/archive/CHANGELOG.md)
