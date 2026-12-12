# 更新日志

<details>
<summary>先算每行金额再求总和，可以一次读完 · 2026-12-12</summary>

在一张表上统计整数时，可以边读边做加减乘除，再把每行的结果计入总和、平均值或其他统计。

[测试结果](docs/test-report.md#stored-integer-expression-20261212) · [耗时对照](docs/performance-report-2026-10-30.md#stored-integer-expression-cost-20261212)

</details>

<details>
<summary>统计文本长度时，少处理无关内容 · 2026-12-12</summary>

统计一张表中某列的总字符数和总字节数时，数据库可以共用读到的文本，跳过同一行里其他用不到的长文本。

[测试结果](docs/test-report.md#stored-text-length-20261212) · [耗时对照](docs/performance-report-2026-10-30.md#stored-text-length-cost-20261212)

</details>

<details>
<summary>统计整数时，可以边读边算 · 2026-12-12</summary>

对一张普通表做简单统计时，记录数、整数总和、平均值、最小值和最大值可以在同一次读表中算出。

[测试结果](docs/test-report.md#stored-integer-aggregate-20261212) · [耗时对照](docs/performance-report-2026-10-30.md#stored-integer-aggregate-cost-20261212)

</details>

[查看历史更新](docs/archive/CHANGELOG.md)
