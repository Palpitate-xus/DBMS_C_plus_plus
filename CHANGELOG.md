# 更新日志

<details>
<summary>统计文本长度时，只展开用到的文本 · 2026-12-12</summary>

普通单表汇总可直接计算字符数和字节数。同一行的同一列被多个汇总引用时，可以复用已读到的文本。自定义函数仍按实际定义执行。

[测试结果](docs/test-report.md#stored-text-length-20261212) · [耗时对照](docs/performance-report-2026-10-30.md#stored-text-length-cost-20261212)

</details>

<details>
<summary>整数汇总可以边读边算 · 2026-12-12</summary>

普通单表上的计数可以和整数求和、平均值、最小值、最大值共用一次扫描。受支持的整数筛选也在读取时处理。

[测试结果](docs/test-report.md#stored-integer-aggregate-20261212) · [耗时对照](docs/performance-report-2026-10-30.md#stored-integer-aggregate-cost-20261212)

</details>

<details>
<summary>读写时能更快检查数据页 · 2026-12-12</summary>

支持 SSE2 的构建可以一次处理 16 个字节来计算数据页校验值。计算结果和旧版一致，现有数据文件无需转换。

[测试结果](docs/test-report.md#heap-page-fletcher-20261212) · [耗时对照](docs/performance-report-2026-10-30.md#heap-page-fletcher-cost-20261212)

</details>

[查看历史更新](docs/archive/CHANGELOG.md)
