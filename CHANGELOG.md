# 更新日志

<details>
<summary>导入文本和 CSV 文件时可以核对列名了 · 2026-12-12</summary>

用 `HEADER MATCH` 导入数据，列名或顺序不对时，数据库会报错并撤销这次导入。通过客户端传输或读取服务器文件都能使用。

[文本示例](docs/MANUAL.md#copy-text-input) · [CSV 示例](docs/MANUAL.md#copy-csv-files) · [测试结果](docs/test-report.md#copy-text-input-20261212) · [导入耗时](docs/performance-report-2026-10-30.md#copy-text-cost-20261212) · [导出耗时](docs/performance-report-2026-10-30.md#copy-csv-files-cost-20261212)

</details>

<details>
<summary>向有主键的表批量导入数据更快了 · 2026-12-12</summary>

用 `COPY` 导入数据时，如果最后一行的主键重复，整批记录仍会撤销。服务器文件导入遇到非法时间时也会结束自动开启的事务，下一条查询可以正常执行。

[使用说明](docs/MANUAL.md#copy-batch) · [测试结果](docs/test-report.md#copy-batch-20261212) · [耗时对照](docs/performance-report-2026-10-30.md#copy-batch-cost-20261212)

</details>

<details>
<summary>输入日期和时区后，数据库能识别夏令时 · 2026-12-12</summary>

同样是纽约早上 8 点半，数据库会根据日期判断是否采用夏令时。写入后，即使切换时区，仍能读回原来的时间和偏移。

[查看示例](docs/MANUAL.md#timetz-zones) · [测试结果](docs/test-report.md#timetz-zones-20261212) · [查询耗时](docs/performance-report-2026-10-30.md#timetz-zones-cost-20261212)

</details>

[查看历史更新](docs/archive/CHANGELOG.md)
