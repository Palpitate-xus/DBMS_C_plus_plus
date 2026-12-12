# 更新日志

<details>
<summary>可以用二进制文件和 PostgreSQL 交换数据了 · 2026-12-12</summary>

`COPY` 可以直接传输整数、时间和原始字节等数据。导入前请检查两边的列类型和顺序。文件里没有列名。

[支持的类型和示例](docs/MANUAL.md#copy-binary) · [互相导入测试](docs/test-report.md#copy-binary-20261212) · [传输量和耗时](docs/performance-report-2026-10-30.md#copy-binary-cost-20261212)

</details>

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

[查看历史更新](docs/archive/CHANGELOG.md)
