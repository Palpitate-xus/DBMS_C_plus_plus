# 更新日志

<details>
<summary>查询表里的多维数组更快了 · 2026-12-13</summary>

读取 64 行 16×16 整数数组并返回二进制结果，客户端等待时间从 113 毫秒降到 58 毫秒。测试也核对了空值、负下标和重启后的数据。

[查询耗时](docs/performance-report-2026-10-30.md#stored-array-query-20261213) · [正确性和恢复测试](docs/test-report.md#stored-array-query-20261213)

</details>

<details>
<summary>和 PostgreSQL 交换数据时可以保留数组下标了 · 2026-12-13</summary>

二进制 `COPY` 现在支持 18 种数组，包括整数、文本和时间。导入多维数组时会保留下标、空元素和带换行的文本。

[支持的类型和示例](docs/MANUAL.md#copy-binary-arrays) · [互相导入测试](docs/test-report.md#copy-binary-arrays-20261213) · [查询和导入耗时](docs/performance-report-2026-10-30.md#copy-binary-array-cost-20261213)

</details>

<details>
<summary>可以用二进制文件和 PostgreSQL 交换数据了 · 2026-12-12</summary>

`COPY` 可以直接传输整数、时间和原始字节等数据。导入前请检查两边的列类型和顺序。文件里没有列名。

[支持的类型和示例](docs/MANUAL.md#copy-binary) · [互相导入测试](docs/test-report.md#copy-binary-20261212) · [传输量和耗时](docs/performance-report-2026-10-30.md#copy-binary-cost-20261212)

</details>

[查看历史更新](docs/archive/CHANGELOG.md)
