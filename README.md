# DBMS C++

用 C++ 编写的关系数据库。你可以在终端里直接运行 SQL，也可以用 `psql` 连接。

[编译并启动](docs/MANUAL.md#1-快速开始) · [运行第一条查询](docs/MANUAL.md#first-query) · [全部文档](docs/README.md)

## 最近更新

<details>
<summary>导入文本和 CSV 文件时可以核对列名了 · 2026-12-12</summary>

用 `HEADER MATCH` 导入数据，列名或顺序不对时，数据库会报错并撤销这次导入。通过客户端传输或读取服务器文件都能使用。

[文本示例](docs/MANUAL.md#copy-text-input) · [CSV 示例](docs/MANUAL.md#copy-csv-files)

</details>

<details>
<summary>向有主键的表批量导入数据更快了 · 2026-12-12</summary>

用 `COPY` 向主键表导入 1,024 行，测试耗时从 3.29 秒降到 0.73 秒。如果最后一行的主键重复，整批记录仍会撤销。

[查看实测耗时](docs/performance-report-2026-10-30.md#copy-batch-cost-20261212)

</details>

<details>
<summary>输入日期和时区后，数据库能识别夏令时 · 2026-12-12</summary>

同样是纽约早上 8 点半，数据库会根据日期判断是否采用夏令时。写入后，即使切换时区，仍能读回原来的时间和偏移。

[查看示例](docs/MANUAL.md#timetz-zones)

</details>

[更新详情与历史](CHANGELOG.md)
