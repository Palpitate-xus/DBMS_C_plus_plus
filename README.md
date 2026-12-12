# DBMS C++

用 C++ 编写的关系数据库。你可以在终端里直接运行 SQL，也可以用 `psql` 连接。

[编译并启动](docs/MANUAL.md#1-快速开始) · [运行第一条查询](docs/MANUAL.md#first-query) · [全部文档](docs/README.md)

## 最近更新

<details>
<summary>可以用二进制文件和 PostgreSQL 交换数据了 · 2026-12-12</summary>

`COPY` 可以直接传输整数、时间和原始字节等数据。导入前请检查两边的列类型和顺序。文件里没有列名。

[支持的类型和示例](docs/MANUAL.md#copy-binary)

</details>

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

[更新详情与历史](CHANGELOG.md)
