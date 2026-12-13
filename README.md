# DBMS C++

用 C++ 编写的关系数据库。你可以在终端里直接运行 SQL，也可以用 `psql` 连接。

[编译并启动](docs/MANUAL.md#1-快速开始) · [运行第一条查询](docs/MANUAL.md#first-query) · [全部文档](docs/README.md)

## 最近更新

<details>
<summary>查询表里的多维数组更快了 · 2026-12-13</summary>

读取 64 行 16×16 整数数组并返回二进制结果，客户端等待时间从 113 毫秒降到 58 毫秒。测试也核对了空值、负下标和重启后的数据。

[查询耗时](docs/performance-report-2026-10-30.md#stored-array-query-20261213)

</details>

<details>
<summary>和 PostgreSQL 交换数据时可以保留数组下标了 · 2026-12-13</summary>

二进制 `COPY` 现在支持 18 种数组，包括整数、文本和时间。导入多维数组时会保留下标、空元素和带换行的文本。

[支持的类型和示例](docs/MANUAL.md#copy-binary-arrays)

</details>

<details>
<summary>可以用二进制文件和 PostgreSQL 交换数据了 · 2026-12-12</summary>

`COPY` 可以直接传输整数、时间和原始字节等数据。导入前请检查两边的列类型和顺序。文件里没有列名。

[支持的类型和示例](docs/MANUAL.md#copy-binary)

</details>

[更新详情与历史](CHANGELOG.md)
