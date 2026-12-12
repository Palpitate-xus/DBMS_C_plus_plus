# DBMS C++

用 C++ 编写的关系数据库。你可以在终端里直接运行 SQL，也可以用 `psql` 连接。

[编译并启动](docs/MANUAL.md#1-快速开始) · [运行第一条查询](docs/MANUAL.md#first-query) · [全部文档](docs/README.md)

## 最近更新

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

<details>
<summary>修复了数组写入和联表查询中的错误 · 2026-12-12</summary>

向字符和位串数组写入数据时，数据库会检查每个元素的长度。联表查询也可以把两张表的列放进同一个数组。

[查看测试结果和已知问题](docs/test-report.md#regression-20261212)

</details>

[更新详情与历史](CHANGELOG.md)
