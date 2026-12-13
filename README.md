# DBMS C++

用 C++ 编写的关系数据库。你可以在终端里直接运行 SQL，也可以用 `psql` 连接。

[编译并启动](docs/MANUAL.md#1-快速开始) · [运行第一条查询](docs/MANUAL.md#first-query) · [全部文档](docs/README.md)

## 最近更新

<details>
<summary>整表导出会按当前时区显示时间了 · 2026-12-13</summary>

导出文本或 CSV 时，带时区的时间会按当前连接的时区显示，坐标也会保留括号。本机测试中，导出约 1 MB 的纯文本查询结果，耗时减少了 25.5% 到 31.0%。

[使用示例](docs/MANUAL.md#copy-output)

</details>

<details>
<summary>查询结果可以直接保存到服务器了 · 2026-12-13</summary>

管理员可以先筛选、计算或排序，再把结果保存为文本、CSV 或二进制文件。导出前请确认路径，已有文件会被覆盖。

[导出示例](docs/MANUAL.md#copy-query-file)

</details>

<details>
<summary>查询表里的多维数组更快了 · 2026-12-13</summary>

读取 64 行 16×16 整数数组并返回二进制结果，客户端等待时间从 113 毫秒降到 58 毫秒。测试也核对了空值、负下标和重启后的数据。

[查询耗时](docs/performance-report-2026-10-30.md#stored-array-query-20261213)

</details>

[更新详情与历史](CHANGELOG.md)
