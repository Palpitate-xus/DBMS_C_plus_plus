# DBMS C++

用 C++ 编写的关系数据库。你可以在终端里直接运行 SQL，也可以用 `psql` 连接。

[编译并启动](docs/MANUAL.md#1-快速开始) · [运行第一条查询](docs/MANUAL.md#first-query) · [全部文档](docs/README.md)

## 最近更新

<details>
<summary>可以和 PostgreSQL 交换 IP 和 MAC 地址了 · 2026-12-13</summary>

二进制 `COPY` 支持 IPv4、IPv6、网段和 MAC 地址。导入地址数组时会保留下标和空值。

[使用示例](docs/MANUAL.md#copy-binary-network)

</details>

<details>
<summary>可以和 PostgreSQL 交换坐标和路径了 · 2026-12-13</summary>

二进制 `COPY` 支持点、线段、多边形等七种几何数据及其数组。导入路径时会保留点的顺序和路径是否闭合。

[使用示例](docs/MANUAL.md#copy-binary-geometry)

</details>

<details>
<summary>整表导出会按当前时区显示时间了 · 2026-12-13</summary>

导出文本或 CSV 时，带时区的时间会按当前连接的时区显示，坐标也会保留括号。本机测试中，导出约 1 MB 的纯文本查询结果，耗时减少了 25.5% 到 31.0%。

[使用示例](docs/MANUAL.md#copy-output)

</details>

[更新详情与历史](CHANGELOG.md)
