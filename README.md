# DBMS C++

用 C++ 编写的关系数据库。你可以在终端里直接运行 SQL，也可以用 `psql` 连接。

[编译并启动](docs/MANUAL.md#1-快速开始) · [运行第一条查询](docs/MANUAL.md#first-query) · [全部文档](docs/README.md)

## 最近更新

<details>
<summary>编号不连续时，查找下一条记录更快了 · 2026-12-12</summary>

比如，第 1000 批订单之后是第 1300 批。有了新的批次索引，数据库就能直接找到第 1300 批。

</details>

<details>
<summary>按编号翻页时，可以少读后面的数据 · 2026-12-12</summary>

按批次编号从大到小查三笔订单。如果第一批就有三笔符合条件，数据库读完这一批就能停下。

</details>

<details>
<summary>按几个指定编号查询时，可以跳过其他记录 · 2026-12-12</summary>

例如，要从第 10 批和第 21 批中找出件数最多的两笔订单。有批次索引时，数据库可以只读这两批，再按件数排序。

</details>

[更新详情与历史](CHANGELOG.md)
