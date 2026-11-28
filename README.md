# DBMS C++

一个用 C++ 编写的关系数据库。可以用 SQL 建表、查询和修改数据，也可以用 `psql` 连接。

[快速开始](docs/MANUAL.md#1-快速开始) · [文档目录](docs/README.md)

## 最近更新

<details>
<summary>同步库存时，可以直接读取补货视图</summary>

比如先建一个只显示已确认补货单的视图，以后每次同步都可以直接使用它。

</details>

<details>
<summary>合并后，可以一次取回来源的所有列</summary>

例如同步库存时，可以在结果里同时看到补货单的编号、数量和备注。

</details>

<details>
<summary>按编号合并时，可以跳过无关记录的正文</summary>

即使没有编号索引，数据库也能先读编号，只展开可能匹配的记录里的长文本。

</details>

[查看更新日志](CHANGELOG.md)
