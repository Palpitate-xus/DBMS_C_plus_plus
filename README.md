# DBMS C++

一个用 C++ 编写的关系数据库。可以用 SQL 建表、查询和修改数据，也可以用 `psql` 连接。

[快速开始](docs/MANUAL.md#1-快速开始) · [文档目录](docs/README.md)

## 最近更新

<details>
<summary>按编号合并时，可以跳过无关记录的正文</summary>

即使没有编号索引，数据库也能先读编号，只展开可能匹配的记录里的长文本。

</details>

<details>
<summary>按编号合并少量记录时，可以用普通索引查找</summary>

例如给仓库表里几件商品补库存，有编号索引时，可以直接找出这几件商品的记录。

</details>

<details>
<summary>内容相同的两条记录可以分别更新</summary>

批量更新时，即使两条记录的商品、数量和备注都相同，也能给它们各自分配编号。

</details>

[查看更新日志](CHANGELOG.md)
