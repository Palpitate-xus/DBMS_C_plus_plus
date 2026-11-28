# DBMS C++

DBMS C++ 是一个用 C++ 编写的关系型数据库。你可以用 `psql` 连接它，用 SQL 建表、查询和修改数据。

[编译与运行](docs/MANUAL.md#1-快速开始) · [建表并查询](docs/MANUAL.md#first-query) · [文档目录](docs/README.md)

## 最近更新

<details>
<summary>许多列都用默认值时，插入一行更快了</summary>

在一张有 512 列、每列默认值都是 7 的表里插入一行，本机两轮测试中，旧版用了 353 到 382 毫秒，新版约 29 毫秒。只有一列时，两版耗时接近。

</details>

<details>
<summary>删掉最后一列，表里的行还在</summary>

一张表原来有两行，删掉最后一列后，再插入一行，`COUNT(*)` 就会数出三行。这些行也可以删除，或在提交前用 `ROLLBACK` 撤销删除。

</details>

<details>
<summary>删掉一列，其他列保留原来的编号</summary>

订单表的第 2 列是“备注”，第 3 列是“金额”。删掉“备注”，“金额”仍是第 3 列。以后再添加“备注”，它会排在第 4 列。

</details>

[查看更新日志](CHANGELOG.md)
