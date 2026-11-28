# DBMS C++

一个用 C++ 写的数据库。用 `psql` 连上后，就可以用 SQL 建表、查数据和改数据。

[快速上手](docs/MANUAL.md#1-快速开始) · [文档目录](docs/README.md)

## 最近更新

<details>
<summary>可以用 TABLE 检查表里有没有记录</summary>

用 `EXISTS (TABLE stock)` 可以判断库存表里有没有数据。也能用 `TABLE` 查看之前保存的查询结果。

</details>

<details>
<summary>一条命令查看整张表</summary>

输入 `TABLE stock;` 就能查看库存表里的数据。

</details>

<details>
<summary>给表加列时，备份可以更快</summary>

给订单表加一列前，数据库可以同时备份多个文件。操作失败时，备份可用来恢复数据。

</details>

[查看更新日志](CHANGELOG.md)
