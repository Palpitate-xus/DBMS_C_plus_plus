# DBMS C++

用 C++ 编写的关系数据库。可以用 SQL 建表、查询和修改数据，也可以用 `psql` 连接。

[安装和上手](docs/MANUAL.md#1-快速开始) · [使用文档](docs/README.md)

## 最近更新

<details>
<summary>修改一条记录时，可以少写一份日志</summary>

比如修改订单金额。如果修改前后的记录存放在同一个数据页，数据库只需在日志里记一次这页的变化。

</details>

<details>
<summary>给文章加阅读量时，可以跳过正文</summary>

如果只给阅读量加一，并且只取回新的阅读量，数据库可以跳过读取和重写长正文。

</details>

<details>
<summary>读取长正文时，减少重复查找</summary>

长正文会分成小块保存。读回正文时，数据库可以复用已经读到的索引信息。

</details>

[查看更新日志](CHANGELOG.md)
