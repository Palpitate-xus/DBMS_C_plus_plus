# DBMS C++

用 C++ 编写的关系数据库。可以用 SQL 建表、查询和修改数据，也可以用 `psql` 连接。

[安装和上手](docs/MANUAL.md#1-快速开始) · [使用文档](docs/README.md)

## 最近更新

<details>
<summary>新增记录时，少访问一次数据页</summary>

例如新增一笔订单，数据库选好存放位置后，先把完整记录写进恢复日志，再更新数据页。日志写入失败时，原数据页保留原样。

</details>

<details>
<summary>修改一条记录时，可以少写一份日志</summary>

比如修改订单金额。如果修改前后的记录存放在同一个数据页，数据库只需在日志里记一次这页的变化。

</details>

<details>
<summary>给文章加阅读量时，可以跳过正文</summary>

如果只给阅读量加一，并且只取回新的阅读量，数据库可以跳过读取和重写长正文。

</details>

[查看更新日志](CHANGELOG.md)
