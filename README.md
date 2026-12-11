# DBMS C++

一个用 C++ 编写的关系数据库。用 SQL 建表、写入和查询数据，也能用 `psql` 连接。

[安装和启动](docs/MANUAL.md#1-快速开始) · [试一条查询](docs/MANUAL.md#first-query) · [使用文档](docs/README.md)

## 最近更新

<details>
<summary>给包裹清单排序时，2 公斤排在 10 公斤前面 · 2026-12-11</summary>

查询按数字比较重量，不按写法比较。所以两张清单如果只差 `1.0` 和 `1.00` 这两种写法，也会被视为相同。

</details>

<details>
<summary>给包裹加上重量，不用重做订单编号索引 · 2026-12-11</summary>

包裹清单里多了一个重量字段，原来用于按订单编号快速查找的索引不用删掉重建。

</details>

<details>
<summary>程序可以直接读取包裹清单里的数字和空项 · 2026-12-11</summary>

如果客户端以二进制格式读取清单，收到的编号还是整数，空项也不会丢，不用再自己从一段文字里拆出来。

</details>

[更新详情](CHANGELOG.md) · [更早的更新](docs/archive/CHANGELOG.md)
